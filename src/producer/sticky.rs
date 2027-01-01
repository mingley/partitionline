//! Sticky partitioning: filling one partition at a time.

use super::metadata::{partitions_for_timeout, report_meta_err};
use super::pending::{Pending, RecordSize, StickyMember};
use super::record::{ProduceRecord, RecordMetadata};
use super::shared::BufferReservation;
use super::worker::slots::retire_closed_worker;
use super::Producer;
use crate::error::{Error, Result};
use crate::partitioner::{partition_for_key, StickyState};
use crate::producer::worker::backlog::PendingQueue;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::Arc;
use std::time::{Duration, Instant};
use tokio::sync::{mpsc, oneshot, Notify};

/// A producer-wide record-slot bound, independent of payload byte accounting.
/// Fresh per Producer, including when cloned configs share a partitioner Arc.
pub(crate) struct StickyRecordBudget {
    pub(crate) limit: usize,
    pub(crate) used: AtomicUsize,
    pub(crate) nudge: Notify,
}

impl StickyRecordBudget {
    pub(crate) fn new(limit: usize) -> Self {
        Self {
            limit: limit.clamp(1, 100_000),
            used: AtomicUsize::new(0),
            nudge: Notify::new(),
        }
    }
    pub(crate) fn acquire(self: &Arc<Self>) -> Option<StickyRecordPermit> {
        let mut used = self.used.load(Ordering::Acquire);
        loop {
            if used >= self.limit {
                return None;
            }
            match self.used.compare_exchange_weak(
                used,
                used + 1,
                Ordering::AcqRel,
                Ordering::Acquire,
            ) {
                Ok(_) => {
                    return Some(StickyRecordPermit {
                        budget: Arc::clone(self),
                    })
                }
                Err(current) => used = current,
            }
        }
    }
}

/// Non-Clone: one reservation moves with Pending through every owner and retry.
pub(crate) struct StickyRecordPermit {
    pub(crate) budget: Arc<StickyRecordBudget>,
}

impl Drop for StickyRecordPermit {
    fn drop(&mut self) {
        let _ = self.budget.used.fetch_sub(1, Ordering::AcqRel);
        self.budget.nudge.notify_waiters();
    }
}

impl Producer {
    /// The one accounting linearization point. Both route and plan are pure until
    /// the actual try_send succeeds. No callback, network operation, or await is
    /// performed while metadata/policy locks are held.
    pub(crate) fn sticky_enqueue(
        &self,
        pending_slot: &mut Option<Pending>,
        unkeyed: bool,
        block_deadline: Option<Instant>,
    ) -> Result<()> {
        let Some(pending) = pending_slot.as_mut() else {
            return Err(Error::Closed);
        };
        let shared = &self.inner.shared;
        let Some(policy) = &shared.sticky else {
            return Err(Error::Closed);
        };
        let cluster = shared.cluster.lock();
        let mut policy = policy.lock();
        if shared.closed.load(Ordering::SeqCst) {
            return Err(Error::Closed);
        }
        let Some(np) = cluster.partition_count(&pending.rec.topic) else {
            return Err(Error::QueueFull);
        };
        let route = if unkeyed {
            let Some(route) = policy.route(&pending.rec.topic, &cluster) else {
                return Err(Error::QueueFull);
            };
            debug_assert!(policy.route_current(&pending.rec.topic, route, &cluster));
            Some(route)
        } else {
            None
        };
        let partition = route.map_or_else(
            || {
                pending.rec.partition.unwrap_or_else(|| {
                    partition_for_key(pending.rec.key.as_deref().unwrap_or_default(), np)
                })
            },
            |route| route.partition,
        );
        pending.rec.partition = Some(partition);
        let Ok(node) = cluster.leader_id(&pending.rec.topic, partition) else {
            return Err(Error::QueueFull);
        };
        let slot = usize::try_from(partition).unwrap_or(0) % shared.cfg.connections.max(1);
        let worker = shared
            .nodes
            .lock()
            .get(&node)
            .and_then(|slots| slots.get(slot))
            .cloned()
            .flatten();
        let Some(worker) = worker else {
            return Err(Error::QueueFull);
        };
        let topic = Arc::clone(&pending.rec.topic);
        let mut plan = policy.plan(&topic, partition, &worker.id, pending.wire_size(), &cluster);
        plan.next_rng = route.and_then(|route| route.rng);
        let now = Instant::now();
        if block_deadline.is_some_and(|deadline| now >= deadline) {
            return Err(Error::Timeout);
        }
        pending.queued_at = now;
        pending.retry_after = now;
        pending.deadline = now + shared.cfg.delivery_timeout;
        pending.set_tag(Some(plan.tag));
        let Some(pending) = pending_slot.take() else {
            return Err(Error::Closed);
        };
        match worker.try_send(pending) {
            Ok(()) => {
                policy.commit(&topic, partition, &worker.id, unkeyed, plan, &cluster);
                Ok(())
            }
            Err(mpsc::error::TrySendError::Full(mut pending)) => {
                pending.set_tag(None);
                *pending_slot = Some(pending);
                Err(Error::QueueFull)
            }
            Err(mpsc::error::TrySendError::Closed(mut pending)) => {
                pending.set_tag(None);
                *pending_slot = Some(pending);
                if shared.closed.load(Ordering::SeqCst) {
                    Err(Error::Closed)
                } else {
                    retire_closed_worker(shared, node, slot, &worker.id);
                    Err(Error::QueueFull)
                }
            }
        }
    }

    async fn wait_sticky_record(&self, deadline: Instant) -> Result<StickyRecordPermit> {
        let shared = &self.inner.shared;
        let records = shared.sticky_records.as_ref().ok_or(Error::Closed)?;
        loop {
            if shared.closed.load(Ordering::SeqCst) {
                return Err(Error::Closed);
            }
            let now = Instant::now();
            if now >= deadline {
                return Err(Error::Timeout);
            }
            if let Some(permit) = records.acquire() {
                return Ok(permit);
            }
            let notified = records.nudge.notified();
            tokio::pin!(notified);
            tokio::select! { _ = notified => {}, _ = tokio::time::sleep(deadline.saturating_duration_since(now).min(Duration::from_millis(5))) => {} }
        }
    }

    pub(crate) async fn enqueue_sticky(
        &self,
        rec: ProduceRecord,
        tx: Option<oneshot::Sender<Result<RecordMetadata>>>,
        size: RecordSize,
        deadline: Instant,
    ) -> Result<()> {
        let bytes = size.payload;
        let shared = &self.inner.shared;
        let unkeyed = rec.partition.is_none() && rec.key.is_none();
        let topic = Arc::clone(&rec.topic);
        let mut pending = Some(self.new_pending(rec, size, tx, Instant::now()));
        // Metadata waits consume the same absolute max_block budget as admission.
        if !shared
            .cluster
            .lock()
            .topic_fresh(&topic, shared.cfg.metadata_max_age)
        {
            let rest = deadline.saturating_duration_since(Instant::now());
            if rest.is_zero() {
                return Err(Error::Timeout);
            }
            let _ = partitions_for_timeout(shared, &topic, shared.cfg.request_timeout.min(rest))
                .await?;
        }
        let record_permit = self.wait_sticky_record(deadline).await?;
        pending.as_mut().ok_or(Error::Closed)?.sticky = Some(Box::new(StickyMember {
            _record: Some(record_permit),
            tag: None,
        }));
        self.wait_buffer(bytes, deadline).await?;
        let mut reservation = BufferReservation {
            shared,
            bytes,
            active: true,
        };
        crate::producer::payload::own_large(&mut pending.as_mut().ok_or(Error::Closed)?.rec);
        loop {
            if shared.closed.load(Ordering::SeqCst) {
                return Err(Error::Closed);
            }
            if let Some(err) = report_meta_err(shared) {
                return Err(err);
            }
            let now = Instant::now();
            if now >= deadline {
                return Err(Error::Timeout);
            }
            let current = pending.as_mut().ok_or(Error::Closed)?;
            current.queued_at = now;
            current.retry_after = now;
            current.deadline = now + shared.cfg.delivery_timeout;
            match self.sticky_enqueue(&mut pending, unkeyed, Some(deadline)) {
                Ok(()) => {
                    reservation.active = false;
                    shared.note_queued_n(&topic, 1, bytes);
                    return Ok(());
                }
                Err(Error::QueueFull) => {
                    if let Some(current) = &pending {
                        self.nudge_topic(&current.rec);
                    }
                }
                Err(err) => return Err(err),
            }
            // Capacity/readiness notifications and the bounded fallback wake are
            // outside the policy lock. Cancellation drops the reserved budget.
            let notified = shared.cache_nudge.notified();
            tokio::pin!(notified);
            let rest = deadline.saturating_duration_since(Instant::now());
            tokio::select! { _ = notified => {}, _ = tokio::time::sleep(rest.min(Duration::from_millis(5))) => {} }
        }
    }
}

/// Mark sticky cohorts sealed.
///
/// The policy lock covers one slice. A long queue can still reach a deadline.
pub(crate) async fn seal_queued_sticky(
    policy: &parking_lot::Mutex<StickyState>,
    pendings: &[Pending],
) {
    let mut start = 0usize;
    while start < pendings.len() {
        let end = start.saturating_add(8 * 1024).min(pendings.len());
        if let Some(slice) = pendings.get(start..end) {
            let mut guard = policy.lock();
            for record in slice {
                if let Some(tag) = record.tag() {
                    guard.seal(tag);
                }
            }
        }
        start = end;
        tokio::task::yield_now().await;
    }
}

/// How many leading records share `base`.
/// How many queued records carry this sticky cohort id.
pub(crate) fn count_sticky_id(pending: &PendingQueue, id: u128) -> usize {
    let mut count = 0usize;
    for record in pending.iter() {
        if record.tag().is_some_and(|member| member.id == id) {
            count = count.saturating_add(1);
        }
    }
    count
}
