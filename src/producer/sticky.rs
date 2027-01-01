//! Sticky partitioning: filling one partition at a time.

use super::coordinator::requests::timeout_remaining;
use super::metadata::{fresh_partition_count, partitions_for_timeout, report_meta_err};
use super::pending::{Pending, RecordSize, StickyMember};
use super::record::{measure_record, reject_java_producer_record, ProduceRecord, RecordMetadata};
use super::shared::nudged;
use super::worker::slots::retire_closed_worker;
use super::Producer;
use crate::error::{Error, Result};
use crate::partitioner::partition_for_key;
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
        let slot = shared.slot_of(partition);
        let Some(worker) = shared.worker_at(node, slot) else {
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
            nudged(&records.nudge, deadline, Duration::from_millis(5)).await;
        }
    }

    /// Queue a record now or fail with [`Error::QueueFull`].
    pub(crate) fn try_send_sticky(&self, mut rec: ProduceRecord) -> Result<()> {
        let shared = &self.inner.shared;
        reject_java_producer_record(&rec, false)?;
        let size = measure_record(&shared.cfg, &rec)?;
        let permit = shared
            .sticky_records
            .as_ref()
            .and_then(StickyRecordBudget::acquire)
            .ok_or(Error::QueueFull)?;
        let space = shared
            .reserve_buffer(size.payload)
            .ok_or(Error::QueueFull)?;
        crate::producer::payload::own_large(&mut rec);
        let unkeyed = rec.partition.is_none() && rec.key.is_none();
        let topic = Arc::clone(&rec.topic);
        let mut pending = self.new_pending(rec, size, None, Instant::now());
        pending.sticky = Some(StickyMember::new(permit));
        let mut pending = Some(pending);
        let queued = self.sticky_enqueue(&mut pending, unkeyed, None);
        match (&queued, &pending) {
            (Ok(()), _) => {
                space.keep();
                shared.note_queued(&shared.topic_tracker(&topic), size.payload);
            }
            (Err(Error::QueueFull), Some(pending)) => self.nudge_topic(&pending.rec),
            _ => {}
        }
        queued
    }

    pub(crate) async fn enqueue_sticky(
        &self,
        rec: ProduceRecord,
        tx: Option<oneshot::Sender<Result<RecordMetadata>>>,
        size: RecordSize,
        deadline: Instant,
    ) -> Result<()> {
        let shared = &self.inner.shared;
        let unkeyed = rec.partition.is_none() && rec.key.is_none();
        let topic = Arc::clone(&rec.topic);
        let mut pending = self.new_pending(rec, size, tx, Instant::now());
        // Metadata waits consume the same absolute max_block budget as admission.
        if fresh_partition_count(shared, &topic).is_none() {
            let timeout = shared.cfg.request_timeout.min(timeout_remaining(deadline)?);
            let _ = partitions_for_timeout(shared, &topic, timeout).await?;
        }
        let permit = self.wait_sticky_record(deadline).await?;
        pending.sticky = Some(StickyMember::new(permit));
        let space = self.wait_buffer(size.payload, deadline).await?;
        crate::producer::payload::own_large(&mut pending.rec);
        let mut pending = Some(pending);
        loop {
            if shared.closed.load(Ordering::SeqCst) {
                return Err(Error::Closed);
            }
            if let Some(err) = report_meta_err(shared) {
                return Err(err);
            }
            match self.sticky_enqueue(&mut pending, unkeyed, Some(deadline)) {
                Ok(()) => {
                    space.keep();
                    shared.note_queued(&shared.topic_tracker(&topic), size.payload);
                    return Ok(());
                }
                Err(Error::QueueFull) => {}
                Err(err) => return Err(err),
            }
            if let Some(pending) = &pending {
                self.nudge_topic(&pending.rec);
            }
            let _rest = timeout_remaining(deadline)?;
            nudged(&shared.cache_nudge, deadline, Duration::from_millis(5)).await;
        }
    }
}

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
