//! Retrying records after a retriable error.

use super::complete::{fail_one_pending, fail_record, one_failure_topic};
use super::metadata::{
    invalidate_cached_topic, partitions_for_timeout, publish_meta_err, refresh_queued_topics,
    remember_unique_arc,
};
use super::pending::{sum_pending_bytes, Pending};
use super::record::ProduceRecord;
use super::routes::pick_part;
use super::shared::{nudged, Shared};
use super::worker::slots::{retire_closed_worker, try_nudge_slot};
use crate::error::Error;
use std::collections::{HashMap, HashSet};
use std::sync::atomic::Ordering;
use std::sync::Arc;
use std::time::{Duration, Instant};
use tokio::sync::mpsc;

struct RetryReceiver {
    weak: std::sync::Weak<Shared>,
    rx: mpsc::UnboundedReceiver<Pending>,
}

impl Drop for RetryReceiver {
    fn drop(&mut self) {
        if let Some(shared) = self.weak.upgrade() {
            shared.retry_admission.close();
            self.rx.close();
            while let Ok(p) = self.rx.try_recv() {
                let _count = RetryCountGuard {
                    shared: &shared,
                    count: 1,
                };
                fail_record(&shared, p, &Error::Timeout);
            }
        }
    }
}

pub(crate) fn retry_loop(
    weak: std::sync::Weak<Shared>,
    rx: mpsc::UnboundedReceiver<Pending>,
) -> impl std::future::Future<Output = ()> + Send {
    // Capture the whole owner before the future can be dropped or spawned.
    // Its weak Shared reference adds no cycle through Shared::retry_task.
    let drainer = RetryReceiver { weak, rx };
    async move {
        let mut drainer = drainer;
        while let Some(first) = drainer.rx.recv().await {
            let Some(shared) = drainer.weak.upgrade() else {
                break;
            };
            let mut drained = vec![first];
            while let Ok(next) = drainer.rx.try_recv() {
                drained.push(next);
            }
            let mut batch = RetryBatchGuard {
                shared: &shared,
                remaining: drained.into_iter(),
            };
            if shared.closed.load(Ordering::SeqCst) {
                continue;
            }
            if refresh_retry_topics(&shared, batch.remaining.as_slice()).await {
                for pending in batch.remaining.as_mut_slice() {
                    pending.skip_meta_refresh = true;
                }
                // The sockets start while each record still waits for retry_after.
                nudge_retry_leaders(&shared, batch.remaining.as_slice());
            }
            // One failed lookup answers for every record of its topic.
            let mut no_leader: Option<Arc<str>> = None;
            for pending in batch.remaining.by_ref() {
                let _count = RetryCountGuard {
                    shared: &shared,
                    count: 1,
                };
                if no_leader.as_ref() == Some(&pending.rec.topic) {
                    postpone_retry(&shared, pending);
                    continue;
                }
                no_leader = retry_one(&shared, pending).await;
            }
        }
    }
}

/// Refresh the topics of records that failed. Returns false if that failed too.
async fn refresh_retry_topics(shared: &Shared, batch: &[Pending]) -> bool {
    let mut topics = Vec::new();
    let mut seen = HashSet::new();
    for pending in batch.iter().filter(|pending| !pending.skip_meta_refresh) {
        let _ = remember_unique_arc(&mut topics, &mut seen, &pending.rec.topic);
    }
    for topic in &topics {
        invalidate_cached_topic(shared, topic);
    }
    let now = Instant::now();
    let timeout = batch
        .iter()
        .map(|pending| pending.deadline.saturating_duration_since(now))
        .fold(shared.cfg.request_timeout, Duration::min);
    match refresh_queued_topics(shared, &topics, timeout).await {
        None | Some(Ok(())) => true,
        Some(Err(error)) => {
            // The retried records wait for a passing error. New sends must not
            // fail because of it.
            if !leader_may_appear(&error) {
                publish_meta_err(shared, Some(error));
            }
            false
        }
    }
}

/// Owns retry-actor accounting until a transfer or terminal disposition finishes.
struct RetryCountGuard<'a> {
    shared: &'a Shared,
    count: usize,
}

impl Drop for RetryCountGuard<'_> {
    fn drop(&mut self) {
        if self.count != 0 {
            let _ = self
                .shared
                .retries_out
                .fetch_sub(self.count, Ordering::SeqCst);
            self.shared.cache_nudge.notify_waiters();
        }
    }
}

/// Records drained from the retry channel remain owned across metadata waits.
struct RetryBatchGuard<'a> {
    shared: &'a Shared,
    remaining: std::vec::IntoIter<Pending>,
}

impl Drop for RetryBatchGuard<'_> {
    fn drop(&mut self) {
        if self.remaining.as_slice().is_empty() {
            return;
        }
        // Retire counts after releasing payload ownership and callbacks. A
        // separate ticket owns the item currently awaited in retry_one.
        let _counts = RetryCountGuard {
            shared: self.shared,
            count: self.remaining.len(),
        };
        // A local iterator drops before the count ticket even if a callback
        // panics; fields would otherwise drop after this Drop body's locals.
        let mut remaining = std::mem::take(&mut self.remaining);
        let pending = remaining.as_slice();
        self.shared.retire_sticky(pending, true);
        self.shared.release_buffer(sum_pending_bytes(pending));
        let one_topic = one_failure_topic(pending);
        if one_topic {
            if let Some(first) = pending.first() {
                let count = u64::try_from(pending.len()).unwrap_or(u64::MAX);
                self.shared.note_errors(&first.rec.topic, count);
            }
        }
        for pending in remaining.by_ref() {
            fail_one_pending(self.shared, pending, &Error::Timeout, one_topic);
        }
    }
}

struct RetryGuard<'a> {
    shared: &'a Arc<Shared>,
    p: Option<Pending>,
}

impl Drop for RetryGuard<'_> {
    fn drop(&mut self) {
        if let Some(p) = self.p.take() {
            fail_record(self.shared, p, &Error::Timeout);
        }
    }
}

/// Open a leader socket for every retried partition whose leader is known.
fn nudge_retry_leaders(shared: &Shared, batch: &[Pending]) {
    let pinned = batch
        .iter()
        .filter(|pending| pending.rec.partition.is_some());
    for (node, slot) in shared.leader_slots(pinned.map(|pending| &pending.rec), None) {
        try_nudge_slot(&shared.connect_tx, node, slot);
    }
}

impl Shared {
    /// The leader connections these records will use, as far as they are known.
    ///
    /// With `max_age`, topics with older metadata are left out. Sticky
    /// partitioning chooses later, so it has none.
    pub(crate) fn leader_slots<'a>(
        &self,
        recs: impl Iterator<Item = &'a ProduceRecord>,
        max_age: Option<Duration>,
    ) -> HashSet<(i32, usize)> {
        let mut slots = HashSet::new();
        if self.sticky.is_some() {
            return slots;
        }
        let cluster = self.cluster.lock();
        for rec in recs {
            let topic = rec.topic.as_ref();
            if max_age.is_some_and(|max_age| !cluster.topic_fresh(topic, max_age)) {
                continue;
            }
            let Some(np) = cluster.partition_count(topic).filter(|np| *np > 0) else {
                continue;
            };
            let partition = pick_part(rec, np, self.partitioner.as_ref());
            if let Ok(node) = cluster.leader_id(topic, partition) {
                let _ = slots.insert((node, self.slot_of(partition)));
            }
        }
        slots
    }
}

/// Put a record back in line because its partition has no known leader yet.
fn postpone_retry(shared: &Shared, mut pending: Pending) {
    let delay = crate::config::retry_backoff_delay(
        shared.cfg.retry_backoff,
        shared.cfg.retry_backoff_max,
        pending.retry,
    );
    pending.retry_after = Instant::now() + delay;
    pending.skip_meta_refresh = true;
    let _ = shared.retries_out.fetch_add(1, Ordering::SeqCst);
    if let Err(pending) = shared.try_retry(pending) {
        let _ = shared.retries_out.fetch_sub(1, Ordering::SeqCst);
        fail_record(shared, pending, &Error::Timeout);
    }
}

/// True when a later metadata request may find the leader, as while a broker
/// starts. Kafka reports a topic as unknown until it has loaded it.
pub(crate) fn leader_may_appear(error: &Error) -> bool {
    error.is_retriable() || matches!(error, Error::UnknownTopic(_))
}

/// Give a record back to the worker for its partition.
///
/// Returns the topic if the record was postponed because it has no leader.
async fn retry_one(shared: &Arc<Shared>, p: Pending) -> Option<Arc<str>> {
    let mut guard = RetryGuard { shared, p: Some(p) };
    let p = guard.p.as_mut()?;
    let deadline = p.deadline;
    if shared.gave_up(deadline) {
        return None;
    }
    if Instant::now() < p.retry_after {
        tokio::time::sleep_until(p.retry_after.min(deadline).into()).await;
    }
    if shared.gave_up(deadline) {
        return None;
    }
    let refreshed = std::mem::take(&mut p.skip_meta_refresh);
    let mut leader = match p.rec.partition {
        Some(partition) if refreshed => known_leader(shared, p, partition),
        _ => None,
    };
    if leader.is_none() {
        invalidate_cached_topic(shared, &p.rec.topic);
        let rest = deadline.saturating_duration_since(Instant::now());
        let timeout = shared.cfg.request_timeout.min(rest);
        if let Err(error) = partitions_for_timeout(shared, &p.rec.topic, timeout).await {
            if leader_may_appear(&error) && !rest.is_zero() {
                return guard.postpone();
            }
            return None;
        }
        if shared.closed.load(Ordering::SeqCst) {
            return None;
        }
    }
    if shared.sticky.is_some() {
        retry_sticky_one(&mut guard, deadline).await;
        return None;
    }
    if p.rec.partition.is_none() {
        let count = shared.cluster.lock().partition_count(&p.rec.topic);
        p.rec.partition = count.map(|np| pick_part(&p.rec, np, shared.partitioner.as_ref()));
    }
    let partition = p.rec.partition?;
    leader = leader.or_else(|| known_leader(shared, p, partition));
    let Some(node) = leader else {
        return guard.postpone();
    };
    let slot = shared.slot_of(partition);
    try_nudge_slot(&shared.connect_tx, node, slot);
    guard.hand_over(node, slot, deadline).await;
    None
}

fn known_leader(shared: &Shared, pending: &Pending, partition: i32) -> Option<i32> {
    let cluster = shared.cluster.lock();
    cluster.leader_id(&pending.rec.topic, partition).ok()
}

impl RetryGuard<'_> {
    /// Put the record back in line and return its topic.
    fn postpone(&mut self) -> Option<Arc<str>> {
        let pending = self.p.take()?;
        let topic = Arc::clone(&pending.rec.topic);
        postpone_retry(self.shared, pending);
        Some(topic)
    }

    /// Queue the record at a worker, waiting for one to connect if necessary.
    async fn hand_over(&mut self, node: i32, slot: usize, deadline: Instant) {
        let shared = self.shared;
        while !shared.gave_up(deadline) {
            if let Some(worker) = shared.worker_at(node, slot) {
                let rest = deadline.saturating_duration_since(Instant::now());
                let Ok(reserved) = tokio::time::timeout(rest, worker.reserve()).await else {
                    return;
                };
                if let Ok(permit) = reserved {
                    let Some(pending) = self.p.take() else {
                        return;
                    };
                    match permit.send(pending) {
                        Ok(()) => return,
                        Err(pending) => self.p = Some(pending),
                    }
                }
                // A worker can exit after its handle was read. The record stays
                // here until another one connects.
                retire_closed_worker(shared, node, slot, &worker.id);
            }
            nudged(&shared.cache_nudge, deadline, Duration::from_millis(10)).await;
        }
    }

    /// Queue a record of a sticky cohort, if its leader has room now.
    ///
    /// Returns true when the record needs no more attempts.
    fn try_sticky(&mut self) -> bool {
        let shared = self.shared;
        let (Some(policy), Some(pending)) = (&shared.sticky, &self.p) else {
            return true;
        };
        let Some(partition) = pending.rec.partition else {
            return true;
        };
        let tag = pending.tag();
        let cluster = shared.cluster.lock();
        let mut policy = policy.lock();
        if tag.is_some_and(|tag| policy.cancelled(tag)) {
            return true;
        }
        let Ok(node) = cluster.leader_id(&pending.rec.topic, partition) else {
            return false;
        };
        let slot = shared.slot_of(partition);
        try_nudge_slot(&shared.connect_tx, node, slot);
        let Some(worker) = shared.worker_at(node, slot) else {
            return false;
        };
        let Some(pending) = self.p.take() else {
            return true;
        };
        match worker.try_send(pending) {
            Ok(()) => {
                if let Some(tag) = tag {
                    policy.rebind(tag, &worker.id);
                }
                drop(policy);
                drop(cluster);
                shared.cache_nudge.notify_waiters();
                true
            }
            Err(mpsc::error::TrySendError::Full(pending)) => {
                self.p = Some(pending);
                false
            }
            Err(mpsc::error::TrySendError::Closed(pending)) => {
                self.p = Some(pending);
                drop(policy);
                drop(cluster);
                retire_closed_worker(shared, node, slot, &worker.id);
                false
            }
        }
    }
}

/// Retry records stay pinned to their admitted partition and never enter the
/// accounting path again. Rebinding a cohort wakes displaced workers so a
/// metadata change between member transfers cannot strand half of a cohort.
async fn retry_sticky_one(guard: &mut RetryGuard<'_>, deadline: Instant) {
    let shared = guard.shared;
    while !shared.gave_up(deadline) && !guard.try_sticky() {
        nudged(&shared.cache_nudge, deadline, Duration::from_millis(10)).await;
    }
}

pub(crate) fn retry_topic_groups(pendings: &[Pending]) -> (Vec<usize>, Vec<(Arc<str>, u32)>) {
    let mut group_of = Vec::with_capacity(pendings.len());
    let mut groups: Vec<(Arc<str>, u32)> = Vec::new();
    let mut slots: HashMap<&str, usize> = HashMap::new();
    for pending in pendings {
        let incremented = pending.retry.saturating_add(1);
        if let Some(&group) = slots.get(pending.rec.topic.as_ref()) {
            if let Some(slot) = groups.get_mut(group) {
                slot.1 = slot.1.max(incremented);
            }
            group_of.push(group);
            continue;
        }
        let group = groups.len();
        let _ = slots.insert(pending.rec.topic.as_ref(), group);
        group_of.push(group);
        groups.push((Arc::clone(&pending.rec.topic), incremented));
    }
    (group_of, groups)
}

#[cfg(test)]
mod tests;
