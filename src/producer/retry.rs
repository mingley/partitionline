//! Retrying records after a retriable error.

use super::complete::{clone_err, fail_one_pending, fail_pendings, one_failure_topic};
use super::metadata::{
    invalidate_cached_topic, partitions_for_timeout, publish_meta_err, refresh_queued_topics,
    remember_unique_arc,
};
use super::pending::{sum_pending_bytes, Pending};
use super::record::ProduceRecord;
use super::routes::pick_part;
use super::shared::Shared;
use super::worker::slots::{retire_closed_worker, try_nudge_slot};
use crate::cluster::Cluster;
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
                fail_pendings(&shared, vec![p], Error::Timeout);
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
        while let Some(p) = drainer.rx.recv().await {
            let Some(shared) = drainer.weak.upgrade() else {
                break;
            };
            let mut drained = vec![p];
            while let Ok(next) = drainer.rx.try_recv() {
                drained.push(next);
            }
            let mut batch = RetryBatchGuard {
                shared: &shared,
                remaining: drained.into_iter(),
            };
            if shared.closed.load(Ordering::SeqCst) {
                drop(batch);
                continue;
            }
            let mut topics = Vec::new();
            let mut seen = HashSet::new();
            for pending in batch.remaining.as_slice() {
                if pending.skip_meta_refresh {
                    continue;
                }
                let _ = remember_unique_arc(&mut topics, &mut seen, &pending.rec.topic);
            }
            let refreshed = if topics.is_empty() {
                true
            } else {
                for topic in &topics {
                    invalidate_cached_topic(&shared, topic);
                }
                let now = Instant::now();
                let mut meta_timeout = shared.cfg.request_timeout;
                for pending in batch.remaining.as_slice() {
                    let rest = pending.deadline.saturating_duration_since(now);
                    if rest < meta_timeout {
                        meta_timeout = rest;
                    }
                }
                match refresh_queued_topics(&shared, &topics, meta_timeout).await {
                    None | Some(Ok(())) => true,
                    Some(Err(error)) => {
                        // The retried records wait for a passing error. New
                        // sends must not fail because of it.
                        if !leader_may_appear(&error) {
                            publish_meta_err(&shared, Some(clone_err(&error)));
                        }
                        false
                    }
                }
            };
            if refreshed {
                for pending in batch.remaining.as_mut_slice() {
                    pending.skip_meta_refresh = true;
                }
                // The sockets start while each record still waits for retry_after.
                // Nothing is sent until that per-record deadline.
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
            fail_pendings(self.shared, vec![p], Error::Timeout);
        }
    }
}

/// Open a leader socket for every retried partition whose leader is known.
fn nudge_retry_leaders(shared: &Shared, batch: &[Pending]) {
    if shared.sticky.is_some() {
        return;
    }
    let n_conn = shared.cfg.connections.max(1);
    let slots = collect_retry_leader_slots(&shared.cluster, batch, n_conn);
    for (node, slot) in slots {
        try_nudge_slot(&shared.connect_tx, node, slot);
    }
}

pub(crate) fn leader_scan_chunk() -> usize {
    8 * 1024
}

/// A missing topic is still skipped.
fn collect_retry_leader_slots(
    cluster: &parking_lot::Mutex<Cluster>,
    batch: &[Pending],
    n_conn: usize,
) -> HashSet<(i32, usize)> {
    let mut slots = HashSet::new();
    let mut start = 0usize;
    let n_conn = n_conn.max(1);
    while start < batch.len() {
        let end = start.saturating_add(leader_scan_chunk()).min(batch.len());
        if let Some(slice) = batch.get(start..end) {
            let stored = cluster.lock();
            for pending in slice {
                let Some(part) = pending.rec.partition else {
                    continue;
                };
                let Ok(node) = stored.leader_id(pending.rec.topic.as_ref(), part) else {
                    continue;
                };
                let slot = usize::try_from(part).unwrap_or(0) % n_conn;
                let _ = slots.insert((node, slot));
            }
        }
        start = end;
    }
    slots
}

pub(crate) fn remember_reconnect_slots(
    shared: &Shared,
    chunk: &[&ProduceRecord],
    n_conn: usize,
    slots: &mut HashSet<(i32, usize)>,
) {
    let cluster = shared.cluster.lock();
    let n_conn = n_conn.max(1);
    for rec in chunk {
        let Some(np) = cluster.partition_count(rec.topic.as_ref()) else {
            continue;
        };
        if np <= 0 {
            continue;
        }
        let partition = match rec.partition {
            Some(partition) => partition,
            None => pick_part(rec, np, shared.partitioner.as_ref()),
        };
        let Ok(node) = cluster.leader_id(rec.topic.as_ref(), partition) else {
            continue;
        };
        let slot = usize::try_from(partition).unwrap_or(0) % n_conn;
        let _ = slots.insert((node, slot));
    }
}

pub(crate) fn remember_known_leader_slots(
    shared: &Shared,
    chunk: &[&ProduceRecord],
    n_conn: usize,
    max_age: Duration,
    slots: &mut HashSet<(i32, usize)>,
) {
    let cluster = shared.cluster.lock();
    let n_conn = n_conn.max(1);
    for rec in chunk {
        if !cluster.topic_fresh(rec.topic.as_ref(), max_age) {
            continue;
        }
        let Some(np) = cluster.partition_count(rec.topic.as_ref()) else {
            continue;
        };
        if np <= 0 {
            continue;
        }
        let partition = match rec.partition {
            Some(partition) => partition,
            None => pick_part(rec, np, shared.partitioner.as_ref()),
        };
        let Ok(node) = cluster.leader_id(rec.topic.as_ref(), partition) else {
            continue;
        };
        let slot = usize::try_from(partition).unwrap_or(0) % n_conn;
        let _ = slots.insert((node, slot));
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
        fail_pendings(shared, vec![pending], Error::Timeout);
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
    if shared.closed.load(Ordering::SeqCst) || Instant::now() >= p.deadline {
        return None;
    }
    let now = Instant::now();
    if now < p.retry_after {
        let wait = p.retry_after.saturating_duration_since(now);
        let rest = p.deadline.saturating_duration_since(now);
        tokio::time::sleep(wait.min(rest)).await;
    }
    if shared.closed.load(Ordering::SeqCst) || Instant::now() >= p.deadline {
        return None;
    }
    let skip_meta = p.skip_meta_refresh;
    p.skip_meta_refresh = false;
    let cached_node = if skip_meta {
        match p.rec.partition {
            Some(part) => shared
                .cluster
                .lock()
                .leader_id(p.rec.topic.as_ref(), part)
                .ok(),
            None => None,
        }
    } else {
        None
    };
    let need_meta = cached_node.is_none();
    if need_meta {
        invalidate_cached_topic(shared, p.rec.topic.as_ref());
        let rest = p.deadline.saturating_duration_since(Instant::now());
        if rest.is_zero() {
            return None;
        }
        let meta_timeout = shared.cfg.request_timeout.min(rest);
        if let Err(error) = partitions_for_timeout(shared, &p.rec.topic, meta_timeout).await {
            if !leader_may_appear(&error) {
                return None;
            }
            let pending = guard.p.take()?;
            let topic = Arc::clone(&pending.rec.topic);
            postpone_retry(shared, pending);
            return Some(topic);
        }
        if shared.closed.load(Ordering::SeqCst) {
            return None;
        }
    }
    if shared.sticky.is_some() {
        retry_sticky_one(shared, &mut guard).await;
        return None;
    }
    if p.rec.partition.is_none() {
        if let Some(np) = shared.cluster.lock().partition_count(p.rec.topic.as_ref()) {
            p.rec.partition = Some(pick_part(&p.rec, np, shared.partitioner.as_ref()));
        }
    }
    let part = p.rec.partition?;
    let node = if let Some(node) = cached_node {
        node
    } else {
        let found = shared.cluster.lock().leader_id(p.rec.topic.as_ref(), part);
        let Ok(node) = found else {
            let pending = guard.p.take()?;
            let topic = Arc::clone(&pending.rec.topic);
            postpone_retry(shared, pending);
            return Some(topic);
        };
        node
    };
    let n_conn = shared.cfg.connections.max(1);
    let slot = usize::try_from(part).unwrap_or(0) % n_conn;
    try_nudge_slot(&shared.connect_tx, node, slot);
    let deadline = p.deadline;
    loop {
        if shared.closed.load(Ordering::SeqCst) || Instant::now() >= deadline {
            return None;
        }
        let handle = {
            let nodes = shared.nodes.lock();
            nodes
                .get(&node)
                .and_then(|s| s.get(slot).cloned().flatten())
        };
        if let Some(w) = handle {
            let rest = deadline.saturating_duration_since(Instant::now());
            if rest.is_zero() {
                return None;
            }
            match tokio::time::timeout(rest, w.reserve()).await {
                Ok(Ok(permit)) => {
                    if let Some(p) = guard.p.take() {
                        if let Err(p) = permit.send(p) {
                            guard.p = Some(p);
                            retire_closed_worker(shared, node, slot, &w.id);
                            continue;
                        }
                    }
                    return None;
                }
                Ok(Err(_)) => {
                    // A worker can exit after its handle was read. Keep the
                    // original pending record and reservation through redial.
                    retire_closed_worker(shared, node, slot, &w.id);
                }
                Err(_) => {
                    return None;
                }
            }
        }
        let notified = shared.cache_nudge.notified();
        tokio::pin!(notified);
        let rest = deadline.saturating_duration_since(Instant::now());
        tokio::select! {
            _ = notified => {}
            _ = tokio::time::sleep(rest.min(Duration::from_millis(10))) => {
                if Instant::now() >= deadline || shared.closed.load(Ordering::SeqCst) {
                    return None;
                }
            }
        }
    }
}

/// Retry records stay pinned to their admitted partition and never enter the
/// accounting path again. Rebinding a cohort wakes displaced workers so a
/// metadata change between member transfers cannot strand half of a cohort.
async fn retry_sticky_one(shared: &Arc<Shared>, guard: &mut RetryGuard<'_>) {
    loop {
        let Some(pending) = guard.p.as_ref() else {
            return;
        };
        let deadline = pending.deadline;
        if shared.closed.load(Ordering::SeqCst) || Instant::now() >= deadline {
            return;
        }
        let Some(partition) = pending.rec.partition else {
            return;
        };
        let topic = Arc::clone(&pending.rec.topic);
        let outcome = {
            let cluster = shared.cluster.lock();
            let Some(policy) = &shared.sticky else {
                return;
            };
            let mut policy = policy.lock();
            if guard
                .p
                .as_ref()
                .and_then(|p| p.tag())
                .is_some_and(|tag| policy.cancelled(tag))
            {
                return;
            }
            if let Ok(node) = cluster.leader_id(&topic, partition) {
                let slot = usize::try_from(partition).unwrap_or(0) % shared.cfg.connections.max(1);
                try_nudge_slot(&shared.connect_tx, node, slot);
                let worker = shared
                    .nodes
                    .lock()
                    .get(&node)
                    .and_then(|slots| slots.get(slot))
                    .cloned()
                    .flatten();
                if let Some(worker) = worker {
                    if let Some(pending) = guard.p.take() {
                        let tag = pending.tag();
                        match worker.try_send(pending) {
                            Ok(()) => {
                                if let Some(tag) = tag {
                                    policy.rebind(tag, &worker.id);
                                }
                                Some(Ok(()))
                            }
                            Err(mpsc::error::TrySendError::Full(pending)) => {
                                guard.p = Some(pending);
                                None
                            }
                            Err(mpsc::error::TrySendError::Closed(pending)) => {
                                guard.p = Some(pending);
                                Some(Err((node, slot, Arc::clone(&worker.id))))
                            }
                        }
                    } else {
                        Some(Ok(()))
                    }
                } else {
                    None
                }
            } else {
                None
            }
        };
        match outcome {
            Some(Ok(())) => {
                shared.cache_nudge.notify_waiters();
                return;
            }
            Some(Err((node, slot, id))) => {
                retire_closed_worker(shared, node, slot, &id);
            }
            None => {}
        }
        let notified = shared.cache_nudge.notified();
        tokio::pin!(notified);
        let rest = deadline.saturating_duration_since(Instant::now());
        tokio::select! { _ = notified => {}, _ = tokio::time::sleep(rest.min(Duration::from_millis(10))) => {} }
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
