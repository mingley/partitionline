//! Choosing which queued records go in the next request.

use super::super::pending::{partition_pending, Pending};
use super::super::sequences::{refresh_sequence_epoch, sequence_of, stamp_sequences};
use super::super::sticky::count_sticky_id;
use super::super::worker::Worker;
use super::groups::ProduceGroups;
use crate::error::Error;
use crate::producer::worker::queue::Demand;
use std::sync::Arc;
use std::time::{Duration, Instant};

/// Idempotent sequence numbers, keyed by topic so a steady partition does not
/// copy the topic name on every batch.
/// How often a connection checks batches that wait for another one's.
pub(crate) const HELD_BATCH_POLL: Duration = Duration::from_millis(5);

impl Worker {
    /// Records to wait for before waking, given that a partial batch is queued.
    ///
    /// The linger timer sends the batch if they do not arrive.
    pub(crate) fn batch_demand(&self) -> Demand {
        let cfg = &self.shared.cfg;
        if self.pending.fresh_len() == 0 || cfg.linger.is_zero() || self.shared.sticky.is_some() {
            return Demand::ANY;
        }
        Demand {
            items: cfg
                .batch_records
                .saturating_sub(self.pending.fresh_len())
                .max(1),
            weight: cfg
                .produce_batch_bytes()
                .saturating_sub(self.pending_estimate)
                .max(1),
        }
    }

    pub(crate) fn take_all_pending(&mut self) -> Vec<Pending> {
        self.pending_estimate = 0;
        self.earliest_deadline = None;
        self.pending.take()
    }

    fn queued_batch_ready(&self) -> bool {
        self.pending.fresh_len() >= self.shared.cfg.batch_records
            || self.pending_estimate >= self.shared.cfg.produce_batch_bytes()
    }

    fn refresh_earliest_deadline(&mut self, removed: Instant) {
        if self.earliest_deadline == Some(removed) {
            self.earliest_deadline = self.pending.earliest_deadline();
        }
    }

    /// True when some topic of `groups` has no cached metadata.
    pub(crate) fn lacks_metadata(&self, groups: &ProduceGroups) -> bool {
        let cluster = self.shared.cluster.lock();
        groups
            .iter()
            .any(|(topic, _, _)| cluster.topic_fetched_at(topic).is_none())
    }

    /// True when a batch that already has its sequences can go out now.
    pub(crate) fn has_sequenced(&self) -> bool {
        self.pending
            .has_sequenced(|first| self.shared.may_send(&self.sent, first))
    }

    /// Set aside the batches of `groups` that must wait for earlier ones, and
    /// record the rest as sent. False when none is left.
    pub(crate) fn hold_early_batches(&mut self, groups: &mut ProduceGroups) -> bool {
        let early = |group: &(Arc<str>, i32, Vec<Pending>)| {
            let first = group.2.first();
            first.is_some_and(|first| !self.shared.may_send(&self.sent, first))
        };
        if groups.iter().any(early) {
            let taken = std::mem::replace(groups, ProduceGroups::Empty).into_one_many();
            let (held, ready): (Vec<_>, Vec<_>) =
                taken.one.into_iter().chain(taken.shell).partition(early);
            for (_, _, records) in held {
                self.pending.park(records);
            }
            self.earliest_deadline = self.pending.earliest_deadline();
            *groups = ProduceGroups::Many(ready);
        }
        for (topic, partition, records) in groups.iter() {
            if let Some((last, seq)) = records.last().and_then(|p| p.seq.map(|seq| (p, seq))) {
                self.sent.settle(last.epoch_gen, topic, *partition, seq);
            }
        }
        !groups.is_empty()
    }

    /// Give new sequences to `rejected` and to the batches behind it here, so
    /// that newer records cannot get in between.
    pub(crate) fn renumber_waiting(
        &mut self,
        topic: &Arc<str>,
        partition: i32,
        rejected: &mut [Pending],
    ) {
        let epoch_gen = self.shared.generation(topic, partition);
        let mut seqs = self.shared.seqs.lock();
        let mut renumber = |batch: &mut [Pending]| {
            refresh_sequence_epoch(batch, epoch_gen);
            stamp_sequences(batch, sequence_of(&mut seqs, topic, partition, batch.len()));
        };
        renumber(rejected);
        for sent in &mut self.in_flight {
            for (name, part, batch) in sent.groups.as_mut_slice() {
                if *part == partition && name == topic {
                    renumber(batch);
                }
            }
        }
        self.pending
            .whole_batches(topic, partition)
            .into_iter()
            .for_each(renumber);
    }

    /// Forget what was sent for the partitions of `lost`, so that later batches
    /// wait until these are settled or sent again.
    pub(crate) fn forget_sent(&mut self, lost: &[Pending]) {
        for record in lost {
            if record.batch_base_seq.is_some() && record.batch_base_seq == record.seq {
                if let Some(partition) = record.rec.partition {
                    self.sent.forget(&record.rec.topic, partition);
                }
            }
        }
    }

    /// Take the next batch from the queue, grouped by partition.
    pub(crate) fn take_batch(&mut self, max_records: usize) -> ProduceGroups {
        let groups = self.grouper.take_batch(
            &mut self.pending,
            max_records,
            self.shared.cfg.produce_batch_bytes(),
        );
        let taken = groups
            .iter()
            .flat_map(|(_, _, records)| records)
            .fold(0usize, |total, record| {
                total.saturating_add(record.wire_size())
            });
        self.pending_estimate = self.pending_estimate.saturating_sub(taken);
        self.earliest_deadline = self.pending.earliest_deadline();
        groups
    }

    fn recompute_pending_estimate(&mut self) {
        self.pending_estimate = self.pending.fresh().fold(0, |total, pending| {
            total.saturating_add(pending.wire_size())
        });
        self.earliest_deadline = self.pending.earliest_deadline();
    }

    pub(crate) fn sticky_complete(&self) -> bool {
        let Some(policy) = &self.shared.sticky else {
            return true;
        };
        let Some(tag) = self.pending.first().and_then(|p| p.tag()) else {
            return true;
        };
        if tag.id == 0 {
            return true;
        }
        let policy = policy.lock();
        policy.cancelled(tag)
            || (policy.owned_by(tag, &self.id)
                && self
                    .pending
                    .iter()
                    .filter(|p| p.tag().is_some_and(|member| member.id == tag.id))
                    .count()
                    >= policy.members(tag))
    }

    pub(crate) async fn requeue_displaced_sticky(&mut self) {
        let shared = Arc::clone(&self.shared);
        let Some(policy) = &shared.sticky else {
            return;
        };
        let pending = self.pending.take();
        let (retained, displaced) = partition_pending(pending, |record| {
            record.tag().is_some_and(|tag| {
                let policy = policy.lock();
                !policy.cancelled(tag) && !policy.owned_by(tag, &self.id)
            })
        });
        self.pending = retained.into();
        self.recompute_pending_estimate();
        if !displaced.is_empty() {
            self.requeue_pendings(displaced).await;
        }
    }

    pub(crate) async fn take_sticky_batch(&mut self) -> Vec<Pending> {
        let shared = Arc::clone(&self.shared);
        loop {
            self.pull_ready();
            self.purge_expired_pending().await;
            self.requeue_displaced_sticky().await;
            if self.pending.is_empty() {
                return Vec::new();
            }
            let mut sealed: Option<(bool, u128, Vec<Pending>)> = None;
            let mut singleton: Option<Pending> = None;
            let counted = {
                let cluster = shared.cluster.lock();
                let Some(policy) = &shared.sticky else {
                    return Vec::new();
                };
                let mut policy = policy.lock();
                // Every committed admission is now visible. Holding the policy
                // lock prevents extending a tail while its actual drain seals it.
                self.pull_ready();
                let Some(tag) = self.pending.first().and_then(|p| p.tag()) else {
                    return Vec::new();
                };
                if tag.id == 0 {
                    if policy.cancelled(tag)
                        || (policy.owned_by(tag, &self.id) && policy.members(tag) <= 1)
                    {
                        let _cancelled = policy.cancelled(tag);
                        policy.drain(tag, &cluster);
                        let Some(pending) = self.pending.pop_first() else {
                            return Vec::new();
                        };
                        self.pending_estimate =
                            self.pending_estimate.saturating_sub(pending.wire_size());
                        singleton = Some(pending);
                    }
                    None
                } else {
                    Some((
                        tag,
                        policy.members(tag),
                        policy.cancelled(tag),
                        policy.owned_by(tag, &self.id),
                    ))
                }
            };
            if let Some(pending) = singleton {
                let deadline = pending.deadline;
                self.refresh_earliest_deadline(deadline);
                return vec![pending];
            }
            if let Some((tag, members, cancelled, owned)) = counted {
                let count = count_sticky_id(&self.pending, tag.id);
                if cancelled || (owned && count >= members) {
                    let cluster = shared.cluster.lock();
                    let Some(policy) = &shared.sticky else {
                        return Vec::new();
                    };
                    let mut policy = policy.lock();
                    let still = self.pending.first().and_then(|p| p.tag()) == Some(tag)
                        && (policy.cancelled(tag)
                            || (policy.owned_by(tag, &self.id) && count >= policy.members(tag)));
                    if still {
                        let cancelled = policy.cancelled(tag);
                        policy.drain(tag, &cluster);
                        let pending = self.pending.take();
                        sealed = Some((cancelled, tag.id, pending));
                    }
                }
            }
            if let Some((cancelled, tag_id, pending)) = sealed {
                let (retained, mut batch) = partition_pending(pending, |record| {
                    record.tag().is_some_and(|member| member.id == tag_id)
                });
                self.pending = retained.into();
                self.recompute_pending_estimate();
                if cancelled {
                    self.fail_kept_batch(batch, Error::Timeout).await;
                    continue;
                }
                batch.sort_by_key(|p| p.tag().map_or(0, |tag| tag.index));
                return batch;
            }
            // A retry may be in transit or expire in another actor. Its terminal
            // callback shrinks membership and wakes this wait. No busy linger loop.
            let notified = shared.cache_nudge.notified();
            tokio::pin!(notified);
            let rest = self
                .earliest_pending_deadline()
                .map_or(Duration::from_millis(10), |deadline| {
                    deadline.saturating_duration_since(Instant::now())
                });
            tokio::select! {
                n = self.data.take_many(&mut self.pending.received, Demand::ANY) => {
                    if n == 0 { return Vec::new(); }
                    self.accept_received();
                }
                _ = notified => {}
                _ = tokio::time::sleep(rest.min(Duration::from_millis(10))) => {}
            }
        }
    }

    fn record_expired(&self, pending: &Pending, now: Instant) -> bool {
        now >= pending.deadline
            || pending.tag().is_some_and(|tag| {
                self.shared
                    .sticky
                    .as_ref()
                    .is_some_and(|policy| policy.lock().cancelled(tag))
            })
    }

    pub(crate) async fn purge_expired_pending(&mut self) {
        if self.pending.is_empty() {
            return;
        }
        let now = Instant::now();
        // Only a sticky cohort can end before its deadline.
        if self.shared.sticky.is_none() && self.earliest_deadline.is_some_and(|due| now < due) {
            return;
        }
        if !self.pending.iter().any(|p| self.record_expired(p, now)) {
            return;
        }
        // Survivors stay in order.
        let (kept, expired) =
            partition_pending(self.pending.take(), |p| self.record_expired(p, now));
        self.pending = kept.into();
        self.recompute_pending_estimate();
        if !expired.is_empty() {
            self.fail_kept_batch(expired, Error::Timeout).await;
        }
    }

    pub(crate) fn earliest_pending_deadline(&self) -> Option<Instant> {
        self.earliest_deadline
    }

    /// Delay until the worker should wake for linger or a delivery deadline.
    ///
    /// An elapsed linger on a partial batch used to report zero. That sleep is
    /// ready immediately, so the biased worker select never yields and a later
    /// record cannot arrive.
    pub(crate) fn worker_wake_delay(
        linger: Duration,
        linger_start: Option<Instant>,
        deadline: Option<Instant>,
        now: Instant,
    ) -> Option<Duration> {
        let linger_left = linger_start.map(|start| {
            let elapsed = now.saturating_duration_since(start);
            linger.saturating_sub(elapsed)
        });
        let until_deadline = deadline.map(|deadline| deadline.saturating_duration_since(now));
        let delay = match (linger_left, until_deadline) {
            (Some(left), Some(until)) if left.is_zero() => until,
            (Some(left), Some(until)) => left.min(until),
            (Some(left), None) => left,
            (None, Some(until)) => until,
            (None, None) => return None,
        };
        if delay.is_zero() {
            None
        } else {
            Some(delay)
        }
    }

    pub(crate) fn new_linger_start(&self) -> Option<Instant> {
        self.pending.first().map(|first| {
            // retry_one already waited for the retry backoff. A new worker
            // must not charge the same record another full linger interval.
            if first.retry > 0 {
                first.queued_at
            } else {
                Instant::now()
            }
        })
    }

    fn linger_expired(&self, start: Option<Instant>) -> bool {
        let linger = self.shared.cfg.linger;
        if self.pending.fresh_len() == 0 {
            return false;
        }
        if linger.is_zero() {
            return true;
        }
        start.map(|s| s.elapsed() >= linger).unwrap_or(false)
    }

    pub(crate) fn can_fire(&self, linger_start: Option<Instant>) -> bool {
        if self.pending.is_empty() {
            return false;
        }
        if self.in_flight.len() >= self.shared.cfg.max_in_flight
            || self.throttle.remaining().is_some()
        {
            return false;
        }
        if !self.sticky_complete() {
            return false;
        }
        if self.has_sequenced() || self.conn.is_closed() {
            return true;
        }
        // Zero linger is ready as soon as a record is queued. Checking it
        // first skips a size scan of the whole pending queue.
        self.linger_expired(linger_start) || self.queued_batch_ready()
    }
}

#[cfg(test)]
mod tests;
