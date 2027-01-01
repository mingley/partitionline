//! Sequence numbers of idempotent batches.

use super::pending::Pending;
use super::shared::Shared;
use crate::error;
use crate::protocol::records::RecordBatch;
use std::collections::HashMap;
use std::sync::atomic::Ordering;
use std::sync::Arc;

pub(crate) type SequenceMap = HashMap<Arc<str>, HashMap<i32, i64>>;

/// A sequence as brokers count it: 0 follows [`i32::MAX`].
pub(crate) fn wire_sequence(sequence: i64) -> i32 {
    i32::try_from(sequence & i64::from(i32::MAX)).unwrap_or(0)
}

impl Shared {
    /// Start a partition's sequences at zero under a new epoch.
    ///
    /// Brokers track the epoch of an idempotent producer per partition, so the
    /// others keep theirs. A retry there can still be recognized as a duplicate.
    /// False when no epoch is left.
    pub(crate) fn restart_partition(&self, topic: &Arc<str>, partition: i32) -> bool {
        let mut restarts = self.restarts.lock();
        let next = sequence_at(&restarts, topic, partition) + 1;
        let epoch = i64::from(self.producer_epoch.load(Ordering::SeqCst));
        if epoch < 0 || epoch + next > i64::from(i16::MAX) {
            return false;
        }
        let mut seqs = self.seqs.lock();
        if let Some(parts) = seqs.get_mut(topic) {
            let _ = parts.remove(&partition);
        }
        let _ = restarts
            .entry(Arc::clone(topic))
            .or_default()
            .insert(partition, next);
        true
    }

    /// Whether the broker rejected this batch only because of another batch.
    ///
    /// A pipelined batch arrives before its predecessor is retried, so the
    /// broker sees a sequence gap that the retry will fill. A batch sent before
    /// an epoch bump takes a new sequence on its next send. Either way the
    /// rejected records were not appended. A gap with nothing left to fill it is
    /// a real failure.
    pub(crate) fn sequence_rejection_is_transient(
        &self,
        code: i16,
        topic: &str,
        partition: i32,
        pendings: &[Pending],
    ) -> bool {
        // A broker that forgot the producer rejects everything in flight. Only the
        // oldest batch restarts the partition; the others follow it.
        let out_of_order = code == error::OUT_OF_ORDER_SEQUENCE_NUMBER
            || (code == error::UNKNOWN_PRODUCER_ID && self.cfg.transactional_id.is_none());
        if !out_of_order && code != error::INVALID_PRODUCER_EPOCH {
            return false;
        }
        let Some((first, base)) = pendings.first().and_then(|p| p.seq.map(|seq| (p, seq))) else {
            return false;
        };
        if first.epoch_gen != self.generation(topic, partition) {
            return self.cfg.transactional_id.is_none();
        }
        out_of_order && base > self.settled.lock().next(first.epoch_gen, topic, partition)
    }

    /// Whether every batch before `first`'s is settled or was sent ahead of it on
    /// the connection that sent through `sent`.
    ///
    /// A broker remembers only the last few batches of a producer. A newer batch
    /// that overtook a retry could push the retried one out of that memory, and
    /// the broker would then reject records it had already stored.
    pub(crate) fn may_send(&self, sent: &SettledSequences, first: &Pending) -> bool {
        let (Some(base), Some(partition)) = (first.batch_base_seq, first.rec.partition) else {
            return true;
        };
        let topic = first.rec.topic.as_ref();
        // A superseded epoch means the batch takes new sequences first.
        first.epoch_gen != self.generation(topic, partition)
            || base <= sent.next(first.epoch_gen, topic, partition)
            || base <= self.settled.lock().next(first.epoch_gen, topic, partition)
    }

    /// Record that sequences through `last` need no further attempt.
    pub(crate) fn settle_sequence(&self, last: &Pending) {
        if let (Some(seq), Some(partition)) = (last.seq, last.rec.partition) {
            self.settled
                .lock()
                .settle(last.epoch_gen, &last.rec.topic, partition, seq);
        }
    }
}

pub(crate) fn sequence_at(map: &SequenceMap, topic: &str, partition: i32) -> i64 {
    let parts = map.get(topic);
    parts
        .and_then(|parts| parts.get(&partition))
        .copied()
        .unwrap_or(0)
}

/// The next sequence per partition that has no unsettled batch before it, with
/// the [`Pending::epoch_gen`] it belongs to. A newer one starts over.
#[derive(Default)]
pub(crate) struct SettledSequences(HashMap<Arc<str>, HashMap<i32, (u64, i64)>>);

impl SettledSequences {
    pub(crate) fn next(&self, epoch_gen: u64, topic: &str, partition: i32) -> i64 {
        self.0
            .get(topic)
            .and_then(|parts| parts.get(&partition))
            .filter(|(current, _)| *current == epoch_gen)
            .map_or(0, |(_, next)| *next)
    }

    pub(crate) fn forget(&mut self, topic: &str, partition: i32) {
        if let Some(parts) = self.0.get_mut(topic) {
            let _ = parts.remove(&partition);
        }
    }

    pub(crate) fn settle(
        &mut self,
        epoch_gen: u64,
        topic: &Arc<str>,
        partition: i32,
        sequence: i64,
    ) {
        if !self.0.contains_key(topic) {
            let _ = self.0.insert(Arc::clone(topic), HashMap::new());
        }
        if let Some(parts) = self.0.get_mut(topic) {
            let next = (epoch_gen, sequence.saturating_add(1));
            let current = parts.entry(partition).or_insert(next);
            // A newer epoch_gen wins whatever its sequence is.
            *current = (*current).max(next);
        }
    }
}

/// Drop sequences assigned under a superseded producer epoch.
///
/// A retained batch whose sequence was assigned under a superseded epoch (shared
/// epoch bump or identity renewal while it was pending, in flight, or queued for
/// retry) must drop the stale assignment and re-take a sequence under the current
/// epoch. Sending the old base sequence with the new epoch would fail with
/// `OUT_OF_ORDER_SEQUENCE_NUMBER`; reusing seq zero twice on one partition would
/// silently dedup away a record.
pub(crate) fn refresh_sequence_epoch(pendings: &mut [Pending], epoch_gen: u64) {
    let mut index = 0usize;
    while index < pendings.len() {
        if let Some(pending) = pendings.get_mut(index) {
            if pending.epoch_gen != epoch_gen {
                pending.seq = None;
                pending.batch_base_seq = None;
                pending.batch_len = 1;
                pending.epoch_gen = epoch_gen;
            }
        }
        index = index.saturating_add(1);
    }
}

/// True when every record already has a sequence.
///
/// The first missing sequence returns immediately.
fn sequences_already_assigned(pendings: &[Pending]) -> bool {
    for pending in pendings {
        if pending.seq.is_none() {
            return false;
        }
    }
    true
}

pub(crate) fn stamp_sequences(pendings: &mut [Pending], base: i64) {
    let count = pendings.len();
    let mut index = 0usize;
    while index < pendings.len() {
        if let Some(pending) = pendings.get_mut(index) {
            if pending.seq.is_none() {
                pending.seq = Some(base.saturating_add(i64::try_from(index).unwrap_or(0)));
                pending.batch_base_seq = Some(base);
                pending.batch_len = count;
            }
        }
        index = index.saturating_add(1);
    }
}

pub(crate) fn assign_sequences(groups: &mut [(Arc<str>, i32, Vec<Pending>)], shared: &Shared) {
    if shared.producer_id.load(Ordering::SeqCst) <= RecordBatch::NO_PRODUCER_ID {
        return;
    }
    for (topic, partition, pendings) in groups {
        refresh_sequence_epoch(pendings, shared.generation(topic, *partition));
        if sequences_already_assigned(pendings) {
            continue;
        }
        let base = sequence_of(&mut shared.seqs.lock(), topic, *partition, pendings.len());
        stamp_sequences(pendings, base);
    }
}

fn rewind_sequence(parts: &mut HashMap<i32, i64>, partition: i32, pendings: &[Pending]) {
    let Some(first) = pendings.first() else {
        return;
    };
    let Some(base) = first.seq else {
        return;
    };
    let count = i64::try_from(pendings.len()).unwrap_or(0);
    if let Some(curr) = parts.get_mut(&partition) {
        if *curr == base.saturating_add(count) {
            *curr = base;
        }
    }
}

pub(crate) fn rollback_sequences(
    groups: &[(Arc<str>, i32, Vec<Pending>)],
    producer_id: i64,
    seqs: &parking_lot::Mutex<SequenceMap>,
) {
    if producer_id <= RecordBatch::NO_PRODUCER_ID {
        return;
    }
    let mut g = seqs.lock();
    // A produce batch is one topic. Load that partition map once.
    let one_topic = groups
        .first()
        .is_some_and(|(topic, _, _)| groups.iter().all(|(name, _, _)| Arc::ptr_eq(name, topic)));
    if one_topic {
        let Some(topic) = groups.first().map(|(topic, _, _)| topic.as_ref()) else {
            return;
        };
        let Some(parts) = g.get_mut(topic) else {
            return;
        };
        for (_, partition, pendings) in groups {
            rewind_sequence(parts, *partition, pendings);
        }
        return;
    }
    for (topic, partition, pendings) in groups {
        let Some(parts) = g.get_mut(topic.as_ref()) else {
            continue;
        };
        rewind_sequence(parts, *partition, pendings);
    }
}

fn sequence_in(parts: &mut HashMap<i32, i64>, partition: i32, count: usize) -> i64 {
    let added = i64::try_from(count).unwrap_or(i64::MAX);
    if let Some(slot) = parts.get_mut(&partition) {
        let base = *slot;
        *slot = slot.saturating_add(added);
        return base;
    }
    let _ = parts.insert(partition, added);
    0
}

pub(crate) fn sequence_of(
    map: &mut SequenceMap,
    topic: &Arc<str>,
    partition: i32,
    count: usize,
) -> i64 {
    if let Some(parts) = map.get_mut(topic.as_ref()) {
        return sequence_in(parts, partition, count);
    }
    let added = i64::try_from(count).unwrap_or(i64::MAX);
    let mut parts = HashMap::new();
    let _ = parts.insert(partition, added);
    let _ = map.insert(Arc::clone(topic), parts);
    0
}
