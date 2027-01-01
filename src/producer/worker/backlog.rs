//! Records a worker has accepted but not sent.

use std::collections::VecDeque;
use std::sync::Arc;
use std::time::Instant;

use crate::producer::pending::Pending;
use crate::producer::record::RecordMetadata;
use crate::producer::worker::grouping::ProduceGroups;

/// A receive smaller than this is copied behind the records already queued.
const SMALL_RECEIVE: usize = 64;

/// Accepted records in send order.
///
/// Records stay in the buffers they arrived in until they are sent, so a receive
/// costs the same however much it brings. Records normally arrive in deadline
/// order, so an expiry check looks only at the first one.
#[derive(Default)]
pub(crate) struct PendingQueue {
    /// None of these is empty.
    chunks: VecDeque<VecDeque<Pending>>,
    len: usize,
    /// Some record is due before the one ahead of it, as after a retry.
    unordered: bool,
    /// Landing space for a receive. Empty at other times.
    pub(crate) received: Vec<Pending>,
    /// An emptied chunk, to become the next landing space.
    spare: VecDeque<Pending>,
    /// Batches that already have sequences. New records never join these.
    sequenced: Vec<SequencedBatch>,
}

/// A batch that has its sequences and is waiting to be sent, or sent again.
///
/// After a failed send it comes back record by record. The broker knows it by
/// its first sequence and its length, so it can only be sent whole.
struct SequencedBatch {
    records: Vec<Pending>,
}

impl SequencedBatch {
    fn complete(&self) -> bool {
        self.records
            .first()
            .is_some_and(|first| self.records.len() >= first.batch_len)
    }

    fn same_partition(&self, record: &Pending) -> bool {
        self.records.first().is_some_and(|first| {
            first.rec.partition == record.rec.partition && first.rec.topic == record.rec.topic
        })
    }

    fn holds(&self, record: &Pending) -> bool {
        self.order() == Some((record.epoch_gen, record.batch_base_seq))
            && self.same_partition(record)
    }

    /// Sorts the batches of one partition.
    fn order(&self) -> Option<(u64, Option<i64>)> {
        self.records
            .first()
            .map(|first| (first.epoch_gen, first.batch_base_seq))
    }

    fn wire_size(&self) -> usize {
        self.records
            .iter()
            .fold(0, |total, record| total.saturating_add(record.wire_size()))
    }
}

impl PendingQueue {
    /// True when nothing is held, including sequenced batches.
    pub(crate) fn is_empty(&self) -> bool {
        self.len == 0 && self.sequenced.is_empty()
    }

    /// Records without a sequence.
    pub(crate) fn fresh_len(&self) -> usize {
        self.len
    }

    /// The next record without a sequence.
    pub(crate) fn first(&self) -> Option<&Pending> {
        self.chunks.front()?.front()
    }

    fn last(&self) -> Option<&Pending> {
        self.chunks.back()?.back()
    }

    pub(crate) fn iter(&self) -> impl Iterator<Item = &Pending> {
        let sequenced = self.sequenced.iter().flat_map(|batch| &batch.records);
        sequenced.chain(self.fresh())
    }

    /// Records without a sequence.
    pub(crate) fn fresh(&self) -> impl Iterator<Item = &Pending> {
        self.chunks.iter().flatten()
    }

    /// True when a whole sequenced batch passes `sendable`.
    pub(crate) fn has_sequenced(&self, mut sendable: impl FnMut(&Pending) -> bool) -> bool {
        self.sequenced
            .iter()
            .any(|batch| self.is_next(batch, &mut sendable))
    }

    /// True for a whole batch with no older one of its partition waiting here.
    fn is_next(&self, batch: &SequencedBatch, sendable: &mut impl FnMut(&Pending) -> bool) -> bool {
        batch.complete()
            && batch.records.first().is_some_and(|first| {
                let older = |other: &SequencedBatch| {
                    other.order() < batch.order() && other.same_partition(first)
                };
                sendable(first) && !self.sequenced.iter().any(older)
            })
    }

    /// Hold a whole batch that must wait for the ones before it.
    pub(crate) fn park(&mut self, records: Vec<Pending>) {
        if !records.is_empty() {
            self.sequenced.push(SequencedBatch { records });
        }
    }

    /// The whole sequenced batches of one partition, oldest first.
    pub(crate) fn whole_batches(
        &mut self,
        topic: &Arc<str>,
        partition: i32,
    ) -> Vec<&mut [Pending]> {
        let mut batches: Vec<_> = self
            .sequenced
            .iter_mut()
            .filter(|batch| batch.complete())
            .filter(|batch| {
                batch.records.first().is_some_and(|first| {
                    first.rec.partition == Some(partition) && first.rec.topic == *topic
                })
            })
            .collect();
        batches.sort_by_key(|batch| batch.order());
        batches
            .into_iter()
            .map(|batch| batch.records.as_mut_slice())
            .collect()
    }

    /// Take the oldest whole batch of each partition that passes `sendable`.
    ///
    /// Stops adding batches at `max_bytes`, but takes at least one.
    pub(crate) fn take_sequenced(
        &mut self,
        max_bytes: usize,
        mut sendable: impl FnMut(&Pending) -> bool,
    ) -> ProduceGroups {
        let mut bytes = 0usize;
        let mut chosen = Vec::new();
        for (at, batch) in self.sequenced.iter().enumerate() {
            if !self.is_next(batch, &mut sendable) {
                continue;
            }
            let total = bytes.saturating_add(batch.wire_size());
            if chosen.is_empty() || total <= max_bytes {
                bytes = total;
                chosen.push(at);
            }
        }
        let mut groups = Vec::with_capacity(chosen.len());
        for at in chosen.into_iter().rev() {
            let mut records = self.sequenced.swap_remove(at).records;
            // Two connections may each have returned a part.
            if !records.is_sorted_by_key(|record| record.seq) {
                records.sort_by_key(|record| record.seq);
            }
            if let Some(first) = records.first() {
                let topic = Arc::clone(&first.rec.topic);
                let partition = first
                    .rec
                    .partition
                    .unwrap_or(RecordMetadata::UNKNOWN_PARTITION);
                groups.push((topic, partition, records));
            }
        }
        if groups.len() > 1 {
            return ProduceGroups::Many(groups);
        }
        groups
            .pop()
            .map_or(ProduceGroups::Empty, ProduceGroups::One)
    }

    /// Set aside the received records that belong to a batch sent before.
    ///
    /// Sticky batches are kept together by their own tag.
    fn collect_retries(&mut self) {
        let is_retry = |record: &Pending| record.batch_base_seq.is_some() && record.tag().is_none();
        if !self.received.iter().any(is_retry) {
            return;
        }
        for record in self.received.extract_if(.., |record| is_retry(record)) {
            // They come back in order, so the last batch is the likely one.
            match self
                .sequenced
                .iter_mut()
                .rfind(|batch| batch.holds(&record))
            {
                Some(batch) => batch.records.push(record),
                None => self.sequenced.push(SequencedBatch {
                    records: vec![record],
                }),
            }
        }
    }

    #[cfg(test)]
    pub(crate) fn push(&mut self, pending: Pending) {
        self.received.push(pending);
        self.accept_received();
    }

    /// Queue everything in `received`.
    pub(crate) fn accept_received(&mut self) {
        self.collect_retries();
        let mut last = self.last().map(|last| last.deadline);
        if last.is_none() {
            self.unordered = false;
        }
        for pending in &self.received {
            self.unordered |= last.is_some_and(|last| pending.deadline < last);
            last = Some(pending.deadline);
        }
        self.len = self.len.saturating_add(self.received.len());
        match self.chunks.back_mut() {
            Some(chunk) if self.received.len() < SMALL_RECEIVE => {
                chunk.extend(self.received.drain(..));
            }
            _ if self.received.is_empty() => {}
            _ => {
                let next = Vec::from(std::mem::take(&mut self.spare));
                self.chunks
                    .push_back(std::mem::replace(&mut self.received, next).into());
            }
        }
    }

    pub(crate) fn pop_first(&mut self) -> Option<Pending> {
        let chunk = self.chunks.front_mut()?;
        let first = chunk.pop_front();
        self.len = self.len.saturating_sub(1);
        if chunk.is_empty() {
            if let Some(chunk) = self.chunks.pop_front() {
                if chunk.capacity() > self.spare.capacity() {
                    self.spare = chunk;
                }
            }
        }
        first
    }

    pub(crate) fn take(&mut self) -> Vec<Pending> {
        self.len = 0;
        let mut chunks = std::mem::take(&mut self.chunks).into_iter();
        let sequenced = std::mem::take(&mut self.sequenced);
        if sequenced.is_empty() {
            let mut records = Vec::from(chunks.next().unwrap_or_default());
            records.extend(chunks.flatten());
            return records;
        }
        let mut records: Vec<_> = sequenced
            .into_iter()
            .flat_map(|batch| batch.records)
            .collect();
        records.extend(chunks.flatten());
        records
    }

    /// Free buffers larger than `keep` records. Only for an empty queue.
    pub(crate) fn trim(&mut self, keep: usize) {
        self.spare.shrink_to(keep);
        self.received.shrink_to(keep);
    }

    /// Soonest delivery deadline.
    pub(crate) fn earliest_deadline(&self) -> Option<Instant> {
        if self.unordered || !self.sequenced.is_empty() {
            self.iter().map(|pending| pending.deadline).min()
        } else {
            self.first().map(|pending| pending.deadline)
        }
    }

    /// The record at `index`. The caller may change its deadline.
    #[cfg(test)]
    pub(crate) fn record_mut(&mut self, index: usize) -> &mut Pending {
        self.unordered = true;
        self.chunks.iter_mut().flatten().nth(index).unwrap()
    }
}

impl From<Vec<Pending>> for PendingQueue {
    fn from(records: Vec<Pending>) -> Self {
        let mut queue = Self {
            received: records,
            ..Self::default()
        };
        queue.accept_received();
        queue
    }
}
