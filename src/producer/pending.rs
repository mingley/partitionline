//! Records that wait for an acknowledgement.

use super::record::{ProduceRecord, RecordMetadata};
use super::sticky::StickyRecordPermit;
use crate::error::Result;
use crate::partitioner::StickyTag;
use crate::producer::worker::queue::Queued;
use std::time::{Duration, Instant};
use tokio::sync::oneshot;

pub(crate) struct Pending {
    /// Present only with a batching partitioner.
    pub(crate) sticky: Option<Box<StickyMember>>,
    pub(crate) rec: ProduceRecord,
    pub(crate) size: RecordSize,
    pub(crate) tx: Option<oneshot::Sender<Result<RecordMetadata>>>,
    /// Counts every record of the partition under one epoch and never wraps, so
    /// sequences can be compared. [`wire_sequence`] is what the broker sees.
    pub(crate) seq: Option<i64>,
    pub(crate) batch_base_seq: Option<i64>,
    pub(crate) batch_len: usize,
    /// [`Shared::epoch_gen`] observed when the sequence was assigned. A
    /// mismatch means a producer-epoch bump (or identity renewal) happened
    /// while this batch was retained, so the stale sequence must be
    /// re-assigned before the next Produce (KL03-09).
    pub(crate) epoch_gen: u64,
    pub(crate) deadline: Instant,
    pub(crate) queued_at: Instant,
    /// Failed Produce attempts so far. The first retry sleeps
    /// [`ProducerConfig::retry_backoff`].
    pub(crate) retry: u32,
    /// Produce v10+ CurrentLeader already patched cluster metadata.
    pub(crate) skip_meta_refresh: bool,
    pub(crate) retry_after: Instant,
}

/// A record's place in a sticky batch, and the slot it holds until it settles.
#[derive(Default)]
pub(crate) struct StickyMember {
    pub(crate) _record: Option<StickyRecordPermit>,
    pub(crate) tag: Option<StickyTag>,
}

/// Sizes of a record, measured once when it is accepted.
#[derive(Clone, Copy, Default)]
pub(crate) struct RecordSize {
    /// Key, value and header bytes, as counted against `buffer_memory`.
    pub(crate) payload: u64,
    /// Upper bound of the encoded record, as counted against `batch_bytes`.
    pub(crate) wire: usize,
}

impl Pending {
    pub(crate) fn new(
        rec: ProduceRecord,
        size: RecordSize,
        tx: Option<oneshot::Sender<Result<RecordMetadata>>>,
        epoch_gen: u64,
        now: Instant,
        delivery_timeout: Duration,
    ) -> Self {
        Self {
            sticky: None,
            rec,
            size,
            tx,
            seq: None,
            batch_base_seq: None,
            batch_len: 1,
            epoch_gen,
            deadline: now + delivery_timeout,
            queued_at: now,
            retry: 0,
            skip_meta_refresh: false,
            retry_after: now,
        }
    }

    pub(crate) fn tag(&self) -> Option<StickyTag> {
        self.sticky.as_ref().and_then(|member| member.tag)
    }

    pub(crate) fn set_tag(&mut self, tag: Option<StickyTag>) {
        self.sticky.get_or_insert_default().tag = tag;
    }

    pub(crate) fn wire_size(&self) -> usize {
        self.size.wire
    }
}

impl Queued for Pending {
    fn weight(&self) -> usize {
        self.size.wire
    }

    /// A retried record may complete a batch or be due before the ones ahead.
    fn urgent(&self) -> bool {
        self.retry > 0 || self.batch_base_seq.is_some()
    }
}

/// Split `pending` into `(kept, taken)`, preserving order in each side.
///
/// `take` selects the second list.
pub(crate) fn partition_pending<F>(
    pending: Vec<Pending>,
    mut take: F,
) -> (Vec<Pending>, Vec<Pending>)
where
    F: FnMut(&Pending) -> bool,
{
    let Some(first) = pending.first() else {
        return (pending, Vec::new());
    };
    let first_taken = take(first);
    let mut prefix = 1usize;
    for record in pending.iter().skip(1) {
        if take(record) != first_taken {
            break;
        }
        prefix += 1;
    }
    // Sticky ownership often leaves the entire queue on one side. Return its
    // allocation directly. A mixed queue still evaluates the predicate once
    // per record, in the same order.
    if prefix == pending.len() {
        return if first_taken {
            (Vec::new(), pending)
        } else {
            (pending, Vec::new())
        };
    }
    let mut records = pending.into_iter();
    let mut same = Vec::with_capacity(prefix);
    same.extend(records.by_ref().take(prefix));
    let other: Vec<_> = records.next().into_iter().collect();
    let (mut kept, mut taken) = if first_taken {
        (other, same)
    } else {
        (same, other)
    };
    for record in records {
        if take(&record) {
            taken.push(record);
        } else {
            kept.push(record);
        }
    }
    (kept, taken)
}

/// Move records off `pendings` in order, leaving its allocation in place.
///
/// Each slice is taken from the tail and the slices are restored to front-to-back
/// order.
pub(crate) fn detach_pending_chunks(pendings: &mut Vec<Pending>) -> Vec<Vec<Pending>> {
    let mut chunks = Vec::new();
    while !pendings.is_empty() {
        let start = pendings.len().saturating_sub(512);
        chunks.push(pendings.split_off(start));
    }
    chunks.reverse();
    chunks
}

pub(crate) fn sum_pending_bytes(pendings: &[Pending]) -> u64 {
    pendings.iter().fold(0u64, |total, pending| {
        total.saturating_add(pending.size.payload)
    })
}
