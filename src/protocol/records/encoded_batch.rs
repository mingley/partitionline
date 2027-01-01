//! A checked batch whose records are not decoded yet.

use super::batch::RecordBatch;
use super::budget::DecodeMetadataBudget;
use super::decode::decode_checked_batch_yielding;
use super::short_keys::{
    pull_short_visit, try_plain_short_key, ShortKeyBatch, ShortKeyRecord, ShortPull, ShortVisit,
};
use super::timestamp_type::TimestampType;
use super::{
    ATTR_COMPRESSION_CODEC, ATTR_CONTROL, ATTR_TRANSACTIONAL, DEFAULT_MAX_RECORD_BATCH_DECODE_BYTES,
};
use crate::error::Result;
use bytes::Bytes;

/// One framed, CRC-checked magic-v2 batch whose records are decoded (and
/// decompressed) only when asked.
#[derive(Clone, Debug)]
pub(crate) struct EncodedBatch {
    pub(super) base_offset: i64,
    pub(super) attributes: i16,
    pub(super) body: Bytes,
}

impl EncodedBatch {
    /// A one-byte body for tests that need many batches.
    #[cfg(test)]
    pub(crate) fn test_tiny() -> Self {
        Self {
            base_offset: 0,
            attributes: 0,
            body: bytes::Bytes::from_static(b"x"),
        }
    }

    /// Batch attribute transactional bit.
    pub(crate) fn is_transactional(&self) -> bool {
        self.attributes & ATTR_TRANSACTIONAL != 0
    }

    /// Batch attribute control bit.
    pub(crate) fn is_control_batch(&self) -> bool {
        self.attributes & ATTR_CONTROL != 0
    }

    /// Decode without consuming the framed body, yielding for long batches and
    /// charging metadata to the budget shared across the enclosing response.
    pub(crate) async fn decode_shared_cooperative_with_budget(
        &self,
        metadata: &mut DecodeMetadataBudget,
    ) -> Result<RecordBatch> {
        decode_checked_batch_yielding(
            self.clone(),
            DEFAULT_MAX_RECORD_BATCH_DECODE_BYTES,
            metadata,
        )
        .await
    }

    /// Visit uncompressed records whose keys are at most 24 bytes.
    ///
    /// Returns [`None`] when the batch is not that shape. The callback may
    /// already have run; the caller discards those records and uses
    /// [`Self::decode_shared_cooperative_with_budget`].
    #[cfg(test)]
    pub(crate) fn try_visit_short_keys(
        &self,
        mut on_record: impl FnMut(ShortKeyRecord, &ShortKeyBatch),
    ) -> Result<Option<ShortKeyBatch>> {
        let Some(mut visit) = self.start_short_visit() else {
            return Ok(None);
        };
        match pull_short_visit(&mut visit, usize::MAX, &mut on_record)? {
            ShortPull::Done => Ok(Some(visit.meta)),
            ShortPull::Mismatch | ShortPull::More => Ok(None),
        }
    }

    /// Visit short-key records with their batch metadata, yielding on long batches.
    /// A mismatch after a partial visit requires the caller to discard those records.
    pub(crate) async fn try_visit_short_keys_cooperative(
        &self,
        mut on_record: impl FnMut(ShortKeyRecord, &ShortKeyBatch),
    ) -> Result<Option<ShortKeyBatch>> {
        let Some(mut visit) = self.start_short_visit() else {
            return Ok(None);
        };
        loop {
            match pull_short_visit(&mut visit, 8 * 1024, &mut on_record)? {
                ShortPull::More => tokio::task::yield_now().await,
                ShortPull::Done => return Ok(Some(visit.meta)),
                ShortPull::Mismatch => return Ok(None),
            }
        }
    }

    /// Verify a contiguous, ordinary batch without allocating record objects
    /// or sharing payload slices. A different layout takes the full decoder.
    pub(crate) async fn checked_plain_end(&self, start: i64, visible_end: i64) -> Option<i64> {
        let end = self.header_exclusive_end()?;
        if self.base_offset != start
            || end <= start
            || end > visible_end
            || self.is_control_batch()
            || self.is_transactional()
        {
            return None;
        }
        let mut visit = self.start_short_visit()?;
        if i64::try_from(visit.left).ok()? != end.checked_sub(start)? {
            return None;
        }
        let mut next = start;
        for i in 0..visit.left {
            let record = try_plain_short_key::<false>(
                visit.source,
                &mut visit.at,
                start,
                visit.base_timestamp,
            )?;
            if record.offset != next {
                return None;
            }
            next = next.checked_add(1)?;
            if i % (8 * 1024) == 8 * 1024 - 1 {
                tokio::task::yield_now().await;
            }
        }
        (visit.at == visit.source.len()).then_some(end)
    }

    /// Framing already validated the codec. An uncompressed batch must
    /// have at least one byte of record data per declared record.
    pub(super) fn plain_header(&self) -> Option<(&[u8; 49], usize)> {
        if self.attributes & ATTR_COMPRESSION_CODEC != 0 {
            return None;
        }
        let (header, records) = self.body.split_first_chunk::<49>()?;
        let count = usize::try_from(i32::from_be_bytes(*header.last_chunk()?)).ok()?;
        // Keep the same record-data limit as the full uncompressed decoder.
        (count <= records.len() && records.len() <= DEFAULT_MAX_RECORD_BATCH_DECODE_BYTES)
            .then_some((header, count))
    }

    pub(super) fn start_short_visit(&self) -> Option<ShortVisit<'_>> {
        // The checked body starts at partitionLeaderEpoch. Skip the CRC,
        // offset delta and producer fields the visitor does not need.
        let (header, count) = self.plain_header()?;
        Some(ShortVisit {
            source: &self.body,
            at: header.len(),
            base_offset: self.base_offset,
            base_timestamp: i64::from_be_bytes(header.get(15..23)?.try_into().ok()?),
            left: count,
            meta: ShortKeyBatch {
                partition_leader_epoch: i32::from_be_bytes(*header.first_chunk()?),
                timestamp_type: TimestampType::from_attributes(self.attributes),
                max_timestamp: i64::from_be_bytes(header.get(23..31)?.try_into().ok()?),
            },
        })
    }

    /// Offset after this batch, from the header `lastOffsetDelta`.
    ///
    /// Compaction deletes tail records and still writes the original batch end
    /// into that field. `None` when the header is short or the sum does not fit
    /// in `i64`.
    pub(crate) fn header_exclusive_end(&self) -> Option<i64> {
        let delta = i32::from_be_bytes(*self.body.get(11..)?.first_chunk()?);
        self.base_offset
            .checked_add(i64::from(delta))?
            .checked_add(1)
    }

    /// Whether the declared offset range fits below an exclusive visibility boundary.
    pub(crate) fn wholly_before(&self, header_end: Option<i64>, boundary: i64) -> bool {
        header_end.is_some_and(|end| self.base_offset < end && end <= boundary)
    }

    /// Leader epoch from the batch header.
    pub(crate) fn leader_epoch(&self) -> Option<i32> {
        self.body.first_chunk().copied().map(i32::from_be_bytes)
    }

    /// Offset prefix plus the framed body. Used to cap retained fetch bytes.
    pub(crate) fn framed_len(&self) -> usize {
        self.body.len().saturating_add(12)
    }

    /// Declared record count from the batch header, or zero when the header
    /// is short or the count is negative. Does not decode records.
    pub(crate) fn declared_count(&self) -> usize {
        self.body
            .get(45..)
            .and_then(|tail| tail.first_chunk())
            .and_then(|count| usize::try_from(i32::from_be_bytes(*count)).ok())
            .unwrap_or(0)
    }

    /// How many `FetchedRecord` slots a caller can reserve without trusting
    /// a count the decoder would reject.
    ///
    /// Compressed batches return zero (the inflated count is only known after
    /// decompression). An uncompressed count larger than the records section
    /// returns zero so a hostile header cannot reserve more slots than a
    /// successful decode would allocate.
    pub(crate) fn reserve_hint(&self) -> usize {
        self.plain_header().map_or(0, |(_, count)| count)
    }
}

#[cfg(test)]
mod tests;
