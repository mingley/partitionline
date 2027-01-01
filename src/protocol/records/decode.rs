//! Decoding record batches.

use super::batch::RecordBatch;
use super::budget::{DecodeMetadataBudget, MAX_INITIAL_RECORD_SLOTS};
use super::compression::Compression;
use super::decode_record::decode_record_from_bytes_mode;
use super::encoded_batch::EncodedBatch;
use super::framing::{
    complete_batch_len, count_framed_batches_from, take_checked_batch, BATCH_PREFIX,
};
use super::record::Record;
use super::DEFAULT_MAX_RECORD_BATCH_DECODE_BYTES;
use crate::error::{Error, Result};
use crate::protocol::buf;
use bytes::{Buf, Bytes};

/// Decode zero or more consecutive magic-v2 batches until the buffer is too short,
/// enforcing [`DEFAULT_MAX_RECORD_BATCH_DECODE_BYTES`] during decompression.
pub fn decode_record_batches<B: Buf>(buf: &mut B) -> Result<Vec<RecordBatch>> {
    decode_record_batches_with_limit(buf, DEFAULT_MAX_RECORD_BATCH_DECODE_BYTES)
}

/// Decode zero or more consecutive magic-v2 batches until the buffer is too short,
/// enforcing an explicit decoded-byte ceiling during decompression.
pub fn decode_record_batches_with_limit<B: Buf>(
    buf: &mut B,
    max_decode_bytes: usize,
) -> Result<Vec<RecordBatch>> {
    let mut metadata = DecodeMetadataBudget::for_wire_limit(max_decode_bytes);
    decode_record_batches_with_budget(buf, max_decode_bytes, &mut metadata)
}

/// Decode batches while charging their retained metadata to a response budget.
pub(crate) fn decode_record_batches_with_budget<B: Buf>(
    buf: &mut B,
    max_decode_bytes: usize,
    metadata: &mut DecodeMetadataBudget,
) -> Result<Vec<RecordBatch>> {
    let mut out = Vec::new();
    // Counting stops after 64 KiB, so a long run of batches is not walked
    // in full before the first one is decoded.
    let chunk = buf.chunk();
    if chunk.len() == buf.remaining() {
        if let Ok((count, next)) = count_framed_batches_from(chunk, 0, 64 * 1024) {
            if count > 1 && chunk.len() - next < BATCH_PREFIX {
                metadata.reserve(&mut out, count)?;
            }
        }
    }
    decode_batches_into(&mut out, buf, max_decode_bytes, metadata)?;
    Ok(out)
}

fn decode_batches_into<B: Buf>(
    out: &mut Vec<RecordBatch>,
    buf: &mut B,
    max_decode_bytes: usize,
    metadata: &mut DecodeMetadataBudget,
) -> Result<()> {
    while buf.remaining() >= BATCH_PREFIX {
        let Some(prefix) = buf.chunk().first_chunk() else {
            // The prefix spans two chunks, so join what is left.
            let mut rest = buf.copy_to_bytes(buf.remaining());
            return decode_batches_into(out, &mut rest, max_decode_bytes, metadata);
        };
        if complete_batch_len(prefix, buf.remaining())?.is_none() {
            break;
        }
        let batch = take_checked_batch(buf)?;
        let batch = decode_checked_batch::<true>(batch, max_decode_bytes, Vec::new(), metadata)?;
        metadata.reserve_one(out, 4, usize::MAX)?;
        out.push(batch);
    }
    Ok(())
}

/// Decode one magic-v2 batch (CRC32-C checked), enforcing [`DEFAULT_MAX_RECORD_BATCH_DECODE_BYTES`].
///
/// Nested records match Java `DefaultRecord.readFrom`: a negative header
/// count, a header count larger than remaining bytes, a negative header
/// key size, a declared body larger than remaining, and leftover payload
/// bytes after headers use the Java `InvalidRecordException` messages.
/// Batch record-count checks match Java `DefaultRecordBatch.RecordIterator`
/// (`Found invalid record count`, leftover records after the declared
/// count, premature EOF when the count is larger than the payload).
/// Size and CRC checks match Java `DefaultRecordBatch.ensureValid`.
pub fn decode_record_batch<B: Buf>(buf: &mut B) -> Result<RecordBatch> {
    decode_record_batch_with_limit(buf, DEFAULT_MAX_RECORD_BATCH_DECODE_BYTES)
}

/// Decode one magic-v2 batch (CRC32-C checked), enforcing an explicit decoded-byte ceiling.
///
/// This wire codec follows Java's signed wrapping arithmetic for record offsets
/// and timestamps. The consumer's internal decode path separately rejects
/// arithmetic overflow before applying records to positions or storage.
/// Record and header vector capacity has a separate aggregate ceiling of twice
/// `max_decode_bytes`, with a 64 KiB floor and a 128 MiB maximum. Payload and
/// copied header-key bytes are accounted for by the decoded-byte ceiling.
pub fn decode_record_batch_with_limit<B: Buf>(
    buf: &mut B,
    max_decode_bytes: usize,
) -> Result<RecordBatch> {
    let mut metadata = DecodeMetadataBudget::for_wire_limit(max_decode_bytes);
    let batch = take_checked_batch(buf)?;
    decode_checked_batch::<true>(batch, max_decode_bytes, Vec::new(), &mut metadata)
}

/// Decode one batch, refilling `records` when that buffer already has room.
pub(crate) fn decode_record_batch_reusing<B: Buf>(
    buf: &mut B,
    max_decode_bytes: usize,
    records: Vec<Record>,
) -> Result<RecordBatch> {
    let mut metadata = DecodeMetadataBudget::for_wire_limit(max_decode_bytes);
    let batch = take_checked_batch(buf)?;
    decode_checked_batch::<false>(batch, max_decode_bytes, records, &mut metadata)
}

/// Decode a batch that [`take_checked_batch`] already framed and checked.
///
/// `WIRE_WRAP` keeps Java's wrapping offsets and timestamps instead of
/// rejecting overflow. `metadata` is only charged on success.
fn decode_checked_batch<const WIRE_WRAP: bool>(
    batch: EncodedBatch,
    max_decode_bytes: usize,
    records: Vec<Record>,
    metadata: &mut DecodeMetadataBudget,
) -> Result<RecordBatch> {
    let mut start = BatchStart::read(batch)?;
    start.section = start
        .compression
        .decompress_section(start.section, max_decode_bytes)?;
    let mut open = OpenBatch::new(start, records, *metadata)?;
    open.pull::<WIRE_WRAP>(usize::MAX)?;
    open.finish(metadata)
}

/// Like [`decode_checked_batch`], letting other tasks run during long batches.
pub(super) async fn decode_checked_batch_yielding(
    batch: EncodedBatch,
    max_decode_bytes: usize,
    metadata: &mut DecodeMetadataBudget,
) -> Result<RecordBatch> {
    let mut start = BatchStart::read(batch)?;
    start.section = start
        .compression
        .decompress_section_async(start.section, max_decode_bytes)
        .await?;
    let mut open = OpenBatch::new(start, Vec::new(), *metadata)?;
    loop {
        open.pull::<false>(8 * 1024)?;
        if open.remaining == 0 {
            return open.finish(metadata);
        }
        tokio::task::yield_now().await;
    }
}

/// A batch header and the record section after it.
struct BatchStart {
    /// The header fields. Its records are still empty.
    batch: RecordBatch,
    compression: Compression,
    count: usize,
    section: Bytes,
}

impl BatchStart {
    fn read(encoded: EncodedBatch) -> Result<Self> {
        let mut body = encoded.body;
        let partition_leader_epoch = buf::get_i32(&mut body)?;
        let magic = buf::get_i8(&mut body)?;
        let _crc = buf::get_u32(&mut body)?;
        let attributes = buf::get_i16(&mut body)?;
        let compression = Compression::from_attributes(attributes)?;
        let _last_offset_delta = buf::get_i32(&mut body)?;
        let batch = RecordBatch {
            base_offset: encoded.base_offset,
            partition_leader_epoch,
            attributes,
            base_timestamp: buf::get_i64(&mut body)?,
            max_timestamp: buf::get_i64(&mut body)?,
            producer_id: buf::get_i64(&mut body)?,
            producer_epoch: buf::get_i16(&mut body)?,
            base_sequence: buf::get_i32(&mut body)?,
            records: Vec::new(),
        };
        let count = buf::get_i32(&mut body)?;
        if count < 0 {
            return Err(Error::protocol(format!(
                "Found invalid record count {count} in magic v{magic} batch"
            )));
        }
        Ok(Self {
            batch,
            compression,
            count: buf::usize_from_i32(count)?,
            section: body,
        })
    }
}

/// A batch whose records are being decoded.
struct OpenBatch {
    batch: RecordBatch,
    /// Records that are not decoded yet.
    section: Bytes,
    remaining: usize,
    metadata: DecodeMetadataBudget,
}

impl OpenBatch {
    fn new(
        start: BatchStart,
        mut records: Vec<Record>,
        mut metadata: DecodeMetadataBudget,
    ) -> Result<Self> {
        // The count must fit the metadata budget. A count that the section
        // cannot hold is not rejected here: Java first reports errors in
        // earlier records, then the premature end.
        metadata.require::<Record>(start.count)?;
        records.clear();
        if metadata.charge::<Record>(records.capacity()).is_err() {
            records = Vec::new();
        }
        // A record takes at least seven bytes. That bounds the first
        // allocation, and a power-of-two cap suits the later doubling.
        let most = if records.capacity() == 0 {
            MAX_INITIAL_RECORD_SLOTS
        } else {
            64
        };
        let initial = start.count.min(most).min(start.section.len() / 7);
        metadata.reserve(&mut records, initial)?;
        Ok(Self {
            batch: RecordBatch {
                records,
                ..start.batch
            },
            section: start.section,
            remaining: start.count,
            metadata,
        })
    }

    /// Decode up to `limit` more records.
    fn pull<const WIRE_WRAP: bool>(&mut self, limit: usize) -> Result<()> {
        for _ in 0..limit.min(self.remaining) {
            if self.section.is_empty() {
                return Err(Error::protocol(
                    "Incorrect declared batch size, premature EOF reached",
                ));
            }
            let record = decode_record_from_bytes_mode::<WIRE_WRAP>(
                &mut self.section,
                self.batch.base_offset,
                self.batch.base_timestamp,
                &mut self.metadata,
            )?;
            let records = &mut self.batch.records;
            let total = records.len().saturating_add(self.remaining);
            self.metadata.reserve_one(records, 64, total)?;
            records.push(record);
            self.remaining -= 1;
        }
        Ok(())
    }

    /// Return the fully decoded batch and charge its metadata.
    fn finish(self, metadata: &mut DecodeMetadataBudget) -> Result<RecordBatch> {
        if !self.section.is_empty() {
            return Err(Error::protocol(
                "Incorrect declared batch size, records still remaining in file",
            ));
        }
        *metadata = self.metadata;
        Ok(self.batch)
    }
}

#[cfg(test)]
mod tests;
