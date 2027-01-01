//! Encoding record batches.

use super::batch::RecordBatch;
use super::compression::Compression;
use super::header::Header;
use super::layout::Records;
use super::record::Record;
use super::record_wire::{absolute_offset_delta, encode_record, record_body_size, timestamp_delta};
use super::scratch::{check_count, pack_compressed_batch, CompressScratch};
use super::{MAGIC_V2, OFFSET_OVERFLOW, TIMESTAMP_OVERFLOW};
use crate::error::{Error, Result};
use crate::protocol::buf;
use bytes::{BufMut, BytesMut};

/// One record as borrowed slices for the produce encode path.
#[derive(Clone, Copy)]
pub struct EncodeRecord<'a> {
    /// Timestamp in milliseconds since the Unix epoch.
    pub timestamp: i64,
    /// Optional key.
    pub key: Option<&'a [u8]>,
    /// Optional value.
    pub value: Option<&'a [u8]>,
    /// Record headers.
    pub headers: &'a [Header],
}

impl<'a> EncodeRecord<'a> {
    /// Borrow a [`Record`] for encoding.
    pub fn from_record(rec: &'a Record) -> Self {
        Self {
            timestamp: rec.timestamp,
            key: rec.key.as_deref(),
            value: rec.value.as_deref(),
            headers: &rec.headers,
        }
    }
}

/// Magic-v2 batch header fields used by [`write_record_batch`].
pub struct BatchHeader {
    /// First offset in this batch.
    pub base_offset: i64,
    /// Partition leader epoch, or [`RecordBatch::NO_PARTITION_LEADER_EPOCH`].
    pub partition_leader_epoch: i32,
    /// Attribute bits: compression in the low 3, plus
    /// [`ATTR_TIMESTAMP_TYPE`](super::ATTR_TIMESTAMP_TYPE) / [`ATTR_TRANSACTIONAL`](super::ATTR_TRANSACTIONAL) / [`ATTR_CONTROL`](super::ATTR_CONTROL) /
    /// [`ATTR_DELETE_HORIZON`](super::ATTR_DELETE_HORIZON).
    pub attributes: i16,
    /// Timestamp of the first record (milliseconds since the Unix epoch).
    pub base_timestamp: i64,
    /// Max timestamp among records in this batch.
    pub max_timestamp: i64,
    /// Idempotent / transactional producer id, or [`RecordBatch::NO_PRODUCER_ID`].
    pub producer_id: i64,
    /// Producer epoch, or [`RecordBatch::NO_PRODUCER_EPOCH`].
    pub producer_epoch: i16,
    /// First sequence number in this batch, or [`RecordBatch::NO_SEQUENCE`].
    pub base_sequence: i32,
    /// Number of records that will be written.
    pub count: i32,
}

impl Default for BatchHeader {
    fn default() -> Self {
        Self {
            base_offset: 0,
            partition_leader_epoch: RecordBatch::NO_PARTITION_LEADER_EPOCH,
            attributes: 0,
            base_timestamp: 0,
            max_timestamp: 0,
            producer_id: RecordBatch::NO_PRODUCER_ID,
            producer_epoch: RecordBatch::NO_PRODUCER_EPOCH,
            base_sequence: RecordBatch::NO_SEQUENCE,
            count: 0,
        }
    }
}

/// Encode a [`RecordBatch`] (CRC32-C, optional compression).
///
/// A decoded wire batch whose sequential offsets cross the signed boundary
/// retains Java's wrapping arithmetic. The producer's borrowed-record writer
/// continues to reject overflowing absolute offsets and timestamps.
pub fn encode_record_batch(buf: &mut BytesMut, batch: &RecordBatch) -> Result<()> {
    let result = write_record_batch(
        buf,
        &batch_header_from(batch)?,
        batch.records.iter().map(EncodeRecord::from_record),
    );
    match result {
        Err(error) if is_wire_arithmetic_overflow(&error) && wire_offsets_sequential(batch) => {
            encode_wrapped_batch(buf, batch)
        }
        result => result,
    }
}

/// Encode decoded record offsets and the original header's last-offset delta.
///
/// Record offsets are absolute and must yield strictly increasing, nonnegative
/// i32 deltas from `batch.base_offset` under Java's signed wrapping arithmetic.
/// Supply the original header value from [`RecordBatch::encoded_last_offset_delta`]
/// to preserve compacted or sparse batches. [`encode_record_batch`] retains its
/// sequential builder behavior. Errors leave the caller's buffer unchanged.
pub fn encode_record_batch_with_offsets(
    buf: &mut BytesMut,
    batch: &RecordBatch,
    last_offset_delta: i32,
) -> Result<()> {
    if last_offset_delta < 0 {
        return Err(Error::protocol("negative last offset delta"));
    }
    let header = batch_header_from(batch)?;
    let compression = Compression::from_attributes(header.attributes)?;
    write_or_restore(buf, |buf| {
        let (batch_start, length_pos, crc_pos, crc_start) = start_record_batch(buf, &header);
        let delta_pos = batch_start + buf::usize_from_i32(RecordBatch::LAST_OFFSET_DELTA_OFFSET)?;
        buf::patch_i32(buf, delta_pos, last_offset_delta)?;

        let mut scratch = CompressScratch::new();
        let mut previous = None;
        for record in &batch.records {
            let delta = i32::try_from(record.offset.wrapping_sub(batch.base_offset))
                .map_err(|_| Error::protocol("offset delta exceeds i32"))?;
            if delta < 0 || delta > last_offset_delta || previous.is_some_and(|last| delta <= last)
            {
                return Err(Error::protocol(
                    "invalid record offset delta order or range",
                ));
            }
            previous = Some(delta);
            encode_record(
                if compression == Compression::None {
                    buf
                } else {
                    &mut scratch.section
                },
                &EncodeRecord::from_record(record),
                delta,
                record.timestamp.wrapping_sub(batch.base_timestamp),
                &mut scratch.header_wires,
            )?;
        }
        if compression != Compression::None {
            scratch.compress(compression)?;
            buf.extend_from_slice(&scratch.packed);
        }
        finish_record_batch(buf, batch_start, length_pos, crc_pos, crc_start)
    })
}

/// Append a batch with `write`, leaving the caller's buffer unchanged on error.
fn write_or_restore(
    buf: &mut BytesMut,
    write: impl FnOnce(&mut BytesMut) -> Result<()>,
) -> Result<()> {
    let original = buf.len();
    let result = write(buf);
    if result.is_err() {
        buf.truncate(original);
    }
    result
}

/// Same as [`encode_record_batch`].
#[deprecated(note = "use `encode_record_batch`")]
pub async fn encode_record_batch_cooperative(
    buf: &mut BytesMut,
    batch: &RecordBatch,
) -> Result<()> {
    encode_record_batch(buf, batch)
}

fn is_wire_arithmetic_overflow(error: &Error) -> bool {
    matches!(error, Error::Protocol(message)
        if message == OFFSET_OVERFLOW || message == TIMESTAMP_OVERFLOW)
}

fn wire_offsets_sequential(batch: &RecordBatch) -> bool {
    batch.records.iter().enumerate().all(|(index, record)| {
        i32::try_from(index)
            .is_ok_and(|delta| record.offset == batch.base_offset.wrapping_add(i64::from(delta)))
    })
}

fn normalized_wire_header(batch: &RecordBatch) -> Result<BatchHeader> {
    let mut header = batch_header_from(batch)?;
    header.base_offset = 0;
    header.base_timestamp = 0;
    Ok(header)
}

fn normalized_wire_records(batch: &RecordBatch) -> impl Iterator<Item = EncodeRecord<'_>> {
    batch.records.iter().map(|record| {
        let mut encoded = EncodeRecord::from_record(record);
        encoded.timestamp = record.timestamp.wrapping_sub(batch.base_timestamp);
        encoded
    })
}

// The temporary batch has zero bases so the checked producer writer can encode
// its deltas. Restore the original header and recompute its protected CRC.
fn restore_wire_header(buf: &mut BytesMut, start: usize, batch: &RecordBatch) -> Result<()> {
    let bytes = buf
        .get_mut(start..)
        .ok_or_else(|| Error::protocol("missing encoded batch"))?;
    if bytes.len() < buf::usize_from_i32(RecordBatch::RECORD_BATCH_OVERHEAD)? {
        return Err(Error::protocol("short encoded batch"));
    }
    let base_offset = buf::usize_from_i32(Records::OFFSET_OFFSET)?;
    let base_timestamp = buf::usize_from_i32(RecordBatch::BASE_TIMESTAMP_OFFSET)?;
    let max_timestamp = base_timestamp
        .checked_add(8)
        .ok_or_else(|| Error::protocol("timestamp field offset overflow"))?;
    let crc_offset = buf::usize_from_i32(RecordBatch::CRC_OFFSET)?;
    let crc_end = buf::usize_from_i32(RecordBatch::ATTRIBUTES_OFFSET)?;
    RecordBatch::write_i64_be(bytes, base_offset, batch.base_offset)?;
    RecordBatch::write_i64_be(bytes, base_timestamp, batch.base_timestamp)?;
    RecordBatch::write_i64_be(bytes, max_timestamp, batch.max_timestamp)?;
    let crc = crc32c::crc32c(
        bytes
            .get(crc_end..)
            .ok_or_else(|| Error::protocol("short encoded batch"))?,
    );
    bytes
        .get_mut(crc_offset..crc_end)
        .ok_or_else(|| Error::protocol("short encoded batch"))?
        .copy_from_slice(&crc.to_be_bytes());
    Ok(())
}

fn encode_wrapped_batch(buf: &mut BytesMut, batch: &RecordBatch) -> Result<()> {
    let header = normalized_wire_header(batch)?;
    write_or_restore(buf, |buf| {
        let start = buf.len();
        write_record_batch(buf, &header, normalized_wire_records(batch))?;
        restore_wire_header(buf, start, batch)
    })
}

pub(super) fn batch_header_from(batch: &RecordBatch) -> Result<BatchHeader> {
    Ok(BatchHeader {
        base_offset: batch.base_offset,
        partition_leader_epoch: batch.partition_leader_epoch,
        attributes: batch.attributes,
        base_timestamp: batch.base_timestamp,
        max_timestamp: batch.max_timestamp,
        producer_id: batch.producer_id,
        producer_epoch: batch.producer_epoch,
        base_sequence: batch.base_sequence,
        count: buf::i32_from_usize(batch.records.len())?,
    })
}

/// Encode a magic-v2 batch from a header plus borrowed records (produce hot path).
pub fn write_record_batch<'a, I>(buf: &mut BytesMut, header: &BatchHeader, records: I) -> Result<()>
where
    I: Iterator<Item = EncodeRecord<'a>>,
{
    let mut scratch = CompressScratch::new();
    write_record_batch_scratch(buf, header, records, &mut scratch)
}

/// Like [`write_record_batch`], reusing `scratch` for the uncompressed
/// section and compressor output on compressed batches.
pub fn write_record_batch_scratch<'a, I>(
    buf: &mut BytesMut,
    header: &BatchHeader,
    records: I,
    scratch: &mut CompressScratch,
) -> Result<()>
where
    I: Iterator<Item = EncodeRecord<'a>>,
{
    write_or_restore(buf, |buf| {
        if Compression::from_attributes(header.attributes)? != Compression::None {
            let packed = pack_compressed_batch(header, records, scratch)
                .and_then(|_| write_packed_batch(buf, header, scratch));
            scratch.shrink_to_caps();
            return packed;
        }
        let (batch_start, batch_len_pos, crc_pos, crc_start) = start_record_batch(buf, header);
        let mut written = 0;
        for (index, record) in records.enumerate() {
            encode_record(
                buf,
                &record,
                absolute_offset_delta(header.base_offset, index)?,
                timestamp_delta(header.base_timestamp, record.timestamp)?,
                &mut scratch.header_wires,
            )?;
            written = index + 1;
        }
        check_count(header, written)?;
        finish_record_batch(buf, batch_start, batch_len_pos, crc_pos, crc_start)
    })
}

/// Same as [`write_record_batch_scratch`] for an uncompressed batch.
#[deprecated(note = "use `write_record_batch_scratch`")]
pub async fn write_uncompressed_batch_cooperative<'a, I>(
    buf: &mut BytesMut,
    header: &BatchHeader,
    records: I,
    scratch: &mut CompressScratch,
) -> Result<()>
where
    I: Iterator<Item = EncodeRecord<'a>>,
{
    if Compression::from_attributes(header.attributes)? != Compression::None {
        return Err(Error::protocol("internal: compressed cooperative encode"));
    }
    write_record_batch_scratch(buf, header, records, scratch)
}

/// Write a batch whose payload is already in `scratch.packed`.
pub fn write_packed_batch(
    buf: &mut BytesMut,
    header: &BatchHeader,
    scratch: &CompressScratch,
) -> Result<()> {
    write_or_restore(buf, |buf| {
        let (batch_start, batch_len_pos, crc_pos, crc_start) = start_record_batch(buf, header);
        buf.extend_from_slice(&scratch.packed);
        finish_record_batch(buf, batch_start, batch_len_pos, crc_pos, crc_start)
    })
}

/// On-wire size of an uncompressed magic-v2 batch with this header and records.
///
/// The length matches [`write_record_batch_scratch`] for [`Compression::None`],
/// including [`RecordBatch::RECORD_BATCH_OVERHEAD`].
pub fn uncompressed_batch_len<'a, I>(header: &BatchHeader, records: I) -> Result<usize>
where
    I: IntoIterator<Item = EncodeRecord<'a>>,
{
    let mut size = buf::usize_from_i32(RecordBatch::RECORD_BATCH_OVERHEAD)?;
    for (index, rec) in records.into_iter().enumerate() {
        size = size
            .checked_add(encoded_record_wire(header, index, &rec)?)
            .ok_or_else(|| Error::protocol("batch size overflow"))?;
    }
    Ok(size)
}

pub(crate) fn encoded_record_wire(
    header: &BatchHeader,
    index: usize,
    rec: &EncodeRecord<'_>,
) -> Result<usize> {
    let offset_delta = absolute_offset_delta(header.base_offset, index)?;
    let timestamp_delta = timestamp_delta(header.base_timestamp, rec.timestamp)?;
    let body = record_body_size(rec, offset_delta, timestamp_delta)?;
    let wire = body
        .checked_add(buf::size_of_varint(body))
        .ok_or_else(|| Error::protocol("record size overflow"))?;
    buf::usize_from_i32(wire)
}

/// Same as [`uncompressed_batch_len`].
#[deprecated(note = "use `uncompressed_batch_len`")]
pub async fn uncompressed_batch_len_cooperative<'a, I>(
    header: &BatchHeader,
    records: I,
) -> Result<usize>
where
    I: IntoIterator<Item = EncodeRecord<'a>>,
{
    uncompressed_batch_len(header, records)
}

/// Uncompressed record bytes that a compressed batch writes before packing.
///
/// This is [`uncompressed_batch_len`] without [`RecordBatch::RECORD_BATCH_OVERHEAD`].
#[cfg(test)]
pub(crate) fn uncompressed_section_len<'a, I>(header: &BatchHeader, records: I) -> Result<usize>
where
    I: IntoIterator<Item = EncodeRecord<'a>>,
{
    let total = uncompressed_batch_len(header, records)?;
    let overhead = buf::usize_from_i32(RecordBatch::RECORD_BATCH_OVERHEAD)?;
    Ok(total.saturating_sub(overhead))
}

pub(crate) fn start_record_batch(
    buf: &mut BytesMut,
    header: &BatchHeader,
) -> (usize, usize, usize, usize) {
    let batch_start = buf.len();
    buf.put_i64(header.base_offset);
    let batch_len_pos = buf.len();
    buf.put_i32(0);
    buf.put_i32(header.partition_leader_epoch);
    buf.put_i8(MAGIC_V2);
    let crc_pos = buf.len();
    buf.put_u32(0);
    let crc_start = buf.len();
    buf.put_i16(header.attributes);
    let last_delta = if header.count <= 0 {
        0
    } else {
        header.count - 1
    };
    buf.put_i32(last_delta);
    buf.put_i64(header.base_timestamp);
    buf.put_i64(header.max_timestamp);
    buf.put_i64(header.producer_id);
    buf.put_i16(header.producer_epoch);
    buf.put_i32(header.base_sequence);
    buf.put_i32(header.count);
    (batch_start, batch_len_pos, crc_pos, crc_start)
}

pub(crate) fn finish_record_batch(
    buf: &mut BytesMut,
    batch_start: usize,
    batch_len_pos: usize,
    crc_pos: usize,
    crc_start: usize,
) -> Result<()> {
    let end = buf.len();
    let batch_len = buf::i32_from_usize(end.saturating_sub(batch_len_pos + 4))?;
    buf::patch_i32(buf, batch_len_pos, batch_len)?;
    let crc_bytes = buf
        .get(crc_start..end)
        .ok_or_else(|| Error::protocol("short crc range"))?;
    let crc = crc32c::crc32c(crc_bytes);
    buf::patch_i32(buf, crc_pos, i32::from_be_bytes(crc.to_be_bytes()))?;
    debug_assert_eq!(
        end.saturating_sub(batch_start),
        Records::LOG_OVERHEAD as usize + buf::usize_from_i32(batch_len).unwrap_or(0)
    );
    Ok(())
}

#[cfg(test)]
mod tests;
