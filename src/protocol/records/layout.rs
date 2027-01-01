//! The offset and size fields in front of every batch.

use super::batch::RecordBatch;
use super::compression::{estimate_compressed_size_in_bytes, Compression};
use super::header::Header;
use super::record::Record;
use crate::error::{Error, Result};
use crate::protocol::buf;

/// Java `Records` log-entry layout (offset + size prefix before the batch body).
pub struct Records;

impl Records {
    /// Java `Records.OFFSET_OFFSET`.
    pub const OFFSET_OFFSET: i32 = 0;
    /// Java `Records.OFFSET_LENGTH`.
    pub const OFFSET_LENGTH: i32 = 8;
    /// Java `Records.SIZE_OFFSET`.
    pub const SIZE_OFFSET: i32 = Self::OFFSET_OFFSET + Self::OFFSET_LENGTH;
    /// Java `Records.SIZE_LENGTH`.
    pub const SIZE_LENGTH: i32 = 4;
    /// Java `Records.LOG_OVERHEAD`.
    pub const LOG_OVERHEAD: i32 = Self::SIZE_OFFSET + Self::SIZE_LENGTH;
    /// Java `Records.MAGIC_OFFSET`.
    pub const MAGIC_OFFSET: i32 = Self::LOG_OVERHEAD + 4;
    /// Java `Records.MAGIC_LENGTH`.
    pub const MAGIC_LENGTH: i32 = 1;
    /// Java `Records.HEADER_SIZE_UP_TO_MAGIC`.
    pub const HEADER_SIZE_UP_TO_MAGIC: i32 = Self::MAGIC_OFFSET + Self::MAGIC_LENGTH;

    /// Java `AbstractRecords.estimateSizeInBytesUpperBound` (magic-v2).
    ///
    /// Compression is ignored: v2 uses
    /// [`RecordBatch::estimate_batch_size_upper_bound`].
    pub fn estimate_size_in_bytes_upper_bound(
        key: Option<&[u8]>,
        value: Option<&[u8]>,
        headers: &[Header],
    ) -> Result<i32> {
        RecordBatch::estimate_batch_size_upper_bound(key, value, headers)
    }

    /// Java `AbstractRecords.estimateSizeInBytes` (magic-v2, offset deltas
    /// `0..n`).
    pub fn estimate_size_in_bytes(compression: Compression, records: &[Record]) -> Result<i32> {
        let size = RecordBatch::size_in_bytes_of(records)?;
        Ok(estimate_compressed_size_in_bytes(size, compression))
    }

    /// Java `AbstractRecords.estimateSizeInBytes` with a base offset (magic-v2).
    pub fn estimate_size_in_bytes_from(
        base_offset: i64,
        compression: Compression,
        records: &[Record],
    ) -> Result<i32> {
        let size = RecordBatch::size_in_bytes_from(base_offset, records)?;
        Ok(estimate_compressed_size_in_bytes(size, compression))
    }

    /// Java `AbstractRecords.recordBatchHeaderSizeInBytes` (magic-v2).
    #[must_use]
    pub const fn record_batch_header_size_in_bytes() -> i32 {
        RecordBatch::RECORD_BATCH_OVERHEAD
    }

    /// Java `AbstractRecords.hasMatchingMagic`. Empty is true (vacuous).
    ///
    /// This crate's [`RecordBatch::magic`] is always
    /// [`RecordBatch::CURRENT_MAGIC_VALUE`] (`2`).
    #[must_use]
    pub fn has_matching_magic(batches: &[RecordBatch], magic: i8) -> bool {
        batches.iter().all(|batch| batch.magic() == magic)
    }

    /// Java `AbstractRecords.firstBatch`. Empty is `None`.
    #[must_use]
    pub fn first_batch(batches: &[RecordBatch]) -> Option<&RecordBatch> {
        batches.first()
    }

    /// Java `AbstractRecords.lastBatch`. Empty is `None` (Java `Optional.empty`).
    #[must_use]
    pub fn last_batch(batches: &[RecordBatch]) -> Option<&RecordBatch> {
        batches.last()
    }

    /// Java `MemoryRecords.firstBatchSize`.
    ///
    /// Fewer than [`Self::HEADER_SIZE_UP_TO_MAGIC`] bytes is `None` (the size
    /// field is not validated). Size below Java `LegacyRecord.RECORD_OVERHEAD_V0`
    /// (14) or magic outside 0 through [`RecordBatch::CURRENT_MAGIC_VALUE`] is
    /// [`crate::Error::protocol`] (`CorruptRecordException`). The returned size includes
    /// [`Self::LOG_OVERHEAD`].
    pub fn first_batch_size(buffer: &[u8]) -> Result<Option<i32>> {
        let header_up_to_magic = buf::usize_from_i32(Self::HEADER_SIZE_UP_TO_MAGIC)?;
        if buffer.len() < header_up_to_magic {
            return Ok(None);
        }
        next_batch_size(buffer, i32::MAX)
    }

    /// Java `MemoryRecords.validBytes`.
    ///
    /// Sum of complete batch sizes (including [`Self::LOG_OVERHEAD`]). A
    /// truncated trailing batch is ignored. Header corruption uses the same
    /// [`crate::Error::protocol`] messages as [`Self::first_batch_size`].
    pub fn valid_bytes(buffer: &[u8]) -> Result<i32> {
        let mut offset = 0;
        let mut bytes = 0i32;
        while let Some(remaining) = buffer.get(offset..) {
            let Some(batch_size) = next_batch_size(remaining, i32::MAX)? else {
                break;
            };
            let need = buf::usize_from_i32(batch_size)?;
            if remaining.len() < need {
                break;
            }
            bytes = bytes.wrapping_add(batch_size);
            offset = offset.saturating_add(need);
        }
        Ok(bytes)
    }
}

/// Java `ByteBufferLogInputStream.nextBatchSize` (`maxMessageSize` is the
/// constructor argument; `MemoryRecords` uses `Integer.MAX_VALUE`).
fn next_batch_size(buffer: &[u8], max_message_size: i32) -> Result<Option<i32>> {
    let log_overhead = buf::usize_from_i32(Records::LOG_OVERHEAD)?;
    if buffer.len() < log_overhead {
        return Ok(None);
    }
    let size_off = buf::usize_from_i32(Records::SIZE_OFFSET)?;
    let record_size = buf::read_int_be(buffer, size_off)?;
    // Java `LegacyRecord.RECORD_OVERHEAD_V0`.
    const RECORD_OVERHEAD_V0: i32 = 14;
    if record_size < RECORD_OVERHEAD_V0 {
        return Err(Error::protocol(format!(
            "Record size {record_size} is less than the minimum record overhead ({RECORD_OVERHEAD_V0})"
        )));
    }
    if record_size > max_message_size {
        return Err(Error::protocol(format!(
            "Record size {record_size} exceeds the largest allowable message size ({max_message_size})."
        )));
    }
    let header_up_to_magic = buf::usize_from_i32(Records::HEADER_SIZE_UP_TO_MAGIC)?;
    if buffer.len() < header_up_to_magic {
        return Ok(None);
    }
    let magic_off = buf::usize_from_i32(Records::MAGIC_OFFSET)?;
    let magic_byte = buffer
        .get(magic_off)
        .copied()
        .ok_or_else(|| Error::protocol("short magic byte"))?;
    let magic = i8::from_ne_bytes([magic_byte]);
    if !(0..=RecordBatch::CURRENT_MAGIC_VALUE).contains(&magic) {
        return Err(Error::protocol(format!(
            "Invalid magic found in record: {magic}"
        )));
    }
    Ok(Some(record_size.wrapping_add(Records::LOG_OVERHEAD)))
}

#[cfg(test)]
mod tests;
