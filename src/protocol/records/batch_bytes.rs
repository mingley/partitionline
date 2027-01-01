//! Reading and checking an encoded batch in place.

use super::batch::RecordBatch;
use super::encode::encode_record_batch;
use super::header::Header;
use super::layout::Records;
use super::record::Record;
use super::record_wire::{record_batch_size_in_bytes, record_size_upper_bound};
use super::timestamp_type::TimestampType;
use super::{ATTR_CONTROL, ATTR_DELETE_HORIZON, ATTR_TRANSACTIONAL};
use crate::error::{Error, Result};
use crate::protocol::buf;
use bytes::BytesMut;

impl RecordBatch {
    /// Encoded size of this batch, including compression.
    ///
    /// Distinct from [`Self::encoded_size_in_bytes`], which reads the length
    /// field from a buffer (Java `DefaultRecordBatch.sizeInBytes()`).
    pub fn size_in_bytes(&self) -> Result<i32> {
        buf::i32_from_usize(self.encoded()?.len())
    }

    /// Java `DefaultRecordBatch.sizeInBytes()` on a buffer
    /// (`Records.LOG_OVERHEAD` plus the length field at
    /// [`Records::SIZE_OFFSET`]).
    ///
    /// Uses wrapping add (Java `int` overflow). Short size field is
    /// [`crate::Error::protocol`] `need 4 bytes`. Distinct from [`Self::size_in_bytes`],
    /// which encodes this batch.
    pub fn encoded_size_in_bytes(buffer: &[u8]) -> Result<i32> {
        let size_off = buf::usize_from_i32(Records::SIZE_OFFSET)?;
        let record_size = buf::read_int_be(buffer, size_off)?;
        Ok(Records::LOG_OVERHEAD.wrapping_add(record_size))
    }

    fn read_i64_be(buffer: &[u8], offset: usize) -> Result<i64> {
        let have = buffer.len().saturating_sub(offset);
        let end = offset
            .checked_add(8)
            .ok_or_else(|| Error::protocol(format!("need 8 bytes, have {have}")))?;
        let slice = buffer
            .get(offset..end)
            .ok_or_else(|| Error::protocol(format!("need 8 bytes, have {have}")))?;
        let arr = <[u8; 8]>::try_from(slice)
            .map_err(|_| Error::protocol(format!("need 8 bytes, have {have}")))?;
        Ok(i64::from_be_bytes(arr))
    }

    fn read_i16_be(buffer: &[u8], offset: usize) -> Result<i16> {
        let have = buffer.len().saturating_sub(offset);
        let end = offset
            .checked_add(2)
            .ok_or_else(|| Error::protocol(format!("need 2 bytes, have {have}")))?;
        let slice = buffer
            .get(offset..end)
            .ok_or_else(|| Error::protocol(format!("need 2 bytes, have {have}")))?;
        let arr = <[u8; 2]>::try_from(slice)
            .map_err(|_| Error::protocol(format!("need 2 bytes, have {have}")))?;
        Ok(i16::from_be_bytes(arr))
    }

    /// Java `DefaultRecordBatch.lastOffset` on a buffer (`baseOffset` plus
    /// `lastOffsetDelta` at [`Self::LAST_OFFSET_DELTA_OFFSET`]).
    ///
    /// Uses wrapping add (Java `long` overflow). Distinct from
    /// [`Self::last_offset`], which uses `count - 1`. Short base-offset or
    /// last-offset-delta fields are [`crate::Error::protocol`] `need N bytes`.
    pub fn encoded_last_offset(buffer: &[u8]) -> Result<i64> {
        let base_off = buf::usize_from_i32(Records::OFFSET_OFFSET)?;
        let base = Self::read_i64_be(buffer, base_off)?;
        let delta_off = buf::usize_from_i32(Self::LAST_OFFSET_DELTA_OFFSET)?;
        let delta = buf::read_int_be(buffer, delta_off)?;
        Ok(base.wrapping_add(i64::from(delta)))
    }

    /// Read the last-offset delta stored in a magic-v2 batch header.
    ///
    /// Retain this value when re-encoding a compacted batch: the last
    /// surviving record need not be the final offset represented by the batch.
    pub fn encoded_last_offset_delta(buffer: &[u8]) -> Result<i32> {
        let offset = buf::usize_from_i32(Self::LAST_OFFSET_DELTA_OFFSET)?;
        buf::read_int_be(buffer, offset)
    }

    /// Java `DefaultRecordBatch.nextOffset` on a buffer
    /// ([`Self::encoded_last_offset`] plus one).
    pub fn encoded_next_offset(buffer: &[u8]) -> Result<i64> {
        Ok(Self::encoded_last_offset(buffer)?.wrapping_add(1))
    }

    pub(super) fn write_i64_be(buffer: &mut [u8], offset: usize, value: i64) -> Result<()> {
        let have = buffer.len().saturating_sub(offset);
        let end = offset
            .checked_add(8)
            .ok_or_else(|| Error::protocol(format!("need 8 bytes, have {have}")))?;
        let slice = buffer
            .get_mut(offset..end)
            .ok_or_else(|| Error::protocol(format!("need 8 bytes, have {have}")))?;
        slice.copy_from_slice(&value.to_be_bytes());
        Ok(())
    }

    /// Java `DefaultRecordBatch.setLastOffset` on a buffer.
    ///
    /// Writes `baseOffset` so [`Self::encoded_last_offset`] equals
    /// `last_offset` (`lastOffset` minus header `lastOffsetDelta`, wrapping
    /// subtract). Does not recompute CRC (base offset is before
    /// [`Self::ATTRIBUTES_OFFSET`]). Distinct from mutating this batch's
    /// [`Self::base_offset`]. Short last-offset-delta is
    /// [`crate::Error::protocol`] `need 4 bytes`.
    pub fn set_last_offset(buffer: &mut [u8], last_offset: i64) -> Result<()> {
        let delta_off = buf::usize_from_i32(Self::LAST_OFFSET_DELTA_OFFSET)?;
        let delta = buf::read_int_be(buffer, delta_off)?;
        let base = last_offset.wrapping_sub(i64::from(delta));
        let base_off = buf::usize_from_i32(Records::OFFSET_OFFSET)?;
        Self::write_i64_be(buffer, base_off, base)
    }

    /// Java `DefaultRecordBatch.lastSequence` on a buffer.
    ///
    /// [`Self::NO_SEQUENCE`] when the stored base sequence is unset (delta is
    /// not read). Otherwise [`Self::increment_sequence`] of the base sequence
    /// and header `lastOffsetDelta`. Distinct from [`Self::last_sequence`],
    /// which uses `count - 1`. Short sequence or delta fields are
    /// [`crate::Error::protocol`] `need 4 bytes`.
    pub fn encoded_last_sequence(buffer: &[u8]) -> Result<i32> {
        let seq_off = buf::usize_from_i32(Self::BASE_SEQUENCE_OFFSET)?;
        let base_sequence = buf::read_int_be(buffer, seq_off)?;
        if base_sequence == Self::NO_SEQUENCE {
            return Ok(Self::NO_SEQUENCE);
        }
        let delta_off = buf::usize_from_i32(Self::LAST_OFFSET_DELTA_OFFSET)?;
        let delta = buf::read_int_be(buffer, delta_off)?;
        Ok(Self::increment_sequence(base_sequence, delta))
    }

    fn encoded_attributes(buffer: &[u8]) -> Result<i16> {
        let attr_off = buf::usize_from_i32(Self::ATTRIBUTES_OFFSET)?;
        Self::read_i16_be(buffer, attr_off)
    }

    /// Java `DefaultRecordBatch.deleteHorizonMs` on a buffer.
    ///
    /// Unset [`ATTR_DELETE_HORIZON`] is `None` without reading
    /// [`Self::BASE_TIMESTAMP_OFFSET`]. Otherwise the stored base timestamp.
    /// Distinct from [`Self::delete_horizon_ms`], which uses this batch's
    /// fields. Short attributes or timestamp fields are [`crate::Error::protocol`]
    /// `need N bytes`.
    pub fn encoded_delete_horizon_ms(buffer: &[u8]) -> Result<Option<i64>> {
        let attributes = Self::encoded_attributes(buffer)?;
        if attributes & ATTR_DELETE_HORIZON == 0 {
            return Ok(None);
        }
        let ts_off = buf::usize_from_i32(Self::BASE_TIMESTAMP_OFFSET)?;
        Ok(Some(Self::read_i64_be(buffer, ts_off)?))
    }

    /// Java `DefaultRecordBatch.isTransactional` on a buffer.
    ///
    /// Distinct from [`Self::is_transactional`], which uses this batch's
    /// attributes. Short attributes field is [`crate::Error::protocol`] `need 2 bytes`.
    pub fn encoded_is_transactional(buffer: &[u8]) -> Result<bool> {
        Ok(Self::encoded_attributes(buffer)? & ATTR_TRANSACTIONAL != 0)
    }

    /// Java `DefaultRecordBatch.isControlBatch` on a buffer.
    ///
    /// Distinct from [`Self::is_control_batch`], which uses this batch's
    /// attributes. Short attributes field is [`crate::Error::protocol`] `need 2 bytes`.
    pub fn encoded_is_control_batch(buffer: &[u8]) -> Result<bool> {
        Ok(Self::encoded_attributes(buffer)? & ATTR_CONTROL != 0)
    }

    /// Java `DefaultRecordBatch.timestampType` on a buffer.
    ///
    /// Distinct from [`Self::timestamp_type`], which uses this batch's
    /// attributes. Short attributes field is [`crate::Error::protocol`] `need 2 bytes`.
    pub fn encoded_timestamp_type(buffer: &[u8]) -> Result<TimestampType> {
        Ok(TimestampType::from_attributes(Self::encoded_attributes(
            buffer,
        )?))
    }

    /// Java `AbstractRecordBatch.hasProducerId` on a buffer (producer id is
    /// greater than [`Self::NO_PRODUCER_ID`]).
    ///
    /// Distinct from [`Self::has_producer_id`], which uses this batch's
    /// producer id. Short producer-id field is [`crate::Error::protocol`]
    /// `need 8 bytes`.
    pub fn encoded_has_producer_id(buffer: &[u8]) -> Result<bool> {
        let off = buf::usize_from_i32(Self::PRODUCER_ID_OFFSET)?;
        Ok(Self::NO_PRODUCER_ID < Self::read_i64_be(buffer, off)?)
    }

    /// Java `DefaultRecordBatch.countOrNull` on a buffer (header records
    /// count at [`Self::RECORDS_COUNT_OFFSET`]).
    ///
    /// Magic-v2 is always `Some` (Java never returns null). Distinct from
    /// [`Self::count_or_null`], which uses `records.len()`. Short count field
    /// is [`crate::Error::protocol`] `need 4 bytes`.
    pub fn encoded_count_or_null(buffer: &[u8]) -> Result<Option<i32>> {
        let off = buf::usize_from_i32(Self::RECORDS_COUNT_OFFSET)?;
        Ok(Some(buf::read_int_be(buffer, off)?))
    }

    /// Java `DefaultRecordBatch.checksum` (unsigned CRC32-C as `long`).
    pub fn checksum(&self) -> Result<u32> {
        let buf = self.encoded()?;
        let off = buf::usize_from_i32(Self::CRC_OFFSET)?;
        let end = off.saturating_add(4);
        let bytes = buf
            .get(off..end)
            .ok_or_else(|| Error::protocol("short crc field"))?;
        let arr = <[u8; 4]>::try_from(bytes).map_err(|_| Error::protocol("short crc field"))?;
        Ok(u32::from_be_bytes(arr))
    }

    /// Java `DefaultRecordBatch.isValid`.
    ///
    /// Declared size ([`Self::encoded_size_in_bytes`]) below
    /// [`Self::RECORD_BATCH_OVERHEAD`] is `false`. Otherwise the stored CRC must
    /// match CRC32-C of the bytes from [`Self::ATTRIBUTES_OFFSET`] to the end of
    /// `buffer`. Short size or CRC fields are [`crate::Error::protocol`] `need 4 bytes`.
    pub fn is_valid(buffer: &[u8]) -> Result<bool> {
        if Self::encoded_size_in_bytes(buffer)? < Self::RECORD_BATCH_OVERHEAD {
            return Ok(false);
        }
        let crc_off = buf::usize_from_i32(Self::CRC_OFFSET)?;
        let stored = buf::read_unsigned_int_at(buffer, crc_off)?;
        let attr_off = buf::usize_from_i32(Self::ATTRIBUTES_OFFSET)?;
        let rest = buffer
            .get(attr_off..)
            .ok_or_else(|| Error::protocol("short attributes field"))?;
        Ok(stored == i64::from(crc32c::crc32c(rest)))
    }

    /// Java `DefaultRecordBatch.ensureValid`.
    ///
    /// Declared size ([`Self::encoded_size_in_bytes`]) below
    /// [`Self::RECORD_BATCH_OVERHEAD`] is [`crate::Error::protocol`] matching Java
    /// `CorruptRecordException` (`Record batch is corrupt`). Otherwise a CRC
    /// mismatch is [`crate::Error::protocol`] `Record is corrupt` (stored vs computed
    /// over bytes from [`Self::ATTRIBUTES_OFFSET`] to the end of `buffer`).
    /// Short size or CRC fields are [`crate::Error::protocol`] `need 4 bytes`.
    /// Distinct from [`decode_record_batch`](super::decode_record_batch), which CRC-checks the declared
    /// body only.
    pub fn ensure_valid(buffer: &[u8]) -> Result<()> {
        let size_in_bytes = Self::encoded_size_in_bytes(buffer)?;
        if size_in_bytes < Self::RECORD_BATCH_OVERHEAD {
            return Err(Error::protocol(format!(
                "Record batch is corrupt (the size {size_in_bytes} is smaller than the minimum allowed overhead {})",
                Self::RECORD_BATCH_OVERHEAD
            )));
        }
        if Self::is_valid(buffer)? {
            return Ok(());
        }
        let crc_off = buf::usize_from_i32(Self::CRC_OFFSET)?;
        let stored = buf::read_unsigned_int_at(buffer, crc_off)?;
        let attr_off = buf::usize_from_i32(Self::ATTRIBUTES_OFFSET)?;
        let rest = buffer
            .get(attr_off..)
            .ok_or_else(|| Error::protocol("short attributes field"))?;
        let computed = i64::from(crc32c::crc32c(rest));
        Err(Error::protocol(format!(
            "Record is corrupt (stored crc = {stored}, computed crc = {computed})"
        )))
    }

    /// Java `DefaultRecordBatch.sizeInBytes(Iterable)` (uncompressed).
    ///
    /// Empty is `0` (not [`Self::RECORD_BATCH_OVERHEAD`]). Offset deltas are
    /// `0..n`; timestamps are relative to the first record.
    pub fn size_in_bytes_of(records: &[Record]) -> Result<i32> {
        record_batch_size_in_bytes(records, None)
    }

    /// Java `DefaultRecordBatch.sizeInBytes(long, Iterable)` (uncompressed).
    ///
    /// Empty is `0`. Offset deltas are `record.offset - base_offset`;
    /// timestamps are relative to the first record.
    pub fn size_in_bytes_from(base_offset: i64, records: &[Record]) -> Result<i32> {
        record_batch_size_in_bytes(records, Some(base_offset))
    }

    /// Java `DefaultRecordBatch.estimateBatchSizeUpperBound` (one-record batch
    /// overhead; compression is not included).
    pub fn estimate_batch_size_upper_bound(
        key: Option<&[u8]>,
        value: Option<&[u8]>,
        headers: &[Header],
    ) -> Result<i32> {
        buf::i32_from_usize(
            buf::usize_from_i32(Self::RECORD_BATCH_OVERHEAD)?
                + buf::usize_from_i32(record_size_upper_bound(key, value, headers)?)?,
        )
    }

    pub(super) fn encoded(&self) -> Result<BytesMut> {
        let mut buf = BytesMut::new();
        encode_record_batch(&mut buf, self)?;
        Ok(buf)
    }
}

#[cfg(test)]
mod tests;
