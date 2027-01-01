//! Sizes and bytes of one encoded record.

use super::batch::RecordBatch;
use super::encode::EncodeRecord;
use super::header::Header;
use super::record::Record;
use super::{OFFSET_OVERFLOW, TIMESTAMP_OVERFLOW};
use crate::error::{Error, Result};
use crate::protocol::buf;
use bytes::{BufMut, BytesMut};

fn nullable_bytes_len(bytes: Option<&[u8]>) -> usize {
    match bytes {
        None => buf::varint_size(-1),
        Some(b) => buf::varint_size(i32::try_from(b.len()).unwrap_or(i32::MAX)) + b.len(),
    }
}

/// Zigzag length prefix computed once and reused by the record writer.
struct NullablePrefix {
    bits: u32,
    width: usize,
    payload: usize,
}

fn nullable_prefix(bytes: Option<&[u8]>) -> Result<NullablePrefix> {
    let len = match bytes {
        None => -1,
        Some(b) => buf::i32_from_usize(b.len())?,
    };
    let bits = buf::zigzag_bits_i32(len);
    Ok(NullablePrefix {
        bits,
        width: buf::unsigned_varint_size(bits),
        payload: match bytes {
            Some(b) => b.len(),
            None => 0,
        },
    })
}

fn put_nullable(buf: &mut BytesMut, bytes: Option<&[u8]>, prefix: &NullablePrefix) {
    buf::put_unsigned_varint_width(buf, prefix.bits, prefix.width);
    if let Some(b) = bytes {
        buf.extend_from_slice(b);
    }
}

pub(crate) struct HeaderWire {
    key_bits: u32,
    key_width: usize,
    value: NullablePrefix,
}

fn fill_header_wires(headers: &[Header], wires: &mut Vec<HeaderWire>) -> Result<usize> {
    wires.clear();
    if headers.len() > wires.capacity() {
        // try_reserve_exact is relative to length, not current capacity.
        let extra = headers.len().saturating_sub(wires.len());
        wires
            .try_reserve_exact(extra)
            .map_err(|_| Error::protocol("header wire reserve"))?;
    }
    let mut size = 0usize;
    for header in headers {
        let key_bits = buf::zigzag_bits_i32(buf::utf8_length(&header.key));
        let key_width = buf::unsigned_varint_size(key_bits);
        let value = nullable_prefix(header.value.as_deref())?;
        size = size
            .checked_add(key_width)
            .and_then(|n| n.checked_add(header.key.len()))
            .and_then(|n| n.checked_add(value.width))
            .and_then(|n| n.checked_add(value.payload))
            .ok_or_else(|| Error::protocol("header size overflow"))?;
        wires.push(HeaderWire {
            key_bits,
            key_width,
            value,
        });
    }
    Ok(size)
}

fn size_of_key_value_headers(
    key: Option<&[u8]>,
    value: Option<&[u8]>,
    headers: &[Header],
) -> Result<usize> {
    let mut size = nullable_bytes_len(key)
        + nullable_bytes_len(value)
        + buf::varint_size(buf::i32_from_usize(headers.len())?);
    for h in headers {
        let header_key_size = buf::utf8_length(&h.key);
        size += buf::varint_size(header_key_size) + h.key.len();
        size += nullable_bytes_len(h.value.as_deref());
    }
    Ok(size)
}

/// Java `DefaultRecord.recordSizeUpperBound`.
pub(crate) fn record_size_upper_bound(
    key: Option<&[u8]>,
    value: Option<&[u8]>,
    headers: &[Header],
) -> Result<i32> {
    buf::i32_from_usize(
        buf::usize_from_i32(Record::MAX_RECORD_OVERHEAD)?
            + size_of_key_value_headers(key, value, headers)?,
    )
}

/// Java `DefaultRecord.sizeOfBodyInBytes` (attributes + deltas + key/value/headers).
pub(super) fn record_body_size(
    rec: &EncodeRecord<'_>,
    offset_delta: i32,
    timestamp_delta: i64,
) -> Result<i32> {
    buf::i32_from_usize(
        1 + buf::varlong_size(timestamp_delta)
            + buf::varint_size(offset_delta)
            + size_of_key_value_headers(rec.key, rec.value, rec.headers)?,
    )
}

/// Java `DefaultRecordBatch.sizeInBytes` static helpers.
///
/// `None` base offset is `0..n` deltas (SimpleRecord). `Some` uses
/// `record.offset - base`. Empty is `0`.
pub(super) fn record_batch_size_in_bytes(
    records: &[Record],
    base_offset: Option<i64>,
) -> Result<i32> {
    let Some((first, rest)) = records.split_first() else {
        return Ok(0);
    };
    let mut size = buf::usize_from_i32(RecordBatch::RECORD_BATCH_OVERHEAD)?;
    let base_timestamp = first.timestamp;
    let first_delta = match base_offset {
        Some(base) => offset_delta_from(base, first.offset)?,
        None => 0,
    };
    size += buf::usize_from_i32(first.size_in_bytes(first_delta, 0)?)?;
    for (i, rec) in rest.iter().enumerate() {
        let offset_delta = match base_offset {
            Some(base) => offset_delta_from(base, rec.offset)?,
            None => buf::i32_from_usize(i.saturating_add(1))?,
        };
        let timestamp_delta = timestamp_delta(base_timestamp, rec.timestamp)?;
        size += buf::usize_from_i32(rec.size_in_bytes(offset_delta, timestamp_delta)?)?;
    }
    buf::i32_from_usize(size)
}

pub(crate) fn encode_record(
    buf: &mut BytesMut,
    rec: &EncodeRecord<'_>,
    offset_delta: i32,
    timestamp_delta: i64,
    header_wires: &mut Vec<HeaderWire>,
) -> crate::error::Result<()> {
    // Widths are derived once from the zigzag bits and reused by the writer.
    let ts_bits = buf::zigzag_bits_i64(timestamp_delta);
    let ts_width = buf::unsigned_varlong_size(ts_bits);
    let offset_bits = buf::zigzag_bits_i32(offset_delta);
    let offset_width = buf::unsigned_varint_size(offset_bits);
    let key = nullable_prefix(rec.key)?;
    let value = nullable_prefix(rec.value)?;
    let header_count = buf::i32_from_usize(rec.headers.len())?;
    let header_bits = buf::zigzag_bits_i32(header_count);
    let header_width = buf::unsigned_varint_size(header_bits);
    let headers_len = fill_header_wires(rec.headers, header_wires)?;
    let body = 1usize
        .checked_add(ts_width)
        .and_then(|n| n.checked_add(offset_width))
        .and_then(|n| n.checked_add(key.width))
        .and_then(|n| n.checked_add(key.payload))
        .and_then(|n| n.checked_add(value.width))
        .and_then(|n| n.checked_add(value.payload))
        .and_then(|n| n.checked_add(header_width))
        .and_then(|n| n.checked_add(headers_len))
        .ok_or_else(|| Error::protocol("record body size overflow"))?;
    let body_len = buf::i32_from_usize(body)?;
    let body_bits = buf::zigzag_bits_i32(body_len);
    let body_width = buf::unsigned_varint_size(body_bits);
    buf::put_unsigned_varint_width(buf, body_bits, body_width);
    buf.put_i8(0);
    buf::put_unsigned_varlong_width(buf, ts_bits, ts_width);
    buf::put_unsigned_varint_width(buf, offset_bits, offset_width);
    put_nullable(buf, rec.key, &key);
    put_nullable(buf, rec.value, &value);
    buf::put_unsigned_varint_width(buf, header_bits, header_width);
    for (header, wire) in rec.headers.iter().zip(header_wires.iter()) {
        buf::put_unsigned_varint_width(buf, wire.key_bits, wire.key_width);
        buf.extend_from_slice(header.key.as_bytes());
        put_nullable(buf, header.value.as_deref(), &wire.value);
    }
    Ok(())
}

pub(crate) fn absolute_offset_delta(base: i64, index: usize) -> Result<i32> {
    let delta = buf::i32_from_usize(index)?;
    if base.checked_add(i64::from(delta)).is_none() {
        return Err(Error::protocol(OFFSET_OVERFLOW));
    }
    Ok(delta)
}

pub(crate) fn timestamp_delta(base: i64, timestamp: i64) -> Result<i64> {
    timestamp
        .checked_sub(base)
        .ok_or_else(|| Error::protocol(TIMESTAMP_OVERFLOW))
}

fn offset_delta_from(base: i64, offset: i64) -> Result<i32> {
    let delta = offset
        .checked_sub(base)
        .ok_or_else(|| Error::protocol("offset delta exceeds i32"))?;
    i32::try_from(delta).map_err(|_| Error::protocol("offset delta exceeds i32"))
}

pub(super) fn record_offset(base: i64, delta: i32) -> Option<i64> {
    base.checked_add(i64::from(delta))
}

pub(super) fn record_timestamp(base: i64, delta: i64) -> Option<i64> {
    base.checked_add(delta)
}

#[cfg(test)]
mod tests;
