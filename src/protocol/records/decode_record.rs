//! Decoding one record.

use super::budget::DecodeMetadataBudget;
use super::header::Header;
use super::record::Record;
use super::record_wire::{record_offset, record_timestamp};
#[cfg(test)]
use super::DEFAULT_MAX_RECORD_BATCH_DECODE_BYTES;
use super::{OFFSET_OVERFLOW, TIMESTAMP_OVERFLOW};
use crate::error::{Error, Result};
use crate::protocol::buf;
use bytes::{Buf, Bytes};
use std::ops::Range;

#[cfg(test)]
fn decode_record_from_bytes(
    buf: &mut Bytes,
    base_offset: i64,
    base_timestamp: i64,
) -> Result<Record> {
    let mut metadata = DecodeMetadataBudget::for_wire_limit(DEFAULT_MAX_RECORD_BATCH_DECODE_BYTES);
    decode_record_from_bytes_mode::<false>(buf, base_offset, base_timestamp, &mut metadata)
}

pub(super) fn decode_record_from_bytes_mode<const WIRE_WRAP: bool>(
    buf: &mut Bytes,
    base_offset: i64,
    base_timestamp: i64,
    metadata: &mut DecodeMetadataBudget,
) -> Result<Record> {
    if let Some(record) = try_plain_record(buf, base_offset, base_timestamp) {
        return Ok(record);
    }
    decode_record_mode::<WIRE_WRAP, _>(buf, base_offset, base_timestamp, metadata)
}

/// A one- or two-byte zigzag varint. The general reader handles longer ones.
pub(super) fn read_short_zigzag_i32(chunk: &[u8], index: usize) -> Option<(i32, usize)> {
    let first = *chunk.get(index)?;
    if first & 0x80 == 0 {
        return Some((buf::unzigzag_varint(u32::from(first)), index + 1));
    }
    let second = *chunk.get(index + 1)?;
    if second & 0x80 != 0 {
        return None;
    }
    let raw = u32::from(first & 0x7f) | (u32::from(second) << 7);
    Some((buf::unzigzag_varint(raw), index + 2))
}

/// An offset delta of up to three bytes.
///
/// Deltas take three bytes from 8,192 on, which long batches reach.
pub(super) fn read_offset_delta(chunk: &[u8], index: usize) -> Option<(i32, usize)> {
    if let Some(short) = read_short_zigzag_i32(chunk, index) {
        return Some(short);
    }
    // With three bytes available the short reader can only have stopped
    // because the first two bytes both have their continuation bits set.
    let &[first, second, third] = chunk.get(index..)?.first_chunk()?;
    if third & 0x80 != 0 {
        return None;
    }
    let raw = u32::from(first & 0x7f) | (u32::from(second & 0x7f) << 7) | (u32::from(third) << 14);
    Some((buf::unzigzag_varint(raw), index + 3))
}

/// Where the parts of a plain record are: no attributes, no headers and short
/// lengths.
pub(super) struct PlainLayout {
    pub(super) timestamp_delta: i64,
    pub(super) offset_delta: i32,
    pub(super) key: Option<Range<usize>>,
    pub(super) value: Option<Range<usize>>,
    /// Where the next record starts.
    pub(super) end: usize,
}

impl PlainLayout {
    /// Parse the record at the start of `chunk`.
    ///
    /// `None` covers both unusual and broken records. The general decoder then
    /// reads the record or reports Java's error.
    #[inline]
    pub(super) fn parse(chunk: &[u8]) -> Option<Self> {
        let (len, body) = read_short_zigzag_i32(chunk, 0)?;
        let end = body + usize::try_from(len).ok()?;
        let record = chunk.get(..end)?;
        if *record.get(body)? != 0 {
            return None;
        }
        let (timestamp_delta, at) = read_short_zigzag_i32(record, body + 1)?;
        let (offset_delta, at) = read_offset_delta(record, at)?;
        let (key, at) = read_field(record, at)?;
        let (value, at) = read_field(record, at)?;
        (record.get(at..)? == [0]).then_some(Self {
            timestamp_delta: i64::from(timestamp_delta),
            offset_delta,
            key,
            value,
            end,
        })
    }
}

/// A nullable field: its bytes and the index after them.
#[inline]
fn read_field(record: &[u8], at: usize) -> Option<(Option<Range<usize>>, usize)> {
    let (len, start) = read_short_zigzag_i32(record, at)?;
    if len == -1 {
        return Some((None, start));
    }
    let end = start + usize::try_from(len).ok()?;
    (end <= record.len()).then_some((Some(start..end), end))
}

/// Decode a [`PlainLayout`] record. Any other leaves `buf` unchanged.
pub(super) fn try_plain_record(
    buf: &mut Bytes,
    base_offset: i64,
    base_timestamp: i64,
) -> Option<Record> {
    let layout = PlainLayout::parse(buf)?;
    let record = Record {
        offset: record_offset(base_offset, layout.offset_delta)?,
        timestamp: record_timestamp(base_timestamp, layout.timestamp_delta)?,
        key: layout.key.map(|range| buf.slice(range)),
        value: layout.value.map(|range| buf.slice(range)),
        headers: Vec::new(),
    };
    buf.advance(layout.end);
    Some(record)
}

/// Java `DefaultRecord.readFrom` (magic-v2 inner record).
#[cfg(test)]
pub(super) fn decode_record<B: Buf>(
    buf: &mut B,
    base_offset: i64,
    base_timestamp: i64,
) -> Result<Record> {
    let mut metadata = DecodeMetadataBudget::for_wire_limit(DEFAULT_MAX_RECORD_BATCH_DECODE_BYTES);
    decode_record_mode::<false, _>(buf, base_offset, base_timestamp, &mut metadata)
}

fn decode_record_mode<const WIRE_WRAP: bool, B: Buf>(
    buf: &mut B,
    base_offset: i64,
    base_timestamp: i64,
    metadata: &mut DecodeMetadataBudget,
) -> Result<Record> {
    let size_of_body_in_bytes = buf::get_varint(buf)?;
    if size_of_body_in_bytes < 0 {
        return Err(Error::protocol("negative record length"));
    }
    let remaining = buf.remaining();
    let len_usize = buf::usize_from_i32(size_of_body_in_bytes)?;
    if remaining < len_usize {
        return Err(Error::protocol(format!(
            "Invalid record size: expected {size_of_body_in_bytes} bytes in record payload, but instead the buffer has only {remaining} remaining bytes."
        )));
    }
    let mut inner = buf.copy_to_bytes(len_usize);
    let attributes = buf::get_i8(&mut inner)?;
    if attributes != 0 {
        return Err(Error::protocol(format!(
            "Unexpected attributes in DefaultRecord: {attributes}"
        )));
    }
    let timestamp_delta = buf::get_varlong(&mut inner)?;
    let offset_delta = buf::get_varint(&mut inner)?;
    let key = read_bytes_varint(&mut inner)?;
    let value = read_bytes_varint(&mut inner)?;
    let num_headers = buf::get_varint(&mut inner)?;
    if num_headers < 0 {
        return Err(Error::protocol(format!(
            "Found invalid number of record headers {num_headers}"
        )));
    }
    let num_headers_usize = buf::usize_from_i32(num_headers)?;
    // Java first compares the count with the remaining bytes. A negative key
    // length can occupy the last byte and must be reported as such.
    if num_headers_usize > inner.remaining() {
        return Err(Error::protocol(format!(
            "Found invalid number of record headers. {num_headers} is larger than the remaining size of the buffer"
        )));
    }
    metadata.require::<Header>(num_headers_usize)?;
    let mut headers = Vec::new();
    for _ in 0..num_headers_usize {
        let header_key_size = buf::get_varint(&mut inner)?;
        if header_key_size < 0 {
            return Err(Error::protocol(format!(
                "Invalid negative header key size {header_key_size}"
            )));
        }
        let key_len_usize = buf::usize_from_i32(header_key_size)?;
        buf::need(&inner, key_len_usize)?;
        let key_buf = buf::copy_exact(&mut inner, key_len_usize)?;
        let key = String::from_utf8(key_buf).map_err(|e| Error::protocol(e.to_string()))?;
        let value = read_bytes_varint(&mut inner)?;
        metadata.reserve_one(&mut headers, 8, num_headers_usize)?;
        headers.push(Header { key, value });
    }
    if inner.remaining() != 0 {
        let consumed = len_usize - inner.remaining();
        return Err(Error::protocol(format!(
            "Invalid record size: expected to read {size_of_body_in_bytes} bytes in record payload, but instead read {consumed}"
        )));
    }
    Ok(Record {
        offset: if WIRE_WRAP {
            base_offset.wrapping_add(i64::from(offset_delta))
        } else {
            record_offset(base_offset, offset_delta)
                .ok_or_else(|| Error::protocol(OFFSET_OVERFLOW))?
        },
        timestamp: if WIRE_WRAP {
            base_timestamp.wrapping_add(timestamp_delta)
        } else {
            record_timestamp(base_timestamp, timestamp_delta)
                .ok_or_else(|| Error::protocol(TIMESTAMP_OVERFLOW))?
        },
        key,
        value,
        headers,
    })
}

fn read_bytes_varint<B: Buf>(buf: &mut B) -> Result<Option<Bytes>> {
    let len = buf::get_varint(buf)?;
    buf::read_bytes(buf, len)
}

#[cfg(test)]
mod tests;
