//! One decoded record.

use super::control::EndTransactionMarker;
use super::encode::EncodeRecord;
use super::header::Header;
use super::record_wire::{record_body_size, record_size_upper_bound};
use super::timestamp_type::TimestampType;
use super::MAGIC_V2;
use crate::error::{Error, Result};
use crate::protocol::buf;
use bytes::Bytes;
use std::fmt;

/// One record inside a magic-v2 batch.
///
/// [`std::fmt::Display`] is Java `DefaultRecord.toString` (`key=N bytes`; null is
/// `0 bytes`, not `keySize` `-1`).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Record {
    /// Log offset after decode; relative to the batch base when building with
    /// [`RecordBatch::from_records`](super::RecordBatch::from_records).
    pub offset: i64,
    /// Timestamp in milliseconds since the Unix epoch.
    pub timestamp: i64,
    /// Optional key.
    pub key: Option<Bytes>,
    /// Optional value.
    pub value: Option<Bytes>,
    /// Record headers.
    pub headers: Vec<Header>,
}

impl Record {
    /// Java `Record.EMPTY_HEADERS`.
    pub const EMPTY_HEADERS: &'static [Header] = &[];
    /// Java `DefaultRecord.MAX_RECORD_OVERHEAD` (max bytes excluding key, value, and headers).
    pub const MAX_RECORD_OVERHEAD: i32 = 21;

    /// Java `Record.offset`.
    #[must_use]
    pub fn offset(&self) -> i64 {
        self.offset
    }

    /// Java `Record.timestamp`.
    #[must_use]
    pub fn timestamp(&self) -> i64 {
        self.timestamp
    }

    /// Java `Record.key` (`None` is Java `null`).
    #[must_use]
    pub fn key(&self) -> Option<&[u8]> {
        self.key.as_deref()
    }

    /// Java `Record.hasKey`.
    #[must_use]
    pub fn has_key(&self) -> bool {
        self.key.is_some()
    }

    /// Java `Record.value` (`None` is Java `null`).
    #[must_use]
    pub fn value(&self) -> Option<&[u8]> {
        self.value.as_deref()
    }

    /// Java `Record.hasValue`.
    #[must_use]
    pub fn has_value(&self) -> bool {
        self.value.is_some()
    }

    /// Java `Record.keySize` (`-1` when there is no key).
    #[must_use]
    pub fn key_size(&self) -> i32 {
        self.key
            .as_ref()
            .map(|b| i32::try_from(b.len()).unwrap_or(i32::MAX))
            .unwrap_or(-1)
    }

    /// Java `Record.valueSize` (`-1` when the value is null).
    #[must_use]
    pub fn value_size(&self) -> i32 {
        self.value
            .as_ref()
            .map(|b| i32::try_from(b.len()).unwrap_or(i32::MAX))
            .unwrap_or(-1)
    }

    /// Java `Record.headers`.
    #[must_use]
    pub fn headers(&self) -> &[Header] {
        &self.headers
    }

    /// Java `Headers.lastHeader`.
    #[must_use]
    pub fn last_header(&self, key: &str) -> Option<&Header> {
        Header::last_in(&self.headers, key)
    }

    /// Java `Headers.headers(String)`.
    pub fn headers_for_key<'a>(&'a self, key: &'a str) -> impl Iterator<Item = &'a Header> + 'a {
        Header::for_key(&self.headers, key)
    }

    /// Java `Record.hasMagic`. Magic-v2 is `true` when `magic` is 2 or greater.
    #[must_use]
    pub fn has_magic(&self, magic: i8) -> bool {
        magic >= MAGIC_V2
    }

    /// Java `DefaultRecord.isCompressed` (always `false`; compression is on the batch).
    #[must_use]
    pub fn is_compressed(&self) -> bool {
        false
    }

    /// Java `DefaultRecord.hasTimestampType` (always `false`; timestamp type is on the batch).
    #[must_use]
    pub fn has_timestamp_type(&self, _timestamp_type: TimestampType) -> bool {
        false
    }

    /// Java `DefaultRecord.sizeOfBodyInBytes` (no length-prefix varint).
    ///
    /// `offset_delta` / `timestamp_delta` are the magic-v2 relative fields
    /// (`offset - baseOffset`, `timestamp - baseTimestamp`).
    pub fn size_of_body_in_bytes(&self, offset_delta: i32, timestamp_delta: i64) -> Result<i32> {
        record_body_size(
            &EncodeRecord::from_record(self),
            offset_delta,
            timestamp_delta,
        )
    }

    /// Java `DefaultRecord.sizeInBytes(int, long, ByteBuffer, ByteBuffer, Header[])`.
    ///
    /// Body size plus the zigzag varint that prefixes the body on the wire.
    pub fn size_in_bytes(&self, offset_delta: i32, timestamp_delta: i64) -> Result<i32> {
        let body = self.size_of_body_in_bytes(offset_delta, timestamp_delta)?;
        body.checked_add(buf::size_of_varint(body))
            .ok_or_else(|| Error::protocol("length exceeds i32"))
    }

    /// Java `DefaultRecord.recordSizeUpperBound` (`MAX_RECORD_OVERHEAD` plus
    /// key, value, and headers; not the on-wire size).
    pub fn record_size_upper_bound(&self) -> Result<i32> {
        record_size_upper_bound(self.key(), self.value(), self.headers())
    }

    /// Control record for [`EndTransactionMarker`] (Java
    /// `MemoryRecordsBuilder.appendEndTxnMarker`).
    pub fn from_end_transaction_marker(
        timestamp: i64,
        marker: &EndTransactionMarker,
    ) -> Result<Self> {
        let key = marker.control_type().record_key()?;
        Ok(Self {
            offset: 0,
            timestamp,
            key: Some(Bytes::copy_from_slice(&key)),
            value: Some(Bytes::copy_from_slice(&marker.serialize_value())),
            headers: Vec::new(),
        })
    }
}

impl fmt::Display for Record {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("DefaultRecord(offset=")?;
        write!(f, "{}", self.offset())?;
        f.write_str(", timestamp=")?;
        write!(f, "{}", self.timestamp())?;
        f.write_str(", key=")?;
        write!(
            f,
            "{} bytes, value=",
            self.key.as_ref().map_or(0, Bytes::len)
        )?;
        write!(f, "{} bytes)", self.value.as_ref().map_or(0, Bytes::len))
    }
}
