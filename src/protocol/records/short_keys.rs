//! Visiting records with short keys without allocating.

use super::decode_record::PlainLayout;
use super::record_wire::{record_offset, record_timestamp};
use super::timestamp_type::TimestampType;
use crate::error::Result;
use crate::protocol::buf;
use bytes::Bytes;

/// A record with its key copied inline. Longer keys need the full decoder.
pub(crate) struct ShortKeyRecord {
    pub(crate) offset: i64,
    pub(crate) timestamp: i64,
    pub(crate) key: Option<([u8; 24], u8)>,
    pub(crate) value: Option<Bytes>,
}

pub(crate) struct ShortKeyBatch {
    pub(crate) partition_leader_epoch: i32,
    pub(crate) timestamp_type: TimestampType,
    pub(crate) max_timestamp: i64,
}

pub(super) struct ShortVisit<'a> {
    pub(super) source: &'a Bytes,
    pub(super) at: usize,
    pub(super) base_offset: i64,
    pub(super) base_timestamp: i64,
    pub(super) left: usize,
    pub(super) meta: ShortKeyBatch,
}

pub(super) enum ShortPull {
    More,
    Done,
    Mismatch,
}

pub(super) fn pull_short_visit(
    visit: &mut ShortVisit<'_>,
    limit: usize,
    on_record: &mut impl FnMut(ShortKeyRecord, &ShortKeyBatch),
) -> Result<ShortPull> {
    let mut left = limit.max(1);
    while visit.left > 0 && left > 0 {
        let Some(record) = try_plain_short_key::<true>(
            visit.source,
            &mut visit.at,
            visit.base_offset,
            visit.base_timestamp,
        ) else {
            return Ok(ShortPull::Mismatch);
        };
        on_record(record, &visit.meta);
        visit.left = visit.left.saturating_sub(1);
        left = left.saturating_sub(1);
    }
    if visit.left > 0 {
        return Ok(ShortPull::More);
    }
    if visit.at != visit.source.len() {
        return Ok(ShortPull::Mismatch);
    }
    Ok(ShortPull::Done)
}

pub(super) fn try_plain_short_key<const MATERIALIZE: bool>(
    source: &Bytes,
    at: &mut usize,
    base_offset: i64,
    base_timestamp: i64,
) -> Option<ShortKeyRecord> {
    let chunk = source.get(*at..)?;
    // A null key and single-byte varints put the value at byte six.
    // The body also has six non-value bytes, including the header count.
    // Both lengths are zigzag encoded, so their difference must be 12.
    if let Some(&[body, 0, time, delta, 1, len]) = chunk.first_chunk() {
        if (body | time | delta) < 128 && len & 1 == 0 && body.checked_sub(12) == Some(len) {
            let end = 6 + usize::from(len >> 1);
            if chunk.get(end) != Some(&0) {
                return None;
            }
            let offset = record_offset(base_offset, buf::unzigzag_varint(u32::from(delta)))?;
            let timestamp =
                record_timestamp(base_timestamp, buf::unzigzag_varlong(u64::from(time)))?;
            let base = *at;
            let value = MATERIALIZE.then(|| source.slice(base + 6..base + end));
            *at = base + end + 1;
            return Some(ShortKeyRecord {
                offset,
                timestamp,
                key: None,
                value,
            });
        }
    }
    let layout = PlainLayout::parse(chunk)?;
    if layout.key.as_ref().is_some_and(|key| key.len() > 24) {
        return None;
    }
    let offset = record_offset(base_offset, layout.offset_delta)?;
    let timestamp = record_timestamp(base_timestamp, layout.timestamp_delta)?;
    let (mut key, mut value) = (None, None);
    if MATERIALIZE {
        if let Some(range) = layout.key {
            let mut copied = [0; 24];
            let len = u8::try_from(range.len()).ok()?;
            copied
                .get_mut(..range.len())?
                .copy_from_slice(chunk.get(range)?);
            key = Some((copied, len));
        }
        value = layout
            .value
            .map(|range| source.slice(*at + range.start..*at + range.end));
    }
    *at += layout.end;
    Some(ShortKeyRecord {
        offset,
        timestamp,
        key,
        value,
    })
}

#[cfg(test)]
mod tests;
