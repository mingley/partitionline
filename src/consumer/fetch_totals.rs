//! Per-topic record and byte counts.

use super::record::FetchedRecord;
use super::Consumer;
use bytes::Bytes;
use std::collections::HashMap;
use std::sync::Arc;
use std::time::Duration;

impl Consumer {
    pub(super) fn add_fetch_totals(&mut self, topic: &Arc<str>, records: u64, bytes: u64) {
        if records == 0 {
            return;
        }
        if let Some(totals) = self.fetch_return_totals.get_mut(topic.as_ref()) {
            totals.0 = totals.0.saturating_add(records);
            totals.1 = totals.1.saturating_add(bytes);
        } else {
            let _previous = self
                .fetch_return_totals
                .insert(Arc::clone(topic), (records, bytes));
        }
    }
}

pub(super) type FetchTotals = HashMap<Arc<str>, (u64, u64)>;

/// Reset staged counts without discarding the topic keys.
pub(super) fn reset_fetch_totals(totals: &mut FetchTotals) {
    for value in totals.values_mut() {
        *value = (0, 0);
    }
}

/// Record per-topic fetch totals when they match `record_count`.
///
/// Matching totals keep each topic key and reset the counts, so the next poll
/// updates the same map entry. An empty poll keeps every key. A poll that
/// returned records drops topics that contributed nothing. A mismatch zeros
/// the counts and returns none; the caller sums the returned records instead.
pub(super) fn note_returned_totals(
    totals: &mut FetchTotals,
    metrics: &mut HashMap<Arc<str>, crate::metrics::FetchTopicTracker>,
    record_count: usize,
    elapsed: Duration,
) -> Option<u64> {
    let mut staged_records = 0u64;
    let mut staged_bytes = 0u64;
    for (count, topic_bytes) in totals.values() {
        staged_records = staged_records.saturating_add(*count);
        staged_bytes = staged_bytes.saturating_add(*topic_bytes);
    }
    if staged_records != u64::try_from(record_count).unwrap_or(u64::MAX) {
        zero_fetch_totals(totals);
        return None;
    }
    let mut fresh = Vec::new();
    for (topic, (count, topic_bytes)) in totals.iter() {
        if *count != 0 {
            if let Some(tracker) = metrics.get_mut(topic.as_ref()) {
                tracker.note_fetched(*count, *topic_bytes, elapsed);
            } else {
                fresh.push((Arc::clone(topic), *count, *topic_bytes));
            }
        }
    }
    for (topic, count, topic_bytes) in fresh {
        let tracker = crate::metrics::FetchTopicTracker::new();
        tracker.note_fetched(count, topic_bytes, elapsed);
        let _ = metrics.insert(topic, tracker);
    }
    if staged_records == 0 {
        return Some(staged_bytes);
    }
    totals.retain(|_, value| std::mem::take(value).0 != 0);
    Some(staged_bytes)
}

pub(super) fn zero_fetch_totals(totals: &mut FetchTotals) {
    for value in totals.values_mut() {
        *value = (0, 0);
    }
}

pub(super) fn record_payload_bytes(rec: &FetchedRecord) -> usize {
    let k = rec.key.as_ref().map_or(0, |key| key.len());
    let v = rec.value.as_ref().map_or(0, Bytes::len);
    k.saturating_add(v)
}

pub(super) fn record_header_bytes(rec: &FetchedRecord) -> usize {
    rec.headers
        .iter()
        .map(|h| {
            h.key
                .len()
                .saturating_add(h.value.as_ref().map_or(0, Bytes::len))
        })
        .fold(0, usize::saturating_add)
}

pub(super) fn record_bytes(rec: &FetchedRecord) -> usize {
    record_payload_bytes(rec).saturating_add(record_header_bytes(rec))
}

pub(super) fn single_record_bytes(rec: &crate::protocol::records::Record) -> usize {
    let k = rec.key.as_ref().map_or(0, Bytes::len);
    let v = rec.value.as_ref().map_or(0, Bytes::len);
    let h: usize = rec
        .headers
        .iter()
        .map(|h| {
            h.key
                .len()
                .saturating_add(h.value.as_ref().map_or(0, Bytes::len))
        })
        .fold(0, usize::saturating_add);
    k.saturating_add(v).saturating_add(h)
}

pub(super) fn batch_records_bytes(records: &[crate::protocol::records::Record]) -> usize {
    records
        .iter()
        .map(single_record_bytes)
        .fold(0, usize::saturating_add)
}

/// Count returned records once for the fetch total and the topic metrics.
///
/// Each record is counted once. Topic totals keep the same record and byte counts.
pub(super) fn account_fetched_delivery(
    metrics: &mut HashMap<Arc<str>, crate::metrics::FetchTopicTracker>,
    recs: &[FetchedRecord],
    latency: Duration,
) -> u64 {
    let mut totals: HashMap<&str, (u64, u64)> = HashMap::new();
    let mut sum = 0u64;
    for record in recs {
        let bytes = fetched_bytes(record);
        sum = sum.saturating_add(bytes);
        let entry = totals.entry(record.topic.as_str()).or_insert((0, 0));
        entry.0 = entry.0.saturating_add(1);
        entry.1 = entry.1.saturating_add(bytes);
    }
    for (topic, (count, bytes)) in totals {
        metrics
            .entry(Arc::from(topic))
            .or_insert_with(crate::metrics::FetchTopicTracker::new)
            .note_fetched(count, bytes, latency);
    }
    sum
}

fn fetched_bytes(rec: &FetchedRecord) -> u64 {
    u64::try_from(record_payload_bytes(rec)).unwrap_or(u64::MAX)
}

#[cfg(test)]
mod tests;
