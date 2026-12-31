//! Delivered records, their memory, and the buffers kept between polls.

use super::acquisition::{
    acquisition_at, acquisition_storage_bytes, retain_pending_share, retain_topic_runs,
    AcquisitionMap,
};
use super::fetch::{PreparedShareFetch, ReadyShareFetch};
use super::record::ShareRecord;
use super::ShareGroup;
use crate::protocol::records::Header;
use crate::protocol::share::{ShareFetchTopic, ShareFetchedTopic};
use bytes::Bytes;
use std::collections::{BTreeMap, HashMap, HashSet};
use std::sync::Arc;
use std::time::Instant;

fn take_delivery(pending: &mut Vec<ShareRecord>, count: usize) -> Vec<ShareRecord> {
    let count = count.min(pending.len());
    if count == pending.len() {
        return std::mem::take(pending);
    }
    let rest = pending.split_off(count);
    std::mem::replace(pending, rest)
}

pub(super) fn take_record_buf(spare: &mut Vec<ShareRecord>) -> Vec<ShareRecord> {
    let mut incoming = std::mem::take(spare);
    incoming.clear();
    incoming
}

pub(super) fn park_record_buf(spare: &mut Vec<ShareRecord>, incoming: Vec<ShareRecord>) {
    if incoming.capacity() > spare.capacity() {
        *spare = incoming;
    }
}

pub(super) fn park_fetched_topics(
    spare: &mut Vec<ShareFetchedTopic>,
    topics: Vec<ShareFetchedTopic>,
) {
    if topics.capacity() > spare.capacity() {
        *spare = topics;
    }
}

pub(super) fn reserve_share_delivery(pending: &mut Vec<ShareRecord>, additional: usize) {
    let needed = pending.len().saturating_add(additional);
    if pending.capacity() < needed {
        pending.reserve(needed - pending.len());
    }
}

fn park_capped<T>(pool: &mut Vec<T>, item: T) {
    if pool.len() < 8 {
        pool.push(item);
    }
}

impl ShareGroup {
    pub(super) fn decoded_byte_limit(&self) -> usize {
        let hard = crate::protocol::records::DEFAULT_MAX_RECORD_BATCH_DECODE_BYTES;
        if self.cfg.buffer_memory == 0 {
            hard
        } else {
            self.cfg.buffer_memory.min(hard)
        }
    }

    pub(super) async fn prune_expired_acquisitions(&mut self) {
        let poisoned: Vec<_> = self
            .share_conns
            .iter()
            .filter(|(_, peer)| peer.conn.is_closed())
            .map(|(node, _)| *node)
            .collect();
        for node in poisoned {
            self.reset_node_session(node).await;
        }
        let now = Instant::now();
        retain_topic_runs(&mut self.acquisitions, |_, run| {
            run.acquisition.expires_at.is_none_or(|expiry| expiry > now)
        });
        let acquisitions = &self.acquisitions;
        retain_pending_share(&mut self.pending_delivery, |record| {
            acquisition_at(acquisitions, &record.topic, record.partition, record.offset)
                .is_some_and(|found| found.delivery_count == record.delivery_count)
        });
    }

    pub(super) fn drain_pending_delivery(&mut self) -> Vec<ShareRecord> {
        let count = self
            .cfg
            .max_poll_records
            .unwrap_or(usize::MAX)
            .min(self.pending_delivery.len());
        take_delivery(&mut self.pending_delivery, count)
    }

    pub(super) fn take_share_ids(&mut self) -> BTreeMap<[u8; 16], Vec<i32>> {
        self.spare_fetch_ids.pop().unwrap_or_default()
    }

    pub(super) fn take_share_topics(&mut self) -> Vec<ShareFetchTopic> {
        self.spare_fetch_topics.pop().unwrap_or_default()
    }

    pub(super) fn park_share_ids(&mut self, ids: BTreeMap<[u8; 16], Vec<i32>>) {
        park_capped(&mut self.spare_fetch_ids, ids);
    }

    pub(super) fn park_share_topics(&mut self, topics: Vec<ShareFetchTopic>) {
        park_capped(&mut self.spare_fetch_topics, topics);
    }

    pub(super) fn park_prepared(&mut self, prepared: &mut Vec<PreparedShareFetch>) {
        for job in prepared.drain(..) {
            self.park_share_ids(job.by_id);
            self.park_share_topics(job.topics);
        }
    }

    pub(super) fn take_prepared(&mut self) -> Vec<PreparedShareFetch> {
        std::mem::take(&mut self.spare_prepared)
    }

    pub(super) fn keep_prepared(&mut self, mut prepared: Vec<PreparedShareFetch>) {
        self.park_prepared(&mut prepared);
        if prepared.capacity() > self.spare_prepared.capacity() {
            self.spare_prepared = prepared;
        }
    }

    pub(super) fn take_share_ready(&mut self) -> Vec<ReadyShareFetch> {
        std::mem::take(&mut self.spare_ready)
    }

    pub(super) fn keep_share_ready(&mut self, mut ready: Vec<ReadyShareFetch>) {
        for reply in ready.drain(..) {
            self.park_share_ids(reply.by_id);
        }
        if ready.capacity() > self.spare_ready.capacity() {
            self.spare_ready = ready;
        }
    }
}

/// Remove records whose topic was deleted and created again.
///
/// A topic that is not listed stays, in its original order.
pub(super) fn drop_share_records_for_topics(records: &mut Vec<ShareRecord>, topics: &[Arc<str>]) {
    if records.is_empty() || topics.is_empty() {
        return;
    }
    let mut dropped = HashSet::with_capacity(topics.len());
    for topic in topics {
        let _inserted = dropped.insert(topic.as_ref());
    }
    retain_pending_share(records, |record| !dropped.contains(record.topic.as_str()));
}

/// Count returned share records once for the poll total and the topic metrics.
///
/// Each record is counted once. Topic totals keep the same record and byte counts.
pub(super) fn account_share_delivery(
    metrics: &mut HashMap<String, crate::metrics::FetchTopicTracker>,
    recs: &[ShareRecord],
    latency: std::time::Duration,
) -> u64 {
    let mut totals: HashMap<&str, (u64, u64)> = HashMap::new();
    let mut sum = 0u64;
    for record in recs {
        let bytes = share_record_bytes(record);
        sum = sum.saturating_add(bytes);
        let entry = totals.entry(record.topic.as_str()).or_insert((0, 0));
        entry.0 = entry.0.saturating_add(1);
        entry.1 = entry.1.saturating_add(bytes);
    }
    for (topic, (count, bytes)) in totals {
        metrics
            .entry(topic.to_owned())
            .or_insert_with(crate::metrics::FetchTopicTracker::new)
            .note_fetched(count, bytes, latency);
    }
    sum
}

fn share_record_bytes(rec: &ShareRecord) -> u64 {
    let k = rec.key.as_ref().map(Bytes::len).unwrap_or(0);
    let v = rec.value.as_ref().map(Bytes::len).unwrap_or(0);
    let headers = rec
        .headers
        .iter()
        .map(|h| {
            h.key
                .len()
                .saturating_add(h.value.as_ref().map(Bytes::len).unwrap_or(0))
        })
        .fold(0usize, usize::saturating_add);
    u64::try_from(k.saturating_add(v).saturating_add(headers)).unwrap_or(u64::MAX)
}

fn share_record_storage_bytes(rec: &ShareRecord) -> usize {
    usize::try_from(share_record_bytes(rec))
        .unwrap_or(usize::MAX)
        .saturating_add(std::mem::size_of::<ShareRecord>())
        .saturating_add(rec.topic.len())
        .saturating_add(
            rec.headers
                .len()
                .saturating_mul(std::mem::size_of::<Header>()),
        )
}

/// Record bytes plus new acquisition metadata.
pub(super) fn share_delivery_accounted_bytes(
    incoming: &[ShareRecord],
    acquisitions: &AcquisitionMap,
) -> usize {
    let mut incoming_bytes = 0usize;
    let mut new_metadata_bytes = 0usize;
    for record in incoming {
        incoming_bytes = incoming_bytes.saturating_add(share_record_storage_bytes(record));
        if acquisition_at(acquisitions, &record.topic, record.partition, record.offset).is_none() {
            new_metadata_bytes =
                new_metadata_bytes.saturating_add(acquisition_storage_bytes(&record.topic));
        }
    }
    incoming_bytes.saturating_add(new_metadata_bytes)
}

#[cfg(test)]
mod tests;
