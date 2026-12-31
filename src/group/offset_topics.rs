//! Group offsets by topic for OffsetCommit and OffsetFetch.

use crate::consumer::{OffsetAndMetadata, TopicPartition};
use crate::protocol::group::{OffsetFetchTopic, OffsetPartition, OffsetTopic};
use std::collections::{HashMap, HashSet};
use std::sync::Arc;

#[cfg(test)]
fn group_shared_offset_topics(
    items: &[(Arc<str>, i32, i64)],
    epoch_of: impl Fn(&str, i32) -> i32,
) -> Vec<OffsetTopic> {
    let mut topics = Vec::new();
    refill_shared_offset_topics(&mut topics, items, epoch_of);
    topics
}

pub(super) fn refill_shared_offset_topics(
    topics: &mut Vec<OffsetTopic>,
    items: &[(Arc<str>, i32, i64)],
    epoch_of: impl Fn(&str, i32) -> i32,
) {
    let mut used = 0usize;
    let mut slots: HashMap<&str, usize> = HashMap::new();
    for (topic, partition, offset) in items {
        let part = OffsetPartition {
            partition: *partition,
            offset: *offset,
            leader_epoch: epoch_of(topic.as_ref(), *partition),
            metadata: String::new(),
        };
        if let Some(&index) = slots.get(topic.as_ref()) {
            if let Some(slot) = topics.get_mut(index) {
                slot.partitions.push(part);
            }
        } else {
            if let Some(slot) = topics.get_mut(used) {
                if slot.topic != topic.as_ref() {
                    slot.topic.clear();
                    slot.topic.push_str(topic.as_ref());
                }
                slot.partitions.clear();
                slot.partitions.push(part);
            } else {
                topics.push(OffsetTopic {
                    topic: topic.as_ref().to_owned(),
                    partitions: vec![part],
                });
            }
            let _ = slots.insert(topic.as_ref(), used);
            used = used.saturating_add(1);
        }
    }
    topics.truncate(used);
}

pub(crate) fn group_offset_topics(
    items: &[(TopicPartition, OffsetAndMetadata)],
) -> Vec<OffsetTopic> {
    let mut topics = Vec::new();
    refill_offset_topics(&mut topics, items);
    topics
}

fn place_offset_partition<'a>(
    topics: &mut Vec<OffsetTopic>,
    seen: &mut Vec<HashSet<i32>>,
    slots: &mut HashMap<&'a str, usize>,
    used: &mut usize,
    topic: &'a str,
    part: OffsetPartition,
) {
    if let Some(&index) = slots.get(topic) {
        let Some(known) = seen.get_mut(index) else {
            return;
        };
        if !known.insert(part.partition) {
            return;
        }
        let Some(slot) = topics.get_mut(index) else {
            return;
        };
        slot.partitions.push(part);
        return;
    }
    let partition = part.partition;
    if let Some(slot) = topics.get_mut(*used) {
        if slot.topic != topic {
            slot.topic.clear();
            slot.topic.push_str(topic);
        }
        slot.partitions.clear();
        slot.partitions.push(part);
    } else {
        topics.push(OffsetTopic {
            topic: topic.to_owned(),
            partitions: vec![part],
        });
    }
    if let Some(known) = seen.get_mut(*used) {
        known.clear();
        let _ = known.insert(partition);
    } else {
        let mut known = HashSet::new();
        let _ = known.insert(partition);
        seen.push(known);
    }
    let _ = slots.insert(topic, *used);
    *used = used.saturating_add(1);
}

pub(super) fn refill_offset_topics(
    topics: &mut Vec<OffsetTopic>,
    items: &[(TopicPartition, OffsetAndMetadata)],
) {
    let mut used = 0usize;
    let mut seen = Vec::new();
    let mut slots = HashMap::new();
    for (tp, md) in items {
        place_offset_partition(
            topics,
            &mut seen,
            &mut slots,
            &mut used,
            tp.topic.as_str(),
            OffsetPartition {
                partition: tp.partition,
                offset: md.offset,
                leader_epoch: md.wire_epoch(),
                metadata: md.metadata.clone(),
            },
        );
    }
    topics.truncate(used);
}

fn place_fetched_partition<'a>(
    topics: &mut Vec<OffsetFetchTopic>,
    seen: &mut Vec<HashSet<i32>>,
    slots: &mut HashMap<&'a str, usize>,
    used: &mut usize,
    topic: &'a str,
    part: i32,
) {
    if let Some(&index) = slots.get(topic) {
        let Some(slot) = topics.get_mut(index) else {
            return;
        };
        let Some(known) = seen.get_mut(index) else {
            return;
        };
        if !known.insert(part) {
            return;
        }
        slot.partitions.push(part);
        return;
    }
    if let Some(slot) = topics.get_mut(*used) {
        if slot.topic != topic {
            slot.topic.clear();
            slot.topic.push_str(topic);
        }
        slot.partitions.clear();
        slot.partitions.push(part);
    } else {
        topics.push(OffsetFetchTopic {
            topic: topic.to_owned(),
            partitions: vec![part],
        });
    }
    if let Some(known) = seen.get_mut(*used) {
        known.clear();
        let _ = known.insert(part);
    } else {
        let mut known = HashSet::new();
        let _ = known.insert(part);
        seen.push(known);
    }
    let _ = slots.insert(topic, *used);
    *used = used.saturating_add(1);
}

pub(super) fn refill_offset_fetch_topics<'a>(
    topics: &'a mut Vec<OffsetFetchTopic>,
    wanted: &'a [(String, i32)],
) {
    let mut used = 0usize;
    let mut seen = Vec::new();
    let mut slots = HashMap::new();
    for (topic, part) in wanted {
        place_fetched_partition(topics, &mut seen, &mut slots, &mut used, topic, *part);
    }
    topics.truncate(used);
}

pub(super) fn refill_topic_partitions(
    topics: &mut Vec<OffsetFetchTopic>,
    wanted: &[TopicPartition],
) {
    let mut used = 0usize;
    let mut seen = Vec::new();
    let mut slots = HashMap::new();
    for tp in wanted {
        place_fetched_partition(
            topics,
            &mut seen,
            &mut slots,
            &mut used,
            tp.topic.as_str(),
            tp.partition,
        );
    }
    topics.truncate(used);
}

pub(crate) fn group_offset_fetch_topics(wanted: &[TopicPartition]) -> Vec<OffsetFetchTopic> {
    let mut topics = Vec::new();
    refill_topic_partitions(&mut topics, wanted);
    topics
}

#[cfg(test)]
mod tests;
