//! Matching acknowledgements to the batches sent.

use super::super::pending::Pending;
use super::topic_ids::name_for_topic_id;
use crate::error::{Error, Result};
use crate::protocol::api::ProduceAck;
use std::collections::{HashMap, HashSet};
use std::sync::Arc;

#[derive(Default)]
pub(crate) struct AckIndex {
    pub(crate) topics: HashMap<Arc<str>, HashMap<i32, (usize, u64)>>,
    pub(crate) generation: u64,
    /// Topic id to the first sent name. Cleared when a multi-topic v13 response is matched.
    pub(crate) by_uuid: HashMap<[u8; 16], Arc<str>>,
}

impl AckIndex {
    pub(crate) async fn fill(&mut self, groups: &[(Arc<str>, i32, Vec<Pending>)]) {
        self.generation = self.generation.wrapping_add(1);
        let generation = self.generation;
        let one_topic = match groups.first() {
            Some((topic, _, _)) => {
                let mut same = true;
                for (name, _, _) in groups {
                    if !Arc::ptr_eq(name, topic) {
                        same = false;
                        break;
                    }
                }
                same
            }
            None => false,
        };
        if one_topic {
            if let Some(topic) = groups.first().map(|(topic, _, _)| Arc::clone(topic)) {
                if !self.topics.contains_key(topic.as_ref()) {
                    let _ = self.topics.insert(Arc::clone(&topic), HashMap::new());
                }
                for chunk_start in (0..groups.len()).step_by(2 * 1024) {
                    let chunk_end = chunk_start.saturating_add(2 * 1024).min(groups.len());
                    if let (Some(chunk), Some(parts)) = (
                        groups.get(chunk_start..chunk_end),
                        self.topics.get_mut(topic.as_ref()),
                    ) {
                        for (offset, (_, part, _)) in chunk.iter().enumerate() {
                            let slot = chunk_start.saturating_add(offset);
                            match parts.get_mut(part) {
                                Some(entry) if entry.1 == generation => {}
                                Some(entry) => *entry = (slot, generation),
                                None => {
                                    let _ = parts.insert(*part, (slot, generation));
                                }
                            }
                        }
                    }
                }
            }
        } else {
            for (slot, (topic, part, _)) in groups.iter().enumerate() {
                if let Some(parts) = self.topics.get_mut(topic.as_ref()) {
                    match parts.get_mut(part) {
                        Some(entry) if entry.1 == generation => {}
                        Some(entry) => *entry = (slot, generation),
                        None => {
                            let _ = parts.insert(*part, (slot, generation));
                        }
                    }
                } else {
                    let mut parts = HashMap::new();
                    let _ = parts.insert(*part, (slot, generation));
                    let _ = self.topics.insert(Arc::clone(topic), parts);
                }
            }
        }
        self.drop_previous_generation(generation);
    }

    /// Drop acknowledgement slots from the previous batch.
    ///
    /// A topic left empty is still removed. The current batch stays.
    fn drop_previous_generation(&mut self, generation: u64) {
        let mut previous = std::mem::take(&mut self.topics);
        for (name, mut parts) in previous.drain() {
            if parts.len() <= 2 * 1024 {
                parts.retain(|_, entry| entry.1 == generation);
            } else {
                let mut kept = HashMap::new();
                for (partition, entry) in parts.drain() {
                    if entry.1 == generation {
                        let _ = kept.insert(partition, entry);
                    }
                }
                parts = kept;
            }
            if !parts.is_empty() {
                let _ = self.topics.insert(name, parts);
            }
        }
    }

    pub(crate) fn get(&self, topic: &str, partition: i32) -> Option<usize> {
        let (slot, generation) = self.topics.get(topic)?.get(&partition)?;
        (*generation == self.generation).then_some(*slot)
    }
}

/// First acknowledgement for one sent partition.
///
/// A name-based response with a non-UTF-8 topic is an error. A later copy of
/// the same partition is ignored, matching the indexed acknowledgement path.
pub(crate) fn place_produce_ack_slots(
    index: &AckIndex,
    acks: &[crate::protocol::api::ProduceAck],
    slots: &mut [Option<usize>],
    version: i16,
    topic_ids: &[(Arc<str>, [u8; 16])],
    by_uuid: Option<&HashMap<[u8; 16], Arc<str>>>,
) -> Result<()> {
    for (ack_at, ack) in acks.iter().enumerate() {
        let topic = if version >= 13 {
            name_for_topic_id(topic_ids, by_uuid, ack.topic_id)
        } else {
            Some(
                std::str::from_utf8(&ack.topic)
                    .map_err(|_| Error::protocol("produce response topic is not utf-8"))?,
            )
        };
        if let Some(topic) = topic {
            if let Some(slot) = index.get(topic, ack.partition) {
                if let Some(entry) = slots.get_mut(slot) {
                    if entry.is_none() {
                        *entry = Some(ack_at);
                    }
                }
            }
        }
    }
    Ok(())
}

pub(crate) fn first_matching_ack(
    version: i16,
    acks: &[ProduceAck],
    topic: &Arc<str>,
    partition: i32,
    topic_ids: &[(Arc<str>, [u8; 16])],
    by_uuid: &HashMap<[u8; 16], Arc<str>>,
) -> Result<Option<usize>> {
    for (ack_at, ack) in acks.iter().enumerate() {
        let name = if version >= 13 {
            let index = (topic_ids.len() > 1).then_some(by_uuid);
            name_for_topic_id(topic_ids, index, ack.topic_id)
        } else {
            Some(
                std::str::from_utf8(&ack.topic)
                    .map_err(|_| Error::protocol("produce response topic is not utf-8"))?,
            )
        };
        if ack.partition == partition && name.is_some_and(|name| name == topic.as_ref()) {
            return Ok(Some(ack_at));
        }
    }
    Ok(None)
}

pub(crate) fn sole_partition_acks(
    partition: i32,
    sent: &[u8; 16],
    acks: &[ProduceAck],
) -> Result<()> {
    let mut matched = false;
    for ack in acks {
        if *sent == [0; 16] || ack.topic_id == [0; 16] || ack.topic_id != *sent {
            return Err(Error::protocol(
                "Produce v13 response UUID is absent from sent snapshot",
            ));
        }
        if ack.partition != partition || matched {
            return Err(Error::protocol(
                "Produce v13 unsolicited or duplicate partition response",
            ));
        }
        matched = true;
    }
    Ok(())
}

pub(crate) fn clear_ack_parts(parts: &mut HashMap<Arc<str>, HashSet<i32>>) {
    for partitions in parts.values_mut() {
        partitions.clear();
    }
}

pub(crate) fn fill_ack_topics(
    groups: &[(Arc<str>, i32, Vec<Pending>)],
    name: Option<&Arc<str>>,
    requested: &mut HashMap<Arc<str>, HashSet<i32>>,
) {
    clear_ack_parts(requested);
    for (topic, partition, _) in groups {
        let skip =
            name.is_some_and(|name| !Arc::ptr_eq(topic, name) && topic.as_ref() != name.as_ref());
        if !skip {
            if let Some(parts) = requested.get_mut(topic.as_ref()) {
                let _ = parts.insert(*partition);
            } else {
                let mut parts = HashSet::new();
                let _ = parts.insert(*partition);
                let _ = requested.insert(Arc::clone(topic), parts);
            }
        }
    }
}

pub(crate) fn ack_partition_is_new(
    seen: &mut HashMap<Arc<str>, HashSet<i32>>,
    topic: &Arc<str>,
    partition: i32,
) -> bool {
    if let Some(parts) = seen.get_mut(topic.as_ref()) {
        return parts.insert(partition);
    }
    let mut parts = HashSet::new();
    let _ = parts.insert(partition);
    let _ = seen.insert(Arc::clone(topic), parts);
    true
}

pub(crate) fn solicited_v13_acks(
    groups: &[(Arc<str>, i32, Vec<Pending>)],
    acks: &[ProduceAck],
    by_id: &HashMap<[u8; 16], Arc<str>>,
    requested: &mut HashMap<Arc<str>, HashSet<i32>>,
    seen: &mut HashMap<Arc<str>, HashSet<i32>>,
) -> Result<()> {
    fill_ack_topics(groups, None, requested);
    clear_ack_parts(seen);
    accept_solicited_acks(acks, by_id, requested, seen)
}

fn accept_solicited_acks(
    acks: &[ProduceAck],
    by_id: &HashMap<[u8; 16], Arc<str>>,
    requested: &HashMap<Arc<str>, HashSet<i32>>,
    seen: &mut HashMap<Arc<str>, HashSet<i32>>,
) -> Result<()> {
    for ack in acks {
        let Some(name) = by_id.get(&ack.topic_id) else {
            return Err(Error::protocol(
                "Produce v13 response UUID is absent from sent snapshot",
            ));
        };
        let known = requested
            .get(name.as_ref())
            .is_some_and(|parts| parts.contains(&ack.partition));
        if !known || !ack_partition_is_new(seen, name, ack.partition) {
            return Err(Error::protocol(
                "Produce v13 unsolicited or duplicate partition response",
            ));
        }
    }
    Ok(())
}

#[cfg(test)]
mod tests;
