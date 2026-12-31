//! Topic ids, and topics that were deleted and created again.

use super::short_set::ShortSet;
use super::Consumer;
use crate::error::{Error, Result};
use std::collections::{HashMap, HashSet};
use std::sync::Arc;

impl Consumer {
    pub(super) fn capture_assigned_topic_ids(&mut self) {
        let live = Self::index_live_partitions(&self.assigned);
        Self::retain_assigned_topic_ids(&mut self.assigned_topic_ids, &live);
        let mut captured = Vec::new();
        for (topic, partition, _) in &self.assigned {
            if let Some(id) = self
                .name_to_id
                .get(topic.as_ref())
                .copied()
                .filter(|id| *id != [0; 16])
            {
                captured.push((Arc::clone(topic), *partition, id));
            }
        }
        for (topic, partition, id) in captured {
            let _previous = self
                .assigned_topic_ids
                .entry(topic)
                .or_default()
                .entry(partition)
                .or_insert(id);
        }
    }

    /// Drop stored topic ids for partitions that are no longer assigned.
    ///
    /// A partition that is still assigned keeps its id. An empty topic is
    /// dropped.
    fn retain_assigned_topic_ids(
        stored: &mut HashMap<Arc<str>, HashMap<i32, [u8; 16]>>,
        live: &HashMap<Arc<str>, HashSet<i32>>,
    ) {
        let topics: Vec<Arc<str>> = stored.keys().cloned().collect();
        for topic in topics {
            let Some(kept) = live.get(topic.as_ref()) else {
                let _removed = stored.remove(topic.as_ref());
                continue;
            };
            let empty = if let Some(parts) = stored.get_mut(topic.as_ref()) {
                let mut removed = Vec::new();
                for &partition in parts.keys() {
                    if !kept.contains(&partition) {
                        removed.push(partition);
                    }
                }
                for partition in removed {
                    let _ = parts.remove(&partition);
                }
                parts.is_empty()
            } else {
                false
            };
            if empty {
                let _removed = stored.remove(topic.as_ref());
            }
        }
    }

    pub(crate) fn assigned_topic_id(&self, topic: &str, partition: i32) -> Option<[u8; 16]> {
        self.assigned_topic_ids
            .get(topic)
            .and_then(|parts| parts.get(&partition))
            .copied()
    }

    /// A topic id change means the name was deleted and created again.
    ///
    /// The captured assignment id and delivered position stay in place so a
    /// commit still names the log the application read. Buffered records from
    /// the deleted topic are dropped. Fetch refuses the mismatched id, and the
    /// next group assignment resolves the new log. ListOffsets is not called
    /// here: that lookup refreshes metadata and would recurse.
    ///
    /// Finished slices are kept, so a deadline can fire between them.
    pub(super) fn adopt_recreated_topics(&mut self) {
        let changed = recreated_topic_partitions(
            &self.assigned,
            &self.assigned_topic_ids,
            self.topic_name_ids(),
        );
        if changed.is_empty() {
            return;
        }
        self.ensure_cursor_index();
        let mut index = 0usize;
        while index < changed.len() {
            let end = index.saturating_add(recreated_chunk()).min(changed.len());
            let Some(slice) = changed.get(index..end) else {
                break;
            };
            let drop_parts: Vec<(&str, i32)> = slice
                .iter()
                .map(|(topic, partition, _)| (topic.as_str(), *partition))
                .collect();
            self.drop_pending_many(&drop_parts);
            for (topic, partition, _) in slice {
                let _removed = self.preferred.remove(topic.as_str(), *partition);
                self.set_last_fetched_epoch(
                    topic,
                    *partition,
                    crate::RecordBatch::NO_PARTITION_LEADER_EPOCH,
                );
            }
            index = end;
        }
    }

    pub(crate) fn topic_id_names(&self) -> &HashMap<[u8; 16], Arc<str>> {
        &self.id_to_name
    }

    pub(crate) fn topic_name_ids(&self) -> &HashMap<Arc<str>, [u8; 16]> {
        &self.name_to_id
    }

    pub(super) fn refresh_topic_identities(&mut self) {
        if let Some(md) = self.metadata.as_ref() {
            resolved_topic_identities(
                &md.topics,
                &self.cluster.topic_ids,
                &mut self.name_to_id,
                &mut self.id_to_name,
            );
        } else {
            self.name_to_id.clear();
            self.id_to_name.clear();
        }
    }

    /// Assignment name for a fetch topic, sharing the stored allocation when the
    /// topic is already assigned.
    pub(super) fn fetch_topic_arc(
        &self,
        response_name: &str,
        topic_id: [u8; 16],
    ) -> Result<Option<Arc<str>>> {
        let Some(resolved) = resolved_fetch_topic(response_name, topic_id, &self.id_to_name)?
        else {
            return Ok(None);
        };
        // The cursor index is prepared before processing a response. A topic
        // absent from it cannot deliver records, so avoid allocating a name or
        // duplicate-tracking entries for broker-supplied unassigned topics.
        Ok(self
            .cursor_index
            .as_ref()
            .and_then(|index| index.get_key_value(resolved))
            .map(|(key, _)| Arc::clone(key)))
    }
}

type NameIds = HashMap<Arc<str>, [u8; 16]>;

type IdNames = HashMap<[u8; 16], Arc<str>>;

/// Record each topic's id and the name for each id.
///
/// A cached name stays on its existing allocation. A later copy with id zero
/// does not erase an id already recorded for that name. An id shared by two
/// names is not recorded.
fn resolved_topic_identities(
    topics: &[crate::protocol::api::TopicMetadata],
    cached: &NameIds,
    names: &mut NameIds,
    ids: &mut IdNames,
) {
    let mut seen_names: ShortSet<&str> = ShortSet::new();
    let mut seen_ids: ShortSet<[u8; 16]> = ShortSet::new();
    let mut ambiguous = HashSet::new();
    for topic in topics {
        let Some(name) = topic.name.as_deref() else {
            continue;
        };
        let metadata_id = topic.topic_id;
        let id = cached
            .get(name)
            .copied()
            .filter(|id| *id != [0; 16])
            .unwrap_or(metadata_id);
        if id == [0; 16]
            && seen_names.contains(&name)
            && names.get(name).is_some_and(|current| *current != [0; 16])
        {
            continue;
        }
        if let Some(slot) = names.get_mut(name) {
            *slot = id;
        } else {
            let key = cached
                .get_key_value(name)
                .map(|(key, _)| Arc::clone(key))
                .unwrap_or_else(|| Arc::from(name));
            let _previous = names.insert(key, id);
        }
        let _ = seen_names.insert(name);
        if id == [0; 16] || ambiguous.contains(&id) {
            continue;
        }
        match ids.get(&id).map(|existing: &Arc<str>| existing.as_ref()) {
            Some(existing) if seen_ids.contains(&id) && existing != name => {
                let _removed = ids.remove(&id);
                let _ = seen_ids.remove(&id);
                let _inserted = ambiguous.insert(id);
            }
            Some(existing) if existing == name => {
                let _ = seen_ids.insert(id);
            }
            _ => {
                let owned = names
                    .get_key_value(name)
                    .map(|(key, _)| Arc::clone(key))
                    .unwrap_or_else(|| Arc::from(name));
                let _previous = ids.insert(id, owned);
                let _ = seen_ids.insert(id);
            }
        }
    }
    retain_seen_names(names, &seen_names);
    retain_seen_ids(ids, &seen_ids, &ambiguous);
}

fn retain_seen_names(names: &mut NameIds, seen: &ShortSet<&str>) {
    let mut keys = Vec::new();
    for key in names.keys() {
        keys.push(Arc::clone(key));
    }
    for key in keys {
        if !seen.contains(&key.as_ref()) {
            let _removed = names.remove(key.as_ref());
        }
    }
}

fn retain_seen_ids(ids: &mut IdNames, seen: &ShortSet<[u8; 16]>, ambiguous: &HashSet<[u8; 16]>) {
    let mut keys = Vec::new();
    for key in ids.keys() {
        keys.push(*key);
    }
    for key in keys {
        if !seen.contains(&key) || ambiguous.contains(&key) {
            let _removed = ids.remove(&key);
        }
    }
}

/// Name to use for one Fetch topic.
///
/// A non-zero topic id selects the subscribed name. A response name that
/// disagrees with that id is rejected. An unknown id does not borrow another
/// topic's name; an empty response name is then skipped.
fn resolved_fetch_topic<'a, N: AsRef<str>>(
    response_name: &'a str,
    topic_id: [u8; 16],
    id_names: &'a HashMap<[u8; 16], N>,
) -> Result<Option<&'a str>> {
    if topic_id != [0; 16] {
        if let Some(mapped) = id_names.get(&topic_id) {
            let mapped = mapped.as_ref();
            if !response_name.is_empty() && response_name != mapped {
                return Err(Error::protocol(
                    "fetch topic id does not match the topic name",
                ));
            }
            return Ok(Some(mapped));
        }
    }
    if response_name.is_empty() {
        Ok(None)
    } else {
        Ok(Some(response_name))
    }
}

#[cfg(test)]
fn fetch_topic_name<N: AsRef<str>>(
    response_name: &str,
    topic_id: [u8; 16],
    id_names: &HashMap<[u8; 16], N>,
) -> Result<Option<String>> {
    resolved_fetch_topic(response_name, topic_id, id_names).map(|name| name.map(str::to_owned))
}

fn recreated_chunk() -> usize {
    1024
}

/// Partitions whose topic id changed since they were assigned.
///
/// A topic id of zero is ignored. The first stored id is not a recreation.
fn recreated_topic_partitions<K: std::borrow::Borrow<str> + std::hash::Hash + Eq>(
    assigned: &[(Arc<str>, i32, i64)],
    assigned_ids: &HashMap<Arc<str>, HashMap<i32, [u8; 16]>>,
    metadata_ids: &HashMap<K, [u8; 16]>,
) -> Vec<(String, i32, [u8; 16])> {
    let mut changed = Vec::new();
    for (topic, partition, _) in assigned {
        if let Some(id) = metadata_ids
            .get(topic.as_ref())
            .copied()
            .filter(|id| *id != [0; 16])
        {
            if assigned_ids
                .get(topic.as_ref())
                .and_then(|parts| parts.get(partition))
                .is_some_and(|current| *current != id)
            {
                changed.push((topic.to_string(), *partition, id));
            }
        }
    }
    changed
}

#[cfg(test)]
mod tests;
