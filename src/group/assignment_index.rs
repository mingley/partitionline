//! Lookups by topic and partition used while an assignment changes.

use super::DeliveredTopicIds;
use std::collections::{HashMap, HashSet};
use std::sync::Arc;

pub(super) fn index_revoked(revoked: &[(String, i32)]) -> HashMap<&str, HashSet<i32>> {
    let mut parts: HashMap<&str, HashSet<i32>> = HashMap::new();
    let mut index = 0usize;
    while index < revoked.len() {
        let Some((topic, partition)) = revoked.get(index) else {
            break;
        };
        if let Some(slot) = parts.get_mut(topic.as_str()) {
            let _ = slot.insert(*partition);
        } else {
            let mut slot = HashSet::new();
            let _ = slot.insert(*partition);
            let _ = parts.insert(topic.as_str(), slot);
        }
        index = index.saturating_add(1);
    }
    parts
}

pub(super) fn revoked_contains(
    index: &HashMap<&str, HashSet<i32>>,
    topic: &str,
    partition: i32,
) -> bool {
    index
        .get(topic)
        .is_some_and(|parts| parts.contains(&partition))
}

pub(super) fn remember_current_partitions(
    map: &mut HashMap<String, HashSet<i32>>,
    parts: &[(Arc<str>, i32, i64)],
) {
    for (topic, partition, _) in parts {
        remember_partition(map, topic.as_ref(), *partition);
    }
}

pub(super) fn remember_wanted_partitions(
    map: &mut HashMap<String, HashSet<i32>>,
    parts: &[(String, i32)],
) {
    for (topic, partition) in parts {
        remember_partition(map, topic, *partition);
    }
}

fn remember_partition(map: &mut HashMap<String, HashSet<i32>>, topic: &str, partition: i32) {
    if let Some(parts) = map.get_mut(topic) {
        let _ = parts.insert(partition);
        return;
    }
    let mut parts = HashSet::new();
    let _ = parts.insert(partition);
    let _ = map.insert(topic.to_owned(), parts);
}

/// Dial targets for an assignment. A missing leader is skipped.
///
/// A known leader is still stored once.
pub(super) fn remember_partition_leaders<'a, T: AsRef<str> + Sync>(
    cluster: &'a crate::cluster::Cluster,
    parts: &'a [(T, i32)],
    leaders: &'a mut Vec<i32>,
    seen: &'a mut HashSet<i32>,
) {
    for (topic, partition) in parts {
        if let Ok(node) = cluster.leader_id(topic.as_ref(), *partition) {
            crate::consumer::Consumer::remember_node(leaders, seen, node);
        }
    }
}

pub(super) fn remember_i64(
    map: &mut HashMap<String, HashMap<i32, i64>>,
    topic: &str,
    partition: i32,
    value: i64,
) {
    if let Some(parts) = map.get_mut(topic) {
        let _ = parts.insert(partition, value);
        return;
    }
    let mut parts = HashMap::new();
    let _ = parts.insert(partition, value);
    let _ = map.insert(topic.to_owned(), parts);
}

pub(super) fn remember_i32(
    map: &mut HashMap<String, HashMap<i32, i32>>,
    topic: &str,
    partition: i32,
    value: i32,
) {
    if let Some(parts) = map.get_mut(topic) {
        let _ = parts.insert(partition, value);
        return;
    }
    let mut parts = HashMap::new();
    let _ = parts.insert(partition, value);
    let _ = map.insert(topic.to_owned(), parts);
}

pub(super) fn nested_i64(
    map: &HashMap<String, HashMap<i32, i64>>,
    topic: &str,
    partition: i32,
) -> Option<i64> {
    map.get(topic)?.get(&partition).copied()
}

pub(super) fn nested_i32(
    map: &HashMap<String, HashMap<i32, i32>>,
    topic: &str,
    partition: i32,
) -> Option<i32> {
    map.get(topic)?.get(&partition).copied()
}

pub(super) fn remember_topic_id(
    map: &mut DeliveredTopicIds,
    topic: &str,
    partition: i32,
    id: [u8; 16],
) {
    if let Some(parts) = map.get_mut(topic) {
        let _ = parts.insert(partition, id);
        return;
    }
    let mut parts = HashMap::new();
    let _ = parts.insert(partition, id);
    let _ = map.insert(Arc::from(topic), parts);
}

#[cfg(test)]
mod tests;
