//! A map keyed by topic and partition that looks up without allocating.

use super::record::TopicName;
use std::collections::HashMap;
use std::sync::Arc;

/// Partition state indexed by borrowed topic names. A topic is owned only when
/// its first partition is inserted, and empty topic buckets are removed.
///
/// Short names stay inside the map entry. Longer names share one allocation.
#[derive(Clone)]
pub(super) struct PartitionMap<V> {
    pub(super) topics: HashMap<TopicName, HashMap<i32, V>>,
}

impl<V> PartitionMap<V> {
    pub(super) fn new() -> Self {
        Self {
            topics: HashMap::new(),
        }
    }

    pub(super) fn get(&self, topic: &str, partition: i32) -> Option<&V> {
        self.topics.get(topic)?.get(&partition)
    }

    pub(super) fn get_mut(&mut self, topic: &str, partition: i32) -> Option<&mut V> {
        self.topics.get_mut(topic)?.get_mut(&partition)
    }

    pub(super) fn contains(&self, topic: &str, partition: i32) -> bool {
        self.get(topic, partition).is_some()
    }

    // Collect just the keys to erase. A cancelled scan never detaches retained
    // queues, and finding the next key does not depend on HashMap iteration order.
    pub(super) fn unassigned_keys(&self, assigned: &PartitionMap<()>) -> Vec<(TopicName, i32)> {
        let mut keys = Vec::new();
        for (topic, partitions) in &self.topics {
            for &partition in partitions.keys() {
                if !assigned.contains(topic, partition) {
                    keys.push((topic.clone(), partition));
                }
            }
        }
        keys
    }

    pub(super) fn topic_partitions(&self, topic: &str) -> Option<&HashMap<i32, V>> {
        self.topics.get(topic)
    }

    pub(super) fn insert(&mut self, topic: &str, partition: i32, value: V) -> Option<V> {
        if let Some(partitions) = self.topics.get_mut(topic) {
            return partitions.insert(partition, value);
        }
        let mut partitions = HashMap::new();
        let previous = partitions.insert(partition, value);
        let _previous_topic = self.topics.insert(TopicName::from(topic), partitions);
        previous
    }

    /// Insert `value` under a topic name that is already owned.
    ///
    /// A long name stays on its existing allocation. [`Self::insert`] only has
    /// borrowed text, so it would copy that name again.
    pub(super) fn insert_owned(&mut self, topic: TopicName, partition: i32, value: V) -> Option<V> {
        if let Some(partitions) = self.topics.get_mut(topic.as_str()) {
            return partitions.insert(partition, value);
        }
        let mut partitions = HashMap::new();
        let previous = partitions.insert(partition, value);
        let _previous_topic = self.topics.insert(topic, partitions);
        previous
    }

    /// Insert `value` under a topic the caller already shares.
    ///
    /// A short name is stored inline. A long name clones the caller's
    /// allocation instead of copying the text again.
    pub(super) fn insert_shared(
        &mut self,
        topic: &Arc<str>,
        partition: i32,
        value: V,
    ) -> Option<V> {
        if let Some(partitions) = self.topics.get_mut(topic.as_ref()) {
            return partitions.insert(partition, value);
        }
        let mut partitions = HashMap::new();
        let previous = partitions.insert(partition, value);
        let _previous_topic = self.topics.insert(TopicName::shared(topic), partitions);
        previous
    }

    pub(super) fn remove(&mut self, topic: &str, partition: i32) -> Option<V> {
        let partitions = self.topics.get_mut(topic)?;
        let removed = partitions.remove(&partition);
        if partitions.is_empty() {
            let _removed_topic = self.topics.remove(topic);
        }
        removed
    }

    pub(super) fn clear(&mut self) {
        self.topics.clear();
    }

    /// One name for each topic, with that topic's partition indexes.
    ///
    /// The name is the map key. A long topic keeps that allocation. A short
    /// topic is copied inline and does not allocate.
    #[cfg(test)]
    pub(super) fn topic_groups(&self) -> Vec<(TopicName, Vec<i32>)> {
        let mut out = Vec::with_capacity(self.topics.len());
        for (topic, partitions) in &self.topics {
            let mut indexes = Vec::with_capacity(partitions.len());
            indexes.extend(partitions.keys().copied());
            out.push((topic.clone(), indexes));
        }
        out
    }

    pub(super) fn is_empty(&self) -> bool {
        self.topics.is_empty()
    }

    /// Put a drained map back, then the partitions that stayed held.
    ///
    /// `drained` keeps the topic-table allocation. Parked inner maps move back
    /// with their topic names.
    pub(super) fn restore_drained(
        &mut self,
        drained: Self,
        parked: Vec<(TopicName, HashMap<i32, V>)>,
    ) {
        *self = drained;
        for (topic, parts) in parked {
            if parts.is_empty() {
                continue;
            }
            let _ = self.topics.insert(topic, parts);
        }
    }
}

#[cfg(test)]
mod tests;
