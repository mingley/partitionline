//! Topic ids of the records already delivered.

use super::DeliveredTopicIds;
use std::collections::HashMap;
use std::sync::Arc;

pub(super) fn clear_delivered_topic_ids(map: &mut DeliveredTopicIds) {
    for parts in map.values_mut() {
        parts.clear();
    }
}

/// Replace stored topic ids with the ids for `positions`.
///
/// Empty topic maps are dropped. A position with no assigned id is skipped.
pub(super) fn refresh_delivered_topic_ids(
    ids: &mut DeliveredTopicIds,
    positions: &[(Arc<str>, i32, i64)],
    mut topic_id: impl FnMut(&str, i32) -> Option<[u8; 16]>,
) {
    clear_delivered_topic_ids(ids);
    for (topic, partition, _) in positions {
        if let Some(id) = topic_id(topic, *partition) {
            remember_shared_topic_id(ids, topic, *partition, id);
        }
    }
    ids.retain(|_, parts| !parts.is_empty());
}

pub(super) fn remember_shared_topic_id(
    map: &mut DeliveredTopicIds,
    topic: &Arc<str>,
    partition: i32,
    id: [u8; 16],
) {
    if let Some(parts) = map.get_mut(topic.as_ref()) {
        let _ = parts.insert(partition, id);
        return;
    }
    let mut parts = HashMap::new();
    let _ = parts.insert(partition, id);
    let _ = map.insert(Arc::clone(topic), parts);
}

pub(super) fn nested_topic_id(
    map: &DeliveredTopicIds,
    topic: &str,
    partition: i32,
) -> Option<[u8; 16]> {
    map.get(topic)?.get(&partition).copied()
}
