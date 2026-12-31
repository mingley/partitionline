use super::*;
use crate::protocol::fetch::INVALID_LOG_START_OFFSET;
use std::sync::Arc;

#[test]
fn an_unreachable_preferred_replica_returns_to_the_leader() {
    use crate::protocol::api::NodeEndpoint;
    let mut cluster = Cluster::default();
    cluster.apply_node_endpoints(&[
        NodeEndpoint::new(1, "10.0.0.1", 9092, None),
        NodeEndpoint::new(7, "10.0.0.7", 9092, None),
    ]);
    assert!(cluster.apply_current_leader("t", 0, 1, 4));
    let mut preferred = PartitionMap::new();
    let _ = preferred.insert("t", 0, 7);
    let part = FetchPartition {
        partition: 0,
        current_leader_epoch: 4,
        fetch_offset: 3,
        last_fetched_epoch: -1,
        log_start_offset: INVALID_LOG_START_OFFSET,
        partition_max_bytes: 1,
        replica_directory_id: [0; 16],
    };
    let mut by_leader: HashMap<i32, HashMap<String, Vec<FetchPartition>>> = HashMap::new();
    by_leader
        .entry(7)
        .or_default()
        .entry("t".to_owned())
        .or_default()
        .push(part.clone());
    assert!(is_preferred_only_target(
        &preferred, &cluster, 7, &by_leader
    ));
    assert!(reroute_unreachable_preferred(
        &mut preferred,
        &cluster,
        7,
        &mut by_leader
    ));
    assert!(preferred.get("t", 0).is_none());
    assert!(!by_leader.contains_key(&7));
    assert_eq!(
        by_leader
            .get(&1)
            .and_then(|topics| topics.get("t"))
            .and_then(|parts| parts.first())
            .map(|part| part.fetch_offset),
        Some(3)
    );
    by_leader
        .entry(1)
        .or_default()
        .entry("t".to_owned())
        .or_default()
        .push(part);
    let _ = preferred.insert("t", 0, 1);
    assert!(!is_preferred_only_target(
        &preferred, &cluster, 1, &by_leader
    ));
    assert!(!reroute_unreachable_preferred(
        &mut preferred,
        &cluster,
        1,
        &mut by_leader
    ));
    assert_eq!(preferred.get("t", 0).copied(), Some(1));
}
#[test]
fn an_unknown_preferred_replica_uses_the_leader() {
    assert_eq!(fetch_target(Some(7), false, Some(1)), Some(1));
    assert_eq!(fetch_target(Some(7), true, Some(1)), Some(7));
    assert_eq!(fetch_target(None, false, Some(1)), Some(1));
    assert_eq!(fetch_target(Some(7), false, None), None);
}
#[test]
fn a_leader_epoch_change_drops_the_preferred_replica() {
    let mut previous = HashMap::new();
    let _ = previous.insert("t".into(), vec![4, 4]);
    let _ = previous.insert("u".into(), vec![2]);
    let mut current = HashMap::new();
    let _ = current.insert("t".into(), vec![4, 9]);
    let preferred = vec![("t".into(), 0), ("t".into(), 1), ("u".into(), 0)];
    let dropped = preferred_partitions_to_drop(&preferred, &previous, &current);
    assert_eq!(dropped, vec![("t".into(), 1), ("u".into(), 0)]);
    let kept = preferred_partitions_to_drop(&[("t".into(), 0)], &previous, &current);
    assert!(kept.is_empty());
}
#[test]
fn preferred_topic_groups_share_a_long_name() {
    let mut preferred = PartitionMap::new();
    let long = TopicName::from("topic-name-longer-than-twenty-three");
    let TopicName::Heap(stored) = &long else {
        panic!("long topic");
    };
    let stored = Arc::as_ptr(stored);
    let _ = preferred.insert_owned(long, 1, 4);
    let _ = preferred.insert_owned(TopicName::from("nb-fetch"), 0, 1);
    let groups = preferred.topic_groups();
    let long_group = groups.iter().find(|(topic, _)| topic.as_str().len() > 23);
    let Some((topic, partitions)) = long_group else {
        panic!("missing long topic");
    };
    let TopicName::Heap(shared) = topic else {
        panic!("long topic was copied");
    };
    assert_eq!(Arc::as_ptr(shared), stored);
    assert_eq!(partitions.as_slice(), [1]);
    let short = groups
        .iter()
        .find(|(topic, _)| topic.as_str() == "nb-fetch");
    assert!(matches!(
        short.map(|(topic, _)| topic),
        Some(TopicName::Inline(_, _))
    ));
}
#[tokio::test]
async fn a_changed_leader_epoch_drops_only_that_preferred_replica() {
    let mut preferred = PartitionMap::new();
    let long = TopicName::from("topic-name-longer-than-twenty-three");
    let TopicName::Heap(stored) = &long else {
        panic!("long topic");
    };
    let stored = Arc::as_ptr(stored);
    let _ = preferred.insert_owned(long, 0, 4);
    let _ = preferred.insert_owned(TopicName::from("nb-fetch"), 1, 1);
    let _ = preferred.insert_owned(TopicName::from("nb-fetch"), 2, 2);
    let mut cluster = Cluster::default();
    cluster.set_leader_epoch("nb-fetch", 1, 4);
    cluster.set_leader_epoch("nb-fetch", 2, 7);
    let watched = snapshot_preferred_epochs(&preferred, &cluster);
    let long_group = watched.iter().find(|(topic, _)| topic.as_str().len() > 23);
    let Some((topic, rows)) = long_group else {
        panic!("missing long topic");
    };
    let TopicName::Heap(shared) = topic else {
        panic!("long topic was copied");
    };
    assert_eq!(Arc::as_ptr(shared), stored);
    assert!(matches!(
        rows,
        SlotList::One((0, crate::RecordBatch::NO_PARTITION_LEADER_EPOCH))
    ));
    drop_stale_preferred(&mut preferred, &cluster, &watched);
    assert_eq!(preferred.get("nb-fetch", 1).copied(), Some(1));
    cluster.set_leader_epoch("nb-fetch", 1, 5);
    drop_stale_preferred(&mut preferred, &cluster, &watched);
    assert!(preferred.get("nb-fetch", 1).is_none());
    assert_eq!(preferred.get("nb-fetch", 2).copied(), Some(2));
    assert_eq!(
        preferred
            .get("topic-name-longer-than-twenty-three", 0)
            .copied(),
        Some(4)
    );
}
