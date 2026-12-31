use super::super::record::TopicName;
use super::*;

#[tokio::test]
async fn retained_fetch_cleanup_releases_only_unassigned_charges() {
    let mut retained = PartitionMap::new();
    let mut assigned = PartitionMap::new();
    let mut bytes = 0;
    for partition in 0..2048 {
        let count = if partition == 0 { 4096 } else { 1 };
        let batches: VecDeque<_> = (0..count).map(|_| EncodedBatch::test_tiny()).collect();
        bytes += batches.iter().map(EncodedBatch::framed_len).sum::<usize>();
        let _ = retained.insert(
            "orders",
            partition,
            HeldFetch {
                replay: HeldReplay::Whole,
                log_start_offset: -1,
                high_watermark: -1,
                last_stable_offset: 1,
                batches,
            },
        );
        if partition != 0 {
            let _ = assigned.insert("orders", partition, ());
        }
    }
    let kept_bytes = 2047 * EncodedBatch::test_tiny().framed_len();
    retain_held_topics(&mut retained, &mut bytes, &assigned);
    assert_eq!(bytes, kept_bytes);
    assert!(!retained.contains("orders", 0));
}
#[tokio::test]
async fn retained_topics_share_a_long_name() {
    let mut retained = PartitionMap::new();
    let long = TopicName::from("topic-name-longer-than-twenty-three");
    let TopicName::Heap(stored) = &long else {
        panic!("long topic");
    };
    let stored = Arc::as_ptr(stored);
    let held = || HeldFetch {
        replay: HeldReplay::Whole,
        log_start_offset: -1,
        high_watermark: -1,
        last_stable_offset: 1,
        batches: std::collections::VecDeque::new(),
    };
    let mut assigned = PartitionMap::new();
    for partition in [0, 1] {
        let _ = assigned.insert_owned(long.clone(), partition, ());
        let _ = retained.insert_owned(long.clone(), partition, held());
    }
    let mut bytes = 0;
    retain_held_topics(&mut retained, &mut bytes, &assigned);
    let groups = retained.topic_groups();
    let Some((topic, partitions)) = groups.first() else {
        panic!("missing topic");
    };
    let TopicName::Heap(shared) = topic else {
        panic!("long topic was copied");
    };
    assert_eq!(Arc::as_ptr(shared), stored);
    assert_eq!(partitions.len(), 2);
    assert_eq!(
        retained
            .get("topic-name-longer-than-twenty-three", 0)
            .map(|held| held.last_stable_offset),
        Some(1)
    );
    assert_eq!(
        retained
            .get("topic-name-longer-than-twenty-three", 1)
            .map(|held| held.last_stable_offset),
        Some(1)
    );
}
#[test]
fn retained_topics_keep_their_table_when_a_paused_partition_stays() {
    let mut retained = PartitionMap::new();
    let mut paused = PartitionMap::new();
    let _ = retained.insert("orders", 0, 1u8);
    let _ = retained.insert("orders", 1, 2u8);
    let _ = retained.insert("payments", 0, 3u8);
    let _ = paused.insert("orders", 1, ());
    let capacity = retained.topics.capacity();
    let mut drained = std::mem::replace(&mut retained, PartitionMap::new());
    let mut parked = Vec::new();
    let mut delivered = Vec::new();
    for (topic, partitions) in drained.topics.drain() {
        if partitions
            .keys()
            .all(|partition| paused.contains(&topic, *partition))
        {
            parked.push((topic, partitions));
            continue;
        }
        let mut keep = HashMap::new();
        for (partition, value) in partitions {
            if paused.contains(&topic, partition) {
                let _ = keep.insert(partition, value);
            } else {
                delivered.push((topic.as_str().to_owned(), partition, value));
            }
        }
        if !keep.is_empty() {
            parked.push((topic, keep));
        }
    }
    retained.restore_drained(drained, parked);
    assert_eq!(retained.get("orders", 1), Some(&2));
    assert!(retained.get("orders", 0).is_none());
    assert!(retained.get("payments", 0).is_none());
    assert_eq!(delivered.len(), 2);
    assert!(retained.topics.capacity() >= capacity);
}
