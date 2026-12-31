use super::*;

#[test]
fn shared_offset_topics_keep_one_name_for_every_partition() {
    let topic: Arc<str> = Arc::from("topic-name-longer-than-twenty-three");
    let stored = Arc::as_ptr(&topic);
    let items = [
        (Arc::clone(&topic), 0, 4),
        (Arc::clone(&topic), 1, 9),
        (
            Arc::<str>::from("topic-name-longer-than-twenty-three"),
            2,
            1,
        ),
    ];
    let topics = group_shared_offset_topics(&items, |_, _| 3);
    assert_eq!(topics.len(), 1);
    let mut again = topics;
    let name = again
        .first()
        .map(|topic| topic.topic.as_ptr())
        .unwrap_or(std::ptr::null());
    let capacity = again
        .first()
        .map(|topic| topic.partitions.capacity())
        .unwrap_or(0);
    refill_shared_offset_topics(&mut again, &items, |_, _| 3);
    assert_eq!(again.first().map(|topic| topic.topic.as_ptr()), Some(name));
    assert!(again
        .first()
        .is_some_and(|topic| topic.partitions.capacity() >= capacity));
    let topics = again;
    assert_eq!(topics.len(), 1);
    assert_eq!(topics[0].topic.as_str(), topic.as_ref());
    assert_eq!(topics[0].partitions.len(), 3);
    assert_eq!(topics[0].partitions[1].offset, 9);
    assert_eq!(topics[0].partitions[1].leader_epoch, 3);
    assert_eq!(Arc::as_ptr(&items[0].0), stored);
    assert_eq!(Arc::as_ptr(&items[1].0), stored);
}
#[test]
fn group_offset_topics_collapses_partitions() {
    let assigned = vec![
        (TopicPartition::new("t", 1), OffsetAndMetadata::new(4)),
        (TopicPartition::new("t", 0), OffsetAndMetadata::new(2)),
        (TopicPartition::new("u", 0), OffsetAndMetadata::new(9)),
    ];
    let topics = group_offset_topics(&assigned);
    assert_eq!(topics.len(), 2);
    let t = topics.iter().find(|x| x.topic == "t").unwrap();
    assert_eq!(t.partitions.len(), 2);
    let u = topics.iter().find(|x| x.topic == "u").unwrap();
    assert_eq!(u.partitions[0].offset, 9);
    let repeated = vec![
        (TopicPartition::new("t", 0), OffsetAndMetadata::new(1)),
        (TopicPartition::new("t", 0), OffsetAndMetadata::new(8)),
    ];
    let mut topics = group_offset_topics(&repeated);
    assert_eq!(topics[0].partitions.len(), 1);
    assert_eq!(topics[0].partitions[0].offset, 1);
    let name = topics[0].topic.as_ptr();
    refill_offset_topics(&mut topics, &repeated);
    assert_eq!(topics[0].topic.as_ptr(), name);
    assert_eq!(topics[0].partitions[0].offset, 1);
    let wanted = [("t", 0), ("t", 0), ("t", 1)].map(|(t, p)| TopicPartition::new(t, p));
    let mut fetched = group_offset_fetch_topics(&wanted);
    assert_eq!(fetched[0].partitions, vec![0, 1]);
    let fetch_name = fetched[0].topic.as_ptr();
    refill_topic_partitions(&mut fetched, &wanted);
    assert_eq!(fetched[0].topic.as_ptr(), fetch_name);
    assert_eq!(fetched[0].partitions, vec![0, 1]);
}
