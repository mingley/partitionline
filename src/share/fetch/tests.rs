use super::*;

#[test]
fn a_second_share_fetch_reuses_partition_lists() {
    let mut by_id = BTreeMap::new();
    let mut topics = Vec::new();
    let mut groups = HashMap::new();
    let _ = groups.insert(Arc::<str>::from("orders"), vec![0, 1]);
    let mut topic_ids = HashMap::new();
    let _ = topic_ids.insert(Arc::<str>::from("orders"), [9u8; 16]);
    super::refill_share_fetch(&mut by_id, &mut topics, &groups, &topic_ids, 1024)
        .unwrap_or_else(|error| panic!("{error}"));
    let parts_ptr = by_id.get(&[9u8; 16]).map(Vec::as_ptr);
    let topic_parts_ptr = topics.first().map(|topic| topic.partitions.as_ptr());
    super::refill_share_fetch(&mut by_id, &mut topics, &groups, &topic_ids, 1024)
        .unwrap_or_else(|error| panic!("{error}"));
    assert_eq!(
        by_id.get(&[9u8; 16]).map(Vec::as_slice),
        Some([0, 1].as_slice())
    );
    assert_eq!(by_id.get(&[9u8; 16]).map(Vec::as_ptr), parts_ptr);
    assert_eq!(
        topics.first().map(|topic| topic.partitions.as_ptr()),
        topic_parts_ptr
    );
    assert_eq!(topics.first().map(|topic| topic.topic_id), Some([9u8; 16]));
    let mut fewer = HashMap::new();
    let _ = fewer.insert(Arc::<str>::from("orders"), vec![1]);
    super::refill_share_fetch(&mut by_id, &mut topics, &fewer, &topic_ids, 2048)
        .unwrap_or_else(|error| panic!("{error}"));
    assert_eq!(
        topics
            .first()
            .and_then(|topic| topic.partitions.first())
            .map(|part| (part.partition, part.partition_max_bytes)),
        Some((1, 2048))
    );
    assert_eq!(by_id.get(&[9u8; 16]).map(Vec::as_ptr), parts_ptr);
    assert_eq!(
        topics.first().map(|topic| topic.partitions.as_ptr()),
        topic_parts_ptr
    );
    let mut wider = HashMap::new();
    let _ = wider.insert(Arc::<str>::from("orders"), vec![0, 1, 2, 3]);
    super::refill_share_fetch(&mut by_id, &mut topics, &wider, &topic_ids, 1024)
        .unwrap_or_else(|error| panic!("{error}"));
    let part_capacity = topics
        .first()
        .map(|topic| topic.partitions.capacity())
        .unwrap_or(0);
    assert!(part_capacity >= 4);
    assert_eq!(topics.first().map(|topic| topic.partitions.len()), Some(4));
    super::refill_share_fetch(&mut by_id, &mut topics, &wider, &topic_ids, 1024)
        .unwrap_or_else(|error| panic!("{error}"));
    assert!(topics
        .first()
        .is_some_and(|topic| topic.partitions.capacity() == part_capacity));

    let mut many = HashMap::new();
    let _ = many.insert(Arc::<str>::from("orders"), vec![0]);
    let _ = many.insert(Arc::<str>::from("payments"), vec![1]);
    let _ = many.insert(Arc::<str>::from("trades"), vec![2]);
    let mut ids = topic_ids;
    let _ = ids.insert(Arc::<str>::from("payments"), [8u8; 16]);
    let _ = ids.insert(Arc::<str>::from("trades"), [7u8; 16]);
    let mut fresh_ids = BTreeMap::new();
    let mut fresh_topics = Vec::new();
    super::refill_share_fetch(&mut fresh_ids, &mut fresh_topics, &many, &ids, 64)
        .unwrap_or_else(|error| panic!("{error}"));
    assert_eq!(fresh_topics.len(), 3);
    let topic_capacity = fresh_topics.capacity();
    assert!(topic_capacity >= 3);
    super::refill_share_fetch(&mut fresh_ids, &mut fresh_topics, &many, &ids, 64)
        .unwrap_or_else(|error| panic!("{error}"));
    assert_eq!(fresh_topics.capacity(), topic_capacity);
}
