use super::super::super::shared::Shared;
use super::*;
use bytes::Bytes;

#[tokio::test(flavor = "current_thread")]
async fn produce_ack_partition_sets_are_reused() {
    let orders = Arc::<str>::from("orders");
    let payments = Arc::<str>::from("payments");
    let sent = [4u8; 16];
    let ack = |partition| ProduceAck {
        topic: Bytes::new(),
        topic_id: sent,
        partition,
        error_code: 0,
        base_offset: 0,
        log_append_time_ms: -1,
        current_leader_id: -1,
        current_leader_epoch: -1,
    };
    sole_partition_acks(0, &sent, &[ack(0)]).unwrap();
    assert!(sole_partition_acks(0, &sent, &[ack(0), ack(0)]).is_err());
    assert!(sole_partition_acks(0, &sent, &[ack(1)]).is_err());

    let groups = vec![
        (Arc::clone(&orders), 0, Vec::new()),
        (Arc::clone(&orders), 1, Vec::new()),
        (Arc::clone(&payments), 0, Vec::new()),
    ];
    let mut requested = HashMap::new();
    fill_ack_topics(&groups, None, &mut requested);
    let orders_capacity = requested
        .get(orders.as_ref())
        .map(HashSet::capacity)
        .unwrap_or(0);
    assert!(orders_capacity > 0);
    let only_orders = vec![
        (Arc::clone(&orders), 0, Vec::new()),
        (Arc::clone(&orders), 1, Vec::new()),
    ];
    fill_ack_topics(&only_orders, Some(&orders), &mut requested);
    let parts = requested.get(orders.as_ref()).unwrap();
    assert!(parts.capacity() >= orders_capacity);
    assert!(parts.contains(&0) && parts.contains(&1));
    assert!(requested
        .get(payments.as_ref())
        .is_none_or(|parts| parts.is_empty()));
}

#[test]
fn a_single_partition_ack_matches_without_the_topic_index() {
    let orders = Arc::<str>::from("orders");
    let ack = |partition| ProduceAck {
        topic: Bytes::from_static(b"orders"),
        topic_id: [0; 16],
        partition,
        error_code: 0,
        base_offset: 8,
        log_append_time_ms: -1,
        current_leader_id: -1,
        current_leader_epoch: -1,
    };
    let ids = HashMap::new();
    let matched = first_matching_ack(9, &[ack(4), ack(3)], &orders, 3, &[], &ids).unwrap();
    assert_eq!(matched, Some(1));
    let again = Arc::<str>::from("orders");
    assert!(Shared::same_tracked_topic(&orders, &again));
    assert!(!Arc::ptr_eq(&orders, &again));
    let missing = first_matching_ack(9, &[], &orders, 3, &[], &ids).unwrap();
    assert_eq!(missing, None);
    let bad = ProduceAck {
        topic: Bytes::from_static(b"\xff"),
        topic_id: [0; 16],
        partition: 3,
        error_code: 0,
        base_offset: 0,
        log_append_time_ms: -1,
        current_leader_id: -1,
        current_leader_epoch: -1,
    };
    assert!(first_matching_ack(9, &[bad], &orders, 3, &[], &ids).is_err());
}

#[tokio::test(flavor = "current_thread")]
async fn ack_index_keeps_the_first_slot_and_drops_the_previous_response() {
    let topic = Arc::<str>::from("t");
    let groups = vec![
        (Arc::clone(&topic), 0, Vec::new()),
        (Arc::clone(&topic), 0, Vec::new()),
        (Arc::clone(&topic), 1, Vec::new()),
    ];
    let mut index = AckIndex::default();
    index.fill(&groups).await;
    assert_eq!(index.get("t", 0), Some(0));
    assert_eq!(index.get("t", 1), Some(2));
    let next = vec![(Arc::clone(&topic), 1, Vec::new())];
    index.fill(&next).await;
    assert_eq!(index.get("t", 1), Some(0));
    assert_eq!(index.get("t", 0), None);
    assert_eq!(index.topics.get("t").map(|parts| parts.len()), Some(1));
    assert!(Arc::ptr_eq(
        index
            .topics
            .get_key_value("t")
            .map(|(name, _)| name)
            .unwrap(),
        &topic
    ));
}
