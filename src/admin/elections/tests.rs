use super::*;

#[test]
fn elect_leader_topics_group_partitions_under_one_name() {
    let orders = "orders-topic-name-is-long".to_string();
    let orders_ptr = orders.as_ptr();
    let payments = "payments-topic-name-is-long".to_string();
    let payments_ptr = payments.as_ptr();
    let mut selection = ElectionSelection::default();
    let mut order = Vec::new();
    let mut kept = Vec::new();
    for (topic, partition) in [
        (orders, 1),
        ("orders-topic-name-is-long".to_string(), 0),
        (payments, 2),
    ] {
        if let Some(index) = selection.adopt(topic, partition) {
            order.push((index, partition));
            kept.push((index, partition));
        }
    }
    assert!(selection
        .adopt("orders-topic-name-is-long".to_string(), 1)
        .is_none());
    assert_eq!(
        selection.names.first().map(|name| name.as_ptr()),
        Some(orders_ptr)
    );
    assert_eq!(
        selection.names.get(1).map(|name| name.as_ptr()),
        Some(payments_ptr)
    );
    assert_eq!(order, vec![(0, 1), (0, 0), (1, 2)]);
    let topics = election_request_topics(&selection.names, &kept);
    assert_eq!(topics.len(), 2);
    assert_eq!(
        topics.first().map(|topic| topic.topic.as_str()),
        Some("orders-topic-name-is-long")
    );
    assert_eq!(
        topics.first().map(|topic| topic.partitions.as_slice()),
        Some([1, 0].as_slice())
    );
    assert_eq!(
        topics.get(1).map(|topic| topic.topic.as_str()),
        Some("payments-topic-name-is-long")
    );
    assert_eq!(
        topics.get(1).map(|topic| topic.partitions.as_slice()),
        Some([2].as_slice())
    );
    let mut returned = Vec::new();
    let orders_index = selection.name_index("orders-topic-name-is-long");
    assert!(mark_returned(&mut returned, orders_index, 1));
    assert!(mark_returned(&mut returned, orders_index, 0));
    assert!(!mark_returned(&mut returned, orders_index, 1));
    assert_eq!(
        selection.names.first().map(|name| name.as_ptr()),
        Some(orders_ptr)
    );
}
