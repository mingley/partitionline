use super::assignment::{
    decode_assignment, encode_tp_assignment, group_assigned_partitions, group_owned_assignment,
};

#[tokio::test(flavor = "current_thread")]
async fn grouped_topics_keep_the_first_seen_name() {
    let parts = vec![
        ("b".to_string(), 1),
        ("a".to_string(), 2),
        ("b".to_string(), 3),
    ];
    let sync = group_assigned_partitions(&parts);
    let cooperative = group_assigned_partitions(&parts);
    assert_eq!(sync, cooperative);
    assert_eq!(
        sync.iter()
            .map(|(topic, partitions)| (*topic, partitions.clone()))
            .collect::<Vec<_>>(),
        vec![("b", vec![1, 3]), ("a", vec![2])]
    );
    let owned = group_owned_assignment(parts.clone());
    let encoded = encode_tp_assignment(&parts).unwrap();
    let owned_cooperative = decode_assignment(&encoded).unwrap();
    assert_eq!(owned, owned_cooperative);
    assert_eq!(
        owned
            .iter()
            .map(|(topic, partitions)| (topic.as_str(), partitions.clone()))
            .collect::<Vec<_>>(),
        vec![("b", vec![1, 3]), ("a", vec![2])]
    );
}
