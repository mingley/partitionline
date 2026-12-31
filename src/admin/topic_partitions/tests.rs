use super::*;

#[tokio::test(flavor = "current_thread")]
async fn described_topics_keep_the_first_page() {
    let first = TopicDescription::new(
        "orders",
        [1; 16],
        false,
        0,
        vec![crate::PartitionInfo {
            topic: "orders".into(),
            partition: 0,
            leader: 1,
            leader_epoch: 0,
            replicas: Vec::new(),
            isr: Vec::new(),
            offline_replicas: Vec::new(),
        }],
    );
    let again = TopicDescription::new(
        "orders",
        [1; 16],
        false,
        0,
        vec![crate::PartitionInfo {
            topic: "orders".into(),
            partition: 1,
            leader: 1,
            leader_epoch: 0,
            replicas: Vec::new(),
            isr: Vec::new(),
            offline_replicas: Vec::new(),
        }],
    );
    let other = TopicDescription::new("payments", [2; 16], false, 0, Vec::new());
    let mut out = Vec::new();
    let mut index = DescribedTopicIndex::new();
    extend_described_topics(&mut out, &mut index, vec![first, other, again]).unwrap();
    assert_eq!(out.len(), 2);
    assert_eq!(out.first().map(|topic| topic.name.as_str()), Some("orders"));
    assert_eq!(
        out.first().map(|topic| {
            topic
                .partitions
                .iter()
                .map(|partition| partition.partition)
                .collect::<Vec<_>>()
        }),
        Some(vec![0, 1])
    );
    assert_eq!(
        out.get(1).map(|topic| topic.name.as_str()),
        Some("payments")
    );
}
