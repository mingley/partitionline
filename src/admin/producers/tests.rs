use super::*;

#[tokio::test(flavor = "current_thread")]
async fn describe_producers_topics_keeps_duplicate_partitions() {
    let partitions = [
        crate::TopicPartition::new("t", 0),
        crate::TopicPartition::new("t", 0),
        crate::TopicPartition::new("t", 1),
    ];
    let topics = describe_producers_topics(&partitions, &[0, 1, 2]);
    assert_eq!(topics.len(), 1);
    assert_eq!(topics[0].name, "t");
    assert_eq!(topics[0].partition_indexes, vec![0, 0, 1]);
}
