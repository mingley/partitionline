use super::*;

#[tokio::test(flavor = "current_thread")]
async fn list_offset_topic_requests_keeps_duplicate_partitions() {
    let cluster = Cluster::default();
    let queries = [
        (
            crate::TopicPartition::new("t", 0),
            crate::EARLIEST_TIMESTAMP,
        ),
        (crate::TopicPartition::new("t", 0), crate::LATEST_TIMESTAMP),
        (crate::TopicPartition::new("t", 1), crate::LATEST_TIMESTAMP),
    ];
    let topics = list_offset_topic_requests(&queries, &[0, 1, 2], &cluster);
    assert_eq!(topics.len(), 1);
    assert_eq!(topics[0].0, "t");
    assert_eq!(topics[0].1.len(), 3);
    assert_eq!(topics[0].1[0].timestamp, crate::EARLIEST_TIMESTAMP);
    assert_eq!(topics[0].1[1].timestamp, crate::LATEST_TIMESTAMP);
    assert_eq!(topics[0].1[2].partition, 1);
}
