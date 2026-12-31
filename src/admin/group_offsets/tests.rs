use super::*;

#[tokio::test(flavor = "current_thread")]
async fn offset_delete_topics_keeps_duplicate_partitions() {
    let partitions = [
        ("orders".to_string(), 0),
        ("orders".to_string(), 0),
        ("orders".to_string(), 1),
    ];
    let topics = offset_delete_topics(&partitions);
    assert_eq!(topics.len(), 1);
    assert_eq!(topics[0].topic, "orders");
    assert_eq!(topics[0].partitions, vec![0, 0, 1]);
}
