use super::super::config::ConsumerConfig;
use super::super::fetch_apply::sum_fetched_bytes;
use super::*;
use crate::consumer::tests::many_fetched;
use crate::protocol::api::MetadataResponse;

#[tokio::test]
async fn reassignment_preserves_buffered_fetch_order_for_other_partitions() {
    use crate::protocol::api::{PartitionMetadata, TopicMetadata};

    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let address = listener.local_addr().unwrap().to_string();
    let conn = crate::net::BrokerConn::connect(&address, "test", Duration::from_secs(2))
        .await
        .unwrap();
    let mut consumer = Consumer::test_holding(ConsumerConfig::default(), conn);
    let mut metadata = MetadataResponse::blank();
    let partitions = (0..3)
        .map(|id| PartitionMetadata::new(0, id, Some(1), Some(1), vec![1], vec![1], vec![]))
        .collect();
    metadata
        .topics
        .push(TopicMetadata::new(0, "orders", false, partitions));
    consumer.cluster.apply_image(&metadata, 12);
    consumer.metadata = Some(metadata);
    for partition in 0..3 {
        consumer.assign("orders", partition, 0).await.unwrap();
    }

    let mut records = many_fetched(3000);
    for record in &mut records {
        record.partition = if matches!(record.offset, 47 | 2080) {
            2
        } else {
            i32::from(record.offset % 2 != 0)
        };
    }
    let expected: Vec<_> = records
        .iter()
        .filter(|r| r.partition != 2)
        .map(|r| (r.partition, r.offset))
        .collect();
    consumer.buffered_bytes = sum_fetched_bytes(&records);
    let _spare = consumer.pending.extend_reusing(records);

    consumer.assign("orders", 2, 100).await.unwrap();
    let delivered = consumer.fetch().await.unwrap();
    let actual: Vec<_> = delivered.iter().map(|r| (r.partition, r.offset)).collect();
    assert_eq!(actual.len(), expected.len());
    assert_eq!(actual, expected);
    assert_eq!(consumer.buffered_bytes, 0);

    // One long revoked run in front of the partitions that stay.
    let mut records = many_fetched(4096);
    for record in &mut records {
        record.partition = if record.offset < 2048 {
            2
        } else {
            i32::from(record.offset % 2 != 0)
        };
    }
    let expected: Vec<_> = records
        .iter()
        .filter(|r| r.partition != 2)
        .map(|r| (r.partition, r.offset))
        .collect();
    consumer.buffered_bytes = sum_fetched_bytes(&records);
    let _spare = consumer.pending.extend_reusing(records);
    consumer.assign("orders", 2, 200).await.unwrap();
    let delivered = consumer.fetch().await.unwrap();
    assert_eq!(
        delivered
            .iter()
            .map(|r| (r.partition, r.offset))
            .collect::<Vec<_>>(),
        expected
    );
    assert_eq!(consumer.buffered_bytes, 0);
}
#[tokio::test(flavor = "current_thread")]
async fn indexed_cursors_keep_the_partition_slot() {
    let topic: Arc<str> = Arc::from("orders");
    let assigned = vec![(Arc::clone(&topic), 2, 0), (topic, 0, 4)];
    let index = build_cursor_index(&assigned);
    let parts = index.get("orders").expect("topic");
    assert_eq!(parts.get(&2).copied(), Some(0));
    assert_eq!(parts.get(&0).copied(), Some(1));
}
#[test]
fn an_assignment_keeps_the_cached_topic_name() {
    let topic: Arc<str> = Arc::from("topic-name-longer-than-twenty-three");
    let stored = Arc::as_ptr(&topic);
    let mut cached = HashMap::new();
    let _ = cached.insert(Arc::clone(&topic), [1u8; 16]);
    let assigned = assigned_topic_name(&cached, topic.as_ref());
    assert!(std::ptr::addr_eq(Arc::as_ptr(&assigned), stored));
    let missing = assigned_topic_name(&HashMap::<Arc<str>, [u8; 16]>::new(), "payments");
    assert_eq!(missing.as_ref(), "payments");
}
