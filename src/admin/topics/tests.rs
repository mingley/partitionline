use super::*;

#[test]
fn topic_collection_matches_java() {
    let names = TopicCollection::of_topic_names(["orders", "events"]);
    assert_eq!(names.topic_names().map(<[String]>::len), Some(2));
    assert!(names.topic_ids().is_none());
    let ids = TopicCollection::of_topic_ids([Uuid::ONE, Uuid::ZERO]);
    assert_eq!(ids.topic_ids(), Some(&[Uuid::ONE, Uuid::ZERO][..]));
    assert!(ids.topic_names().is_none());
    let from_bytes = TopicCollection::of_topic_ids([[1u8; 16]]);
    assert_eq!(
        from_bytes.topic_ids().and_then(|ids| ids.first().copied()),
        Some(Uuid::from_bytes([1u8; 16]))
    );
    let empty = TopicCollection::of_topic_ids(Vec::<Uuid>::new());
    assert_eq!(empty, TopicCollection::Ids(Vec::new()));
    assert!(empty.topic_ids().unwrap().is_empty());
}

#[tokio::test(flavor = "current_thread")]
async fn topic_listings_skip_errors_and_unnamed() {
    use crate::protocol::api::{PartitionMetadata, TopicMetadata};

    let md = MetadataResponse {
        throttle_time_ms: 0,
        brokers: Vec::new(),
        cluster_id: None,
        controller_id: 1,
        topics: vec![
            TopicMetadata {
                error_code: 0,
                name: Some("ok".into()),
                topic_id: [1; 16],
                is_internal: false,
                partitions: vec![PartitionMetadata {
                    error_code: 0,
                    partition_index: 0,
                    leader_id: 1,
                    leader_epoch: 3,
                    replica_nodes: vec![1],
                    isr_nodes: vec![1],
                    offline_replicas: Vec::new(),
                }],
                topic_authorized_operations: i32::MIN,
            },
            TopicMetadata {
                error_code: error::UNKNOWN_TOPIC_OR_PARTITION,
                name: Some("gone".into()),
                topic_id: [0; 16],
                is_internal: false,
                partitions: vec![PartitionMetadata {
                    error_code: error::UNKNOWN_TOPIC_OR_PARTITION,
                    partition_index: 0,
                    leader_id: -1,
                    leader_epoch: -1,
                    replica_nodes: Vec::new(),
                    isr_nodes: Vec::new(),
                    offline_replicas: Vec::new(),
                }],
                topic_authorized_operations: i32::MIN,
            },
            TopicMetadata {
                error_code: 0,
                name: None,
                topic_id: [2; 16],
                is_internal: true,
                partitions: Vec::new(),
                topic_authorized_operations: i32::MIN,
            },
            TopicMetadata {
                error_code: 0,
                name: Some("__consumer_offsets".into()),
                topic_id: [3; 16],
                is_internal: true,
                partitions: Vec::new(),
                topic_authorized_operations: i32::MIN,
            },
        ],
        cluster_authorized_operations: MetadataResponse::AUTHORIZED_OPERATIONS_OMITTED,
        error_code: 0,
    };
    let listed = topic_listings_from(&md, true);
    assert_eq!(listed.len(), 2);
    assert_eq!(listed[0].name, "ok");
    assert_eq!(listed[0].name(), "ok");
    assert_eq!(listed[0].topic_id, [1; 16]);
    assert_eq!(listed[0].topic_id(), Uuid::from_bytes([1; 16]));
    assert!(!listed[0].is_internal());
    assert_eq!(listed[1].name, "__consumer_offsets");
    assert!(listed[1].is_internal);
    assert!(listed[1].is_internal());
    let listed = topic_listings_from(&md, false);
    assert_eq!(listed.len(), 1);
    assert_eq!(listed[0].name, "ok");
    let described = topic_descriptions_including_unnamed(&md);
    assert_eq!(described.len(), 4);
    assert_eq!(described[0].name, "ok");
    assert_eq!(described[0].partitions.len(), 1);
    assert_eq!(described[0].partitions().len(), 1);
    assert_eq!(described[0].error_code(), 0);
    assert_eq!(
        described[0].authorized_operations(),
        AUTHORIZED_OPERATIONS_OMITTED
    );
    assert_eq!(described[0].partitions[0].leader_epoch, 3);
    assert_eq!(described[1].name, "gone");
    assert_eq!(described[1].error_code, error::UNKNOWN_TOPIC_OR_PARTITION);
    assert_eq!(described[1].error_code(), error::UNKNOWN_TOPIC_OR_PARTITION);
    assert!(described[1].partitions.is_empty());
    assert!(described[1].partitions().is_empty());
    assert!(described[2].name.is_empty());
    assert_eq!(described[2].topic_id, [2; 16]);
    assert_eq!(described[2].topic_id(), Uuid::from_bytes([2; 16]));
    assert_eq!(described[3].name, "__consumer_offsets");
    assert_eq!(described[3].name(), "__consumer_offsets");
    assert!(described[3].is_internal);
    assert!(described[3].is_internal());
    let named = topic_descriptions_for_names(
        &md,
        &["ok".to_string(), "gone".to_string(), "missing".to_string()],
    );
    assert_eq!(named.len(), 3);
    assert_eq!(named[0].name, "ok");
    assert_eq!(named[0].error_code, 0);
    assert_eq!(named[1].name, "gone");
    assert_eq!(named[1].error_code, error::UNKNOWN_TOPIC_OR_PARTITION);
    assert_eq!(named[2].name, "missing");
    assert_eq!(named[2].error_code, error::UNKNOWN_TOPIC_OR_PARTITION);
}
