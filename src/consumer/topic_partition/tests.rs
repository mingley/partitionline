use super::super::record::FetchedRecord;
use super::*;
use crate::consumer::tests::rec;
use crate::protocol::api::MetadataResponse;
use crate::protocol::records::TimestampType;

#[test]
fn java_core_type_getters_match_fields() {
    let tp = TopicPartition::new("events", 3);
    assert_eq!(tp.topic(), "events");
    assert_eq!(tp.partition(), 3);
    let cluster_md = TopicPartition::cluster_metadata();
    assert_eq!(cluster_md.topic(), Topic::CLUSTER_METADATA_TOPIC_NAME);
    assert_eq!(cluster_md.partition(), 0);
    assert_eq!(cluster_md.to_string(), "__cluster_metadata-0");
    let tid = TopicIdPartition::from_topic(crate::Uuid::ONE, 3, "events");
    assert_eq!(tid.topic_id(), crate::Uuid::ONE);
    assert_eq!(tid.topic(), "events");
    assert_eq!(tid.partition(), 3);
    assert_eq!(tid.topic_partition(), &tp);
    assert_eq!(
        TopicIdPartition::new(crate::Uuid::ONE, tp.clone()).to_string(),
        "AAAAAAAAAAAAAAAAAAAAAQ:events-3"
    );
    assert_eq!(tid.to_string(), "AAAAAAAAAAAAAAAAAAAAAQ:events-3");
    let committed = OffsetAndMetadata::with_metadata(9, "meta").with_leader_epoch(2);
    assert_eq!(committed.offset(), 9);
    assert_eq!(committed.leader_epoch(), Some(2));
    assert_eq!(committed.metadata(), "meta");
    assert_eq!(
        committed.to_string(),
        "OffsetAndMetadata{offset=9, leaderEpoch=2, metadata='meta'}"
    );
    assert_eq!(
        OffsetAndMetadata::new(1).to_string(),
        "OffsetAndMetadata{offset=1, leaderEpoch=null, metadata=''}"
    );
    assert_eq!(OffsetAndMetadata::NO_METADATA, "");
    assert_eq!(OffsetAndMetadata::INVALID_OFFSET, -1);
    assert_eq!(
        OffsetAndMetadata::new(1).metadata(),
        OffsetAndMetadata::NO_METADATA
    );
    let listed = OffsetAndTimestamp::new(5, 1_700_000_000_000).with_leader_epoch(4);
    assert_eq!(listed.offset(), 5);
    assert_eq!(listed.timestamp(), 1_700_000_000_000);
    assert_eq!(listed.leader_epoch(), Some(4));
    assert_eq!(
        listed.to_string(),
        "(timestamp=1700000000000, leaderEpoch=4, offset=5)"
    );
    assert_eq!(
        OffsetAndTimestamp::new(1, 2).to_string(),
        "(timestamp=2, leaderEpoch=null, offset=1)"
    );
    assert_eq!(OffsetAndTimestamp::UNKNOWN_OFFSET, -1);
    assert_eq!(OffsetAndTimestamp::UNKNOWN_TIMESTAMP, -1);
    let info = PartitionInfo {
        topic: "t".into(),
        partition: 1,
        leader: 2,
        leader_epoch: 8,
        replicas: vec![2, 3],
        isr: vec![2],
        offline_replicas: vec![3],
    };
    assert_eq!(info.topic(), "t");
    assert_eq!(info.partition(), 1);
    assert_eq!(info.leader(), 2);
    assert_eq!(info.leader_epoch(), 8);
    assert_eq!(info.replicas(), &[2, 3]);
    assert_eq!(info.isr(), &[2]);
    assert_eq!(info.offline_replicas(), &[3]);
    assert_eq!(
        info.to_string(),
        "Partition(topic = t, partition = 1, leader = 2, replicas = [2,3], isr = [2], offlineReplicas = [3])"
    );
    let md = PartitionMetadata {
        error_code: 0,
        partition_index: 1,
        leader_id: 2,
        leader_epoch: 8,
        replica_nodes: vec![2, 3],
        isr_nodes: vec![2],
        offline_replicas: vec![3],
    };
    assert_eq!(PartitionInfo::from_partition_metadata("t", &md), info);
    assert_eq!(
        PartitionInfo::from_partition_metadata("t", &md.without_leader_epoch()).leader_epoch(),
        crate::RecordBatch::NO_PARTITION_LEADER_EPOCH
    );
    let no_leader = PartitionInfo {
        topic: "t".into(),
        partition: 0,
        leader: MetadataResponse::NO_LEADER_ID,
        leader_epoch: crate::RecordBatch::NO_PARTITION_LEADER_EPOCH,
        replicas: Vec::new(),
        isr: Vec::new(),
        offline_replicas: Vec::new(),
    };
    assert_eq!(no_leader.leader(), MetadataResponse::NO_LEADER_ID);
    assert_eq!(
        no_leader.leader_epoch(),
        crate::RecordBatch::NO_PARTITION_LEADER_EPOCH
    );
    assert_eq!(
        no_leader.to_string(),
        "Partition(topic = t, partition = 0, leader = none, replicas = [], isr = [], offlineReplicas = [])"
    );
    let rec = rec("t", 0, 11);
    assert_eq!(rec.topic(), "t");
    assert_eq!(rec.partition(), 0);
    assert_eq!(rec.offset(), 11);
    assert_eq!(rec.timestamp(), 0);
    assert_eq!(rec.timestamp_type(), TimestampType::CreateTime);
    assert!(rec.key().is_none());
    assert!(rec.value().is_none());
    assert!(rec.headers().is_empty());
    assert!(rec.last_header("k").is_none());
    assert_eq!(rec.headers_for_key("k").count(), 0);
    assert!(rec.leader_epoch().is_none());
    assert_eq!(
        FetchedRecord::NO_TIMESTAMP,
        crate::RecordBatch::NO_TIMESTAMP
    );
    assert_eq!(FetchedRecord::NULL_SIZE, -1);
    assert_eq!(rec.serialized_key_size(), FetchedRecord::NULL_SIZE);
    assert_eq!(rec.serialized_value_size(), FetchedRecord::NULL_SIZE);
    assert_eq!(
        rec.to_string(),
        "ConsumerRecord(topic = t, partition = 0, leaderEpoch = null, offset = 11, CreateTime = 0, deliveryCount = null, serialized key size = -1, serialized value size = -1, headers = RecordHeaders(headers = [], isReadOnly = true), key = null, value = null)"
    );
}
