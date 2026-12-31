use super::*;
use crate::protocol::admin::{
    AlterReplicaLogDirsResponsePartition, AssignReplicasToDirsPartition,
    AssignReplicasToDirsResponsePartition, DescribeLogDirsTopic, UNKNOWN_VOLUME_BYTES,
};

#[test]
fn alter_replica_dirs_keep_first_seen_topics() {
    let assignment = [
        (TopicPartitionReplica::new("orders", 1, 2), "/a".to_owned()),
        (
            TopicPartitionReplica::new("payments", 0, 2),
            "/a".to_owned(),
        ),
        (TopicPartitionReplica::new("orders", 0, 2), "/a".to_owned()),
        (TopicPartitionReplica::new("orders", 1, 2), "/a".to_owned()),
        (TopicPartitionReplica::new("orders", 0, 1), "/b".to_owned()),
    ];
    let grouped = alter_replica_dirs_for_broker(&assignment, 2).dirs;
    assert_eq!(grouped.first().map(|dir| dir.path.as_str()), Some("/a"));
    assert_eq!(grouped.len(), 1);
    let topics = grouped.first().map(|dir| dir.topics.as_slice());
    assert_eq!(
        topics
            .and_then(|topics| topics.first())
            .map(|topic| { (topic.name.as_str(), topic.partitions.as_slice()) }),
        Some(("orders", &[1, 0][..]))
    );
    assert_eq!(
        topics
            .and_then(|topics| topics.get(1))
            .map(|topic| { (topic.name.as_str(), topic.partitions.as_slice()) }),
        Some(("payments", &[0][..]))
    );
}

#[test]
fn topic_partition_replica_and_log_dir_getters() {
    let replica = TopicPartitionReplica::new("t", 2, 5);
    assert_eq!(replica.topic(), "t");
    assert_eq!(replica.partition(), 2);
    assert_eq!(replica.broker_id(), 5);
    assert_eq!(replica.to_string(), "t-2-5");
    let dirs = ReplicaLogDirInfo::new(Some("/data".into()), 3, Some("/next".into()), 4);
    assert_eq!(dirs.current_log_dir(), Some("/data"));
    assert_eq!(dirs.current_offset_lag(), 3);
    assert_eq!(dirs.future_log_dir(), Some("/next"));
    assert_eq!(dirs.future_offset_lag(), 4);
    assert_eq!(
        dirs.to_string(),
        "(currentReplicaLogDir=/data, futureReplicaLogDir=/next, futureReplicaOffsetLag=4)"
    );
    let unknown = ReplicaLogDirInfo::unknown();
    assert!(unknown.current_log_dir().is_none());
    assert_eq!(unknown.current_offset_lag(), -1);
    assert_eq!(
        unknown.to_string(),
        "ReplicaLogDirInfo(currentReplicaLogDir=null)"
    );
    assert_eq!(
        ReplicaLogDirInfo::new(None, -1, Some("/next".into()), 7).to_string(),
        "(currentReplicaLogDir=null, futureReplicaLogDir=/next, futureReplicaOffsetLag=7)"
    );
    let replica_info = DescribeLogDirsPartition::new(0, 10, 3, false);
    assert_eq!(replica_info.size(), 10);
    assert_eq!(replica_info.offset_lag(), 3);
    assert!(!replica_info.is_future());
    let log_dir = DescribeLogDirsResult::new(
        0,
        "/data",
        vec![DescribeLogDirsTopic::new("t", vec![replica_info])],
        4096,
        1024,
    );
    assert_eq!(log_dir.log_dir(), "/data");
    assert_eq!(log_dir.total_bytes(), Some(4096));
    assert_eq!(log_dir.usable_bytes(), Some(1024));
    assert_eq!(
        DescribeLogDirsResult::new(
            0,
            "/d",
            Vec::new(),
            UNKNOWN_VOLUME_BYTES,
            UNKNOWN_VOLUME_BYTES
        )
        .total_bytes(),
        None
    );
    let assignment = [
        (TopicPartitionReplica::new("t", 0, 2), "/d1".to_owned()),
        (TopicPartitionReplica::new("u", 1, 2), "/d1".to_owned()),
        (TopicPartitionReplica::new("t", 0, 1), "/d2".to_owned()),
    ];
    let grouped = group_alter_replica_log_dirs(&assignment);
    assert_eq!(grouped.len(), 2);
    assert_eq!(grouped[0].0, 2);
    assert_eq!(grouped[0].1.dirs[0].path, "/d1");
    assert_eq!(grouped[0].1.dirs[0].topics[0].name, "t");
    assert_eq!(grouped[0].1.dirs[0].topics[0].partitions, &[0]);
    assert_eq!(grouped[0].1.dirs[0].topics[1].name, "u");
    assert_eq!(grouped[1].0, 1);
    assert_eq!(grouped[1].1.dirs[0].path, "/d2");
    let dir = AssignReplicasToDirsDirectory::new(
        Uuid::from_bytes([0x11; 16]),
        vec![AssignReplicasToDirsTopic::new(
            Uuid::from_bytes([0x22; 16]),
            vec![AssignReplicasToDirsPartition::new(0)],
        )],
    );
    assert_eq!(dir.id(), Uuid::from_bytes([0x11; 16]));
    assert_eq!(dir.topics()[0].topic_id(), Uuid::from_bytes([0x22; 16]));
    assert_eq!(dir.topics()[0].partitions()[0].partition_index(), 0);
    let assigned = AssignReplicasToDirsResponse::new(
        0,
        vec![AssignReplicasToDirsResponseDirectory::new(
            [0x11; 16],
            vec![AssignReplicasToDirsResponseTopic::new(
                [0x22; 16],
                vec![AssignReplicasToDirsResponsePartition::new(0, 0)],
            )],
        )],
    );
    assert_eq!(assigned.error_code(), 0);
    assert_eq!(assigned.throttle_time_ms(), 0);
    assert_eq!(assigned.directories()[0].id(), Uuid::from_bytes([0x11; 16]));
    assert_eq!(
        assigned.directories()[0].topics()[0].topic_id(),
        Uuid::from_bytes([0x22; 16])
    );
    assert_eq!(
        assigned.directories()[0].topics()[0].partitions()[0].error_code(),
        0
    );
    let altered = AlterReplicaLogDirsResponse::new(vec![AlterReplicaLogDirsResponseTopic::new(
        "t",
        vec![AlterReplicaLogDirsResponsePartition::new(0, 0)],
    )]);
    assert_eq!(altered.results()[0].topic_name(), "t");
    assert_eq!(altered.throttle_time_ms(), 0);
    assert_eq!(altered.results()[0].partitions()[0].partition_index(), 0);
    assert_eq!(altered.results()[0].partitions()[0].error_code(), 0);
    assert_eq!(alter_replica_partition_error(altered.results(), "t", 0), 0);
    assert_eq!(
        alter_replica_partition_error(altered.results(), "missing", 0),
        0
    );
}

#[tokio::test(flavor = "current_thread")]
async fn replica_dir_errors_keep_only_requested_failures_and_honor_the_first_response() {
    let destination = |partition, broker| {
        (
            TopicPartitionReplica::new("orders", partition, broker),
            "/data".to_owned(),
        )
    };
    let assignment = [
        destination(0, 2),
        destination(1, 2),
        destination(1, 2),
        destination(2, 2),
        destination(3, 2),
        destination(1, 1),
    ];
    let topic = |rows: &[(i32, i16)]| {
        AlterReplicaLogDirsResponseTopic::new(
            "orders",
            rows.iter()
                .map(|&(partition, code)| {
                    AlterReplicaLogDirsResponsePartition::new(partition, code)
                })
                .collect(),
        )
    };
    let storage = error::KAFKA_STORAGE_ERROR;
    let missing = error::UNKNOWN_TOPIC_OR_PARTITION;
    let response = AlterReplicaLogDirsResponse::new(vec![
        topic(&[(0, 0), (1, storage), (1, 0), (2, missing), (99, storage)]),
        topic(&[(0, storage), (1, missing), (2, storage)]),
    ]);
    let other = TopicPartitionReplica::new("orders", 1, 1);
    let mut errors = HashMap::from([(other.clone(), missing)]);
    record_alter_replica_errors(&mut errors, &assignment, 2, &response);
    assert_eq!(
        errors,
        HashMap::from([
            (other, missing),
            (TopicPartitionReplica::new("orders", 1, 2), storage),
            (TopicPartitionReplica::new("orders", 2, 2), missing),
        ])
    );

    let success = [topic(&[(0, 0), (1, 0)])];
    assert_eq!(index_alter_replica_errors(&success).capacity(), 0);
}

#[tokio::test(flavor = "current_thread")]
async fn replica_log_dirs_group_and_map_current_future() {
    let replicas = [
        TopicPartitionReplica::new("t", 0, 2),
        TopicPartitionReplica::new("t", 1, 2),
        TopicPartitionReplica::new("u", 0, 1),
        TopicPartitionReplica::new("t", 0, 2),
    ];
    assert_eq!(replica_broker_ids(&replicas), vec![2, 1]);
    let on_two = describable_topics_for_broker(&replicas, 2).topics.unwrap();
    assert_eq!(on_two.len(), 1);
    assert_eq!(on_two[0].name, "t");
    assert_eq!(on_two[0].partitions, vec![0, 1]);
    let on_one = describable_topics_for_broker(&replicas, 1).topics.unwrap();
    assert_eq!(on_one.len(), 1);
    assert_eq!(on_one[0].name, "u");
    assert_eq!(on_one[0].partitions, vec![0]);

    let dirs = vec![
        DescribeLogDirsResult::new(
            0,
            "/current",
            vec![DescribeLogDirsTopic::new(
                "t",
                vec![DescribeLogDirsPartition::new(0, 10, 3, false)],
            )],
            -1,
            -1,
        ),
        DescribeLogDirsResult::new(
            0,
            "/future",
            vec![DescribeLogDirsTopic::new(
                "t",
                vec![DescribeLogDirsPartition::new(0, 4, 7, true)],
            )],
            -1,
            -1,
        ),
        DescribeLogDirsResult::new(56, "/offline", Vec::new(), -1, -1),
    ];
    let replica = TopicPartitionReplica::new("t", 0, 2);
    let info = replica_log_dir_info_from(&replica, &dirs);
    assert_eq!(info.current_log_dir.as_deref(), Some("/current"));
    assert_eq!(info.current_offset_lag, 3);
    assert_eq!(info.future_log_dir.as_deref(), Some("/future"));
    assert_eq!(info.future_offset_lag, 7);
    let missing = replica_log_dir_info_from(&TopicPartitionReplica::new("t", 9, 2), &dirs);
    assert_eq!(missing, ReplicaLogDirInfo::unknown());
}
