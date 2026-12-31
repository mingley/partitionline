use super::*;

#[test]
fn metadata_response_round_trips() {
    let resp = MetadataResponse {
        throttle_time_ms: 5,
        brokers: vec![Broker {
            node_id: 1,
            host: "127.0.0.1".into(),
            port: 9092,
            rack: Some("rack-a".into()),
        }],
        cluster_id: Some("cid".into()),
        controller_id: 1,
        topics: vec![TopicMetadata {
            error_code: 0,
            name: Some("orders".into()),
            topic_id: [1u8; 16],
            is_internal: false,
            partitions: vec![PartitionMetadata {
                error_code: 0,
                partition_index: 0,
                leader_id: 1,
                leader_epoch: 3,
                replica_nodes: vec![1, 2],
                isr_nodes: vec![1],
                offline_replicas: vec![2],
            }],
            topic_authorized_operations: MetadataResponse::AUTHORIZED_OPERATIONS_OMITTED,
        }],
        cluster_authorized_operations: MetadataResponse::AUTHORIZED_OPERATIONS_OMITTED,
        error_code: 0,
    };
    for version in [1_i16, 7, 9, 12, 13] {
        let mut buf = BytesMut::new();
        encode_metadata_response(&mut buf, version, &resp).unwrap();
        let mut cur = &buf[..];
        let decoded = decode_metadata_response(&mut cur, version).unwrap();
        assert!(cur.is_empty());
        assert_eq!(
            decoded.brokers.first().map(|broker| broker.host.as_str()),
            Some("127.0.0.1")
        );
        assert_eq!(
            decoded
                .topics
                .first()
                .and_then(|topic| topic.name.as_deref()),
            Some("orders")
        );
    }
}
#[test]
fn metadata_v12_roundtrip() {
    let resp = MetadataResponse {
        throttle_time_ms: 0,
        brokers: vec![Broker {
            node_id: 1,
            host: "127.0.0.1".into(),
            port: 9092,
            rack: None,
        }],
        cluster_id: Some("cid".into()),
        controller_id: 1,
        topics: vec![TopicMetadata {
            error_code: 0,
            name: Some("orders".into()),
            topic_id: [1u8; 16],
            is_internal: false,
            partitions: vec![PartitionMetadata {
                error_code: 0,
                partition_index: 0,
                leader_id: 1,
                leader_epoch: 3,
                replica_nodes: vec![1],
                isr_nodes: vec![1],
                offline_replicas: vec![2],
            }],
            topic_authorized_operations: MetadataResponse::AUTHORIZED_OPERATIONS_OMITTED,
        }],
        cluster_authorized_operations: MetadataResponse::AUTHORIZED_OPERATIONS_OMITTED,
        error_code: 0,
    };
    let mut buf = BytesMut::new();
    encode_metadata_response(&mut buf, 12, &resp).unwrap();
    let mut cur = &buf[..];
    let decoded = decode_metadata_response(&mut cur, 12).unwrap();
    assert_eq!(decoded, resp);
    assert!(cur.is_empty(), "{} bytes left over", cur.len());

    let mut v13 = BytesMut::new();
    encode_metadata_response(&mut v13, 13, &resp).unwrap();
    let mut cur = &v13[..];
    let decoded = decode_metadata_response(&mut cur, 13).unwrap();
    assert_eq!(decoded, resp);
    assert!(cur.is_empty(), "{} bytes left over", cur.len());
    let mut again = decoded;
    let host = again
        .brokers
        .first()
        .map(|broker| broker.host.as_ptr())
        .expect("broker");
    let topic = again
        .topics
        .first()
        .and_then(|topic| topic.name.as_ref())
        .map(|name| name.as_ptr())
        .expect("topic");
    let replicas = again
        .topics
        .first()
        .and_then(|topic| topic.partitions.first())
        .map(|part| part.replica_nodes.as_ptr())
        .expect("replicas");
    let mut cur = &v13[..];
    decode_metadata_response_into(&mut cur, 13, &mut again).unwrap();
    assert_eq!(again, resp);
    assert_eq!(
        again.brokers.first().map(|broker| broker.host.as_ptr()),
        Some(host)
    );
    assert_eq!(
        again
            .topics
            .first()
            .and_then(|topic| topic.name.as_ref())
            .map(|name| name.as_ptr()),
        Some(topic)
    );
    assert_eq!(
        again
            .topics
            .first()
            .and_then(|topic| topic.partitions.first())
            .map(|part| part.replica_nodes.as_ptr()),
        Some(replicas)
    );
    assert_ne!(
        &buf[..],
        &v13[..],
        "Metadata v13 must write top-level ErrorCode before tagged fields"
    );
}
#[test]
fn a_metadata_response_sizes_broker_topic_and_partition_lists_once() {
    let partition = |index: i32| PartitionMetadata {
        error_code: 0,
        partition_index: index,
        leader_id: 1,
        leader_epoch: 1,
        replica_nodes: vec![1],
        isr_nodes: vec![1],
        offline_replicas: Vec::new(),
    };
    let resp = MetadataResponse {
        throttle_time_ms: 0,
        brokers: (1..5)
            .map(|node_id| Broker {
                node_id,
                host: format!("10.0.0.{node_id}"),
                port: 9092,
                rack: None,
            })
            .collect(),
        cluster_id: Some("cid".into()),
        controller_id: 1,
        topics: vec![
            TopicMetadata {
                error_code: 0,
                name: Some("orders".into()),
                topic_id: [1u8; 16],
                is_internal: false,
                partitions: (0..4).map(partition).collect(),
                topic_authorized_operations: MetadataResponse::AUTHORIZED_OPERATIONS_OMITTED,
            },
            TopicMetadata {
                error_code: 0,
                name: Some("payments".into()),
                topic_id: [2u8; 16],
                is_internal: false,
                partitions: vec![partition(0)],
                topic_authorized_operations: MetadataResponse::AUTHORIZED_OPERATIONS_OMITTED,
            },
        ],
        cluster_authorized_operations: MetadataResponse::AUTHORIZED_OPERATIONS_OMITTED,
        error_code: 0,
    };
    let mut buf = BytesMut::new();
    encode_metadata_response(&mut buf, 12, &resp).unwrap();
    let mut decoded = MetadataResponse::blank();
    decode_metadata_response_into(&mut &buf[..], 12, &mut decoded).unwrap();
    assert_eq!(decoded, resp);
    let broker_capacity = decoded.brokers.capacity();
    let topic_capacity = decoded.topics.capacity();
    let part_capacity = decoded
        .topics
        .first()
        .map(|topic| topic.partitions.capacity())
        .unwrap_or(0);
    assert!(broker_capacity >= 4);
    assert!(topic_capacity >= 2);
    assert!(part_capacity >= 4);
    decode_metadata_response_into(&mut &buf[..], 12, &mut decoded).unwrap();
    assert_eq!(decoded.brokers.capacity(), broker_capacity);
    assert_eq!(decoded.topics.capacity(), topic_capacity);
    assert!(decoded
        .topics
        .first()
        .is_some_and(|topic| topic.partitions.capacity() == part_capacity));
    assert_eq!(
        decoded.topics.get(1).map(|topic| topic.partitions.len()),
        Some(1)
    );
}
#[test]
fn metadata_v13_top_error_fails_check() {
    let resp = MetadataResponse {
        throttle_time_ms: 0,
        brokers: Vec::new(),
        cluster_id: None,
        controller_id: MetadataResponse::NO_CONTROLLER_ID,
        topics: Vec::new(),
        cluster_authorized_operations: MetadataResponse::AUTHORIZED_OPERATIONS_OMITTED,
        error_code: crate::error::UNKNOWN_TOPIC_OR_PARTITION,
    };
    assert_eq!(resp.controller_id, MetadataResponse::NO_CONTROLLER_ID);
    assert_eq!(MetadataResponse::NO_CONTROLLER_ID, -1);
    assert_eq!(MetadataResponse::NO_LEADER_ID, -1);
    let mut buf = BytesMut::new();
    encode_metadata_response(&mut buf, 13, &resp).unwrap();
    let decoded = decode_metadata_response(&mut &buf[..], 13).unwrap();
    assert_eq!(decoded.error_code, crate::error::UNKNOWN_TOPIC_OR_PARTITION);
    assert_eq!(
        decoded.check().unwrap_err().broker_code(),
        Some(crate::error::UNKNOWN_TOPIC_OR_PARTITION)
    );
}
#[test]
fn metadata_has_reliable_leader_epochs_matches_java() {
    assert!(!MetadataResponse::has_reliable_leader_epochs(8));
    assert!(MetadataResponse::has_reliable_leader_epochs(9));
    assert!(MetadataResponse::has_reliable_leader_epochs(13));
    assert_eq!(MetadataResponse::AUTHORIZED_OPERATIONS_OMITTED, i32::MIN);
    assert_eq!(
        MetadataResponse::AUTHORIZED_OPERATIONS_OMITTED,
        crate::AUTHORIZED_OPERATIONS_OMITTED
    );
    assert!(!MetadataResponse::should_client_throttle(5));
    assert!(MetadataResponse::should_client_throttle(6));
    let with_epoch = PartitionMetadata {
        error_code: 0,
        partition_index: 1,
        leader_id: 2,
        leader_epoch: 8,
        replica_nodes: vec![2, 3],
        isr_nodes: vec![2],
        offline_replicas: vec![3],
    };
    let stripped = with_epoch.without_leader_epoch();
    assert_eq!(
        stripped.leader_epoch,
        RecordBatch::NO_PARTITION_LEADER_EPOCH
    );
    assert_eq!(stripped.error_code, with_epoch.error_code);
    assert_eq!(stripped.partition_index, with_epoch.partition_index);
    assert_eq!(stripped.leader_id, with_epoch.leader_id);
    assert_eq!(stripped.replica_nodes, with_epoch.replica_nodes);
    assert_eq!(stripped.isr_nodes, with_epoch.isr_nodes);
    assert_eq!(stripped.offline_replicas, with_epoch.offline_replicas);
    assert_eq!(with_epoch.leader_epoch, 8);
    let topic = TopicMetadata {
        error_code: 0,
        name: Some("t".into()),
        topic_id: [0; 16],
        is_internal: false,
        partitions: vec![with_epoch.clone()],
        topic_authorized_operations: MetadataResponse::AUTHORIZED_OPERATIONS_OMITTED,
    };
    assert_eq!(
        topic.to_string(),
        "TopicMetadata{error=NONE, topic='t', topicId='AAAAAAAAAAAAAAAAAAAAAA', isInternal=false, partitionMetadata=[PartitionMetadata(error=NONE, partition=t-1, leader=Optional[2], leaderEpoch=Optional[8], replicas=2,3, isr=2, offlineReplicas=3)], authorizedOperations=-2147483648}"
    );
    let empty = TopicMetadata::error(0, None, [0; 16]);
    assert_eq!(
        empty.to_string(),
        "TopicMetadata{error=NONE, topic='', topicId='AAAAAAAAAAAAAAAAAAAAAA', isInternal=false, partitionMetadata=[], authorizedOperations=-2147483648}"
    );
    let unnamed = TopicMetadata {
        error_code: crate::error::UNKNOWN_TOPIC_OR_PARTITION,
        name: None,
        topic_id: [0; 16],
        is_internal: true,
        partitions: vec![PartitionMetadata {
            error_code: 0,
            partition_index: 0,
            leader_id: MetadataResponse::NO_LEADER_ID,
            leader_epoch: RecordBatch::NO_PARTITION_LEADER_EPOCH,
            replica_nodes: Vec::new(),
            isr_nodes: Vec::new(),
            offline_replicas: Vec::new(),
        }],
        topic_authorized_operations: 0,
    };
    assert_eq!(
        unnamed.to_string(),
        "TopicMetadata{error=UNKNOWN_TOPIC_OR_PARTITION, topic='null', topicId='AAAAAAAAAAAAAAAAAAAAAA', isInternal=true, partitionMetadata=[PartitionMetadata(error=NONE, partition=null-0, leader=Optional.empty, leaderEpoch=Optional.empty, replicas=, isr=, offlineReplicas=)], authorizedOperations=0}"
    );
}
#[test]
fn metadata_response_topic_metadata_matches_java() {
    // Java 4.0 MetadataResponse.TopicMetadata(Errors, String, boolean, List):
    // TopicId ZERO_UUID; authorizedOperations AUTHORIZED_OPERATIONS_OMITTED.
    assert_eq!(
        TopicMetadata::error(0, Some("t"), [0; 16]),
        TopicMetadata::new(0, "t", false, Vec::new())
    );
    let with = TopicMetadata::new(
        crate::error::UNKNOWN_TOPIC_OR_PARTITION,
        "missing",
        true,
        Vec::new(),
    );
    assert_eq!(with.error_code, crate::error::UNKNOWN_TOPIC_OR_PARTITION);
    assert_eq!(with.name.as_deref(), Some("missing"));
    assert_eq!(with.topic_id, [0u8; 16]);
    assert!(with.is_internal);
    assert!(with.partitions.is_empty());
    assert_eq!(
        with.topic_authorized_operations,
        MetadataResponse::AUTHORIZED_OPERATIONS_OMITTED
    );
    check_metadata_topic_metadata(1, std::slice::from_ref(&with));
    check_metadata_topic_metadata(1, &[]);
    check_metadata_topic_metadata(8, std::slice::from_ref(&with));
    check_metadata_topic_metadata(8, &[]);
    check_metadata_topic_metadata(10, std::slice::from_ref(&with));
    check_metadata_topic_metadata(10, &[]);
    check_metadata_topic_metadata(13, std::slice::from_ref(&with));
    check_metadata_topic_metadata(13, &[]);
}
fn check_metadata_topic_metadata(version: i16, topics: &[TopicMetadata]) {
    let resp = MetadataResponse {
        throttle_time_ms: 0,
        brokers: Vec::new(),
        cluster_id: None,
        controller_id: 1,
        topics: topics.to_vec(),
        cluster_authorized_operations: MetadataResponse::AUTHORIZED_OPERATIONS_OMITTED,
        error_code: 0,
    };
    let mut buf = BytesMut::new();
    encode_metadata_response(&mut buf, version, &resp).unwrap();
    let mut cur = buf.as_ref();
    let decoded = decode_metadata_response(&mut cur, version).unwrap();
    assert_eq!(decoded.throttle_time_ms, 0);
    assert!(decoded.brokers.is_empty());
    assert!(decoded.cluster_id.is_none());
    assert_eq!(decoded.controller_id, 1);
    assert_eq!(decoded.topics, topics);
    assert_eq!(
        decoded.cluster_authorized_operations,
        MetadataResponse::AUTHORIZED_OPERATIONS_OMITTED
    );
    assert_eq!(decoded.error_code, 0);
    assert!(cur.is_empty(), "{} bytes left over", cur.len());
}
#[test]
fn metadata_response_topic_metadata_with_topic_id_matches_java() {
    // Java 4.0 MetadataResponse.TopicMetadata(Errors, String, Uuid, boolean, List,
    // int): TopicId and authorizedOperations from the arguments.
    let id = [7u8; 16];
    assert_eq!(
        TopicMetadata::new(0, "t", false, Vec::new()),
        TopicMetadata::with_topic_id(
            0,
            "t",
            [0; 16],
            false,
            Vec::new(),
            MetadataResponse::AUTHORIZED_OPERATIONS_OMITTED,
        )
    );
    let with = TopicMetadata::with_topic_id(
        crate::error::UNKNOWN_TOPIC_OR_PARTITION,
        "missing",
        id,
        true,
        Vec::new(),
        0,
    );
    assert_eq!(with.error_code, crate::error::UNKNOWN_TOPIC_OR_PARTITION);
    assert_eq!(with.name.as_deref(), Some("missing"));
    assert_eq!(with.topic_id, id);
    assert!(with.is_internal);
    assert!(with.partitions.is_empty());
    assert_eq!(with.topic_authorized_operations, 0);
    check_metadata_topic_metadata_with_topic_id(1, std::slice::from_ref(&with));
    check_metadata_topic_metadata_with_topic_id(1, &[]);
    check_metadata_topic_metadata_with_topic_id(8, std::slice::from_ref(&with));
    check_metadata_topic_metadata_with_topic_id(8, &[]);
    check_metadata_topic_metadata_with_topic_id(10, std::slice::from_ref(&with));
    check_metadata_topic_metadata_with_topic_id(10, &[]);
    check_metadata_topic_metadata_with_topic_id(13, std::slice::from_ref(&with));
    check_metadata_topic_metadata_with_topic_id(13, &[]);
}
fn check_metadata_topic_metadata_with_topic_id(version: i16, topics: &[TopicMetadata]) {
    let resp = MetadataResponse {
        throttle_time_ms: 0,
        brokers: Vec::new(),
        cluster_id: None,
        controller_id: 1,
        topics: topics.to_vec(),
        cluster_authorized_operations: MetadataResponse::AUTHORIZED_OPERATIONS_OMITTED,
        error_code: 0,
    };
    let mut buf = BytesMut::new();
    encode_metadata_response(&mut buf, version, &resp).unwrap();
    let mut cur = buf.as_ref();
    let decoded = decode_metadata_response(&mut cur, version).unwrap();
    assert_eq!(decoded.throttle_time_ms, 0);
    assert!(decoded.brokers.is_empty());
    assert!(decoded.cluster_id.is_none());
    assert_eq!(decoded.controller_id, 1);
    if version >= 10 {
        assert_eq!(decoded.topics, topics);
    } else {
        assert_eq!(decoded.topics.len(), topics.len());
        for (got, want) in decoded.topics.iter().zip(topics) {
            assert_eq!(got.error_code, want.error_code);
            assert_eq!(got.name, want.name);
            assert_eq!(
                got.topic_id, [0u8; 16],
                "Metadata v{version} omits TopicId; decode fills zeros"
            );
            assert_eq!(got.is_internal, want.is_internal);
            assert_eq!(got.partitions, want.partitions);
            if version < 8 {
                assert_eq!(
                    got.topic_authorized_operations,
                    MetadataResponse::AUTHORIZED_OPERATIONS_OMITTED,
                    "Metadata v{version} omits topicAuthorizedOperations; decode fills AUTHORIZED_OPERATIONS_OMITTED"
                );
            } else {
                assert_eq!(
                    got.topic_authorized_operations,
                    want.topic_authorized_operations
                );
            }
        }
    }
    assert_eq!(
        decoded.cluster_authorized_operations,
        MetadataResponse::AUTHORIZED_OPERATIONS_OMITTED
    );
    assert_eq!(decoded.error_code, 0);
    assert!(cur.is_empty(), "{} bytes left over", cur.len());
}
#[test]
fn metadata_response_partition_metadata_matches_java() {
    // Java 4.0 MetadataResponse.PartitionMetadata(Errors, TopicPartition, Optional
    // leaderId, Optional leaderEpoch, List replicaIds, List inSyncReplicaIds, List
    // offlineReplicaIds).
    let none = PartitionMetadata::new(0, 0, None, None, Vec::new(), Vec::new(), Vec::new());
    assert_eq!(none.error_code, 0);
    assert_eq!(none.partition_index, 0);
    assert_eq!(none.leader_id, MetadataResponse::NO_LEADER_ID);
    assert_eq!(none.leader_epoch, RecordBatch::NO_PARTITION_LEADER_EPOCH);
    assert!(none.replica_nodes.is_empty());
    assert!(none.isr_nodes.is_empty());
    assert!(none.offline_replicas.is_empty());
    let with = PartitionMetadata::new(0, 1, Some(2), Some(8), vec![2, 3], vec![2], vec![3]);
    assert_eq!(with.partition_index, 1);
    assert_eq!(with.leader_id, 2);
    assert_eq!(with.leader_epoch, 8);
    assert_eq!(with.replica_nodes, vec![2, 3]);
    assert_eq!(with.isr_nodes, vec![2]);
    assert_eq!(with.offline_replicas, vec![3]);
    assert_eq!(
        with.without_leader_epoch(),
        PartitionMetadata::new(0, 1, Some(2), None, vec![2, 3], vec![2], vec![3],)
    );
    check_metadata_partition_metadata(1, std::slice::from_ref(&with));
    check_metadata_partition_metadata(1, &[]);
    check_metadata_partition_metadata(5, std::slice::from_ref(&with));
    check_metadata_partition_metadata(5, &[]);
    check_metadata_partition_metadata(7, std::slice::from_ref(&with));
    check_metadata_partition_metadata(7, &[]);
    check_metadata_partition_metadata(13, std::slice::from_ref(&with));
    check_metadata_partition_metadata(13, &[]);
}
fn check_metadata_partition_metadata(version: i16, parts: &[PartitionMetadata]) {
    let topics = if parts.is_empty() {
        Vec::new()
    } else {
        vec![TopicMetadata::new(0, "t", false, parts.to_vec())]
    };
    let resp = MetadataResponse {
        throttle_time_ms: 0,
        brokers: Vec::new(),
        cluster_id: None,
        controller_id: 1,
        topics,
        cluster_authorized_operations: MetadataResponse::AUTHORIZED_OPERATIONS_OMITTED,
        error_code: 0,
    };
    let mut buf = BytesMut::new();
    encode_metadata_response(&mut buf, version, &resp).unwrap();
    let mut cur = buf.as_ref();
    let decoded = decode_metadata_response(&mut cur, version).unwrap();
    assert_eq!(decoded.throttle_time_ms, 0);
    assert!(decoded.brokers.is_empty());
    assert!(decoded.cluster_id.is_none());
    assert_eq!(decoded.controller_id, 1);
    if version >= 7 {
        assert_eq!(decoded.topics, resp.topics);
    } else {
        assert_eq!(decoded.topics.len(), resp.topics.len());
        for (got_topic, want_topic) in decoded.topics.iter().zip(&resp.topics) {
            assert_eq!(got_topic.error_code, want_topic.error_code);
            assert_eq!(got_topic.name, want_topic.name);
            assert_eq!(got_topic.topic_id, [0u8; 16]);
            assert_eq!(got_topic.is_internal, want_topic.is_internal);
            assert_eq!(got_topic.partitions.len(), want_topic.partitions.len());
            for (got, want) in got_topic.partitions.iter().zip(&want_topic.partitions) {
                assert_eq!(got.error_code, want.error_code);
                assert_eq!(got.partition_index, want.partition_index);
                assert_eq!(got.leader_id, want.leader_id);
                assert_eq!(
                    got.leader_epoch,
                    RecordBatch::NO_PARTITION_LEADER_EPOCH,
                    "Metadata v{version} omits LeaderEpoch; decode fills NO_PARTITION_LEADER_EPOCH"
                );
                assert_eq!(got.replica_nodes, want.replica_nodes);
                assert_eq!(got.isr_nodes, want.isr_nodes);
                if version < 5 {
                    assert!(
                        got.offline_replicas.is_empty(),
                        "Metadata v{version} omits OfflineReplicas; decode fills empty"
                    );
                } else {
                    assert_eq!(got.offline_replicas, want.offline_replicas);
                }
            }
            assert_eq!(
                got_topic.topic_authorized_operations,
                MetadataResponse::AUTHORIZED_OPERATIONS_OMITTED
            );
        }
    }
    assert_eq!(
        decoded.cluster_authorized_operations,
        MetadataResponse::AUTHORIZED_OPERATIONS_OMITTED
    );
    assert_eq!(decoded.error_code, 0);
    assert!(cur.is_empty(), "{} bytes left over", cur.len());
}
#[test]
fn metadata_response_errors_matches_java() {
    fn topic(error_code: i16, name: Option<&str>, topic_id: [u8; 16]) -> TopicMetadata {
        TopicMetadata {
            error_code,
            name: name.map(str::to_owned),
            topic_id,
            is_internal: false,
            partitions: Vec::new(),
            topic_authorized_operations: MetadataResponse::AUTHORIZED_OPERATIONS_OMITTED,
        }
    }
    fn resp(topics: Vec<TopicMetadata>) -> MetadataResponse {
        MetadataResponse {
            throttle_time_ms: 0,
            brokers: Vec::new(),
            cluster_id: None,
            controller_id: MetadataResponse::NO_CONTROLLER_ID,
            topics,
            cluster_authorized_operations: MetadataResponse::AUTHORIZED_OPERATIONS_OMITTED,
            error_code: 0,
        }
    }

    let named = resp(vec![
        topic(0, Some("ok"), [0; 16]),
        topic(
            crate::error::UNKNOWN_TOPIC_OR_PARTITION,
            Some("missing"),
            [0; 16],
        ),
        topic(
            crate::error::TOPIC_AUTHORIZATION_FAILED,
            Some("denied"),
            [0; 16],
        ),
        topic(crate::error::INVALID_TOPIC_EXCEPTION, Some("bad"), [0; 16]),
    ]);
    assert_eq!(
        named.errors().unwrap(),
        HashMap::from([
            (
                "missing".to_owned(),
                crate::error::UNKNOWN_TOPIC_OR_PARTITION
            ),
            (
                "denied".to_owned(),
                crate::error::TOPIC_AUTHORIZATION_FAILED
            ),
            ("bad".to_owned(), crate::error::INVALID_TOPIC_EXCEPTION),
        ])
    );
    assert_eq!(
        named.topics_by_error(crate::error::UNKNOWN_TOPIC_OR_PARTITION),
        HashSet::from(["missing".to_owned()])
    );
    assert_eq!(named.topics_by_error(0), HashSet::from(["ok".to_owned()]));
    assert!(named
        .topics_by_error(crate::error::UNKNOWN_TOPIC_ID)
        .is_empty());
    let err = named.errors_by_topic_id().unwrap_err();
    assert!(
        err.to_string()
            .contains("Use errors() when managing topic using topic name"),
        "got {err}"
    );

    let by_id = resp(vec![
        topic(0, None, [1; 16]),
        topic(crate::error::UNKNOWN_TOPIC_ID, None, [2; 16]),
        topic(
            crate::error::UNKNOWN_TOPIC_OR_PARTITION,
            Some("named"),
            [3; 16],
        ),
    ]);
    assert_eq!(
        by_id.errors_by_topic_id().unwrap(),
        HashMap::from([
            ([2; 16], crate::error::UNKNOWN_TOPIC_ID),
            ([3; 16], crate::error::UNKNOWN_TOPIC_OR_PARTITION),
        ])
    );
    assert_eq!(
        by_id.topics_by_error(crate::error::UNKNOWN_TOPIC_ID),
        HashSet::new()
    );
    assert_eq!(
        by_id.topics_by_error(crate::error::UNKNOWN_TOPIC_OR_PARTITION),
        HashSet::from(["named".to_owned()])
    );
    let err = by_id.errors().unwrap_err();
    assert!(
        err.to_string()
            .contains("Use errorsByTopicId() when managing topic using topic id"),
        "got {err}"
    );

    let mixed_null_name = resp(vec![
        topic(crate::error::UNKNOWN_TOPIC_OR_PARTITION, Some("t"), [1; 16]),
        topic(0, None, [2; 16]),
    ]);
    let err = mixed_null_name.errors().unwrap_err();
    assert!(
        err.to_string()
            .contains("Use errorsByTopicId() when managing topic using topic id"),
        "got {err}"
    );

    let mixed_zero_id = resp(vec![
        topic(crate::error::UNKNOWN_TOPIC_ID, Some("t"), [1; 16]),
        topic(0, Some("ok"), [0; 16]),
    ]);
    let err = mixed_zero_id.errors_by_topic_id().unwrap_err();
    assert!(
        err.to_string()
            .contains("Use errors() when managing topic using topic name"),
        "got {err}"
    );

    let empty = resp(Vec::new());
    assert!(empty.errors().unwrap().is_empty());
    assert!(empty.errors_by_topic_id().unwrap().is_empty());
    assert!(empty.topics_by_error(0).is_empty());
    assert!(empty.error_counts().is_empty());
    assert!(empty.topic_authorized_operations("t").is_none());
}
#[test]
fn metadata_response_error_counts_matches_java() {
    fn topic(
        error_code: i16,
        name: Option<&str>,
        partitions: Vec<i16>,
        authorized: i32,
    ) -> TopicMetadata {
        TopicMetadata {
            error_code,
            name: name.map(str::to_owned),
            topic_id: [0; 16],
            is_internal: false,
            partitions: partitions
                .into_iter()
                .enumerate()
                .map(|(i, error_code)| PartitionMetadata {
                    error_code,
                    partition_index: i32::try_from(i).unwrap_or(i32::MAX),
                    leader_id: MetadataResponse::NO_LEADER_ID,
                    leader_epoch: RecordBatch::NO_PARTITION_LEADER_EPOCH,
                    replica_nodes: Vec::new(),
                    isr_nodes: Vec::new(),
                    offline_replicas: Vec::new(),
                })
                .collect(),
            topic_authorized_operations: authorized,
        }
    }
    let resp = MetadataResponse {
        throttle_time_ms: 0,
        brokers: Vec::new(),
        cluster_id: None,
        controller_id: MetadataResponse::NO_CONTROLLER_ID,
        topics: vec![
            topic(
                0,
                Some("ok"),
                vec![0, crate::error::NOT_LEADER_OR_FOLLOWER],
                1,
            ),
            topic(
                crate::error::UNKNOWN_TOPIC_OR_PARTITION,
                Some("missing"),
                Vec::new(),
                MetadataResponse::AUTHORIZED_OPERATIONS_OMITTED,
            ),
            topic(0, None, vec![0], 7),
        ],
        cluster_authorized_operations: MetadataResponse::AUTHORIZED_OPERATIONS_OMITTED,
        error_code: crate::error::TOPIC_AUTHORIZATION_FAILED,
    };
    assert_eq!(
        resp.error_counts(),
        HashMap::from([
            (0, 4),
            (crate::error::NOT_LEADER_OR_FOLLOWER, 1),
            (crate::error::UNKNOWN_TOPIC_OR_PARTITION, 1),
        ])
    );
    assert_eq!(resp.topic_authorized_operations("ok"), Some(1));
    assert_eq!(
        resp.topic_authorized_operations("missing"),
        Some(MetadataResponse::AUTHORIZED_OPERATIONS_OMITTED)
    );
    assert!(resp.topic_authorized_operations("nope").is_none());
    assert!(resp.topic_authorized_operations("").is_none());
}
#[test]
fn metadata_response_brokers_by_id_matches_java() {
    let a = Broker::new(1, "127.0.0.1", 9092, Some("r".into()));
    let b = Broker::new(3, "10.0.0.3", 9093, None);
    let resp = MetadataResponse {
        throttle_time_ms: 0,
        brokers: vec![a.clone(), b.clone()],
        cluster_id: None,
        controller_id: 1,
        topics: Vec::new(),
        cluster_authorized_operations: MetadataResponse::AUTHORIZED_OPERATIONS_OMITTED,
        error_code: 0,
    };
    assert_eq!(resp.brokers_by_id(), HashMap::from([(1, a), (3, b)]));
    let empty = MetadataResponse {
        throttle_time_ms: 0,
        brokers: Vec::new(),
        cluster_id: None,
        controller_id: MetadataResponse::NO_CONTROLLER_ID,
        topics: Vec::new(),
        cluster_authorized_operations: MetadataResponse::AUTHORIZED_OPERATIONS_OMITTED,
        error_code: 0,
    };
    assert!(empty.brokers_by_id().is_empty());
}
#[test]
fn metadata_response_controller_matches_java() {
    // Java 4.0 MetadataResponse.controller is Holder.brokers.get(controllerId)
    // (null when missing).
    let a = Broker::new(1, "127.0.0.1", 9092, Some("r".into()));
    let b = Broker::new(3, "10.0.0.3", 9093, None);
    let resp = MetadataResponse {
        throttle_time_ms: 0,
        brokers: vec![a.clone(), b.clone()],
        cluster_id: None,
        controller_id: 1,
        topics: Vec::new(),
        cluster_authorized_operations: MetadataResponse::AUTHORIZED_OPERATIONS_OMITTED,
        error_code: 0,
    };
    assert_eq!(resp.controller(), Some(&a));
    let other = MetadataResponse {
        controller_id: 3,
        ..resp.clone()
    };
    assert_eq!(other.controller(), Some(&b));
    let missing = MetadataResponse {
        controller_id: 2,
        ..resp.clone()
    };
    assert!(missing.controller().is_none());
    let empty = MetadataResponse {
        throttle_time_ms: 0,
        brokers: Vec::new(),
        cluster_id: None,
        controller_id: MetadataResponse::NO_CONTROLLER_ID,
        topics: Vec::new(),
        cluster_authorized_operations: MetadataResponse::AUTHORIZED_OPERATIONS_OMITTED,
        error_code: 0,
    };
    assert!(empty.controller().is_none());
    let dup_last = Broker::new(1, "10.0.0.9", 9094, None);
    let dups = MetadataResponse {
        brokers: vec![a.clone(), dup_last.clone()],
        controller_id: 1,
        ..empty.clone()
    };
    assert_eq!(dups.controller(), Some(&dup_last));
    check_metadata_controller(1, &resp);
    check_metadata_controller(1, &empty);
    check_metadata_controller(8, &resp);
    check_metadata_controller(8, &empty);
    check_metadata_controller(13, &resp);
    check_metadata_controller(13, &empty);
}
fn check_metadata_controller(version: i16, resp: &MetadataResponse) {
    let mut buf = BytesMut::new();
    encode_metadata_response(&mut buf, version, resp).unwrap();
    let mut cur = buf.as_ref();
    let decoded = decode_metadata_response(&mut cur, version).unwrap();
    assert_eq!(decoded, *resp);
    assert_eq!(decoded.controller(), resp.controller());
    assert!(cur.is_empty(), "{} bytes left over", cur.len());
}
#[test]
fn metadata_v7_decodes_leader_epoch_and_omitted_authorized_ops() {
    let resp = MetadataResponse {
        throttle_time_ms: 0,
        brokers: vec![Broker {
            node_id: 1,
            host: "127.0.0.1".into(),
            port: 9092,
            rack: None,
        }],
        cluster_id: Some("cid".into()),
        controller_id: 1,
        topics: vec![TopicMetadata {
            error_code: 0,
            name: Some("orders".into()),
            topic_id: [0u8; 16],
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
            topic_authorized_operations: MetadataResponse::AUTHORIZED_OPERATIONS_OMITTED,
        }],
        cluster_authorized_operations: MetadataResponse::AUTHORIZED_OPERATIONS_OMITTED,
        error_code: 0,
    };
    let mut buf = BytesMut::new();
    encode_metadata_response(&mut buf, 7, &resp).unwrap();
    let mut cur = &buf[..];
    let decoded = decode_metadata_response(&mut cur, 7).unwrap();
    assert!(cur.is_empty(), "{} bytes left over", cur.len());
    assert_eq!(decoded, resp);
    assert_eq!(decoded.topics[0].partitions[0].leader_epoch, 3);
    assert_eq!(
        decoded.topics[0].topic_authorized_operations,
        MetadataResponse::AUTHORIZED_OPERATIONS_OMITTED
    );
    assert!(
        !MetadataResponse::has_reliable_leader_epochs(7),
        "v7 leader epochs are on the wire but must not be retained by the client"
    );
}
#[test]
fn metadata_request_allow_auto_topic_creation_matches_java() {
    // Kafka 4.0.0 MetadataRequest.json AllowAutoTopicCreation is versions 4+ (BOOL
    // after Topics; JSON default true). Encode omits the field below v4 (Java
    // Builder.build rejects false below v4). Decode previously filled false.
    check_metadata_allow_auto_topic_creation(1, true);
    check_metadata_allow_auto_topic_creation(3, true);
    check_metadata_allow_auto_topic_creation(4, true);
    check_metadata_allow_auto_topic_creation(4, false);
    check_metadata_allow_auto_topic_creation(8, true);
    check_metadata_allow_auto_topic_creation(13, true);
    check_metadata_allow_auto_topic_creation(13, false);

    let mut v3 = BytesMut::new();
    encode_metadata_request(&mut v3, 3, None, true).unwrap();
    let mut v4_true = BytesMut::new();
    encode_metadata_request(&mut v4_true, 4, None, true).unwrap();
    assert_ne!(
        &v3[..],
        &v4_true[..],
        "v4 writes AllowAutoTopicCreation after Topics"
    );
    let mut v4_false = BytesMut::new();
    encode_metadata_request(&mut v4_false, 4, None, false).unwrap();
    assert_ne!(
        &v4_true[..],
        &v4_false[..],
        "v4 AllowAutoTopicCreation is not always the JSON default true"
    );
    let mut v1 = BytesMut::new();
    encode_metadata_request(&mut v1, 1, None, true).unwrap();
    assert_eq!(
        &v1[..],
        &v3[..],
        "v1 and v3 both omit AllowAutoTopicCreation"
    );
}
#[test]
fn metadata_request_all_topics_matches_java() {
    // Java 4.0 MetadataRequest.Builder.allTopics: Topics null,
    // AllowAutoTopicCreation true (JSON default so v2 and older round-trip).
    let (topics, allow) = MetadataRequest::all_topics();
    assert!(topics.is_none());
    assert!(allow);
    assert!(MetadataRequest::is_all_topics(1, topics));
    assert!(MetadataRequest::is_all_topics(13, topics));
    check_metadata_all_topics(1);
    check_metadata_all_topics(3);
    check_metadata_all_topics(4);
    check_metadata_all_topics(9);
    check_metadata_all_topics(13);

    let mut all = BytesMut::new();
    encode_metadata_request(&mut all, 4, None, allow).unwrap();
    let named = ["t".to_string()];
    let mut with_names = BytesMut::new();
    encode_metadata_request(&mut with_names, 4, Some(&named), allow).unwrap();
    assert_ne!(
        &all[..],
        &with_names[..],
        "allTopics null Topics is not an empty or named Topics list"
    );
}
#[test]
fn metadata_request_for_topic_ids_matches_java() {
    // Java 4.0 MetadataRequest.Builder(List<Uuid> topicIds): Topics from the ids
    // (null list is null Topics / all topics) and AllowAutoTopicCreation false.
    let (none, allow) = MetadataRequest::for_topic_ids(None);
    assert!(none.is_none());
    assert!(!allow);
    assert!(MetadataRequest::is_all_topics(1, none.as_deref()));
    assert_ne!(
        MetadataRequest::all_topics().1,
        allow,
        "allTopics AllowAutoTopicCreation is true"
    );
    let (empty, empty_allow) = MetadataRequest::for_topic_ids(Some(&[]));
    assert_eq!(empty.as_deref(), Some(&[][..]));
    assert!(!empty_allow);
    assert!(!MetadataRequest::is_all_topics(1, empty.as_deref()));
    let id = [7u8; 16];
    let (named, named_allow) = MetadataRequest::for_topic_ids(Some(std::slice::from_ref(&id)));
    assert_eq!(named, Some(MetadataRequestTopic::convert_from_ids([id])));
    assert!(!named_allow);
    check_metadata_for_topic_ids(4, None);
    check_metadata_for_topic_ids(13, None);
    check_metadata_for_topic_ids(4, Some(&[]));
    check_metadata_for_topic_ids(13, Some(&[]));
    check_metadata_for_topic_ids(12, Some(std::slice::from_ref(&id)));
    check_metadata_for_topic_ids(13, Some(std::slice::from_ref(&id)));
}
fn check_metadata_for_topic_ids(version: i16, ids: Option<&[[u8; 16]]>) {
    let (topics, allow) = MetadataRequest::for_topic_ids(ids);
    assert!(!allow);
    let mut buf = BytesMut::new();
    encode_metadata_request_topics(&mut buf, version, topics.as_deref(), allow, false).unwrap();
    let mut cur = buf.as_ref();
    let (got, allow_got, include_topic, include_cluster) =
        decode_metadata_request_topics(&mut cur, version).unwrap();
    assert_eq!(got, topics);
    assert!(!allow_got);
    assert!(!include_topic);
    assert!(!include_cluster);
    assert!(cur.is_empty(), "{} bytes left over", cur.len());
}
#[test]
fn metadata_request_for_topic_names_matches_java() {
    // Java 4.0 MetadataRequest.Builder(List names, boolean
    // allowAutoTopicCreation): Topics from the names (null list is null Topics /
    // all topics) and AllowAutoTopicCreation from the argument. Builder(List
    // topicIds) with null is this helper with null and false.
    let (none_true, allow_true) = MetadataRequest::for_topic_names(None, true);
    assert!(none_true.is_none());
    assert!(allow_true);
    assert_eq!(allow_true, MetadataRequest::all_topics().1);
    assert!(MetadataRequest::is_all_topics(1, none_true.as_deref()));
    let (none_false, allow_false) = MetadataRequest::for_topic_names(None, false);
    assert!(none_false.is_none());
    assert!(!allow_false);
    assert_eq!(allow_false, MetadataRequest::for_topic_ids(None).1);
    let names = ["t".to_string()];
    let (named, named_allow) = MetadataRequest::for_topic_names(Some(&names), true);
    assert_eq!(named, Some(MetadataRequestTopic::convert_from_names(["t"])));
    assert!(named_allow);
    let (empty, empty_allow) = MetadataRequest::for_topic_names(Some(&[]), false);
    assert_eq!(empty.as_deref(), Some(&[][..]));
    assert!(!empty_allow);
    check_metadata_for_topic_names(1, None, true);
    check_metadata_for_topic_names(13, None, true);
    check_metadata_for_topic_names(4, None, false);
    check_metadata_for_topic_names(13, None, false);
    check_metadata_for_topic_names(1, Some(&names), true);
    check_metadata_for_topic_names(13, Some(&names), true);
    check_metadata_for_topic_names(4, Some(&names), false);
    check_metadata_for_topic_names(13, Some(&names), false);
    check_metadata_for_topic_names(1, Some(&[]), true);
    check_metadata_for_topic_names(13, Some(&[]), true);
    check_metadata_for_topic_names(4, Some(&[]), false);
    check_metadata_for_topic_names(13, Some(&[]), false);
}
#[test]
fn metadata_request_for_topic_names_version_matches_java() {
    // Java 4.0 MetadataRequest.Builder(List names, boolean allowAuto, short
    // allowedVersion): Topics and AllowAutoTopicCreation match Builder(List,
    // boolean); oldest and latest allowed versions are both allowedVersion.
    let names = ["t".to_string()];
    let (none, allow, oldest, latest) = MetadataRequest::for_topic_names_version(None, true, 13);
    assert!(none.is_none());
    assert!(allow);
    assert_eq!(oldest, 13);
    assert_eq!(latest, 13);
    assert_eq!(allow, MetadataRequest::all_topics().1);
    let (named, named_allow, named_oldest, named_latest) =
        MetadataRequest::for_topic_names_version(Some(&names), false, 4);
    assert_eq!(named, Some(MetadataRequestTopic::convert_from_names(["t"])));
    assert!(!named_allow);
    assert_eq!(named_oldest, 4);
    assert_eq!(named_latest, 4);
    assert_eq!(
        MetadataRequest::for_topic_names_version(None, false, 1),
        (None, false, 1, 1)
    );
    let (from_names, from_allow) = MetadataRequest::for_topic_names(Some(&names), false);
    assert_eq!(named, from_names);
    assert_eq!(named_allow, from_allow);
    check_metadata_for_topic_names_version(1, None, true, 13);
    check_metadata_for_topic_names_version(13, None, true, 13);
    check_metadata_for_topic_names_version(4, None, false, 4);
    check_metadata_for_topic_names_version(13, None, false, 4);
    check_metadata_for_topic_names_version(1, Some(&names), true, 13);
    check_metadata_for_topic_names_version(13, Some(&names), true, 13);
    check_metadata_for_topic_names_version(4, Some(&names), false, 4);
    check_metadata_for_topic_names_version(13, Some(&names), false, 4);
    check_metadata_for_topic_names_version(1, Some(&[]), true, 1);
    check_metadata_for_topic_names_version(13, Some(&[]), true, 1);
    check_metadata_for_topic_names_version(4, Some(&[]), false, 12);
    check_metadata_for_topic_names_version(13, Some(&[]), false, 12);
}
#[test]
fn metadata_request_for_topic_names_range_matches_java() {
    // Java 4.0 MetadataRequest.Builder(List names, boolean allowAuto, short
    // minVersion, short maxVersion): Topics and AllowAutoTopicCreation match
    // Builder(List, boolean); oldest is minVersion and latest is maxVersion. The
    // three-argument Builder is this helper with min=max.
    let names = ["t".to_string()];
    let (none, allow, oldest, latest) = MetadataRequest::for_topic_names_range(None, true, 1, 13);
    assert!(none.is_none());
    assert!(allow);
    assert_eq!(oldest, 1);
    assert_eq!(latest, 13);
    assert_eq!(allow, MetadataRequest::all_topics().1);
    let (named, named_allow, named_oldest, named_latest) =
        MetadataRequest::for_topic_names_range(Some(&names), false, 4, 13);
    assert_eq!(named, Some(MetadataRequestTopic::convert_from_names(["t"])));
    assert!(!named_allow);
    assert_eq!(named_oldest, 4);
    assert_eq!(named_latest, 13);
    assert_eq!(
        MetadataRequest::for_topic_names_version(Some(&names), false, 4),
        MetadataRequest::for_topic_names_range(Some(&names), false, 4, 4)
    );
    assert_eq!(
        MetadataRequest::for_topic_names_range(None, false, 13, 1),
        (None, false, 13, 1)
    );
    check_metadata_for_topic_names_range(1, None, true, 1, 13);
    check_metadata_for_topic_names_range(13, None, true, 1, 13);
    check_metadata_for_topic_names_range(4, None, false, 4, 13);
    check_metadata_for_topic_names_range(13, None, false, 4, 13);
    check_metadata_for_topic_names_range(1, Some(&names), true, 1, 13);
    check_metadata_for_topic_names_range(13, Some(&names), true, 1, 13);
    check_metadata_for_topic_names_range(4, Some(&names), false, 4, 13);
    check_metadata_for_topic_names_range(13, Some(&names), false, 4, 13);
    check_metadata_for_topic_names_range(1, Some(&[]), true, 1, 1);
    check_metadata_for_topic_names_range(13, Some(&[]), true, 1, 1);
    check_metadata_for_topic_names_range(4, Some(&[]), false, 4, 12);
    check_metadata_for_topic_names_range(13, Some(&[]), false, 4, 12);
}
#[test]
fn metadata_request_build_matches_java() {
    // Java 4.0 MetadataRequest.Builder.build: versions older than 1 are
    // UnsupportedVersionException; allowAutoTopicCreation false below v4 is
    // UnsupportedVersionException; a null Name or non-zero TopicId below v12 is
    // UnsupportedVersionException. Null Topics skips the Name / TopicId walk.
    let named = [MetadataRequestTopic::by_name("t")];
    MetadataRequest::build(1, Some(&named), true).unwrap();
    MetadataRequest::build(1, None, true).unwrap();
    MetadataRequest::build(4, Some(&named), false).unwrap();
    let v0 = MetadataRequest::build(0, Some(&named), true).unwrap_err();
    assert!(
        matches!(v0, Error::Unsupported(_)),
        "v0 is Java UnsupportedVersionException, got {v0}"
    );
    assert!(v0.to_string().contains("older than 1"), "got {v0}");
    let auto = MetadataRequest::build(3, Some(&named), false).unwrap_err();
    assert!(
        matches!(auto, Error::Unsupported(_)),
        "allowAuto false below v4 is Java UnsupportedVersionException, got {auto}"
    );
    assert!(
        auto.to_string().contains("allowAutoTopicCreation"),
        "got {auto}"
    );
    let id = [MetadataRequestTopic::by_id([1; 16])];
    let null_name = MetadataRequest::build(11, Some(&id), true).unwrap_err();
    assert!(
        matches!(null_name, Error::Unsupported(_)),
        "null Name below v12 is Java UnsupportedVersionException, got {null_name}"
    );
    assert!(
        null_name.to_string().contains("null topic names"),
        "got {null_name}"
    );
    let named_with_id = [MetadataRequestTopic {
        name: Some("t".into()),
        topic_id: [1; 16],
    }];
    let nonzero = MetadataRequest::build(11, Some(&named_with_id), true).unwrap_err();
    assert!(
        matches!(nonzero, Error::Unsupported(_)),
        "non-zero TopicId below v12 is Java UnsupportedVersionException, got {nonzero}"
    );
    assert!(
        nonzero.to_string().contains("non-zero topic IDs"),
        "got {nonzero}"
    );
    MetadataRequest::build(12, Some(&id), true).unwrap();
    MetadataRequest::build(12, Some(&named_with_id), false).unwrap();
    check_metadata_build(1, Some(&named), true);
    check_metadata_build(1, None, true);
    check_metadata_build(1, Some(&[]), true);
    check_metadata_build(4, Some(&named), false);
    check_metadata_build(12, Some(&id), true);
    check_metadata_build(13, Some(&named), true);
}
fn check_metadata_build(version: i16, topics: Option<&[MetadataRequestTopic]>, allow_auto: bool) {
    MetadataRequest::build(version, topics, allow_auto).unwrap();
    let mut buf = BytesMut::new();
    encode_metadata_request_topics(&mut buf, version, topics, allow_auto, false).unwrap();
    let mut cur = buf.as_ref();
    let (got, allow_got, include_topic, include_cluster) =
        decode_metadata_request_topics(&mut cur, version).unwrap();
    assert_eq!(got.as_deref(), topics);
    assert_eq!(allow_got, allow_auto);
    assert!(!include_topic);
    assert!(!include_cluster);
    assert!(cur.is_empty(), "{} bytes left over", cur.len());
}
fn check_metadata_for_topic_names(version: i16, names: Option<&[String]>, allow_auto: bool) {
    let (topics, allow) = MetadataRequest::for_topic_names(names, allow_auto);
    assert_eq!(allow, allow_auto);
    let mut buf = BytesMut::new();
    encode_metadata_request_topics(&mut buf, version, topics.as_deref(), allow, false).unwrap();
    let mut cur = buf.as_ref();
    let (got, allow_got, include_topic, include_cluster) =
        decode_metadata_request_topics(&mut cur, version).unwrap();
    assert_eq!(got, topics);
    assert_eq!(allow_got, allow_auto);
    assert!(!include_topic);
    assert!(!include_cluster);
    assert!(cur.is_empty(), "{} bytes left over", cur.len());
}
fn check_metadata_for_topic_names_version(
    version: i16,
    names: Option<&[String]>,
    allow_auto: bool,
    allowed_version: i16,
) {
    let (topics, allow, oldest, latest) =
        MetadataRequest::for_topic_names_version(names, allow_auto, allowed_version);
    assert_eq!(allow, allow_auto);
    assert_eq!(oldest, allowed_version);
    assert_eq!(latest, allowed_version);
    let mut buf = BytesMut::new();
    encode_metadata_request_topics(&mut buf, version, topics.as_deref(), allow, false).unwrap();
    let mut cur = buf.as_ref();
    let (got, allow_got, include_topic, include_cluster) =
        decode_metadata_request_topics(&mut cur, version).unwrap();
    assert_eq!(got, topics);
    assert_eq!(allow_got, allow_auto);
    assert!(!include_topic);
    assert!(!include_cluster);
    assert!(cur.is_empty(), "{} bytes left over", cur.len());
}
fn check_metadata_for_topic_names_range(
    version: i16,
    names: Option<&[String]>,
    allow_auto: bool,
    min_version: i16,
    max_version: i16,
) {
    let (topics, allow, oldest, latest) =
        MetadataRequest::for_topic_names_range(names, allow_auto, min_version, max_version);
    assert_eq!(allow, allow_auto);
    assert_eq!(oldest, min_version);
    assert_eq!(latest, max_version);
    let mut buf = BytesMut::new();
    encode_metadata_request_topics(&mut buf, version, topics.as_deref(), allow, false).unwrap();
    let mut cur = buf.as_ref();
    let (got, allow_got, include_topic, include_cluster) =
        decode_metadata_request_topics(&mut cur, version).unwrap();
    assert_eq!(got, topics);
    assert_eq!(allow_got, allow_auto);
    assert!(!include_topic);
    assert!(!include_cluster);
    assert!(cur.is_empty(), "{} bytes left over", cur.len());
}
fn check_metadata_all_topics(version: i16) {
    let (topics, allow) = MetadataRequest::all_topics();
    assert!(topics.is_none());
    let mut buf = BytesMut::new();
    encode_metadata_request(&mut buf, version, None, allow).unwrap();
    let mut cur = buf.as_ref();
    let (got, allow_got, include_topic, include_cluster) =
        decode_metadata_request_topics(&mut cur, version).unwrap();
    assert!(got.is_none());
    assert!(allow_got);
    assert!(!include_topic);
    assert!(!include_cluster);
    assert!(cur.is_empty(), "{} bytes left over", cur.len());
}
fn check_metadata_allow_auto_topic_creation(version: i16, allow_auto: bool) {
    let mut buf = BytesMut::new();
    encode_metadata_request(&mut buf, version, None, allow_auto).unwrap();
    let mut cur = buf.as_ref();
    let (topics, allow, include_topic, include_cluster) =
        decode_metadata_request_topics(&mut cur, version).unwrap();
    assert!(topics.is_none(), "all-topics is a null Topics array");
    let expected = if version >= 4 { allow_auto } else { true };
    assert_eq!(allow, expected);
    assert!(!include_topic);
    assert!(!include_cluster);
    assert!(cur.is_empty(), "{} bytes left over", cur.len());
}
#[test]
fn metadata_request_roundtrips_topics_and_allow_auto() {
    let topics = ["orders".to_string(), "payments".to_string()];
    let mut buf = BytesMut::new();
    encode_metadata_request(&mut buf, 12, Some(&topics), true).unwrap();
    let (got, allow, include_topic, include_cluster) =
        decode_metadata_request(&mut &buf[..], 12).unwrap();
    assert_eq!(got.as_deref(), Some(topics.as_slice()));
    assert!(allow);
    assert!(
        !include_topic,
        "encode_metadata_request must leave IncludeTopicAuthorizedOperations unset"
    );
    assert!(
        !include_cluster,
        "encode_metadata_request must leave IncludeClusterAuthorizedOperations unset"
    );

    let mut all = BytesMut::new();
    encode_metadata_request(&mut all, 12, None, false).unwrap();
    let (got, allow, include_topic, include_cluster) =
        decode_metadata_request(&mut &all[..], 12).unwrap();
    assert!(got.is_none());
    assert!(!allow);
    assert!(!include_topic);
    assert!(!include_cluster);

    let mut with = BytesMut::new();
    encode_metadata_request_with(&mut with, 12, Some(&topics), false, true).unwrap();
    let (got, allow, include_topic, include_cluster) =
        decode_metadata_request(&mut &with[..], 12).unwrap();
    assert_eq!(got.as_deref(), Some(topics.as_slice()));
    assert!(!allow);
    assert!(include_topic);
    assert!(!include_cluster);
    assert_ne!(
        &buf[..],
        &with[..],
        "IncludeTopicAuthorizedOperations true must not match the default request"
    );
}
#[test]
fn metadata_request_names_match_the_owned_topic_encoder() {
    let names = ["orders".to_string(), "payments".to_string()];
    let owned = MetadataRequestTopic::convert_from_names(names.iter().cloned());
    let borrowed = ["orders", "payments"];
    for version in [0_i16, 1, 3, 4, 8, 9, 10, 11, 12, 13] {
        let allow = version < 4;
        let mut direct = BytesMut::new();
        let mut via_names = BytesMut::new();
        let mut via_topics = BytesMut::new();
        encode_metadata_request(&mut direct, version, Some(&names), allow).unwrap();
        encode_metadata_request_names(&mut via_names, version, Some(&borrowed), allow).unwrap();
        if version == 0 {
            assert_eq!(direct, via_names, "version {version}");
            continue;
        }
        encode_metadata_request_topics(&mut via_topics, version, Some(&owned), allow, false)
            .unwrap();
        assert_eq!(direct, via_topics, "version {version}");
        assert_eq!(via_names, via_topics, "version {version}");
    }
    let mut all_direct = BytesMut::new();
    let mut all_names = BytesMut::new();
    let mut all_topics = BytesMut::new();
    encode_metadata_request(&mut all_direct, 9, None, true).unwrap();
    encode_metadata_request_names(&mut all_names, 9, None, true).unwrap();
    encode_metadata_request_topics(&mut all_topics, 9, None, true, false).unwrap();
    assert_eq!(all_direct, all_topics);
    assert_eq!(all_names, all_topics);
    let empty: [String; 0] = [];
    let empty_owned: [MetadataRequestTopic; 0] = [];
    let mut empty_direct = BytesMut::new();
    let mut empty_topics = BytesMut::new();
    encode_metadata_request(&mut empty_direct, 12, Some(&empty), false).unwrap();
    encode_metadata_request_topics(&mut empty_topics, 12, Some(&empty_owned), false, false)
        .unwrap();
    assert_eq!(empty_direct, empty_topics);
    let named_err =
        encode_metadata_request(&mut BytesMut::new(), 3, Some(&names), false).unwrap_err();
    let owned_err =
        encode_metadata_request_topics(&mut BytesMut::new(), 3, Some(&owned), false, false)
            .unwrap_err();
    let borrowed_err =
        encode_metadata_request_names(&mut BytesMut::new(), 3, Some(&borrowed), false).unwrap_err();
    assert_eq!(named_err.to_string(), owned_err.to_string());
    assert_eq!(borrowed_err.to_string(), owned_err.to_string());
    for version in [8_i16, 11, 12] {
        let mut owned_ops = BytesMut::new();
        let mut borrowed_ops = BytesMut::new();
        encode_metadata_request_with(&mut owned_ops, version, Some(&names), false, true).unwrap();
        encode_metadata_request_named(&mut borrowed_ops, version, Some(&borrowed), false, true)
            .unwrap();
        assert_eq!(owned_ops, borrowed_ops, "version {version}");
    }
}
#[test]
fn metadata_request_include_cluster_authorized_operations_matches_java() {
    // Kafka 4.0.0 MetadataRequest.json IncludeClusterAuthorizedOperations is
    // versions 8-10 (BOOL after AllowAutoTopicCreation / before
    // IncludeTopicAuthorizedOperations). Encode previously always wrote false.
    // Decode previously discarded it.
    let empty: [MetadataRequestTopic; 0] = [];
    for version in [8_i16, 9, 10] {
        let mut buf = BytesMut::new();
        encode_metadata_request_topics_with_include_cluster_authorized_operations(
            &mut buf,
            version,
            Some(&empty),
            true,
            false,
            true,
        )
        .unwrap();
        let mut cur = buf.as_ref();
        let (got, allow, include_topic, include_cluster) =
            decode_metadata_request_topics(&mut cur, version).unwrap();
        assert_eq!(got, Some(Vec::new()));
        assert!(allow);
        assert!(!include_topic);
        assert!(include_cluster);
        assert!(
            cur.is_empty(),
            "Metadata v{version} IncludeClusterAuthorizedOperations has unread bytes"
        );
    }

    for version in [1_i16, 2, 3, 4, 5, 6, 7, 11, 12, 13] {
        let mut buf = BytesMut::new();
        encode_metadata_request_topics_with_include_cluster_authorized_operations(
            &mut buf,
            version,
            Some(&empty),
            true,
            false,
            true,
        )
        .unwrap();
        let mut cur = buf.as_ref();
        let (.., include_cluster) = decode_metadata_request_topics(&mut cur, version).unwrap();
        assert!(
            !include_cluster,
            "Metadata v{version} omits IncludeClusterAuthorizedOperations even when true"
        );
        assert!(
            cur.is_empty(),
            "Metadata v{version} IncludeClusterAuthorizedOperations has unread bytes"
        );
        let mut omit = BytesMut::new();
        encode_metadata_request_topics(&mut omit, version, Some(&empty), true, false).unwrap();
        assert_eq!(
            &buf[..],
            &omit[..],
            "Metadata v{version} encode omits IncludeClusterAuthorizedOperations even when true"
        );
    }

    let mut with = BytesMut::new();
    encode_metadata_request_topics_with_include_cluster_authorized_operations(
        &mut with,
        8,
        Some(&empty),
        true,
        false,
        true,
    )
    .unwrap();
    let mut none = BytesMut::new();
    encode_metadata_request_topics(&mut none, 8, Some(&empty), true, false).unwrap();
    assert_ne!(
        &with[..],
        &none[..],
        "v8 IncludeClusterAuthorizedOperations is not always false"
    );
    assert_eq!(
        with.get(5..6),
        Some([1].as_slice()),
        "v8 classic IncludeClusterAuthorizedOperations follows empty Topics and AllowAutoTopicCreation"
    );
    assert_eq!(
        none.get(5..6),
        Some([0].as_slice()),
        "encode_metadata_request_topics still writes false IncludeClusterAuthorizedOperations"
    );

    let mut v7_with = BytesMut::new();
    encode_metadata_request_topics_with_include_cluster_authorized_operations(
        &mut v7_with,
        7,
        Some(&empty),
        true,
        false,
        true,
    )
    .unwrap();
    assert_ne!(
        &v7_with[..],
        &with[..],
        "v8 adds IncludeClusterAuthorizedOperations after AllowAutoTopicCreation"
    );

    let mut v9_with = BytesMut::new();
    encode_metadata_request_topics_with_include_cluster_authorized_operations(
        &mut v9_with,
        9,
        Some(&empty),
        true,
        false,
        true,
    )
    .unwrap();
    assert_ne!(
        &with[..],
        &v9_with[..],
        "v9 adds compact arrays/strings and tagged fields"
    );
    let mut v10_with = BytesMut::new();
    encode_metadata_request_topics_with_include_cluster_authorized_operations(
        &mut v10_with,
        10,
        Some(&empty),
        true,
        false,
        true,
    )
    .unwrap();
    assert_eq!(
        &v9_with[..],
        &v10_with[..],
        "empty-Topics IncludeClusterAuthorizedOperations bodies: v9 == v10"
    );
    let mut v11_with = BytesMut::new();
    encode_metadata_request_topics_with_include_cluster_authorized_operations(
        &mut v11_with,
        11,
        Some(&empty),
        true,
        false,
        true,
    )
    .unwrap();
    assert_ne!(
        &v10_with[..],
        &v11_with[..],
        "v11 drops IncludeClusterAuthorizedOperations"
    );
}
#[test]
fn metadata_v12_topic_id_request_is_compact() {
    // Compact Topics[1] { TopicId "t" padded, Name null, tagged }
    // + AllowAutoTopicCreation false + IncludeTopicAuthorizedOperations
    // false + tagged. v12 is not in 8..=10, so no cluster-auth byte.
    const V12_ID: &[u8] = &[
        0x02, 0x74, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00,
        0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00,
    ];
    let mut id = [0u8; 16];
    id[0] = b't';
    let topics = [MetadataRequestTopic::by_id(id)];
    let mut buf = BytesMut::new();
    encode_metadata_request_topics(&mut buf, 12, Some(&topics), false, false).unwrap();
    assert_eq!(&buf[..], V12_ID);
    let mut cur = &buf[..];
    let (got, allow, include_topic, include_cluster) =
        decode_metadata_request_topics(&mut cur, 12).unwrap();
    assert!(cur.is_empty(), "{} bytes left over", cur.len());
    let got = got.expect("Topics array");
    assert_eq!(got.as_slice(), topics.as_slice());
    assert!(!allow);
    assert!(!include_topic);
    assert!(!include_cluster);
    let mut cur = &buf[..];
    let (names_only, ..) = decode_metadata_request(&mut cur, 12).unwrap();
    assert!(cur.is_empty(), "{} bytes left over", cur.len());
    assert_eq!(
        names_only.as_deref(),
        Some(&[][..]),
        "name-only decode skips null-Name TopicId describes"
    );
}
#[test]
fn metadata_builder_matches_java() {
    let names = ["t".to_string()];
    let err = MetadataRequest::build(0, None, true).unwrap_err();
    assert!(
        matches!(err, Error::Unsupported(_)),
        "v0 is Java UnsupportedVersionException, got {err}"
    );
    assert!(err.to_string().contains("older than 1"), "got {err}");
    encode_metadata_request(&mut BytesMut::new(), 0, Some(&names), true).unwrap();
    metadata_v0_names_acceptable(Some(&names), true).unwrap();
    metadata_v0_names_acceptable(None, true).unwrap();
    let denied = metadata_v0_names_acceptable(Some(&names), false).unwrap_err();
    let encoded =
        encode_metadata_request(&mut BytesMut::new(), 0, Some(&names), false).unwrap_err();
    assert_eq!(denied.to_string(), encoded.to_string());
    let too_long = ["x".repeat(usize::try_from(i16::MAX).unwrap() + 1)];
    let denied = metadata_v0_names_acceptable(Some(&too_long), true).unwrap_err();
    let encoded =
        encode_metadata_request(&mut BytesMut::new(), 0, Some(&too_long), true).unwrap_err();
    assert_eq!(denied.to_string(), encoded.to_string());
    encode_metadata_request(&mut BytesMut::new(), 3, Some(&names), true).unwrap();
    let err = encode_metadata_request(&mut BytesMut::new(), 3, Some(&names), false).unwrap_err();
    assert!(
        matches!(err, Error::Unsupported(_)),
        "allowAutoTopicCreation false below v4 is Java UnsupportedVersionException, got {err}"
    );
    assert!(
        err.to_string().contains("allowAutoTopicCreation"),
        "got {err}"
    );
    encode_metadata_request(&mut BytesMut::new(), 4, Some(&names), false).unwrap();

    let mut id = [0u8; 16];
    id[0] = 1;
    let by_id = [MetadataRequestTopic::by_id(id)];
    let err = encode_metadata_request_topics(&mut BytesMut::new(), 11, Some(&by_id), false, false)
        .unwrap_err();
    assert!(
        matches!(err, Error::Unsupported(_)),
        "null Name below v12 is Java UnsupportedVersionException, got {err}"
    );
    assert!(err.to_string().contains("null topic names"), "got {err}");
    encode_metadata_request_topics(&mut BytesMut::new(), 12, Some(&by_id), false, false).unwrap();
    assert_eq!(
        MetadataRequestTopic::convert_from_names(["t"]),
        vec![MetadataRequestTopic::by_name("t")]
    );
    assert_eq!(
        MetadataRequestTopic::convert_from_ids([id]),
        vec![MetadataRequestTopic::by_id(id)]
    );
    assert!(MetadataRequest::is_all_topics(12, None));
    assert!(MetadataRequest::is_all_topics(0, Some(&[])));
    assert!(!MetadataRequest::is_all_topics(1, Some(&[])));
    let named = [MetadataRequestTopic::by_name("t")];
    assert!(!MetadataRequest::is_all_topics(12, Some(&named)));
    assert!(MetadataRequest::topic_ids(12, None).is_empty());
    assert!(MetadataRequest::topic_ids(0, Some(&[])).is_empty());
    assert!(MetadataRequest::topic_ids(9, Some(&named)).is_empty());
    assert_eq!(
        MetadataRequest::topic_ids(10, Some(&named)),
        vec![[0u8; 16]]
    );
    assert_eq!(MetadataRequest::topic_ids(12, Some(&by_id)), vec![id]);
    assert_eq!(MetadataRequest::topics(12, None), None);
    assert_eq!(MetadataRequest::topics(0, Some(&[])), None);
    assert_eq!(MetadataRequest::topics(1, Some(&[])), Some(Vec::new()));
    assert_eq!(
        MetadataRequest::topics(12, Some(&named)),
        Some(vec![Some("t")])
    );
    assert_eq!(MetadataRequest::topics(12, Some(&by_id)), Some(vec![None]));
    let named_err =
        MetadataRequestTopic::by_name("t").error_result(crate::error::UNKNOWN_TOPIC_OR_PARTITION);
    assert_eq!(
        named_err,
        TopicMetadata::error(crate::error::UNKNOWN_TOPIC_OR_PARTITION, Some("t"), [0; 16])
    );
    assert!(!named_err.is_internal);
    assert!(named_err.partitions.is_empty());
    assert_eq!(
        named_err.topic_authorized_operations,
        MetadataResponse::AUTHORIZED_OPERATIONS_OMITTED
    );
    let id_err =
        MetadataRequestTopic::by_id(id).error_result(crate::error::UNKNOWN_TOPIC_OR_PARTITION);
    assert_eq!(
        id_err,
        TopicMetadata::error(crate::error::UNKNOWN_TOPIC_OR_PARTITION, None, id)
    );
    assert_eq!(id_err.name.as_deref(), Some(""));
    let resp = MetadataResponse {
        throttle_time_ms: 0,
        brokers: Vec::new(),
        cluster_id: None,
        controller_id: MetadataResponse::NO_CONTROLLER_ID,
        topics: vec![named_err, id_err],
        cluster_authorized_operations: MetadataResponse::AUTHORIZED_OPERATIONS_OMITTED,
        error_code: crate::error::UNKNOWN_TOPIC_OR_PARTITION,
    };
    let mut buf = BytesMut::new();
    encode_metadata_response(&mut buf, 13, &resp).unwrap();
    let mut cur = buf.as_ref();
    let decoded = decode_metadata_response(&mut cur, 13).unwrap();
    assert!(cur.is_empty(), "{} bytes left over", cur.len());
    assert_eq!(decoded, resp);
    let named_id = [MetadataRequestTopic {
        name: Some("t".into()),
        topic_id: id,
    }];
    let err =
        encode_metadata_request_topics(&mut BytesMut::new(), 11, Some(&named_id), true, false)
            .unwrap_err();
    assert!(err.to_string().contains("non-zero topic IDs"), "got {err}");
}
#[test]
fn metadata_request_error_response_matches_java() {
    // Java MetadataRequest.getErrorResponse: null Topics is empty
    // Topics (not all-topics). Each topic is error_result (null Name
    // becomes empty; duplicates are kept). Brokers stay empty.
    // Top-level ErrorCode is the same code. Throttle is the JSON
    // default (0). ClusterAuthorizedOperations stays the JSON default
    // (AUTHORIZED_OPERATIONS_OMITTED). Java new MetadataResponse(data,
    // true) forces hasReliableLeaderEpochs true even below v9.
    let code = crate::error::UNKNOWN_TOPIC_OR_PARTITION;
    let none = MetadataRequest::error_response(None, code);
    assert_eq!(none.error_code, code);
    assert_eq!(none.throttle_time_ms, 0);
    assert_eq!(
        none.cluster_authorized_operations(),
        MetadataResponse::AUTHORIZED_OPERATIONS_OMITTED
    );
    assert!(none.brokers.is_empty());
    assert!(none.cluster_id.is_none());
    assert_eq!(none.controller_id, MetadataResponse::NO_CONTROLLER_ID);
    assert!(none.topics.is_empty());

    let empty_list = MetadataRequest::error_response(Some(&[]), code);
    assert_eq!(empty_list, none);

    let mut id = [0u8; 16];
    id[0] = 1;
    let named = MetadataRequestTopic::by_name("orders");
    let by_id = MetadataRequestTopic::by_id(id);
    let dup = MetadataRequestTopic::by_name("orders");
    let topics = [named.clone(), by_id.clone(), dup];
    let grouped = MetadataRequest::error_response(Some(topics.as_slice()), code);
    assert_eq!(grouped.error_code, code);
    assert!(grouped.brokers.is_empty());
    assert_eq!(grouped.topics.len(), 3);
    assert_eq!(grouped.topics[0], named.error_result(code));
    assert_eq!(grouped.topics[1].name.as_deref(), Some(""));
    assert_eq!(grouped.topics[1].topic_id, id);
    assert_eq!(grouped.topics[2].name.as_deref(), Some("orders"));
    check_metadata_error_response(1, Some(std::slice::from_ref(&named)));
    check_metadata_error_response(1, None);
    check_metadata_error_response(9, Some(std::slice::from_ref(&named)));
    check_metadata_error_response(9, Some(&[]));
    check_metadata_error_response(13, Some(topics.as_slice()));
    check_metadata_error_response(13, None);
}
#[test]
fn metadata_response_cluster_authorized_operations_matches_java() {
    // Kafka 4.0.0 MetadataResponse.json ClusterAuthorizedOperations is versions
    // 8-10 (INT32 after Topics / before ErrorCode; default
    // AUTHORIZED_OPERATIONS_OMITTED / i32::MIN). Encode previously always wrote
    // AUTHORIZED_OPERATIONS_OMITTED. Decode previously discarded it.
    fn empty(ops: i32) -> MetadataResponse {
        MetadataResponse {
            throttle_time_ms: 0,
            brokers: Vec::new(),
            cluster_id: None,
            controller_id: MetadataResponse::NO_CONTROLLER_ID,
            topics: Vec::new(),
            cluster_authorized_operations: ops,
            error_code: 0,
        }
    }
    let with = empty(1);
    let omitted = empty(MetadataResponse::AUTHORIZED_OPERATIONS_OMITTED);
    assert_eq!(with.cluster_authorized_operations(), 1);
    assert_eq!(
        omitted.cluster_authorized_operations(),
        MetadataResponse::AUTHORIZED_OPERATIONS_OMITTED
    );
    assert_eq!(
        MetadataRequest::error_response(None, 0).cluster_authorized_operations(),
        MetadataResponse::AUTHORIZED_OPERATIONS_OMITTED,
        "Java MetadataRequest.getErrorResponse does not set ClusterAuthorizedOperations"
    );

    for version in [8_i16, 9, 10] {
        let mut buf = BytesMut::new();
        encode_metadata_response(&mut buf, version, &with).unwrap();
        let mut cur = buf.as_ref();
        let decoded = decode_metadata_response(&mut cur, version).unwrap();
        assert_eq!(decoded.cluster_authorized_operations(), 1);
        assert_eq!(decoded, with);
        assert!(
            cur.is_empty(),
            "Metadata v{version} ClusterAuthorizedOperations has unread bytes"
        );
    }

    for version in [1_i16, 2, 3, 4, 5, 6, 7, 11, 12, 13] {
        let mut buf = BytesMut::new();
        encode_metadata_response(&mut buf, version, &with).unwrap();
        let mut cur = buf.as_ref();
        let decoded = decode_metadata_response(&mut cur, version).unwrap();
        assert_eq!(decoded, omitted);
        assert_eq!(
            decoded.cluster_authorized_operations(),
            MetadataResponse::AUTHORIZED_OPERATIONS_OMITTED,
            "Metadata v{version} omits ClusterAuthorizedOperations even when the body is non-default"
        );
        assert!(
            cur.is_empty(),
            "Metadata v{version} ClusterAuthorizedOperations has unread bytes"
        );
        let mut omit_buf = BytesMut::new();
        encode_metadata_response(&mut omit_buf, version, &omitted).unwrap();
        assert_eq!(
            &buf[..],
            &omit_buf[..],
            "Metadata v{version} encode omits ClusterAuthorizedOperations even when the body is non-default"
        );
    }

    let mut v8_with = BytesMut::new();
    encode_metadata_response(&mut v8_with, 8, &with).unwrap();
    let mut v8_omit = BytesMut::new();
    encode_metadata_response(&mut v8_omit, 8, &omitted).unwrap();
    assert_ne!(
        &v8_with[..],
        &v8_omit[..],
        "v8 ClusterAuthorizedOperations is not always the JSON default AUTHORIZED_OPERATIONS_OMITTED"
    );
    assert_eq!(
        v8_with.get(18..22),
        Some([0, 0, 0, 1].as_slice()),
        "v8 classic ClusterAuthorizedOperations follows empty Topics"
    );
    assert_eq!(
        v8_omit.get(18..22),
        Some([0x80, 0, 0, 0].as_slice()),
        "v8 classic ClusterAuthorizedOperations JSON default is AUTHORIZED_OPERATIONS_OMITTED"
    );

    let mut v7_with = BytesMut::new();
    encode_metadata_response(&mut v7_with, 7, &with).unwrap();
    assert_ne!(
        &v7_with[..],
        &v8_with[..],
        "v8 adds ClusterAuthorizedOperations after Topics"
    );

    let mut v9_with = BytesMut::new();
    encode_metadata_response(&mut v9_with, 9, &with).unwrap();
    assert_ne!(
        &v8_with[..],
        &v9_with[..],
        "v9 adds compact arrays/strings and tagged fields"
    );
    let mut v10_with = BytesMut::new();
    encode_metadata_response(&mut v10_with, 10, &with).unwrap();
    assert_eq!(
        &v9_with[..],
        &v10_with[..],
        "empty-Topics ClusterAuthorizedOperations bodies: v9 == v10"
    );
    let mut v11_with = BytesMut::new();
    encode_metadata_response(&mut v11_with, 11, &with).unwrap();
    assert_ne!(
        &v10_with[..],
        &v11_with[..],
        "v11 drops ClusterAuthorizedOperations"
    );
}
fn check_metadata_error_response(version: i16, topics: Option<&[MetadataRequestTopic]>) {
    let resp = MetadataRequest::error_response(topics, crate::error::UNKNOWN_TOPIC_OR_PARTITION);
    let mut buf = BytesMut::new();
    encode_metadata_response(&mut buf, version, &resp).unwrap();
    let mut cur = buf.as_ref();
    let decoded = decode_metadata_response(&mut cur, version).unwrap();
    assert!(cur.is_empty(), "{} bytes left over", cur.len());
    assert_eq!(decoded.topics, resp.topics);
    assert!(decoded.brokers.is_empty());
    assert_eq!(decoded.controller_id, MetadataResponse::NO_CONTROLLER_ID);
    assert_eq!(
        decoded.cluster_authorized_operations(),
        MetadataResponse::AUTHORIZED_OPERATIONS_OMITTED
    );
    if version >= 13 {
        assert_eq!(decoded.error_code, resp.error_code);
    } else {
        assert_eq!(decoded.error_code, 0);
    }
}
