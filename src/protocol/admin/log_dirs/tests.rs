use super::*;
use crate::protocol::admin::consumer_groups::{
    ConsumerGroupAssignment, ConsumerGroupMember, ConsumerGroupTopicPartitions,
    DescribedConsumerGroup, AUTHORIZED_OPERATIONS_OMITTED,
};
use crate::protocol::admin::groups::{DescribedGroup, DescribedGroupMember};
use std::collections::HashMap;

#[test]
fn describe_log_dirs_response_error_counts_matches_java() {
    let empty = DescribeLogDirsResponse::new(0, vec![]);
    assert_eq!(empty.error_counts(), HashMap::from([(0, 1)]));
    let counts = DescribeLogDirsResponse::new(
        0,
        vec![
            DescribeLogDirsResult::new(
                0,
                "/ok",
                vec![],
                DescribeLogDirsResponse::UNKNOWN_VOLUME_BYTES,
                DescribeLogDirsResponse::UNKNOWN_VOLUME_BYTES,
            ),
            DescribeLogDirsResult::new(
                crate::error::KAFKA_STORAGE_ERROR,
                "/bad",
                vec![],
                DescribeLogDirsResponse::UNKNOWN_VOLUME_BYTES,
                DescribeLogDirsResponse::UNKNOWN_VOLUME_BYTES,
            ),
            DescribeLogDirsResult::new(
                0,
                "/ok2",
                vec![],
                DescribeLogDirsResponse::UNKNOWN_VOLUME_BYTES,
                DescribeLogDirsResponse::UNKNOWN_VOLUME_BYTES,
            ),
        ],
    )
    .error_counts();
    assert_eq!(
        counts,
        HashMap::from([(0, 3), (crate::error::KAFKA_STORAGE_ERROR, 1),])
    );
}

#[test]
fn alter_replica_log_dirs_response_error_counts_matches_java() {
    assert!(AlterReplicaLogDirsResponse::new(vec![])
        .error_counts()
        .is_empty());
    let counts = AlterReplicaLogDirsResponse::new(vec![
        AlterReplicaLogDirsResponseTopic::new(
            "ok",
            vec![
                AlterReplicaLogDirsResponsePartition::new(0, 0),
                AlterReplicaLogDirsResponsePartition::new(1, crate::error::LOG_DIR_NOT_FOUND),
            ],
        ),
        AlterReplicaLogDirsResponseTopic::new(
            "bad",
            vec![AlterReplicaLogDirsResponsePartition::new(
                0,
                crate::error::KAFKA_STORAGE_ERROR,
            )],
        ),
        AlterReplicaLogDirsResponseTopic::new(
            "ok2",
            vec![AlterReplicaLogDirsResponsePartition::new(0, 0)],
        ),
    ])
    .error_counts();
    assert_eq!(
        counts,
        HashMap::from([
            (0, 2),
            (crate::error::LOG_DIR_NOT_FOUND, 1),
            (crate::error::KAFKA_STORAGE_ERROR, 1),
        ])
    );
}

#[test]
fn member_and_log_dir_getters_match_java() {
    let assigned = ConsumerGroupTopicPartitions::new([0; 16], "t", vec![0, 1]);
    assert_eq!(assigned.topic_id(), [0; 16]);
    assert_eq!(assigned.topic_name(), "t");
    assert_eq!(assigned.partitions(), &[0, 1]);
    let assignment = ConsumerGroupAssignment::new(vec![assigned.clone()]);
    assert_eq!(
        assignment.topic_partitions(),
        std::slice::from_ref(&assigned)
    );
    assert_eq!(assignment.to_string(), "(topicPartitions=t-0,t-1)");
    assert_eq!(
        ConsumerGroupAssignment::default().to_string(),
        "(topicPartitions=)"
    );
    assert_eq!(
        ConsumerGroupMember::new("m", 1, "c", "h").to_string(),
        "(memberId=m, groupInstanceId=null, clientId=c, host=h, assignment=(topicPartitions=), targetAssignment=Optional[(topicPartitions=)], memberEpoch=1, upgraded=null)"
    );
    let mut member = ConsumerGroupMember::new("m1", 7, "c", "h");
    member.instance_id = Some("i1".into());
    member.assignment = assignment.clone();
    member.target_assignment = assignment.clone();
    member.member_type = 1;
    assert_eq!(member.member_id(), "m1");
    assert_eq!(member.group_instance_id(), Some("i1"));
    assert_eq!(member.client_id(), "c");
    assert_eq!(member.host(), "h");
    assert_eq!(member.assignment(), &assignment);
    assert_eq!(member.target_assignment(), Some(&assignment));
    assert_eq!(member.member_epoch(), Some(7));
    assert_eq!(member.upgraded(), Some(true));
    assert_eq!(
        member.to_string(),
        "(memberId=m1, groupInstanceId=i1, clientId=c, host=h, assignment=(topicPartitions=t-0,t-1), targetAssignment=Optional[(topicPartitions=t-0,t-1)], memberEpoch=7, upgraded=true)"
    );
    member.member_type = 0;
    assert_eq!(member.upgraded(), Some(false));
    member.member_type = -1;
    assert!(member.upgraded().is_none());
    assert_eq!(
        member.to_string(),
        "(memberId=m1, groupInstanceId=i1, clientId=c, host=h, assignment=(topicPartitions=t-0,t-1), targetAssignment=Optional[(topicPartitions=t-0,t-1)], memberEpoch=7, upgraded=null)"
    );
    let described = DescribedConsumerGroup {
        error_code: 0,
        error_message: None,
        group_id: "g".into(),
        group_state: "Stable".into(),
        group_epoch: 2,
        assignment_epoch: 3,
        assignor_name: "uniform".into(),
        members: vec![member.clone()],
        authorized_operations: AUTHORIZED_OPERATIONS_OMITTED,
    };
    assert_eq!(described.error_code(), 0);
    assert!(described.error_message().is_none());
    assert_eq!(described.group_id(), "g");
    assert_eq!(described.group_state(), "Stable");
    assert_eq!(described.group_epoch(), 2);
    assert_eq!(described.assignment_epoch(), 3);
    assert_eq!(described.assignor_name(), "uniform");
    assert_eq!(described.members(), std::slice::from_ref(&member));
    assert_eq!(
        described.authorized_operations(),
        AUTHORIZED_OPERATIONS_OMITTED
    );
    let mut classic_member = DescribedGroupMember::new("m", "c", "h");
    classic_member.group_instance_id = Some("i1".into());
    classic_member.member_assignment = vec![1, 2, 3];
    assert_eq!(classic_member.member_id(), "m");
    assert_eq!(classic_member.group_instance_id(), Some("i1"));
    assert_eq!(classic_member.client_id(), "c");
    assert_eq!(classic_member.host(), "h");
    assert_eq!(classic_member.assignment(), &[1, 2, 3]);
    assert!(classic_member.target_assignment().is_none());
    assert!(classic_member.member_epoch().is_none());
    assert!(classic_member.upgraded().is_none());
    let mut classic = DescribedGroup::new("g", 0);
    classic.group_state = "Stable".into();
    classic.protocol_type = "consumer".into();
    classic.protocol_data = "range".into();
    classic.members = vec![classic_member.clone()];
    assert_eq!(classic.error_code(), 0);
    assert_eq!(classic.group_id(), "g");
    assert_eq!(classic.group_state(), "Stable");
    assert_eq!(classic.protocol_type(), "consumer");
    assert_eq!(classic.protocol_data(), "range");
    assert_eq!(classic.members(), std::slice::from_ref(&classic_member));
    assert!(!classic.is_simple_consumer_group());
    let simple = DescribedGroup::new("s", 0);
    assert!(simple.is_simple_consumer_group());
    let replica = DescribeLogDirsPartition::new(0, 10, 3, true);
    assert_eq!(DescribeLogDirsResponse::UNKNOWN_VOLUME_BYTES, -1);
    assert_eq!(DescribeLogDirsResponse::INVALID_OFFSET_LAG, -1);
    assert_eq!(INVALID_OFFSET_LAG, -1);
    assert!(!DescribeLogDirsResponse::should_client_throttle(0));
    assert!(DescribeLogDirsResponse::should_client_throttle(1));
    assert_eq!(replica.partition_index(), 0);
    assert_eq!(replica.size(), 10);
    assert_eq!(replica.offset_lag(), 3);
    assert!(replica.is_future());
    assert_eq!(
        replica.to_string(),
        "ReplicaInfo(size=10, offsetLag=3, isFuture=true)"
    );
    let topic = DescribeLogDirsTopic::new("t", vec![replica.clone()]);
    assert_eq!(topic.name(), "t");
    assert_eq!(topic.partitions(), std::slice::from_ref(&replica));
    let dir = DescribeLogDirsResult::new(
        0,
        "/d",
        vec![topic.clone()],
        UNKNOWN_VOLUME_BYTES,
        UNKNOWN_VOLUME_BYTES,
    );
    assert_eq!(dir.error_code(), 0);
    assert_eq!(dir.log_dir(), "/d");
    assert_eq!(dir.topics(), std::slice::from_ref(&topic));
    assert!(dir.total_bytes().is_none());
    assert!(dir.usable_bytes().is_none());
    let sized = DescribeLogDirsResult::new(0, "/d", Vec::new(), 100, 40);
    assert_eq!(sized.total_bytes(), Some(100));
    assert_eq!(sized.usable_bytes(), Some(40));
    let resp = DescribeLogDirsResponse::new(0, vec![dir.clone()]);
    assert_eq!(resp.error_code(), 0);
    assert_eq!(resp.results(), std::slice::from_ref(&dir));
}

#[test]
fn assign_replicas_to_dirs_response_throttle_time_ms_matches_java() {
    // Kafka 4.0.0 AssignReplicasToDirsResponse.json ThrottleTimeMs
    // is versions 0+ (INT32 on the spoken v0). Official Java
    // AssignReplicasToDirsRequest.getErrorResponse /
    // AssignReplicasToDirsResponse.throttleTimeMs set / read it.
    // Encode writes AssignReplicasToDirsResponse.throttle_time_ms
    // (JSON default 0; AssignReplicasToDirsResponse::new fills 0).
    // This crate speaks v0 only. Empty-directory bodies stay
    // leftover-empty. This is not PushTelemetry ThrottleTimeMs.
    let zero = AssignReplicasToDirsResponse::new(crate::error::NOT_CONTROLLER, vec![]);
    let mut with = zero.clone();
    with.throttle_time_ms = 3_600_000;
    let mut buf = BytesMut::new();
    encode_assign_replicas_to_dirs_response(&mut buf, &with).unwrap();
    let mut cur = buf.as_ref();
    let got = decode_assign_replicas_to_dirs_response(&mut cur).unwrap();
    assert_eq!(got, with);
    assert_eq!(got.throttle_time_ms, 3_600_000);
    assert_eq!(got.throttle_time_ms(), 3_600_000);
    assert!(
        cur.is_empty(),
        "AssignReplicasToDirs v0 ThrottleTimeMs leftover-empty"
    );

    let mut with_buf = BytesMut::new();
    encode_assign_replicas_to_dirs_response(&mut with_buf, &with).unwrap();
    let mut zero_buf = BytesMut::new();
    encode_assign_replicas_to_dirs_response(&mut zero_buf, &zero).unwrap();
    assert_ne!(
        &with_buf[..],
        &zero_buf[..],
        "v0 ThrottleTimeMs is not always the JSON default 0"
    );
    assert_eq!(
        zero.throttle_time_ms, 0,
        "AssignReplicasToDirsResponse::new still fills ThrottleTimeMs 0"
    );
}

#[test]
fn assign_replicas_to_dirs_request_round_trips() {
    let request = AssignReplicasToDirsRequest {
        broker_id: 1,
        broker_epoch: 9,
        directories: vec![AssignReplicasToDirsDirectory {
            id: [2; 16],
            topics: vec![AssignReplicasToDirsTopic {
                topic_id: [3; 16],
                partitions: vec![
                    AssignReplicasToDirsPartition::new(0),
                    AssignReplicasToDirsPartition::new(1),
                ],
            }],
        }],
    };
    let mut buf = BytesMut::new();
    encode_assign_replicas_to_dirs_request(&mut buf, &request).unwrap();
    let mut cur = &buf[..];
    let decoded = decode_assign_replicas_to_dirs_request(&mut cur).unwrap();
    assert!(cur.is_empty());
    assert_eq!(decoded, request);
}

#[test]
fn assign_replicas_to_dirs_response_round_trips() {
    let response = AssignReplicasToDirsResponse {
        throttle_time_ms: 12,
        error_code: 0,
        directories: vec![AssignReplicasToDirsResponseDirectory {
            id: [2; 16],
            topics: vec![AssignReplicasToDirsResponseTopic {
                topic_id: [3; 16],
                partitions: vec![
                    AssignReplicasToDirsResponsePartition {
                        partition_index: 0,
                        error_code: 0,
                    },
                    AssignReplicasToDirsResponsePartition {
                        partition_index: 1,
                        error_code: 3,
                    },
                ],
            }],
        }],
    };
    let mut buf = BytesMut::new();
    encode_assign_replicas_to_dirs_response(&mut buf, &response).unwrap();
    let mut cur = &buf[..];
    let decoded = decode_assign_replicas_to_dirs_response(&mut cur).unwrap();
    assert!(cur.is_empty());
    assert_eq!(decoded, response);
}

#[test]
fn assign_replicas_to_dirs_v0_matches_kafka_protocol_0_18() {
    // Independent encode from kafka-protocol 0.18.0 (client encodes
    // the request; broker encodes the response). Apache JSON api 73
    // validVersions 0, flexibleVersions 0+, listeners controller
    // only. This crate targets v0 (VERSIONS.max). Not copied from
    // PushTelemetry / GetTelemetrySubscriptions /
    // ListConfigResources / ListGroups (top-level ErrorCode at
    // bytes 4-5, no Directories array after),
    // DescribeTopicPartitions / ShareGroupDescribe / DescribeGroups
    // (first-topic / first-group ErrorCode at bytes 5-6),
    // DeleteGroups (after GroupId at bytes 7-8),
    // DescribeShareGroupOffsets (first-group after GroupId and
    // Topics at bytes 8-9), DescribeProducers (first-partition
    // ErrorCode at bytes 12-13), or DescribeTopicPartitions
    // first-partition (bytes 27-28).
    const REQ: &[u8] = &[
        0x00, 0x00, 0x00, 0x07, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0x01, 0x00,
    ];
    // NOT_CONTROLLER (41). Leftover-empty body is 8 bytes.
    const RESP_41: &[u8] = &[0x00, 0x00, 0x00, 0x00, 0x00, 0x29, 0x01, 0x00];
    let req = AssignReplicasToDirsRequest::new(7, -1, vec![]);
    let mut buf = BytesMut::new();
    encode_assign_replicas_to_dirs_request(&mut buf, &req).unwrap();
    assert_eq!(&buf[..], REQ);
    let resp = AssignReplicasToDirsResponse::new(crate::error::NOT_CONTROLLER, vec![]);
    buf.clear();
    encode_assign_replicas_to_dirs_response(&mut buf, &resp).unwrap();
    assert_eq!(&buf[..], RESP_41);
}

#[test]
fn assign_replicas_to_dirs_v0_roundtrip_is_leftover_empty() {
    let req = AssignReplicasToDirsRequest::new(
        7,
        -1,
        vec![AssignReplicasToDirsDirectory::new(
            [0x11; 16],
            vec![AssignReplicasToDirsTopic::new(
                [0x22; 16],
                vec![AssignReplicasToDirsPartition::new(0)],
            )],
        )],
    );
    let mut buf = BytesMut::new();
    encode_assign_replicas_to_dirs_request(&mut buf, &req).unwrap();
    let mut cur = &buf[..];
    assert_eq!(
        decode_assign_replicas_to_dirs_request(&mut cur).unwrap(),
        req
    );
    assert!(
        !cur.has_remaining(),
        "AssignReplicasToDirs v0 request must be leftover-empty"
    );

    let resp = AssignReplicasToDirsResponse::new(
        0,
        vec![AssignReplicasToDirsResponseDirectory::new(
            [0x11; 16],
            vec![AssignReplicasToDirsResponseTopic::new(
                [0x22; 16],
                vec![AssignReplicasToDirsResponsePartition::new(0, 0)],
            )],
        )],
    );
    buf.clear();
    encode_assign_replicas_to_dirs_response(&mut buf, &resp).unwrap();
    let mut cur = &buf[..];
    assert_eq!(
        decode_assign_replicas_to_dirs_response(&mut cur).unwrap(),
        resp
    );
    assert!(
        !cur.has_remaining(),
        "AssignReplicasToDirs v0 response must be leftover-empty"
    );
}

#[test]
fn assign_replicas_to_dirs_top_level_error_code_is_at_bytes_4_5() {
    // Official v0 body: throttle INT32, then top-level ErrorCode
    // INT16, then compact Directories, then tagged. There is no
    // first-directory ErrorCode (directory Id is a UUID) and the
    // leftover-empty fixture has no first-partition ErrorCode.
    // Measured independently from Apache
    // AssignReplicasToDirsResponse.json and a kafka-protocol
    // 0.18.0 broker encode (`features = ["broker"]`) on leftover-
    // empty fixture throttle 0, error NOT_CONTROLLER (41). Do not
    // assume bytes 4-5 from PushTelemetry /
    // GetTelemetrySubscriptions / ListConfigResources / ListGroups,
    // bytes 5-6 from DescribeTopicPartitions / ShareGroupDescribe /
    // DescribeGroups / ConsumerGroupDescribe, bytes 7-8 from
    // DeleteGroups after GroupId, bytes 8-9 from
    // DescribeShareGroupOffsets first-group, bytes 12-13 from
    // DescribeProducers, or bytes 27-28 from DescribeTopicPartitions
    // first-partition. Official JSON lists no errorCodes; official
    // getErrorResponse writes NOT_CONTROLLER (41) via
    // NotControllerException from ControllerWriteEvent when the
    // node is not the active controller.
    let resp = AssignReplicasToDirsResponse::new(crate::error::NOT_CONTROLLER, vec![]);
    let mut buf = BytesMut::new();
    encode_assign_replicas_to_dirs_response(&mut buf, &resp).unwrap();
    assert_eq!(
        buf.len(),
        8,
        "v0 leftover-empty ErrorCode body is throttle + INT16 + empty dirs + tagged"
    );
    let b4 = buf.get(4).copied().unwrap();
    let b5 = buf.get(5).copied().unwrap();
    assert_eq!(
        i16::from_be_bytes([b4, b5]),
        crate::error::NOT_CONTROLLER,
        "v0 top-level ErrorCode must be the INT16 at bytes 4-5"
    );
    let b5b = buf.get(5).copied().unwrap();
    let b6 = buf.get(6).copied().unwrap();
    assert_ne!(
        i16::from_be_bytes([b5b, b6]),
        crate::error::NOT_CONTROLLER,
        "v0 ErrorCode is not a first-directory / first-partition field at bytes 5-6"
    );
    assert!(
        buf.get(8).is_none(),
        "v0 leftover-empty ErrorCode is not at DeleteGroups after-GroupId bytes 7-8 as a 2-byte field past the body"
    );
    assert!(
        buf.get(8).is_none(),
        "v0 leftover-empty ErrorCode is not at DescribeShareGroupOffsets first-group bytes 8-9"
    );
    assert!(
        buf.get(12).is_none(),
        "v0 leftover-empty ErrorCode is not at DescribeProducers first-partition bytes 12-13"
    );
    assert!(
        buf.get(27).is_none(),
        "v0 leftover-empty ErrorCode is not at DescribeTopicPartitions first-partition bytes 27-28"
    );
    let mut cur = &buf[..];
    assert_eq!(
        decode_assign_replicas_to_dirs_response(&mut cur).unwrap(),
        resp
    );
    assert!(
        !cur.has_remaining(),
        "AssignReplicasToDirs v0 ErrorCode body must be leftover-empty"
    );

    // One-directory fixture: first-partition ErrorCode is at
    // bytes 45-46, not the hop code.
    let with_part = AssignReplicasToDirsResponse::new(
        crate::error::NOT_CONTROLLER,
        vec![AssignReplicasToDirsResponseDirectory::new(
            [0x11; 16],
            vec![AssignReplicasToDirsResponseTopic::new(
                [0x22; 16],
                vec![AssignReplicasToDirsResponsePartition::new(
                    0,
                    crate::error::NOT_LEADER_OR_FOLLOWER,
                )],
            )],
        )],
    );
    buf.clear();
    encode_assign_replicas_to_dirs_response(&mut buf, &with_part).unwrap();
    let b4 = buf.get(4).copied().unwrap();
    let b5 = buf.get(5).copied().unwrap();
    assert_eq!(
        i16::from_be_bytes([b4, b5]),
        crate::error::NOT_CONTROLLER,
        "v0 top-level 41 stays at bytes 4-5 when Directories are present"
    );
    let b45 = buf.get(45).copied().unwrap();
    let b46 = buf.get(46).copied().unwrap();
    assert_eq!(
        i16::from_be_bytes([b45, b46]),
        crate::error::NOT_LEADER_OR_FOLLOWER,
        "v0 first-partition ErrorCode is at bytes 45-46, not a hop"
    );
    let mut cur = &buf[..];
    assert_eq!(
        decode_assign_replicas_to_dirs_response(&mut cur).unwrap(),
        with_part
    );
    assert!(
        !cur.has_remaining(),
        "AssignReplicasToDirs v0 one-directory body must be leftover-empty"
    );
}

#[test]
fn assign_replicas_to_dirs_response_error_counts_matches_java() {
    assert_eq!(
        AssignReplicasToDirsResponse::new(0, vec![]).error_counts(),
        HashMap::from([(0, 1)])
    );
    let with_nested = AssignReplicasToDirsResponse::new(
        crate::error::NOT_CONTROLLER,
        vec![AssignReplicasToDirsResponseDirectory::new(
            [0x11; 16],
            vec![AssignReplicasToDirsResponseTopic::new(
                [0x22; 16],
                vec![AssignReplicasToDirsResponsePartition::new(
                    0,
                    crate::error::NOT_LEADER_OR_FOLLOWER,
                )],
            )],
        )],
    );
    assert_eq!(
        with_nested.error_counts(),
        HashMap::from([(crate::error::NOT_CONTROLLER, 1)])
    );
}

#[test]
fn assign_replicas_to_dirs_request_error_response_matches_java() {
    // Java 4.0 AssignReplicasToDirsRequest.getErrorResponse:
    // Errors.forException then setErrorCode / setThrottleTimeMs.
    // Directories stay empty. Request BrokerId / BrokerEpoch /
    // Directories are not copied. Official Java
    // AssignReplicasToDirsRequest.getErrorResponse. Official Java
    // sets throttleTimeMs from the argument;
    // AssignReplicasToDirsResponse::new fills 0. This crate speaks
    // 0. This is not errorCounts / PushTelemetry getErrorResponse /
    // GetTelemetrySubscriptions getErrorResponse.
    let req = AssignReplicasToDirsRequest::new(
        7,
        -1,
        vec![AssignReplicasToDirsDirectory::new(
            [0x11; 16],
            vec![AssignReplicasToDirsTopic::new(
                [0x22; 16],
                vec![AssignReplicasToDirsPartition::new(0)],
            )],
        )],
    );
    assert!(
        !req.directories().is_empty(),
        "fixture request must have Directories so we can prove they are not copied"
    );
    assert_eq!(
        AssignReplicasToDirsRequest::error_response(0),
        AssignReplicasToDirsResponse::new(0, Vec::new())
    );
    let err =
        AssignReplicasToDirsRequest::error_response(crate::error::CLUSTER_AUTHORIZATION_FAILED);
    assert_eq!(
        err,
        AssignReplicasToDirsResponse::new(crate::error::CLUSTER_AUTHORIZATION_FAILED, Vec::new())
    );
    assert!(
        err.directories.is_empty(),
        "getErrorResponse must not copy Directories"
    );
    assert_eq!(
        err.throttle_time_ms, 0,
        "AssignReplicasToDirsResponse::new still fills ThrottleTimeMs 0"
    );
    let mut resp = BytesMut::new();
    encode_assign_replicas_to_dirs_response(&mut resp, &err).unwrap();
    let mut cur = &resp[..];
    let decoded = decode_assign_replicas_to_dirs_response(&mut cur).unwrap();
    assert_eq!(decoded, err);
    assert!(
        cur.is_empty(),
        "AssignReplicasToDirs v0 getErrorResponse leftover-empty; leftover {} bytes",
        cur.len()
    );
    let mut with = err.clone();
    with.throttle_time_ms = 3_600_000;
    let mut with_buf = BytesMut::new();
    encode_assign_replicas_to_dirs_response(&mut with_buf, &with).unwrap();
    let mut zero_buf = BytesMut::new();
    encode_assign_replicas_to_dirs_response(&mut zero_buf, &err).unwrap();
    assert_ne!(
        &with_buf[..],
        &zero_buf[..],
        "v0 ThrottleTimeMs is not always the JSON default 0"
    );
    let mut conv = BytesMut::new();
    encode_assign_replicas_to_dirs_response(&mut conv, &err).unwrap();
    assert_eq!(
        &conv[..],
        &zero_buf[..],
        "error_response still fills ThrottleTimeMs 0"
    );
}

#[test]
fn assign_replicas_to_dirs_max_assignments_per_request_matches_java() {
    // Java 4.0 AssignReplicasToDirsRequest.MAX_ASSIGNMENTS_PER_REQUEST
    // is 2250 (a request with 10 directory IDs still fits in 64KB).
    // Official Java AssignReplicasToDirsRequest.MAX_ASSIGNMENTS_PER_REQUEST.
    // Encode does not enforce the cap. This crate speaks 0. This is
    // not getErrorResponse / errorCounts.
    assert_eq!(
        AssignReplicasToDirsRequest::MAX_ASSIGNMENTS_PER_REQUEST,
        2250
    );
    let req = AssignReplicasToDirsRequest::new(7, -1, Vec::new());
    let mut buf = BytesMut::new();
    encode_assign_replicas_to_dirs_request(&mut buf, &req).unwrap();
    let mut cur = buf.as_ref();
    let decoded = decode_assign_replicas_to_dirs_request(&mut cur).unwrap();
    assert_eq!(decoded, req);
    assert!(
        cur.is_empty(),
        "AssignReplicasToDirs v0 MAX_ASSIGNMENTS_PER_REQUEST leftover-empty; leftover {} bytes",
        cur.len()
    );
}

#[test]
fn alter_replica_log_dirs_response_throttle_time_ms_matches_java() {
    // Kafka 4.0.0 AlterReplicaLogDirsResponse.json ThrottleTimeMs
    // is versions 0+ (INT32 on spoken v1–v2). Kafka 4.0 removed v0.
    // Official Java AlterReplicaLogDirsRequest.getErrorResponse /
    // AlterReplicaLogDirsResponse.throttleTimeMs set / read it.
    // Encode writes AlterReplicaLogDirsResponse.throttle_time_ms
    // (JSON default 0; AlterReplicaLogDirsResponse::new fills 0).
    // KIP-219 only changes shouldClientThrottle (v1+). This crate
    // speaks 1–2. This is not AssignReplicasToDirs ThrottleTimeMs.
    let zero = AlterReplicaLogDirsResponse::new(vec![]);
    let mut with = zero.clone();
    with.throttle_time_ms = 3_600_000;
    for version in [1, 2] {
        let mut buf = BytesMut::new();
        encode_alter_replica_log_dirs_response(&mut buf, version, &with).unwrap();
        let mut cur = buf.as_ref();
        let got = decode_alter_replica_log_dirs_response(&mut cur, version).unwrap();
        assert_eq!(got, with);
        assert_eq!(got.throttle_time_ms, 3_600_000);
        assert_eq!(got.throttle_time_ms(), 3_600_000);
        assert!(
            cur.is_empty(),
            "AlterReplicaLogDirs v{version} ThrottleTimeMs leftover-empty"
        );
    }

    let mut with_v1 = BytesMut::new();
    encode_alter_replica_log_dirs_response(&mut with_v1, 1, &with).unwrap();
    let mut zero_v1 = BytesMut::new();
    encode_alter_replica_log_dirs_response(&mut zero_v1, 1, &zero).unwrap();
    assert_ne!(
        &with_v1[..],
        &zero_v1[..],
        "v1 ThrottleTimeMs is not always the JSON default 0"
    );
    let mut with_v2 = BytesMut::new();
    encode_alter_replica_log_dirs_response(&mut with_v2, 2, &with).unwrap();
    assert_ne!(
        &with_v1[..],
        &with_v2[..],
        "v2 adds compact arrays/strings plus tagged fields"
    );
    assert_eq!(
        zero.throttle_time_ms, 0,
        "AlterReplicaLogDirsResponse::new still fills ThrottleTimeMs 0"
    );
}

#[test]
fn alter_replica_log_dirs_request_round_trips() {
    let request = AlterReplicaLogDirsRequest {
        dirs: vec![AlterReplicaLogDirsDirectory {
            path: "/data/kafka".into(),
            topics: vec![AlterReplicaLogDirsTopic::new("orders", vec![0, 1])],
        }],
    };
    for version in [1_i16, 2] {
        let mut buf = BytesMut::new();
        encode_alter_replica_log_dirs_request(&mut buf, version, &request).unwrap();
        let mut cur = &buf[..];
        let decoded = decode_alter_replica_log_dirs_request(&mut cur, version).unwrap();
        assert!(cur.is_empty());
        assert_eq!(decoded, request);
    }
}

#[test]
fn alter_replica_log_dirs_response_round_trips() {
    let response = AlterReplicaLogDirsResponse {
        throttle_time_ms: 12,
        results: vec![AlterReplicaLogDirsResponseTopic {
            topic_name: "orders".into(),
            partitions: vec![
                AlterReplicaLogDirsResponsePartition {
                    partition_index: 0,
                    error_code: 0,
                },
                AlterReplicaLogDirsResponsePartition {
                    partition_index: 1,
                    error_code: 3,
                },
            ],
        }],
    };
    for version in [1_i16, 2] {
        let mut buf = BytesMut::new();
        encode_alter_replica_log_dirs_response(&mut buf, version, &response).unwrap();
        let mut cur = &buf[..];
        let decoded = decode_alter_replica_log_dirs_response(&mut cur, version).unwrap();
        assert!(cur.is_empty());
        assert_eq!(decoded, response);
    }
}

#[test]
fn alter_replica_log_dirs_v2_matches_kafka_protocol_0_18() {
    assert!(!AlterReplicaLogDirsResponse::should_client_throttle(0));
    assert!(AlterReplicaLogDirsResponse::should_client_throttle(1));
    // Independent encode from kafka-protocol 0.18.0 (client encodes
    // the request; broker encodes the response). Apache JSON api 34
    // validVersions 1-2, flexibleVersions 2+, listeners broker only.
    // This crate speaks 1–2. Not copied from
    // AssignReplicasToDirs / PushTelemetry /
    // GetTelemetrySubscriptions / ListConfigResources / ListGroups
    // (top-level ErrorCode at bytes 4-5),
    // DescribeTopicPartitions / ShareGroupDescribe / DescribeGroups
    // (first-topic / first-group ErrorCode at bytes 5-6),
    // DeleteGroups (after GroupId at bytes 7-8),
    // DescribeShareGroupOffsets (first-group after GroupId and
    // Topics at bytes 8-9), DescribeProducers (first-partition
    // ErrorCode at bytes 12-13), or DescribeTopicPartitions
    // first-partition (bytes 27-28).
    const REQ: &[u8] = &[
        0x02, 0x03, 0x2f, 0x64, 0x02, 0x02, 0x74, 0x02, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00,
    ];
    // CLUSTER_AUTHORIZATION_FAILED (31). One-partition body is 17
    // bytes. Leftover-empty (empty Results) is 6 bytes and has no
    // ErrorCode.
    const RESP_31: &[u8] = &[
        0x00, 0x00, 0x00, 0x00, 0x02, 0x02, 0x74, 0x02, 0x00, 0x00, 0x00, 0x00, 0x00, 0x1f, 0x00,
        0x00, 0x00,
    ];
    const RESP_EMPTY: &[u8] = &[0x00, 0x00, 0x00, 0x00, 0x01, 0x00];
    let req = AlterReplicaLogDirsRequest::new(vec![AlterReplicaLogDirsDirectory::new(
        "/d",
        vec![AlterReplicaLogDirsTopic::new("t", vec![0])],
    )]);
    let mut buf = BytesMut::new();
    encode_alter_replica_log_dirs_request(&mut buf, 2, &req).unwrap();
    assert_eq!(&buf[..], REQ);
    let resp = AlterReplicaLogDirsResponse::new(vec![AlterReplicaLogDirsResponseTopic::new(
        "t",
        vec![AlterReplicaLogDirsResponsePartition::new(
            0,
            crate::error::CLUSTER_AUTHORIZATION_FAILED,
        )],
    )]);
    buf.clear();
    encode_alter_replica_log_dirs_response(&mut buf, 2, &resp).unwrap();
    assert_eq!(&buf[..], RESP_31);
    buf.clear();
    encode_alter_replica_log_dirs_response(&mut buf, 2, &AlterReplicaLogDirsResponse::new(vec![]))
        .unwrap();
    assert_eq!(&buf[..], RESP_EMPTY);
    let topic = AlterReplicaLogDirsTopic::new("t", vec![0, 3]);
    let topic_err = topic.error_result(crate::error::CLUSTER_AUTHORIZATION_FAILED);
    assert_eq!(
        topic_err,
        AlterReplicaLogDirsResponseTopic::new(
            "t",
            vec![
                AlterReplicaLogDirsResponsePartition::new(
                    0,
                    crate::error::CLUSTER_AUTHORIZATION_FAILED
                ),
                AlterReplicaLogDirsResponsePartition::new(
                    3,
                    crate::error::CLUSTER_AUTHORIZATION_FAILED
                ),
            ],
        )
    );
    let two_dirs = AlterReplicaLogDirsRequest::new(vec![
        AlterReplicaLogDirsDirectory::new("/d1", vec![AlterReplicaLogDirsTopic::new("a", vec![0])]),
        AlterReplicaLogDirsDirectory::new("/d2", vec![AlterReplicaLogDirsTopic::new("b", vec![1])]),
    ]);
    let flat = two_dirs.error_result(crate::error::CLUSTER_AUTHORIZATION_FAILED);
    assert_eq!(
        flat,
        AlterReplicaLogDirsResponse::new(vec![
            AlterReplicaLogDirsTopic::new("a", vec![0])
                .error_result(crate::error::CLUSTER_AUTHORIZATION_FAILED),
            AlterReplicaLogDirsTopic::new("b", vec![1])
                .error_result(crate::error::CLUSTER_AUTHORIZATION_FAILED),
        ])
    );
    buf.clear();
    encode_alter_replica_log_dirs_response(&mut buf, 2, &flat).unwrap();
    let mut cur = buf.as_ref();
    assert_eq!(
        decode_alter_replica_log_dirs_response(&mut cur, 2).unwrap(),
        flat
    );
    assert!(
        !cur.has_remaining(),
        "AlterReplicaLogDirs getErrorResponse leftover-empty; leftover {} bytes",
        cur.remaining()
    );
}

#[test]
fn alter_replica_log_dirs_partition_dirs_matches_java() {
    // Java AlterReplicaLogDirsRequest.partitionDirs: each
    // (topic, partition) maps to that directory path. Later dirs
    // overwrite the same pair (HashMap.put).
    assert!(AlterReplicaLogDirsRequest::new(vec![])
        .partition_dirs()
        .is_empty());
    let one = AlterReplicaLogDirsRequest::new(vec![AlterReplicaLogDirsDirectory::new(
        "/d",
        vec![AlterReplicaLogDirsTopic::new("t", vec![0, 3])],
    )]);
    assert_eq!(
        one.partition_dirs(),
        HashMap::from([
            (("t".into(), 0), "/d".into()),
            (("t".into(), 3), "/d".into()),
        ])
    );
    let two = AlterReplicaLogDirsRequest::new(vec![
        AlterReplicaLogDirsDirectory::new("/d1", vec![AlterReplicaLogDirsTopic::new("a", vec![0])]),
        AlterReplicaLogDirsDirectory::new(
            "/d2",
            vec![
                AlterReplicaLogDirsTopic::new("b", vec![1]),
                AlterReplicaLogDirsTopic::new("a", vec![0]),
            ],
        ),
    ]);
    assert_eq!(
        two.partition_dirs(),
        HashMap::from([
            (("a".into(), 0), "/d2".into()),
            (("b".into(), 1), "/d2".into()),
        ]),
        "later directory overwrites the same topic-partition"
    );
    let mut buf = BytesMut::new();
    encode_alter_replica_log_dirs_request(&mut buf, 1, &two).unwrap();
    let mut cur = buf.as_ref();
    let decoded = decode_alter_replica_log_dirs_request(&mut cur, 1).unwrap();
    assert_eq!(decoded.partition_dirs(), two.partition_dirs());
    assert!(
        !cur.has_remaining(),
        "AlterReplicaLogDirs v1 partitionDirs leftover-empty; leftover {} bytes",
        cur.remaining()
    );
    buf.clear();
    encode_alter_replica_log_dirs_request(&mut buf, 2, &two).unwrap();
    let mut cur = buf.as_ref();
    let decoded = decode_alter_replica_log_dirs_request(&mut cur, 2).unwrap();
    assert_eq!(decoded.partition_dirs(), two.partition_dirs());
    assert!(
        !cur.has_remaining(),
        "AlterReplicaLogDirs v2 partitionDirs leftover-empty; leftover {} bytes",
        cur.remaining()
    );
}

#[test]
fn alter_replica_log_dirs_v1_is_classic() {
    // Same fields as v2; classic INT32 array lengths, INT16 STRING,
    // no tagged fields. Apache JSON validVersions 1-2, v0 removed.
    const REQ_V1: &[u8] = &[
        0x00, 0x00, 0x00, 0x01, 0x00, 0x02, 0x2f, 0x64, 0x00, 0x00, 0x00, 0x01, 0x00, 0x01, 0x74,
        0x00, 0x00, 0x00, 0x01, 0x00, 0x00, 0x00, 0x00,
    ];
    const REQ_V2: &[u8] = &[
        0x02, 0x03, 0x2f, 0x64, 0x02, 0x02, 0x74, 0x02, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00,
    ];
    const RESP_V1_31: &[u8] = &[
        0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x01, 0x00, 0x01, 0x74, 0x00, 0x00, 0x00, 0x01,
        0x00, 0x00, 0x00, 0x00, 0x00, 0x1f,
    ];
    const RESP_V1_EMPTY: &[u8] = &[0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00];
    let req = AlterReplicaLogDirsRequest::new(vec![AlterReplicaLogDirsDirectory::new(
        "/d",
        vec![AlterReplicaLogDirsTopic::new("t", vec![0])],
    )]);
    let mut buf = BytesMut::new();
    encode_alter_replica_log_dirs_request(&mut buf, 1, &req).unwrap();
    assert_eq!(&buf[..], REQ_V1);
    let mut cur = &buf[..];
    assert_eq!(
        decode_alter_replica_log_dirs_request(&mut cur, 1).unwrap(),
        req
    );
    assert!(
        !cur.has_remaining(),
        "AlterReplicaLogDirs v1 request leftover-empty"
    );
    let resp = AlterReplicaLogDirsResponse::new(vec![AlterReplicaLogDirsResponseTopic::new(
        "t",
        vec![AlterReplicaLogDirsResponsePartition::new(
            0,
            crate::error::CLUSTER_AUTHORIZATION_FAILED,
        )],
    )]);
    buf.clear();
    encode_alter_replica_log_dirs_response(&mut buf, 1, &resp).unwrap();
    assert_eq!(&buf[..], RESP_V1_31);
    assert_eq!(
        buf.len(),
        21,
        "v1 one-partition body is throttle + classic results + topic t + partition 0 + INT16"
    );
    let b19 = buf.get(19).copied().unwrap();
    let b20 = buf.get(20).copied().unwrap();
    assert_eq!(
        i16::from_be_bytes([b19, b20]),
        crate::error::CLUSTER_AUTHORIZATION_FAILED,
        "v1 first-partition ErrorCode must be the INT16 at bytes 19-20"
    );
    let b12 = buf.get(12).copied().unwrap();
    let b13 = buf.get(13).copied().unwrap();
    assert_ne!(
        i16::from_be_bytes([b12, b13]),
        crate::error::CLUSTER_AUTHORIZATION_FAILED,
        "v1 ErrorCode is not at the v2 first-partition bytes 12-13"
    );
    let mut cur = &buf[..];
    assert_eq!(
        decode_alter_replica_log_dirs_response(&mut cur, 1).unwrap(),
        resp
    );
    assert!(
        !cur.has_remaining(),
        "AlterReplicaLogDirs v1 response leftover-empty"
    );
    buf.clear();
    encode_alter_replica_log_dirs_response(&mut buf, 1, &AlterReplicaLogDirsResponse::new(vec![]))
        .unwrap();
    assert_eq!(&buf[..], RESP_V1_EMPTY);
    assert_ne!(REQ_V1, REQ_V2, "v2 must use compact arrays");
    assert_eq!(crate::protocol::api_keys::pick_version(1, 2, 1, 2), Some(2));
    assert_eq!(crate::protocol::api_keys::pick_version(1, 1, 1, 2), Some(1));
    assert_eq!(crate::protocol::api_keys::pick_version(0, 0, 1, 2), None);
    assert_eq!(crate::protocol::api_keys::pick_version(3, 3, 1, 2), None);
}

#[test]
fn alter_replica_log_dirs_v0_and_v3_are_not_spoken() {
    let mut buf = BytesMut::new();
    let err = encode_alter_replica_log_dirs_request(
        &mut buf,
        0,
        &AlterReplicaLogDirsRequest::new(vec![]),
    )
    .unwrap_err();
    assert!(
        err.to_string().contains("not implemented"),
        "v0 is not spoken, got {err}"
    );
    buf.clear();
    let err = encode_alter_replica_log_dirs_request(
        &mut buf,
        3,
        &AlterReplicaLogDirsRequest::new(vec![]),
    )
    .unwrap_err();
    assert!(
        err.to_string().contains("not implemented"),
        "v3+ is not spoken, got {err}"
    );
}

#[test]
fn alter_replica_log_dirs_v2_roundtrip_is_leftover_empty() {
    let req = AlterReplicaLogDirsRequest::new(vec![AlterReplicaLogDirsDirectory::new(
        "/d",
        vec![AlterReplicaLogDirsTopic::new("t", vec![0])],
    )]);
    let mut buf = BytesMut::new();
    encode_alter_replica_log_dirs_request(&mut buf, 2, &req).unwrap();
    let mut cur = &buf[..];
    assert_eq!(
        decode_alter_replica_log_dirs_request(&mut cur, 2).unwrap(),
        req
    );
    assert!(
        !cur.has_remaining(),
        "AlterReplicaLogDirs v2 request must be leftover-empty"
    );

    let resp = AlterReplicaLogDirsResponse::new(vec![AlterReplicaLogDirsResponseTopic::new(
        "t",
        vec![AlterReplicaLogDirsResponsePartition::new(0, 0)],
    )]);
    buf.clear();
    encode_alter_replica_log_dirs_response(&mut buf, 2, &resp).unwrap();
    let mut cur = &buf[..];
    assert_eq!(
        decode_alter_replica_log_dirs_response(&mut cur, 2).unwrap(),
        resp
    );
    assert!(
        !cur.has_remaining(),
        "AlterReplicaLogDirs v2 response must be leftover-empty"
    );

    buf.clear();
    encode_alter_replica_log_dirs_request(&mut buf, 2, &AlterReplicaLogDirsRequest::new(vec![]))
        .unwrap();
    let mut cur = &buf[..];
    assert_eq!(
        decode_alter_replica_log_dirs_request(&mut cur, 2).unwrap(),
        AlterReplicaLogDirsRequest::new(vec![])
    );
    assert!(
        !cur.has_remaining(),
        "AlterReplicaLogDirs v2 empty request must be leftover-empty"
    );
}

#[test]
fn alter_replica_log_dirs_first_partition_error_code_is_at_bytes_12_13() {
    // Official v2 body: throttle INT32, then compact Results of
    // {TopicName, Partitions of {PartitionIndex INT32, ErrorCode
    // INT16, tagged}}. There is no top-level ErrorCode and no
    // first-directory ErrorCode (the response has no directory
    // array). Leftover-empty empty Results has no ErrorCode.
    // Measured independently from Apache
    // AlterReplicaLogDirsResponse.json and a kafka-protocol
    // 0.18.0 broker encode (`features = ["broker"]`) on leftover-
    // empty fixture throttle 0, topic "t", partition 0, error
    // CLUSTER_AUTHORIZATION_FAILED (31). Do not assume bytes 4-5
    // from AssignReplicasToDirs / PushTelemetry /
    // GetTelemetrySubscriptions / ListConfigResources / ListGroups,
    // bytes 5-6 from DescribeTopicPartitions / ShareGroupDescribe /
    // DescribeGroups / ConsumerGroupDescribe, bytes 7-8 from
    // DeleteGroups after GroupId, bytes 8-9 from
    // DescribeShareGroupOffsets first-group, bytes 12-13 from
    // DescribeProducers, bytes 27-28 from DescribeTopicPartitions
    // first-partition, or bytes 45-46 from AssignReplicasToDirs
    // first-partition. Official JSON lists no errorCodes; official
    // getErrorResponse writes CLUSTER_AUTHORIZATION_FAILED (31)
    // onto each partition when KafkaApis authorization fails.
    let empty = AlterReplicaLogDirsResponse::new(vec![]);
    let mut buf = BytesMut::new();
    encode_alter_replica_log_dirs_response(&mut buf, 2, &empty).unwrap();
    assert_eq!(
        buf.len(),
        6,
        "v2 leftover-empty empty-Results body is throttle + compact empty + tagged"
    );
    assert!(
        buf.get(4).zip(buf.get(5)).is_some(),
        "v2 leftover-empty body reaches bytes 4-5 as compact empty + tagged, not ErrorCode"
    );
    let b4 = buf.get(4).copied().unwrap();
    let b5 = buf.get(5).copied().unwrap();
    assert_ne!(
        i16::from_be_bytes([b4, b5]),
        crate::error::CLUSTER_AUTHORIZATION_FAILED,
        "v2 leftover-empty has no top-level ErrorCode at bytes 4-5"
    );
    assert!(
        buf.get(12).is_none(),
        "v2 leftover-empty empty-Results has no first-partition ErrorCode"
    );
    let mut cur = &buf[..];
    assert_eq!(
        decode_alter_replica_log_dirs_response(&mut cur, 2).unwrap(),
        empty
    );
    assert!(
        !cur.has_remaining(),
        "AlterReplicaLogDirs v2 empty-Results body must be leftover-empty"
    );

    let resp = AlterReplicaLogDirsResponse::new(vec![AlterReplicaLogDirsResponseTopic::new(
        "t",
        vec![AlterReplicaLogDirsResponsePartition::new(
            0,
            crate::error::CLUSTER_AUTHORIZATION_FAILED,
        )],
    )]);
    buf.clear();
    encode_alter_replica_log_dirs_response(&mut buf, 2, &resp).unwrap();
    assert_eq!(
        buf.len(),
        17,
        "v2 one-partition ErrorCode body is throttle + results + topic t + partition 0 + INT16 + tagged"
    );
    let b12 = buf.get(12).copied().unwrap();
    let b13 = buf.get(13).copied().unwrap();
    assert_eq!(
        i16::from_be_bytes([b12, b13]),
        crate::error::CLUSTER_AUTHORIZATION_FAILED,
        "v2 first-partition ErrorCode must be the INT16 at bytes 12-13"
    );
    let b4 = buf.get(4).copied().unwrap();
    let b5 = buf.get(5).copied().unwrap();
    assert_ne!(
        i16::from_be_bytes([b4, b5]),
        crate::error::CLUSTER_AUTHORIZATION_FAILED,
        "v2 ErrorCode is not a top-level field at bytes 4-5"
    );
    let b5b = buf.get(5).copied().unwrap();
    let b6 = buf.get(6).copied().unwrap();
    assert_ne!(
        i16::from_be_bytes([b5b, b6]),
        crate::error::CLUSTER_AUTHORIZATION_FAILED,
        "v2 ErrorCode is not a first-topic / first-directory field at bytes 5-6"
    );
    let b7 = buf.get(7).copied().unwrap();
    let b8 = buf.get(8).copied().unwrap();
    assert_ne!(
        i16::from_be_bytes([b7, b8]),
        crate::error::CLUSTER_AUTHORIZATION_FAILED,
        "v2 ErrorCode is not at DeleteGroups after-GroupId bytes 7-8"
    );
    let b8b = buf.get(8).copied().unwrap();
    let b9 = buf.get(9).copied().unwrap();
    assert_ne!(
        i16::from_be_bytes([b8b, b9]),
        crate::error::CLUSTER_AUTHORIZATION_FAILED,
        "v2 ErrorCode is not at DescribeShareGroupOffsets first-group bytes 8-9"
    );
    assert!(
        buf.get(27).is_none(),
        "v2 one-partition body is shorter than DescribeTopicPartitions first-partition bytes 27-28"
    );
    assert!(
        buf.get(45).is_none(),
        "v2 one-partition body is shorter than AssignReplicasToDirs first-partition bytes 45-46"
    );
    let mut hits = 0u32;
    if buf.len() >= 2 {
        let end = buf.len().saturating_sub(1);
        let mut i = 0usize;
        while i < end {
            let lo = buf.get(i).copied().unwrap();
            let hi = buf.get(i.saturating_add(1)).copied().unwrap();
            if i16::from_be_bytes([lo, hi]) == crate::error::CLUSTER_AUTHORIZATION_FAILED {
                hits = hits.saturating_add(1);
                assert_eq!(i, 12, "i16=31 must hit only at byte 12");
            }
            i = i.saturating_add(1);
        }
    }
    assert_eq!(hits, 1, "i16=31 hits only at byte 12");
    let mut cur = &buf[..];
    assert_eq!(
        decode_alter_replica_log_dirs_response(&mut cur, 2).unwrap(),
        resp
    );
    assert!(
        !cur.has_remaining(),
        "AlterReplicaLogDirs v2 one-partition body must be leftover-empty"
    );
}

#[test]
fn describe_log_dirs_response_throttle_time_ms_matches_java() {
    // Kafka 4.0.0 DescribeLogDirsResponse.json ThrottleTimeMs is
    // versions 0+ (INT32 on spoken v1–v4). Kafka 4.0 removed v0.
    // Official Java DescribeLogDirsRequest.getErrorResponse /
    // DescribeLogDirsResponse.throttleTimeMs set / read it. Encode
    // writes DescribeLogDirsResponse.throttle_time_ms (JSON default
    // 0; DescribeLogDirsResponse::new fills 0). KIP-219 only
    // changes shouldClientThrottle (v1+). Empty-result v3 == v4
    // (TotalBytes / UsableBytes are per-result). This crate speaks
    // 1–4. v5 is a named STATUS hole. This is not AlterReplicaLogDirs
    // ThrottleTimeMs.
    let zero = DescribeLogDirsResponse::new(crate::error::CLUSTER_AUTHORIZATION_FAILED, vec![]);
    let mut with = zero.clone();
    with.throttle_time_ms = 3_600_000;
    for version in [1, 2, 3, 4] {
        let mut buf = BytesMut::new();
        encode_describe_log_dirs_response(&mut buf, version, &with).unwrap();
        let mut cur = buf.as_ref();
        let got = decode_describe_log_dirs_response(&mut cur, version).unwrap();
        assert_eq!(got.throttle_time_ms, 3_600_000);
        assert_eq!(got.throttle_time_ms(), 3_600_000);
        if version >= 3 {
            assert_eq!(got, with);
        } else {
            assert_eq!(got.error_code, 0, "v1–v2 omit top-level ErrorCode");
            assert_eq!(got.results, with.results);
        }
        assert!(
            cur.is_empty(),
            "DescribeLogDirs v{version} ThrottleTimeMs leftover-empty"
        );
    }

    let mut with_v1 = BytesMut::new();
    encode_describe_log_dirs_response(&mut with_v1, 1, &with).unwrap();
    let mut zero_v1 = BytesMut::new();
    encode_describe_log_dirs_response(&mut zero_v1, 1, &zero).unwrap();
    assert_ne!(
        &with_v1[..],
        &zero_v1[..],
        "v1 ThrottleTimeMs is not always the JSON default 0"
    );
    let mut with_v2 = BytesMut::new();
    encode_describe_log_dirs_response(&mut with_v2, 2, &with).unwrap();
    assert_ne!(
        &with_v1[..],
        &with_v2[..],
        "v2 adds compact arrays/strings plus tagged fields"
    );
    let mut with_v3 = BytesMut::new();
    encode_describe_log_dirs_response(&mut with_v3, 3, &with).unwrap();
    assert_ne!(&with_v2[..], &with_v3[..], "v3 adds top-level ErrorCode");
    let mut with_v4 = BytesMut::new();
    encode_describe_log_dirs_response(&mut with_v4, 4, &with).unwrap();
    assert_eq!(
        &with_v3[..],
        &with_v4[..],
        "empty-result ThrottleTimeMs bodies: v3 == v4"
    );
    assert_eq!(
        zero.throttle_time_ms, 0,
        "DescribeLogDirsResponse::new still fills ThrottleTimeMs 0"
    );
}

#[test]
fn describe_log_dirs_request_error_response_matches_java() {
    // Java 4.0 DescribeLogDirsRequest.getErrorResponse:
    // Errors.forException then setErrorCode / setThrottleTimeMs.
    // Results stay empty. Request Topics are not copied. Official
    // Java DescribeLogDirsRequest.getErrorResponse. Official Java
    // sets throttleTimeMs from the argument;
    // DescribeLogDirsResponse::new fills 0. Encode omits ErrorCode
    // below v3 (KIP-784; decode fills 0). This crate speaks 1-4. v5
    // is a named STATUS hole. This is not isAllTopicPartitions /
    // errorCounts / AssignReplicasToDirs getErrorResponse.
    let req = DescribeLogDirsRequest::new(Some(vec![DescribableLogDirTopic::new("t", vec![0])]));
    assert!(
        req.topics.as_ref().is_some_and(|topics| !topics.is_empty()),
        "fixture request must have Topics so we can prove they are not copied"
    );
    assert_eq!(
        DescribeLogDirsRequest::error_response(0),
        DescribeLogDirsResponse::new(0, Vec::new())
    );
    let err = DescribeLogDirsRequest::error_response(crate::error::INVALID_REQUEST);
    assert_eq!(
        err,
        DescribeLogDirsResponse::new(crate::error::INVALID_REQUEST, Vec::new())
    );
    assert!(
        err.results.is_empty(),
        "getErrorResponse must not copy Topics into Results"
    );
    assert_eq!(
        err.throttle_time_ms, 0,
        "DescribeLogDirsResponse::new still fills ThrottleTimeMs 0"
    );
    let mut v3_buf = BytesMut::new();
    encode_describe_log_dirs_response(&mut v3_buf, 3, &err).unwrap();
    let mut v4_buf = BytesMut::new();
    encode_describe_log_dirs_response(&mut v4_buf, 4, &err).unwrap();
    assert_eq!(
        &v3_buf[..],
        &v4_buf[..],
        "empty-Results v3 and v4 bodies match"
    );
    let mut v1_buf = BytesMut::new();
    encode_describe_log_dirs_response(&mut v1_buf, 1, &err).unwrap();
    let mut v2_buf = BytesMut::new();
    encode_describe_log_dirs_response(&mut v2_buf, 2, &err).unwrap();
    assert_ne!(&v1_buf[..], &v2_buf[..], "v1 classic vs v2 compact");
    assert_ne!(&v2_buf[..], &v3_buf[..], "v3 adds top-level ErrorCode");
    for version in 1..=4_i16 {
        let mut resp = BytesMut::new();
        encode_describe_log_dirs_response(&mut resp, version, &err).unwrap();
        let mut cur = &resp[..];
        let decoded = decode_describe_log_dirs_response(&mut cur, version).unwrap();
        if version >= 3 {
            assert_eq!(decoded, err);
        } else {
            assert_eq!(decoded.error_code, 0, "v1–v2 omit top-level ErrorCode");
            assert!(decoded.results.is_empty());
            assert_eq!(decoded.throttle_time_ms, 0);
        }
        assert!(
            cur.is_empty(),
            "DescribeLogDirs v{version} getErrorResponse leftover-empty; leftover {} bytes",
            cur.len()
        );
    }
    let mut with = err.clone();
    with.throttle_time_ms = 3_600_000;
    let mut with_buf = BytesMut::new();
    encode_describe_log_dirs_response(&mut with_buf, 3, &with).unwrap();
    let mut zero_buf = BytesMut::new();
    encode_describe_log_dirs_response(&mut zero_buf, 3, &err).unwrap();
    assert_ne!(
        &with_buf[..],
        &zero_buf[..],
        "v3 ThrottleTimeMs is not always the JSON default 0"
    );
    let mut conv = BytesMut::new();
    encode_describe_log_dirs_response(&mut conv, 3, &err).unwrap();
    assert_eq!(
        &conv[..],
        &zero_buf[..],
        "error_response still fills ThrottleTimeMs 0"
    );
}

#[test]
fn describe_log_dirs_request_round_trips() {
    let listed = DescribeLogDirsRequest {
        topics: Some(vec![DescribableLogDirTopic::new("orders", vec![0, 1])]),
    };
    let all = DescribeLogDirsRequest { topics: None };
    for version in [1_i16, 2, 4] {
        for request in [&listed, &all] {
            let mut buf = BytesMut::new();
            encode_describe_log_dirs_request(&mut buf, version, request).unwrap();
            let mut cur = &buf[..];
            let decoded = decode_describe_log_dirs_request(&mut cur, version).unwrap();
            assert!(cur.is_empty());
            assert_eq!(decoded, *request);
        }
    }
}

#[test]
fn describe_log_dirs_response_round_trips() {
    let response = DescribeLogDirsResponse {
        throttle_time_ms: 12,
        error_code: 7,
        results: vec![DescribeLogDirsResult {
            error_code: 0,
            log_dir: "/data/kafka".into(),
            topics: vec![DescribeLogDirsTopic {
                name: "orders".into(),
                partitions: vec![DescribeLogDirsPartition {
                    partition_index: 0,
                    partition_size: 100,
                    offset_lag: 2,
                    is_future_key: false,
                }],
            }],
            total_bytes: 1_000,
            usable_bytes: 800,
            is_cordoned: true,
        }],
    };
    for version in [1_i16, 3, 5] {
        let mut buf = BytesMut::new();
        encode_describe_log_dirs_response(&mut buf, version, &response).unwrap();
        let mut cur = &buf[..];
        let decoded = decode_describe_log_dirs_response(&mut cur, version).unwrap();
        assert!(cur.is_empty());
        assert_eq!(decoded.throttle_time_ms, 12);
        assert_eq!(decoded.results.len(), 1);
        if version >= 5 {
            assert_eq!(decoded, response);
        }
    }
}

#[test]
fn describe_log_dirs_v4_matches_kafka_protocol_0_18() {
    // Independent encode from kafka-protocol 0.18.0 (client encodes
    // the request; broker encodes the response). Apache JSON api 35
    // listeners broker only. This crate speaks 1–4. v5 is a named
    // STATUS hole. Not copied from AssignReplicasToDirs / PushTelemetry /
    // GetTelemetrySubscriptions / ListConfigResources / ListGroups
    // (top-level ErrorCode at bytes 4-5),
    // DescribeTopicPartitions / ShareGroupDescribe / DescribeGroups
    // (first-topic / first-group ErrorCode at bytes 5-6),
    // DeleteGroups (after GroupId at bytes 7-8),
    // DescribeShareGroupOffsets (first-group after GroupId and
    // Topics at bytes 8-9), AlterReplicaLogDirs / DescribeProducers
    // (first-partition ErrorCode at bytes 12-13), or
    // DescribeTopicPartitions first-partition (bytes 27-28).
    const REQ: &[u8] = &[0x02, 0x02, 0x74, 0x02, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00];
    const REQ_EMPTY: &[u8] = &[0x01, 0x00];
    const REQ_NULL: &[u8] = &[0x00, 0x00];
    // CLUSTER_AUTHORIZATION_FAILED (31). Empty-Results body is 8
    // bytes. Top-level ErrorCode is at bytes 4-5.
    const RESP_31: &[u8] = &[0x00, 0x00, 0x00, 0x00, 0x00, 0x1f, 0x01, 0x00];
    const RESP_EMPTY: &[u8] = &[0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x01, 0x00];
    let req = DescribeLogDirsRequest::new(Some(vec![DescribableLogDirTopic::new("t", vec![0])]));
    assert!(!req.is_all_topic_partitions());
    let mut buf = BytesMut::new();
    encode_describe_log_dirs_request(&mut buf, 4, &req).unwrap();
    assert_eq!(&buf[..], REQ);
    buf.clear();
    let empty = DescribeLogDirsRequest::new(Some(vec![]));
    assert!(!empty.is_all_topic_partitions());
    encode_describe_log_dirs_request(&mut buf, 4, &empty).unwrap();
    assert_eq!(&buf[..], REQ_EMPTY);
    buf.clear();
    let all = DescribeLogDirsRequest::new(None);
    assert!(all.is_all_topic_partitions());
    encode_describe_log_dirs_request(&mut buf, 4, &all).unwrap();
    assert_eq!(&buf[..], REQ_NULL);
    let resp = DescribeLogDirsResponse::new(crate::error::CLUSTER_AUTHORIZATION_FAILED, vec![]);
    buf.clear();
    encode_describe_log_dirs_response(&mut buf, 4, &resp).unwrap();
    assert_eq!(&buf[..], RESP_31);
    buf.clear();
    encode_describe_log_dirs_response(&mut buf, 4, &DescribeLogDirsResponse::new(0, vec![]))
        .unwrap();
    assert_eq!(&buf[..], RESP_EMPTY);
}

#[test]
fn describe_log_dirs_v1_is_classic_v2_omits_error_code() {
    const REQ_V1: &[u8] = &[
        0x00, 0x00, 0x00, 0x01, 0x00, 0x01, 0x74, 0x00, 0x00, 0x00, 0x01, 0x00, 0x00, 0x00, 0x00,
    ];
    const REQ_V1_EMPTY: &[u8] = &[0x00, 0x00, 0x00, 0x00];
    const REQ_V1_NULL: &[u8] = &[0xff, 0xff, 0xff, 0xff];
    const REQ_V2: &[u8] = &[0x02, 0x02, 0x74, 0x02, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00];
    const RESP_V1_EMPTY: &[u8] = &[0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00];
    const RESP_V2_EMPTY: &[u8] = &[0x00, 0x00, 0x00, 0x00, 0x01, 0x00];
    const RESP_V3_31: &[u8] = &[0x00, 0x00, 0x00, 0x00, 0x00, 0x1f, 0x01, 0x00];
    let req = DescribeLogDirsRequest::new(Some(vec![DescribableLogDirTopic::new("t", vec![0])]));
    let mut buf = BytesMut::new();
    encode_describe_log_dirs_request(&mut buf, 1, &req).unwrap();
    assert_eq!(&buf[..], REQ_V1);
    let mut cur = &buf[..];
    assert_eq!(decode_describe_log_dirs_request(&mut cur, 1).unwrap(), req);
    assert!(
        !cur.has_remaining(),
        "DescribeLogDirs v1 request leftover-empty"
    );
    buf.clear();
    encode_describe_log_dirs_request(&mut buf, 1, &DescribeLogDirsRequest::new(Some(vec![])))
        .unwrap();
    assert_eq!(&buf[..], REQ_V1_EMPTY);
    buf.clear();
    encode_describe_log_dirs_request(&mut buf, 1, &DescribeLogDirsRequest::new(None)).unwrap();
    assert_eq!(&buf[..], REQ_V1_NULL);
    buf.clear();
    encode_describe_log_dirs_request(&mut buf, 2, &req).unwrap();
    assert_eq!(&buf[..], REQ_V2, "v2 request matches v4 compact");
    buf.clear();
    encode_describe_log_dirs_request(&mut buf, 3, &req).unwrap();
    assert_eq!(&buf[..], REQ_V2, "v3 request matches v2");
    let resp31 = DescribeLogDirsResponse::new(crate::error::CLUSTER_AUTHORIZATION_FAILED, vec![]);
    buf.clear();
    encode_describe_log_dirs_response(&mut buf, 1, &resp31).unwrap();
    assert_eq!(&buf[..], RESP_V1_EMPTY, "v1 omits top-level ErrorCode");
    let mut cur = &buf[..];
    let got = decode_describe_log_dirs_response(&mut cur, 1).unwrap();
    assert!(!cur.has_remaining());
    assert_eq!(got.error_code, 0, "v1 decode fills ErrorCode 0");
    buf.clear();
    encode_describe_log_dirs_response(&mut buf, 2, &resp31).unwrap();
    assert_eq!(&buf[..], RESP_V2_EMPTY, "v2 omits top-level ErrorCode");
    assert_eq!(
        buf.len(),
        6,
        "v2 leftover-empty empty-Results is throttle + compact empty + tagged"
    );
    let b4 = buf.get(4).copied().unwrap();
    let b5 = buf.get(5).copied().unwrap();
    assert_ne!(
        i16::from_be_bytes([b4, b5]),
        crate::error::CLUSTER_AUTHORIZATION_FAILED,
        "v2 has no top-level ErrorCode at bytes 4-5"
    );
    let mut cur = &buf[..];
    let got = decode_describe_log_dirs_response(&mut cur, 2).unwrap();
    assert!(!cur.has_remaining());
    assert_eq!(got.error_code, 0, "v2 decode fills ErrorCode 0");
    buf.clear();
    encode_describe_log_dirs_response(&mut buf, 3, &resp31).unwrap();
    assert_eq!(&buf[..], RESP_V3_31, "v3 empty-Results matches v4");
    assert_ne!(REQ_V1, REQ_V2, "v2 must use compact arrays");
    assert_eq!(crate::protocol::api_keys::pick_version(1, 4, 1, 4), Some(4));
    assert_eq!(crate::protocol::api_keys::pick_version(1, 1, 1, 4), Some(1));
    assert_eq!(crate::protocol::api_keys::pick_version(1, 3, 1, 4), Some(3));
    assert_eq!(crate::protocol::api_keys::pick_version(0, 0, 1, 4), None);
    assert_eq!(crate::protocol::api_keys::pick_version(5, 5, 1, 4), None);
}

#[test]
fn describe_log_dirs_v3_omits_total_bytes() {
    let resp = DescribeLogDirsResponse::new(
        crate::error::CLUSTER_AUTHORIZATION_FAILED,
        vec![DescribeLogDirsResult::new(
            0,
            "/d",
            vec![DescribeLogDirsTopic::new(
                "t",
                vec![DescribeLogDirsPartition::new(0, 0, 0, false)],
            )],
            99,
            88,
        )],
    );
    let mut buf = BytesMut::new();
    encode_describe_log_dirs_response(&mut buf, 3, &resp).unwrap();
    assert_eq!(
        buf.len(),
        41,
        "v3 one-directory omits TotalBytes/UsableBytes (v4 is 57)"
    );
    let b4 = buf.get(4).copied().unwrap();
    let b5 = buf.get(5).copied().unwrap();
    assert_eq!(
        i16::from_be_bytes([b4, b5]),
        crate::error::CLUSTER_AUTHORIZATION_FAILED,
        "v3 top-level ErrorCode is at bytes 4-5"
    );
    let mut cur = &buf[..];
    let got = decode_describe_log_dirs_response(&mut cur, 3).unwrap();
    assert!(!cur.has_remaining());
    assert_eq!(got.error_code, crate::error::CLUSTER_AUTHORIZATION_FAILED);
    assert_eq!(got.results[0].log_dir, "/d");
    assert_eq!(
        got.results[0].total_bytes, -1,
        "v3 has no TotalBytes; decode fills -1"
    );
    assert_eq!(got.results[0].usable_bytes, -1);
    buf.clear();
    encode_describe_log_dirs_response(&mut buf, 2, &resp).unwrap();
    assert_eq!(
        buf.len(),
        39,
        "v2 one-directory omits top-level ErrorCode and TotalBytes"
    );
    let mut cur = &buf[..];
    let got = decode_describe_log_dirs_response(&mut cur, 2).unwrap();
    assert!(!cur.has_remaining());
    assert_eq!(got.error_code, 0, "v2 decode fills ErrorCode 0");
    assert_eq!(got.results[0].total_bytes, -1);
}

#[test]
fn describe_log_dirs_v4_roundtrip_is_leftover_empty() {
    let req = DescribeLogDirsRequest::new(Some(vec![DescribableLogDirTopic::new("t", vec![0])]));
    let mut buf = BytesMut::new();
    encode_describe_log_dirs_request(&mut buf, 4, &req).unwrap();
    let mut cur = &buf[..];
    assert_eq!(decode_describe_log_dirs_request(&mut cur, 4).unwrap(), req);
    assert!(
        !cur.has_remaining(),
        "DescribeLogDirs v4 request must be leftover-empty"
    );

    let resp = DescribeLogDirsResponse::new(
        0,
        vec![DescribeLogDirsResult::new(
            0,
            "/d",
            vec![DescribeLogDirsTopic::new(
                "t",
                vec![DescribeLogDirsPartition::new(0, 0, 0, false)],
            )],
            -1,
            -1,
        )],
    );
    buf.clear();
    encode_describe_log_dirs_response(&mut buf, 4, &resp).unwrap();
    let mut cur = &buf[..];
    assert_eq!(
        decode_describe_log_dirs_response(&mut cur, 4).unwrap(),
        resp
    );
    assert!(
        !cur.has_remaining(),
        "DescribeLogDirs v4 response must be leftover-empty"
    );

    buf.clear();
    encode_describe_log_dirs_request(&mut buf, 4, &DescribeLogDirsRequest::new(None)).unwrap();
    let mut cur = &buf[..];
    assert_eq!(
        decode_describe_log_dirs_request(&mut cur, 4).unwrap(),
        DescribeLogDirsRequest::new(None)
    );
    assert!(
        !cur.has_remaining(),
        "DescribeLogDirs v4 null-Topics request must be leftover-empty"
    );
}

#[test]
fn describe_log_dirs_top_level_error_code_is_at_bytes_4_5() {
    // Official v4 body: throttle INT32, then top-level ErrorCode
    // INT16 (versions 3+), then compact Results of {ErrorCode
    // INT16, LogDir, Topics, TotalBytes, UsableBytes, tagged}.
    // Measured independently from Apache DescribeLogDirsResponse.json
    // and a kafka-protocol 0.18.0 broker encode (`features =
    // ["broker"]`) on leftover-empty fixture throttle 0, empty
    // Results, error CLUSTER_AUTHORIZATION_FAILED (31). Do not
    // assume bytes 4-5 from AssignReplicasToDirs / PushTelemetry /
    // GetTelemetrySubscriptions / ListConfigResources / ListGroups,
    // bytes 5-6 from DescribeTopicPartitions / ShareGroupDescribe /
    // DescribeGroups / ConsumerGroupDescribe, bytes 7-8 from
    // DeleteGroups after GroupId, bytes 8-9 from
    // DescribeShareGroupOffsets first-group, bytes 12-13 from
    // AlterReplicaLogDirs / DescribeProducers first-partition,
    // bytes 27-28 from DescribeTopicPartitions first-partition, or
    // bytes 45-46 from AssignReplicasToDirs first-partition.
    // Official JSON lists no errorCodes; official handler writes
    // CLUSTER_AUTHORIZATION_FAILED (31) onto the top-level field
    // when KafkaApis authorization fails.
    let empty = DescribeLogDirsResponse::new(crate::error::CLUSTER_AUTHORIZATION_FAILED, vec![]);
    let mut buf = BytesMut::new();
    encode_describe_log_dirs_response(&mut buf, 4, &empty).unwrap();
    assert_eq!(
        buf.len(),
        8,
        "v4 leftover-empty empty-Results body is throttle + top-level INT16 + compact empty + tagged"
    );
    let b4 = buf.get(4).copied().unwrap();
    let b5 = buf.get(5).copied().unwrap();
    assert_eq!(
        i16::from_be_bytes([b4, b5]),
        crate::error::CLUSTER_AUTHORIZATION_FAILED,
        "v4 top-level ErrorCode must be the INT16 at bytes 4-5"
    );
    let b5b = buf.get(5).copied().unwrap();
    let b6 = buf.get(6).copied().unwrap();
    assert_ne!(
        i16::from_be_bytes([b5b, b6]),
        crate::error::CLUSTER_AUTHORIZATION_FAILED,
        "v4 ErrorCode is not a first-directory field at bytes 5-6"
    );
    assert!(
        buf.get(8).is_none(),
        "v4 leftover-empty empty-Results has no first-directory ErrorCode at bytes 7-8"
    );
    assert!(
        buf.get(12).is_none(),
        "v4 leftover-empty empty-Results is shorter than AlterReplicaLogDirs first-partition bytes 12-13"
    );
    let mut hits = 0u32;
    if buf.len() >= 2 {
        let end = buf.len().saturating_sub(1);
        let mut i = 0usize;
        while i < end {
            let lo = buf.get(i).copied().unwrap();
            let hi = buf.get(i.saturating_add(1)).copied().unwrap();
            if i16::from_be_bytes([lo, hi]) == crate::error::CLUSTER_AUTHORIZATION_FAILED {
                hits = hits.saturating_add(1);
                assert_eq!(i, 4, "i16=31 must hit only at byte 4");
            }
            i = i.saturating_add(1);
        }
    }
    assert_eq!(hits, 1, "i16=31 hits only at byte 4");
    let mut cur = &buf[..];
    assert_eq!(
        decode_describe_log_dirs_response(&mut cur, 4).unwrap(),
        empty
    );
    assert!(
        !cur.has_remaining(),
        "DescribeLogDirs v4 empty-Results body must be leftover-empty"
    );

    let resp = DescribeLogDirsResponse::new(
        crate::error::CLUSTER_AUTHORIZATION_FAILED,
        vec![DescribeLogDirsResult::new(
            0,
            "/d",
            vec![DescribeLogDirsTopic::new(
                "t",
                vec![DescribeLogDirsPartition::new(0, 0, 0, false)],
            )],
            -1,
            -1,
        )],
    );
    buf.clear();
    encode_describe_log_dirs_response(&mut buf, 4, &resp).unwrap();
    assert_eq!(
        buf.len(),
        57,
        "v4 one-directory body is throttle + top-level INT16 + results + dir + topic t + partition 0 + TotalBytes + UsableBytes + tagged"
    );
    let b4 = buf.get(4).copied().unwrap();
    let b5 = buf.get(5).copied().unwrap();
    assert_eq!(
        i16::from_be_bytes([b4, b5]),
        crate::error::CLUSTER_AUTHORIZATION_FAILED,
        "v4 top-level ErrorCode stays at bytes 4-5 when Results are present"
    );
    let b7 = buf.get(7).copied().unwrap();
    let b8 = buf.get(8).copied().unwrap();
    assert_eq!(
        i16::from_be_bytes([b7, b8]),
        0,
        "v4 first-directory ErrorCode is at bytes 7-8, not the hop/auth code"
    );
    let b5b = buf.get(5).copied().unwrap();
    let b6 = buf.get(6).copied().unwrap();
    assert_ne!(
        i16::from_be_bytes([b5b, b6]),
        crate::error::CLUSTER_AUTHORIZATION_FAILED,
        "v4 ErrorCode is not a first-directory field at bytes 5-6"
    );
    let b8b = buf.get(8).copied().unwrap();
    let b9 = buf.get(9).copied().unwrap();
    assert_ne!(
        i16::from_be_bytes([b8b, b9]),
        crate::error::CLUSTER_AUTHORIZATION_FAILED,
        "v4 ErrorCode is not at DescribeShareGroupOffsets first-group bytes 8-9"
    );
    let b12 = buf.get(12).copied().unwrap();
    let b13 = buf.get(13).copied().unwrap();
    assert_ne!(
        i16::from_be_bytes([b12, b13]),
        crate::error::CLUSTER_AUTHORIZATION_FAILED,
        "v4 ErrorCode is not a first-partition field at bytes 12-13"
    );
    assert!(
        buf.get(27).is_some(),
        "v4 one-directory body reaches DescribeTopicPartitions first-partition bytes 27-28 as OffsetLag, not ErrorCode"
    );
    let b27 = buf.get(27).copied().unwrap();
    let b28 = buf.get(28).copied().unwrap();
    assert_ne!(
        i16::from_be_bytes([b27, b28]),
        crate::error::CLUSTER_AUTHORIZATION_FAILED,
        "v4 ErrorCode is not at DescribeTopicPartitions first-partition bytes 27-28"
    );
    assert!(
        buf.get(45).is_some(),
        "v4 one-directory body reaches AssignReplicasToDirs first-partition bytes 45-46 as UsableBytes, not ErrorCode"
    );
    let b45 = buf.get(45).copied().unwrap();
    let b46 = buf.get(46).copied().unwrap();
    assert_ne!(
        i16::from_be_bytes([b45, b46]),
        crate::error::CLUSTER_AUTHORIZATION_FAILED,
        "v4 ErrorCode is not at AssignReplicasToDirs first-partition bytes 45-46"
    );
    let mut hits = 0u32;
    if buf.len() >= 2 {
        let end = buf.len().saturating_sub(1);
        let mut i = 0usize;
        while i < end {
            let lo = buf.get(i).copied().unwrap();
            let hi = buf.get(i.saturating_add(1)).copied().unwrap();
            if i16::from_be_bytes([lo, hi]) == crate::error::CLUSTER_AUTHORIZATION_FAILED {
                hits = hits.saturating_add(1);
                assert_eq!(i, 4, "i16=31 must hit only at byte 4");
            }
            i = i.saturating_add(1);
        }
    }
    assert_eq!(hits, 1, "i16=31 hits only at byte 4");
    let mut cur = &buf[..];
    assert_eq!(
        decode_describe_log_dirs_response(&mut cur, 4).unwrap(),
        resp
    );
    assert!(
        !cur.has_remaining(),
        "DescribeLogDirs v4 one-directory body must be leftover-empty"
    );
}

#[test]
fn describe_log_dirs_version_bounds_preserve_v4_layout() {
    // Kafka 4.3.1 extends the cap to v5; v0/v6 stay unsupported.
    // The older v4 layout must remain byte-identical.
    assert_eq!(crate::protocol::api_keys::pick_version(1, 5, 1, 5), Some(5));
    assert_eq!(crate::protocol::api_keys::pick_version(6, 6, 1, 5), None);
    let mut buf = BytesMut::new();
    let err = encode_describe_log_dirs_request(&mut buf, 6, &DescribeLogDirsRequest::new(None))
        .unwrap_err();
    assert!(
        err.to_string().contains("not implemented"),
        "v6 is not spoken, got {err}"
    );
    buf.clear();
    let err = encode_describe_log_dirs_request(&mut buf, 0, &DescribeLogDirsRequest::new(None))
        .unwrap_err();
    assert!(
        err.to_string().contains("not implemented"),
        "v0 is not spoken, got {err}"
    );
    let resp = DescribeLogDirsResponse::new(
        0,
        vec![DescribeLogDirsResult::new(
            0,
            "/d",
            vec![DescribeLogDirsTopic::new(
                "t",
                vec![DescribeLogDirsPartition::new(0, 0, 0, false)],
            )],
            -1,
            -1,
        )],
    );
    buf.clear();
    encode_describe_log_dirs_response(&mut buf, 4, &resp).unwrap();
    assert_eq!(
        buf.len(),
        57,
        "v4 one-directory leftover-empty has no extra directory field after UsableBytes"
    );
    let mut cur = &buf[..];
    assert_eq!(
        decode_describe_log_dirs_response(&mut cur, 4).unwrap(),
        resp
    );
    assert!(
        !cur.has_remaining(),
        "v4 body must be leftover-empty; a later-version directory field would leave leftover"
    );
}
