use super::*;
use std::collections::HashMap;

#[test]
fn alter_partition_reassignments_response_error_counts_matches_java() {
    let empty = AlterPartitionReassignmentsResponse::new(0, None, vec![]);
    assert_eq!(empty.error_counts(), HashMap::from([(0, 1)]));
    assert!(AlterPartitionReassignmentsResponse::should_client_throttle(
        0
    ));
    assert!(AlterPartitionReassignmentsResponse::should_client_throttle(
        1
    ));
    let counts = AlterPartitionReassignmentsResponse::new(
        0,
        None,
        vec![
            ReassignmentTopicResult::new(
                "ok",
                vec![
                    ReassignmentPartitionResult::error(0, 0),
                    ReassignmentPartitionResult::error(1, crate::error::NOT_CONTROLLER),
                ],
            ),
            ReassignmentTopicResult::new("ok2", vec![ReassignmentPartitionResult::error(0, 0)]),
        ],
    )
    .error_counts();
    assert_eq!(
        counts,
        HashMap::from([(0, 3), (crate::error::NOT_CONTROLLER, 1),])
    );
    let top = AlterPartitionReassignmentsResponse::new(crate::error::NOT_CONTROLLER, None, vec![]);
    assert_eq!(
        top.error_counts(),
        HashMap::from([(crate::error::NOT_CONTROLLER, 1)])
    );
}

#[test]
fn list_partition_reassignments_response_error_counts_matches_java() {
    // Java ListPartitionReassignmentsResponse.errorCounts:
    // errorCounts(Errors.forCode(data.errorCode())), including NONE
    // (AbstractResponse.errorCounts is Collections.singletonMap).
    // Official Java ListPartitionReassignmentsResponse.errorCounts.
    // Java ListPartitionReassignmentsResponse has no error() helper
    // (crate error() is getErrorResponse). Topics / partitions are
    // not counted. This is not AlterPartitionReassignments
    // errorCounts / ListPartitionReassignmentsResponse.error.
    let topics = vec![OngoingTopicReassignment::new(
        "t",
        vec![OngoingPartitionReassignment::new(0)],
    )];
    assert_eq!(
        ListPartitionReassignmentsResponse::new(0, None, topics.clone()).error_counts(),
        HashMap::from([(0, 1)]),
        "NONE is a singleton 1, not an empty map"
    );
    assert_eq!(
        ListPartitionReassignmentsResponse::new(
            crate::error::NOT_CONTROLLER,
            None,
            topics.clone(),
        )
        .error_counts(),
        HashMap::from([(crate::error::NOT_CONTROLLER, 1)])
    );
    let mut resp = BytesMut::new();
    encode_list_partition_reassignments_response(
        &mut resp,
        &ListPartitionReassignmentsResponse::new(crate::error::NOT_CONTROLLER, None, topics),
    )
    .unwrap();
    let mut cur = &resp[..];
    let decoded = decode_list_partition_reassignments_response(&mut cur).unwrap();
    assert_eq!(
        decoded.error_counts(),
        HashMap::from([(crate::error::NOT_CONTROLLER, 1)]),
        "ListPartitionReassignments v0 errorCounts must count the decoded code"
    );
    assert!(
        cur.is_empty(),
        "ListPartitionReassignments v0 errorCounts leftover-empty; leftover {} bytes",
        cur.len()
    );
}

#[test]
fn alter_partition_reassignments_response_throttle_time_ms_matches_java() {
    // Kafka 4.0.0 AlterPartitionReassignmentsResponse.json ThrottleTimeMs
    // is versions 0+ (INT32 on the spoken v0; first field). Official
    // Java AlterPartitionReassignmentsRequest.getErrorResponse /
    // AlterPartitionReassignmentsResponse.throttleTimeMs set / read it.
    // Encode writes AlterPartitionReassignmentsResponse.throttle_time_ms
    // (JSON default 0; AlterPartitionReassignmentsResponse::new /
    // AlterPartitionReassignmentsResponse::error fill 0).
    // shouldClientThrottle is always true (not KIP-219 v1+). This
    // crate speaks v0 only. Empty-results only one version. This is
    // not IncrementalAlterConfigs ThrottleTimeMs.
    let zero = AlterPartitionReassignmentsResponse::new(0, None, vec![]);
    let mut with = zero.clone();
    with.throttle_time_ms = 3_600_000;
    let mut buf = BytesMut::new();
    encode_alter_partition_reassignments_response(&mut buf, &with).unwrap();
    let mut cur = buf.as_ref();
    let got = decode_alter_partition_reassignments_response(&mut cur).unwrap();
    assert_eq!(got, with);
    assert_eq!(got.throttle_time_ms, 3_600_000);
    assert_eq!(got.throttle_time_ms(), 3_600_000);
    assert!(
        cur.is_empty(),
        "AlterPartitionReassignments v0 ThrottleTimeMs leftover-empty"
    );

    let mut with_buf = BytesMut::new();
    encode_alter_partition_reassignments_response(&mut with_buf, &with).unwrap();
    let mut zero_buf = BytesMut::new();
    encode_alter_partition_reassignments_response(&mut zero_buf, &zero).unwrap();
    assert_ne!(
        &with_buf[..],
        &zero_buf[..],
        "v0 ThrottleTimeMs is not always the JSON default 0"
    );
    assert_eq!(
        zero.throttle_time_ms, 0,
        "AlterPartitionReassignmentsResponse::new still fills ThrottleTimeMs 0"
    );
    let err = AlterPartitionReassignmentsResponse::error(crate::error::NOT_CONTROLLER, &[]);
    assert_eq!(
        err.throttle_time_ms, 0,
        "AlterPartitionReassignmentsResponse::error still fills ThrottleTimeMs 0"
    );
}

#[test]
fn alter_partition_reassignments_request_round_trips() {
    let topics = vec![ReassignableTopic::new(
        "orders",
        vec![
            ReassignablePartition::new(0, Some(vec![1, 2])),
            ReassignablePartition::new(1, None),
        ],
    )];
    let request = AlterPartitionReassignmentsRequestData {
        timeout_ms: 5_000,
        allow_replication_factor_change: true,
        topics: topics.clone(),
    };
    for version in [0_i16, 1] {
        let mut buf = BytesMut::new();
        encode_alter_partition_reassignments_request_data(&mut buf, version, &request).unwrap();
        let mut cur = &buf[..];
        let decoded = decode_alter_partition_reassignments_request_data(&mut cur, version).unwrap();
        assert!(cur.is_empty());
        assert_eq!(decoded, request);
    }
}

#[test]
fn alter_partition_reassignments_response_round_trips() {
    let response = AlterPartitionReassignmentsResponse {
        throttle_time_ms: 12,
        error_code: 0,
        error_message: Some("moved".into()),
        results: vec![ReassignmentTopicResult::new(
            "orders",
            vec![
                ReassignmentPartitionResult {
                    partition_index: 0,
                    error_code: 0,
                    error_message: None,
                },
                ReassignmentPartitionResult {
                    partition_index: 1,
                    error_code: 3,
                    error_message: Some("busy".into()),
                },
            ],
        )],
    };
    for version in [0_i16, 1] {
        let data = AlterPartitionReassignmentsResponseData {
            response: response.clone(),
            allow_replication_factor_change: true,
        };
        let mut buf = BytesMut::new();
        encode_alter_partition_reassignments_response_data(&mut buf, version, &data).unwrap();
        let mut cur = &buf[..];
        let decoded =
            decode_alter_partition_reassignments_response_data(&mut cur, version).unwrap();
        assert!(cur.is_empty());
        assert_eq!(decoded.response, response);
        assert!(decoded.allow_replication_factor_change);
    }
}

#[test]
fn alter_partition_reassignments_v0_roundtrip_is_leftover_empty() {
    let topics = vec![ReassignableTopic::new(
        "t",
        vec![
            ReassignablePartition::new(0, Some(vec![1, 2])),
            ReassignablePartition::new(1, None),
        ],
    )];
    let mut buf = BytesMut::new();
    encode_alter_partition_reassignments_request(&mut buf, 10_000, &topics).unwrap();
    let mut cur = &buf[..];
    let (timeout, got) = decode_alter_partition_reassignments_request(&mut cur).unwrap();
    assert_eq!(timeout, 10_000);
    assert_eq!(got, topics);
    assert!(
        !cur.has_remaining(),
        "AlterPartitionReassignments v0 request must be leftover-empty"
    );

    let resp = AlterPartitionReassignmentsResponse::new(
        0,
        None,
        vec![ReassignmentTopicResult {
            name: "t".into(),
            partitions: vec![
                ReassignmentPartitionResult {
                    partition_index: 0,
                    error_code: 0,
                    error_message: None,
                },
                ReassignmentPartitionResult {
                    partition_index: 1,
                    error_code: 0,
                    error_message: None,
                },
            ],
        }],
    );
    buf.clear();
    encode_alter_partition_reassignments_response(&mut buf, &resp).unwrap();
    let mut cur = &buf[..];
    assert_eq!(
        decode_alter_partition_reassignments_response(&mut cur).unwrap(),
        resp
    );
    assert!(
        !cur.has_remaining(),
        "AlterPartitionReassignments v0 response must be leftover-empty"
    );

    let topic = ReassignableTopic::new(
        "t",
        vec![
            ReassignablePartition::new(0, Some(vec![1, 2])),
            ReassignablePartition::new(3, None),
        ],
    );
    assert_eq!(topic.name(), "t");
    let first_req = topic.partitions().first().expect("request partition");
    assert_eq!(first_req.partition_index(), 0);
    assert_eq!(first_req.replicas(), Some(&[1, 2][..]));
    let topic_err = topic.error_result(crate::error::NOT_CONTROLLER);
    assert_eq!(
        topic_err,
        ReassignmentTopicResult::new(
            "t",
            vec![
                ReassignmentPartitionResult::error(0, crate::error::NOT_CONTROLLER),
                ReassignmentPartitionResult::error(3, crate::error::NOT_CONTROLLER),
            ],
        )
    );
    let first = topic_err.partitions().first().expect("error partition");
    assert_eq!(first.partition_index(), 0);
    assert_eq!(first.error_code(), crate::error::NOT_CONTROLLER);
    assert!(first.error_message().is_none());
    let err = AlterPartitionReassignmentsResponse::error(
        crate::error::NOT_CONTROLLER,
        std::slice::from_ref(&topic),
    );
    assert_eq!(err.error_code(), crate::error::NOT_CONTROLLER);
    assert!(err.error_message().is_none());
    assert_eq!(err.results(), std::slice::from_ref(&topic_err));
    buf.clear();
    encode_alter_partition_reassignments_response(&mut buf, &err).unwrap();
    let mut cur = buf.as_ref();
    assert_eq!(
        decode_alter_partition_reassignments_response(&mut cur).unwrap(),
        err
    );
    assert!(
        !cur.has_remaining(),
        "AlterPartitionReassignments getErrorResponse leftover-empty; leftover {} bytes",
        cur.remaining()
    );
}

#[test]
fn alter_partition_reassignments_not_controller_is_at_byte_four() {
    let resp = AlterPartitionReassignmentsResponse::new(
        crate::error::NOT_CONTROLLER,
        Some("Not controller".into()),
        Vec::new(),
    );
    let mut buf = BytesMut::new();
    encode_alter_partition_reassignments_response(&mut buf, &resp).unwrap();
    let b4 = buf.get(4).copied().unwrap();
    let b5 = buf.get(5).copied().unwrap();
    assert_eq!(
        i16::from_be_bytes([b4, b5]),
        crate::error::NOT_CONTROLLER,
        "v0 throttle then top-level error must be 41 at bytes 4-5"
    );
    let mut cur = &buf[..];
    assert_eq!(
        decode_alter_partition_reassignments_response(&mut cur).unwrap(),
        resp
    );
    assert!(
        !cur.has_remaining(),
        "AlterPartitionReassignments v0 NOT_CONTROLLER must be leftover-empty"
    );
}

#[test]
fn list_partition_reassignments_response_throttle_time_ms_matches_java() {
    // Kafka 4.0.0 ListPartitionReassignmentsResponse.json ThrottleTimeMs
    // is versions 0+ (INT32 on the spoken v0; first field). Official
    // Java ListPartitionReassignmentsRequest.getErrorResponse /
    // ListPartitionReassignmentsResponse.throttleTimeMs set / read it.
    // Encode writes ListPartitionReassignmentsResponse.throttle_time_ms
    // (JSON default 0; ListPartitionReassignmentsResponse::new /
    // ListPartitionReassignmentsResponse::error fill 0).
    // shouldClientThrottle is always true (not KIP-219 v1+). This
    // crate speaks v0 only. Empty-topics only one version. This is
    // not AlterPartitionReassignments ThrottleTimeMs.
    let zero = ListPartitionReassignmentsResponse::new(0, None, vec![]);
    let mut with = zero.clone();
    with.throttle_time_ms = 3_600_000;
    let mut buf = BytesMut::new();
    encode_list_partition_reassignments_response(&mut buf, &with).unwrap();
    let mut cur = buf.as_ref();
    let got = decode_list_partition_reassignments_response(&mut cur).unwrap();
    assert_eq!(got, with);
    assert_eq!(got.throttle_time_ms, 3_600_000);
    assert_eq!(got.throttle_time_ms(), 3_600_000);
    assert!(
        cur.is_empty(),
        "ListPartitionReassignments v0 ThrottleTimeMs leftover-empty"
    );

    let mut with_buf = BytesMut::new();
    encode_list_partition_reassignments_response(&mut with_buf, &with).unwrap();
    let mut zero_buf = BytesMut::new();
    encode_list_partition_reassignments_response(&mut zero_buf, &zero).unwrap();
    assert_ne!(
        &with_buf[..],
        &zero_buf[..],
        "v0 ThrottleTimeMs is not always the JSON default 0"
    );
    assert_eq!(
        zero.throttle_time_ms, 0,
        "ListPartitionReassignmentsResponse::new still fills ThrottleTimeMs 0"
    );
    let err = ListPartitionReassignmentsResponse::error(crate::error::NOT_CONTROLLER, None);
    assert_eq!(
        err.throttle_time_ms, 0,
        "ListPartitionReassignmentsResponse::error still fills ThrottleTimeMs 0"
    );
}

#[test]
fn list_partition_reassignments_request_round_trips() {
    let topics = vec![
        ListReassignmentTopic::new("orders", vec![0, 1]),
        ListReassignmentTopic::new("payments", vec![]),
    ];
    for listed in [None, Some(topics.as_slice())] {
        let mut buf = BytesMut::new();
        encode_list_partition_reassignments_request(&mut buf, 5_000, listed).unwrap();
        let mut cur = &buf[..];
        let (timeout, decoded) = decode_list_partition_reassignments_request(&mut cur).unwrap();
        assert!(cur.is_empty());
        assert_eq!(timeout, 5_000);
        assert_eq!(decoded.as_deref(), listed);
    }
}

#[test]
fn list_partition_reassignments_response_round_trips() {
    let response = ListPartitionReassignmentsResponse {
        throttle_time_ms: 12,
        error_code: 0,
        error_message: Some("listing".into()),
        topics: vec![OngoingTopicReassignment::new(
            "orders",
            vec![OngoingPartitionReassignment {
                partition_index: 0,
                replicas: vec![1, 2],
                adding_replicas: vec![2],
                removing_replicas: vec![3],
            }],
        )],
    };
    let mut buf = BytesMut::new();
    encode_list_partition_reassignments_response(&mut buf, &response).unwrap();
    let mut cur = &buf[..];
    let decoded = decode_list_partition_reassignments_response(&mut cur).unwrap();
    assert!(cur.is_empty());
    assert_eq!(decoded, response);
}

#[test]
fn list_partition_reassignments_v0_roundtrip_is_leftover_empty() {
    assert!(ListPartitionReassignmentsResponse::should_client_throttle(
        0
    ));
    let topics = vec![ListReassignmentTopic::new("t", vec![0, 1])];
    let mut buf = BytesMut::new();
    encode_list_partition_reassignments_request(&mut buf, 10_000, Some(&topics)).unwrap();
    let mut cur = &buf[..];
    let (timeout, got) = decode_list_partition_reassignments_request(&mut cur).unwrap();
    assert_eq!(timeout, 10_000);
    assert_eq!(got.as_deref(), Some(topics.as_slice()));
    assert!(
        !cur.has_remaining(),
        "ListPartitionReassignments v0 request must be leftover-empty"
    );

    buf.clear();
    encode_list_partition_reassignments_request(&mut buf, 5_000, None).unwrap();
    let mut cur = &buf[..];
    let (timeout, got) = decode_list_partition_reassignments_request(&mut cur).unwrap();
    assert_eq!(timeout, 5_000);
    assert_eq!(got, None);
    assert!(
        !cur.has_remaining(),
        "ListPartitionReassignments v0 null-topics request must be leftover-empty"
    );

    let resp = ListPartitionReassignmentsResponse::new(
        0,
        None,
        vec![OngoingTopicReassignment {
            name: "t".into(),
            partitions: vec![OngoingPartitionReassignment {
                partition_index: 0,
                replicas: vec![1, 2, 3],
                adding_replicas: vec![3],
                removing_replicas: vec![1],
            }],
        }],
    );
    buf.clear();
    encode_list_partition_reassignments_response(&mut buf, &resp).unwrap();
    let mut cur = &buf[..];
    assert_eq!(
        decode_list_partition_reassignments_response(&mut cur).unwrap(),
        resp
    );
    assert!(
        !cur.has_remaining(),
        "ListPartitionReassignments v0 response must be leftover-empty"
    );

    let topic = ListReassignmentTopic::new("t", vec![0, 3]);
    assert_eq!(topic.name(), "t");
    assert_eq!(topic.partition_indexes(), &[0, 3]);
    let topic_err = topic.error_result();
    assert_eq!(
        topic_err,
        OngoingTopicReassignment::new(
            "t",
            vec![
                OngoingPartitionReassignment::new(0),
                OngoingPartitionReassignment::new(3),
            ],
        )
    );
    let first = topic_err.partitions().first().expect("error partition");
    assert_eq!(first.partition_index(), 0);
    assert!(first.replicas().is_empty());
    assert!(first.adding_replicas().is_empty());
    assert!(first.removing_replicas().is_empty());
    let err = ListPartitionReassignmentsResponse::error(
        crate::error::NOT_CONTROLLER,
        Some(std::slice::from_ref(&topic)),
    );
    assert_eq!(err.error_code(), crate::error::NOT_CONTROLLER);
    assert!(err.error_message().is_none());
    assert_eq!(err.topics(), std::slice::from_ref(&topic_err));
    buf.clear();
    encode_list_partition_reassignments_response(&mut buf, &err).unwrap();
    let mut cur = buf.as_ref();
    assert_eq!(
        decode_list_partition_reassignments_response(&mut cur).unwrap(),
        err
    );
    assert!(
        !cur.has_remaining(),
        "ListPartitionReassignments getErrorResponse leftover-empty; leftover {} bytes",
        cur.remaining()
    );
    let none = ListPartitionReassignmentsResponse::error(crate::error::NOT_CONTROLLER, None);
    assert!(none.topics().is_empty());
    buf.clear();
    encode_list_partition_reassignments_response(&mut buf, &none).unwrap();
    let mut cur = buf.as_ref();
    assert_eq!(
        decode_list_partition_reassignments_response(&mut cur).unwrap(),
        none
    );
    assert!(
        !cur.has_remaining(),
        "ListPartitionReassignments getErrorResponse null Topics leftover-empty; leftover {} bytes",
        cur.remaining()
    );
}

#[test]
fn list_partition_reassignments_not_controller_is_at_byte_four() {
    // Official v0 body: throttle_time_ms INT32, then error_code INT16.
    // That is the same field order as AlterPartitionReassignments v0,
    // verified from the Apache JSON (not copied from Alter).
    let resp = ListPartitionReassignmentsResponse::new(
        crate::error::NOT_CONTROLLER,
        Some("Not controller".into()),
        Vec::new(),
    );
    let mut buf = BytesMut::new();
    encode_list_partition_reassignments_response(&mut buf, &resp).unwrap();
    let b4 = buf.get(4).copied().unwrap();
    let b5 = buf.get(5).copied().unwrap();
    assert_eq!(
        i16::from_be_bytes([b4, b5]),
        crate::error::NOT_CONTROLLER,
        "v0 throttle then top-level error must be 41 at bytes 4-5"
    );
    let mut cur = &buf[..];
    assert_eq!(
        decode_list_partition_reassignments_response(&mut cur).unwrap(),
        resp
    );
    assert!(
        !cur.has_remaining(),
        "ListPartitionReassignments v0 NOT_CONTROLLER must be leftover-empty"
    );
}
