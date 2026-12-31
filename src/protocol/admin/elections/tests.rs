use super::*;
use std::collections::HashMap;

fn elect_leaders_partition(
    partition_id: i32,
    error_code: i16,
    error_message: Option<&str>,
) -> ElectLeadersPartitionResult {
    ElectLeadersPartitionResult {
        partition_id,
        error_code,
        error_message: error_message.map(str::to_owned),
    }
}

#[test]
fn elect_leaders_request_round_trips() {
    let listed = ElectLeadersRequest {
        election_type: ELECTION_UNCLEAN,
        topics: Some(vec![ElectLeadersTopic {
            topic: "orders".into(),
            partitions: vec![0, 1],
        }]),
        timeout_ms: 1_000,
    };
    let all = ElectLeadersRequest {
        election_type: ELECTION_PREFERRED,
        topics: None,
        timeout_ms: 1_000,
    };
    for version in [0_i16, 1, 2] {
        for request in [&listed, &all] {
            let mut buf = BytesMut::new();
            encode_elect_leaders_request(&mut buf, version, request).unwrap();
            let mut cur = &buf[..];
            let decoded = decode_elect_leaders_request(&mut cur, version).unwrap();
            assert!(cur.is_empty());
            assert_eq!(decoded.topics, request.topics);
            assert_eq!(decoded.timeout_ms, 1_000);
            if version >= 1 {
                assert_eq!(decoded.election_type, request.election_type);
            }
        }
    }
}

#[test]
fn elect_leaders_response_round_trips() {
    let response = ElectLeadersResponse {
        throttle_time_ms: 12,
        error_code: 7,
        results: vec![ElectLeadersResult {
            topic: "orders".into(),
            partitions: vec![
                ElectLeadersPartitionResult {
                    partition_id: 0,
                    error_code: 0,
                    error_message: None,
                },
                ElectLeadersPartitionResult {
                    partition_id: 1,
                    error_code: 3,
                    error_message: Some("busy".into()),
                },
            ],
        }],
    };
    for version in [0_i16, 1, 2] {
        let mut buf = BytesMut::new();
        encode_elect_leaders_response(&mut buf, version, &response).unwrap();
        let mut cur = &buf[..];
        let decoded = decode_elect_leaders_response(&mut cur, version).unwrap();
        assert!(cur.is_empty());
        assert_eq!(decoded.results, response.results);
        assert_eq!(decoded.throttle_time_ms, 12);
        if version >= 1 {
            assert_eq!(decoded.error_code, 7);
        }
    }
}

#[test]
fn elect_leaders_v0_matches_apache_fixtures() {
    // Independent encode from pinned Apache kafka-clients 4.1.0
    // message classes (byte-identical under 3.9.1). Official JSON
    // api 43 validVersions 0-2, flexibleVersions 2+. v0 has no
    // ElectionType and no top-level ErrorCode. Null TopicPartitions
    // elects leaders for all partitions.
    const REQ: &[u8] = include_bytes!(
        "../../../../tests/fixtures/protocol_oracles/elect_leaders_v0_classic_request.bin"
    );
    const RESP: &[u8] = include_bytes!(
        "../../../../tests/fixtures/protocol_oracles/elect_leaders_v0_classic_response.bin"
    );
    let mut cur = REQ;
    let req = decode_elect_leaders_request(&mut cur, 0).unwrap();
    assert_eq!(
        req,
        ElectLeadersRequest {
            election_type: ELECTION_PREFERRED,
            topics: None,
            timeout_ms: 60_000,
        }
    );
    assert!(
        !cur.has_remaining(),
        "ElectLeaders v0 request must be leftover-empty"
    );
    let mut buf = BytesMut::new();
    encode_elect_leaders_request(&mut buf, 0, &req).unwrap();
    assert_eq!(&buf[..], REQ);

    let mut cur = RESP;
    let resp = decode_elect_leaders_response(&mut cur, 0).unwrap();
    assert_eq!(resp.throttle_time_ms(), 10);
    assert_eq!(resp.error_code(), 0);
    assert_eq!(
        resp.results,
        vec![ElectLeadersResult {
            topic: "elect-topic-0".into(),
            partitions: vec![
                elect_leaders_partition(0, 0, None),
                elect_leaders_partition(1, 3, Some("unknown topic")),
            ],
        }]
    );
    assert!(
        !cur.has_remaining(),
        "ElectLeaders v0 response must be leftover-empty"
    );
    buf.clear();
    encode_elect_leaders_response(&mut buf, 0, &resp).unwrap();
    assert_eq!(&buf[..], RESP);
}

#[test]
fn elect_leaders_v1_matches_apache_fixtures() {
    // Independent encode from pinned Apache kafka-clients 4.1.0
    // message classes (byte-identical under 3.9.1). v1 adds
    // ElectionType (KIP-460) and the top-level ErrorCode. UNCLEAN
    // elects the first live replica when no ISR remains.
    const REQ: &[u8] = include_bytes!(
        "../../../../tests/fixtures/protocol_oracles/elect_leaders_v1_election_type_request.bin"
    );
    const RESP: &[u8] = include_bytes!(
        "../../../../tests/fixtures/protocol_oracles/elect_leaders_v1_election_type_response.bin"
    );
    let mut cur = REQ;
    let req = decode_elect_leaders_request(&mut cur, 1).unwrap();
    assert_eq!(
        req,
        ElectLeadersRequest {
            election_type: ELECTION_UNCLEAN,
            topics: Some(vec![ElectLeadersTopic::new("elect-topic-1", vec![0, 2])]),
            timeout_ms: 5_000,
        }
    );
    assert!(
        !cur.has_remaining(),
        "ElectLeaders v1 request must be leftover-empty"
    );
    let mut buf = BytesMut::new();
    encode_elect_leaders_request(&mut buf, 1, &req).unwrap();
    assert_eq!(&buf[..], REQ);

    let mut cur = RESP;
    let resp = decode_elect_leaders_response(&mut cur, 1).unwrap();
    assert_eq!(resp.throttle_time_ms(), 42);
    assert_eq!(resp.error_code(), 0);
    assert_eq!(
        resp.results,
        vec![ElectLeadersResult {
            topic: "elect-topic-1".into(),
            partitions: vec![
                elect_leaders_partition(0, 0, None),
                elect_leaders_partition(2, 84, Some("election not needed")),
            ],
        }]
    );
    assert!(
        !cur.has_remaining(),
        "ElectLeaders v1 response must be leftover-empty"
    );
    buf.clear();
    encode_elect_leaders_response(&mut buf, 1, &resp).unwrap();
    assert_eq!(&buf[..], RESP);
}

#[test]
fn elect_leaders_v2_matches_apache_fixtures() {
    // Independent encode from pinned Apache kafka-clients 4.1.0
    // message classes (byte-identical under 3.9.1). v2 is the first
    // flexible version: compact strings/arrays plus tagged fields.
    // A compact null TopicPartitions (single 0x00) is `None`.
    const REQ: &[u8] = include_bytes!(
        "../../../../tests/fixtures/protocol_oracles/elect_leaders_v2_flexible_request.bin"
    );
    const RESP: &[u8] = include_bytes!(
        "../../../../tests/fixtures/protocol_oracles/elect_leaders_v2_flexible_response.bin"
    );
    let mut cur = REQ;
    let req = decode_elect_leaders_request(&mut cur, 2).unwrap();
    assert_eq!(
        req,
        ElectLeadersRequest {
            election_type: ELECTION_PREFERRED,
            topics: None,
            timeout_ms: 30_000,
        }
    );
    assert!(
        !cur.has_remaining(),
        "ElectLeaders v2 request must be leftover-empty"
    );
    let mut buf = BytesMut::new();
    encode_elect_leaders_request(&mut buf, 2, &req).unwrap();
    assert_eq!(&buf[..], REQ);

    let mut cur = RESP;
    let resp = decode_elect_leaders_response(&mut cur, 2).unwrap();
    assert_eq!(resp.throttle_time_ms(), 42);
    assert_eq!(resp.error_code(), 0);
    assert_eq!(
        resp.results,
        vec![ElectLeadersResult {
            topic: "elect-topic-2".into(),
            partitions: vec![
                elect_leaders_partition(0, 0, None),
                elect_leaders_partition(1, 3, Some("unknown topic")),
            ],
        }]
    );
    assert!(
        !cur.has_remaining(),
        "ElectLeaders v2 response must be leftover-empty"
    );
    buf.clear();
    encode_elect_leaders_response(&mut buf, 2, &resp).unwrap();
    assert_eq!(&buf[..], RESP);
}

#[test]
fn elect_leaders_empty_topics_roundtrip_is_leftover_empty() {
    // `Some(vec![])` is an explicitly empty election set (Java
    // default, not null) and must survive the round trip as
    // `Some`, distinct from the null (elect-all) form.
    for version in 0..=2 {
        let req = ElectLeadersRequest {
            election_type: ELECTION_PREFERRED,
            topics: Some(Vec::new()),
            timeout_ms: ELECT_LEADERS_DEFAULT_TIMEOUT_MS,
        };
        let mut buf = BytesMut::new();
        encode_elect_leaders_request(&mut buf, version, &req).unwrap();
        let mut cur = &buf[..];
        assert_eq!(
            decode_elect_leaders_request(&mut cur, version).unwrap(),
            req
        );
        assert!(
            !cur.has_remaining(),
            "ElectLeaders v{version} empty-topics request must be leftover-empty"
        );
    }
}

#[test]
fn elect_leaders_error_response_matches_named_results() {
    let topics = [
        ElectLeadersTopic::new("orders-topic-name-is-long", vec![0, 2]),
        ElectLeadersTopic::new("t", Vec::new()),
    ];
    for version in 0..=2 {
        for throttle in [0_i32, 12] {
            for message in [None, Some("Not controller")] {
                let results: Vec<ElectLeadersResult> = topics
                    .iter()
                    .map(|topic| ElectLeadersResult {
                        topic: topic.topic.clone(),
                        partitions: topic
                            .partitions
                            .iter()
                            .map(|partition_id| ElectLeadersPartitionResult {
                                partition_id: *partition_id,
                                error_code: crate::error::NOT_CONTROLLER,
                                error_message: message.map(str::to_owned),
                            })
                            .collect(),
                    })
                    .collect();
                let mut expected = BytesMut::new();
                encode_elect_leaders_response_with_throttle(
                    &mut expected,
                    version,
                    &ElectLeadersResponse {
                        throttle_time_ms: throttle,
                        error_code: crate::error::NOT_CONTROLLER,
                        results,
                    },
                )
                .unwrap();
                let mut got = BytesMut::new();
                ElectLeadersRequest::error_response(
                    &mut got,
                    version,
                    Some(&topics),
                    crate::error::NOT_CONTROLLER,
                    message,
                    throttle,
                )
                .unwrap();
                assert_eq!(
                    got.as_ref(),
                    expected.as_ref(),
                    "version {version} throttle {throttle} message {message:?}"
                );
            }
        }
    }
    let mut empty = BytesMut::new();
    ElectLeadersRequest::error_response(&mut empty, 2, None, 41, None, 1).unwrap();
    let mut expected_empty = BytesMut::new();
    encode_elect_leaders_response(
        &mut expected_empty,
        2,
        &ElectLeadersResponse {
            throttle_time_ms: 1,
            error_code: 41,
            results: Vec::new(),
        },
    )
    .unwrap();
    assert_eq!(empty.as_ref(), expected_empty.as_ref());
    assert!(ElectLeadersRequest::error_response(
        &mut BytesMut::new(),
        3,
        Some(&topics),
        41,
        None,
        0
    )
    .is_err());
}

#[test]
fn elect_leaders_error_response_matches_java() {
    // Java `ElectLeadersRequest.getErrorResponse`: every requested
    // partition carries the error (code plus `ApiError.message`);
    // the top-level code matches on v1+. Null TopicPartitions
    // yields empty results. Below v1 the top-level ErrorCode is
    // omitted from the wire even when non-zero.
    let topics = [ElectLeadersTopic::new("elect-topic-1", vec![0, 2])];
    for version in 1..=2 {
        let mut buf = BytesMut::new();
        ElectLeadersRequest::error_response(
            &mut buf,
            version,
            Some(&topics),
            crate::error::NOT_CONTROLLER,
            Some("Not controller"),
            7,
        )
        .unwrap();
        let mut cur = &buf[..];
        let resp = decode_elect_leaders_response(&mut cur, version).unwrap();
        assert_eq!(resp.throttle_time_ms(), 7);
        assert_eq!(resp.error_code(), crate::error::NOT_CONTROLLER);
        assert_eq!(
            resp.results,
            vec![ElectLeadersResult {
                topic: "elect-topic-1".into(),
                partitions: vec![
                    elect_leaders_partition(
                        0,
                        crate::error::NOT_CONTROLLER,
                        Some("Not controller")
                    ),
                    elect_leaders_partition(
                        2,
                        crate::error::NOT_CONTROLLER,
                        Some("Not controller")
                    ),
                ],
            }]
        );
        assert!(
            !cur.has_remaining(),
            "ElectLeaders v{version} error response must be leftover-empty"
        );
    }

    let mut buf = BytesMut::new();
    ElectLeadersRequest::error_response(&mut buf, 2, None, crate::error::NOT_CONTROLLER, None, 0)
        .unwrap();
    let mut cur = &buf[..];
    let resp = decode_elect_leaders_response(&mut cur, 2).unwrap();
    assert_eq!(
        resp,
        ElectLeadersResponse::new(0, crate::error::NOT_CONTROLLER, Vec::new()),
        "null TopicPartitions yields empty results with the top-level code"
    );

    let mut buf = BytesMut::new();
    ElectLeadersRequest::error_response(
        &mut buf,
        0,
        Some(&topics),
        crate::error::NOT_CONTROLLER,
        None,
        0,
    )
    .unwrap();
    let mut cur = &buf[..];
    let resp = decode_elect_leaders_response(&mut cur, 0).unwrap();
    assert_eq!(
        resp.error_code(),
        0,
        "v0 has no top-level ErrorCode on the wire"
    );
    assert_eq!(
        resp.results[0].partitions[0].error_code,
        crate::error::NOT_CONTROLLER
    );
    assert!(
        !cur.has_remaining(),
        "ElectLeaders v0 error response must be leftover-empty"
    );
}

#[test]
fn elect_leaders_error_counts_matches_java() {
    // Java `ElectLeadersResponse.errorCounts`: top-level plus every
    // per-partition code, skipping `NONE`. Success is an empty map.
    let resp = ElectLeadersResponse::new(0, 0, Vec::new());
    assert!(resp.error_counts().is_empty());
    let resp = ElectLeadersResponse::new(
        42,
        0,
        vec![ElectLeadersResult {
            topic: "t".into(),
            partitions: vec![
                elect_leaders_partition(0, 0, None),
                elect_leaders_partition(1, 84, Some("election not needed")),
                elect_leaders_partition(2, 84, Some("election not needed")),
            ],
        }],
    );
    assert_eq!(resp.error_counts(), HashMap::from([(84, 2)]));
    let resp = ElectLeadersResponse::new(
        42,
        crate::error::NOT_CONTROLLER,
        vec![ElectLeadersResult {
            topic: "t".into(),
            partitions: vec![elect_leaders_partition(0, 3, Some("unknown topic"))],
        }],
    );
    assert_eq!(
        resp.error_counts(),
        HashMap::from([(crate::error::NOT_CONTROLLER, 1), (3, 1)])
    );
}

#[test]
fn elect_leaders_should_client_throttle_matches_java() {
    // Java `ElectLeadersResponse.shouldClientThrottle` is constant
    // `true` (verified by decompiling the pinned 4.1.0 class).
    for version in 0..=2 {
        assert!(ElectLeadersResponse::should_client_throttle(version));
    }
}

#[test]
fn elect_leaders_unspoken_versions_are_not_spoken() {
    let req = ElectLeadersRequest {
        election_type: ELECTION_PREFERRED,
        topics: None,
        timeout_ms: ELECT_LEADERS_DEFAULT_TIMEOUT_MS,
    };
    for version in [-1, 3, 4] {
        let mut buf = BytesMut::new();
        let err = encode_elect_leaders_request(&mut buf, version, &req).unwrap_err();
        assert!(
            err.to_string().contains("not implemented"),
            "v{version} is not spoken, got {err}"
        );
        let mut cur = buf.as_ref();
        let err = decode_elect_leaders_request(&mut cur, version).unwrap_err();
        assert!(
            err.to_string().contains("not implemented"),
            "v{version} is not spoken, got {err}"
        );
        buf.clear();
        let resp = ElectLeadersResponse::new(0, 0, Vec::new());
        let err = encode_elect_leaders_response(&mut buf, version, &resp).unwrap_err();
        assert!(
            err.to_string().contains("not implemented"),
            "v{version} is not spoken, got {err}"
        );
        let mut cur = buf.as_ref();
        let err = decode_elect_leaders_response(&mut cur, version).unwrap_err();
        assert!(
            err.to_string().contains("not implemented"),
            "v{version} is not spoken, got {err}"
        );
    }
}
