use super::*;
use std::collections::HashMap;

fn describe_quorum_replica(
    replica_id: i32,
    replica_directory_id: [u8; 16],
    log_end_offset: i64,
    last_fetch_timestamp: i64,
    last_caught_up_timestamp: i64,
) -> DescribeQuorumReplicaState {
    DescribeQuorumReplicaState {
        replica_id,
        replica_directory_id,
        log_end_offset,
        last_fetch_timestamp,
        last_caught_up_timestamp,
    }
}

const NOT_CONTROLLER_MESSAGE: &str = "This is not the correct controller for this cluster.";

#[test]
fn describe_quorum_request_round_trips() {
    let request = DescribeQuorumRequest {
        topics: vec![DescribeQuorumTopic {
            topic: "orders".into(),
            partitions: vec![0, 1],
        }],
    };
    for version in [0_i16, 1, 2] {
        let mut buf = BytesMut::new();
        encode_describe_quorum_request(&mut buf, version, &request).unwrap();
        let mut cur = &buf[..];
        let decoded = decode_describe_quorum_request(&mut cur, version).unwrap();
        assert!(cur.is_empty());
        assert_eq!(decoded, request);
    }
}

#[test]
fn describe_quorum_response_round_trips() {
    for version in [0_i16, 1, 2] {
        let response = DescribeQuorumResponse {
            error_code: 0,
            error_message: if version >= 2 {
                Some("ok".into())
            } else {
                None
            },
            topics: vec![DescribeQuorumResult {
                topic: "orders".into(),
                partitions: vec![DescribeQuorumPartition {
                    partition_index: 0,
                    error_code: 0,
                    error_message: None,
                    leader_id: 1,
                    leader_epoch: 2,
                    high_watermark: 10,
                    current_voters: vec![DescribeQuorumReplicaState {
                        replica_id: 1,
                        replica_directory_id: if version >= 2 { [3; 16] } else { [0; 16] },
                        log_end_offset: 10,
                        last_fetch_timestamp: if version >= 1 { 4 } else { -1 },
                        last_caught_up_timestamp: if version >= 1 { 5 } else { -1 },
                    }],
                    observers: vec![],
                }],
            }],
            nodes: if version >= 2 {
                vec![DescribeQuorumNode {
                    node_id: 1,
                    listeners: vec![DescribeQuorumListener {
                        name: "CONTROLLER".into(),
                        host: "a.example".into(),
                        port: 9093,
                    }],
                }]
            } else {
                Vec::new()
            },
        };
        let mut buf = BytesMut::new();
        encode_describe_quorum_response(&mut buf, version, &response).unwrap();
        let mut cur = &buf[..];
        let decoded = decode_describe_quorum_response(&mut cur, version).unwrap();
        assert!(cur.is_empty());
        assert_eq!(decoded.topics[0].topic, "orders");
        if version >= 2 {
            assert_eq!(decoded, response);
        }
    }
}

#[test]
fn describe_quorum_v0_matches_apache_fixtures() {
    // Independent encode from pinned Apache kafka-clients 4.1.0
    // message classes (byte-identical under 3.9.1). Official JSON
    // api 55 validVersions 0-2, flexibleVersions 0+: v0 is already
    // flexible (compact strings/arrays plus tagged fields). v0 has no
    // timestamps, directory ids, error messages, or nodes. p1 pins the
    // unknown-leader (-1) state.
    const DIR_ZERO: [u8; 16] = [0u8; 16];
    const REQ: &[u8] = include_bytes!(
        "../../../../tests/fixtures/protocol_oracles/describe_quorum_v0_initial_request.bin"
    );
    const RESP: &[u8] = include_bytes!(
        "../../../../tests/fixtures/protocol_oracles/describe_quorum_v0_initial_response.bin"
    );
    let mut cur = REQ;
    let req = decode_describe_quorum_request(&mut cur, 0).unwrap();
    assert_eq!(
        req,
        DescribeQuorumRequest {
            topics: vec![DescribeQuorumTopic::new("__cluster_metadata", vec![0, 1])],
        }
    );
    assert!(
        !cur.has_remaining(),
        "DescribeQuorum v0 request must be leftover-empty"
    );
    let mut buf = BytesMut::new();
    encode_describe_quorum_request(&mut buf, 0, &req).unwrap();
    assert_eq!(&buf[..], REQ);

    let mut cur = RESP;
    let resp = decode_describe_quorum_response(&mut cur, 0).unwrap();
    assert_eq!(resp.error_code(), 0);
    assert_eq!(resp.error_message, None);
    assert!(resp.nodes.is_empty());
    assert_eq!(
        resp.topics,
        vec![DescribeQuorumResult {
            topic: "__cluster_metadata".into(),
            partitions: vec![
                DescribeQuorumPartition {
                    partition_index: 0,
                    error_code: 0,
                    error_message: None,
                    leader_id: 1,
                    leader_epoch: 7,
                    high_watermark: 120,
                    current_voters: vec![
                        describe_quorum_replica(
                            1,
                            DIR_ZERO,
                            120,
                            DESCRIBE_QUORUM_UNKNOWN_TIMESTAMP,
                            DESCRIBE_QUORUM_UNKNOWN_TIMESTAMP
                        ),
                        describe_quorum_replica(
                            2,
                            DIR_ZERO,
                            119,
                            DESCRIBE_QUORUM_UNKNOWN_TIMESTAMP,
                            DESCRIBE_QUORUM_UNKNOWN_TIMESTAMP
                        ),
                        describe_quorum_replica(
                            3,
                            DIR_ZERO,
                            100,
                            DESCRIBE_QUORUM_UNKNOWN_TIMESTAMP,
                            DESCRIBE_QUORUM_UNKNOWN_TIMESTAMP
                        ),
                    ],
                    observers: vec![describe_quorum_replica(
                        4,
                        DIR_ZERO,
                        118,
                        DESCRIBE_QUORUM_UNKNOWN_TIMESTAMP,
                        DESCRIBE_QUORUM_UNKNOWN_TIMESTAMP
                    )],
                },
                DescribeQuorumPartition {
                    partition_index: 1,
                    error_code: 0,
                    error_message: None,
                    leader_id: -1,
                    leader_epoch: 7,
                    high_watermark: -1,
                    current_voters: vec![describe_quorum_replica(
                        1,
                        DIR_ZERO,
                        120,
                        DESCRIBE_QUORUM_UNKNOWN_TIMESTAMP,
                        DESCRIBE_QUORUM_UNKNOWN_TIMESTAMP
                    )],
                    observers: Vec::new(),
                },
            ],
        }]
    );
    assert!(
        !cur.has_remaining(),
        "DescribeQuorum v0 response must be leftover-empty"
    );
    buf.clear();
    encode_describe_quorum_response(&mut buf, 0, &resp).unwrap();
    assert_eq!(&buf[..], RESP);
}

#[test]
fn describe_quorum_v1_matches_apache_fixtures() {
    // Independent encode from pinned Apache kafka-clients 4.1.0
    // message classes (byte-identical under 3.9.1). v1 adds the
    // KIP-836 LastFetchTimestamp/LastCaughtUpTimestamp per replica;
    // the leader's own fetch time and unobserved times stay -1. The
    // request is unchanged across versions, so its bytes equal v0's.
    const DIR_ZERO: [u8; 16] = [0u8; 16];
    const REQ_V0: &[u8] = include_bytes!(
        "../../../../tests/fixtures/protocol_oracles/describe_quorum_v0_initial_request.bin"
    );
    const REQ: &[u8] = include_bytes!(
        "../../../../tests/fixtures/protocol_oracles/describe_quorum_v1_fetch_timestamps_request.bin"
    );
    const RESP: &[u8] = include_bytes!(
        "../../../../tests/fixtures/protocol_oracles/describe_quorum_v1_fetch_timestamps_response.bin"
    );
    assert_eq!(
        REQ, REQ_V0,
        "DescribeQuorum request is unchanged across versions"
    );
    let mut cur = REQ;
    let req = decode_describe_quorum_request(&mut cur, 1).unwrap();
    assert_eq!(
        req,
        DescribeQuorumRequest {
            topics: vec![DescribeQuorumTopic::new("__cluster_metadata", vec![0, 1])],
        }
    );
    assert!(
        !cur.has_remaining(),
        "DescribeQuorum v1 request must be leftover-empty"
    );
    let mut buf = BytesMut::new();
    encode_describe_quorum_request(&mut buf, 1, &req).unwrap();
    assert_eq!(&buf[..], REQ);

    let mut cur = RESP;
    let resp = decode_describe_quorum_response(&mut cur, 1).unwrap();
    assert_eq!(resp.error_code(), 0);
    assert_eq!(resp.error_message, None);
    assert!(resp.nodes.is_empty());
    assert_eq!(
        resp.topics,
        vec![DescribeQuorumResult {
            topic: "__cluster_metadata".into(),
            partitions: vec![
                DescribeQuorumPartition {
                    partition_index: 0,
                    error_code: 0,
                    error_message: None,
                    leader_id: 2,
                    leader_epoch: 9,
                    high_watermark: 500,
                    current_voters: vec![
                        describe_quorum_replica(
                            2,
                            DIR_ZERO,
                            500,
                            DESCRIBE_QUORUM_UNKNOWN_TIMESTAMP,
                            1_700_000_000_000
                        ),
                        describe_quorum_replica(
                            1,
                            DIR_ZERO,
                            499,
                            1_700_000_001_000,
                            1_700_000_000_500
                        ),
                        describe_quorum_replica(
                            3,
                            DIR_ZERO,
                            400,
                            1_699_999_999_000,
                            DESCRIBE_QUORUM_UNKNOWN_TIMESTAMP
                        ),
                    ],
                    observers: vec![describe_quorum_replica(
                        5,
                        DIR_ZERO,
                        499,
                        1_700_000_001_000,
                        1_700_000_000_400
                    )],
                },
                DescribeQuorumPartition {
                    partition_index: 1,
                    error_code: 0,
                    error_message: None,
                    leader_id: -1,
                    leader_epoch: 9,
                    high_watermark: -1,
                    current_voters: vec![describe_quorum_replica(
                        2,
                        DIR_ZERO,
                        500,
                        DESCRIBE_QUORUM_UNKNOWN_TIMESTAMP,
                        DESCRIBE_QUORUM_UNKNOWN_TIMESTAMP
                    )],
                    observers: Vec::new(),
                },
            ],
        }]
    );
    assert!(
        !cur.has_remaining(),
        "DescribeQuorum v1 response must be leftover-empty"
    );
    buf.clear();
    encode_describe_quorum_response(&mut buf, 1, &resp).unwrap();
    assert_eq!(&buf[..], RESP);
}

#[test]
fn describe_quorum_v2_matches_apache_fixtures() {
    // Independent encode from pinned Apache kafka-clients 4.1.0
    // message classes (byte-identical under 3.9.1). v2 adds the
    // KIP-853 top-level and partition ErrorMessage (null and
    // "unknown topic"), ReplicaDirectoryId UUIDs, and Nodes with
    // controller/broker listeners (uint16 ports). p1 carries
    // UNKNOWN_TOPIC_OR_PARTITION with empty voter/observer lists.
    const DIR_1: [u8; 16] = [0x11u8; 16];
    const DIR_2: [u8; 16] = [0x22u8; 16];
    const DIR_3: [u8; 16] = [0x33u8; 16];
    const REQ: &[u8] = include_bytes!(
        "../../../../tests/fixtures/protocol_oracles/describe_quorum_v2_nodes_errors_request.bin"
    );
    const RESP: &[u8] = include_bytes!(
        "../../../../tests/fixtures/protocol_oracles/describe_quorum_v2_nodes_errors_response.bin"
    );
    let mut cur = REQ;
    let req = decode_describe_quorum_request(&mut cur, 2).unwrap();
    assert_eq!(
        req,
        DescribeQuorumRequest {
            topics: vec![DescribeQuorumTopic::new("__cluster_metadata", vec![0, 1])],
        }
    );
    assert!(
        !cur.has_remaining(),
        "DescribeQuorum v2 request must be leftover-empty"
    );
    let mut buf = BytesMut::new();
    encode_describe_quorum_request(&mut buf, 2, &req).unwrap();
    assert_eq!(&buf[..], REQ);

    let mut cur = RESP;
    let resp = decode_describe_quorum_response(&mut cur, 2).unwrap();
    assert_eq!(resp.error_code(), 0);
    assert_eq!(resp.error_message, None);
    assert_eq!(
        resp.topics,
        vec![DescribeQuorumResult {
            topic: "__cluster_metadata".into(),
            partitions: vec![
                DescribeQuorumPartition {
                    partition_index: 0,
                    error_code: 0,
                    error_message: None,
                    leader_id: 1,
                    leader_epoch: 12,
                    high_watermark: 900,
                    current_voters: vec![
                        describe_quorum_replica(
                            1,
                            DIR_1,
                            900,
                            DESCRIBE_QUORUM_UNKNOWN_TIMESTAMP,
                            1_700_000_002_000
                        ),
                        describe_quorum_replica(
                            2,
                            DIR_2,
                            899,
                            1_700_000_002_100,
                            1_700_000_002_050
                        ),
                    ],
                    observers: vec![describe_quorum_replica(
                        3,
                        DIR_3,
                        890,
                        1_700_000_002_100,
                        1_700_000_002_000
                    )],
                },
                DescribeQuorumPartition {
                    partition_index: 1,
                    error_code: 3,
                    error_message: Some("unknown topic".into()),
                    leader_id: -1,
                    leader_epoch: 0,
                    high_watermark: -1,
                    current_voters: Vec::new(),
                    observers: Vec::new(),
                },
            ],
        }]
    );
    assert_eq!(
        resp.nodes,
        vec![
            DescribeQuorumNode {
                node_id: 1,
                listeners: vec![
                    DescribeQuorumListener {
                        name: "CONTROLLER".into(),
                        host: "controller-1.example".into(),
                        port: 9093,
                    },
                    DescribeQuorumListener {
                        name: "BROKER".into(),
                        host: "broker-1.example".into(),
                        port: 9092,
                    },
                ],
            },
            DescribeQuorumNode {
                node_id: 2,
                listeners: vec![DescribeQuorumListener {
                    name: "CONTROLLER".into(),
                    host: "controller-2.example".into(),
                    port: 9093,
                }],
            },
        ]
    );
    assert!(
        !cur.has_remaining(),
        "DescribeQuorum v2 response must be leftover-empty"
    );
    buf.clear();
    encode_describe_quorum_response(&mut buf, 2, &resp).unwrap();
    assert_eq!(&buf[..], RESP);
}

#[test]
fn describe_quorum_v2_top_level_error_matches_apache_fixtures() {
    // Java `DescribeQuorumRequest.getTopLevelErrorResponse`
    // (NOT_CONTROLLER), encoded by the pinned 4.1.0 message classes
    // (byte-identical under 3.9.1): error 41 with the broker message,
    // empty topics and nodes. `error_response` must reproduce these
    // exact bytes: `getErrorResponse` ignores its throttle argument.
    const RESP: &[u8] = include_bytes!(
        "../../../../tests/fixtures/protocol_oracles/describe_quorum_v2_top_level_error_response.bin"
    );
    let mut cur = RESP;
    let resp = decode_describe_quorum_response(&mut cur, 2).unwrap();
    assert_eq!(resp.error_code(), crate::error::NOT_CONTROLLER);
    assert_eq!(resp.error_message, Some(NOT_CONTROLLER_MESSAGE.into()));
    assert!(resp.topics.is_empty());
    assert!(resp.nodes.is_empty());
    assert!(
        !cur.has_remaining(),
        "DescribeQuorum v2 top-level error must be leftover-empty"
    );

    let mut buf = BytesMut::new();
    DescribeQuorumRequest::error_response(
        &mut buf,
        2,
        crate::error::NOT_CONTROLLER,
        Some(NOT_CONTROLLER_MESSAGE),
    )
    .unwrap();
    assert_eq!(&buf[..], RESP);
}

#[test]
fn describe_quorum_partition_error_matches_named_results() {
    let topics = [
        DescribeQuorumTopic::new("orders-topic-name-is-long", vec![0, 2]),
        DescribeQuorumTopic::new("t", Vec::new()),
    ];
    for version in 0..=2 {
        for message in [None, Some("Not controller")] {
            let results: Vec<DescribeQuorumResult> = topics
                .iter()
                .map(|topic| DescribeQuorumResult {
                    topic: topic.topic.clone(),
                    partitions: topic
                        .partitions
                        .iter()
                        .map(|partition_index| DescribeQuorumPartition {
                            partition_index: *partition_index,
                            error_code: crate::error::NOT_CONTROLLER,
                            error_message: if version >= 2 {
                                message.map(str::to_owned)
                            } else {
                                None
                            },
                            leader_id: 0,
                            leader_epoch: 0,
                            high_watermark: 0,
                            current_voters: Vec::new(),
                            observers: Vec::new(),
                        })
                        .collect(),
                })
                .collect();
            let mut expected = BytesMut::new();
            encode_describe_quorum_response(
                &mut expected,
                version,
                &DescribeQuorumResponse {
                    error_code: 0,
                    error_message: Some(String::new()),
                    topics: results,
                    nodes: Vec::new(),
                },
            )
            .unwrap();
            let mut got = BytesMut::new();
            DescribeQuorumRequest::partition_error_response(
                &mut got,
                version,
                &topics,
                crate::error::NOT_CONTROLLER,
                message,
            )
            .unwrap();
            assert_eq!(
                got.as_ref(),
                expected.as_ref(),
                "version {version} message {message:?}"
            );
        }
    }
    let mut empty = BytesMut::new();
    DescribeQuorumRequest::partition_error_response(&mut empty, 2, &[], 41, None).unwrap();
    let mut expected_empty = BytesMut::new();
    encode_describe_quorum_response(
        &mut expected_empty,
        2,
        &DescribeQuorumResponse {
            error_code: 0,
            error_message: Some(String::new()),
            topics: Vec::new(),
            nodes: Vec::new(),
        },
    )
    .unwrap();
    assert_eq!(empty.as_ref(), expected_empty.as_ref());
    assert!(DescribeQuorumRequest::partition_error_response(
        &mut BytesMut::new(),
        3,
        &topics,
        41,
        None
    )
    .is_err());
}

#[test]
fn describe_quorum_v2_partition_error_matches_apache_fixtures() {
    // Java `DescribeQuorumRequest.getPartitionLevelErrorResponse`
    // (NOT_CONTROLLER), encoded by the pinned 4.1.0 message classes
    // (byte-identical under 3.9.1): both request partitions are
    // copied with zero leader state, and the top-level message is
    // Java's ignorable-field empty-string default (empty, not null).
    const RESP: &[u8] = include_bytes!(
        "../../../../tests/fixtures/protocol_oracles/describe_quorum_v2_partition_error_response.bin"
    );
    let topics = [DescribeQuorumTopic::new("__cluster_metadata", vec![0, 1])];
    let mut buf = BytesMut::new();
    DescribeQuorumRequest::partition_error_response(
        &mut buf,
        2,
        &topics,
        crate::error::NOT_CONTROLLER,
        Some(NOT_CONTROLLER_MESSAGE),
    )
    .unwrap();
    assert_eq!(&buf[..], RESP);

    let mut cur = &buf[..];
    let resp = decode_describe_quorum_response(&mut cur, 2).unwrap();
    assert_eq!(resp.error_code(), 0);
    assert_eq!(resp.error_message, Some(String::new()));
    assert_eq!(resp.topics.len(), 1);
    assert_eq!(resp.topics[0].topic, "__cluster_metadata");
    for (partition, index) in resp.topics[0].partitions.iter().zip([0, 1]) {
        assert_eq!(partition.partition_index, index);
        assert_eq!(partition.error_code, crate::error::NOT_CONTROLLER);
        assert_eq!(partition.error_message, Some(NOT_CONTROLLER_MESSAGE.into()));
        assert_eq!(partition.leader_id, 0);
        assert_eq!(partition.leader_epoch, 0);
        assert_eq!(partition.high_watermark, 0);
        assert!(partition.current_voters.is_empty());
        assert!(partition.observers.is_empty());
    }
    assert!(resp.nodes.is_empty());
    assert!(
        !cur.has_remaining(),
        "DescribeQuorum v2 partition error must be leftover-empty"
    );
}

#[test]
fn describe_quorum_top_level_error_matches_named_results() {
    for version in 0..=2 {
        for message in [None, Some("Not controller")] {
            let mut expected = BytesMut::new();
            encode_describe_quorum_response(
                &mut expected,
                version,
                &DescribeQuorumResponse {
                    error_code: crate::error::NOT_CONTROLLER,
                    error_message: if version >= 2 {
                        message.map(str::to_owned)
                    } else {
                        None
                    },
                    topics: Vec::new(),
                    nodes: Vec::new(),
                },
            )
            .unwrap();
            let mut got = BytesMut::new();
            DescribeQuorumRequest::error_response(
                &mut got,
                version,
                crate::error::NOT_CONTROLLER,
                message,
            )
            .unwrap();
            assert_eq!(
                got.as_ref(),
                expected.as_ref(),
                "version {version} message {message:?}"
            );
        }
    }
    assert!(DescribeQuorumRequest::error_response(&mut BytesMut::new(), 3, 41, None).is_err());
}

#[test]
fn describe_quorum_error_responses_match_java() {
    // Java `DescribeQuorumRequest.singletonRequest`,
    // `getErrorResponse` (throttle ignored, top-level only) and
    // `getPartitionLevelErrorResponse` (topics copied, top-level code
    // stays 0). Below v2 the messages are omitted from the wire even
    // when set; decode fills `None`.
    let req = DescribeQuorumRequest::singleton("__cluster_metadata", 0);
    assert_eq!(
        req.topics,
        vec![DescribeQuorumTopic::new("__cluster_metadata", vec![0])]
    );

    for version in 0..=2 {
        let mut buf = BytesMut::new();
        DescribeQuorumRequest::error_response(
            &mut buf,
            version,
            crate::error::NOT_CONTROLLER,
            Some(NOT_CONTROLLER_MESSAGE),
        )
        .unwrap();
        let mut cur = &buf[..];
        let resp = decode_describe_quorum_response(&mut cur, version).unwrap();
        assert_eq!(resp.error_code(), crate::error::NOT_CONTROLLER);
        if version >= 2 {
            assert_eq!(resp.error_message, Some(NOT_CONTROLLER_MESSAGE.into()));
        } else {
            assert_eq!(
                resp.error_message, None,
                "v{version} has no top-level ErrorMessage on the wire"
            );
        }
        assert!(resp.topics.is_empty());
        assert!(resp.nodes.is_empty());
        assert!(
            !cur.has_remaining(),
            "DescribeQuorum v{version} error response must be leftover-empty"
        );

        let topics = [DescribeQuorumTopic::new("__cluster_metadata", vec![0, 1])];
        let mut buf = BytesMut::new();
        DescribeQuorumRequest::partition_error_response(
            &mut buf,
            version,
            &topics,
            crate::error::NOT_CONTROLLER,
            Some(NOT_CONTROLLER_MESSAGE),
        )
        .unwrap();
        let mut cur = &buf[..];
        let resp = decode_describe_quorum_response(&mut cur, version).unwrap();
        assert_eq!(resp.error_code(), 0);
        assert_eq!(resp.topics.len(), 1);
        assert_eq!(resp.topics[0].partitions.len(), 2);
        for partition in &resp.topics[0].partitions {
            assert_eq!(partition.error_code, crate::error::NOT_CONTROLLER);
            if version >= 2 {
                assert_eq!(partition.error_message, Some(NOT_CONTROLLER_MESSAGE.into()));
            } else {
                assert_eq!(
                    partition.error_message, None,
                    "v{version} has no partition ErrorMessage on the wire"
                );
            }
        }
        assert!(
            !cur.has_remaining(),
            "DescribeQuorum v{version} partition error must be leftover-empty"
        );
    }

    let mut buf = BytesMut::new();
    DescribeQuorumRequest::partition_error_response(
        &mut buf,
        2,
        &[],
        crate::error::NOT_CONTROLLER,
        Some(NOT_CONTROLLER_MESSAGE),
    )
    .unwrap();
    let mut cur = &buf[..];
    let resp = decode_describe_quorum_response(&mut cur, 2).unwrap();
    assert!(
        resp.topics.is_empty(),
        "empty request topics yield empty results"
    );
    assert!(
        !cur.has_remaining(),
        "DescribeQuorum v2 empty partition error must be leftover-empty"
    );
}

#[test]
fn describe_quorum_error_counts_matches_java() {
    // Java `DescribeQuorumResponse.errorCounts`: the top-level code is
    // always counted once (even `NONE`), plus one count per
    // per-partition code. Distributions verified against the pinned
    // 4.1.0 class (`{NONE=3}` all-success, `{NONE=2,
    // UNKNOWN_TOPIC_OR_PARTITION=1}` mixed, `{NOT_CONTROLLER=1}`
    // top-level only, `{NONE=1, NOT_CONTROLLER=2}` partition errors).
    let resp = DescribeQuorumResponse::new(0, None, Vec::new(), Vec::new());
    assert_eq!(resp.error_counts(), HashMap::from([(0, 1)]));
    let resp = DescribeQuorumResponse::new(
        0,
        None,
        vec![DescribeQuorumResult {
            topic: "t".into(),
            partitions: vec![
                DescribeQuorumPartition {
                    partition_index: 0,
                    error_code: 0,
                    error_message: None,
                    leader_id: 1,
                    leader_epoch: 7,
                    high_watermark: 120,
                    current_voters: Vec::new(),
                    observers: Vec::new(),
                },
                DescribeQuorumPartition {
                    partition_index: 1,
                    error_code: 0,
                    error_message: None,
                    leader_id: -1,
                    leader_epoch: 7,
                    high_watermark: -1,
                    current_voters: Vec::new(),
                    observers: Vec::new(),
                },
            ],
        }],
        Vec::new(),
    );
    assert_eq!(resp.error_counts(), HashMap::from([(0, 3)]));
    let resp = DescribeQuorumResponse::new(
        0,
        None,
        vec![DescribeQuorumResult {
            topic: "t".into(),
            partitions: vec![
                DescribeQuorumPartition {
                    partition_index: 0,
                    error_code: 0,
                    error_message: None,
                    leader_id: 1,
                    leader_epoch: 12,
                    high_watermark: 900,
                    current_voters: Vec::new(),
                    observers: Vec::new(),
                },
                DescribeQuorumPartition {
                    partition_index: 1,
                    error_code: 3,
                    error_message: Some("unknown topic".into()),
                    leader_id: -1,
                    leader_epoch: 0,
                    high_watermark: -1,
                    current_voters: Vec::new(),
                    observers: Vec::new(),
                },
            ],
        }],
        Vec::new(),
    );
    assert_eq!(resp.error_counts(), HashMap::from([(0, 2), (3, 1)]));
    let resp = DescribeQuorumResponse::new(
        crate::error::NOT_CONTROLLER,
        Some(NOT_CONTROLLER_MESSAGE.into()),
        Vec::new(),
        Vec::new(),
    );
    assert_eq!(
        resp.error_counts(),
        HashMap::from([(crate::error::NOT_CONTROLLER, 1)])
    );
    let resp = DescribeQuorumResponse::new(
        0,
        Some(String::new()),
        vec![DescribeQuorumResult {
            topic: "t".into(),
            partitions: vec![
                DescribeQuorumPartition {
                    partition_index: 0,
                    error_code: crate::error::NOT_CONTROLLER,
                    error_message: Some(NOT_CONTROLLER_MESSAGE.into()),
                    leader_id: 0,
                    leader_epoch: 0,
                    high_watermark: 0,
                    current_voters: Vec::new(),
                    observers: Vec::new(),
                },
                DescribeQuorumPartition {
                    partition_index: 1,
                    error_code: crate::error::NOT_CONTROLLER,
                    error_message: Some(NOT_CONTROLLER_MESSAGE.into()),
                    leader_id: 0,
                    leader_epoch: 0,
                    high_watermark: 0,
                    current_voters: Vec::new(),
                    observers: Vec::new(),
                },
            ],
        }],
        Vec::new(),
    );
    assert_eq!(
        resp.error_counts(),
        HashMap::from([(0, 1), (crate::error::NOT_CONTROLLER, 2)])
    );
}

#[test]
fn describe_quorum_should_client_throttle_matches_java() {
    // Java `AbstractResponse.shouldClientThrottle` default is constant
    // `false` (verified by decompiling the pinned 4.1.0 class);
    // `DescribeQuorumResponse` does not override it because the
    // response carries no throttle time.
    for version in 0..=2 {
        assert!(!DescribeQuorumResponse::should_client_throttle(version));
    }
}

#[test]
fn describe_quorum_unspoken_versions_are_not_spoken() {
    let req = DescribeQuorumRequest::singleton("__cluster_metadata", 0);
    for version in [-1, 3, 4] {
        let mut buf = BytesMut::new();
        let err = encode_describe_quorum_request(&mut buf, version, &req).unwrap_err();
        assert!(
            err.to_string().contains("not implemented"),
            "v{version} is not spoken, got {err}"
        );
        let mut cur = buf.as_ref();
        let err = decode_describe_quorum_request(&mut cur, version).unwrap_err();
        assert!(
            err.to_string().contains("not implemented"),
            "v{version} is not spoken, got {err}"
        );
        buf.clear();
        let resp = DescribeQuorumResponse::new(0, None, Vec::new(), Vec::new());
        let err = encode_describe_quorum_response(&mut buf, version, &resp).unwrap_err();
        assert!(
            err.to_string().contains("not implemented"),
            "v{version} is not spoken, got {err}"
        );
        let mut cur = buf.as_ref();
        let err = decode_describe_quorum_response(&mut cur, version).unwrap_err();
        assert!(
            err.to_string().contains("not implemented"),
            "v{version} is not spoken, got {err}"
        );
    }
}
