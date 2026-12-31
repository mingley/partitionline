use super::*;
use crate::protocol::admin::configs::CONFIG_SOURCE_DYNAMIC_TOPIC;
use std::collections::HashMap;

fn leftover_create_partitions_error_response(version: i16, empty: bool, cur: &[u8]) {
    let msg = match (version, empty) {
        (0, false) => "CreatePartitions v0 getErrorResponse leftover-empty",
        (1, false) => "CreatePartitions v1 getErrorResponse leftover-empty",
        (2, false) => "CreatePartitions v2 getErrorResponse leftover-empty",
        (3, false) => "CreatePartitions v3 getErrorResponse leftover-empty",
        (0, true) => "CreatePartitions v0 empty getErrorResponse leftover-empty",
        (2, true) => "CreatePartitions v2 empty getErrorResponse leftover-empty",
        _ => "CreatePartitions getErrorResponse leftover-empty",
    };
    assert!(cur.is_empty(), "{msg}; leftover {} bytes", cur.len());
}

fn leftover_delete_topics_number_of_topics(
    version: i16,
    topic_names: &[String],
    topics: &[DeleteTopicState],
) {
    let n = DeleteTopicsRequest::number_of_topics(version, topic_names, topics);
    if version >= 6 {
        assert_eq!(n, topics.len());
    } else {
        assert_eq!(n, topic_names.len());
    }
    let mut buf = BytesMut::new();
    if version >= 6 {
        encode_delete_topics_states_request(&mut buf, version, topics, 5_000).unwrap();
    } else {
        encode_delete_topics_request(&mut buf, version, topic_names, 5_000).unwrap();
    }
    let mut cur = buf.as_ref();
    let (decoded, timeout) = decode_delete_topics_states_request(&mut cur, version).unwrap();
    assert_eq!(timeout, 5_000);
    assert_eq!(decoded.len(), n);
    let empty = if n == 0 { "empty " } else { "" };
    assert!(
        !cur.has_remaining(),
        "DeleteTopics v{version} numberOfTopics {empty}leftover-empty; leftover {} bytes",
        cur.remaining()
    );
}

fn leftover_create_topics_build(version: i16, req: &CreateTopicsRequest) {
    CreateTopicsRequest::build(version, &req.topics, req.validate_only).unwrap();
    let mut buf = BytesMut::new();
    encode_create_topics_request(&mut buf, version, req).unwrap();
    let mut cur = buf.as_ref();
    let decoded = decode_create_topics_request(&mut cur, version).unwrap();
    assert_eq!(decoded, *req);
    let empty = if req.topics.is_empty() { "empty " } else { "" };
    assert!(
        cur.is_empty(),
        "CreateTopics v{version} Builder.build {empty}leftover-empty; leftover {} bytes",
        cur.len()
    );
}

fn sample_create_topics_req() -> CreateTopicsRequest {
    CreateTopicsRequest {
        topics: vec![CreatableTopic {
            name: "orders".into(),
            num_partitions: 6,
            replication_factor: 1,
            assignments: vec![ReplicaAssignment {
                partition_index: 0,
                broker_ids: vec![1],
            }],
            configs: vec![TopicConfig {
                name: "cleanup.policy".into(),
                value: Some("compact".into()),
            }],
        }],
        timeout_ms: 10_000,
        validate_only: false,
    }
}

#[test]
fn create_topics_request_no_partition_sentinels_match_java() {
    assert_eq!(CreateTopicsRequest::NO_NUM_PARTITIONS, -1);
    assert_eq!(CreateTopicsRequest::NO_REPLICATION_FACTOR, -1);
    let omitted = TopicResult::new("t", 0, None);
    assert_eq!(
        omitted.num_partitions(),
        CreateTopicsRequest::NO_NUM_PARTITIONS
    );
    assert_eq!(
        omitted.replication_factor(),
        CreateTopicsRequest::NO_REPLICATION_FACTOR
    );
    assert!(!CreateTopicsResponse::should_client_throttle(2));
    assert!(CreateTopicsResponse::should_client_throttle(3));
}

#[test]
fn create_topics_response_error_counts_matches_java() {
    assert!(CreateTopicsResponse::error_counts(&[]).is_empty());
    let counts = CreateTopicsResponse::error_counts(&[
        TopicResult::new("ok", 0, None),
        TopicResult::new("dup", crate::error::TOPIC_ALREADY_EXISTS, None),
        TopicResult::new("ok2", 0, None),
        TopicResult::new("bad", crate::error::INVALID_PARTITIONS, None),
    ]);
    assert_eq!(
        counts,
        HashMap::from([
            (0, 2),
            (crate::error::TOPIC_ALREADY_EXISTS, 1),
            (crate::error::INVALID_PARTITIONS, 1),
        ])
    );
}

#[test]
fn delete_topics_response_error_counts_matches_java() {
    assert!(DeleteTopicsResponse::error_counts(&[]).is_empty());
    let counts = DeleteTopicsResponse::error_counts(&[
        TopicResult::new("ok", 0, None),
        TopicResult::new("missing", crate::error::UNKNOWN_TOPIC_OR_PARTITION, None),
        TopicResult::new("ok2", 0, None),
    ]);
    assert_eq!(
        counts,
        HashMap::from([(0, 2), (crate::error::UNKNOWN_TOPIC_OR_PARTITION, 1),])
    );
}

#[test]
fn create_partitions_response_error_counts_matches_java() {
    assert!(CreatePartitionsResponse::error_counts(&[]).is_empty());
    let counts = CreatePartitionsResponse::error_counts(&[
        TopicResult::new("ok", 0, None),
        TopicResult::new("bad", crate::error::INVALID_PARTITIONS, None),
        TopicResult::new("ok2", 0, None),
    ]);
    assert_eq!(
        counts,
        HashMap::from([(0, 2), (crate::error::INVALID_PARTITIONS, 1),])
    );
}

#[test]
fn create_topics_v3_roundtrip() {
    let req = CreateTopicsRequest {
        topics: vec![CreatableTopic {
            name: "orders".into(),
            num_partitions: 6,
            replication_factor: 1,
            assignments: vec![ReplicaAssignment {
                partition_index: 0,
                broker_ids: vec![1],
            }],
            configs: vec![TopicConfig {
                name: "cleanup.policy".into(),
                value: Some("compact".into()),
            }],
        }],
        timeout_ms: 10_000,
        validate_only: false,
    };
    let mut buf = BytesMut::new();
    encode_create_topics_request(&mut buf, 3, &req).unwrap();
    let decoded = decode_create_topics_request(&mut &buf[..], 3).unwrap();
    assert_eq!(decoded, req);

    let results = vec![TopicResult::new("orders", 0, None)];
    buf.clear();
    encode_create_topics_response(&mut buf, 3, &results).unwrap();
    assert_eq!(
        decode_create_topics_response(&mut &buf[..], 3).unwrap().0,
        results
    );
}

#[test]
fn create_topics_not_controller_is_not_at_byte_four() {
    let results = vec![TopicResult::new("t", crate::error::NOT_CONTROLLER, None)];
    let mut buf = BytesMut::new();
    encode_create_topics_response(&mut buf, 4, &results).unwrap();
    let b4 = buf.get(4).copied().unwrap();
    let b5 = buf.get(5).copied().unwrap();
    assert_ne!(
        i16::from_be_bytes([b4, b5]),
        crate::error::NOT_CONTROLLER,
        "throttle + topic-array length must not look like error 41"
    );
    let mut cur = &buf[..];
    assert_eq!(
        decode_create_topics_response(&mut cur, 4).unwrap().0,
        results
    );
    assert!(
        !cur.has_remaining(),
        "CreateTopics v4 NOT_CONTROLLER must be leftover-empty"
    );
}

#[test]
fn create_topics_v5_roundtrip_is_leftover_empty() {
    let req = sample_create_topics_req();
    let mut buf = BytesMut::new();
    encode_create_topics_request(&mut buf, 5, &req).unwrap();
    let mut cur = &buf[..];
    assert_eq!(decode_create_topics_request(&mut cur, 5).unwrap(), req);
    assert!(
        !cur.has_remaining(),
        "CreateTopics v5 request must consume compact fields and tagged fields"
    );
    let mut v4 = BytesMut::new();
    encode_create_topics_request(&mut v4, 4, &req).unwrap();
    assert_ne!(&buf[..], &v4[..], "CreateTopics v5 must not be classic v4");

    let results = vec![TopicResult {
        name: "orders".into(),
        error_code: 0,
        error_message: None,
        topic_id: [0; 16],
        num_partitions: 6,
        replication_factor: 1,
        configs: vec![CreatedTopicConfig {
            name: "cleanup.policy".into(),
            value: Some("compact".into()),
            read_only: false,
            config_source: CONFIG_SOURCE_DYNAMIC_TOPIC,
            is_sensitive: false,
        }],
    }];
    buf.clear();
    encode_create_topics_response(&mut buf, 5, &results).unwrap();
    let mut cur = &buf[..];
    assert_eq!(
        decode_create_topics_response(&mut cur, 5).unwrap().0,
        results
    );
    assert!(
        !cur.has_remaining(),
        "CreateTopics v5 response must be leftover-empty"
    );
    assert!(
        encode_create_topics_request(&mut BytesMut::new(), 8, &req).is_err(),
        "CreateTopics v8+ is not spoken"
    );

    let err_results = req.error_results(crate::error::NOT_CONTROLLER);
    assert_eq!(
        err_results,
        vec![TopicResult::error(
            crate::error::NOT_CONTROLLER,
            Some("orders"),
            [0; 16],
        )]
    );
    let first = err_results.first().expect("error topic");
    assert_eq!(first.name(), "orders");
    assert_eq!(first.error_code(), crate::error::NOT_CONTROLLER);
    assert!(first.error_message().is_none());
    assert_eq!(first.topic_id, [0; 16]);
    assert_eq!(
        first.num_partitions(),
        CreateTopicsRequest::NO_NUM_PARTITIONS
    );
    assert_eq!(
        first.replication_factor(),
        CreateTopicsRequest::NO_REPLICATION_FACTOR
    );
    assert!(first.configs().is_empty());
    let two = CreateTopicsRequest {
        topics: vec![
            CreatableTopic {
                name: "a".into(),
                num_partitions: 1,
                replication_factor: 1,
                assignments: Vec::new(),
                configs: Vec::new(),
            },
            CreatableTopic {
                name: "b".into(),
                num_partitions: CreateTopicsRequest::NO_NUM_PARTITIONS,
                replication_factor: CreateTopicsRequest::NO_REPLICATION_FACTOR,
                assignments: Vec::new(),
                configs: Vec::new(),
            },
        ],
        timeout_ms: 5_000,
        validate_only: false,
    };
    let two_err = two.error_results(crate::error::CLUSTER_AUTHORIZATION_FAILED);
    assert_eq!(two_err.len(), 2);
    assert_eq!(
        two.topics
            .get(1)
            .expect("b topic")
            .error_result(crate::error::CLUSTER_AUTHORIZATION_FAILED)
            .name(),
        "b"
    );
    let empty = CreateTopicsRequest {
        topics: Vec::new(),
        timeout_ms: 0,
        validate_only: false,
    };
    assert!(empty.error_results(crate::error::NOT_CONTROLLER).is_empty());
    buf.clear();
    encode_create_topics_response(&mut buf, 5, &err_results).unwrap();
    let mut cur = buf.as_ref();
    assert_eq!(
        decode_create_topics_response(&mut cur, 5).unwrap().0,
        err_results,
    );
    assert!(
        !cur.has_remaining(),
        "CreateTopics v5 getErrorResponse leftover-empty; leftover {} bytes",
        cur.remaining()
    );
    buf.clear();
    encode_create_topics_response(&mut buf, 4, &err_results).unwrap();
    let mut cur = buf.as_ref();
    assert_eq!(
        decode_create_topics_response(&mut cur, 4).unwrap().0,
        err_results,
    );
    assert!(
        !cur.has_remaining(),
        "CreateTopics v4 getErrorResponse leftover-empty; leftover {} bytes",
        cur.remaining()
    );
    buf.clear();
    encode_create_topics_response(&mut buf, 7, &err_results).unwrap();
    let mut cur = buf.as_ref();
    assert_eq!(
        decode_create_topics_response(&mut cur, 7).unwrap().0,
        err_results,
    );
    assert!(
        !cur.has_remaining(),
        "CreateTopics v7 getErrorResponse leftover-empty; leftover {} bytes",
        cur.remaining()
    );
    buf.clear();
    encode_create_topics_response(&mut buf, 5, &two_err).unwrap();
    let mut cur = buf.as_ref();
    assert_eq!(
        decode_create_topics_response(&mut cur, 5).unwrap().0,
        two_err
    );
    assert!(
        !cur.has_remaining(),
        "CreateTopics two-topic getErrorResponse leftover-empty; leftover {} bytes",
        cur.remaining()
    );
    let empty_err = empty.error_results(crate::error::NOT_CONTROLLER);
    buf.clear();
    encode_create_topics_response(&mut buf, 5, &empty_err).unwrap();
    let mut cur = buf.as_ref();
    assert_eq!(
        decode_create_topics_response(&mut cur, 5).unwrap().0,
        empty_err,
    );
    assert!(
        !cur.has_remaining(),
        "CreateTopics empty getErrorResponse leftover-empty; leftover {} bytes",
        cur.remaining()
    );
}

#[test]
fn create_topics_v5_compact_layout_matches_independent_encode() {
    // Compact 1 topic "t", 1 partition, rf 1, empty assignments/configs,
    // timeout 5000, validateOnly false, empty tagged fields.
    const REQ: &[u8] = &[
        0x02, 0x02, 0x74, 0x00, 0x00, 0x00, 0x01, 0x00, 0x01, 0x01, 0x01, 0x00, 0x00, 0x00, 0x13,
        0x88, 0x00, 0x00,
    ];
    let req = CreateTopicsRequest {
        topics: vec![CreatableTopic {
            name: "t".into(),
            num_partitions: 1,
            replication_factor: 1,
            assignments: Vec::new(),
            configs: Vec::new(),
        }],
        timeout_ms: 5_000,
        validate_only: false,
    };
    let mut buf = BytesMut::new();
    encode_create_topics_request(&mut buf, 5, &req).unwrap();
    assert_eq!(&buf[..], REQ);
    let mut v6 = BytesMut::new();
    encode_create_topics_request(&mut v6, 6, &req).unwrap();
    assert_eq!(&buf[..], &v6[..], "CreateTopics v6 request matches v5");
    let mut v7 = BytesMut::new();
    encode_create_topics_request(&mut v7, 7, &req).unwrap();
    assert_eq!(&buf[..], &v7[..], "CreateTopics v7 request matches v5");
}

#[test]
fn create_topics_assignments_roundtrip() {
    // Compact 1 topic "t", NumPartitions -1, RF -1, one assignment
    // partition 0 brokers [1, 2], empty configs, timeout 5000.
    const V5: &[u8] = &[
        0x02, 0x02, 0x74, 0xFF, 0xFF, 0xFF, 0xFF, 0xFF, 0xFF, 0x02, 0x00, 0x00, 0x00, 0x00, 0x03,
        0x00, 0x00, 0x00, 0x01, 0x00, 0x00, 0x00, 0x02, 0x00, 0x01, 0x00, 0x00, 0x00, 0x13, 0x88,
        0x00, 0x00,
    ];
    let req = CreateTopicsRequest {
        topics: vec![CreatableTopic {
            name: "t".into(),
            num_partitions: -1,
            replication_factor: -1,
            assignments: vec![ReplicaAssignment {
                partition_index: 0,
                broker_ids: vec![1, 2],
            }],
            configs: Vec::new(),
        }],
        timeout_ms: 5_000,
        validate_only: false,
    };
    let mut buf = BytesMut::new();
    encode_create_topics_request(&mut buf, 5, &req).unwrap();
    assert_eq!(&buf[..], V5);
    let mut cur = &buf[..];
    assert_eq!(decode_create_topics_request(&mut cur, 5).unwrap(), req);
    assert!(
        !cur.has_remaining(),
        "CreateTopics v5 assignments request must be leftover-empty"
    );
    buf.clear();
    encode_create_topics_request(&mut buf, 0, &req).unwrap();
    let mut cur = &buf[..];
    let decoded0 = decode_create_topics_request(&mut cur, 0).unwrap();
    assert_eq!(decoded0.topics, req.topics);
    assert_eq!(decoded0.timeout_ms, req.timeout_ms);
    assert!(
        !cur.has_remaining(),
        "CreateTopics v0 assignments request must be leftover-empty"
    );
}

#[test]
fn create_topics_broker_defaults_roundtrip() {
    // Compact 1 topic "t", NumPartitions -1, RF -1, empty assignments
    // and configs, timeout 5000, validateOnly false.
    const V5: &[u8] = &[
        0x02, 0x02, 0x74, 0xFF, 0xFF, 0xFF, 0xFF, 0xFF, 0xFF, 0x01, 0x01, 0x00, 0x00, 0x00, 0x13,
        0x88, 0x00, 0x00,
    ];
    let req = CreateTopicsRequest {
        topics: vec![CreatableTopic {
            name: "t".into(),
            num_partitions: -1,
            replication_factor: -1,
            assignments: Vec::new(),
            configs: Vec::new(),
        }],
        timeout_ms: 5_000,
        validate_only: false,
    };
    let mut buf = BytesMut::new();
    encode_create_topics_request(&mut buf, 5, &req).unwrap();
    assert_eq!(&buf[..], V5);
    let mut cur = &buf[..];
    assert_eq!(decode_create_topics_request(&mut cur, 5).unwrap(), req);
    assert!(
        !cur.has_remaining(),
        "CreateTopics v5 broker-defaults request must be leftover-empty"
    );
    buf.clear();
    encode_create_topics_request(&mut buf, 4, &req).unwrap();
    let mut cur = &buf[..];
    let decoded4 = decode_create_topics_request(&mut cur, 4).unwrap();
    assert_eq!(decoded4, req);
    assert!(
        !cur.has_remaining(),
        "CreateTopics v4 broker-defaults request must be leftover-empty"
    );
}

#[test]
fn create_topics_builder_matches_java() {
    let defaults = CreateTopicsRequest {
        topics: vec![CreatableTopic {
            name: "t".into(),
            num_partitions: CreateTopicsRequest::NO_NUM_PARTITIONS,
            replication_factor: CreateTopicsRequest::NO_REPLICATION_FACTOR,
            assignments: Vec::new(),
            configs: Vec::new(),
        }],
        timeout_ms: 5_000,
        validate_only: false,
    };
    let err = encode_create_topics_request(&mut BytesMut::new(), 3, &defaults).unwrap_err();
    assert!(
        matches!(err, Error::Unsupported(_)),
        "defaults below v4 is Java UnsupportedVersionException, got {err}"
    );
    assert!(err.to_string().contains("version 4+"), "got {err}");
    encode_create_topics_request(&mut BytesMut::new(), 4, &defaults).unwrap();

    let validate = CreateTopicsRequest {
        topics: vec![CreatableTopic {
            name: "t".into(),
            num_partitions: 1,
            replication_factor: 1,
            assignments: Vec::new(),
            configs: Vec::new(),
        }],
        timeout_ms: 5_000,
        validate_only: true,
    };
    let err = encode_create_topics_request(&mut BytesMut::new(), 0, &validate).unwrap_err();
    assert!(
        matches!(err, Error::Unsupported(_)),
        "validateOnly on v0 is Java UnsupportedVersionException, got {err}"
    );
    assert!(err.to_string().contains("validateOnly"), "got {err}");
    encode_create_topics_request(&mut BytesMut::new(), 1, &validate).unwrap();
}

#[test]
fn create_topics_request_build_matches_java() {
    // Java 4.0 CreateTopicsRequest.Builder.build: validateOnly on
    // v0 is UnsupportedVersionException; default partitions /
    // replication factor below v4 when Assignments is empty is
    // UnsupportedVersionException (Java's message says
    // CreateTopicRequest). Non-empty Assignments skip that check.
    // Empty Topics is success. Official Java
    // CreateTopicsRequest.Builder.build. Encode still writes
    // independently after this helper. This crate speaks 0-7. This
    // is not getErrorResponse / error_results.
    let defaults = [
        CreatableTopic {
            name: "t".into(),
            num_partitions: CreateTopicsRequest::NO_NUM_PARTITIONS,
            replication_factor: CreateTopicsRequest::NO_REPLICATION_FACTOR,
            assignments: Vec::new(),
            configs: Vec::new(),
        },
        CreatableTopic {
            name: "u".into(),
            num_partitions: CreateTopicsRequest::NO_NUM_PARTITIONS,
            replication_factor: 1,
            assignments: Vec::new(),
            configs: Vec::new(),
        },
    ];
    CreateTopicsRequest::build(4, &defaults, false).unwrap();
    CreateTopicsRequest::build(7, &defaults, true).unwrap();
    CreateTopicsRequest::build(0, &[], false).unwrap();
    let below = CreateTopicsRequest::build(3, &defaults, false).unwrap_err();
    assert!(
        matches!(below, Error::Unsupported(_)),
        "defaults below v4 is Java UnsupportedVersionException, got {below}"
    );
    assert!(
        below.to_string().contains("[t, u]"),
        "Java List.toString of default topic names, got {below}"
    );
    let validate = CreateTopicsRequest::build(0, &[], true).unwrap_err();
    assert!(
        matches!(validate, Error::Unsupported(_)),
        "validateOnly on v0 is Java UnsupportedVersionException, got {validate}"
    );
    assert!(
        validate.to_string().contains("validateOnly"),
        "got {validate}"
    );
    CreateTopicsRequest::build(1, &[], true).unwrap();
    let assigned = [CreatableTopic {
        name: "t".into(),
        num_partitions: CreateTopicsRequest::NO_NUM_PARTITIONS,
        replication_factor: CreateTopicsRequest::NO_REPLICATION_FACTOR,
        assignments: vec![ReplicaAssignment {
            partition_index: 0,
            broker_ids: vec![1],
        }],
        configs: Vec::new(),
    }];
    CreateTopicsRequest::build(0, &assigned, false).unwrap();
    let explicit = CreateTopicsRequest {
        topics: vec![CreatableTopic {
            name: "t".into(),
            num_partitions: 1,
            replication_factor: 1,
            assignments: Vec::new(),
            configs: Vec::new(),
        }],
        timeout_ms: 5_000,
        validate_only: false,
    };
    leftover_create_topics_build(0, &explicit);
    leftover_create_topics_build(
        0,
        &CreateTopicsRequest {
            topics: Vec::new(),
            timeout_ms: 5_000,
            validate_only: false,
        },
    );
    leftover_create_topics_build(1, &explicit);
    leftover_create_topics_build(
        4,
        &CreateTopicsRequest {
            topics: defaults.to_vec(),
            timeout_ms: 5_000,
            validate_only: false,
        },
    );
    leftover_create_topics_build(7, &explicit);
}

#[test]
fn create_topics_response_round_trips() {
    let mut topic_id = [0u8; 16];
    topic_id[15] = 7;
    let results = vec![TopicResult {
        name: "orders".into(),
        error_code: 0,
        error_message: Some("created".into()),
        topic_id,
        num_partitions: 3,
        replication_factor: 2,
        configs: vec![
            CreatedTopicConfig {
                name: "cleanup.policy".into(),
                value: Some("compact".into()),
                read_only: false,
                config_source: 1,
                is_sensitive: false,
            },
            CreatedTopicConfig {
                name: "retention.ms".into(),
                value: None,
                read_only: true,
                config_source: 5,
                is_sensitive: true,
            },
        ],
    }];
    for version in [0_i16, 2, 5, 7] {
        let mut buf = BytesMut::new();
        encode_create_topics_response_with_throttle(&mut buf, version, &results, 12).unwrap();
        let mut cur = &buf[..];
        let (decoded, throttle) = decode_create_topics_response(&mut cur, version).unwrap();
        assert!(cur.is_empty());
        assert_eq!(decoded[0].name, results[0].name);
        assert_eq!(throttle, if version >= 2 { 12 } else { 0 });
    }
}

#[test]
fn create_topics_v7_response_includes_topic_id() {
    let mut id = [0u8; 16];
    id[15] = 7;
    let results = vec![TopicResult {
        name: "t".into(),
        error_code: 0,
        error_message: None,
        topic_id: id,
        num_partitions: 1,
        replication_factor: 1,
        configs: Vec::new(),
    }];
    let mut v5 = BytesMut::new();
    encode_create_topics_response(&mut v5, 5, &results).unwrap();
    let mut v7 = BytesMut::new();
    encode_create_topics_response(&mut v7, 7, &results).unwrap();
    assert_ne!(
        &v5[..],
        &v7[..],
        "CreateTopics v7 response must include TopicId"
    );
    let mut cur = &v7[..];
    let (got, ..) = decode_create_topics_response(&mut cur, 7).unwrap();
    assert_eq!(got, results);
    assert_eq!(got[0].name(), "t");
    assert_eq!(got[0].error_code(), 0);
    assert!(got[0].error_message().is_none());
    assert_eq!(got[0].num_partitions(), 1);
    assert_eq!(got[0].replication_factor(), 1);
    assert!(got[0].configs().is_empty());
    assert!(got[0].config().entries().is_empty());
    assert!(
        !cur.has_remaining(),
        "CreateTopics v7 response must be leftover-empty"
    );
    let mut v6 = BytesMut::new();
    encode_create_topics_response(&mut v6, 6, &results).unwrap();
    assert_eq!(&v5[..], &v6[..], "CreateTopics v6 response matches v5");
}

#[test]
fn create_topics_error_response_matches_named_results() {
    let topics = [
        CreatableTopic {
            name: "orders-topic-name-is-long".into(),
            num_partitions: 3,
            replication_factor: 2,
            assignments: vec![ReplicaAssignment {
                partition_index: 0,
                broker_ids: vec![1, 2],
            }],
            configs: vec![TopicConfig {
                name: "cleanup.policy".into(),
                value: Some("compact".into()),
            }],
        },
        CreatableTopic {
            name: "t".into(),
            num_partitions: -1,
            replication_factor: -1,
            assignments: Vec::new(),
            configs: Vec::new(),
        },
    ];
    for version in 0..=7 {
        for throttle in [0_i32, 12] {
            let results: Vec<TopicResult> = topics
                .iter()
                .map(|topic| topic.error_result(crate::error::NOT_CONTROLLER))
                .collect();
            let mut expected = BytesMut::new();
            encode_create_topics_response_with_throttle(&mut expected, version, &results, throttle)
                .unwrap();
            let mut got = BytesMut::new();
            CreateTopicsRequest::error_response(
                &mut got,
                version,
                &topics,
                crate::error::NOT_CONTROLLER,
                throttle,
            )
            .unwrap();
            assert_eq!(
                got.as_ref(),
                expected.as_ref(),
                "version {version} throttle {throttle}"
            );
        }
    }
    let mut empty = BytesMut::new();
    CreateTopicsRequest::error_response(&mut empty, 7, &[], 41, 1).unwrap();
    let mut expected_empty = BytesMut::new();
    encode_create_topics_response_with_throttle(&mut expected_empty, 7, &[], 1).unwrap();
    assert_eq!(empty.as_ref(), expected_empty.as_ref());
    assert!(CreateTopicsRequest::error_response(&mut BytesMut::new(), 8, &topics, 41, 0).is_err());
}

#[test]
fn create_topics_throttle_time_ms_matches_java() {
    let topics = [CreatableTopic {
        name: "t".into(),
        num_partitions: 1,
        replication_factor: 1,
        assignments: Vec::new(),
        configs: Vec::new(),
    }];
    let err: Vec<TopicResult> = topics.iter().map(|topic| topic.error_result(16)).collect();
    for version in [2_i16, 3, 4, 5, 6, 7] {
        let mut buf = BytesMut::new();
        CreateTopicsRequest::error_response(&mut buf, version, &topics, 16, 3_600_000).unwrap();
        let mut cur = buf.as_ref();
        let (decoded, throttle) = decode_create_topics_response(&mut cur, version).unwrap();
        assert_eq!(decoded, err);
        assert!(decoded.iter().all(|r| r.error_message.is_none()));
        assert_eq!(throttle, 3_600_000);
        assert!(
            cur.is_empty(),
            "CreateTopics v{version} ThrottleTimeMs leftover-empty"
        );
    }

    for version in [0_i16, 1] {
        let mut buf = BytesMut::new();
        CreateTopicsRequest::error_response(&mut buf, version, &topics, 16, 3_600_000).unwrap();
        let mut cur = buf.as_ref();
        let (decoded, throttle) = decode_create_topics_response(&mut cur, version).unwrap();
        assert_eq!(decoded, err);
        assert!(
            cur.is_empty(),
            "CreateTopics v{version} ThrottleTimeMs leftover-empty"
        );
        assert_eq!(
            throttle, 0,
            "CreateTopics v{version} omits ThrottleTimeMs even when the body has a non-zero value"
        );
    }

    let mut with = BytesMut::new();
    encode_create_topics_response_with_throttle(&mut with, 2, &err, 3_600_000).unwrap();
    let mut zero = BytesMut::new();
    encode_create_topics_response_with_throttle(&mut zero, 2, &err, 0).unwrap();
    assert_ne!(
        &with[..],
        &zero[..],
        "v2 ThrottleTimeMs is not always the JSON default 0"
    );
    let mut conv = BytesMut::new();
    encode_create_topics_response(&mut conv, 2, &err).unwrap();
    assert_eq!(
        &conv[..],
        &zero[..],
        "encode_create_topics_response still writes ThrottleTimeMs 0"
    );
    let mut v1_with = BytesMut::new();
    encode_create_topics_response_with_throttle(&mut v1_with, 1, &err, 3_600_000).unwrap();
    let mut v1_zero = BytesMut::new();
    encode_create_topics_response_with_throttle(&mut v1_zero, 1, &err, 0).unwrap();
    assert_eq!(
        &v1_with[..],
        &v1_zero[..],
        "v1 encode omits ThrottleTimeMs even when the body has a non-zero value"
    );
    assert_ne!(
        &v1_with[..],
        &with[..],
        "v2 adds ThrottleTimeMs; do not confuse with v5 flexible or v7 TopicId"
    );

    for version in [0_i16, 1, 2, 5, 7] {
        let mut expected = BytesMut::new();
        encode_create_topics_response_with_throttle(&mut expected, version, &err, 3_600_000)
            .unwrap();
        let mut got = BytesMut::new();
        CreateTopicsRequest::error_response(&mut got, version, &topics, 16, 3_600_000).unwrap();
        assert_eq!(
            &got[..],
            &expected[..],
            "CreateTopics v{version} getErrorResponse must match with_throttle encode"
        );
        let mut cur = got.as_ref();
        let (_, throttle) = decode_create_topics_response(&mut cur, version).unwrap();
        if version >= 2 {
            assert_eq!(throttle, 3_600_000);
        } else {
            assert_eq!(throttle, 0);
        }
        assert!(
            cur.is_empty(),
            "CreateTopics v{version} getErrorResponse leftover-empty"
        );
    }
}

#[test]
fn delete_topics_request_round_trips() {
    let mut topic_id = [0u8; 16];
    topic_id[15] = 6;
    let topics = vec![
        DeleteTopicState::by_name("orders"),
        DeleteTopicState {
            name: None,
            topic_id,
        },
    ];
    for version in [0_i16, 3, 4, 6] {
        let mut buf = BytesMut::new();
        encode_delete_topics_states_request(&mut buf, version, &topics, 5_000).unwrap();
        let mut cur = &buf[..];
        let (decoded, timeout) = decode_delete_topics_states_request(&mut cur, version).unwrap();
        assert!(cur.is_empty());
        assert_eq!(timeout, 5_000);
        assert_eq!(decoded.len(), 2);
    }
}

#[test]
fn delete_topics_response_round_trips() {
    let mut topic_id = [0u8; 16];
    topic_id[15] = 6;
    let results = vec![
        TopicResult {
            name: "orders".into(),
            error_code: 0,
            error_message: Some("deleted".into()),
            topic_id,
            num_partitions: -1,
            replication_factor: -1,
            configs: Vec::new(),
        },
        TopicResult {
            name: String::new(),
            error_code: 3,
            error_message: None,
            topic_id,
            num_partitions: -1,
            replication_factor: -1,
            configs: Vec::new(),
        },
    ];
    for version in [0_i16, 3, 5, 6] {
        let mut buf = BytesMut::new();
        encode_delete_topics_response_with_throttle(&mut buf, version, &results, 12).unwrap();
        let mut cur = &buf[..];
        let (decoded, throttle) = decode_delete_topics_response(&mut cur, version).unwrap();
        assert!(cur.is_empty());
        assert_eq!(decoded.len(), 2);
        assert_eq!(throttle, if version >= 1 { 12 } else { 0 });
    }
}

#[test]
fn delete_topics_v3_roundtrip() {
    let names = vec!["orders".into(), "t".into()];
    let mut buf = BytesMut::new();
    encode_delete_topics_request(&mut buf, 3, &names, 5000).unwrap();
    let mut cur = &buf[..];
    let (decoded, timeout) = decode_delete_topics_request(&mut cur, 3).unwrap();
    assert_eq!(decoded, names);
    assert_eq!(timeout, 5000);
    assert!(
        !cur.has_remaining(),
        "DeleteTopics v3 request must be leftover-empty"
    );

    let results = vec![
        TopicResult::new("orders", 0, None),
        TopicResult::new("t", 3, None),
    ];
    buf.clear();
    encode_delete_topics_response(&mut buf, 3, &results).unwrap();
    let mut cur = &buf[..];
    assert_eq!(
        decode_delete_topics_response(&mut cur, 3).unwrap().0,
        results
    );
    assert!(
        !cur.has_remaining(),
        "DeleteTopics v3 response must be leftover-empty"
    );
}

#[test]
fn delete_topics_v4_roundtrip_is_leftover_empty() {
    let names = vec!["orders".into()];
    let mut buf = BytesMut::new();
    encode_delete_topics_request(&mut buf, 4, &names, 5000).unwrap();
    let mut cur = &buf[..];
    let (decoded, timeout) = decode_delete_topics_request(&mut cur, 4).unwrap();
    assert_eq!(decoded, names);
    assert_eq!(timeout, 5000);
    assert!(
        !cur.has_remaining(),
        "DeleteTopics v4 request must consume compact fields and tagged fields"
    );
    let mut v3 = BytesMut::new();
    encode_delete_topics_request(&mut v3, 3, &names, 5000).unwrap();
    assert_ne!(&buf[..], &v3[..], "DeleteTopics v4 must not be classic v3");

    let results = vec![TopicResult::new("orders", 0, None)];
    buf.clear();
    encode_delete_topics_response(&mut buf, 4, &results).unwrap();
    let mut cur = &buf[..];
    assert_eq!(
        decode_delete_topics_response(&mut cur, 4).unwrap().0,
        results
    );
    assert!(
        !cur.has_remaining(),
        "DeleteTopics v4 response must be leftover-empty"
    );
    assert!(
        encode_delete_topics_request(&mut BytesMut::new(), 7, &names, 5000).is_err(),
        "DeleteTopics v7+ is not spoken"
    );
}

#[test]
fn delete_topics_v4_compact_layout_matches_independent_encode() {
    // Compact 1 topic "t", timeout 5000, empty tagged fields.
    const REQ: &[u8] = &[0x02, 0x02, 0x74, 0x00, 0x00, 0x13, 0x88, 0x00];
    let names = vec!["t".into()];
    let mut buf = BytesMut::new();
    encode_delete_topics_request(&mut buf, 4, &names, 5_000).unwrap();
    assert_eq!(&buf[..], REQ);
    let mut v5 = BytesMut::new();
    encode_delete_topics_request(&mut v5, 5, &names, 5_000).unwrap();
    assert_eq!(&buf[..], &v5[..], "DeleteTopics v5 request matches v4");
    let mut cur = &v5[..];
    let (decoded5, timeout5) = decode_delete_topics_request(&mut cur, 5).unwrap();
    assert_eq!(decoded5, names);
    assert_eq!(timeout5, 5_000);
    assert!(
        !cur.has_remaining(),
        "DeleteTopics v5 request must be leftover-empty"
    );
    let mut v6 = BytesMut::new();
    encode_delete_topics_request(&mut v6, 6, &names, 5_000).unwrap();
    assert_ne!(
        &buf[..],
        &v6[..],
        "DeleteTopics v6 request is Topics + TopicId"
    );
    // Compact Topics[1] { Name "t", TopicId 16 zeros, tagged } + timeout + tagged.
    const V6: &[u8] = &[
        0x02, 0x02, 0x74, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00,
        0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x13, 0x88, 0x00,
    ];
    assert_eq!(&v6[..], V6);
    let mut cur = &v6[..];
    let (decoded, timeout) = decode_delete_topics_request(&mut cur, 6).unwrap();
    assert_eq!(decoded, names);
    assert_eq!(timeout, 5_000);
    assert!(
        !cur.has_remaining(),
        "DeleteTopics v6 request must be leftover-empty"
    );

    // Compact Topics[1] { Name null, TopicId "t" padded, tagged } + timeout + tagged.
    const V6_ID: &[u8] = &[
        0x02, 0x00, 0x74, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00,
        0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x13, 0x88, 0x00,
    ];
    let mut id = [0u8; 16];
    id[0] = b't';
    let by_id = [DeleteTopicState::by_id(id)];
    let mut id_buf = BytesMut::new();
    encode_delete_topics_states_request(&mut id_buf, 6, &by_id, 5_000).unwrap();
    assert_eq!(&id_buf[..], V6_ID);
    let mut cur = &id_buf[..];
    let (got, timeout) = decode_delete_topics_states_request(&mut cur, 6).unwrap();
    assert_eq!(got, by_id);
    assert_eq!(timeout, 5_000);
    assert!(
        !cur.has_remaining(),
        "DeleteTopics v6 TopicId request must be leftover-empty"
    );
    let mut cur = &id_buf[..];
    let (names_only, _) = decode_delete_topics_request(&mut cur, 6).unwrap();
    assert!(
        names_only.is_empty(),
        "name-only decode skips null-Name TopicId deletes"
    );
    let named_err =
        DeleteTopicState::by_name("t").error_result(crate::error::UNKNOWN_TOPIC_OR_PARTITION);
    assert_eq!(
        named_err,
        TopicResult::error(crate::error::UNKNOWN_TOPIC_OR_PARTITION, Some("t"), [0; 16])
    );
    assert!(named_err.error_message.is_none());
    let id_err = DeleteTopicState::by_id(id).error_result(crate::error::UNKNOWN_TOPIC_OR_PARTITION);
    assert_eq!(
        id_err,
        TopicResult::error(crate::error::UNKNOWN_TOPIC_OR_PARTITION, None, id)
    );
    assert_eq!(id_err.name, "");
    let results = vec![named_err, id_err];
    let mut err = BytesMut::new();
    encode_delete_topics_response(&mut err, 6, &results).unwrap();
    let mut cur = err.as_ref();
    let (decoded, ..) = decode_delete_topics_response(&mut cur, 6).unwrap();
    assert_eq!(decoded, results);
    assert!(
        !cur.has_remaining(),
        "DeleteTopics getErrorResponse leftover-empty; leftover {} bytes",
        cur.remaining()
    );
}

#[test]
fn delete_topics_request_topic_ids_matches_java() {
    let mut id = [0u8; 16];
    id[0] = b't';
    let by_id = [DeleteTopicState::by_id(id)];
    assert!(DeleteTopicsRequest::topic_ids(5, &by_id).is_empty());
    assert_eq!(DeleteTopicsRequest::topic_ids(6, &by_id), vec![id]);
    let by_name = [DeleteTopicState::by_name("t")];
    assert_eq!(DeleteTopicsRequest::topic_ids(6, &by_name), vec![[0u8; 16]]);
    assert!(DeleteTopicsRequest::topic_ids(6, &[]).is_empty());
    assert_eq!(DeleteTopicsRequest::topic_names(6, &by_id), vec![None]);
    assert!(DeleteTopicsRequest::topic_names(5, &by_id).is_empty());
    assert_eq!(
        DeleteTopicsRequest::topic_names(5, &by_name),
        vec![Some("t")]
    );
    assert_eq!(
        DeleteTopicsRequest::topic_names(6, &by_name),
        vec![Some("t")]
    );
    assert!(DeleteTopicsRequest::topic_names(6, &[]).is_empty());
}

#[test]
fn delete_topics_request_topics_matches_java() {
    // Java DeleteTopicsRequest.topics: v6+ is data.topics() as-is.
    // Below v6 is TopicNames mapped to DeleteTopicState.setName
    // (TopicId zeros). Id-only (null Name) entries below v6 are
    // dropped. Empty is empty (not a singleton).
    assert!(DeleteTopicsRequest::topics(6, &[]).is_empty());
    assert!(DeleteTopicsRequest::topics(5, &[]).is_empty());

    let mut id = [0u8; 16];
    id[0] = b't';
    let by_id = DeleteTopicState::by_id(id);
    let by_name = DeleteTopicState::by_name("t");
    let named_with_id = DeleteTopicState {
        name: Some("n".into()),
        topic_id: id,
    };

    assert_eq!(
        DeleteTopicsRequest::topics(6, std::slice::from_ref(&by_id)),
        vec![by_id.clone()]
    );
    assert!(DeleteTopicsRequest::topics(5, std::slice::from_ref(&by_id)).is_empty());
    assert!(DeleteTopicsRequest::topic_names(5, std::slice::from_ref(&by_id)).is_empty());
    assert_eq!(
        DeleteTopicsRequest::topics(6, std::slice::from_ref(&named_with_id)),
        vec![named_with_id.clone()]
    );
    assert_eq!(
        DeleteTopicsRequest::topics(5, std::slice::from_ref(&named_with_id)),
        vec![DeleteTopicState::by_name("n")]
    );

    let mixed = vec![
        by_name.clone(),
        by_id.clone(),
        named_with_id.clone(),
        by_name.clone(),
    ];
    assert_eq!(DeleteTopicsRequest::topics(6, &mixed), mixed);
    let v5 = DeleteTopicsRequest::topics(5, &mixed);
    assert_eq!(
        v5,
        vec![
            DeleteTopicState::by_name("t"),
            DeleteTopicState::by_name("n"),
            DeleteTopicState::by_name("t"),
        ]
    );
    assert_eq!(
        v5.get(1).map(|topic| topic.topic_id),
        Some([0u8; 16]),
        "below v6 TopicId is zeros even when the named input had one"
    );
    assert_eq!(DeleteTopicsRequest::topic_names(5, &mixed).len(), 3);
    assert!(DeleteTopicsRequest::topic_ids(5, &mixed).is_empty());

    for version in [5_i16, 6] {
        let grouped = DeleteTopicsRequest::topics(version, std::slice::from_ref(&by_name));
        assert_eq!(grouped, vec![by_name.clone()]);
        let mut buf = BytesMut::new();
        encode_delete_topics_states_request(
            &mut buf,
            version,
            std::slice::from_ref(&by_name),
            5_000,
        )
        .unwrap();
        let mut cur = buf.as_ref();
        let (decoded, timeout) = decode_delete_topics_states_request(&mut cur, version).unwrap();
        assert_eq!(timeout, 5_000);
        assert_eq!(decoded, vec![by_name.clone()]);
        assert!(
            !cur.has_remaining(),
            "DeleteTopics v{version} topics leftover-empty; leftover {} bytes",
            cur.remaining()
        );
    }
    for version in [5_i16, 6] {
        let grouped = DeleteTopicsRequest::topics(version, &[]);
        assert!(grouped.is_empty());
        let mut buf = BytesMut::new();
        encode_delete_topics_states_request(&mut buf, version, &[], 5_000).unwrap();
        let mut cur = buf.as_ref();
        let (decoded, timeout) = decode_delete_topics_states_request(&mut cur, version).unwrap();
        assert_eq!(timeout, 5_000);
        assert!(decoded.is_empty());
        assert!(
            !cur.has_remaining(),
            "DeleteTopics v{version} topics empty leftover-empty; leftover {} bytes",
            cur.remaining()
        );
    }
    let grouped = DeleteTopicsRequest::topics(5, std::slice::from_ref(&by_id));
    assert!(grouped.is_empty());
    let mut buf = BytesMut::new();
    encode_delete_topics_states_request(&mut buf, 5, std::slice::from_ref(&by_id), 5_000).unwrap();
    let mut cur = buf.as_ref();
    let (decoded, timeout) = decode_delete_topics_states_request(&mut cur, 5).unwrap();
    assert_eq!(timeout, 5_000);
    assert_eq!(
        decoded,
        vec![DeleteTopicState {
            name: None,
            topic_id: [0; 16]
        }],
        "encode still writes a null-Name TopicNames entry below v6"
    );
    assert!(
        !cur.has_remaining(),
        "DeleteTopics v5 topics id leftover-empty; leftover {} bytes",
        cur.remaining()
    );
    let mut v6_id = BytesMut::new();
    encode_delete_topics_states_request(&mut v6_id, 6, std::slice::from_ref(&by_id), 5_000)
        .unwrap();
    let mut cur = v6_id.as_ref();
    let (decoded, _) = decode_delete_topics_states_request(&mut cur, 6).unwrap();
    assert_eq!(decoded, vec![by_id]);
    assert!(
        !cur.has_remaining(),
        "DeleteTopics v6 topics id leftover-empty; leftover {} bytes",
        cur.remaining()
    );
}

#[test]
fn delete_topics_request_number_of_topics_matches_java() {
    // Java 4.0 DeleteTopicsRequest.numberOfTopics: v6+ is
    // data.topics().size(); below v6 is data.topicNames().size().
    // Official Java DeleteTopicsRequest.numberOfTopics. Distinct from
    // topics(), which drops id-only below v6. Encode still has
    // separate name and state paths. This crate speaks 0-6. This is
    // not topicIds / topicNames / topics / Builder.build.
    let mut id = [0u8; 16];
    id[0] = b't';
    let by_id = DeleteTopicState::by_id(id);
    let by_name = DeleteTopicState::by_name("t");
    let names = ["a".to_string(), "b".to_string()];
    assert_eq!(DeleteTopicsRequest::number_of_topics(0, &[], &[]), 0);
    assert_eq!(DeleteTopicsRequest::number_of_topics(6, &[], &[]), 0);
    assert_eq!(
        DeleteTopicsRequest::number_of_topics(5, &names, std::slice::from_ref(&by_id)),
        2,
        "below v6 counts TopicNames, not Topics"
    );
    assert_eq!(
        DeleteTopicsRequest::number_of_topics(6, &names, std::slice::from_ref(&by_id)),
        1,
        "v6+ counts Topics, not TopicNames"
    );
    assert_eq!(
        DeleteTopicsRequest::number_of_topics(6, &names, &[by_id.clone(), by_name.clone()]),
        2
    );
    assert_eq!(
        DeleteTopicsRequest::number_of_topics(5, &[String::new()], &[]),
        1,
        "empty-string TopicNames still count"
    );
    leftover_delete_topics_number_of_topics(0, &names, &[]);
    leftover_delete_topics_number_of_topics(5, &names, std::slice::from_ref(&by_id));
    leftover_delete_topics_number_of_topics(5, &[], &[]);
    leftover_delete_topics_number_of_topics(6, &names, std::slice::from_ref(&by_id));
    leftover_delete_topics_number_of_topics(6, &[], &[by_id, by_name]);
    leftover_delete_topics_number_of_topics(6, &[], &[]);
}

#[test]
fn delete_topics_request_build_matches_java() {
    // Java DeleteTopicsRequest.Builder.build: v6+ non-empty TopicNames
    // replaces Topics (TopicId zeros). Empty TopicNames leaves Topics
    // as-is. A list of empty strings is still present. Below v6 Topics
    // is not rewritten. Encode still has separate name and state paths.
    let mut id = [0u8; 16];
    id[0] = b't';
    let by_id = DeleteTopicState::by_id(id);
    let names = vec!["t".into(), "t".into()];
    let empty_names: Vec<String> = Vec::new();
    let empty_string_names = vec![String::new()];

    assert_eq!(
        DeleteTopicsRequest::build(6, &names, std::slice::from_ref(&by_id)),
        vec![
            DeleteTopicState::by_name("t"),
            DeleteTopicState::by_name("t"),
        ],
        "v6+ non-empty TopicNames replaces Topics, including wiping TopicId"
    );
    assert_eq!(
        DeleteTopicsRequest::build(6, &empty_names, std::slice::from_ref(&by_id)),
        vec![by_id.clone()],
        "v6+ empty TopicNames leaves Topics as-is"
    );
    assert_eq!(
        DeleteTopicsRequest::build(6, &empty_string_names, std::slice::from_ref(&by_id)),
        vec![DeleteTopicState::by_name("")],
        "a list of empty strings is still present"
    );
    assert_eq!(
        DeleteTopicsRequest::build(5, &names, std::slice::from_ref(&by_id)),
        vec![by_id.clone()],
        "below v6 Topics is not rewritten"
    );
    assert!(DeleteTopicsRequest::build(6, &empty_names, &[]).is_empty());
    assert_ne!(
        DeleteTopicsRequest::build(6, &names, std::slice::from_ref(&by_id)),
        DeleteTopicsRequest::topics(6, std::slice::from_ref(&by_id)),
        "Builder.build rewrites from TopicNames; topics() reads Topics"
    );

    let built = DeleteTopicsRequest::build(6, &names, std::slice::from_ref(&by_id));
    let mut buf = BytesMut::new();
    encode_delete_topics_states_request(&mut buf, 6, &built, 5_000).unwrap();
    let mut cur = buf.as_ref();
    let (decoded, timeout) = decode_delete_topics_states_request(&mut cur, 6).unwrap();
    assert_eq!(timeout, 5_000);
    assert_eq!(decoded, built);
    assert!(
        !cur.has_remaining(),
        "DeleteTopics v6 Builder.build leftover-empty; leftover {} bytes",
        cur.remaining()
    );
    let mut id_buf = BytesMut::new();
    encode_delete_topics_states_request(&mut id_buf, 6, std::slice::from_ref(&by_id), 5_000)
        .unwrap();
    let mut cur = id_buf.as_ref();
    let (decoded, _) = decode_delete_topics_states_request(&mut cur, 6).unwrap();
    assert_eq!(decoded, vec![by_id.clone()]);
    assert!(
        !cur.has_remaining(),
        "DeleteTopics v6 Builder.build id leftover-empty; leftover {} bytes",
        cur.remaining()
    );
    for version in [5_i16, 6] {
        let built = DeleteTopicsRequest::build(version, &empty_names, &[]);
        assert!(built.is_empty());
        let mut buf = BytesMut::new();
        encode_delete_topics_states_request(&mut buf, version, &built, 5_000).unwrap();
        let mut cur = buf.as_ref();
        let (decoded, timeout) = decode_delete_topics_states_request(&mut cur, version).unwrap();
        assert_eq!(timeout, 5_000);
        assert!(decoded.is_empty());
        assert!(
            !cur.has_remaining(),
            "DeleteTopics v{version} Builder.build empty leftover-empty; leftover {} bytes",
            cur.remaining()
        );
    }
}

#[test]
fn delete_topics_v5_response_includes_error_message() {
    let results = vec![TopicResult::new("t", 3, Some("Unknown topic.".into()))];
    let mut v4 = BytesMut::new();
    encode_delete_topics_response(&mut v4, 4, &results).unwrap();
    let mut v5 = BytesMut::new();
    encode_delete_topics_response(&mut v5, 5, &results).unwrap();
    assert_ne!(
        &v4[..],
        &v5[..],
        "DeleteTopics v5 response must include ErrorMessage"
    );
    let mut cur = &v5[..];
    assert_eq!(
        decode_delete_topics_response(&mut cur, 5).unwrap().0,
        results
    );
    assert!(
        !cur.has_remaining(),
        "DeleteTopics v5 response must be leftover-empty"
    );
    let mut cur = &v4[..];
    let (got4, ..) = decode_delete_topics_response(&mut cur, 4).unwrap();
    assert_eq!(got4[0].error_code, 3);
    assert_eq!(got4[0].error_message, None);
    assert!(
        !cur.has_remaining(),
        "DeleteTopics v4 response must be leftover-empty"
    );
}

#[test]
fn delete_topics_v6_response_includes_topic_id() {
    let mut id = [0u8; 16];
    id[15] = 6;
    let results = vec![TopicResult {
        name: "t".into(),
        error_code: 0,
        error_message: None,
        topic_id: id,
        num_partitions: -1,
        replication_factor: -1,
        configs: Vec::new(),
    }];
    let mut v5 = BytesMut::new();
    encode_delete_topics_response(&mut v5, 5, &results).unwrap();
    let mut v6 = BytesMut::new();
    encode_delete_topics_response(&mut v6, 6, &results).unwrap();
    assert_ne!(
        &v5[..],
        &v6[..],
        "DeleteTopics v6 response must include TopicId"
    );
    let mut cur = &v6[..];
    assert_eq!(
        decode_delete_topics_response(&mut cur, 6).unwrap().0,
        results
    );
    assert!(
        !cur.has_remaining(),
        "DeleteTopics v6 response must be leftover-empty"
    );
    let mut v5_again = BytesMut::new();
    encode_delete_topics_response(&mut v5_again, 5, &results).unwrap();
    assert_eq!(&v5[..], &v5_again[..], "DeleteTopics v5 omits TopicId");
}

#[test]
fn delete_topics_flexible_not_controller_is_leftover_empty() {
    let results = vec![TopicResult::new(
        "t",
        crate::error::NOT_CONTROLLER,
        Some("Not controller".into()),
    )];
    assert!(!DeleteTopicsResponse::should_client_throttle(1));
    assert!(DeleteTopicsResponse::should_client_throttle(2));
    for version in [4i16, 5, 6] {
        let mut buf = BytesMut::new();
        encode_delete_topics_response(&mut buf, version, &results).unwrap();
        let mut cur = &buf[..];
        let (got, ..) = decode_delete_topics_response(&mut cur, version).unwrap();
        assert_eq!(got[0].error_code, crate::error::NOT_CONTROLLER);
        if version >= 5 {
            assert_eq!(got[0].error_message.as_deref(), Some("Not controller"));
        } else {
            assert_eq!(got[0].error_message, None);
        }
        assert!(
            !cur.has_remaining(),
            "DeleteTopics v{version} NOT_CONTROLLER must be leftover-empty"
        );
    }
}

#[test]
fn delete_topics_error_response_matches_named_results() {
    let mut topic_id = [0u8; 16];
    topic_id[15] = 9;
    let topics = [
        DeleteTopicState::by_name("orders-topic-name-is-long"),
        DeleteTopicState::by_id(topic_id),
        DeleteTopicState {
            name: Some(String::new()),
            topic_id,
        },
    ];
    for version in 0..=6 {
        for throttle in [0_i32, 12] {
            let results: Vec<TopicResult> = topics
                .iter()
                .map(|topic| topic.error_result(crate::error::NOT_CONTROLLER))
                .collect();
            let mut expected = BytesMut::new();
            encode_delete_topics_response_with_throttle(&mut expected, version, &results, throttle)
                .unwrap();
            let mut got = BytesMut::new();
            DeleteTopicsRequest::error_response(
                &mut got,
                version,
                &topics,
                crate::error::NOT_CONTROLLER,
                throttle,
            )
            .unwrap();
            assert_eq!(
                got.as_ref(),
                expected.as_ref(),
                "version {version} throttle {throttle}"
            );
        }
    }
    let mut empty = BytesMut::new();
    DeleteTopicsRequest::error_response(&mut empty, 6, &[], 41, 1).unwrap();
    let mut expected_empty = BytesMut::new();
    encode_delete_topics_response_with_throttle(&mut expected_empty, 6, &[], 1).unwrap();
    assert_eq!(empty.as_ref(), expected_empty.as_ref());
    assert!(DeleteTopicsRequest::error_response(&mut BytesMut::new(), 7, &topics, 41, 0).is_err());
}

#[test]
fn delete_topics_throttle_time_ms_matches_java() {
    let topics = [DeleteTopicState::by_name("t")];
    let err: Vec<TopicResult> = topics.iter().map(|topic| topic.error_result(16)).collect();
    for version in [1_i16, 2, 3, 4, 5, 6] {
        let mut buf = BytesMut::new();
        DeleteTopicsRequest::error_response(&mut buf, version, &topics, 16, 3_600_000).unwrap();
        let mut cur = buf.as_ref();
        let (decoded, throttle) = decode_delete_topics_response(&mut cur, version).unwrap();
        assert_eq!(decoded, err);
        assert!(decoded.iter().all(|r| r.error_message.is_none()));
        assert_eq!(throttle, 3_600_000);
        assert!(
            cur.is_empty(),
            "DeleteTopics v{version} ThrottleTimeMs leftover-empty"
        );
    }

    let mut buf = BytesMut::new();
    DeleteTopicsRequest::error_response(&mut buf, 0, &topics, 16, 3_600_000).unwrap();
    let mut cur = buf.as_ref();
    let (decoded, throttle) = decode_delete_topics_response(&mut cur, 0).unwrap();
    assert_eq!(decoded, err);
    assert!(
        cur.is_empty(),
        "DeleteTopics v0 ThrottleTimeMs leftover-empty"
    );
    assert_eq!(
        throttle, 0,
        "DeleteTopics v0 omits ThrottleTimeMs even when the body has a non-zero value"
    );

    let mut with = BytesMut::new();
    encode_delete_topics_response_with_throttle(&mut with, 1, &err, 3_600_000).unwrap();
    let mut zero = BytesMut::new();
    encode_delete_topics_response_with_throttle(&mut zero, 1, &err, 0).unwrap();
    assert_ne!(
        &with[..],
        &zero[..],
        "v1 ThrottleTimeMs is not always the JSON default 0"
    );
    let mut conv = BytesMut::new();
    encode_delete_topics_response(&mut conv, 1, &err).unwrap();
    assert_eq!(
        &conv[..],
        &zero[..],
        "encode_delete_topics_response still writes ThrottleTimeMs 0"
    );
    let mut v0_with = BytesMut::new();
    encode_delete_topics_response_with_throttle(&mut v0_with, 0, &err, 3_600_000).unwrap();
    let mut v0_zero = BytesMut::new();
    encode_delete_topics_response_with_throttle(&mut v0_zero, 0, &err, 0).unwrap();
    assert_eq!(
        &v0_with[..],
        &v0_zero[..],
        "v0 encode omits ThrottleTimeMs even when the body has a non-zero value"
    );
    assert_ne!(
        &v0_with[..],
        &with[..],
        "v1 adds ThrottleTimeMs; do not confuse with v4 flexible, v5 ErrorMessage, or v6 TopicId"
    );

    for version in [0_i16, 1, 4, 6] {
        let mut expected = BytesMut::new();
        encode_delete_topics_response_with_throttle(&mut expected, version, &err, 3_600_000)
            .unwrap();
        let mut got = BytesMut::new();
        DeleteTopicsRequest::error_response(&mut got, version, &topics, 16, 3_600_000).unwrap();
        assert_eq!(
            &got[..],
            &expected[..],
            "DeleteTopics v{version} getErrorResponse must match with_throttle encode"
        );
        let mut cur = got.as_ref();
        let (_, throttle) = decode_delete_topics_response(&mut cur, version).unwrap();
        if version >= 1 {
            assert_eq!(throttle, 3_600_000);
        } else {
            assert_eq!(throttle, 0);
        }
        assert!(
            cur.is_empty(),
            "DeleteTopics v{version} getErrorResponse leftover-empty"
        );
    }
}

#[test]
fn create_partitions_response_throttle_time_ms_matches_java() {
    // Kafka 4.0.0 CreatePartitionsResponse.json ThrottleTimeMs is
    // versions 0+ (INT32 on spoken v0–v3; first field). Official
    // Java CreatePartitionsRequest.getErrorResponse /
    // CreatePartitionsResponse.throttleTimeMs set / read it.
    // encode_create_partitions_response still writes the JSON
    // default 0. KIP-219 only changes shouldClientThrottle (v1+).
    // Empty-Results v0 == v1 (classic); v2 == v3 (flexible, KIP-599
    // same layout). This crate speaks 0–3. This is not
    // DescribeDelegationToken ThrottleTimeMs.
    let results: Vec<TopicResult> = vec![];
    for version in [0, 1, 2, 3] {
        let mut buf = BytesMut::new();
        encode_create_partitions_response_with_throttle(&mut buf, version, &results, 3_600_000)
            .unwrap();
        let mut cur = buf.as_ref();
        let (decoded, throttle) = decode_create_partitions_response(&mut cur, version).unwrap();
        assert_eq!(decoded, results);
        assert_eq!(throttle, 3_600_000);
        assert!(
            cur.is_empty(),
            "CreatePartitions v{version} ThrottleTimeMs leftover-empty"
        );
    }

    let mut with = BytesMut::new();
    encode_create_partitions_response_with_throttle(&mut with, 0, &results, 3_600_000).unwrap();
    let mut zero = BytesMut::new();
    encode_create_partitions_response_with_throttle(&mut zero, 0, &results, 0).unwrap();
    assert_ne!(
        &with[..],
        &zero[..],
        "v0 ThrottleTimeMs is not always the JSON default 0"
    );
    let mut conv = BytesMut::new();
    encode_create_partitions_response(&mut conv, 0, &results).unwrap();
    assert_eq!(
        &conv[..],
        &zero[..],
        "encode_create_partitions_response still writes ThrottleTimeMs 0"
    );

    let mut v1_with = BytesMut::new();
    encode_create_partitions_response_with_throttle(&mut v1_with, 1, &results, 3_600_000).unwrap();
    assert_eq!(
        &with[..],
        &v1_with[..],
        "empty-Results ThrottleTimeMs bodies: v0 == v1"
    );
    let mut v2_with = BytesMut::new();
    encode_create_partitions_response_with_throttle(&mut v2_with, 2, &results, 3_600_000).unwrap();
    assert_ne!(
        &v1_with[..],
        &v2_with[..],
        "v2 adds compact arrays/strings plus tagged fields"
    );
    let mut v3_with = BytesMut::new();
    encode_create_partitions_response_with_throttle(&mut v3_with, 3, &results, 3_600_000).unwrap();
    assert_eq!(
        &v2_with[..],
        &v3_with[..],
        "empty-Results ThrottleTimeMs bodies: v2 == v3"
    );
}

#[test]
fn create_partitions_error_response_matches_named_results() {
    let topics = [
        CreatePartitionsTopic::new("orders-topic-name-is-long", 8),
        CreatePartitionsTopic {
            name: "t".into(),
            count: 4,
            assignments: Some(vec![vec![1, 2], vec![3]]),
        },
    ];
    for version in 0..=3 {
        for throttle in [0_i32, 12] {
            let results =
                CreatePartitionsTopic::error_results(&topics, crate::error::NOT_CONTROLLER);
            let mut expected = BytesMut::new();
            encode_create_partitions_response_with_throttle(
                &mut expected,
                version,
                &results,
                throttle,
            )
            .unwrap();
            let mut got = BytesMut::new();
            CreatePartitionsRequest::error_response(
                &mut got,
                version,
                &topics,
                crate::error::NOT_CONTROLLER,
                throttle,
            )
            .unwrap();
            assert_eq!(
                got.as_ref(),
                expected.as_ref(),
                "version {version} throttle {throttle}"
            );
        }
    }
    let mut empty = BytesMut::new();
    CreatePartitionsRequest::error_response(&mut empty, 3, &[], 41, 1).unwrap();
    let mut expected_empty = BytesMut::new();
    encode_create_partitions_response_with_throttle(&mut expected_empty, 3, &[], 1).unwrap();
    assert_eq!(empty.as_ref(), expected_empty.as_ref());
    assert!(
        CreatePartitionsRequest::error_response(&mut BytesMut::new(), 4, &topics, 41, 0).is_err()
    );
}

#[test]
fn create_partitions_request_error_response_matches_java() {
    // Java 4.0 CreatePartitionsRequest.getErrorResponse copies Name
    // from each request topic and sets ThrottleTimeMs from the
    // argument. ErrorMessage stays JSON-null. Official Java
    // CreatePartitionsRequest.getErrorResponse. Convenience encode
    // still writes ThrottleTimeMs 0. This crate speaks 0–3. This is
    // not error_result leftover / error_counts / ThrottleTimeMs
    // leftover.
    let topics = [
        CreatePartitionsTopic::new("t", 3),
        CreatePartitionsTopic {
            name: "u".into(),
            count: 5,
            assignments: Some(vec![vec![1, 2]]),
        },
    ];
    let err = CreatePartitionsTopic::error_results(&topics, crate::error::NOT_COORDINATOR);
    assert_eq!(err.len(), 2);
    assert!(err.iter().all(|r| r.error_message.is_none()));
    for version in [0_i16, 1, 2, 3] {
        let mut buf = BytesMut::new();
        CreatePartitionsRequest::error_response(
            &mut buf,
            version,
            &topics,
            crate::error::NOT_COORDINATOR,
            3_600_000,
        )
        .unwrap();
        let mut cur = buf.as_ref();
        let (decoded, throttle) = decode_create_partitions_response(&mut cur, version).unwrap();
        assert_eq!(decoded, err);
        assert_eq!(throttle, 3_600_000);
        leftover_create_partitions_error_response(version, false, cur);
    }

    for version in [0_i16, 1, 2, 3] {
        let mut expected = BytesMut::new();
        encode_create_partitions_response_with_throttle(&mut expected, version, &err, 3_600_000)
            .unwrap();
        let mut got = BytesMut::new();
        CreatePartitionsRequest::error_response(
            &mut got,
            version,
            &topics,
            crate::error::NOT_COORDINATOR,
            3_600_000,
        )
        .unwrap();
        assert_eq!(
            &got[..],
            &expected[..],
            "CreatePartitions v{version} getErrorResponse must match with_throttle encode"
        );
    }

    let mut conv = BytesMut::new();
    encode_create_partitions_response(&mut conv, 0, &err).unwrap();
    let mut zero = BytesMut::new();
    encode_create_partitions_response_with_throttle(&mut zero, 0, &err, 0).unwrap();
    assert_eq!(
        &conv[..],
        &zero[..],
        "encode_create_partitions_response still writes ThrottleTimeMs 0"
    );

    for version in [0_i16, 2] {
        let mut buf = BytesMut::new();
        CreatePartitionsRequest::error_response(
            &mut buf,
            version,
            &[],
            crate::error::NOT_COORDINATOR,
            3_600_000,
        )
        .unwrap();
        let mut cur = buf.as_ref();
        let (decoded, throttle) = decode_create_partitions_response(&mut cur, version).unwrap();
        assert!(decoded.is_empty());
        assert_eq!(throttle, 3_600_000);
        leftover_create_partitions_error_response(version, true, cur);
    }
}

#[test]
fn create_partitions_request_round_trips() {
    let topics = vec![
        CreatePartitionsTopic {
            name: "orders".into(),
            count: 6,
            assignments: Some(vec![vec![1, 2], vec![2, 3]]),
        },
        CreatePartitionsTopic::new("payments", 4),
    ];
    for version in [0_i16, 1, 2, 3] {
        let mut buf = BytesMut::new();
        encode_create_partitions_request(&mut buf, version, &topics, 5_000, true).unwrap();
        let mut cur = &buf[..];
        let (decoded, timeout, validate_only) =
            decode_create_partitions_request(&mut cur, version).unwrap();
        assert!(cur.is_empty());
        assert_eq!(decoded, topics);
        assert_eq!(timeout, 5_000);
        assert!(validate_only);
    }
}

#[test]
fn create_partitions_response_round_trips() {
    let results = vec![
        TopicResult::new("orders", 0, None),
        TopicResult::new("payments", 3, Some("busy".into())),
    ];
    for version in [0_i16, 2, 3] {
        let mut buf = BytesMut::new();
        encode_create_partitions_response_with_throttle(&mut buf, version, &results, 12).unwrap();
        let mut cur = &buf[..];
        let (decoded, throttle) = decode_create_partitions_response(&mut cur, version).unwrap();
        assert!(cur.is_empty());
        assert_eq!(decoded, results);
        assert_eq!(throttle, 12);
    }
}

#[test]
fn create_partitions_not_controller_is_not_at_byte_four() {
    let results = vec![TopicResult::new("t", crate::error::NOT_CONTROLLER, None)];
    let mut buf = BytesMut::new();
    encode_create_partitions_response(&mut buf, 1, &results).unwrap();
    let b4 = buf.get(4).copied().unwrap();
    let b5 = buf.get(5).copied().unwrap();
    assert_ne!(
        i16::from_be_bytes([b4, b5]),
        crate::error::NOT_CONTROLLER,
        "throttle + topic-array length must not look like error 41"
    );
    let mut cur = &buf[..];
    let (got, ..) = decode_create_partitions_response(&mut cur, 1).unwrap();
    assert_eq!(got, results);
    assert!(
        !cur.has_remaining(),
        "CreatePartitions v1 NOT_CONTROLLER must be leftover-empty"
    );
}

#[test]
fn create_partitions_v1_request_matches_v0() {
    let topics = vec![CreatePartitionsTopic::new("t", 3)];
    let mut v0 = BytesMut::new();
    encode_create_partitions_request(&mut v0, 0, &topics, 5_000, false).unwrap();
    let mut v1 = BytesMut::new();
    encode_create_partitions_request(&mut v1, 1, &topics, 5_000, false).unwrap();
    assert_eq!(&v0[..], &v1[..], "CreatePartitions v1 request matches v0");
    let mut cur = &v1[..];
    let (decoded, timeout_ms, validate) = decode_create_partitions_request(&mut cur, 1).unwrap();
    assert_eq!(decoded, topics);
    assert_eq!(timeout_ms, 5_000);
    assert!(!validate);
    assert!(
        !cur.has_remaining(),
        "CreatePartitions v1 request must be leftover-empty"
    );
}

#[test]
fn create_partitions_v2_compact_layout_matches_independent_encode() {
    // Compact 1 topic "t", count 3, null assignments, timeout 5000,
    // validateOnly false, empty tagged fields.
    const REQ: &[u8] = &[
        0x02, 0x02, 0x74, 0x00, 0x00, 0x00, 0x03, 0x00, 0x00, 0x00, 0x00, 0x13, 0x88, 0x00, 0x00,
    ];
    let topics = vec![CreatePartitionsTopic::new("t", 3)];
    let mut buf = BytesMut::new();
    encode_create_partitions_request(&mut buf, 2, &topics, 5_000, false).unwrap();
    assert_eq!(&buf[..], REQ);
    let mut cur = &buf[..];
    let (decoded, timeout_ms, validate) = decode_create_partitions_request(&mut cur, 2).unwrap();
    assert_eq!(decoded, topics);
    assert_eq!(timeout_ms, 5_000);
    assert!(!validate);
    assert!(
        !cur.has_remaining(),
        "CreatePartitions v2 request must consume compact fields and tagged fields"
    );
    let mut v1 = BytesMut::new();
    encode_create_partitions_request(&mut v1, 1, &topics, 5_000, false).unwrap();
    assert_ne!(
        &buf[..],
        &v1[..],
        "CreatePartitions v2 must not be classic v1"
    );
    let mut v3 = BytesMut::new();
    encode_create_partitions_request(&mut v3, 3, &topics, 5_000, false).unwrap();
    assert_eq!(&buf[..], &v3[..], "CreatePartitions v3 request matches v2");
    assert!(
        encode_create_partitions_request(&mut BytesMut::new(), 4, &topics, 5_000, false).is_err(),
        "CreatePartitions v4+ is not spoken"
    );

    let results = vec![TopicResult::new("t", 0, None)];
    buf.clear();
    encode_create_partitions_response(&mut buf, 2, &results).unwrap();
    let mut cur = &buf[..];
    let (got, ..) = decode_create_partitions_response(&mut cur, 2).unwrap();
    assert_eq!(got, results);
    assert!(
        !cur.has_remaining(),
        "CreatePartitions v2 response must be leftover-empty"
    );
    let mut v3r = BytesMut::new();
    encode_create_partitions_response(&mut v3r, 3, &results).unwrap();
    assert_eq!(
        &buf[..],
        &v3r[..],
        "CreatePartitions v3 response matches v2"
    );
    let mut v1r = BytesMut::new();
    encode_create_partitions_response(&mut v1r, 1, &results).unwrap();
    assert_ne!(
        &buf[..],
        &v1r[..],
        "CreatePartitions v2 response must not be classic v1"
    );

    let err_results = CreatePartitionsTopic::error_results(&topics, crate::error::NOT_CONTROLLER);
    assert_eq!(
        err_results,
        vec![TopicResult::error(
            crate::error::NOT_CONTROLLER,
            Some("t"),
            [0; 16],
        )]
    );
    let first = err_results.first().expect("error topic");
    assert_eq!(first.name(), "t");
    assert_eq!(first.error_code(), crate::error::NOT_CONTROLLER);
    assert!(first.error_message().is_none());
    let two = vec![
        CreatePartitionsTopic::new("a", 3),
        CreatePartitionsTopic {
            name: "b".into(),
            count: 4,
            assignments: Some(vec![vec![1, 2]]),
        },
    ];
    let two_err =
        CreatePartitionsTopic::error_results(&two, crate::error::CLUSTER_AUTHORIZATION_FAILED);
    assert_eq!(two_err.len(), 2);
    assert_eq!(
        two.get(1)
            .expect("b topic")
            .error_result(crate::error::CLUSTER_AUTHORIZATION_FAILED)
            .name(),
        "b"
    );
    let empty = CreatePartitionsTopic::error_results(&[], crate::error::NOT_CONTROLLER);
    assert!(empty.is_empty());
    buf.clear();
    encode_create_partitions_response(&mut buf, 2, &err_results).unwrap();
    let mut cur = buf.as_ref();
    let (got, ..) = decode_create_partitions_response(&mut cur, 2).unwrap();
    assert_eq!(got, err_results);
    assert!(
        !cur.has_remaining(),
        "CreatePartitions v2 getErrorResponse leftover-empty; leftover {} bytes",
        cur.remaining()
    );
    buf.clear();
    encode_create_partitions_response(&mut buf, 1, &err_results).unwrap();
    let mut cur = buf.as_ref();
    let (got, ..) = decode_create_partitions_response(&mut cur, 1).unwrap();
    assert_eq!(got, err_results);
    assert!(
        !cur.has_remaining(),
        "CreatePartitions v1 getErrorResponse leftover-empty; leftover {} bytes",
        cur.remaining()
    );
    buf.clear();
    encode_create_partitions_response(&mut buf, 0, &err_results).unwrap();
    let mut cur = buf.as_ref();
    let (got, ..) = decode_create_partitions_response(&mut cur, 0).unwrap();
    assert_eq!(got, err_results);
    assert!(
        !cur.has_remaining(),
        "CreatePartitions v0 getErrorResponse leftover-empty; leftover {} bytes",
        cur.remaining()
    );
    buf.clear();
    encode_create_partitions_response(&mut buf, 2, &two_err).unwrap();
    let mut cur = buf.as_ref();
    let (got, ..) = decode_create_partitions_response(&mut cur, 2).unwrap();
    assert_eq!(got, two_err);
    assert!(
        !cur.has_remaining(),
        "CreatePartitions two-topic getErrorResponse leftover-empty; leftover {} bytes",
        cur.remaining()
    );
    buf.clear();
    encode_create_partitions_response(&mut buf, 2, &empty).unwrap();
    let mut cur = buf.as_ref();
    let (got, ..) = decode_create_partitions_response(&mut cur, 2).unwrap();
    assert_eq!(got, empty);
    assert!(
        !cur.has_remaining(),
        "CreatePartitions empty getErrorResponse leftover-empty; leftover {} bytes",
        cur.remaining()
    );
}

#[test]
fn create_partitions_assignments_roundtrip() {
    let topics = vec![CreatePartitionsTopic {
        name: "t".into(),
        count: 3,
        assignments: Some(vec![vec![1, 2]]),
    }];
    const V2: &[u8] = &[
        0x02, 0x02, 0x74, 0x00, 0x00, 0x00, 0x03, 0x02, 0x03, 0x00, 0x00, 0x00, 0x01, 0x00, 0x00,
        0x00, 0x02, 0x00, 0x00, 0x00, 0x00, 0x13, 0x88, 0x00, 0x00,
    ];
    let mut buf = BytesMut::new();
    encode_create_partitions_request(&mut buf, 2, &topics, 5_000, false).unwrap();
    assert_eq!(&buf[..], V2);
    let mut cur = &buf[..];
    let (decoded, timeout_ms, validate) = decode_create_partitions_request(&mut cur, 2).unwrap();
    assert_eq!(decoded, topics);
    assert_eq!(timeout_ms, 5_000);
    assert!(!validate);
    assert!(
        !cur.has_remaining(),
        "CreatePartitions v2 assignments request must be leftover-empty"
    );
    buf.clear();
    encode_create_partitions_request(&mut buf, 0, &topics, 5_000, false).unwrap();
    let mut cur = &buf[..];
    let (decoded0, _, _) = decode_create_partitions_request(&mut cur, 0).unwrap();
    assert_eq!(decoded0, topics);
    assert!(
        !cur.has_remaining(),
        "CreatePartitions v0 assignments request must be leftover-empty"
    );
}

#[test]
fn create_partitions_flexible_not_controller_is_leftover_empty() {
    let results = vec![TopicResult::new(
        "t",
        crate::error::NOT_CONTROLLER,
        Some("Not controller".into()),
    )];
    assert!(!CreatePartitionsResponse::should_client_throttle(0));
    assert!(CreatePartitionsResponse::should_client_throttle(1));
    for version in [2i16, 3] {
        let mut buf = BytesMut::new();
        encode_create_partitions_response(&mut buf, version, &results).unwrap();
        let mut cur = &buf[..];
        let (got, ..) = decode_create_partitions_response(&mut cur, version).unwrap();
        assert_eq!(got, results);
        assert!(
            !cur.has_remaining(),
            "CreatePartitions v{version} NOT_CONTROLLER must be leftover-empty"
        );
    }
}

#[test]
fn delete_topics_not_controller_is_not_at_byte_four() {
    let results = vec![TopicResult::new("t", crate::error::NOT_CONTROLLER, None)];
    let mut buf = BytesMut::new();
    encode_delete_topics_response(&mut buf, 3, &results).unwrap();
    let b4 = buf.get(4).copied().unwrap();
    let b5 = buf.get(5).copied().unwrap();
    assert_ne!(
        i16::from_be_bytes([b4, b5]),
        crate::error::NOT_CONTROLLER,
        "throttle + topic-array length must not look like error 41"
    );
    let mut cur = &buf[..];
    assert_eq!(
        decode_delete_topics_response(&mut cur, 3).unwrap().0,
        results
    );
    assert!(
        !cur.has_remaining(),
        "DeleteTopics v3 NOT_CONTROLLER must be leftover-empty"
    );
}
