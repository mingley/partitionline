use super::*;
use std::collections::HashMap;

#[test]
fn delete_records_response_error_counts_matches_java() {
    assert!(DeleteRecordsResponse::error_counts(&[]).is_empty());
    let counts = DeleteRecordsResponse::error_counts(&[
        DeletedRecordsTopic {
            topic: "ok".into(),
            partitions: vec![
                DeletedRecordsPartition::error(0, 0),
                DeletedRecordsPartition::error(1, crate::error::NOT_LEADER_OR_FOLLOWER),
            ],
        },
        DeletedRecordsTopic {
            topic: "missing".into(),
            partitions: vec![DeletedRecordsPartition::error(
                0,
                crate::error::UNKNOWN_TOPIC_OR_PARTITION,
            )],
        },
        DeletedRecordsTopic {
            topic: "ok2".into(),
            partitions: vec![DeletedRecordsPartition::error(0, 0)],
        },
    ]);
    assert_eq!(
        counts,
        HashMap::from([
            (0, 2),
            (crate::error::NOT_LEADER_OR_FOLLOWER, 1),
            (crate::error::UNKNOWN_TOPIC_OR_PARTITION, 1),
        ])
    );
}

#[test]
fn delete_records_sentinels_match_java() {
    assert_eq!(DeleteRecordsRequest::HIGH_WATERMARK, -1);
    assert_eq!(DeletedRecordsPartition::INVALID_LOW_WATERMARK, -1);
    assert!(!DeleteRecordsResponse::should_client_throttle(0));
    assert!(DeleteRecordsResponse::should_client_throttle(1));
    let mut buf = BytesMut::new();
    encode_delete_records_request(
        &mut buf,
        2,
        "t",
        0,
        DeleteRecordsRequest::HIGH_WATERMARK,
        1000,
    )
    .unwrap();
    let mut cur = buf.as_ref();
    let (topic, part, off, timeout) = decode_delete_records_request(&mut cur, 2).unwrap();
    assert_eq!((topic.as_str(), part, off, timeout), ("t", 0, -1, 1000));
    assert!(
        !cur.has_remaining(),
        "DeleteRecords HIGH_WATERMARK request must be leftover-empty"
    );
    let mut resp = BytesMut::new();
    encode_delete_records_response(
        &mut resp,
        2,
        "t",
        0,
        DeletedRecordsPartition::INVALID_LOW_WATERMARK,
        6,
    )
    .unwrap();
    let mut cur = resp.as_ref();
    let (p, low, err) = decode_delete_records_response(&mut cur, 2).unwrap();
    assert_eq!(
        (p, low, err),
        (0, DeletedRecordsPartition::INVALID_LOW_WATERMARK, 6)
    );
    assert!(
        !cur.has_remaining(),
        "DeleteRecords INVALID_LOW_WATERMARK response must be leftover-empty"
    );
    let topic = DeleteRecordsTopic {
        topic: "t".into(),
        partitions: vec![
            DeleteRecordsPartition {
                partition: 0,
                offset: 5,
            },
            DeleteRecordsPartition {
                partition: 1,
                offset: DeleteRecordsRequest::HIGH_WATERMARK,
            },
        ],
    };
    let result = topic.error_result(crate::error::UNKNOWN_TOPIC_OR_PARTITION);
    assert_eq!(
        result,
        DeletedRecordsTopic {
            topic: "t".into(),
            partitions: vec![
                DeletedRecordsPartition::error(0, crate::error::UNKNOWN_TOPIC_OR_PARTITION),
                DeletedRecordsPartition::error(1, crate::error::UNKNOWN_TOPIC_OR_PARTITION),
            ],
        }
    );
    assert_eq!(
        result.partitions.first().map(|p| p.low_watermark),
        Some(DeletedRecordsPartition::INVALID_LOW_WATERMARK)
    );
    let mut err = BytesMut::new();
    encode_delete_records_topics_response(&mut err, 2, std::slice::from_ref(&result)).unwrap();
    let mut cur = err.as_ref();
    let (decoded, ..) = decode_delete_records_topics_response(&mut cur, 2).unwrap();
    assert_eq!(decoded, vec![result]);
    assert!(
        !cur.has_remaining(),
        "DeleteRecords getErrorResponse leftover-empty; leftover {} bytes",
        cur.remaining()
    );
}

#[test]
fn delete_records_request_round_trips() {
    let topics = vec![
        DeleteRecordsTopic {
            topic: "orders".into(),
            partitions: vec![
                DeleteRecordsPartition {
                    partition: 0,
                    offset: 10,
                },
                DeleteRecordsPartition {
                    partition: 1,
                    offset: 20,
                },
            ],
        },
        DeleteRecordsTopic {
            topic: "payments".into(),
            partitions: vec![DeleteRecordsPartition {
                partition: 0,
                offset: 5,
            }],
        },
    ];
    for version in [0_i16, 1, 2] {
        let mut buf = BytesMut::new();
        encode_delete_records_topics_request(&mut buf, version, &topics, 1_000).unwrap();
        let mut cur = &buf[..];
        let (decoded, timeout) = decode_delete_records_topics_request(&mut cur, version).unwrap();
        assert!(cur.is_empty());
        assert_eq!(decoded, topics);
        assert_eq!(timeout, 1_000);
    }
}

#[test]
fn delete_records_response_round_trips() {
    let topics = vec![
        DeletedRecordsTopic {
            topic: "orders".into(),
            partitions: vec![
                DeletedRecordsPartition {
                    partition: 0,
                    low_watermark: 10,
                    error_code: 0,
                },
                DeletedRecordsPartition {
                    partition: 1,
                    low_watermark: -1,
                    error_code: 1,
                },
            ],
        },
        DeletedRecordsTopic {
            topic: "payments".into(),
            partitions: vec![DeletedRecordsPartition::error(0, 3)],
        },
    ];
    for version in [0_i16, 1, 2] {
        let mut buf = BytesMut::new();
        encode_delete_records_topics_response_with_throttle(&mut buf, version, &topics, 12)
            .unwrap();
        let mut cur = &buf[..];
        let (decoded, throttle) = decode_delete_records_topics_response(&mut cur, version).unwrap();
        assert!(cur.is_empty());
        assert_eq!(decoded, topics);
        assert_eq!(throttle, 12);
    }
}

#[test]
fn delete_records_v1_roundtrip() {
    let mut buf = BytesMut::new();
    encode_delete_records_request(&mut buf, 1, "t", 0, 5, 1000).unwrap();
    let mut cur = &buf[..];
    let (topic, part, off, timeout) = decode_delete_records_request(&mut cur, 1).unwrap();
    assert_eq!((topic.as_str(), part, off, timeout), ("t", 0, 5, 1000));
    assert!(
        !cur.has_remaining(),
        "DeleteRecords v1 request must be leftover-empty"
    );
    buf.clear();
    encode_delete_records_response(&mut buf, 1, "t", 0, 5, 0).unwrap();
    let mut cur = &buf[..];
    let (p, low, err) = decode_delete_records_response(&mut cur, 1).unwrap();
    assert_eq!((p, low, err), (0, 5, 0));
    assert!(
        !cur.has_remaining(),
        "DeleteRecords v1 response must be leftover-empty"
    );
}

#[test]
fn delete_records_v2_compact_layout_matches_independent_encode() {
    // Compact 1 topic "t", 1 partition 0, offset 5, timeout 1000,
    // empty tagged fields on partition, topic, and top-level.
    const REQ: &[u8] = &[
        0x02, 0x02, 0x74, 0x02, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00,
        0x05, 0x00, 0x00, 0x00, 0x00, 0x03, 0xe8, 0x00,
    ];
    let mut buf = BytesMut::new();
    encode_delete_records_request(&mut buf, 2, "t", 0, 5, 1000).unwrap();
    assert_eq!(&buf[..], REQ);
    let mut cur = &buf[..];
    let (topic, part, off, timeout) = decode_delete_records_request(&mut cur, 2).unwrap();
    assert_eq!((topic.as_str(), part, off, timeout), ("t", 0, 5, 1000));
    assert!(
        !cur.has_remaining(),
        "DeleteRecords v2 request must consume compact fields and tagged fields"
    );
    let mut v1 = BytesMut::new();
    encode_delete_records_request(&mut v1, 1, "t", 0, 5, 1000).unwrap();
    assert_ne!(&buf[..], &v1[..], "DeleteRecords v2 must not be classic v1");
    assert!(
        encode_delete_records_request(&mut BytesMut::new(), 3, "t", 0, 5, 1000).is_err(),
        "DeleteRecords v3+ is not spoken"
    );

    buf.clear();
    encode_delete_records_response(&mut buf, 2, "t", 0, 5, 0).unwrap();
    let mut cur = &buf[..];
    let (p, low, err) = decode_delete_records_response(&mut cur, 2).unwrap();
    assert_eq!((p, low, err), (0, 5, 0));
    assert!(
        !cur.has_remaining(),
        "DeleteRecords v2 response must be leftover-empty"
    );
    let mut v1r = BytesMut::new();
    encode_delete_records_response(&mut v1r, 1, "t", 0, 5, 0).unwrap();
    assert_ne!(
        &buf[..],
        &v1r[..],
        "DeleteRecords v2 response must not be classic v1"
    );
    let mut v0r = BytesMut::new();
    encode_delete_records_response(&mut v0r, 0, "t", 0, 5, 0).unwrap();
    assert_eq!(
        &v1r[..],
        &v0r[..],
        "DeleteRecords v0 and v1 both write ThrottleTimeMs (JSON 0+)"
    );
    let mut cur = &v0r[..];
    let (p0, low0, err0) = decode_delete_records_response(&mut cur, 0).unwrap();
    assert_eq!((p0, low0, err0), (0, 5, 0));
    assert!(
        !cur.has_remaining(),
        "DeleteRecords v0 response must be leftover-empty"
    );
}

#[test]
fn delete_records_v2_topics_array_of_two_partitions() {
    let topics = vec![DeleteRecordsTopic {
        topic: "t".into(),
        partitions: vec![
            DeleteRecordsPartition {
                partition: 0,
                offset: 5,
            },
            DeleteRecordsPartition {
                partition: 1,
                offset: 9,
            },
        ],
    }];
    let mut buf = BytesMut::new();
    encode_delete_records_topics_request(&mut buf, 2, &topics, 1000).unwrap();
    let mut cur = buf.as_ref();
    let (got, timeout) = decode_delete_records_topics_request(&mut cur, 2).unwrap();
    assert_eq!(timeout, 1000);
    assert_eq!(got, topics);
    assert!(
        !cur.has_remaining(),
        "DeleteRecords v2 Topics-of-2 leftover-empty"
    );
    // Compact 1 topic "t", 2 partitions, timeout 1000, tagged fields.
    const REQ: &[u8] = &[
        0x02, 0x02, 0x74, 0x03, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00,
        0x05, 0x00, 0x00, 0x00, 0x00, 0x01, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x09, 0x00,
        0x00, 0x00, 0x00, 0x03, 0xe8, 0x00,
    ];
    assert_eq!(&buf[..], REQ);

    let one = vec![DeleteRecordsTopic {
        topic: "t".into(),
        partitions: vec![DeleteRecordsPartition {
            partition: 0,
            offset: 5,
        }],
    }];
    let mut via_topics = BytesMut::new();
    encode_delete_records_topics_request(&mut via_topics, 2, &one, 1000).unwrap();
    let mut via_one = BytesMut::new();
    encode_delete_records_request(&mut via_one, 2, "t", 0, 5, 1000).unwrap();
    assert_eq!(
        via_topics.as_ref(),
        via_one.as_ref(),
        "Topics of 1 must match encode_delete_records_request"
    );

    let resp = vec![DeletedRecordsTopic {
        topic: "t".into(),
        partitions: vec![
            DeletedRecordsPartition {
                partition: 0,
                low_watermark: 5,
                error_code: 0,
            },
            DeletedRecordsPartition {
                partition: 1,
                low_watermark: 9,
                error_code: 0,
            },
        ],
    }];
    buf.clear();
    encode_delete_records_topics_response(&mut buf, 2, &resp).unwrap();
    let mut cur = buf.as_ref();
    let (decoded, ..) = decode_delete_records_topics_response(&mut cur, 2).unwrap();
    assert_eq!(decoded, resp);
    assert!(
        !cur.has_remaining(),
        "DeleteRecords v2 Topics-of-2 response leftover-empty"
    );
}

#[test]
fn delete_records_error_response_matches_named_results() {
    let topics = [
        DeleteRecordsTopic {
            topic: "orders-topic-name-is-long".into(),
            partitions: vec![
                DeleteRecordsPartition {
                    partition: 0,
                    offset: 10,
                },
                DeleteRecordsPartition {
                    partition: 2,
                    offset: 40,
                },
            ],
        },
        DeleteRecordsTopic {
            topic: "t".into(),
            partitions: Vec::new(),
        },
    ];
    for version in 0..=2 {
        for throttle in [0_i32, 12] {
            let results: Vec<DeletedRecordsTopic> = topics
                .iter()
                .map(|topic| topic.error_result(crate::error::NOT_CONTROLLER))
                .collect();
            let mut expected = BytesMut::new();
            encode_delete_records_topics_response_with_throttle(
                &mut expected,
                version,
                &results,
                throttle,
            )
            .unwrap();
            let mut got = BytesMut::new();
            DeleteRecordsRequest::error_response(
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
    DeleteRecordsRequest::error_response(&mut empty, 2, &[], 41, 1).unwrap();
    let mut expected_empty = BytesMut::new();
    encode_delete_records_topics_response_with_throttle(&mut expected_empty, 2, &[], 1).unwrap();
    assert_eq!(empty.as_ref(), expected_empty.as_ref());
    assert!(DeleteRecordsRequest::error_response(&mut BytesMut::new(), 3, &topics, 41, 0).is_err());
}

#[test]
fn delete_records_throttle_time_ms_matches_java() {
    let topics = [DeleteRecordsTopic {
        topic: "t".into(),
        partitions: vec![
            DeleteRecordsPartition {
                partition: 0,
                offset: 5,
            },
            DeleteRecordsPartition {
                partition: 1,
                offset: DeleteRecordsRequest::HIGH_WATERMARK,
            },
        ],
    }];
    let err = topics
        .iter()
        .map(|topic| topic.error_result(16))
        .collect::<Vec<_>>();
    for version in [0_i16, 1, 2] {
        let mut buf = BytesMut::new();
        DeleteRecordsRequest::error_response(&mut buf, version, &topics, 16, 3_600_000).unwrap();
        let mut cur = buf.as_ref();
        let (decoded, throttle) = decode_delete_records_topics_response(&mut cur, version).unwrap();
        assert_eq!(decoded, err);
        assert_eq!(throttle, 3_600_000);
        assert!(
            cur.is_empty(),
            "DeleteRecords v{version} ThrottleTimeMs leftover-empty"
        );
    }

    let mut with = BytesMut::new();
    encode_delete_records_topics_response_with_throttle(&mut with, 0, &err, 3_600_000).unwrap();
    let mut zero = BytesMut::new();
    encode_delete_records_topics_response_with_throttle(&mut zero, 0, &err, 0).unwrap();
    assert_ne!(
        &with[..],
        &zero[..],
        "v0 ThrottleTimeMs is not always the JSON default 0"
    );
    let mut conv = BytesMut::new();
    encode_delete_records_topics_response(&mut conv, 0, &err).unwrap();
    assert_eq!(
        &conv[..],
        &zero[..],
        "encode_delete_records_topics_response still writes ThrottleTimeMs 0"
    );
    let mut v1_with = BytesMut::new();
    encode_delete_records_topics_response_with_throttle(&mut v1_with, 1, &err, 3_600_000).unwrap();
    assert_eq!(
        &with[..],
        &v1_with[..],
        "v0 and v1 both write ThrottleTimeMs (JSON 0+); do not confuse with v2 flexible"
    );
    let mut v2_with = BytesMut::new();
    encode_delete_records_topics_response_with_throttle(&mut v2_with, 2, &err, 3_600_000).unwrap();
    assert_ne!(
        &v1_with[..],
        &v2_with[..],
        "v2 adds compact arrays/strings plus tagged fields"
    );

    for version in [0_i16, 1, 2] {
        let mut expected = BytesMut::new();
        encode_delete_records_topics_response_with_throttle(
            &mut expected,
            version,
            &err,
            3_600_000,
        )
        .unwrap();
        let mut got = BytesMut::new();
        DeleteRecordsRequest::error_response(&mut got, version, &topics, 16, 3_600_000).unwrap();
        assert_eq!(
            &got[..],
            &expected[..],
            "DeleteRecords v{version} getErrorResponse must match with_throttle encode"
        );
        let mut cur = got.as_ref();
        let (decoded, throttle) = decode_delete_records_topics_response(&mut cur, version).unwrap();
        assert_eq!(decoded, err);
        assert_eq!(throttle, 3_600_000);
        assert!(
            cur.is_empty(),
            "DeleteRecords v{version} getErrorResponse leftover-empty"
        );
    }
}
