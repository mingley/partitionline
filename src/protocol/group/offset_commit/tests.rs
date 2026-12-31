use super::super::heartbeat::HeartbeatResponse;
use super::super::sync::SyncGroupResponse;
use super::*;

#[test]
fn offset_commit_defaults_match_java() {
    assert_eq!(DEFAULT_GENERATION_ID, -1);
    assert_eq!(DEFAULT_MEMBER_ID, "");
    assert_eq!(DEFAULT_RETENTION_TIME, -1);
    assert!(!OffsetCommitResponse::should_client_throttle(3));
    assert!(OffsetCommitResponse::should_client_throttle(4));
    assert!(!SyncGroupResponse::should_client_throttle(1));
    assert!(SyncGroupResponse::should_client_throttle(2));
    assert!(!HeartbeatResponse::should_client_throttle(1));
    assert!(HeartbeatResponse::should_client_throttle(2));
}
#[test]
fn offset_commit_response_error_counts_matches_java() {
    assert!(OffsetCommitResponse::error_counts(&[]).is_empty());
    let counts = OffsetCommitResponse::error_counts(&[
        OffsetCommitResponseTopic {
            topic: "ok".into(),
            partitions: vec![
                OffsetCommitResponsePartition::error(0, 0),
                OffsetCommitResponsePartition::error(1, crate::error::NOT_LEADER_OR_FOLLOWER),
            ],
        },
        OffsetCommitResponseTopic {
            topic: "missing".into(),
            partitions: vec![OffsetCommitResponsePartition::error(
                0,
                crate::error::UNKNOWN_TOPIC_OR_PARTITION,
            )],
        },
        OffsetCommitResponseTopic {
            topic: "ok2".into(),
            partitions: vec![OffsetCommitResponsePartition::error(0, 0)],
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
fn offset_commit_response_from_errors_matches_java() {
    // Java OffsetCommitResponse(int, Map): HashMap.getOrDefault by
    // topic name, then partitions().add. Empty map is empty. A later
    // entry for the same name appends even when another topic sits
    // between. Duplicate partitions for the same pair are kept
    // (ArrayList).
    assert!(OffsetCommitResponse::from_errors(std::iter::empty::<(&str, i32, i16)>()).is_empty());
    let grouped = OffsetCommitResponse::from_errors([
        ("a", 0, crate::error::UNKNOWN_TOPIC_OR_PARTITION),
        ("b", 0, crate::error::NOT_LEADER_OR_FOLLOWER),
        ("a", 1, 0i16),
    ]);
    assert_eq!(
        grouped,
        vec![
            OffsetCommitResponseTopic {
                topic: "a".into(),
                partitions: vec![
                    OffsetCommitResponsePartition::error(
                        0,
                        crate::error::UNKNOWN_TOPIC_OR_PARTITION,
                    ),
                    OffsetCommitResponsePartition::error(1, 0),
                ],
            },
            OffsetCommitResponseTopic {
                topic: "b".into(),
                partitions: vec![OffsetCommitResponsePartition::error(
                    0,
                    crate::error::NOT_LEADER_OR_FOLLOWER,
                )],
            },
        ]
    );
    let dup = OffsetCommitResponse::from_errors([
        ("t", 0, 0i16),
        ("t", 0, crate::error::NOT_LEADER_OR_FOLLOWER),
    ]);
    assert_eq!(
        dup,
        vec![OffsetCommitResponseTopic {
            topic: "t".into(),
            partitions: vec![
                OffsetCommitResponsePartition::error(0, 0),
                OffsetCommitResponsePartition::error(0, crate::error::NOT_LEADER_OR_FOLLOWER),
            ],
        }]
    );
    let mut buf = BytesMut::new();
    encode_offset_commit_topics_response(&mut buf, 2, &grouped).unwrap();
    let mut cur = buf.as_ref();
    let (decoded, ..) = decode_offset_commit_topics_response(&mut cur, 2).unwrap();
    assert_eq!(decoded, grouped);
    assert!(cur.is_empty(), "{} bytes left over", cur.len());
    buf.clear();
    encode_offset_commit_topics_response(&mut buf, 8, &grouped).unwrap();
    let mut cur = buf.as_ref();
    let (decoded, ..) = decode_offset_commit_topics_response(&mut cur, 8).unwrap();
    assert_eq!(decoded, grouped);
    assert!(cur.is_empty(), "{} bytes left over", cur.len());
}
#[test]
fn offset_commit_encode_from_errors_matches_grouped_results() {
    let rows = [
        ("orders-topic-name-is-long", 2, 0i16),
        ("payments", 1, 16),
        ("orders-topic-name-is-long", 0, 0),
        ("orders-topic-name-is-long", 2, 42),
    ];
    for version in 2..=9 {
        for throttle in [0_i32, 12] {
            let grouped = OffsetCommitResponse::from_errors(rows);
            let mut expected = BytesMut::new();
            encode_offset_commit_topics_response_with_throttle(
                &mut expected,
                version,
                &grouped,
                throttle,
            )
            .unwrap();
            let mut got = BytesMut::new();
            OffsetCommitResponse::encode_from_errors(&mut got, version, rows, throttle).unwrap();
            assert_eq!(
                got.as_ref(),
                expected.as_ref(),
                "version {version} throttle {throttle}"
            );
        }
    }
    assert!(OffsetCommitResponse::encode_from_errors(&mut BytesMut::new(), 1, rows, 0).is_err());
    assert!(OffsetCommitResponse::encode_from_errors(&mut BytesMut::new(), 10, rows, 0).is_err());
}
#[test]
fn offset_commit_response_encode_from_errors_matches_java() {
    // Java 4.0 OffsetCommitResponse(int, Map): Topics from from_errors;
    // ThrottleTimeMs from the argument on v3+. Convenience encode still writes
    // ThrottleTimeMs 0.
    let rows = [
        ("a", 0, crate::error::UNKNOWN_TOPIC_OR_PARTITION),
        ("b", 0, crate::error::NOT_LEADER_OR_FOLLOWER),
        ("a", 1, 0i16),
    ];
    check_offset_commit_encode_from_errors(2, &rows, 3_600_000);
    check_offset_commit_encode_from_errors(2, &[], 0);
    check_offset_commit_encode_from_errors(3, &rows, 3_600_000);
    check_offset_commit_encode_from_errors(3, &[], 0);
    check_offset_commit_encode_from_errors(8, &rows, 3_600_000);
    check_offset_commit_encode_from_errors(8, &[], 0);
    check_offset_commit_encode_from_errors(9, &rows, 3_600_000);
    check_offset_commit_encode_from_errors(9, &[], 0);

    let grouped = OffsetCommitResponse::from_errors(rows);
    let mut encoded = BytesMut::new();
    OffsetCommitResponse::encode_from_errors(&mut encoded, 3, rows, 3_600_000).unwrap();
    let mut with = BytesMut::new();
    encode_offset_commit_topics_response_with_throttle(&mut with, 3, &grouped, 3_600_000).unwrap();
    assert_eq!(
        encoded, with,
        "encode_from_errors is from_errors then with_throttle"
    );
    let mut conv = BytesMut::new();
    encode_offset_commit_topics_response(&mut conv, 3, &grouped).unwrap();
    assert_ne!(
        encoded, conv,
        "convenience encode still writes ThrottleTimeMs 0"
    );

    let mut v2_with = BytesMut::new();
    OffsetCommitResponse::encode_from_errors(&mut v2_with, 2, rows, 3_600_000).unwrap();
    let mut v2_zero = BytesMut::new();
    OffsetCommitResponse::encode_from_errors(&mut v2_zero, 2, rows, 0).unwrap();
    assert_eq!(
        v2_with, v2_zero,
        "v2 omits ThrottleTimeMs even when the argument is non-zero"
    );
    let mut v2_cur = v2_with.as_ref();
    let (.., v2_throttle) = decode_offset_commit_topics_response(&mut v2_cur, 2).unwrap();
    assert_eq!(v2_throttle, 0, "v2 decode fills ThrottleTimeMs 0");

    let mut none = BytesMut::new();
    OffsetCommitResponse::encode_from_errors(
        &mut none,
        8,
        std::iter::empty::<(&str, i32, i16)>(),
        0,
    )
    .unwrap();
    let mut conv_empty = BytesMut::new();
    encode_offset_commit_topics_response(&mut conv_empty, 8, &[]).unwrap();
    assert_eq!(
        none, conv_empty,
        "from_errors(empty) plus throttle 0 equals convenience encode"
    );
}
fn check_offset_commit_encode_from_errors(
    version: i16,
    response_data: &[(&str, i32, i16)],
    throttle_time_ms: i32,
) {
    let mut buf = BytesMut::new();
    OffsetCommitResponse::encode_from_errors(
        &mut buf,
        version,
        response_data.iter().copied(),
        throttle_time_ms,
    )
    .unwrap();
    let mut cur = buf.as_ref();
    let (decoded, decoded_throttle) =
        decode_offset_commit_topics_response(&mut cur, version).unwrap();
    assert_eq!(
        decoded,
        OffsetCommitResponse::from_errors(response_data.iter().copied())
    );
    if version >= 3 {
        assert_eq!(decoded_throttle, throttle_time_ms);
    } else {
        assert_eq!(decoded_throttle, 0);
    }
    assert!(cur.is_empty(), "{} bytes left over", cur.len());
}
#[test]
fn offset_commit_response_add_partition_matches_java() {
    // Java 4.0 OffsetCommitResponse.Builder.addPartition: getOrCreate topic by
    // name, then partitions().add. Empty Topics plus one call is a singleton
    // topic. A later call for the same name appends even when another topic sits
    // between. Duplicate partitions for the same pair are kept (ArrayList).
    // from_errors is a batch of this helper.
    assert_eq!(
        OffsetCommitResponse::add_partition(&[], "t", 0, 0),
        OffsetCommitResponse::from_errors([("t", 0, 0i16)])
    );
    let grouped = OffsetCommitResponse::add_partition(
        &OffsetCommitResponse::add_partition(
            &OffsetCommitResponse::add_partition(
                &[],
                "a",
                0,
                crate::error::UNKNOWN_TOPIC_OR_PARTITION,
            ),
            "b",
            0,
            crate::error::NOT_LEADER_OR_FOLLOWER,
        ),
        "a",
        1,
        0,
    );
    assert_eq!(
        grouped,
        OffsetCommitResponse::from_errors([
            ("a", 0, crate::error::UNKNOWN_TOPIC_OR_PARTITION),
            ("b", 0, crate::error::NOT_LEADER_OR_FOLLOWER),
            ("a", 1, 0i16),
        ])
    );
    let dup = OffsetCommitResponse::add_partition(
        &OffsetCommitResponse::add_partition(&[], "t", 0, 0),
        "t",
        0,
        crate::error::NOT_LEADER_OR_FOLLOWER,
    );
    assert_eq!(
        dup,
        OffsetCommitResponse::from_errors([
            ("t", 0, 0i16),
            ("t", 0, crate::error::NOT_LEADER_OR_FOLLOWER),
        ])
    );
    check_offset_commit_add_partition(2, &grouped);
    check_offset_commit_add_partition(2, &[]);
    check_offset_commit_add_partition(3, &grouped);
    check_offset_commit_add_partition(3, &[]);
    check_offset_commit_add_partition(8, &grouped);
    check_offset_commit_add_partition(8, &[]);
    check_offset_commit_add_partition(9, &grouped);
    check_offset_commit_add_partition(9, &[]);
}
fn check_offset_commit_add_partition(version: i16, topics: &[OffsetCommitResponseTopic]) {
    let mut buf = BytesMut::new();
    encode_offset_commit_topics_response(&mut buf, version, topics).unwrap();
    let mut cur = buf.as_ref();
    let (decoded, throttle) = decode_offset_commit_topics_response(&mut cur, version).unwrap();
    assert_eq!(throttle, 0);
    assert_eq!(decoded, topics);
    assert!(cur.is_empty(), "{} bytes left over", cur.len());
}
#[test]
fn offset_commit_response_add_partitions_matches_java() {
    // Java 4.0 OffsetCommitResponse.Builder.addPartitions: getOrCreate topic by
    // name, then partitions().add for each element with a shared Errors. Empty
    // Topics plus an empty list still creates the topic (getOrCreateTopic before
    // forEach). A non-empty list equals repeated addPartition.
    let empty_created = OffsetCommitResponse::add_partitions(&[], "t", &[], 0);
    assert_eq!(
        empty_created,
        vec![OffsetCommitResponseTopic {
            topic: "t".into(),
            partitions: Vec::new(),
        }]
    );
    assert_eq!(
        OffsetCommitResponse::add_partitions(
            &[],
            "a",
            &[0, 1],
            crate::error::UNKNOWN_TOPIC_OR_PARTITION,
        ),
        OffsetCommitResponse::add_partition(
            &OffsetCommitResponse::add_partition(
                &[],
                "a",
                0,
                crate::error::UNKNOWN_TOPIC_OR_PARTITION,
            ),
            "a",
            1,
            crate::error::UNKNOWN_TOPIC_OR_PARTITION,
        )
    );
    let grouped = OffsetCommitResponse::add_partitions(
        &OffsetCommitResponse::add_partition(&[], "b", 0, crate::error::NOT_LEADER_OR_FOLLOWER),
        "a",
        &[0, 1],
        crate::error::UNKNOWN_TOPIC_OR_PARTITION,
    );
    assert_eq!(
        grouped,
        OffsetCommitResponse::from_errors([
            ("b", 0, crate::error::NOT_LEADER_OR_FOLLOWER),
            ("a", 0, crate::error::UNKNOWN_TOPIC_OR_PARTITION),
            ("a", 1, crate::error::UNKNOWN_TOPIC_OR_PARTITION),
        ])
    );
    check_offset_commit_add_partitions(2, &grouped);
    check_offset_commit_add_partitions(2, &empty_created);
    check_offset_commit_add_partitions(2, &[]);
    check_offset_commit_add_partitions(3, &grouped);
    check_offset_commit_add_partitions(8, &grouped);
    check_offset_commit_add_partitions(8, &empty_created);
    check_offset_commit_add_partitions(9, &grouped);
    check_offset_commit_add_partitions(9, &[]);
}
fn check_offset_commit_add_partitions(version: i16, topics: &[OffsetCommitResponseTopic]) {
    let mut buf = BytesMut::new();
    encode_offset_commit_topics_response(&mut buf, version, topics).unwrap();
    let mut cur = buf.as_ref();
    let (decoded, throttle) = decode_offset_commit_topics_response(&mut cur, version).unwrap();
    assert_eq!(throttle, 0);
    assert_eq!(decoded, topics);
    assert!(cur.is_empty(), "{} bytes left over", cur.len());
}
#[test]
fn offset_commit_merge_appends_to_the_first_copy_of_a_topic() {
    let first = OffsetCommitResponseTopic {
        topic: "t".into(),
        partitions: vec![OffsetCommitResponsePartition::error(0, 0)],
    };
    let second = OffsetCommitResponseTopic {
        topic: "t".into(),
        partitions: vec![OffsetCommitResponsePartition::error(1, 0)],
    };
    let extra = OffsetCommitResponseTopic {
        topic: "t".into(),
        partitions: vec![OffsetCommitResponsePartition::error(2, 0)],
    };
    let merged = OffsetCommitResponse::merge(&[first, second], &[extra]);
    assert_eq!(merged.len(), 2);
    assert_eq!(merged.first().map(|topic| topic.partitions.len()), Some(2));
    assert_eq!(merged.get(1).map(|topic| topic.partitions.len()), Some(1));
    assert_eq!(
        merged
            .first()
            .and_then(|topic| topic.partitions.get(1))
            .map(|part| part.partition),
        Some(2)
    );
}
#[test]
fn offset_commit_response_merge_matches_java() {
    // Java OffsetCommitResponse.Builder.merge: replace when current
    // Topics are empty. Otherwise append topics / partitions (no
    // overlap check). There is no top-level ErrorCode replacement.
    let t1 = OffsetCommitResponseTopic {
        topic: "t1".into(),
        partitions: vec![OffsetCommitResponsePartition::error(0, 0)],
    };
    let t1_extra = OffsetCommitResponseTopic {
        topic: "t1".into(),
        partitions: vec![OffsetCommitResponsePartition::error(
            1,
            crate::error::NOT_LEADER_OR_FOLLOWER,
        )],
    };
    let t2 = OffsetCommitResponseTopic {
        topic: "t2".into(),
        partitions: vec![OffsetCommitResponsePartition::error(
            0,
            crate::error::UNKNOWN_TOPIC_OR_PARTITION,
        )],
    };
    let current = vec![t1.clone()];
    let merged_same = OffsetCommitResponse::merge(&current, std::slice::from_ref(&t1_extra));
    assert_eq!(
        merged_same,
        vec![OffsetCommitResponseTopic {
            topic: "t1".into(),
            partitions: vec![
                OffsetCommitResponsePartition::error(0, 0),
                OffsetCommitResponsePartition::error(1, crate::error::NOT_LEADER_OR_FOLLOWER),
            ],
        }]
    );
    for version in [2_i16, 3, 8] {
        let mut got = BytesMut::new();
        encode_offset_commit_topics_response(&mut got, version, &merged_same).unwrap();
        let mut cur = &got[..];
        let (decoded, ..) = decode_offset_commit_topics_response(&mut cur, version).unwrap();
        assert_eq!(decoded, merged_same, "v{version} same-topic merge decode");
        assert!(cur.is_empty(), "{} bytes left over", cur.len());
    }

    let merged_new = OffsetCommitResponse::merge(&current, std::slice::from_ref(&t2));
    assert_eq!(merged_new, vec![t1.clone(), t2.clone()]);
    let mut got = BytesMut::new();
    encode_offset_commit_topics_response(&mut got, 8, &merged_new).unwrap();
    let mut cur = &got[..];
    let (decoded, ..) = decode_offset_commit_topics_response(&mut cur, 8).unwrap();
    assert_eq!(decoded, merged_new);
    assert!(cur.is_empty(), "{} bytes left over", cur.len());

    let from_empty = OffsetCommitResponse::merge(&[], &current);
    assert_eq!(from_empty, current, "empty current Topics takes new Topics");
    got.clear();
    encode_offset_commit_topics_response(&mut got, 2, &from_empty).unwrap();
    let mut cur = &got[..];
    let (decoded, ..) = decode_offset_commit_topics_response(&mut cur, 2).unwrap();
    assert_eq!(decoded, current);
    assert!(cur.is_empty(), "{} bytes left over", cur.len());

    let empty_both = OffsetCommitResponse::merge(&[], &[]);
    assert!(empty_both.is_empty());
    got.clear();
    encode_offset_commit_topics_response(&mut got, 3, &empty_both).unwrap();
    let mut cur = &got[..];
    let (decoded, ..) = decode_offset_commit_topics_response(&mut cur, 3).unwrap();
    assert!(decoded.is_empty());
    assert!(cur.is_empty(), "{} bytes left over", cur.len());

    let grouped = OffsetCommitResponse::merge(&current, &[t2, t1_extra]);
    assert_eq!(
        grouped,
        vec![
            OffsetCommitResponseTopic {
                topic: "t1".into(),
                partitions: vec![
                    OffsetCommitResponsePartition::error(0, 0),
                    OffsetCommitResponsePartition::error(1, crate::error::NOT_LEADER_OR_FOLLOWER),
                ],
            },
            OffsetCommitResponseTopic {
                topic: "t2".into(),
                partitions: vec![OffsetCommitResponsePartition::error(
                    0,
                    crate::error::UNKNOWN_TOPIC_OR_PARTITION,
                )],
            },
        ]
    );
    got.clear();
    encode_offset_commit_topics_response(&mut got, 8, &grouped).unwrap();
    let mut cur = &got[..];
    let (decoded, ..) = decode_offset_commit_topics_response(&mut cur, 8).unwrap();
    assert_eq!(decoded, grouped);
    assert!(cur.is_empty(), "{} bytes left over", cur.len());
}
#[tokio::test(flavor = "current_thread")]
async fn cooperative_offset_commit_matches_one_shot() {
    use bytes::BufMut;
    let mut raw = bytes::BytesMut::new();
    raw.put_i32(1);
    raw.put_i16(1);
    raw.extend_from_slice(b"t");
    raw.put_i32(20_000);
    for index in 0..20_000 {
        raw.put_i32(index);
        raw.put_i16(if index == 100 { 42 } else { 0 });
    }
    let one = decode_offset_commit_response(&mut &raw[..], 2).unwrap();
    let two = decode_offset_commit_response(&mut &raw[..], 2).unwrap();
    assert_eq!(one, two);
    let (topics, throttle) = decode_offset_commit_topics_response(&mut &raw[..], 2).unwrap();
    assert_eq!(throttle, 0);
    let partitions = &topics.first().unwrap().partitions;
    assert_eq!(partitions.len(), 20_000);
    assert_eq!(
        partitions.get(100).map(|partition| partition.error_code),
        Some(42)
    );
}
fn offset_commit_topics() -> Vec<OffsetTopic> {
    vec![OffsetTopic {
        topic: "t".into(),
        partitions: vec![
            OffsetPartition {
                partition: 0,
                offset: 3,
                leader_epoch: 4,
                metadata: "ckpt".into(),
            },
            OffsetPartition::new(2, 9),
        ],
    }]
}
#[test]
fn offset_commit_v2_v4_match_and_v5_drops_retention() {
    // Leader epoch is v6+. Instance is v7+.
    const REQ: &[u8] = &[
        0x00, 0x01, 0x67, 0x00, 0x00, 0x00, 0x07, 0x00, 0x02, 0x6d, 0x31, 0xff, 0xff, 0xff, 0xff,
        0xff, 0xff, 0xff, 0xff, 0x00, 0x00, 0x00, 0x01, 0x00, 0x01, 0x74, 0x00, 0x00, 0x00, 0x01,
        0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x03, 0xff, 0xff,
    ];
    let topics = [OffsetTopic {
        topic: "t".into(),
        partitions: vec![OffsetPartition {
            partition: 0,
            offset: 3,
            leader_epoch: 4,
            metadata: String::new(),
        }],
    }];
    let mut v2 = BytesMut::new();
    encode_offset_commit_request(
        &mut v2,
        2,
        "g",
        7,
        "m1",
        Some("ignored"),
        DEFAULT_RETENTION_TIME,
        &topics,
    )
    .unwrap();
    let mut v3 = BytesMut::new();
    encode_offset_commit_request(
        &mut v3,
        3,
        "g",
        7,
        "m1",
        Some("ignored"),
        DEFAULT_RETENTION_TIME,
        &topics,
    )
    .unwrap();
    let mut v4 = BytesMut::new();
    encode_offset_commit_request(
        &mut v4,
        4,
        "g",
        7,
        "m1",
        Some("ignored"),
        DEFAULT_RETENTION_TIME,
        &topics,
    )
    .unwrap();
    assert_eq!(&v2[..], REQ);
    assert_eq!(v2.as_ref(), v3.as_ref(), "v2 and v3 request bodies match");
    assert_eq!(v3.as_ref(), v4.as_ref(), "v3 and v4 request bodies match");
    let mut cur = v2.as_ref();
    let (gid, mid, got, retention, ..) = decode_offset_commit_request(&mut cur, 2).unwrap();
    assert_eq!((gid.as_str(), mid.as_str()), ("g", "m1"));
    assert_eq!(retention, DEFAULT_RETENTION_TIME);
    assert_eq!(got[0].partitions[0].offset, 3);
    assert_eq!(
        got[0].partitions[0].leader_epoch,
        RecordBatch::NO_PARTITION_LEADER_EPOCH
    );
    assert!(cur.is_empty(), "{} bytes left over", cur.len());

    let mut v5 = BytesMut::new();
    encode_offset_commit_request(
        &mut v5,
        5,
        "g",
        7,
        "m1",
        Some("ignored"),
        DEFAULT_RETENTION_TIME,
        &topics,
    )
    .unwrap();
    assert_ne!(v4.as_ref(), v5.as_ref(), "v5 drops RetentionTimeMs");
    let mut cur = v5.as_ref();
    let (_gid, _mid, got, retention, ..) = decode_offset_commit_request(&mut cur, 5).unwrap();
    assert_eq!(retention, DEFAULT_RETENTION_TIME);
    assert_eq!(
        got[0].partitions[0].leader_epoch,
        RecordBatch::NO_PARTITION_LEADER_EPOCH
    );
    assert!(cur.is_empty(), "{} bytes left over", cur.len());

    let mut v6 = BytesMut::new();
    encode_offset_commit_request(
        &mut v6,
        6,
        "g",
        7,
        "m1",
        Some("ignored"),
        DEFAULT_RETENTION_TIME,
        &topics,
    )
    .unwrap();
    assert_ne!(v5.as_ref(), v6.as_ref(), "v6 adds CommittedLeaderEpoch");
    let mut cur = v6.as_ref();
    let (_gid, _mid, got, retention, ..) = decode_offset_commit_request(&mut cur, 6).unwrap();
    assert_eq!(retention, DEFAULT_RETENTION_TIME);
    assert_eq!(got[0].partitions[0].leader_epoch, 4);
    assert!(cur.is_empty(), "{} bytes left over", cur.len());

    v2.clear();
    encode_offset_commit_response(&mut v2, 2, &topics, 0).unwrap();
    v3.clear();
    encode_offset_commit_response(&mut v3, 3, &topics, 0).unwrap();
    assert_ne!(v2.as_ref(), v3.as_ref(), "v3 response adds ThrottleTimeMs");
    let mut cur = v2.as_ref();
    assert_eq!(decode_offset_commit_response(&mut cur, 2).unwrap(), 0);
    assert!(cur.is_empty(), "{} bytes left over", cur.len());
    let mut cur = v3.as_ref();
    assert_eq!(decode_offset_commit_response(&mut cur, 3).unwrap(), 0);
    assert!(cur.is_empty(), "{} bytes left over", cur.len());

    v2.clear();
    let err = encode_offset_commit_request(
        &mut v2,
        0,
        "g",
        7,
        "m1",
        None,
        DEFAULT_RETENTION_TIME,
        &topics,
    )
    .unwrap_err();
    assert!(
        err.to_string().contains("not implemented"),
        "v0 is not spoken, got {err}"
    );
    assert_eq!(crate::protocol::api_keys::pick_version(2, 2, 2, 9), Some(2));
    assert_eq!(crate::protocol::api_keys::pick_version(2, 9, 2, 9), Some(9));
    assert_eq!(crate::protocol::api_keys::pick_version(0, 1, 2, 9), None);
    assert_eq!(crate::protocol::api_keys::pick_version(10, 10, 2, 9), None);
}
#[test]
fn offset_commit_retention_time_matches_java() {
    let topics = [OffsetTopic {
        topic: "t".into(),
        partitions: vec![OffsetPartition {
            partition: 0,
            offset: 3,
            leader_epoch: 4,
            metadata: String::new(),
        }],
    }];
    for version in [2_i16, 3, 4] {
        let mut buf = BytesMut::new();
        encode_offset_commit_request(&mut buf, version, "g", 7, "m1", None, 3_600_000, &topics)
            .unwrap();
        let mut cur = buf.as_ref();
        let (_, _, got, retention, ..) = decode_offset_commit_request(&mut cur, version).unwrap();
        assert_eq!(got[0].partitions[0].offset, 3);
        assert_eq!(retention, 3_600_000);
        assert!(
            cur.is_empty(),
            "OffsetCommit v{version} RetentionTimeMs has unread bytes"
        );
    }

    let mut buf = BytesMut::new();
    encode_offset_commit_request(&mut buf, 5, "g", 7, "m1", None, 3_600_000, &topics).unwrap();
    let mut cur = buf.as_ref();
    let (_, _, _, retention, ..) = decode_offset_commit_request(&mut cur, 5).unwrap();
    assert!(cur.is_empty(), "{} bytes left over", cur.len());
    assert_eq!(
        retention, DEFAULT_RETENTION_TIME,
        "OffsetCommit v5 omits RetentionTimeMs even when the body has a non-default value"
    );

    let mut with = BytesMut::new();
    encode_offset_commit_request(&mut with, 2, "g", 7, "m1", None, 3_600_000, &topics).unwrap();
    let mut default = BytesMut::new();
    encode_offset_commit_request(
        &mut default,
        2,
        "g",
        7,
        "m1",
        None,
        DEFAULT_RETENTION_TIME,
        &topics,
    )
    .unwrap();
    assert_ne!(
        &with[..],
        &default[..],
        "v2 RetentionTimeMs is not always the JSON default -1"
    );
    let mut v5_nonzero = BytesMut::new();
    encode_offset_commit_request(&mut v5_nonzero, 5, "g", 7, "m1", None, 3_600_000, &topics)
        .unwrap();
    let mut v5_default = BytesMut::new();
    encode_offset_commit_request(
        &mut v5_default,
        5,
        "g",
        7,
        "m1",
        None,
        DEFAULT_RETENTION_TIME,
        &topics,
    )
    .unwrap();
    assert_eq!(
        &v5_nonzero[..],
        &v5_default[..],
        "v5 encode omits RetentionTimeMs even when the body has a non-default value"
    );

    for version in [8_i16, 9] {
        let mut buf = BytesMut::new();
        encode_offset_commit_request(&mut buf, version, "g", 7, "m1", None, 3_600_000, &topics)
            .unwrap();
        let mut cur = buf.as_ref();
        let (_, _, _, retention, ..) = decode_offset_commit_request(&mut cur, version).unwrap();
        assert!(
            cur.is_empty(),
            "OffsetCommit v{version} RetentionTimeMs has unread bytes"
        );
        assert_eq!(
            retention, DEFAULT_RETENTION_TIME,
            "OffsetCommit v{version} omits RetentionTimeMs even when the body has a non-default value"
        );
    }
}
#[test]
fn offset_commit_group_instance_id_matches_java() {
    let topics = [OffsetTopic {
        topic: "t".into(),
        partitions: vec![OffsetPartition {
            partition: 0,
            offset: 3,
            leader_epoch: 4,
            metadata: String::new(),
        }],
    }];
    for version in [7_i16, 8, 9] {
        let mut buf = BytesMut::new();
        encode_offset_commit_request(
            &mut buf,
            version,
            "g",
            7,
            "m1",
            Some("i"),
            DEFAULT_RETENTION_TIME,
            &topics,
        )
        .unwrap();
        let mut cur = buf.as_ref();
        let (gid, mid, got, retention, inst, ..) =
            decode_offset_commit_request(&mut cur, version).unwrap();
        assert_eq!((gid.as_str(), mid.as_str()), ("g", "m1"));
        assert_eq!(got[0].partitions[0].offset, 3);
        assert_eq!(retention, DEFAULT_RETENTION_TIME);
        assert_eq!(inst.as_deref(), Some("i"));
        assert!(
            cur.is_empty(),
            "OffsetCommit v{version} GroupInstanceId has unread bytes"
        );
    }

    let mut buf = BytesMut::new();
    encode_offset_commit_request(
        &mut buf,
        2,
        "g",
        7,
        "m1",
        Some("i"),
        DEFAULT_RETENTION_TIME,
        &topics,
    )
    .unwrap();
    let mut cur = buf.as_ref();
    let (_, _, _, _, inst, ..) = decode_offset_commit_request(&mut cur, 2).unwrap();
    assert!(cur.is_empty(), "{} bytes left over", cur.len());
    assert_eq!(
        inst, None,
        "OffsetCommit v2 omits GroupInstanceId even when the body has an instance id"
    );

    let mut buf = BytesMut::new();
    encode_offset_commit_request(
        &mut buf,
        6,
        "g",
        7,
        "m1",
        Some("i"),
        DEFAULT_RETENTION_TIME,
        &topics,
    )
    .unwrap();
    let mut cur = buf.as_ref();
    let (_, _, _, _, inst, ..) = decode_offset_commit_request(&mut cur, 6).unwrap();
    assert!(cur.is_empty(), "{} bytes left over", cur.len());
    assert_eq!(
        inst, None,
        "OffsetCommit v6 omits GroupInstanceId even when the body has an instance id"
    );

    let mut with = BytesMut::new();
    encode_offset_commit_request(
        &mut with,
        7,
        "g",
        7,
        "m1",
        Some("i"),
        DEFAULT_RETENTION_TIME,
        &topics,
    )
    .unwrap();
    let mut none = BytesMut::new();
    encode_offset_commit_request(
        &mut none,
        7,
        "g",
        7,
        "m1",
        None,
        DEFAULT_RETENTION_TIME,
        &topics,
    )
    .unwrap();
    assert_ne!(
        &with[..],
        &none[..],
        "v7 GroupInstanceId is not always the JSON default null"
    );
    let mut v6_with = BytesMut::new();
    encode_offset_commit_request(
        &mut v6_with,
        6,
        "g",
        7,
        "m1",
        Some("i"),
        DEFAULT_RETENTION_TIME,
        &topics,
    )
    .unwrap();
    let mut v6_none = BytesMut::new();
    encode_offset_commit_request(
        &mut v6_none,
        6,
        "g",
        7,
        "m1",
        None,
        DEFAULT_RETENTION_TIME,
        &topics,
    )
    .unwrap();
    assert_eq!(
        &v6_with[..],
        &v6_none[..],
        "v6 encode omits GroupInstanceId even when the body has an instance id"
    );
    assert_ne!(
        &v6_with[..],
        &with[..],
        "v7 adds GroupInstanceId after MemberId"
    );

    let mut empty = BytesMut::new();
    encode_offset_commit_request(
        &mut empty,
        7,
        "g",
        7,
        "m1",
        Some(""),
        DEFAULT_RETENTION_TIME,
        &topics,
    )
    .unwrap();
    let mut cur = empty.as_ref();
    let (_, _, _, _, inst, ..) = decode_offset_commit_request(&mut cur, 7).unwrap();
    assert_eq!(inst.as_deref(), Some(""));
    assert!(cur.is_empty(), "{} bytes left over", cur.len());
    assert_ne!(
        &empty[..],
        &none[..],
        "empty GroupInstanceId is still present (Java != null)"
    );
}
#[test]
fn offset_commit_generation_id_or_member_epoch_matches_java() {
    // Kafka 4.0.0 OffsetCommitRequest.json GenerationIdOrMemberEpoch is versions
    // 1+ (INT32 after GroupId / before MemberId; default -1). Encode already
    // writes generation_id. Decode previously discarded it.
    let topics = [OffsetTopic {
        topic: "t".into(),
        partitions: vec![OffsetPartition {
            partition: 0,
            offset: 3,
            leader_epoch: 4,
            metadata: String::new(),
        }],
    }];
    for version in [2_i16, 3, 4, 5, 6, 7, 8, 9] {
        let mut buf = BytesMut::new();
        encode_offset_commit_request(&mut buf, version, "g", 7, "m1", None, 3_600_000, &topics)
            .unwrap();
        let mut cur = buf.as_ref();
        let (gid, mid, got, .., gen) = decode_offset_commit_request(&mut cur, version).unwrap();
        assert_eq!((gid.as_str(), mid.as_str()), ("g", "m1"));
        assert_eq!(got[0].partitions[0].offset, 3);
        assert_eq!(gen, 7);
        assert!(
            cur.is_empty(),
            "OffsetCommit v{version} GenerationIdOrMemberEpoch has unread bytes"
        );
    }

    let mut seven = BytesMut::new();
    encode_offset_commit_request(&mut seven, 2, "g", 7, "m1", None, 3_600_000, &topics).unwrap();
    let mut one = BytesMut::new();
    encode_offset_commit_request(&mut one, 2, "g", 1, "m1", None, 3_600_000, &topics).unwrap();
    assert_ne!(
        &seven[..],
        &one[..],
        "v2 GenerationIdOrMemberEpoch is not always the JSON default -1"
    );
    let mut cur = seven.as_ref();
    let (.., gen) = decode_offset_commit_request(&mut cur, 2).unwrap();
    assert_eq!(gen, 7);
    assert!(cur.is_empty(), "{} bytes left over", cur.len());
    let mut cur = one.as_ref();
    let (.., gen) = decode_offset_commit_request(&mut cur, 2).unwrap();
    assert_eq!(gen, 1);
    assert_eq!(
        seven.get(3..7),
        Some([0, 0, 0, 7].as_slice()),
        "v2 classic GenerationIdOrMemberEpoch follows GroupId STRING g"
    );

    let mut default = BytesMut::new();
    encode_offset_commit_request(
        &mut default,
        2,
        "g",
        DEFAULT_GENERATION_ID,
        "m1",
        None,
        3_600_000,
        &topics,
    )
    .unwrap();
    assert_ne!(
        &seven[..],
        &default[..],
        "generation 7 is not OffsetCommitRequest.DEFAULT_GENERATION_ID"
    );
    let mut cur = default.as_ref();
    let (.., gen) = decode_offset_commit_request(&mut cur, 2).unwrap();
    assert_eq!(gen, DEFAULT_GENERATION_ID);

    let mut v3 = BytesMut::new();
    encode_offset_commit_request(&mut v3, 3, "g", 7, "m1", None, 3_600_000, &topics).unwrap();
    assert_eq!(
        &seven[..],
        &v3[..],
        "GenerationIdOrMemberEpoch bodies: v2 == v3"
    );
    let mut v4 = BytesMut::new();
    encode_offset_commit_request(&mut v4, 4, "g", 7, "m1", None, 3_600_000, &topics).unwrap();
    assert_eq!(
        &v3[..],
        &v4[..],
        "GenerationIdOrMemberEpoch bodies: v3 == v4"
    );
    let mut v5 = BytesMut::new();
    encode_offset_commit_request(&mut v5, 5, "g", 7, "m1", None, 3_600_000, &topics).unwrap();
    assert_ne!(&v4[..], &v5[..], "v5 omits RetentionTimeMs");
    let mut v8 = BytesMut::new();
    encode_offset_commit_request(&mut v8, 8, "g", 7, "m1", None, 3_600_000, &topics).unwrap();
    let mut v9 = BytesMut::new();
    encode_offset_commit_request(&mut v9, 9, "g", 7, "m1", None, 3_600_000, &topics).unwrap();
    assert_eq!(
        &v8[..],
        &v9[..],
        "GenerationIdOrMemberEpoch bodies: v8 == v9"
    );
}
#[test]
fn offset_commit_v7_batches_partitions_and_consumes_epoch_metadata() {
    let topics = offset_commit_topics();
    let mut buf = BytesMut::new();
    encode_offset_commit_request(
        &mut buf,
        7,
        "g",
        7,
        "m1",
        None,
        DEFAULT_RETENTION_TIME,
        &topics,
    )
    .unwrap();
    let mut cur = &buf[..];
    let (gid, mid, got, retention, ..) = decode_offset_commit_request(&mut cur, 7).unwrap();
    assert_eq!((gid.as_str(), mid.as_str()), ("g", "m1"));
    assert_eq!(got, topics);
    assert_eq!(retention, DEFAULT_RETENTION_TIME);
    assert!(
        cur.is_empty(),
        "v7 decoder must consume leader epoch and metadata; {} bytes left over",
        cur.len()
    );

    buf.clear();
    encode_offset_commit_response(&mut buf, 7, &topics, 0).unwrap();
    let mut cur = &buf[..];
    assert_eq!(decode_offset_commit_response(&mut cur, 7).unwrap(), 0);
    assert!(cur.is_empty(), "v7 response leftover {} bytes", cur.len());
}
#[test]
fn offset_commit_v8_roundtrip_reads_every_byte() {
    let topics = offset_commit_topics();
    let mut req = BytesMut::new();
    encode_offset_commit_request(
        &mut req,
        8,
        "g",
        7,
        "m1",
        Some("i"),
        DEFAULT_RETENTION_TIME,
        &topics,
    )
    .unwrap();
    let mut cur = &req[..];
    let (gid, mid, got, retention, ..) = decode_offset_commit_request(&mut cur, 8).unwrap();
    assert_eq!((gid.as_str(), mid.as_str()), ("g", "m1"));
    assert_eq!(got, topics);
    assert_eq!(retention, DEFAULT_RETENTION_TIME);
    assert!(
        cur.is_empty(),
        "v8 decoder must consume compact strings and tagged fields; {} bytes left over",
        cur.len()
    );

    let mut resp = BytesMut::new();
    encode_offset_commit_response(&mut resp, 8, &topics, 0).unwrap();
    let mut cur = &resp[..];
    assert_eq!(decode_offset_commit_response(&mut cur, 8).unwrap(), 0);
    assert!(
        cur.is_empty(),
        "v8 response must consume tagged fields; {} bytes left over",
        cur.len()
    );
}
#[test]
fn offset_commit_v9_matches_v8_layout() {
    let topics = offset_commit_topics();
    let mut v8 = BytesMut::new();
    encode_offset_commit_request(
        &mut v8,
        8,
        "g",
        7,
        "m1",
        None,
        DEFAULT_RETENTION_TIME,
        &topics,
    )
    .unwrap();
    let mut v9 = BytesMut::new();
    encode_offset_commit_request(
        &mut v9,
        9,
        "g",
        7,
        "m1",
        None,
        DEFAULT_RETENTION_TIME,
        &topics,
    )
    .unwrap();
    assert_eq!(&v8[..], &v9[..], "OffsetCommit v9 request matches v8");

    v8.clear();
    encode_offset_commit_response(&mut v8, 8, &topics, 0).unwrap();
    v9.clear();
    encode_offset_commit_response(&mut v9, 9, &topics, 0).unwrap();
    assert_eq!(&v8[..], &v9[..], "OffsetCommit v9 response matches v8");
}
#[test]
fn offset_commit_v8_request_matches_compact_layout() {
    // Compact "g", generation 7, compact "m1", null instance, one topic
    // "t" partition 0 offset 3 epoch 4, null metadata, tagged.
    const REQ: &[u8] = &[
        0x02, 0x67, 0x00, 0x00, 0x00, 0x07, 0x03, 0x6d, 0x31, 0x00, 0x02, 0x02, 0x74, 0x02, 0x00,
        0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x03, 0x00, 0x00, 0x00, 0x04,
        0x00, 0x00, 0x00, 0x00,
    ];
    let topics = [OffsetTopic {
        topic: "t".into(),
        partitions: vec![OffsetPartition {
            partition: 0,
            offset: 3,
            leader_epoch: 4,
            metadata: String::new(),
        }],
    }];
    let mut buf = BytesMut::new();
    encode_offset_commit_request(
        &mut buf,
        8,
        "g",
        7,
        "m1",
        None,
        DEFAULT_RETENTION_TIME,
        &topics,
    )
    .unwrap();
    assert_eq!(&buf[..], REQ);
    let mut v7 = BytesMut::new();
    encode_offset_commit_request(
        &mut v7,
        7,
        "g",
        7,
        "m1",
        None,
        DEFAULT_RETENTION_TIME,
        &topics,
    )
    .unwrap();
    assert_ne!(&buf[..], &v7[..], "OffsetCommit v8 must not be classic v7");
    assert!(
        encode_offset_commit_request(
            &mut BytesMut::new(),
            1,
            "g",
            7,
            "m1",
            None,
            DEFAULT_RETENTION_TIME,
            &topics
        )
        .is_err(),
        "OffsetCommit v0–v1 are not spoken"
    );
    assert!(
        encode_offset_commit_request(
            &mut BytesMut::new(),
            10,
            "g",
            7,
            "m1",
            None,
            DEFAULT_RETENTION_TIME,
            &topics
        )
        .is_err(),
        "OffsetCommit v10+ is not spoken"
    );
}
#[test]
fn offset_commit_v8_response_matches_compact_layout() {
    // Throttle 0, one topic "t" partition 0 error 0, tagged.
    const RESP: &[u8] = &[
        0x00, 0x00, 0x00, 0x00, 0x02, 0x02, 0x74, 0x02, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00,
        0x00, 0x00,
    ];
    let topics = [OffsetTopic {
        topic: "t".into(),
        partitions: vec![OffsetPartition::new(0, 3)],
    }];
    let mut buf = BytesMut::new();
    encode_offset_commit_response(&mut buf, 8, &topics, 0).unwrap();
    assert_eq!(&buf[..], RESP);
}
#[test]
fn offset_commit_response_returns_first_partition_error() {
    let topics = vec![OffsetTopic {
        topic: "t".into(),
        partitions: vec![OffsetPartition::new(0, 1), OffsetPartition::new(1, 2)],
    }];
    let mut buf = BytesMut::new();
    encode_offset_commit_response(&mut buf, 7, &topics, 16).unwrap();
    assert_eq!(decode_offset_commit_response(&mut &buf[..], 7).unwrap(), 16);
    buf.clear();
    encode_offset_commit_response(&mut buf, 8, &topics, 16).unwrap();
    assert_eq!(decode_offset_commit_response(&mut &buf[..], 8).unwrap(), 16);
}
#[test]
fn offset_commit_get_error_response_copies_names_and_partitions() {
    let topics = [
        OffsetTopic {
            topic: "orders".into(),
            partitions: vec![OffsetPartition::new(0, 10), OffsetPartition::new(1, 20)],
        },
        OffsetTopic {
            topic: "payments".into(),
            partitions: vec![OffsetPartition::new(2, 30)],
        },
    ];
    let err = OffsetTopic::error_results(&topics, crate::error::CLUSTER_AUTHORIZATION_FAILED);
    assert_eq!(err.len(), 2);
    let orders = err.first().expect("orders");
    assert_eq!(orders.topic(), "orders");
    assert_eq!(
        orders.partitions(),
        [
            OffsetCommitResponsePartition::error(0, crate::error::CLUSTER_AUTHORIZATION_FAILED),
            OffsetCommitResponsePartition::error(1, crate::error::CLUSTER_AUTHORIZATION_FAILED),
        ]
    );
    let payments = err.get(1).expect("payments");
    assert_eq!(payments.topic(), "payments");
    assert_eq!(
        payments.partitions(),
        [OffsetCommitResponsePartition::error(
            2,
            crate::error::CLUSTER_AUTHORIZATION_FAILED
        )]
    );
    assert_eq!(
        err,
        vec![
            topics[0].error_result(crate::error::CLUSTER_AUTHORIZATION_FAILED),
            topics[1].error_result(crate::error::CLUSTER_AUTHORIZATION_FAILED),
        ]
    );
    for version in [2i16, 3, 7, 8, 9] {
        let mut buf = BytesMut::new();
        encode_offset_commit_topics_response(&mut buf, version, &err).unwrap();
        let mut cur = buf.as_ref();
        assert_eq!(
            decode_offset_commit_topics_response(&mut cur, version)
                .unwrap()
                .0,
            err
        );
        assert!(
            !cur.has_remaining(),
            "OffsetCommit v{version} getErrorResponse {} bytes left over",
            cur.remaining()
        );
        assert_eq!(
            decode_offset_commit_response(&mut buf.as_ref(), version).unwrap(),
            crate::error::CLUSTER_AUTHORIZATION_FAILED
        );
    }
    let empty = OffsetTopic::error_results(&[], crate::error::CLUSTER_AUTHORIZATION_FAILED);
    assert!(empty.is_empty());
    for version in [2i16, 3, 7, 8, 9] {
        let mut buf = BytesMut::new();
        encode_offset_commit_topics_response(&mut buf, version, &empty).unwrap();
        let mut cur = buf.as_ref();
        assert_eq!(
            decode_offset_commit_topics_response(&mut cur, version)
                .unwrap()
                .0,
            empty
        );
        assert!(
            !cur.has_remaining(),
            "OffsetCommit v{version} empty getErrorResponse {} bytes left over",
            cur.remaining()
        );
        assert_eq!(
            decode_offset_commit_response(&mut buf.as_ref(), version).unwrap(),
            0
        );
    }
}
#[test]
fn offset_commit_error_response_matches_named_results() {
    let topics = [
        OffsetTopic {
            topic: "orders-topic-name-is-long".into(),
            partitions: vec![
                OffsetPartition::new(0, 10),
                OffsetPartition {
                    partition: 2,
                    offset: 40,
                    leader_epoch: 7,
                    metadata: "keep".into(),
                },
            ],
        },
        OffsetTopic {
            topic: "t".into(),
            partitions: Vec::new(),
        },
    ];
    for version in 2..=9 {
        for throttle in [0_i32, 12] {
            let results = OffsetTopic::error_results(&topics, crate::error::NOT_COORDINATOR);
            let mut expected = BytesMut::new();
            encode_offset_commit_topics_response_with_throttle(
                &mut expected,
                version,
                &results,
                throttle,
            )
            .unwrap();
            let mut got = BytesMut::new();
            OffsetCommitRequest::error_response(
                &mut got,
                version,
                &topics,
                crate::error::NOT_COORDINATOR,
                throttle,
            )
            .unwrap();
            assert_eq!(
                got.as_ref(),
                expected.as_ref(),
                "version {version} throttle {throttle}"
            );
        }
        let mut convenience = BytesMut::new();
        encode_offset_commit_response(
            &mut convenience,
            version,
            &topics,
            crate::error::NOT_COORDINATOR,
        )
        .unwrap();
        let mut zero = BytesMut::new();
        encode_offset_commit_topics_response_with_throttle(
            &mut zero,
            version,
            &OffsetTopic::error_results(&topics, crate::error::NOT_COORDINATOR),
            0,
        )
        .unwrap();
        assert_eq!(convenience.as_ref(), zero.as_ref(), "version {version}");
    }
    let mut empty = BytesMut::new();
    OffsetCommitRequest::error_response(&mut empty, 9, &[], 41, 1).unwrap();
    let mut expected_empty = BytesMut::new();
    encode_offset_commit_topics_response_with_throttle(&mut expected_empty, 9, &[], 1).unwrap();
    assert_eq!(empty.as_ref(), expected_empty.as_ref());
    assert!(OffsetCommitRequest::error_response(&mut BytesMut::new(), 1, &topics, 41, 0).is_err());
    assert!(OffsetCommitRequest::error_response(&mut BytesMut::new(), 10, &topics, 41, 0).is_err());
}
#[test]
fn offset_commit_throttle_time_ms_matches_java() {
    let topics = [OffsetTopic {
        topic: "t".into(),
        partitions: vec![OffsetPartition::new(0, 1)],
    }];
    let err = OffsetTopic::error_results(&topics, 16);
    for version in [3_i16, 4, 7, 8, 9] {
        let mut buf = BytesMut::new();
        OffsetCommitRequest::error_response(&mut buf, version, &topics, 16, 3_600_000).unwrap();
        let mut cur = buf.as_ref();
        let (decoded, throttle) = decode_offset_commit_topics_response(&mut cur, version).unwrap();
        assert_eq!(decoded, err);
        assert_eq!(throttle, 3_600_000);
        assert_eq!(
            decode_offset_commit_response(&mut buf.as_ref(), version).unwrap(),
            16
        );
        assert!(
            cur.is_empty(),
            "OffsetCommit v{version} ThrottleTimeMs has unread bytes"
        );
    }

    let mut buf = BytesMut::new();
    OffsetCommitRequest::error_response(&mut buf, 2, &topics, 16, 3_600_000).unwrap();
    let mut cur = buf.as_ref();
    let (decoded, throttle) = decode_offset_commit_topics_response(&mut cur, 2).unwrap();
    assert_eq!(decoded, err);
    assert!(cur.is_empty(), "{} bytes left over", cur.len());
    assert_eq!(
        throttle, 0,
        "OffsetCommit v2 omits ThrottleTimeMs even when the body has a non-zero value"
    );

    let mut with = BytesMut::new();
    encode_offset_commit_topics_response_with_throttle(&mut with, 3, &err, 3_600_000).unwrap();
    let mut zero = BytesMut::new();
    encode_offset_commit_topics_response_with_throttle(&mut zero, 3, &err, 0).unwrap();
    assert_ne!(
        &with[..],
        &zero[..],
        "v3 ThrottleTimeMs is not always the JSON default 0"
    );
    let mut conv = BytesMut::new();
    encode_offset_commit_topics_response(&mut conv, 3, &err).unwrap();
    assert_eq!(
        &conv[..],
        &zero[..],
        "encode_offset_commit_topics_response still writes ThrottleTimeMs 0"
    );
    let mut v2_with = BytesMut::new();
    encode_offset_commit_topics_response_with_throttle(&mut v2_with, 2, &err, 3_600_000).unwrap();
    let mut v2_zero = BytesMut::new();
    encode_offset_commit_topics_response_with_throttle(&mut v2_zero, 2, &err, 0).unwrap();
    assert_eq!(
        &v2_with[..],
        &v2_zero[..],
        "v2 encode omits ThrottleTimeMs even when the body has a non-zero value"
    );
    assert_ne!(
        &v2_with[..],
        &with[..],
        "v3 adds ThrottleTimeMs before Topics"
    );

    for version in [2_i16, 3, 8, 9] {
        let mut expected = BytesMut::new();
        encode_offset_commit_topics_response_with_throttle(&mut expected, version, &err, 3_600_000)
            .unwrap();
        let mut got = BytesMut::new();
        OffsetCommitRequest::error_response(&mut got, version, &topics, 16, 3_600_000).unwrap();
        assert_eq!(
            &got[..],
            &expected[..],
            "OffsetCommit v{version} getErrorResponse must match with_throttle encode"
        );
        let mut cur = got.as_ref();
        let (decoded, throttle) = decode_offset_commit_topics_response(&mut cur, version).unwrap();
        assert_eq!(decoded, err);
        if version >= 3 {
            assert_eq!(throttle, 3_600_000);
        } else {
            assert_eq!(throttle, 0);
        }
        assert!(
            cur.is_empty(),
            "OffsetCommit v{version} getErrorResponse has unread bytes"
        );
    }
}
#[test]
fn offset_commit_offsets_matches_java() {
    // Java OffsetCommitRequest.offsets: each (topic, partition) maps
    // to that committed offset. Later partitions overwrite the same
    // pair (HashMap.put).
    assert!(OffsetCommitRequest::offsets(&[]).is_empty());
    let one = vec![OffsetTopic {
        topic: "t".into(),
        partitions: vec![OffsetPartition::new(0, 10), OffsetPartition::new(3, 20)],
    }];
    assert_eq!(
        OffsetCommitRequest::offsets(&one),
        HashMap::from([(("t".into(), 0), 10), (("t".into(), 3), 20)])
    );
    let two = vec![
        OffsetTopic {
            topic: "a".into(),
            partitions: vec![OffsetPartition::new(0, 1)],
        },
        OffsetTopic {
            topic: "a".into(),
            partitions: vec![OffsetPartition::new(0, 2)],
        },
        OffsetTopic {
            topic: "b".into(),
            partitions: vec![OffsetPartition::new(1, 3)],
        },
    ];
    assert_eq!(
        OffsetCommitRequest::offsets(&two),
        HashMap::from([(("a".into(), 0), 2), (("b".into(), 1), 3)])
    );
    let mut buf = BytesMut::new();
    encode_offset_commit_request(
        &mut buf,
        2,
        "g",
        7,
        "m1",
        None,
        DEFAULT_RETENTION_TIME,
        &two,
    )
    .unwrap();
    let mut cur = buf.as_ref();
    let decoded = decode_offset_commit_request(&mut cur, 2).unwrap().2;
    assert_eq!(decoded, two);
    assert_eq!(
        OffsetCommitRequest::offsets(&decoded),
        OffsetCommitRequest::offsets(&two)
    );
    assert!(
        !cur.has_remaining(),
        "OffsetCommit v2 offsets {} bytes left over",
        cur.remaining()
    );
    buf.clear();
    encode_offset_commit_request(
        &mut buf,
        8,
        "g",
        7,
        "m1",
        None,
        DEFAULT_RETENTION_TIME,
        &two,
    )
    .unwrap();
    let mut cur = buf.as_ref();
    let decoded = decode_offset_commit_request(&mut cur, 8).unwrap().2;
    assert_eq!(decoded, two);
    assert_eq!(
        OffsetCommitRequest::offsets(&decoded),
        OffsetCommitRequest::offsets(&two)
    );
    assert!(
        !cur.has_remaining(),
        "OffsetCommit v8 offsets {} bytes left over",
        cur.remaining()
    );
}
#[test]
fn offset_commit_request_build_matches_java() {
    OffsetCommitRequest::build(6, None).unwrap();
    OffsetCommitRequest::build(7, None).unwrap();
    OffsetCommitRequest::build(7, Some("i")).unwrap();
    OffsetCommitRequest::build(7, Some("")).unwrap();
    OffsetCommitRequest::build(8, Some("i")).unwrap();
    let v6 = OffsetCommitRequest::build(6, Some("i")).unwrap_err();
    assert!(
        matches!(v6, Error::Unsupported(_)),
        "v6 with group.instance.id is Java UnsupportedVersionException, got {v6}"
    );
    assert!(
        v6.to_string()
            .contains("does not support usage of config group.instance.id"),
        "got {v6}"
    );
    let empty = OffsetCommitRequest::build(2, Some("")).unwrap_err();
    assert!(
        matches!(empty, Error::Unsupported(_)),
        "empty group.instance.id is still present (Java != null), got {empty}"
    );
    encode_offset_commit_request(
        &mut BytesMut::new(),
        2,
        "g",
        7,
        "m1",
        Some("ignored"),
        DEFAULT_RETENTION_TIME,
        &offset_commit_topics(),
    )
    .unwrap();
    assert!(
        OffsetCommitRequest::build(2, Some("ignored")).is_err(),
        "encode omits group.instance.id below v7; Builder.build rejects it"
    );

    let topics = vec![OffsetTopic {
        topic: "t".into(),
        partitions: vec![OffsetPartition::new(0, 3), OffsetPartition::new(2, 9)],
    }];
    for (version, instance) in [(7_i16, Some("i")), (8, Some("i"))] {
        OffsetCommitRequest::build(version, instance).unwrap();
        let mut buf = BytesMut::new();
        encode_offset_commit_request(
            &mut buf,
            version,
            "g",
            7,
            "m1",
            instance,
            DEFAULT_RETENTION_TIME,
            &topics,
        )
        .unwrap();
        let mut cur = buf.as_ref();
        let decoded = decode_offset_commit_request(&mut cur, version).unwrap().2;
        assert_eq!(decoded, topics);
        assert!(
            !cur.has_remaining(),
            "OffsetCommit v{version} Builder.build {} bytes left over",
            cur.remaining()
        );
    }
    for version in [2_i16, 6, 7, 8] {
        OffsetCommitRequest::build(version, None).unwrap();
        let mut buf = BytesMut::new();
        encode_offset_commit_request(
            &mut buf,
            version,
            "g",
            7,
            "m1",
            None,
            DEFAULT_RETENTION_TIME,
            &topics,
        )
        .unwrap();
        let mut cur = buf.as_ref();
        let decoded = decode_offset_commit_request(&mut cur, version).unwrap().2;
        assert_eq!(decoded, topics);
        assert!(
            !cur.has_remaining(),
            "OffsetCommit v{version} Builder.build empty {} bytes left over",
            cur.remaining()
        );
    }
}
