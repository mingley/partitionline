use super::*;

#[test]
fn txn_offset_commit_response_error_counts_matches_java() {
    assert!(TxnOffsetCommitResponse::error_counts(&[]).is_empty());
    let counts = TxnOffsetCommitResponse::error_counts(&[
        TxnOffsetCommitResponseTopic {
            topic: "ok".into(),
            partitions: vec![
                TxnOffsetCommitResponsePartition::error(0, 0),
                TxnOffsetCommitResponsePartition::error(1, crate::error::NOT_LEADER_OR_FOLLOWER),
            ],
        },
        TxnOffsetCommitResponseTopic {
            topic: "missing".into(),
            partitions: vec![TxnOffsetCommitResponsePartition::error(
                0,
                crate::error::UNKNOWN_TOPIC_OR_PARTITION,
            )],
        },
        TxnOffsetCommitResponseTopic {
            topic: "ok2".into(),
            partitions: vec![TxnOffsetCommitResponsePartition::error(0, 0)],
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
fn txn_offset_commit_response_errors_matches_java() {
    // Java TxnOffsetCommitResponse.errors: each (topic, partition)
    // maps to that partition's error code. A later partition
    // overwrites the same pair (HashMap.put).
    assert!(TxnOffsetCommitResponse::errors(&[]).is_empty());
    let one = vec![TxnOffsetCommitResponseTopic {
        topic: "t".into(),
        partitions: vec![
            TxnOffsetCommitResponsePartition::error(0, 0),
            TxnOffsetCommitResponsePartition::error(1, crate::error::NOT_LEADER_OR_FOLLOWER),
        ],
    }];
    assert_eq!(
        TxnOffsetCommitResponse::errors(&one),
        HashMap::from([
            (("t".into(), 0), 0),
            (("t".into(), 1), crate::error::NOT_LEADER_OR_FOLLOWER),
        ])
    );
    let two = vec![
        TxnOffsetCommitResponseTopic {
            topic: "a".into(),
            partitions: vec![TxnOffsetCommitResponsePartition::error(
                0,
                crate::error::UNKNOWN_TOPIC_OR_PARTITION,
            )],
        },
        TxnOffsetCommitResponseTopic {
            topic: "a".into(),
            partitions: vec![TxnOffsetCommitResponsePartition::error(
                0,
                crate::error::NOT_LEADER_OR_FOLLOWER,
            )],
        },
        TxnOffsetCommitResponseTopic {
            topic: "b".into(),
            partitions: vec![TxnOffsetCommitResponsePartition::error(3, 0)],
        },
    ];
    assert_eq!(
        TxnOffsetCommitResponse::errors(&two),
        HashMap::from([
            (("a".into(), 0), crate::error::NOT_LEADER_OR_FOLLOWER),
            (("b".into(), 3), 0),
        ])
    );
    let mut buf = BytesMut::new();
    encode_txn_offset_commit_topics_response(&mut buf, 0, &two).unwrap();
    let mut cur = buf.as_ref();
    let (decoded, ..) = decode_txn_offset_commit_topics_response(&mut cur, 0).unwrap();
    assert_eq!(decoded, two);
    assert_eq!(
        TxnOffsetCommitResponse::errors(&decoded),
        TxnOffsetCommitResponse::errors(&two)
    );
    assert!(cur.is_empty(), "{} bytes left over", cur.len());
    buf.clear();
    encode_txn_offset_commit_topics_response(&mut buf, 3, &two).unwrap();
    let mut cur = buf.as_ref();
    let (decoded, ..) = decode_txn_offset_commit_topics_response(&mut cur, 3).unwrap();
    assert_eq!(decoded, two);
    assert_eq!(
        TxnOffsetCommitResponse::errors(&decoded),
        TxnOffsetCommitResponse::errors(&two)
    );
    assert!(cur.is_empty(), "{} bytes left over", cur.len());
}
#[test]
fn txn_offset_commit_response_from_errors_matches_java() {
    // Java TxnOffsetCommitResponse(int, Map): HashMap.getOrDefault by
    // topic name, then partitions().add. Empty map is empty. A later
    // entry for the same name appends even when another topic sits
    // between. Duplicate partitions for the same pair are kept
    // (ArrayList).
    assert!(
        TxnOffsetCommitResponse::from_errors(std::iter::empty::<(&str, i32, i16)>()).is_empty()
    );
    let grouped = TxnOffsetCommitResponse::from_errors([
        ("a", 0, crate::error::UNKNOWN_TOPIC_OR_PARTITION),
        ("b", 0, crate::error::NOT_LEADER_OR_FOLLOWER),
        ("a", 1, 0i16),
    ]);
    assert_eq!(
        grouped,
        vec![
            TxnOffsetCommitResponseTopic {
                topic: "a".into(),
                partitions: vec![
                    TxnOffsetCommitResponsePartition::error(
                        0,
                        crate::error::UNKNOWN_TOPIC_OR_PARTITION,
                    ),
                    TxnOffsetCommitResponsePartition::error(1, 0),
                ],
            },
            TxnOffsetCommitResponseTopic {
                topic: "b".into(),
                partitions: vec![TxnOffsetCommitResponsePartition::error(
                    0,
                    crate::error::NOT_LEADER_OR_FOLLOWER,
                )],
            },
        ]
    );
    let dup = TxnOffsetCommitResponse::from_errors([
        ("t", 0, 0i16),
        ("t", 0, crate::error::NOT_LEADER_OR_FOLLOWER),
    ]);
    assert_eq!(
        dup,
        vec![TxnOffsetCommitResponseTopic {
            topic: "t".into(),
            partitions: vec![
                TxnOffsetCommitResponsePartition::error(0, 0),
                TxnOffsetCommitResponsePartition::error(0, crate::error::NOT_LEADER_OR_FOLLOWER,),
            ],
        }]
    );
    let mut buf = BytesMut::new();
    encode_txn_offset_commit_topics_response(&mut buf, 0, &grouped).unwrap();
    let mut cur = buf.as_ref();
    let (decoded, ..) = decode_txn_offset_commit_topics_response(&mut cur, 0).unwrap();
    assert_eq!(decoded, grouped);
    assert!(cur.is_empty(), "{} bytes left over", cur.len());
    buf.clear();
    encode_txn_offset_commit_topics_response(&mut buf, 3, &grouped).unwrap();
    let mut cur = buf.as_ref();
    let (decoded, ..) = decode_txn_offset_commit_topics_response(&mut cur, 3).unwrap();
    assert_eq!(decoded, grouped);
    assert!(cur.is_empty(), "{} bytes left over", cur.len());
}
#[test]
fn txn_offset_commit_response_encode_from_errors_matches_java() {
    // Java 4.0 TxnOffsetCommitResponse(int, Map): Topics from from_errors;
    // ThrottleTimeMs from the argument on every spoken version (JSON 0+).
    // Convenience encode still writes ThrottleTimeMs 0.
    let rows = [
        ("a", 0, crate::error::UNKNOWN_TOPIC_OR_PARTITION),
        ("b", 0, crate::error::NOT_LEADER_OR_FOLLOWER),
        ("a", 1, 0i16),
    ];
    check_txn_offset_commit_encode_from_errors(0, &rows, 3_600_000);
    check_txn_offset_commit_encode_from_errors(0, &[], 0);
    check_txn_offset_commit_encode_from_errors(1, &rows, 3_600_000);
    check_txn_offset_commit_encode_from_errors(1, &[], 0);
    check_txn_offset_commit_encode_from_errors(3, &rows, 3_600_000);
    check_txn_offset_commit_encode_from_errors(3, &[], 0);
    check_txn_offset_commit_encode_from_errors(5, &rows, 3_600_000);
    check_txn_offset_commit_encode_from_errors(5, &[], 0);

    let grouped = TxnOffsetCommitResponse::from_errors(rows);
    let mut encoded = BytesMut::new();
    TxnOffsetCommitResponse::encode_from_errors(&mut encoded, 0, rows, 3_600_000).unwrap();
    let mut with = BytesMut::new();
    encode_txn_offset_commit_topics_response_with_throttle(&mut with, 0, &grouped, 3_600_000)
        .unwrap();
    assert_eq!(
        encoded, with,
        "encode_from_errors is from_errors then with_throttle"
    );
    let mut conv = BytesMut::new();
    encode_txn_offset_commit_topics_response(&mut conv, 0, &grouped).unwrap();
    assert_ne!(
        encoded, conv,
        "convenience encode still writes ThrottleTimeMs 0"
    );

    let mut none = BytesMut::new();
    TxnOffsetCommitResponse::encode_from_errors(
        &mut none,
        3,
        std::iter::empty::<(&str, i32, i16)>(),
        0,
    )
    .unwrap();
    let mut conv_empty = BytesMut::new();
    encode_txn_offset_commit_topics_response(&mut conv_empty, 3, &[]).unwrap();
    assert_eq!(
        none, conv_empty,
        "from_errors(empty) plus throttle 0 equals convenience encode"
    );
}
#[test]
fn txn_offset_commit_encode_from_errors_matches_grouped_results() {
    let rows = [
        ("orders-topic-name-is-long", 2, 0i16),
        ("payments", 1, 16),
        ("orders-topic-name-is-long", 0, 0),
        ("orders-topic-name-is-long", 2, 42),
    ];
    for version in 0..=5 {
        for throttle in [0_i32, 12] {
            let grouped = TxnOffsetCommitResponse::from_errors(rows);
            let mut expected = BytesMut::new();
            encode_txn_offset_commit_topics_response_with_throttle(
                &mut expected,
                version,
                &grouped,
                throttle,
            )
            .unwrap();
            let mut got = BytesMut::new();
            TxnOffsetCommitResponse::encode_from_errors(&mut got, version, rows, throttle).unwrap();
            assert_eq!(
                got.as_ref(),
                expected.as_ref(),
                "version {version} throttle {throttle}"
            );
        }
    }
    assert!(TxnOffsetCommitResponse::encode_from_errors(&mut BytesMut::new(), 6, rows, 0).is_err());
}
fn check_txn_offset_commit_encode_from_errors(
    version: i16,
    response_data: &[(&str, i32, i16)],
    throttle_time_ms: i32,
) {
    let mut buf = BytesMut::new();
    TxnOffsetCommitResponse::encode_from_errors(
        &mut buf,
        version,
        response_data.iter().copied(),
        throttle_time_ms,
    )
    .unwrap();
    let mut cur = buf.as_ref();
    let (decoded, decoded_throttle) =
        decode_txn_offset_commit_topics_response(&mut cur, version).unwrap();
    assert_eq!(
        decoded,
        TxnOffsetCommitResponse::from_errors(response_data.iter().copied())
    );
    assert_eq!(decoded_throttle, throttle_time_ms);
    assert!(cur.is_empty(), "{} bytes left over", cur.len());
}
#[test]
fn txn_offset_commit_response_add_partition_matches_java() {
    // Java 4.0 TxnOffsetCommitResponse.Builder.addPartition: getOrCreate topic by
    // name, then partitions().add. Empty Topics plus one call is a singleton
    // topic. A later call for the same name appends even when another topic sits
    // between. Duplicate partitions for the same pair are kept (ArrayList).
    // from_errors is a batch of this helper.
    assert_eq!(
        TxnOffsetCommitResponse::add_partition(&[], "t", 0, 0),
        TxnOffsetCommitResponse::from_errors([("t", 0, 0i16)])
    );
    let grouped = TxnOffsetCommitResponse::add_partition(
        &TxnOffsetCommitResponse::add_partition(
            &TxnOffsetCommitResponse::add_partition(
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
        TxnOffsetCommitResponse::from_errors([
            ("a", 0, crate::error::UNKNOWN_TOPIC_OR_PARTITION),
            ("b", 0, crate::error::NOT_LEADER_OR_FOLLOWER),
            ("a", 1, 0i16),
        ])
    );
    let dup = TxnOffsetCommitResponse::add_partition(
        &TxnOffsetCommitResponse::add_partition(&[], "t", 0, 0),
        "t",
        0,
        crate::error::NOT_LEADER_OR_FOLLOWER,
    );
    assert_eq!(
        dup,
        TxnOffsetCommitResponse::from_errors([
            ("t", 0, 0i16),
            ("t", 0, crate::error::NOT_LEADER_OR_FOLLOWER),
        ])
    );
    check_txn_offset_commit_add_partition(0, &grouped);
    check_txn_offset_commit_add_partition(0, &[]);
    check_txn_offset_commit_add_partition(1, &grouped);
    check_txn_offset_commit_add_partition(1, &[]);
    check_txn_offset_commit_add_partition(3, &grouped);
    check_txn_offset_commit_add_partition(3, &[]);
    check_txn_offset_commit_add_partition(5, &grouped);
    check_txn_offset_commit_add_partition(5, &[]);
}
fn check_txn_offset_commit_add_partition(version: i16, topics: &[TxnOffsetCommitResponseTopic]) {
    let mut buf = BytesMut::new();
    encode_txn_offset_commit_topics_response(&mut buf, version, topics).unwrap();
    let mut cur = buf.as_ref();
    let (decoded, throttle) = decode_txn_offset_commit_topics_response(&mut cur, version).unwrap();
    assert_eq!(throttle, 0);
    assert_eq!(decoded, topics);
    assert!(cur.is_empty(), "{} bytes left over", cur.len());
}
#[test]
fn txn_offset_commit_response_merge_matches_java() {
    // Java TxnOffsetCommitResponse.Builder.merge: replace when current
    // Topics are empty. Otherwise append topics / partitions (no
    // overlap check). There is no top-level ErrorCode replacement.
    let t1 = TxnOffsetCommitResponseTopic {
        topic: "t1".into(),
        partitions: vec![TxnOffsetCommitResponsePartition::error(0, 0)],
    };
    let t1_extra = TxnOffsetCommitResponseTopic {
        topic: "t1".into(),
        partitions: vec![TxnOffsetCommitResponsePartition::error(
            1,
            crate::error::NOT_LEADER_OR_FOLLOWER,
        )],
    };
    let t2 = TxnOffsetCommitResponseTopic {
        topic: "t2".into(),
        partitions: vec![TxnOffsetCommitResponsePartition::error(
            0,
            crate::error::UNKNOWN_TOPIC_OR_PARTITION,
        )],
    };
    let current = vec![t1.clone()];
    let merged_same = TxnOffsetCommitResponse::merge(&current, std::slice::from_ref(&t1_extra));
    assert_eq!(
        merged_same,
        vec![TxnOffsetCommitResponseTopic {
            topic: "t1".into(),
            partitions: vec![
                TxnOffsetCommitResponsePartition::error(0, 0),
                TxnOffsetCommitResponsePartition::error(1, crate::error::NOT_LEADER_OR_FOLLOWER),
            ],
        }]
    );
    for version in [0_i16, 1, 3] {
        let mut got = BytesMut::new();
        encode_txn_offset_commit_topics_response(&mut got, version, &merged_same).unwrap();
        let mut cur = &got[..];
        let (decoded, ..) = decode_txn_offset_commit_topics_response(&mut cur, version).unwrap();
        assert_eq!(decoded, merged_same, "v{version} same-topic merge decode");
        assert!(cur.is_empty(), "{} bytes left over", cur.len());
    }

    let merged_new = TxnOffsetCommitResponse::merge(&current, std::slice::from_ref(&t2));
    assert_eq!(merged_new, vec![t1.clone(), t2.clone()]);
    let mut got = BytesMut::new();
    encode_txn_offset_commit_topics_response(&mut got, 3, &merged_new).unwrap();
    let mut cur = &got[..];
    let (decoded, ..) = decode_txn_offset_commit_topics_response(&mut cur, 3).unwrap();
    assert_eq!(decoded, merged_new);
    assert!(cur.is_empty(), "{} bytes left over", cur.len());

    let from_empty = TxnOffsetCommitResponse::merge(&[], &current);
    assert_eq!(from_empty, current, "empty current Topics takes new Topics");
    got.clear();
    encode_txn_offset_commit_topics_response(&mut got, 0, &from_empty).unwrap();
    let mut cur = &got[..];
    let (decoded, ..) = decode_txn_offset_commit_topics_response(&mut cur, 0).unwrap();
    assert_eq!(decoded, current);
    assert!(cur.is_empty(), "{} bytes left over", cur.len());

    let empty_both = TxnOffsetCommitResponse::merge(&[], &[]);
    assert!(empty_both.is_empty());
    got.clear();
    encode_txn_offset_commit_topics_response(&mut got, 1, &empty_both).unwrap();
    let mut cur = &got[..];
    let (decoded, ..) = decode_txn_offset_commit_topics_response(&mut cur, 1).unwrap();
    assert!(decoded.is_empty());
    assert!(cur.is_empty(), "{} bytes left over", cur.len());

    let grouped = TxnOffsetCommitResponse::merge(&current, &[t2, t1_extra]);
    assert_eq!(
        grouped,
        vec![
            TxnOffsetCommitResponseTopic {
                topic: "t1".into(),
                partitions: vec![
                    TxnOffsetCommitResponsePartition::error(0, 0),
                    TxnOffsetCommitResponsePartition::error(
                        1,
                        crate::error::NOT_LEADER_OR_FOLLOWER
                    ),
                ],
            },
            TxnOffsetCommitResponseTopic {
                topic: "t2".into(),
                partitions: vec![TxnOffsetCommitResponsePartition::error(
                    0,
                    crate::error::UNKNOWN_TOPIC_OR_PARTITION,
                )],
            },
        ]
    );
    got.clear();
    encode_txn_offset_commit_topics_response(&mut got, 3, &grouped).unwrap();
    let mut cur = &got[..];
    let (decoded, ..) = decode_txn_offset_commit_topics_response(&mut cur, 3).unwrap();
    assert_eq!(decoded, grouped);
    assert!(cur.is_empty(), "{} bytes left over", cur.len());
}
#[test]
fn txn_offset_partition_matches_java_committed_offset() {
    let p = TxnOffsetPartition::new(0, 7, 9, "");
    assert_eq!(p.partition(), 0);
    assert_eq!(p.offset(), 7);
    assert_eq!(p.leader_epoch(), Some(9));
    assert_eq!(p.metadata(), "");
    assert_eq!(
        p.to_string(),
        "CommittedOffset(offset=7, leaderEpoch=Optional[9], metadata='')"
    );
    let empty = TxnOffsetPartition::new(1, 3, RecordBatch::NO_PARTITION_LEADER_EPOCH, "m");
    assert_eq!(empty.leader_epoch(), None);
    assert_eq!(
        empty.to_string(),
        "CommittedOffset(offset=3, leaderEpoch=Optional.empty, metadata='m')"
    );
}
#[test]
fn txn_offset_commit_member_matches_java() {
    let unknown = TxnOffsetCommitMember::unknown();
    assert_eq!(
        unknown.generation_id,
        JoinGroupRequest::UNKNOWN_GENERATION_ID
    );
    assert_eq!(unknown.member_id, JoinGroupRequest::UNKNOWN_MEMBER_ID);
    assert!(unknown.group_instance_id.is_none());
    assert!(!unknown.group_metadata_set());
    assert!(TxnOffsetCommitMember {
        generation_id: 1,
        member_id: JoinGroupRequest::UNKNOWN_MEMBER_ID.into(),
        group_instance_id: None,
    }
    .group_metadata_set());
    assert!(TxnOffsetCommitMember {
        generation_id: JoinGroupRequest::UNKNOWN_GENERATION_ID,
        member_id: "m".into(),
        group_instance_id: None,
    }
    .group_metadata_set());
    assert!(TxnOffsetCommitMember {
        generation_id: JoinGroupRequest::UNKNOWN_GENERATION_ID,
        member_id: JoinGroupRequest::UNKNOWN_MEMBER_ID.into(),
        group_instance_id: Some("worker-1".into()),
    }
    .group_metadata_set());
    assert!(
        TxnOffsetCommitMember {
            generation_id: JoinGroupRequest::UNKNOWN_GENERATION_ID,
            member_id: JoinGroupRequest::UNKNOWN_MEMBER_ID.into(),
            group_instance_id: Some(String::new()),
        }
        .group_metadata_set(),
        "Java groupInstanceId != null is true for empty Optional.of(\"\")"
    );

    let topics = [TxnOffsetTopic {
        topic: "t".into(),
        partitions: vec![TxnOffsetPartition {
            partition: 0,
            offset: 7,
            leader_epoch: 9,
            metadata: String::new(),
        }],
    }];
    let member = TxnOffsetCommitMember {
        generation_id: 7,
        member_id: "m".into(),
        group_instance_id: None,
    };
    let err = encode_txn_offset_commit_request(
        &mut BytesMut::new(),
        2,
        "tx",
        "g",
        9,
        1,
        &member,
        &topics,
    )
    .unwrap_err();
    assert!(
        matches!(err, Error::Unsupported(_)),
        "v2 with group metadata is Java UnsupportedVersionException, got {err}"
    );
    encode_txn_offset_commit_request(
        &mut BytesMut::new(),
        2,
        "tx",
        "g",
        9,
        1,
        &TxnOffsetCommitMember::unknown(),
        &topics,
    )
    .unwrap();
}
#[test]
fn txn_offset_commit_request_build_matches_java() {
    // Java 4.0 TxnOffsetCommitRequest.Builder.build: groupMetadataSet below v3 is
    // UnsupportedVersionException; !isTransactionV2Enabled caps the version at
    // LAST_STABLE_VERSION_BEFORE_TRANSACTION_V2. Encode still rejects group
    // metadata below v3.
    let v2 = TxnOffsetCommitRequest::build(2, true, true).unwrap_err();
    assert!(
        matches!(v2, Error::Unsupported(_)),
        "v2 groupMetadataSet is Java UnsupportedVersionException, got {v2}"
    );
    assert!(
        v2.to_string()
            .contains("doesn't support group metadata commit API on version 2"),
        "got {v2}"
    );
    assert_eq!(
        TxnOffsetCommitRequest::build(2, true, false)
            .unwrap_err()
            .to_string(),
        v2.to_string(),
        "groupMetadataSet is checked before the V2 cap"
    );
    assert_eq!(TxnOffsetCommitRequest::build(2, false, true).unwrap(), 2);
    assert_eq!(TxnOffsetCommitRequest::build(2, false, false).unwrap(), 2);
    assert_eq!(TxnOffsetCommitRequest::build(3, true, true).unwrap(), 3);
    assert_eq!(TxnOffsetCommitRequest::build(3, true, false).unwrap(), 3);
    assert_eq!(TxnOffsetCommitRequest::build(4, false, false).unwrap(), 4);
    assert_eq!(TxnOffsetCommitRequest::build(5, true, true).unwrap(), 5);
    assert_eq!(
        TxnOffsetCommitRequest::build(5, false, false).unwrap(),
        TxnOffsetCommitRequest::LAST_STABLE_VERSION_BEFORE_TRANSACTION_V2,
        "v5 without transaction V2 is capped at 4"
    );
    let member = TxnOffsetCommitMember {
        generation_id: 7,
        member_id: "m".into(),
        group_instance_id: None,
    };
    let encode_err =
        encode_txn_offset_commit_request(&mut BytesMut::new(), 2, "tx", "g", 9, 1, &member, &[])
            .unwrap_err();
    assert!(
        matches!(encode_err, Error::Unsupported(_)),
        "encode rejects group metadata below v3, got {encode_err}"
    );
    assert!(
        TxnOffsetCommitRequest::build(2, member.group_metadata_set(), true).is_err(),
        "encode rejects group metadata below v3; Builder.build rejects it too"
    );

    for version in 0..=5_i16 {
        let built = TxnOffsetCommitRequest::build(version, false, true).unwrap();
        assert_eq!(built, version);
        let mut buf = BytesMut::new();
        encode_txn_offset_commit_request(
            &mut buf,
            built,
            "tx",
            "g",
            9,
            1,
            &TxnOffsetCommitMember::unknown(),
            &[],
        )
        .unwrap();
        let mut cur = &buf[..];
        let _decoded = decode_txn_offset_commit_request(&mut cur, built).unwrap();
        assert!(cur.is_empty(), "{} bytes left over", cur.len());
    }
    let capped = TxnOffsetCommitRequest::build(5, false, false).unwrap();
    assert_eq!(capped, 4);
    let mut buf = BytesMut::new();
    encode_txn_offset_commit_request(
        &mut buf,
        capped,
        "tx",
        "g",
        9,
        1,
        &TxnOffsetCommitMember::unknown(),
        &[],
    )
    .unwrap();
    let mut cur = &buf[..];
    let _decoded = decode_txn_offset_commit_request(&mut cur, capped).unwrap();
    assert!(cur.is_empty(), "{} bytes left over", cur.len());
}
#[test]
fn txn_offset_commit_v0_has_no_leader_epoch() {
    let topics = vec![TxnOffsetTopic {
        topic: "t".into(),
        partitions: vec![TxnOffsetPartition {
            partition: 0,
            offset: 7,
            leader_epoch: 9,
            metadata: String::new(),
        }],
    }];
    let mut buf = BytesMut::new();
    encode_txn_offset_commit_request(
        &mut buf,
        0,
        "tx",
        "g",
        9,
        1,
        &TxnOffsetCommitMember::unknown(),
        &topics,
    )
    .unwrap();
    let mut cur = &buf[..];
    let (tid, gid, member, got, ..) = decode_txn_offset_commit_request(&mut cur, 0).unwrap();
    assert_eq!((tid.as_str(), gid.as_str()), ("tx", "g"));
    assert_eq!(member, TxnOffsetCommitMember::unknown());
    let part = got
        .first()
        .and_then(|t| t.partitions.first())
        .expect("one partition");
    assert_eq!(part.partition, 0);
    assert_eq!(part.offset, 7);
    assert_eq!(
        part.leader_epoch,
        RecordBatch::NO_PARTITION_LEADER_EPOCH,
        "v0 must not write committed_leader_epoch"
    );
    assert!(
        cur.is_empty(),
        "v0 decoder must consume metadata; {} bytes left over means an extra i32",
        cur.len()
    );
}
#[test]
fn txn_offset_commit_v2_batches_and_sends_leader_epoch() {
    let topics = vec![TxnOffsetTopic {
        topic: "t".into(),
        partitions: vec![
            TxnOffsetPartition {
                partition: 0,
                offset: 3,
                leader_epoch: 4,
                metadata: "eos".into(),
            },
            TxnOffsetPartition {
                partition: 2,
                offset: 9,
                leader_epoch: 4,
                metadata: String::new(),
            },
        ],
    }];
    let mut buf = BytesMut::new();
    encode_txn_offset_commit_request(
        &mut buf,
        2,
        "tx",
        "g",
        9,
        1,
        &TxnOffsetCommitMember::unknown(),
        &topics,
    )
    .unwrap();
    let mut cur = &buf[..];
    let (tid, gid, member, got, ..) = decode_txn_offset_commit_request(&mut cur, 2).unwrap();
    assert_eq!((tid.as_str(), gid.as_str()), ("tx", "g"));
    assert_eq!(member, TxnOffsetCommitMember::unknown());
    assert_eq!(got, topics);
    assert!(
        cur.is_empty(),
        "v2 decoder must consume leader epoch and metadata; {} bytes left over",
        cur.len()
    );

    buf.clear();
    encode_txn_offset_commit_response(&mut buf, 2, &topics, 0).unwrap();
    let mut cur = &buf[..];
    assert_eq!(decode_txn_offset_commit_response(&mut cur, 2).unwrap(), 0);
    assert!(cur.is_empty());
}
#[test]
fn txn_offset_commit_response_throttle_time_ms_matches_java() {
    // Kafka 4.0.0 TxnOffsetCommitResponse.json ThrottleTimeMs is versions 0+
    // (INT32 on spoken v0–v5; first field). KIP-219 only changes
    // shouldClientThrottle (v1+). Empty-Topics v0 == v1 == v2 (classic); v3 == v4
    // == v5 (flexible; TRANSACTION_ABORTABLE / KIP-890 Part 2 same layout). There
    // is no top-level ErrorCode.
    let topics: Vec<TxnOffsetCommitResponseTopic> = vec![];
    for version in [0, 1, 2, 3, 4, 5] {
        let mut buf = BytesMut::new();
        encode_txn_offset_commit_topics_response_with_throttle(
            &mut buf, version, &topics, 3_600_000,
        )
        .unwrap();
        let mut cur = buf.as_ref();
        let (decoded, throttle) =
            decode_txn_offset_commit_topics_response(&mut cur, version).unwrap();
        assert_eq!(decoded, topics);
        assert_eq!(throttle, 3_600_000);
        assert!(
            cur.is_empty(),
            "TxnOffsetCommit v{version} ThrottleTimeMs has unread bytes"
        );
    }

    let mut with = BytesMut::new();
    encode_txn_offset_commit_topics_response_with_throttle(&mut with, 0, &topics, 3_600_000)
        .unwrap();
    let mut zero = BytesMut::new();
    encode_txn_offset_commit_topics_response_with_throttle(&mut zero, 0, &topics, 0).unwrap();
    assert_ne!(
        &with[..],
        &zero[..],
        "v0 ThrottleTimeMs is not always the JSON default 0"
    );
    let mut conv = BytesMut::new();
    encode_txn_offset_commit_topics_response(&mut conv, 0, &topics).unwrap();
    assert_eq!(
        &conv[..],
        &zero[..],
        "encode_txn_offset_commit_topics_response still writes ThrottleTimeMs 0"
    );

    let mut v1_with = BytesMut::new();
    encode_txn_offset_commit_topics_response_with_throttle(&mut v1_with, 1, &topics, 3_600_000)
        .unwrap();
    let mut v2_with = BytesMut::new();
    encode_txn_offset_commit_topics_response_with_throttle(&mut v2_with, 2, &topics, 3_600_000)
        .unwrap();
    assert_eq!(
        &with[..],
        &v1_with[..],
        "empty-Topics ThrottleTimeMs bodies: v0 == v1"
    );
    assert_eq!(
        &v1_with[..],
        &v2_with[..],
        "empty-Topics ThrottleTimeMs bodies: v1 == v2"
    );
    let mut v3_with = BytesMut::new();
    encode_txn_offset_commit_topics_response_with_throttle(&mut v3_with, 3, &topics, 3_600_000)
        .unwrap();
    assert_ne!(&v2_with[..], &v3_with[..], "v3 adds compact tagged fields");
    let mut v4_with = BytesMut::new();
    encode_txn_offset_commit_topics_response_with_throttle(&mut v4_with, 4, &topics, 3_600_000)
        .unwrap();
    let mut v5_with = BytesMut::new();
    encode_txn_offset_commit_topics_response_with_throttle(&mut v5_with, 5, &topics, 3_600_000)
        .unwrap();
    assert_eq!(
        &v3_with[..],
        &v4_with[..],
        "empty-Topics ThrottleTimeMs bodies: v3 == v4"
    );
    assert_eq!(
        &v4_with[..],
        &v5_with[..],
        "empty-Topics ThrottleTimeMs bodies: v4 == v5"
    );
}
#[test]
fn txn_offset_commit_request_producer_id_matches_java() {
    // Kafka 4.0.0 TxnOffsetCommitRequest.json ProducerId is versions 0+ (INT64
    // after GroupId / before ProducerEpoch). Encode already writes producer_id.
    // Decode previously discarded it.
    let member = TxnOffsetCommitMember::unknown();
    let topics: [TxnOffsetTopic; 0] = [];
    for version in [0_i16, 1, 2, 3, 4, 5] {
        let mut buf = BytesMut::new();
        encode_txn_offset_commit_request(&mut buf, version, "tx", "g", 9, 1, &member, &topics)
            .unwrap();
        let mut cur = buf.as_ref();
        let (tid, gid, got_member, got, producer_id, ..) =
            decode_txn_offset_commit_request(&mut cur, version).unwrap();
        assert_eq!((tid.as_str(), gid.as_str()), ("tx", "g"));
        assert_eq!(got_member, member);
        assert!(got.is_empty());
        assert_eq!(producer_id, 9);
        assert!(
            cur.is_empty(),
            "TxnOffsetCommit v{version} ProducerId has unread bytes"
        );
    }

    let mut nine = BytesMut::new();
    encode_txn_offset_commit_request(&mut nine, 0, "tx", "g", 9, 1, &member, &topics).unwrap();
    let mut ten = BytesMut::new();
    encode_txn_offset_commit_request(&mut ten, 0, "tx", "g", 10, 1, &member, &topics).unwrap();
    assert_ne!(
        &nine[..],
        &ten[..],
        "v0 ProducerId is not always the same INT64"
    );
    let mut cur = nine.as_ref();
    let (_tid, _gid, _member, _topics, producer_id, ..) =
        decode_txn_offset_commit_request(&mut cur, 0).unwrap();
    assert_eq!(producer_id, 9);
    assert!(cur.is_empty(), "{} bytes left over", cur.len());
    let mut cur = ten.as_ref();
    let (_tid, _gid, _member, _topics, producer_id, ..) =
        decode_txn_offset_commit_request(&mut cur, 0).unwrap();
    assert_eq!(producer_id, 10);
    assert_eq!(
        nine.get(7..15),
        Some([0, 0, 0, 0, 0, 0, 0, 9].as_slice()),
        "v0 classic ProducerId follows TransactionalId STRING tx and GroupId STRING g"
    );

    let mut v1 = BytesMut::new();
    encode_txn_offset_commit_request(&mut v1, 1, "tx", "g", 9, 1, &member, &topics).unwrap();
    assert_eq!(
        &nine[..],
        &v1[..],
        "empty-Topics ProducerId bodies: v0 == v1"
    );
    let mut v2 = BytesMut::new();
    encode_txn_offset_commit_request(&mut v2, 2, "tx", "g", 9, 1, &member, &topics).unwrap();
    assert_eq!(&v1[..], &v2[..], "empty-Topics ProducerId bodies: v1 == v2");
    let mut v3 = BytesMut::new();
    encode_txn_offset_commit_request(&mut v3, 3, "tx", "g", 9, 1, &member, &topics).unwrap();
    assert_ne!(
        &v2[..],
        &v3[..],
        "v3 adds GenerationId / MemberId / GroupInstanceId and compact tagged fields"
    );
    let mut v4 = BytesMut::new();
    encode_txn_offset_commit_request(&mut v4, 4, "tx", "g", 9, 1, &member, &topics).unwrap();
    assert_eq!(&v3[..], &v4[..], "empty-Topics ProducerId bodies: v3 == v4");
    let mut v5 = BytesMut::new();
    encode_txn_offset_commit_request(&mut v5, 5, "tx", "g", 9, 1, &member, &topics).unwrap();
    assert_eq!(&v4[..], &v5[..], "empty-Topics ProducerId bodies: v4 == v5");
}
#[test]
fn txn_offset_commit_request_producer_epoch_matches_java() {
    // Kafka 4.0.0 TxnOffsetCommitRequest.json ProducerEpoch is versions 0+ (INT16
    // after ProducerId / before GenerationId). Encode already writes
    // producer_epoch. Decode previously discarded it.
    let member = TxnOffsetCommitMember::unknown();
    let topics: [TxnOffsetTopic; 0] = [];
    for version in [0_i16, 1, 2, 3, 4, 5] {
        let mut buf = BytesMut::new();
        encode_txn_offset_commit_request(&mut buf, version, "tx", "g", 9, 1, &member, &topics)
            .unwrap();
        let mut cur = buf.as_ref();
        let (tid, gid, got_member, got, producer_id, producer_epoch) =
            decode_txn_offset_commit_request(&mut cur, version).unwrap();
        assert_eq!((tid.as_str(), gid.as_str()), ("tx", "g"));
        assert_eq!(got_member, member);
        assert!(got.is_empty());
        assert_eq!(producer_id, 9);
        assert_eq!(producer_epoch, 1);
        assert!(
            cur.is_empty(),
            "TxnOffsetCommit v{version} ProducerEpoch has unread bytes"
        );
    }

    let mut one = BytesMut::new();
    encode_txn_offset_commit_request(&mut one, 0, "tx", "g", 9, 1, &member, &topics).unwrap();
    let mut two = BytesMut::new();
    encode_txn_offset_commit_request(&mut two, 0, "tx", "g", 9, 2, &member, &topics).unwrap();
    assert_ne!(
        &one[..],
        &two[..],
        "v0 ProducerEpoch is not always the same INT16"
    );
    let mut cur = one.as_ref();
    let (.., producer_epoch) = decode_txn_offset_commit_request(&mut cur, 0).unwrap();
    assert_eq!(producer_epoch, 1);
    assert!(cur.is_empty(), "{} bytes left over", cur.len());
    let mut cur = two.as_ref();
    let (.., producer_epoch) = decode_txn_offset_commit_request(&mut cur, 0).unwrap();
    assert_eq!(producer_epoch, 2);
    assert_eq!(
        one.get(15..17),
        Some([0, 1].as_slice()),
        "v0 classic ProducerEpoch follows TransactionalId STRING tx, GroupId STRING g, and ProducerId"
    );

    let mut v1 = BytesMut::new();
    encode_txn_offset_commit_request(&mut v1, 1, "tx", "g", 9, 1, &member, &topics).unwrap();
    assert_eq!(
        &one[..],
        &v1[..],
        "empty-Topics ProducerEpoch bodies: v0 == v1"
    );
    let mut v2 = BytesMut::new();
    encode_txn_offset_commit_request(&mut v2, 2, "tx", "g", 9, 1, &member, &topics).unwrap();
    assert_eq!(
        &v1[..],
        &v2[..],
        "empty-Topics ProducerEpoch bodies: v1 == v2"
    );
    let mut v3 = BytesMut::new();
    encode_txn_offset_commit_request(&mut v3, 3, "tx", "g", 9, 1, &member, &topics).unwrap();
    assert_ne!(
        &v2[..],
        &v3[..],
        "v3 adds GenerationId / MemberId / GroupInstanceId and compact tagged fields"
    );
    let mut v4 = BytesMut::new();
    encode_txn_offset_commit_request(&mut v4, 4, "tx", "g", 9, 1, &member, &topics).unwrap();
    assert_eq!(
        &v3[..],
        &v4[..],
        "empty-Topics ProducerEpoch bodies: v3 == v4"
    );
    let mut v5 = BytesMut::new();
    encode_txn_offset_commit_request(&mut v5, 5, "tx", "g", 9, 1, &member, &topics).unwrap();
    assert_eq!(
        &v4[..],
        &v5[..],
        "empty-Topics ProducerEpoch bodies: v4 == v5"
    );
}
#[test]
fn txn_offset_commit_borrowed_topics_match_owned_topics() {
    let member = TxnOffsetCommitMember::unknown();
    let owned = [TxnOffsetTopic {
        topic: "orders-topic-name-is-long".into(),
        partitions: vec![
            TxnOffsetPartition::new(1, 4, 7, "meta"),
            TxnOffsetPartition::new(0, 9, -1, ""),
        ],
    }];
    let borrowed = [BorrowedTxnOffsetTopic {
        topic: "orders-topic-name-is-long",
        partitions: vec![
            BorrowedTxnOffsetPartition {
                partition: 1,
                offset: 4,
                leader_epoch: 7,
                metadata: "meta",
            },
            BorrowedTxnOffsetPartition {
                partition: 0,
                offset: 9,
                leader_epoch: -1,
                metadata: "",
            },
        ],
    }];
    for version in [0_i16, 2, 3, 5] {
        let mut expected = BytesMut::new();
        encode_txn_offset_commit_request(
            &mut expected,
            version,
            "tx",
            "group",
            9,
            1,
            &member,
            &owned,
        )
        .unwrap();
        let mut got = BytesMut::new();
        encode_txn_offset_commit_borrowed(
            &mut got, version, "tx", "group", 9, 1, &member, &borrowed,
        )
        .unwrap();
        assert_eq!(got.as_ref(), expected.as_ref(), "version {version}");
    }
}
#[test]
fn txn_offset_commit_v3_roundtrip_reads_every_byte() {
    let member = TxnOffsetCommitMember {
        generation_id: 7,
        member_id: "m".into(),
        group_instance_id: Some("i".into()),
    };
    let topics = vec![TxnOffsetTopic {
        topic: "t".into(),
        partitions: vec![TxnOffsetPartition {
            partition: 0,
            offset: 7,
            leader_epoch: 9,
            metadata: String::new(),
        }],
    }];
    let mut req = BytesMut::new();
    encode_txn_offset_commit_request(&mut req, 3, "tx", "g", 9, 1, &member, &topics).unwrap();
    let mut cur = &req[..];
    let (tid, gid, got_member, got, ..) = decode_txn_offset_commit_request(&mut cur, 3).unwrap();
    assert_eq!((tid.as_str(), gid.as_str()), ("tx", "g"));
    assert_eq!(got_member, member);
    assert_eq!(got, topics);
    assert!(cur.is_empty(), "{} bytes left over", cur.len());

    let mut resp = BytesMut::new();
    encode_txn_offset_commit_response(&mut resp, 3, &topics, 0).unwrap();
    let mut cur = &resp[..];
    assert_eq!(decode_txn_offset_commit_response(&mut cur, 3).unwrap(), 0);
    assert!(cur.is_empty(), "{} bytes left over", cur.len());

    req.clear();
    encode_txn_offset_commit_request(&mut req, 4, "tx", "g", 9, 1, &member, &topics).unwrap();
    let mut cur = &req[..];
    let (_tid, _gid, got_member, got, ..) = decode_txn_offset_commit_request(&mut cur, 4).unwrap();
    assert_eq!(got_member, member);
    assert_eq!(got, topics);
    assert!(cur.is_empty(), "TxnOffsetCommit v4 shares the v3 layout");

    req.clear();
    encode_txn_offset_commit_request(&mut req, 5, "tx", "g", 9, 1, &member, &topics).unwrap();
    let mut cur = &req[..];
    let (_tid, _gid, got_member, got, ..) = decode_txn_offset_commit_request(&mut cur, 5).unwrap();
    assert_eq!(got_member, member);
    assert_eq!(got, topics);
    assert!(cur.is_empty(), "TxnOffsetCommit v5 shares the v3 layout");
    req.clear();
    assert!(
        encode_txn_offset_commit_request(&mut req, 6, "tx", "g", 9, 1, &member, &topics).is_err(),
        "TxnOffsetCommit v6+ is not spoken"
    );
}
#[test]
fn txn_offset_commit_v3_request_matches_compact_layout() {
    // Compact "tx"/"g", pid 9, epoch 1, generation -1, empty member,
    // null instance, one topic "t" partition 0 offset 7 epoch 9,
    // null metadata, tagged.
    const REQ: &[u8] = &[
        0x03, 0x74, 0x78, 0x02, 0x67, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x09, 0x00, 0x01,
        0xff, 0xff, 0xff, 0xff, 0x01, 0x00, 0x02, 0x02, 0x74, 0x02, 0x00, 0x00, 0x00, 0x00, 0x00,
        0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x07, 0x00, 0x00, 0x00, 0x09, 0x00, 0x00, 0x00, 0x00,
    ];
    let topics = [TxnOffsetTopic {
        topic: "t".into(),
        partitions: vec![TxnOffsetPartition {
            partition: 0,
            offset: 7,
            leader_epoch: 9,
            metadata: String::new(),
        }],
    }];
    let mut buf = BytesMut::new();
    encode_txn_offset_commit_request(
        &mut buf,
        3,
        "tx",
        "g",
        9,
        1,
        &TxnOffsetCommitMember::unknown(),
        &topics,
    )
    .unwrap();
    assert_eq!(&buf[..], REQ);
}
#[test]
fn txn_offset_commit_v3_response_matches_compact_layout() {
    // Throttle 0, one topic "t" partition 0 error 0, tagged.
    const RESP: &[u8] = &[
        0x00, 0x00, 0x00, 0x00, 0x02, 0x02, 0x74, 0x02, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00,
        0x00, 0x00,
    ];
    let topics = [TxnOffsetTopic {
        topic: "t".into(),
        partitions: vec![TxnOffsetPartition {
            partition: 0,
            offset: 7,
            leader_epoch: 9,
            metadata: String::new(),
        }],
    }];
    let mut buf = BytesMut::new();
    encode_txn_offset_commit_response(&mut buf, 3, &topics, 0).unwrap();
    assert_eq!(&buf[..], RESP);
}
#[test]
fn txn_offset_commit_error_response_matches_named_results() {
    let topics = [
        TxnOffsetTopic {
            topic: "orders-topic-name-is-long".into(),
            partitions: vec![
                TxnOffsetPartition::new(0, 10, 1, "m0"),
                TxnOffsetPartition::new(2, 40, 7, "keep"),
            ],
        },
        TxnOffsetTopic {
            topic: "t".into(),
            partitions: Vec::new(),
        },
    ];
    for version in 0..=5 {
        let results = TxnOffsetTopic::error_results(&topics, crate::error::NOT_COORDINATOR);
        let mut expected = BytesMut::new();
        encode_txn_offset_commit_topics_response(&mut expected, version, &results).unwrap();
        let mut got = BytesMut::new();
        encode_txn_offset_commit_response(
            &mut got,
            version,
            &topics,
            crate::error::NOT_COORDINATOR,
        )
        .unwrap();
        assert_eq!(got.as_ref(), expected.as_ref(), "version {version}");
    }
    let mut empty = BytesMut::new();
    encode_txn_offset_commit_response(&mut empty, 5, &[], 41).unwrap();
    let mut expected_empty = BytesMut::new();
    encode_txn_offset_commit_topics_response(&mut expected_empty, 5, &[]).unwrap();
    assert_eq!(empty.as_ref(), expected_empty.as_ref());
    assert!(encode_txn_offset_commit_response(&mut BytesMut::new(), 6, &topics, 41).is_err());
}
#[test]
fn txn_offset_commit_get_error_response_copies_names_and_partitions() {
    let topics = [
        TxnOffsetTopic {
            topic: "orders".into(),
            partitions: vec![
                TxnOffsetPartition::new(0, 10, 1, "m0"),
                TxnOffsetPartition::new(1, 20, 2, "m1"),
            ],
        },
        TxnOffsetTopic {
            topic: "payments".into(),
            partitions: vec![TxnOffsetPartition::new(
                2,
                30,
                RecordBatch::NO_PARTITION_LEADER_EPOCH,
                "",
            )],
        },
    ];
    let err = TxnOffsetTopic::error_results(&topics, crate::error::CLUSTER_AUTHORIZATION_FAILED);
    assert_eq!(err.len(), 2);
    let orders = err.first().expect("orders");
    assert_eq!(orders.topic(), "orders");
    assert_eq!(
        orders.partitions(),
        [
            TxnOffsetCommitResponsePartition::error(0, crate::error::CLUSTER_AUTHORIZATION_FAILED),
            TxnOffsetCommitResponsePartition::error(1, crate::error::CLUSTER_AUTHORIZATION_FAILED),
        ]
    );
    let payments = err.get(1).expect("payments");
    assert_eq!(payments.topic(), "payments");
    assert_eq!(
        payments.partitions(),
        [TxnOffsetCommitResponsePartition::error(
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
    for version in [0i16, 1, 2, 3, 5] {
        let mut buf = BytesMut::new();
        encode_txn_offset_commit_topics_response(&mut buf, version, &err).unwrap();
        let mut cur = buf.as_ref();
        assert_eq!(
            decode_txn_offset_commit_topics_response(&mut cur, version)
                .unwrap()
                .0,
            err
        );
        assert!(
            !cur.has_remaining(),
            "TxnOffsetCommit v{version} getErrorResponse {} bytes left over",
            cur.remaining()
        );
        assert_eq!(
            decode_txn_offset_commit_response(&mut buf.as_ref(), version).unwrap(),
            crate::error::CLUSTER_AUTHORIZATION_FAILED
        );
    }
    let empty = TxnOffsetTopic::error_results(&[], crate::error::CLUSTER_AUTHORIZATION_FAILED);
    assert!(empty.is_empty());
    for version in [0i16, 1, 2, 3, 5] {
        let mut buf = BytesMut::new();
        encode_txn_offset_commit_topics_response(&mut buf, version, &empty).unwrap();
        let mut cur = buf.as_ref();
        assert_eq!(
            decode_txn_offset_commit_topics_response(&mut cur, version)
                .unwrap()
                .0,
            empty
        );
        assert!(
            !cur.has_remaining(),
            "TxnOffsetCommit v{version} empty getErrorResponse {} bytes left over",
            cur.remaining()
        );
        assert_eq!(
            decode_txn_offset_commit_response(&mut buf.as_ref(), version).unwrap(),
            0
        );
    }
}
#[test]
fn txn_offset_commit_offsets_matches_java() {
    // Java TxnOffsetCommitRequest.offsets: each (topic, partition) maps
    // to that CommittedOffset. Later partitions overwrite the same pair
    // (HashMap.put).
    assert!(TxnOffsetCommitRequest::offsets(&[]).is_empty());
    let p0 = TxnOffsetPartition::new(0, 10, 1, "m0");
    let p3 = TxnOffsetPartition::new(3, 20, 2, "m3");
    let one = vec![TxnOffsetTopic {
        topic: "t".into(),
        partitions: vec![p0.clone(), p3.clone()],
    }];
    assert_eq!(
        TxnOffsetCommitRequest::offsets(&one),
        HashMap::from([(("t".into(), 0), p0), (("t".into(), 3), p3)])
    );
    let first = TxnOffsetPartition::new(0, 1, RecordBatch::NO_PARTITION_LEADER_EPOCH, "");
    let second = TxnOffsetPartition::new(0, 2, 4, "eos");
    let other = TxnOffsetPartition::new(1, 3, 5, "b");
    let two = vec![
        TxnOffsetTopic {
            topic: "a".into(),
            partitions: vec![first],
        },
        TxnOffsetTopic {
            topic: "a".into(),
            partitions: vec![second.clone()],
        },
        TxnOffsetTopic {
            topic: "b".into(),
            partitions: vec![other.clone()],
        },
    ];
    assert_eq!(
        TxnOffsetCommitRequest::offsets(&two),
        HashMap::from([(("a".into(), 0), second), (("b".into(), 1), other),])
    );
    let mut buf = BytesMut::new();
    encode_txn_offset_commit_request(
        &mut buf,
        2,
        "tx",
        "g",
        9,
        1,
        &TxnOffsetCommitMember::unknown(),
        &two,
    )
    .unwrap();
    let mut cur = buf.as_ref();
    let decoded = decode_txn_offset_commit_request(&mut cur, 2).unwrap().3;
    assert_eq!(decoded, two);
    assert_eq!(
        TxnOffsetCommitRequest::offsets(&decoded),
        TxnOffsetCommitRequest::offsets(&two)
    );
    assert!(
        !cur.has_remaining(),
        "TxnOffsetCommit v2 offsets {} bytes left over",
        cur.remaining()
    );
    buf.clear();
    encode_txn_offset_commit_request(
        &mut buf,
        3,
        "tx",
        "g",
        9,
        1,
        &TxnOffsetCommitMember::unknown(),
        &two,
    )
    .unwrap();
    let mut cur = buf.as_ref();
    let decoded = decode_txn_offset_commit_request(&mut cur, 3).unwrap().3;
    assert_eq!(decoded, two);
    assert_eq!(
        TxnOffsetCommitRequest::offsets(&decoded),
        TxnOffsetCommitRequest::offsets(&two)
    );
    assert!(
        !cur.has_remaining(),
        "TxnOffsetCommit v3 offsets {} bytes left over",
        cur.remaining()
    );
}
#[test]
fn txn_offset_commit_from_offsets_matches_java() {
    // Java TxnOffsetCommitRequest.getTopics: HashMap.getOrDefault by
    // topic name, then partitions.add. Empty map is empty. A later
    // entry for the same name appends even when another topic sits
    // between. Duplicate partitions for the same pair are kept
    // (ArrayList).
    assert!(
        TxnOffsetCommitRequest::from_offsets(std::iter::empty::<(&str, TxnOffsetPartition)>())
            .is_empty()
    );
    let a0 = TxnOffsetPartition::new(0, 10, 1, "m0");
    let a1 = TxnOffsetPartition::new(1, 11, 2, "m1");
    let b0 = TxnOffsetPartition::new(0, 20, RecordBatch::NO_PARTITION_LEADER_EPOCH, "");
    let grouped = TxnOffsetCommitRequest::from_offsets([
        ("a", a0.clone()),
        ("b", b0.clone()),
        ("a", a1.clone()),
    ]);
    assert_eq!(
        grouped,
        vec![
            TxnOffsetTopic {
                topic: "a".into(),
                partitions: vec![a0, a1],
            },
            TxnOffsetTopic {
                topic: "b".into(),
                partitions: vec![b0],
            },
        ]
    );
    let first = TxnOffsetPartition::new(0, 1, RecordBatch::NO_PARTITION_LEADER_EPOCH, "");
    let second = TxnOffsetPartition::new(0, 2, 4, "eos");
    let dup = TxnOffsetCommitRequest::from_offsets([("t", first.clone()), ("t", second.clone())]);
    assert_eq!(
        dup,
        vec![TxnOffsetTopic {
            topic: "t".into(),
            partitions: vec![first, second],
        }]
    );
    let mut buf = BytesMut::new();
    encode_txn_offset_commit_request(
        &mut buf,
        2,
        "tx",
        "g",
        9,
        1,
        &TxnOffsetCommitMember::unknown(),
        &grouped,
    )
    .unwrap();
    let mut cur = buf.as_ref();
    let decoded = decode_txn_offset_commit_request(&mut cur, 2).unwrap().3;
    assert_eq!(decoded, grouped);
    assert!(
        !cur.has_remaining(),
        "TxnOffsetCommit v2 from_offsets {} bytes left over",
        cur.remaining()
    );
    buf.clear();
    encode_txn_offset_commit_request(
        &mut buf,
        3,
        "tx",
        "g",
        9,
        1,
        &TxnOffsetCommitMember::unknown(),
        &grouped,
    )
    .unwrap();
    let mut cur = buf.as_ref();
    let decoded = decode_txn_offset_commit_request(&mut cur, 3).unwrap().3;
    assert_eq!(decoded, grouped);
    assert!(
        !cur.has_remaining(),
        "TxnOffsetCommit v3 from_offsets {} bytes left over",
        cur.remaining()
    );
}
