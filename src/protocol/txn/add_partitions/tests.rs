use super::super::offset_commit::{
    decode_txn_offset_commit_topics_response, encode_txn_offset_commit_topics_response,
    TxnOffsetCommitResponse, TxnOffsetCommitResponseTopic,
};
use super::*;

#[test]
fn txn_offset_commit_response_add_partitions_matches_java() {
    // Java 4.0 TxnOffsetCommitResponse.Builder.addPartitions: getOrCreate topic by
    // name, then partitions().add for each element with a shared Errors. Empty
    // Topics plus an empty list still creates the topic (getOrCreateTopic before
    // forEach). A non-empty list equals repeated addPartition.
    let empty_created = TxnOffsetCommitResponse::add_partitions(&[], "t", &[], 0);
    assert_eq!(
        empty_created,
        vec![TxnOffsetCommitResponseTopic {
            topic: "t".into(),
            partitions: Vec::new(),
        }]
    );
    assert_eq!(
        TxnOffsetCommitResponse::add_partitions(
            &[],
            "a",
            &[0, 1],
            crate::error::UNKNOWN_TOPIC_OR_PARTITION,
        ),
        TxnOffsetCommitResponse::add_partition(
            &TxnOffsetCommitResponse::add_partition(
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
    let grouped = TxnOffsetCommitResponse::add_partitions(
        &TxnOffsetCommitResponse::add_partition(&[], "b", 0, crate::error::NOT_LEADER_OR_FOLLOWER),
        "a",
        &[0, 1],
        crate::error::UNKNOWN_TOPIC_OR_PARTITION,
    );
    assert_eq!(
        grouped,
        TxnOffsetCommitResponse::from_errors([
            ("b", 0, crate::error::NOT_LEADER_OR_FOLLOWER),
            ("a", 0, crate::error::UNKNOWN_TOPIC_OR_PARTITION),
            ("a", 1, crate::error::UNKNOWN_TOPIC_OR_PARTITION),
        ])
    );
    check_txn_offset_commit_add_partitions(0, &grouped);
    check_txn_offset_commit_add_partitions(0, &empty_created);
    check_txn_offset_commit_add_partitions(0, &[]);
    check_txn_offset_commit_add_partitions(1, &grouped);
    check_txn_offset_commit_add_partitions(3, &grouped);
    check_txn_offset_commit_add_partitions(3, &empty_created);
    check_txn_offset_commit_add_partitions(5, &grouped);
    check_txn_offset_commit_add_partitions(5, &[]);
}
fn check_txn_offset_commit_add_partitions(version: i16, topics: &[TxnOffsetCommitResponseTopic]) {
    let mut buf = BytesMut::new();
    encode_txn_offset_commit_topics_response(&mut buf, version, topics).unwrap();
    let mut cur = buf.as_ref();
    let (decoded, throttle) = decode_txn_offset_commit_topics_response(&mut cur, version).unwrap();
    assert_eq!(throttle, 0);
    assert_eq!(decoded, topics);
    assert!(cur.is_empty(), "{} bytes left over", cur.len());
}
#[test]
fn add_partitions_to_txn_response_error_counts_matches_java() {
    assert!(AddPartitionsToTxnResponse::error_counts(&[]).is_empty());
    let counts = AddPartitionsToTxnResponse::error_counts(&[
        AddPartitionsToTxnTopicResult {
            topic: "ok".into(),
            partitions: vec![
                AddPartitionsToTxnPartitionResult::error(0, 0),
                AddPartitionsToTxnPartitionResult::error(1, crate::error::NOT_LEADER_OR_FOLLOWER),
            ],
        },
        AddPartitionsToTxnTopicResult {
            topic: "missing".into(),
            partitions: vec![AddPartitionsToTxnPartitionResult::error(
                0,
                crate::error::UNKNOWN_TOPIC_OR_PARTITION,
            )],
        },
        AddPartitionsToTxnTopicResult {
            topic: "ok2".into(),
            partitions: vec![AddPartitionsToTxnPartitionResult::error(0, 0)],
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
fn add_partitions_to_txn_response_errors_matches_java() {
    // Java AddPartitionsToTxnResponse.errors for v0–v3: empty
    // resultsByTopicV3AndBelow is an empty map. Otherwise the only key is
    // V3_AND_BELOW_TXN_ID (""). errorsForTransaction flattens (topic, partition)
    // codes; a later partition overwrites (HashMap.put).
    assert_eq!(AddPartitionsToTxnResponse::V3_AND_BELOW_TXN_ID, "");
    assert!(AddPartitionsToTxnResponse::errors(&[]).is_empty());
    assert!(AddPartitionsToTxnResponse::errors_for_transaction(&[]).is_empty());
    let one = vec![AddPartitionsToTxnTopicResult {
        topic: "t".into(),
        partitions: vec![
            AddPartitionsToTxnPartitionResult::error(0, 0),
            AddPartitionsToTxnPartitionResult::error(1, crate::error::NOT_LEADER_OR_FOLLOWER),
        ],
    }];
    let one_inner = HashMap::from([
        (("t".into(), 0), 0),
        (("t".into(), 1), crate::error::NOT_LEADER_OR_FOLLOWER),
    ]);
    assert_eq!(
        AddPartitionsToTxnResponse::errors_for_transaction(&one),
        one_inner
    );
    assert_eq!(
        AddPartitionsToTxnResponse::errors(&one),
        HashMap::from([(
            AddPartitionsToTxnResponse::V3_AND_BELOW_TXN_ID.to_string(),
            one_inner
        )])
    );
    let two = vec![
        AddPartitionsToTxnTopicResult {
            topic: "a".into(),
            partitions: vec![AddPartitionsToTxnPartitionResult::error(
                0,
                crate::error::UNKNOWN_TOPIC_OR_PARTITION,
            )],
        },
        AddPartitionsToTxnTopicResult {
            topic: "a".into(),
            partitions: vec![AddPartitionsToTxnPartitionResult::error(
                0,
                crate::error::NOT_LEADER_OR_FOLLOWER,
            )],
        },
        AddPartitionsToTxnTopicResult {
            topic: "b".into(),
            partitions: vec![AddPartitionsToTxnPartitionResult::error(3, 0)],
        },
    ];
    let two_inner = HashMap::from([
        (("a".into(), 0), crate::error::NOT_LEADER_OR_FOLLOWER),
        (("b".into(), 3), 0),
    ]);
    assert_eq!(
        AddPartitionsToTxnResponse::errors_for_transaction(&two),
        two_inner
    );
    assert_eq!(
        AddPartitionsToTxnResponse::errors(&two),
        HashMap::from([(
            AddPartitionsToTxnResponse::V3_AND_BELOW_TXN_ID.to_string(),
            two_inner.clone()
        )])
    );
    let mut buf = BytesMut::new();
    encode_add_partitions_to_txn_topics_response(&mut buf, 0, &two).unwrap();
    let mut cur = buf.as_ref();
    let (decoded, ..) = decode_add_partitions_to_txn_topics_response(&mut cur, 0).unwrap();
    assert_eq!(decoded, two);
    assert_eq!(
        AddPartitionsToTxnResponse::errors(&decoded),
        AddPartitionsToTxnResponse::errors(&two)
    );
    assert!(cur.is_empty(), "{} bytes left over", cur.len());
    buf.clear();
    encode_add_partitions_to_txn_topics_response(&mut buf, 3, &two).unwrap();
    let mut cur = buf.as_ref();
    let (decoded, ..) = decode_add_partitions_to_txn_topics_response(&mut cur, 3).unwrap();
    assert_eq!(decoded, two);
    assert_eq!(
        AddPartitionsToTxnResponse::errors(&decoded),
        AddPartitionsToTxnResponse::errors(&two)
    );
    assert!(cur.is_empty(), "{} bytes left over", cur.len());
}
#[test]
fn add_partitions_to_txn_encode_from_errors_matches_grouped_results() {
    let rows = [
        ("orders-topic-name-is-long", 2, 0i16),
        ("payments", 1, 16),
        ("orders-topic-name-is-long", 0, 0),
        ("orders-topic-name-is-long", 2, 42),
    ];
    for version in 0..=3 {
        for throttle in [0_i32, 12] {
            let grouped = AddPartitionsToTxnResponse::from_errors(rows);
            let mut expected = BytesMut::new();
            encode_add_partitions_to_txn_topics_response_with_throttle(
                &mut expected,
                version,
                &grouped,
                throttle,
            )
            .unwrap();
            let mut got = BytesMut::new();
            AddPartitionsToTxnResponse::encode_from_errors(&mut got, version, rows, throttle)
                .unwrap();
            assert_eq!(
                got.as_ref(),
                expected.as_ref(),
                "version {version} throttle {throttle}"
            );
        }
    }
    assert!(
        AddPartitionsToTxnResponse::encode_from_errors(&mut BytesMut::new(), 4, rows, 0).is_err()
    );
}
#[test]
fn add_partitions_to_txn_response_from_errors_matches_java() {
    // Java AddPartitionsToTxnResponse.topicCollectionForErrors:
    // HashMap.getOrDefault by topic name, then collection add.
    // Empty map is empty. A later entry for the same name appends
    // even when another topic sits between. A later partition with
    // the same index is ignored (mapKey PartitionIndex;
    // ImplicitLinkedHashCollection.add keeps the first).
    assert!(
        AddPartitionsToTxnResponse::from_errors(std::iter::empty::<(&str, i32, i16)>()).is_empty()
    );
    let grouped = AddPartitionsToTxnResponse::from_errors([
        ("a", 0, crate::error::UNKNOWN_TOPIC_OR_PARTITION),
        ("b", 0, crate::error::NOT_LEADER_OR_FOLLOWER),
        ("a", 1, 0i16),
    ]);
    assert_eq!(
        grouped,
        vec![
            AddPartitionsToTxnTopicResult {
                topic: "a".into(),
                partitions: vec![
                    AddPartitionsToTxnPartitionResult::error(
                        0,
                        crate::error::UNKNOWN_TOPIC_OR_PARTITION,
                    ),
                    AddPartitionsToTxnPartitionResult::error(1, 0),
                ],
            },
            AddPartitionsToTxnTopicResult {
                topic: "b".into(),
                partitions: vec![AddPartitionsToTxnPartitionResult::error(
                    0,
                    crate::error::NOT_LEADER_OR_FOLLOWER,
                )],
            },
        ]
    );
    let dup = AddPartitionsToTxnResponse::from_errors([
        ("t", 0, 0i16),
        ("t", 0, crate::error::NOT_LEADER_OR_FOLLOWER),
    ]);
    assert_eq!(
        dup,
        vec![AddPartitionsToTxnTopicResult {
            topic: "t".into(),
            partitions: vec![AddPartitionsToTxnPartitionResult::error(0, 0)],
        }]
    );
    let mut buf = BytesMut::new();
    encode_add_partitions_to_txn_topics_response(&mut buf, 0, &grouped).unwrap();
    let mut cur = buf.as_ref();
    let (decoded, ..) = decode_add_partitions_to_txn_topics_response(&mut cur, 0).unwrap();
    assert_eq!(decoded, grouped);
    assert!(cur.is_empty(), "{} bytes left over", cur.len());
    buf.clear();
    encode_add_partitions_to_txn_topics_response(&mut buf, 3, &grouped).unwrap();
    let mut cur = buf.as_ref();
    let (decoded, ..) = decode_add_partitions_to_txn_topics_response(&mut cur, 3).unwrap();
    assert_eq!(decoded, grouped);
    assert!(cur.is_empty(), "{} bytes left over", cur.len());
}
#[test]
fn add_partitions_to_txn_batches_partitions() {
    let topics = vec![TxnPartitionsTopic {
        topic: "t".into(),
        partitions: vec![0, 1, 2],
    }];
    let mut buf = BytesMut::new();
    encode_add_partitions_to_txn_request(&mut buf, 1, "tx", 9, 1, &topics).unwrap();
    let mut cur = &buf[..];
    let (tid, pid, epoch, got) = decode_add_partitions_to_txn_request(&mut cur, 1).unwrap();
    assert_eq!((tid.as_str(), pid, epoch), ("tx", 9, 1));
    assert_eq!(got, topics);
    assert!(cur.is_empty());

    buf.clear();
    encode_add_partitions_to_txn_response(&mut buf, 1, &topics, 0).unwrap();
    let mut cur = &buf[..];
    assert_eq!(
        decode_add_partitions_to_txn_response(&mut cur, 1).unwrap(),
        0
    );
    assert!(cur.is_empty());
}
#[test]
fn add_partitions_to_txn_response_throttle_time_ms_matches_java() {
    // Kafka 4.0.0 AddPartitionsToTxnResponse.json ThrottleTimeMs is versions 0+
    // (INT32 on spoken v0–v3; first field). KIP-219 only changes
    // shouldClientThrottle (v1+). Empty-ResultsByTopicV3AndBelow v0 == v1 == v2
    // (classic); v3 is flexible. There is no top-level ErrorCode on spoken
    // versions.
    let topics: Vec<AddPartitionsToTxnTopicResult> = vec![];
    for version in [0, 1, 2, 3] {
        let mut buf = BytesMut::new();
        encode_add_partitions_to_txn_topics_response_with_throttle(
            &mut buf, version, &topics, 3_600_000,
        )
        .unwrap();
        let mut cur = buf.as_ref();
        let (decoded, throttle) =
            decode_add_partitions_to_txn_topics_response(&mut cur, version).unwrap();
        assert_eq!(decoded, topics);
        assert_eq!(throttle, 3_600_000);
        assert!(
            cur.is_empty(),
            "AddPartitionsToTxn v{version} ThrottleTimeMs has unread bytes"
        );
    }

    let mut with = BytesMut::new();
    encode_add_partitions_to_txn_topics_response_with_throttle(&mut with, 0, &topics, 3_600_000)
        .unwrap();
    let mut zero = BytesMut::new();
    encode_add_partitions_to_txn_topics_response_with_throttle(&mut zero, 0, &topics, 0).unwrap();
    assert_ne!(
        &with[..],
        &zero[..],
        "v0 ThrottleTimeMs is not always the JSON default 0"
    );
    let mut conv = BytesMut::new();
    encode_add_partitions_to_txn_topics_response(&mut conv, 0, &topics).unwrap();
    assert_eq!(
        &conv[..],
        &zero[..],
        "encode_add_partitions_to_txn_topics_response still writes ThrottleTimeMs 0"
    );

    let mut v1_with = BytesMut::new();
    encode_add_partitions_to_txn_topics_response_with_throttle(&mut v1_with, 1, &topics, 3_600_000)
        .unwrap();
    let mut v2_with = BytesMut::new();
    encode_add_partitions_to_txn_topics_response_with_throttle(&mut v2_with, 2, &topics, 3_600_000)
        .unwrap();
    assert_eq!(
        &with[..],
        &v1_with[..],
        "empty-ResultsByTopicV3AndBelow ThrottleTimeMs bodies: v0 == v1"
    );
    assert_eq!(
        &v1_with[..],
        &v2_with[..],
        "empty-ResultsByTopicV3AndBelow ThrottleTimeMs bodies: v1 == v2"
    );
    let mut v3_with = BytesMut::new();
    encode_add_partitions_to_txn_topics_response_with_throttle(&mut v3_with, 3, &topics, 3_600_000)
        .unwrap();
    assert_ne!(
        &v2_with[..],
        &v3_with[..],
        "v3 adds compact arrays/strings plus tagged fields"
    );
}
#[test]
fn add_partitions_to_txn_v3_roundtrip_reads_every_byte() {
    let topics = vec![TxnPartitionsTopic {
        topic: "t".into(),
        partitions: vec![0, 1],
    }];
    let mut req = BytesMut::new();
    encode_add_partitions_to_txn_request(&mut req, 3, "tx", 9, 1, &topics).unwrap();
    let mut cur = &req[..];
    let (tid, pid, epoch, got) = decode_add_partitions_to_txn_request(&mut cur, 3).unwrap();
    assert_eq!((tid.as_str(), pid, epoch), ("tx", 9, 1));
    assert_eq!(got, topics);
    assert!(cur.is_empty(), "{} bytes left over", cur.len());

    let mut resp = BytesMut::new();
    encode_add_partitions_to_txn_response(&mut resp, 3, &topics, 0).unwrap();
    let mut cur = &resp[..];
    assert_eq!(
        decode_add_partitions_to_txn_response(&mut cur, 3).unwrap(),
        0
    );
    assert!(cur.is_empty(), "{} bytes left over", cur.len());
    req.clear();
    assert!(
        encode_add_partitions_to_txn_request(&mut req, 4, "tx", 9, 1, &topics).is_err(),
        "AddPartitionsToTxn v4+ (batched transactions) is not spoken"
    );
}
#[test]
fn add_partitions_to_txn_v3_request_matches_compact_layout() {
    // Compact "tx", pid 9, epoch 1, one topic "t" partition 0, tagged.
    const REQ: &[u8] = &[
        0x03, 0x74, 0x78, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x09, 0x00, 0x01, 0x02, 0x02,
        0x74, 0x02, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00,
    ];
    let topics = [TxnPartitionsTopic {
        topic: "t".into(),
        partitions: vec![0],
    }];
    let mut buf = BytesMut::new();
    encode_add_partitions_to_txn_request(&mut buf, 3, "tx", 9, 1, &topics).unwrap();
    assert_eq!(&buf[..], REQ);
}
#[test]
fn add_partitions_to_txn_v3_response_matches_compact_layout() {
    // Throttle 0, one topic "t" partition 0 error 0, tagged.
    const RESP: &[u8] = &[
        0x00, 0x00, 0x00, 0x00, 0x02, 0x02, 0x74, 0x02, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00,
        0x00, 0x00,
    ];
    let topics = [TxnPartitionsTopic {
        topic: "t".into(),
        partitions: vec![0],
    }];
    let mut buf = BytesMut::new();
    encode_add_partitions_to_txn_response(&mut buf, 3, &topics, 0).unwrap();
    assert_eq!(&buf[..], RESP);
}
#[test]
fn add_partitions_to_txn_get_error_response_copies_names_and_partitions() {
    let topics = [
        TxnPartitionsTopic {
            topic: "orders".into(),
            partitions: vec![0, 1],
        },
        TxnPartitionsTopic {
            topic: "payments".into(),
            partitions: vec![2],
        },
    ];
    let err =
        TxnPartitionsTopic::error_results(&topics, crate::error::CLUSTER_AUTHORIZATION_FAILED);
    assert_eq!(err.len(), 2);
    let orders = err.first().expect("orders");
    assert_eq!(orders.topic(), "orders");
    assert_eq!(
        orders.partitions(),
        [
            AddPartitionsToTxnPartitionResult::error(0, crate::error::CLUSTER_AUTHORIZATION_FAILED),
            AddPartitionsToTxnPartitionResult::error(1, crate::error::CLUSTER_AUTHORIZATION_FAILED),
        ]
    );
    let payments = err.get(1).expect("payments");
    assert_eq!(payments.topic(), "payments");
    assert_eq!(
        payments.partitions(),
        [AddPartitionsToTxnPartitionResult::error(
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
    for version in [0i16, 1, 2, 3] {
        let mut buf = BytesMut::new();
        encode_add_partitions_to_txn_topics_response(&mut buf, version, &err).unwrap();
        let mut cur = buf.as_ref();
        assert_eq!(
            decode_add_partitions_to_txn_topics_response(&mut cur, version)
                .unwrap()
                .0,
            err
        );
        assert!(
            !cur.has_remaining(),
            "AddPartitionsToTxn v{version} getErrorResponse {} bytes left over",
            cur.remaining()
        );
        assert_eq!(
            decode_add_partitions_to_txn_response(&mut buf.as_ref(), version).unwrap(),
            crate::error::CLUSTER_AUTHORIZATION_FAILED
        );
    }
    let empty = TxnPartitionsTopic::error_results(&[], crate::error::CLUSTER_AUTHORIZATION_FAILED);
    assert!(empty.is_empty());
    for version in [0i16, 1, 2, 3] {
        let mut buf = BytesMut::new();
        encode_add_partitions_to_txn_topics_response(&mut buf, version, &empty).unwrap();
        let mut cur = buf.as_ref();
        assert_eq!(
            decode_add_partitions_to_txn_topics_response(&mut cur, version)
                .unwrap()
                .0,
            empty
        );
        assert!(
            !cur.has_remaining(),
            "AddPartitionsToTxn v{version} empty getErrorResponse {} bytes left over",
            cur.remaining()
        );
        assert_eq!(
            decode_add_partitions_to_txn_response(&mut buf.as_ref(), version).unwrap(),
            0
        );
    }
}
#[test]
fn add_partitions_to_txn_partitions_matches_java() {
    // Java AddPartitionsToTxnRequest.getPartitions: each (topic,
    // partition) in request order. Duplicate pairs are kept
    // (ArrayList).
    assert!(AddPartitionsToTxnRequest::partitions(&[]).is_empty());
    let one = vec![TxnPartitionsTopic {
        topic: "t".into(),
        partitions: vec![0, 3],
    }];
    assert_eq!(
        AddPartitionsToTxnRequest::partitions(&one),
        vec![("t".into(), 0), ("t".into(), 3)]
    );
    let two = vec![
        TxnPartitionsTopic {
            topic: "a".into(),
            partitions: vec![0, 0],
        },
        TxnPartitionsTopic {
            topic: "b".into(),
            partitions: vec![1],
        },
    ];
    assert_eq!(
        AddPartitionsToTxnRequest::partitions(&two),
        vec![("a".into(), 0), ("a".into(), 0), ("b".into(), 1),]
    );
    let mut buf = BytesMut::new();
    encode_add_partitions_to_txn_request(&mut buf, 0, "tx", 9, 1, &two).unwrap();
    let mut cur = buf.as_ref();
    let decoded = decode_add_partitions_to_txn_request(&mut cur, 0).unwrap().3;
    assert_eq!(decoded, two);
    assert_eq!(
        AddPartitionsToTxnRequest::partitions(&decoded),
        AddPartitionsToTxnRequest::partitions(&two)
    );
    assert!(
        !cur.has_remaining(),
        "AddPartitionsToTxn v0 getPartitions {} bytes left over",
        cur.remaining()
    );
    buf.clear();
    encode_add_partitions_to_txn_request(&mut buf, 3, "tx", 9, 1, &two).unwrap();
    let mut cur = buf.as_ref();
    let decoded = decode_add_partitions_to_txn_request(&mut cur, 3).unwrap().3;
    assert_eq!(decoded, two);
    assert_eq!(
        AddPartitionsToTxnRequest::partitions(&decoded),
        AddPartitionsToTxnRequest::partitions(&two)
    );
    assert!(
        !cur.has_remaining(),
        "AddPartitionsToTxn v3 getPartitions {} bytes left over",
        cur.remaining()
    );
}
#[test]
fn add_partitions_to_txn_from_partitions_matches_java() {
    // Java AddPartitionsToTxnRequest.buildTxnTopicCollection:
    // HashMap.compute by topic name, then List.add. Empty list is
    // empty Topics. A later entry for the same name appends even
    // when another topic sits between. Duplicate partitions for
    // the same pair are kept (ArrayList of Partitions).
    assert!(
        AddPartitionsToTxnRequest::from_partitions(std::iter::empty::<(&str, i32)>()).is_empty()
    );
    let grouped = AddPartitionsToTxnRequest::from_partitions([("a", 0), ("b", 1), ("a", 2)]);
    assert_eq!(
        grouped,
        vec![
            TxnPartitionsTopic {
                topic: "a".into(),
                partitions: vec![0, 2],
            },
            TxnPartitionsTopic {
                topic: "b".into(),
                partitions: vec![1],
            },
        ]
    );
    let dup = AddPartitionsToTxnRequest::from_partitions([("t", 0), ("t", 0)]);
    assert_eq!(
        dup,
        vec![TxnPartitionsTopic {
            topic: "t".into(),
            partitions: vec![0, 0],
        }]
    );
    let mut buf = BytesMut::new();
    encode_add_partitions_to_txn_request(&mut buf, 0, "tx", 9, 1, &grouped).unwrap();
    let mut cur = buf.as_ref();
    let decoded = decode_add_partitions_to_txn_request(&mut cur, 0).unwrap().3;
    assert_eq!(decoded, grouped);
    assert!(
        !cur.has_remaining(),
        "AddPartitionsToTxn v0 from_partitions {} bytes left over",
        cur.remaining()
    );
    buf.clear();
    encode_add_partitions_to_txn_request(&mut buf, 3, "tx", 9, 1, &grouped).unwrap();
    let mut cur = buf.as_ref();
    let decoded = decode_add_partitions_to_txn_request(&mut cur, 3).unwrap().3;
    assert_eq!(decoded, grouped);
    assert!(
        !cur.has_remaining(),
        "AddPartitionsToTxn v3 from_partitions {} bytes left over",
        cur.remaining()
    );
}
#[test]
fn add_partitions_borrowed_topics_match_owned_topics() {
    let owned = [
        TxnPartitionsTopic {
            topic: "orders-topic-name-is-long".into(),
            partitions: vec![1, 0],
        },
        TxnPartitionsTopic {
            topic: "payments".into(),
            partitions: vec![0],
        },
    ];
    let borrowed = [
        BorrowedTxnTopic {
            topic: "orders-topic-name-is-long",
            partitions: vec![1, 0],
        },
        BorrowedTxnTopic {
            topic: "payments",
            partitions: vec![0],
        },
    ];
    for version in [0_i16, 3] {
        let mut expected = BytesMut::new();
        encode_add_partitions_to_txn_request(&mut expected, version, "tx", 9, 1, &owned).unwrap();
        let mut got = BytesMut::new();
        encode_add_partitions_to_txn_borrowed(&mut got, version, "tx", 9, 1, &borrowed).unwrap();
        assert_eq!(got.as_ref(), expected.as_ref(), "version {version}");
    }
}
#[test]
fn add_partitions_to_txn_request_for_client_matches_java() {
    // Java 4.0 AddPartitionsToTxnRequest.Builder.forClient: oldest allowed version
    // is ApiKeys.ADD_PARTITIONS_TO_TXN.oldestVersion (0); latest is
    // LAST_CLIENT_VERSION (3). Topics are buildTxnTopicCollection.
    assert_eq!(AddPartitionsToTxnRequest::LAST_CLIENT_VERSION, 3);
    let (oldest, latest) = AddPartitionsToTxnRequest::for_client();
    assert_eq!(oldest, 0);
    assert_eq!(latest, AddPartitionsToTxnRequest::LAST_CLIENT_VERSION);
    let topics = AddPartitionsToTxnRequest::from_partitions([("t", 0), ("t", 1)]);
    check_for_client(oldest, &topics);
    check_for_client(latest, &topics);
    check_for_client(oldest, &[]);
    check_for_client(latest, &[]);
}
fn check_for_client(version: i16, topics: &[TxnPartitionsTopic]) {
    let mut buf = BytesMut::new();
    encode_add_partitions_to_txn_request(&mut buf, version, "tx", 9, 1, topics).unwrap();
    let mut cur = buf.as_ref();
    let (.., decoded) = decode_add_partitions_to_txn_request(&mut cur, version).unwrap();
    assert_eq!(decoded, topics);
    let empty = if topics.is_empty() { "empty " } else { "" };
    assert!(
        !cur.has_remaining(),
        "AddPartitionsToTxn v{version} Builder.forClient {empty}{} bytes left over",
        cur.remaining()
    );
}
#[test]
fn add_partitions_to_txn_error_response_matches_named_results() {
    let topics = [
        TxnPartitionsTopic {
            topic: "orders-topic-name-is-long".into(),
            partitions: vec![0, 2],
        },
        TxnPartitionsTopic {
            topic: "t".into(),
            partitions: Vec::new(),
        },
    ];
    for version in 0..=3 {
        for throttle in [0_i32, 12] {
            let results = TxnPartitionsTopic::error_results(&topics, crate::error::NOT_COORDINATOR);
            let mut expected = BytesMut::new();
            encode_add_partitions_to_txn_topics_response_with_throttle(
                &mut expected,
                version,
                &results,
                throttle,
            )
            .unwrap();
            let mut got = BytesMut::new();
            AddPartitionsToTxnRequest::error_response(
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
        encode_add_partitions_to_txn_response(
            &mut convenience,
            version,
            &topics,
            crate::error::NOT_COORDINATOR,
        )
        .unwrap();
        let mut zero = BytesMut::new();
        encode_add_partitions_to_txn_topics_response(
            &mut zero,
            version,
            &TxnPartitionsTopic::error_results(&topics, crate::error::NOT_COORDINATOR),
        )
        .unwrap();
        assert_eq!(convenience.as_ref(), zero.as_ref(), "version {version}");
    }
    let mut empty = BytesMut::new();
    AddPartitionsToTxnRequest::error_response(&mut empty, 3, &[], 41, 1).unwrap();
    let mut expected_empty = BytesMut::new();
    encode_add_partitions_to_txn_topics_response_with_throttle(&mut expected_empty, 3, &[], 1)
        .unwrap();
    assert_eq!(empty.as_ref(), expected_empty.as_ref());
    assert!(
        AddPartitionsToTxnRequest::error_response(&mut BytesMut::new(), 4, &topics, 41, 0).is_err()
    );
}
#[test]
fn add_partitions_to_txn_request_error_response_matches_java() {
    // Java 4.0 AddPartitionsToTxnRequest.getErrorResponse: spoken versions write
    // ResultsByTopicV3AndBelow from request topics (errorResponseForTopics) and
    // ThrottleTimeMs from the argument. Convenience encode still writes
    // ThrottleTimeMs 0.
    let topics = AddPartitionsToTxnRequest::from_partitions([("t", 0), ("t", 1)]);
    check_add_partitions_to_txn_error_response(0, &topics, 16, 3_600_000);
    check_add_partitions_to_txn_error_response(0, &[], 0, 0);
    check_add_partitions_to_txn_error_response(2, &topics, 16, 3_600_000);
    check_add_partitions_to_txn_error_response(3, &topics, 16, 3_600_000);
    check_add_partitions_to_txn_error_response(3, &[], 0, 0);
    check_add_partitions_to_txn_error_response(0, &[], 16, 3_600_000);

    let mut expected = BytesMut::new();
    encode_add_partitions_to_txn_topics_response_with_throttle(
        &mut expected,
        0,
        &TxnPartitionsTopic::error_results(&topics, 16),
        3_600_000,
    )
    .unwrap();
    let mut got = BytesMut::new();
    AddPartitionsToTxnRequest::error_response(&mut got, 0, &topics, 16, 3_600_000).unwrap();
    assert_eq!(
        &got[..],
        &expected[..],
        "AddPartitionsToTxn v0 getErrorResponse must match with_throttle encode"
    );
    let mut conv = BytesMut::new();
    encode_add_partitions_to_txn_response(&mut conv, 0, &topics, 16).unwrap();
    assert_ne!(
        &got[..],
        &conv[..],
        "getErrorResponse writes ThrottleTimeMs from the argument, not convenience 0"
    );
}
fn check_add_partitions_to_txn_error_response(
    version: i16,
    topics: &[TxnPartitionsTopic],
    error_code: i16,
    throttle_time_ms: i32,
) {
    let mut buf = BytesMut::new();
    AddPartitionsToTxnRequest::error_response(
        &mut buf,
        version,
        topics,
        error_code,
        throttle_time_ms,
    )
    .unwrap();
    let mut cur = buf.as_ref();
    let (decoded, throttle) =
        decode_add_partitions_to_txn_topics_response(&mut cur, version).unwrap();
    assert_eq!(
        decoded,
        TxnPartitionsTopic::error_results(topics, error_code)
    );
    assert_eq!(throttle, throttle_time_ms);
    assert!(cur.is_empty(), "{} bytes left over", cur.len());
}
