use super::*;
use crate::protocol::records::{Compression, Record};

#[test]
fn produce_acks_keep_topic_bytes_and_match_decoded_partitions() {
    let parts = vec![
        ProducePartitionResponse::partition_response_with_offsets("orders", 0, 0, 10, 20, 1),
        ProducePartitionResponse::partition_response_with_offsets("orders", 1, 0, 11, 21, 1),
    ];
    for version in [3_i16, 9, 12] {
        let mut buf = BytesMut::new();
        encode_produce_response(&mut buf, version, &parts).unwrap();
        let encoded = buf.freeze();
        let mut raw = encoded.clone();
        let mut named = encoded.clone();
        let mut acks = Vec::new();
        let (_endpoints, throttle) =
            decode_produce_acks_into(&mut raw, version, &mut acks).unwrap();
        let (decoded, _, throttle_named) = decode_produce_response(&mut named, version).unwrap();
        assert_eq!(throttle, throttle_named);
        assert_eq!(acks.len(), decoded.len());
        for (ack, part) in acks.iter().zip(decoded.iter()) {
            assert_eq!(ack.topic.as_ref(), part.topic.as_bytes());
            assert_eq!(ack.partition, part.partition);
            assert_eq!(ack.error_code, part.error_code);
            assert_eq!(ack.base_offset, part.base_offset);
            assert_eq!(ack.log_append_time_ms, part.log_append_time_ms);
            assert_eq!(ack.current_leader_id, part.current_leader_id);
            assert_eq!(ack.current_leader_epoch, part.current_leader_epoch);
        }
        let mut reused = Vec::new();
        let mut first = encoded.clone();
        let (_endpoints, _throttle) =
            decode_produce_acks_into(&mut first, version, &mut reused).unwrap();
        let kept = reused.as_ptr();
        let mut second = encoded.clone();
        let (_endpoints, _throttle) =
            decode_produce_acks_into(&mut second, version, &mut reused).unwrap();
        assert_eq!(reused.as_ptr(), kept, "v{version} ack buffer");
        assert_eq!(reused.len(), decoded.len());
    }
}
#[test]
fn produce_response_keeps_one_topic_name_for_every_partition() {
    let topic = "orders-topic-name-is-long";
    let parts = vec![
        ProducePartitionResponse::partition_response(topic, 0, 0),
        ProducePartitionResponse::partition_response(topic, 3, 0),
    ];
    let mut buf = BytesMut::new();
    encode_produce_response(&mut buf, 9, &parts).unwrap();
    let mut encoded = buf.freeze();
    let (decoded, _, _) = decode_produce_response(&mut encoded, 9).unwrap();
    assert_eq!(decoded.len(), 2);
    assert_eq!(decoded.first().map(|part| part.topic.as_str()), Some(topic));
    assert_eq!(decoded.get(1).map(|part| part.topic.as_str()), Some(topic));
    assert_eq!(decoded.first().map(|part| part.partition), Some(0));
    assert_eq!(decoded.get(1).map(|part| part.partition), Some(3));
}
#[test]
fn a_produce_ack_sizes_every_partition_once() {
    let parts: Vec<_> = (0..5)
        .map(|partition| {
            ProducePartitionResponse::partition_response_with_offsets(
                "orders", partition, 0, 10, 20, 1,
            )
        })
        .collect();
    let mut buf = BytesMut::new();
    encode_produce_response(&mut buf, 9, &parts).unwrap();
    let encoded = buf.freeze();
    let mut raw = encoded.clone();
    let mut acks = Vec::new();
    let (_endpoints, _throttle) = decode_produce_acks_into(&mut raw, 9, &mut acks).unwrap();
    assert_eq!(acks.len(), 5);
    let capacity = acks.capacity();
    assert!(capacity >= 5);
    let mut again = encoded.clone();
    let (_endpoints, _throttle) = decode_produce_acks_into(&mut again, 9, &mut acks).unwrap();
    assert_eq!(acks.capacity(), capacity);
    assert_eq!(acks.len(), 5);
    let mut named = encoded;
    let (decoded, _, _) = decode_produce_response(&mut named, 9).unwrap();
    assert_eq!(decoded.len(), 5);
    assert!(decoded.capacity() >= 5);
}
#[test]
fn produce_transaction_v2_version_cap_matches_java() {
    assert_eq!(
        ProduceRequest::LAST_STABLE_VERSION_BEFORE_TRANSACTION_V2,
        11
    );
    assert!(!ProduceRequest::is_transaction_v2_requested(11));
    assert!(ProduceRequest::is_transaction_v2_requested(12));
    assert!(!ProduceRequest::is_transaction_v2_requested(10));
    assert!(!ProduceResponse::should_client_throttle(5));
    assert!(ProduceResponse::should_client_throttle(6));
    assert!(ProduceResponse::error_counts(&[]).is_empty());
    let counts = ProduceResponse::error_counts(&[
        ProducePartitionResponse::partition_response("t", 0, 0),
        ProducePartitionResponse::partition_response("t", 1, crate::error::NOT_LEADER_OR_FOLLOWER),
        ProducePartitionResponse::partition_response("t", 2, 0),
        ProducePartitionResponse::partition_response(
            "u",
            0,
            crate::error::UNKNOWN_TOPIC_OR_PARTITION,
        ),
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
fn has_transactional_records_matches_java_request_utils() {
    let rec = Record {
        offset: 0,
        timestamp: 1,
        key: None,
        value: Some(Bytes::from_static(b"x")),
        headers: vec![],
    };
    let plain = RecordBatch::from_records(vec![rec.clone()]);
    let tx = RecordBatch::from_records(vec![rec]).with_transactional(true);
    assert!(!ProduceRequest::has_transactional_records(
        std::iter::empty::<&[RecordBatch]>()
    ));
    assert!(!ProduceRequest::has_transactional_records([&[][..]]));
    assert!(!ProduceRequest::has_transactional_records([
        std::slice::from_ref(&plain)
    ]));
    assert!(ProduceRequest::has_transactional_records([
        std::slice::from_ref(&tx)
    ]));
    let later_tx = [plain.clone(), tx.clone()];
    assert!(
        !ProduceRequest::has_transactional_records([&later_tx[..]]),
        "Java inspects only the first batch of each partition"
    );
    let first_tx = [tx.clone(), plain.clone()];
    assert!(ProduceRequest::has_transactional_records([&first_tx[..]]));
    assert!(ProduceRequest::has_transactional_records([
        &[][..],
        std::slice::from_ref(&tx)
    ]));
}
#[test]
fn produce_request_validate_records_matches_java() {
    // Java 4.0 ProduceRequest.validateRecords: empty or more than one batch, or
    // magic other than v2, is InvalidRecordException; version below 7 with ZSTD is
    // UnsupportedCompressionTypeException.
    let rec = Record {
        offset: 0,
        timestamp: 1,
        key: None,
        value: Some(Bytes::from_static(b"x")),
        headers: vec![],
    };
    let none = RecordBatch::from_records(vec![rec.clone()]);
    let gzip = none.clone().with_compression(Compression::Gzip);
    let snappy = none.clone().with_compression(Compression::Snappy);
    let lz4 = none.clone().with_compression(Compression::Lz4);
    let mut zstd = none.clone();
    zstd.attributes = (zstd.attributes & !0x07) | 4;
    let two = [none.clone(), gzip.clone()];
    let two_zstd = [zstd.clone(), zstd.clone()];
    for version in 3..=12_i16 {
        let empty = ProduceRequest::validate_records(version, &[]).unwrap_err();
        assert!(
            matches!(empty, Error::Protocol(_)),
            "empty batches is Java InvalidRecordException, got {empty}"
        );
        assert!(
            empty
                .to_string()
                .contains("must have at least one record batch per partition"),
            "got {empty}"
        );
        let many = ProduceRequest::validate_records(version, &two).unwrap_err();
        assert!(
            matches!(many, Error::Protocol(_)),
            "two batches is Java InvalidRecordException, got {many}"
        );
        assert!(
            many.to_string()
                .contains("exactly one record batch per partition"),
            "got {many}"
        );
        ProduceRequest::validate_records(version, std::slice::from_ref(&none)).unwrap();
        ProduceRequest::validate_records(version, std::slice::from_ref(&gzip)).unwrap();
        ProduceRequest::validate_records(version, std::slice::from_ref(&snappy)).unwrap();
        ProduceRequest::validate_records(version, std::slice::from_ref(&lz4)).unwrap();
        assert_eq!(none.magic(), RecordBatch::MAGIC_VALUE_V2);
        if version < 7 {
            let zstd_err =
                ProduceRequest::validate_records(version, std::slice::from_ref(&zstd)).unwrap_err();
            assert!(
                matches!(zstd_err, Error::Unsupported(_)),
                "zstd below v7 is Java UnsupportedCompressionTypeException, got {zstd_err}"
            );
            assert!(
                zstd_err
                    .to_string()
                    .contains("are not allowed to use ZStandard compression"),
                "got {zstd_err}"
            );
            let zstd_first = ProduceRequest::validate_records(version, &two_zstd).unwrap_err();
            assert!(
                matches!(zstd_first, Error::Unsupported(_)),
                "zstd is checked before the exactly-one-batch rule, got {zstd_first}"
            );
        } else {
            ProduceRequest::validate_records(version, std::slice::from_ref(&zstd)).unwrap();
        }
    }
    check_empty_produce_validate_records(3, &none);
    check_empty_produce_validate_records(9, &none);
    check_empty_produce_validate_records(3, &gzip);
    check_empty_produce_validate_records(9, &gzip);
}
fn check_empty_produce_validate_records(version: i16, batch: &RecordBatch) {
    ProduceRequest::validate_records(version, std::slice::from_ref(batch)).unwrap();
    let topics = [ProduceTopicData {
        topic: "t".into(),
        partitions: vec![ProducePartitionData {
            index: 0,
            records: batch.clone(),
        }],
    }];
    let mut buf = BytesMut::new();
    encode_produce_request(&mut buf, version, None, 1, 0, &topics).unwrap();
    let mut cur = buf.as_ref();
    let (.., decoded_topics) = decode_produce_request(&mut cur, version).unwrap();
    assert!(cur.is_empty(), "{} bytes left over", cur.len());
    assert_eq!(
        decoded_topics.len(),
        1,
        "v{version} validateRecords encode kept one topic"
    );
    buf.clear();
    encode_produce_request(&mut buf, version, None, 1, 0, &[]).unwrap();
    let mut cur = buf.as_ref();
    let (.., decoded_empty) = decode_produce_request(&mut cur, version).unwrap();
    assert!(cur.is_empty(), "{} bytes left over", cur.len());
    assert!(decoded_empty.is_empty());
}
#[test]
fn produce_request_build_matches_java() {
    // Java 4.0 ProduceRequest.Builder.build: validateRecords each partition. Empty
    // Topics is success. Encode still rejects zstd as an unspoken codec.
    let rec = Record {
        offset: 0,
        timestamp: 1,
        key: None,
        value: Some(Bytes::from_static(b"x")),
        headers: vec![],
    };
    let none = RecordBatch::from_records(vec![rec]);
    let mut zstd = none.clone();
    zstd.attributes = (zstd.attributes & !0x07) | 4;
    let ok = [ProduceTopicData {
        topic: "t".into(),
        partitions: vec![
            ProducePartitionData {
                index: 0,
                records: none.clone(),
            },
            ProducePartitionData {
                index: 1,
                records: none.clone().with_compression(Compression::Gzip),
            },
        ],
    }];
    let zstd_topics = [ProduceTopicData {
        topic: "t".into(),
        partitions: vec![ProducePartitionData {
            index: 0,
            records: zstd,
        }],
    }];
    for version in 3..=12_i16 {
        ProduceRequest::build(version, &[]).unwrap();
        ProduceRequest::build(version, &ok).unwrap();
        if version < 7 {
            let zstd_err = ProduceRequest::build(version, &zstd_topics).unwrap_err();
            assert!(
                matches!(zstd_err, Error::Unsupported(_)),
                "zstd below v7 is Java UnsupportedCompressionTypeException, got {zstd_err}"
            );
            assert!(
                zstd_err
                    .to_string()
                    .contains("are not allowed to use ZStandard compression"),
                "got {zstd_err}"
            );
        } else {
            ProduceRequest::build(version, &zstd_topics).unwrap();
        }
    }
    check_empty_produce_build(3, &ok);
    check_empty_produce_build(9, &ok);
    check_empty_produce_build(3, &[]);
    check_empty_produce_build(9, &[]);
}
fn check_empty_produce_build(version: i16, topics: &[ProduceTopicData]) {
    ProduceRequest::build(version, topics).unwrap();
    let mut buf = BytesMut::new();
    encode_produce_request(&mut buf, version, None, 1, 0, topics).unwrap();
    let mut cur = buf.as_ref();
    let (.., decoded) = decode_produce_request(&mut cur, version).unwrap();
    assert!(cur.is_empty(), "{} bytes left over", cur.len());
    assert_eq!(decoded.len(), topics.len());
}
#[test]
fn produce_request_builder_matches_java() {
    // Java 4.1.2/4.2.1/4.3.1 ProduceRequest.builder: oldest is
    // ApiKeys.PRODUCE.oldestVersion() (3 on Kafka 4.0); latest is
    // LAST_STABLE_VERSION_BEFORE_TRANSACTION_V2 when useTransactionV1Version,
    // otherwise ApiKeys.PRODUCE.latestVersion() (13). The one-argument
    // builder(data) is this helper with false.
    let (oldest, latest) = ProduceRequest::builder(false);
    assert_eq!(oldest, 3);
    assert_eq!(latest, 13);
    assert_eq!(
        ProduceRequest::builder(true),
        (3, ProduceRequest::LAST_STABLE_VERSION_BEFORE_TRANSACTION_V2)
    );
    assert_eq!(ProduceRequest::builder(true), (3, 11));
    assert!(!ProduceRequest::is_transaction_v2_requested(
        ProduceRequest::builder(true).1
    ));
    assert!(ProduceRequest::is_transaction_v2_requested(latest));
    let rec = Record {
        offset: 0,
        timestamp: 1,
        key: None,
        value: Some(Bytes::from_static(b"x")),
        headers: vec![],
    };
    let topics = [ProduceTopicData {
        topic: "t".into(),
        partitions: vec![ProducePartitionData {
            index: 0,
            records: RecordBatch::from_records(vec![rec]),
        }],
    }];
    check_empty_produce_builder(oldest, &topics);
    check_empty_produce_builder(oldest, &[]);
    check_empty_produce_builder(11, &topics);
    check_empty_produce_builder(11, &[]);
    check_empty_produce_builder(latest, &topics);
    check_empty_produce_builder(latest, &[]);
}
fn check_empty_produce_builder(version: i16, topics: &[ProduceTopicData]) {
    let mut buf = BytesMut::new();
    let identities: Vec<_> = topics
        .iter()
        .enumerate()
        .map(|(index, topic)| {
            (
                topic.topic.clone(),
                u128::try_from(index + 1).unwrap().to_be_bytes(),
            )
        })
        .collect();
    if version == 13 {
        encode_produce_request_with_topic_ids(&mut buf, None, 1, 0, topics, &identities).unwrap();
    } else {
        encode_produce_request(&mut buf, version, None, 1, 0, topics).unwrap();
    }
    let mut cur = buf.as_ref();
    let decoded = if version == 13 {
        let (.., topics, ids) = decode_produce_request_with_topic_ids(&mut cur).unwrap();
        assert_eq!(
            ids,
            identities.iter().map(|(_, id)| *id).collect::<Vec<_>>()
        );
        topics
    } else {
        decode_produce_request(&mut cur, version).unwrap().3
    };
    assert!(cur.is_empty(), "{} bytes left over", cur.len());
    assert_eq!(decoded.len(), topics.len());
}
#[test]
fn produce_partition_sizes_matches_java() {
    // Java ProduceRequest.partitionSizes: HashMap.compute sums
    // records.sizeInBytes for the same (topic, partition). Empty
    // Topics is empty. Duplicate pairs add (Java int wrap).
    assert!(ProduceRequest::partition_sizes(&[]).unwrap().is_empty());
    let rec = Record {
        offset: 0,
        timestamp: 1,
        key: None,
        value: Some(Bytes::from_static(b"x")),
        headers: vec![],
    };
    let batch = RecordBatch::from_records(vec![rec]);
    let one_size = batch.size_in_bytes().unwrap();
    let one = [ProduceTopicData {
        topic: "t".into(),
        partitions: vec![
            ProducePartitionData {
                index: 0,
                records: batch.clone(),
            },
            ProducePartitionData {
                index: 3,
                records: batch.clone(),
            },
        ],
    }];
    assert_eq!(
        ProduceRequest::partition_sizes(&one).unwrap(),
        HashMap::from([(("t".into(), 0), one_size), (("t".into(), 3), one_size)])
    );
    let dup = [
        ProduceTopicData {
            topic: "a".into(),
            partitions: vec![ProducePartitionData {
                index: 0,
                records: batch.clone(),
            }],
        },
        ProduceTopicData {
            topic: "a".into(),
            partitions: vec![
                ProducePartitionData {
                    index: 0,
                    records: batch.clone(),
                },
                ProducePartitionData {
                    index: 1,
                    records: batch.clone(),
                },
            ],
        },
    ];
    assert_eq!(
        ProduceRequest::partition_sizes(&dup).unwrap(),
        HashMap::from([
            (("a".into(), 0), one_size.wrapping_add(one_size)),
            (("a".into(), 1), one_size),
        ])
    );
    let mut buf = BytesMut::new();
    encode_produce_request(&mut buf, 3, None, 1, 1000, &dup).unwrap();
    let mut cur = buf.as_ref();
    let decoded = decode_produce_request(&mut cur, 3).unwrap().3;
    assert!(cur.is_empty(), "{} bytes left over", cur.len());
    assert_eq!(
        ProduceRequest::partition_sizes(&decoded).unwrap(),
        ProduceRequest::partition_sizes(&dup).unwrap()
    );
    buf.clear();
    encode_produce_request(&mut buf, 9, None, 1, 1000, &dup).unwrap();
    let mut cur = buf.as_ref();
    let decoded = decode_produce_request(&mut cur, 9).unwrap().3;
    assert!(cur.is_empty(), "{} bytes left over", cur.len());
    assert_eq!(
        ProduceRequest::partition_sizes(&decoded).unwrap(),
        ProduceRequest::partition_sizes(&dup).unwrap()
    );
}
#[test]
fn produce_response_groups_interleaved_partitions_by_first_topic() {
    let parts = [
        ProducePartitionResponse::partition_response("orders", 1, 0),
        ProducePartitionResponse::partition_response("payments", 0, 0),
        ProducePartitionResponse::partition_response("orders", 0, 0),
    ];
    let (order, slots) = produce_response_groups(&parts);
    assert_eq!(order.first().copied(), Some("orders"));
    assert_eq!(order.get(1).copied(), Some("payments"));
    assert_eq!(slots.get("orders").map(Vec::as_slice), Some(&[0, 2][..]));
    assert_eq!(slots.get("payments").map(Vec::as_slice), Some(&[1][..]));
    let mut buf = BytesMut::new();
    encode_produce_response(&mut buf, 3, &parts).unwrap();
    let decoded = decode_produce_response(&mut buf.freeze(), 3)
        .ok()
        .map(|(parts, _, _)| parts);
    assert_eq!(
        decoded.as_ref().map(|parts| parts
            .iter()
            .map(|part| (part.topic.as_str(), part.partition))
            .collect::<Vec<_>>()),
        Some(vec![("orders", 1), ("orders", 0), ("payments", 0)])
    );
}
#[test]
fn produce_response_to_data_matches_java() {
    // Java ProduceResponse.toData: find(topic) first-wins, then
    // partitionResponses().add. Intervening topics still merge.
    // ArrayList keeps duplicate partitions.
    assert!(ProduceResponse::to_data(&[]).is_empty());
    let a0 = ProducePartitionResponse::partition_response("a", 0, 0);
    let b0 = ProducePartitionResponse::partition_response("b", 0, crate::error::CORRUPT_MESSAGE);
    let a1 = ProducePartitionResponse::partition_response(
        "a",
        1,
        crate::error::UNKNOWN_TOPIC_OR_PARTITION,
    );
    let a0_dup = ProducePartitionResponse::partition_response("a", 0, 0);
    let grouped = ProduceResponse::to_data(&[a0.clone(), b0.clone(), a1.clone(), a0_dup.clone()]);
    assert_eq!(grouped.len(), 2);
    assert_eq!(grouped[0].0, "a");
    assert_eq!(grouped[0].1, vec![a0.clone(), a1.clone(), a0_dup.clone()]);
    assert_eq!(grouped[1].0, "b");
    assert_eq!(grouped[1].1, vec![b0.clone()]);

    let parts = [a0.clone(), b0.clone(), a1.clone(), a0_dup.clone()];
    for version in [3_i16, 9] {
        let grouped = ProduceResponse::to_data(&parts);
        assert_eq!(grouped.len(), 2);
        let mut buf = BytesMut::new();
        encode_produce_response(&mut buf, version, &parts).unwrap();
        let mut cur = buf.as_ref();
        let (decoded, endpoints, ..) = decode_produce_response(&mut cur, version).unwrap();
        assert!(endpoints.is_empty());
        assert_eq!(ProduceResponse::to_data(&decoded).len(), 2);
        assert!(cur.is_empty(), "{} bytes left over", cur.len());
    }
    for version in [3_i16, 9] {
        assert!(ProduceResponse::to_data(&[]).is_empty());
        let mut buf = BytesMut::new();
        encode_produce_response(&mut buf, version, &[]).unwrap();
        let mut cur = buf.as_ref();
        let (decoded, endpoints, ..) = decode_produce_response(&mut cur, version).unwrap();
        assert!(decoded.is_empty());
        assert!(endpoints.is_empty());
        assert!(cur.is_empty(), "{} bytes left over", cur.len());
    }
}
#[test]
fn produce_response_throttle_time_ms_matches_java() {
    // Kafka 4.0.0 ProduceResponse.json ThrottleTimeMs is versions 1+ (INT32 after
    // Responses; ignorable). Crate speaks 3–12 so the field is on the wire for
    // every spoken version. Empty-Responses v3 == v4 == v5 == v6 == v7 == v8
    // (classic; LogAppendTimeMs / LogStartOffset / RecordErrors are on
    // partitions); v9 == v10 == v11 == v12 (compact; NodeEndpoints tagged field 0
    // is omitted when empty). There is no top-level ErrorCode.
    let parts: Vec<ProducePartitionResponse> = vec![];
    for version in 3..=12 {
        let mut buf = BytesMut::new();
        encode_produce_response_with_throttle(&mut buf, version, &parts, 3_600_000).unwrap();
        let mut cur = buf.as_ref();
        let (decoded, endpoints, throttle) = decode_produce_response(&mut cur, version).unwrap();
        assert_eq!(decoded, parts);
        assert!(endpoints.is_empty());
        assert_eq!(throttle, 3_600_000);
        assert!(
            cur.is_empty(),
            "Produce v{version} ThrottleTimeMs has unread bytes"
        );
    }

    let mut with = BytesMut::new();
    encode_produce_response_with_throttle(&mut with, 3, &parts, 3_600_000).unwrap();
    let mut zero = BytesMut::new();
    encode_produce_response_with_throttle(&mut zero, 3, &parts, 0).unwrap();
    assert_ne!(
        &with[..],
        &zero[..],
        "v3 ThrottleTimeMs is not always the JSON default 0"
    );
    let mut conv = BytesMut::new();
    encode_produce_response(&mut conv, 3, &parts).unwrap();
    assert_eq!(
        &conv[..],
        &zero[..],
        "encode_produce_response still writes ThrottleTimeMs 0"
    );
    assert_eq!(
        &with[..4],
        &[0, 0, 0, 0],
        "empty-Responses ThrottleTimeMs comes after the topic array"
    );

    let mut v8_with = BytesMut::new();
    encode_produce_response_with_throttle(&mut v8_with, 8, &parts, 3_600_000).unwrap();
    for version in 4..=8 {
        let mut buf = BytesMut::new();
        encode_produce_response_with_throttle(&mut buf, version, &parts, 3_600_000).unwrap();
        assert_eq!(
            &with[..],
            &buf[..],
            "empty-Responses ThrottleTimeMs bodies: v3 == v{version}"
        );
    }
    let mut v9_with = BytesMut::new();
    encode_produce_response_with_throttle(&mut v9_with, 9, &parts, 3_600_000).unwrap();
    assert_ne!(
        &v8_with[..],
        &v9_with[..],
        "v9 adds compact tagged fields after ThrottleTimeMs"
    );
    for version in 10..=12 {
        let mut buf = BytesMut::new();
        encode_produce_response_with_throttle(&mut buf, version, &parts, 3_600_000).unwrap();
        assert_eq!(
            &v9_with[..],
            &buf[..],
            "empty-Responses ThrottleTimeMs bodies: v9 == v{version}"
        );
    }
}
#[test]
fn produce_error_response_matches_java() {
    // Java ProduceRequest.getErrorResponse: acks 0 is null;
    // otherwise partitionSizes keys (unique TP) through
    // PartitionResponse(Errors).
    let rec = Record {
        offset: 0,
        timestamp: 1,
        key: None,
        value: Some(Bytes::from_static(b"x")),
        headers: vec![],
    };
    let batch = RecordBatch::from_records(vec![rec]);
    let dup = [
        ProduceTopicData {
            topic: "a".into(),
            partitions: vec![ProducePartitionData {
                index: 0,
                records: batch.clone(),
            }],
        },
        ProduceTopicData {
            topic: "a".into(),
            partitions: vec![
                ProducePartitionData {
                    index: 0,
                    records: batch.clone(),
                },
                ProducePartitionData {
                    index: 1,
                    records: batch,
                },
            ],
        },
    ];
    assert!(
        ProduceRequest::error_response(0, &dup, crate::error::CORRUPT_MESSAGE).is_none(),
        "acks 0 is Java null"
    );
    assert!(ProduceRequest::error_response(0, &[], 0).is_none());
    let empty = ProduceRequest::error_response(1, &[], crate::error::CORRUPT_MESSAGE)
        .expect("acks 1 empty is empty Topics");
    assert!(empty.is_empty());
    let parts = ProduceRequest::error_response(1, &dup, crate::error::UNKNOWN_TOPIC_OR_PARTITION)
        .expect("acks 1");
    assert_eq!(
        parts,
        vec![
            ProducePartitionResponse::partition_response(
                "a",
                0,
                crate::error::UNKNOWN_TOPIC_OR_PARTITION,
            ),
            ProducePartitionResponse::partition_response(
                "a",
                1,
                crate::error::UNKNOWN_TOPIC_OR_PARTITION,
            ),
        ]
    );
    assert_eq!(
        parts.len(),
        2,
        "duplicate (topic, partition) is one partitionSizes key"
    );
    let per_request: Vec<_> = dup.iter().flat_map(|t| t.error_result(0)).collect();
    assert_eq!(per_request.len(), 3, "error_result keeps every partition");
    check_empty_produce_error_response(3, &parts, &empty);
    check_empty_produce_error_response(9, &parts, &empty);
}
#[test]
fn produce_request_error_counts_matches_java() {
    // Java ProduceRequest.errorCounts(Throwable): singleton map of
    // Errors.forException to partitionSizes().size() (unique TP keys).
    // Empty Topics is {error: 0}, not empty. acks is not consulted
    // (unlike getErrorResponse).
    let rec = Record {
        offset: 0,
        timestamp: 1,
        key: None,
        value: Some(Bytes::from_static(b"x")),
        headers: vec![],
    };
    let batch = RecordBatch::from_records(vec![rec]);
    let dup = [
        ProduceTopicData {
            topic: "a".into(),
            partitions: vec![ProducePartitionData {
                index: 0,
                records: batch.clone(),
            }],
        },
        ProduceTopicData {
            topic: "a".into(),
            partitions: vec![
                ProducePartitionData {
                    index: 0,
                    records: batch.clone(),
                },
                ProducePartitionData {
                    index: 1,
                    records: batch,
                },
            ],
        },
    ];
    assert_eq!(
        ProduceRequest::error_counts(&[], crate::error::CORRUPT_MESSAGE),
        HashMap::from([(crate::error::CORRUPT_MESSAGE, 0)]),
        "empty Topics is a singleton 0, not an empty map"
    );
    assert_eq!(
        ProduceRequest::error_counts(&dup, crate::error::UNKNOWN_TOPIC_OR_PARTITION),
        HashMap::from([(crate::error::UNKNOWN_TOPIC_OR_PARTITION, 2)]),
        "duplicate (topic, partition) is one partitionSizes key"
    );
    assert_eq!(
        ProduceRequest::error_counts(&dup, crate::error::CORRUPT_MESSAGE)
            .get(&crate::error::CORRUPT_MESSAGE)
            .copied(),
        Some(2),
        "acks is not consulted; getErrorResponse would be None for acks 0"
    );
    assert_eq!(
        ProduceRequest::error_counts(&dup, 0),
        HashMap::from([(0, 2)]),
        "NONE is still a map key"
    );
    assert!(
        ProduceResponse::error_counts(&[]).is_empty(),
        "response errorCounts on empty is empty, unlike request errorCounts"
    );

    let mut buf = BytesMut::new();
    encode_produce_request(&mut buf, 3, None, 0, 1000, &dup).unwrap();
    let mut cur = buf.as_ref();
    let decoded = decode_produce_request(&mut cur, 3).unwrap().3;
    assert!(cur.is_empty(), "{} bytes left over", cur.len());
    assert_eq!(
        ProduceRequest::error_counts(&decoded, crate::error::CORRUPT_MESSAGE),
        ProduceRequest::error_counts(&dup, crate::error::CORRUPT_MESSAGE)
    );
    buf.clear();
    encode_produce_request(&mut buf, 9, None, 0, 1000, &dup).unwrap();
    let mut cur = buf.as_ref();
    let decoded = decode_produce_request(&mut cur, 9).unwrap().3;
    assert!(cur.is_empty(), "{} bytes left over", cur.len());
    assert_eq!(
        ProduceRequest::error_counts(&decoded, crate::error::CORRUPT_MESSAGE),
        ProduceRequest::error_counts(&dup, crate::error::CORRUPT_MESSAGE)
    );
    buf.clear();
    encode_produce_request(&mut buf, 3, None, 1, 1000, &[]).unwrap();
    let mut cur = buf.as_ref();
    let decoded = decode_produce_request(&mut cur, 3).unwrap().3;
    assert!(cur.is_empty(), "{} bytes left over", cur.len());
    assert_eq!(
        ProduceRequest::error_counts(&decoded, crate::error::CORRUPT_MESSAGE),
        HashMap::from([(crate::error::CORRUPT_MESSAGE, 0)])
    );
}
fn check_empty_produce_error_response(
    version: i16,
    parts: &[ProducePartitionResponse],
    empty: &[ProducePartitionResponse],
) {
    let mut buf = BytesMut::new();
    encode_produce_response(&mut buf, version, parts).unwrap();
    let mut cur = buf.as_ref();
    let (decoded, endpoints, ..) = decode_produce_response(&mut cur, version).unwrap();
    assert!(endpoints.is_empty());
    assert_eq!(decoded, parts);
    assert!(cur.is_empty(), "{} bytes left over", cur.len());
    buf.clear();
    encode_produce_response(&mut buf, version, empty).unwrap();
    let mut cur = buf.as_ref();
    let (decoded, endpoints, ..) = decode_produce_response(&mut cur, version).unwrap();
    assert!(endpoints.is_empty());
    assert_eq!(decoded, empty);
    assert!(cur.is_empty(), "{} bytes left over", cur.len());
}
#[test]
fn produce_partition_response_matches_java() {
    assert_eq!(ProducePartitionResponse::INVALID_OFFSET, -1);
    assert_eq!(RecordBatch::NO_TIMESTAMP, -1);
    assert_eq!(MetadataResponse::NO_LEADER_ID, -1);
    assert_eq!(RecordBatch::NO_PARTITION_LEADER_EPOCH, -1);
    let none = ProducePartitionResponse::partition_response("t", 0, 0);
    assert_eq!(none.topic, "t");
    assert_eq!(none.partition, 0);
    assert_eq!(none.error_code, 0);
    assert_eq!(none.base_offset, ProducePartitionResponse::INVALID_OFFSET);
    assert_eq!(none.log_append_time_ms, RecordBatch::NO_TIMESTAMP);
    assert_eq!(
        none.log_start_offset,
        ProducePartitionResponse::INVALID_OFFSET
    );
    assert_eq!(none.current_leader_id, MetadataResponse::NO_LEADER_ID);
    assert_eq!(
        none.current_leader_epoch,
        RecordBatch::NO_PARTITION_LEADER_EPOCH
    );
    assert!(none.record_errors.is_empty());
    assert!(none.error_message.is_none());
    let unknown = ProducePartitionResponse::partition_response(
        "missing",
        3,
        crate::error::UNKNOWN_TOPIC_OR_PARTITION,
    );
    assert_eq!(unknown.topic, "missing");
    assert_eq!(unknown.partition, 3);
    assert_eq!(unknown.error_code, crate::error::UNKNOWN_TOPIC_OR_PARTITION);
    assert_eq!(
        unknown.base_offset,
        ProducePartitionResponse::INVALID_OFFSET
    );
    assert_eq!(unknown.log_append_time_ms, RecordBatch::NO_TIMESTAMP);
    assert_eq!(
        unknown.log_start_offset,
        ProducePartitionResponse::INVALID_OFFSET
    );
    let topic = ProduceTopicData {
        topic: "t".into(),
        partitions: vec![
            ProducePartitionData {
                index: 0,
                records: RecordBatch::from_records(vec![]),
            },
            ProducePartitionData {
                index: 3,
                records: RecordBatch::from_records(vec![]),
            },
        ],
    };
    let result = topic.error_result(crate::error::UNKNOWN_TOPIC_OR_PARTITION);
    assert_eq!(
        result,
        vec![
            ProducePartitionResponse::partition_response(
                "t",
                0,
                crate::error::UNKNOWN_TOPIC_OR_PARTITION,
            ),
            ProducePartitionResponse::partition_response(
                "t",
                3,
                crate::error::UNKNOWN_TOPIC_OR_PARTITION,
            ),
        ]
    );
    let mut buf = BytesMut::new();
    encode_produce_response(&mut buf, 8, &result).unwrap();
    let mut cur = buf.as_ref();
    let (decoded, endpoints, ..) = decode_produce_response(&mut cur, 8).unwrap();
    assert!(endpoints.is_empty());
    assert_eq!(decoded, result);
    assert!(cur.is_empty(), "{} bytes left over", cur.len());
}
#[test]
fn produce_partition_response_with_offsets_matches_java() {
    // Java 4.0 ProduceResponse.PartitionResponse(Errors, long, long, long):
    // baseOffset / logAppendTime / logStartOffset from the arguments; recordErrors
    // empty; errorMessage null; lastOffset stays INVALID_OFFSET (not a
    // ProduceResponse field).
    assert_eq!(
        ProducePartitionResponse::partition_response("t", 0, 0),
        ProducePartitionResponse::partition_response_with_offsets(
            "t",
            0,
            0,
            ProducePartitionResponse::INVALID_OFFSET,
            RecordBatch::NO_TIMESTAMP,
            ProducePartitionResponse::INVALID_OFFSET,
        )
    );
    let with = ProducePartitionResponse::partition_response_with_offsets(
        "t",
        1,
        crate::error::UNKNOWN_TOPIC_OR_PARTITION,
        7,
        99,
        3,
    );
    assert_eq!(with.topic, "t");
    assert_eq!(with.partition, 1);
    assert_eq!(with.error_code, crate::error::UNKNOWN_TOPIC_OR_PARTITION);
    assert_eq!(with.base_offset, 7);
    assert_eq!(with.log_append_time_ms, 99);
    assert_eq!(with.log_start_offset, 3);
    assert_eq!(with.current_leader_id, MetadataResponse::NO_LEADER_ID);
    assert_eq!(
        with.current_leader_epoch,
        RecordBatch::NO_PARTITION_LEADER_EPOCH
    );
    assert!(with.record_errors.is_empty());
    assert!(with.error_message.is_none());
    check_produce_partition_response_with_offsets(3, std::slice::from_ref(&with));
    check_produce_partition_response_with_offsets(3, &[]);
    check_produce_partition_response_with_offsets(5, std::slice::from_ref(&with));
    check_produce_partition_response_with_offsets(5, &[]);
    check_produce_partition_response_with_offsets(8, std::slice::from_ref(&with));
    check_produce_partition_response_with_offsets(8, &[]);
    check_produce_partition_response_with_offsets(12, std::slice::from_ref(&with));
    check_produce_partition_response_with_offsets(12, &[]);
}
fn check_produce_partition_response_with_offsets(version: i16, parts: &[ProducePartitionResponse]) {
    let mut buf = BytesMut::new();
    encode_produce_response(&mut buf, version, parts).unwrap();
    let mut cur = buf.as_ref();
    let (decoded, endpoints, throttle) = decode_produce_response(&mut cur, version).unwrap();
    assert!(endpoints.is_empty());
    assert_eq!(throttle, 0);
    if version < 5 {
        assert_eq!(decoded.len(), parts.len());
        for (got, want) in decoded.iter().zip(parts) {
            assert_eq!(got.topic, want.topic);
            assert_eq!(got.partition, want.partition);
            assert_eq!(got.error_code, want.error_code);
            assert_eq!(got.base_offset, want.base_offset);
            assert_eq!(got.log_append_time_ms, want.log_append_time_ms);
            assert_eq!(
                got.log_start_offset,
                ProducePartitionResponse::INVALID_OFFSET,
                "Produce v{version} omits LogStartOffset; decode fills INVALID_OFFSET"
            );
            assert_eq!(got.current_leader_id, MetadataResponse::NO_LEADER_ID);
            assert_eq!(
                got.current_leader_epoch,
                RecordBatch::NO_PARTITION_LEADER_EPOCH
            );
            assert!(got.record_errors.is_empty());
            assert!(got.error_message.is_none());
        }
    } else {
        assert_eq!(decoded, parts);
    }
    assert!(cur.is_empty(), "{} bytes left over", cur.len());
}
#[test]
fn produce_partition_response_with_message_matches_java() {
    // Java 4.0 ProduceResponse.PartitionResponse(Errors, String): INVALID_OFFSET /
    // NO_TIMESTAMP / INVALID_OFFSET; recordErrors empty; errorMessage from the
    // argument; lastOffset stays INVALID_OFFSET (not a ProduceResponse field).
    assert_eq!(
        ProducePartitionResponse::partition_response("t", 0, 0),
        ProducePartitionResponse::partition_response_with_message("t", 0, 0, None)
    );
    let empty_msg =
        ProducePartitionResponse::partition_response_with_message("t", 0, 0, Some(String::new()));
    assert_eq!(empty_msg.error_message.as_deref(), Some(""));
    assert_ne!(
        empty_msg,
        ProducePartitionResponse::partition_response("t", 0, 0)
    );
    let with = ProducePartitionResponse::partition_response_with_message(
        "t",
        1,
        crate::error::UNKNOWN_TOPIC_OR_PARTITION,
        Some("unknown topic".into()),
    );
    assert_eq!(with.topic, "t");
    assert_eq!(with.partition, 1);
    assert_eq!(with.error_code, crate::error::UNKNOWN_TOPIC_OR_PARTITION);
    assert_eq!(with.base_offset, ProducePartitionResponse::INVALID_OFFSET);
    assert_eq!(with.log_append_time_ms, RecordBatch::NO_TIMESTAMP);
    assert_eq!(
        with.log_start_offset,
        ProducePartitionResponse::INVALID_OFFSET
    );
    assert_eq!(with.current_leader_id, MetadataResponse::NO_LEADER_ID);
    assert_eq!(
        with.current_leader_epoch,
        RecordBatch::NO_PARTITION_LEADER_EPOCH
    );
    assert!(with.record_errors.is_empty());
    assert_eq!(with.error_message.as_deref(), Some("unknown topic"));
    check_produce_partition_response_with_message(3, std::slice::from_ref(&with));
    check_produce_partition_response_with_message(3, &[]);
    check_produce_partition_response_with_message(5, std::slice::from_ref(&with));
    check_produce_partition_response_with_message(5, &[]);
    check_produce_partition_response_with_message(8, std::slice::from_ref(&with));
    check_produce_partition_response_with_message(8, &[]);
    check_produce_partition_response_with_message(12, std::slice::from_ref(&with));
    check_produce_partition_response_with_message(12, &[]);
}
fn check_produce_partition_response_with_message(version: i16, parts: &[ProducePartitionResponse]) {
    let mut buf = BytesMut::new();
    encode_produce_response(&mut buf, version, parts).unwrap();
    let mut cur = buf.as_ref();
    let (decoded, endpoints, throttle) = decode_produce_response(&mut cur, version).unwrap();
    assert!(endpoints.is_empty());
    assert_eq!(throttle, 0);
    if version >= 8 {
        assert_eq!(decoded, parts);
    } else {
        assert_eq!(decoded.len(), parts.len());
        for (got, want) in decoded.iter().zip(parts) {
            assert_eq!(got.topic, want.topic);
            assert_eq!(got.partition, want.partition);
            assert_eq!(got.error_code, want.error_code);
            assert_eq!(got.base_offset, want.base_offset);
            assert_eq!(got.log_append_time_ms, want.log_append_time_ms);
            if version < 5 {
                assert_eq!(
                    got.log_start_offset,
                    ProducePartitionResponse::INVALID_OFFSET,
                    "Produce v{version} omits LogStartOffset; decode fills INVALID_OFFSET"
                );
            } else {
                assert_eq!(got.log_start_offset, want.log_start_offset);
            }
            assert_eq!(got.current_leader_id, MetadataResponse::NO_LEADER_ID);
            assert_eq!(
                got.current_leader_epoch,
                RecordBatch::NO_PARTITION_LEADER_EPOCH
            );
            assert!(got.record_errors.is_empty());
            assert!(
                got.error_message.is_none(),
                "Produce v{version} omits ErrorMessage; decode fills null"
            );
        }
    }
    assert!(cur.is_empty(), "{} bytes left over", cur.len());
}
#[test]
fn produce_partition_response_with_record_errors_matches_java() {
    // Java 4.0 ProduceResponse.PartitionResponse(Errors, long, long, long, List):
    // baseOffset / logAppendTime / logStartOffset / recordErrors from the
    // arguments; errorMessage null; lastOffset stays INVALID_OFFSET (not a
    // ProduceResponse field).
    assert_eq!(
        ProducePartitionResponse::partition_response_with_offsets(
            "t",
            0,
            0,
            ProducePartitionResponse::INVALID_OFFSET,
            RecordBatch::NO_TIMESTAMP,
            ProducePartitionResponse::INVALID_OFFSET,
        ),
        ProducePartitionResponse::partition_response_with_record_errors(
            "t",
            0,
            0,
            ProducePartitionResponse::INVALID_OFFSET,
            RecordBatch::NO_TIMESTAMP,
            ProducePartitionResponse::INVALID_OFFSET,
            Vec::new(),
        )
    );
    let with = ProducePartitionResponse::partition_response_with_record_errors(
        "t",
        1,
        crate::error::INVALID_RECORD,
        7,
        99,
        3,
        vec![
            ProduceRecordError::new(0, None),
            ProduceRecordError::new(0, Some("dup".into())),
            ProduceRecordError::new(2, Some("bad".into())),
        ],
    );
    assert_eq!(with.topic, "t");
    assert_eq!(with.partition, 1);
    assert_eq!(with.error_code, crate::error::INVALID_RECORD);
    assert_eq!(with.base_offset, 7);
    assert_eq!(with.log_append_time_ms, 99);
    assert_eq!(with.log_start_offset, 3);
    assert_eq!(with.current_leader_id, MetadataResponse::NO_LEADER_ID);
    assert_eq!(
        with.current_leader_epoch,
        RecordBatch::NO_PARTITION_LEADER_EPOCH
    );
    assert_eq!(
        with.record_errors,
        vec![
            ProduceRecordError::new(0, None),
            ProduceRecordError::new(0, Some("dup".into())),
            ProduceRecordError::new(2, Some("bad".into())),
        ]
    );
    assert!(with.error_message.is_none());
    check_produce_partition_response_with_record_errors(3, std::slice::from_ref(&with));
    check_produce_partition_response_with_record_errors(3, &[]);
    check_produce_partition_response_with_record_errors(5, std::slice::from_ref(&with));
    check_produce_partition_response_with_record_errors(5, &[]);
    check_produce_partition_response_with_record_errors(8, std::slice::from_ref(&with));
    check_produce_partition_response_with_record_errors(8, &[]);
    check_produce_partition_response_with_record_errors(12, std::slice::from_ref(&with));
    check_produce_partition_response_with_record_errors(12, &[]);
}
fn check_produce_partition_response_with_record_errors(
    version: i16,
    parts: &[ProducePartitionResponse],
) {
    let mut buf = BytesMut::new();
    encode_produce_response(&mut buf, version, parts).unwrap();
    let mut cur = buf.as_ref();
    let (decoded, endpoints, throttle) = decode_produce_response(&mut cur, version).unwrap();
    assert!(endpoints.is_empty());
    assert_eq!(throttle, 0);
    if version >= 8 {
        assert_eq!(decoded, parts);
    } else {
        assert_eq!(decoded.len(), parts.len());
        for (got, want) in decoded.iter().zip(parts) {
            assert_eq!(got.topic, want.topic);
            assert_eq!(got.partition, want.partition);
            assert_eq!(got.error_code, want.error_code);
            assert_eq!(got.base_offset, want.base_offset);
            assert_eq!(got.log_append_time_ms, want.log_append_time_ms);
            if version < 5 {
                assert_eq!(
                    got.log_start_offset,
                    ProducePartitionResponse::INVALID_OFFSET,
                    "Produce v{version} omits LogStartOffset; decode fills INVALID_OFFSET"
                );
            } else {
                assert_eq!(got.log_start_offset, want.log_start_offset);
            }
            assert_eq!(got.current_leader_id, MetadataResponse::NO_LEADER_ID);
            assert_eq!(
                got.current_leader_epoch,
                RecordBatch::NO_PARTITION_LEADER_EPOCH
            );
            assert!(
                got.record_errors.is_empty(),
                "Produce v{version} omits RecordErrors; decode fills empty"
            );
            assert!(got.error_message.is_none());
        }
    }
    assert!(cur.is_empty(), "{} bytes left over", cur.len());
}
#[test]
fn produce_partition_response_with_record_errors_and_message_matches_java() {
    // Java 4.0 ProduceResponse.PartitionResponse(Errors, long, long, long, List,
    // String): baseOffset / logAppendTime / logStartOffset / recordErrors /
    // errorMessage from the arguments; lastOffset stays INVALID_OFFSET (not a
    // ProduceResponse field).
    assert_eq!(
        ProducePartitionResponse::partition_response_with_record_errors(
            "t",
            0,
            0,
            ProducePartitionResponse::INVALID_OFFSET,
            RecordBatch::NO_TIMESTAMP,
            ProducePartitionResponse::INVALID_OFFSET,
            Vec::new(),
        ),
        ProducePartitionResponse::partition_response_with_record_errors_and_message(
            "t",
            0,
            0,
            ProducePartitionResponse::INVALID_OFFSET,
            RecordBatch::NO_TIMESTAMP,
            ProducePartitionResponse::INVALID_OFFSET,
            Vec::new(),
            None,
        )
    );
    let with = ProducePartitionResponse::partition_response_with_record_errors_and_message(
        "t",
        1,
        crate::error::INVALID_RECORD,
        7,
        99,
        3,
        vec![
            ProduceRecordError::new(0, None),
            ProduceRecordError::new(0, Some("dup".into())),
            ProduceRecordError::new(2, Some("bad".into())),
        ],
        Some("batch dropped".into()),
    );
    assert_eq!(with.topic, "t");
    assert_eq!(with.partition, 1);
    assert_eq!(with.error_code, crate::error::INVALID_RECORD);
    assert_eq!(with.base_offset, 7);
    assert_eq!(with.log_append_time_ms, 99);
    assert_eq!(with.log_start_offset, 3);
    assert_eq!(with.current_leader_id, MetadataResponse::NO_LEADER_ID);
    assert_eq!(
        with.current_leader_epoch,
        RecordBatch::NO_PARTITION_LEADER_EPOCH
    );
    assert_eq!(
        with.record_errors,
        vec![
            ProduceRecordError::new(0, None),
            ProduceRecordError::new(0, Some("dup".into())),
            ProduceRecordError::new(2, Some("bad".into())),
        ]
    );
    assert_eq!(with.error_message.as_deref(), Some("batch dropped"));
    check_produce_partition_response_with_record_errors_and_message(3, std::slice::from_ref(&with));
    check_produce_partition_response_with_record_errors_and_message(3, &[]);
    check_produce_partition_response_with_record_errors_and_message(5, std::slice::from_ref(&with));
    check_produce_partition_response_with_record_errors_and_message(5, &[]);
    check_produce_partition_response_with_record_errors_and_message(8, std::slice::from_ref(&with));
    check_produce_partition_response_with_record_errors_and_message(8, &[]);
    check_produce_partition_response_with_record_errors_and_message(
        12,
        std::slice::from_ref(&with),
    );
    check_produce_partition_response_with_record_errors_and_message(12, &[]);
}
fn check_produce_partition_response_with_record_errors_and_message(
    version: i16,
    parts: &[ProducePartitionResponse],
) {
    let mut buf = BytesMut::new();
    encode_produce_response(&mut buf, version, parts).unwrap();
    let mut cur = buf.as_ref();
    let (decoded, endpoints, throttle) = decode_produce_response(&mut cur, version).unwrap();
    assert!(endpoints.is_empty());
    assert_eq!(throttle, 0);
    if version >= 8 {
        assert_eq!(decoded, parts);
    } else {
        assert_eq!(decoded.len(), parts.len());
        for (got, want) in decoded.iter().zip(parts) {
            assert_eq!(got.topic, want.topic);
            assert_eq!(got.partition, want.partition);
            assert_eq!(got.error_code, want.error_code);
            assert_eq!(got.base_offset, want.base_offset);
            assert_eq!(got.log_append_time_ms, want.log_append_time_ms);
            if version < 5 {
                assert_eq!(
                    got.log_start_offset,
                    ProducePartitionResponse::INVALID_OFFSET,
                    "Produce v{version} omits LogStartOffset; decode fills INVALID_OFFSET"
                );
            } else {
                assert_eq!(got.log_start_offset, want.log_start_offset);
            }
            assert_eq!(got.current_leader_id, MetadataResponse::NO_LEADER_ID);
            assert_eq!(
                got.current_leader_epoch,
                RecordBatch::NO_PARTITION_LEADER_EPOCH
            );
            assert!(
                got.record_errors.is_empty(),
                "Produce v{version} omits RecordErrors; decode fills empty"
            );
            assert!(
                got.error_message.is_none(),
                "Produce v{version} omits ErrorMessage; decode fills null"
            );
        }
    }
    expect_end(
        &cur,
        match (version, parts.is_empty()) {
            (3, false) => "Produce v3 PartitionResponse.recordErrorsAndMessage has unread bytes",
            (3, true) => {
                "Produce v3 PartitionResponse.recordErrorsAndMessage empty has unread bytes"
            }
            (5, false) => "Produce v5 PartitionResponse.recordErrorsAndMessage has unread bytes",
            (5, true) => {
                "Produce v5 PartitionResponse.recordErrorsAndMessage empty has unread bytes"
            }
            (8, false) => "Produce v8 PartitionResponse.recordErrorsAndMessage has unread bytes",
            (8, true) => {
                "Produce v8 PartitionResponse.recordErrorsAndMessage empty has unread bytes"
            }
            (12, false) => "Produce v12 PartitionResponse.recordErrorsAndMessage has unread bytes",
            (12, true) => {
                "Produce v12 PartitionResponse.recordErrorsAndMessage empty has unread bytes"
            }
            _ => "Produce PartitionResponse.recordErrorsAndMessage has unread bytes",
        },
    )
    .unwrap();
}
#[test]
fn produce_partition_response_with_current_leader_matches_java() {
    // Java 4.0 ProduceResponse.PartitionResponse(Errors, long lastOffset, long,
    // long, List, String, LeaderIdAndEpoch): baseOffset / logAppendTime /
    // logStartOffset / recordErrors / errorMessage / currentLeader from the
    // arguments; lastOffset is not a ProduceResponse field.
    assert_eq!(
        ProducePartitionResponse::partition_response_with_record_errors_and_message(
            "t",
            0,
            0,
            ProducePartitionResponse::INVALID_OFFSET,
            RecordBatch::NO_TIMESTAMP,
            ProducePartitionResponse::INVALID_OFFSET,
            Vec::new(),
            None,
        ),
        ProducePartitionResponse::partition_response_with_current_leader(
            "t",
            0,
            0,
            ProducePartitionResponse::INVALID_OFFSET,
            RecordBatch::NO_TIMESTAMP,
            ProducePartitionResponse::INVALID_OFFSET,
            Vec::new(),
            None,
            MetadataResponse::NO_LEADER_ID,
            RecordBatch::NO_PARTITION_LEADER_EPOCH,
        )
    );
    let with = ProducePartitionResponse::partition_response_with_current_leader(
        "t",
        1,
        crate::error::NOT_LEADER_OR_FOLLOWER,
        7,
        99,
        3,
        vec![
            ProduceRecordError::new(0, None),
            ProduceRecordError::new(0, Some("dup".into())),
            ProduceRecordError::new(2, Some("bad".into())),
        ],
        Some("not leader".into()),
        2,
        7,
    );
    assert_eq!(with.topic, "t");
    assert_eq!(with.partition, 1);
    assert_eq!(with.error_code, crate::error::NOT_LEADER_OR_FOLLOWER);
    assert_eq!(with.base_offset, 7);
    assert_eq!(with.log_append_time_ms, 99);
    assert_eq!(with.log_start_offset, 3);
    assert_eq!(with.current_leader_id, 2);
    assert_eq!(with.current_leader_epoch, 7);
    assert_eq!(
        with.record_errors,
        vec![
            ProduceRecordError::new(0, None),
            ProduceRecordError::new(0, Some("dup".into())),
            ProduceRecordError::new(2, Some("bad".into())),
        ]
    );
    assert_eq!(with.error_message.as_deref(), Some("not leader"));
    check_produce_partition_response_with_current_leader(3, std::slice::from_ref(&with));
    check_produce_partition_response_with_current_leader(3, &[]);
    check_produce_partition_response_with_current_leader(5, std::slice::from_ref(&with));
    check_produce_partition_response_with_current_leader(5, &[]);
    check_produce_partition_response_with_current_leader(8, std::slice::from_ref(&with));
    check_produce_partition_response_with_current_leader(8, &[]);
    check_produce_partition_response_with_current_leader(12, std::slice::from_ref(&with));
    check_produce_partition_response_with_current_leader(12, &[]);
}
fn check_produce_partition_response_with_current_leader(
    version: i16,
    parts: &[ProducePartitionResponse],
) {
    let mut buf = BytesMut::new();
    encode_produce_response(&mut buf, version, parts).unwrap();
    let mut cur = buf.as_ref();
    let (decoded, endpoints, throttle) = decode_produce_response(&mut cur, version).unwrap();
    assert!(endpoints.is_empty());
    assert_eq!(throttle, 0);
    if version >= 10 {
        assert_eq!(decoded, parts);
    } else {
        assert_eq!(decoded.len(), parts.len());
        for (got, want) in decoded.iter().zip(parts) {
            assert_eq!(got.topic, want.topic);
            assert_eq!(got.partition, want.partition);
            assert_eq!(got.error_code, want.error_code);
            assert_eq!(got.base_offset, want.base_offset);
            assert_eq!(got.log_append_time_ms, want.log_append_time_ms);
            if version < 5 {
                assert_eq!(
                    got.log_start_offset,
                    ProducePartitionResponse::INVALID_OFFSET,
                    "Produce v{version} omits LogStartOffset; decode fills INVALID_OFFSET"
                );
            } else {
                assert_eq!(got.log_start_offset, want.log_start_offset);
            }
            assert_eq!(got.current_leader_id, MetadataResponse::NO_LEADER_ID);
            assert_eq!(
                got.current_leader_epoch,
                RecordBatch::NO_PARTITION_LEADER_EPOCH
            );
            if version < 8 {
                assert!(
                    got.record_errors.is_empty(),
                    "Produce v{version} omits RecordErrors; decode fills empty"
                );
                assert!(
                    got.error_message.is_none(),
                    "Produce v{version} omits ErrorMessage; decode fills null"
                );
            } else {
                assert_eq!(got.record_errors, want.record_errors);
                assert_eq!(got.error_message, want.error_message);
            }
        }
    }
    assert!(cur.is_empty(), "{} bytes left over", cur.len());
}
#[test]
fn produce_v3_omitted_log_start_is_invalid_offset() {
    let parts = [ProducePartitionResponse {
        topic: "t".into(),
        partition: 0,
        error_code: 0,
        base_offset: 7,
        log_append_time_ms: RecordBatch::NO_TIMESTAMP,
        log_start_offset: 99,
        current_leader_id: -1,
        current_leader_epoch: -1,
        record_errors: Vec::new(),
        error_message: None,
    }];
    let mut buf = BytesMut::new();
    encode_produce_response(&mut buf, 3, &parts).unwrap();
    let mut cur = &buf[..];
    let (got, endpoints, ..) = decode_produce_response(&mut cur, 3).unwrap();
    assert!(endpoints.is_empty());
    assert!(cur.is_empty());
    let part = got.first().expect("one partition");
    assert_eq!(part.base_offset, 7);
    assert_eq!(part.log_append_time_ms, RecordBatch::NO_TIMESTAMP);
    assert_eq!(
        part.log_start_offset,
        ProducePartitionResponse::INVALID_OFFSET,
        "Produce v3 omits LogStartOffset; decode fills INVALID_OFFSET"
    );
    assert_eq!(ProducePartitionResponse::INVALID_OFFSET, -1);
    assert_eq!(part.current_leader_id, MetadataResponse::NO_LEADER_ID);
    assert_eq!(
        part.current_leader_epoch,
        RecordBatch::NO_PARTITION_LEADER_EPOCH
    );
    assert!(
        part.record_errors.is_empty(),
        "Produce v3 omits RecordErrors; decode fills empty"
    );
    assert!(
        part.error_message.is_none(),
        "Produce v3 omits ErrorMessage; decode fills null"
    );
}
#[test]
fn produce_record_error_matches_java() {
    assert_eq!(
        ProduceRecordError::new(1, None).to_string(),
        "RecordError(batchIndex=1, message=null)"
    );
    assert_eq!(
        ProduceRecordError::new(0, Some(String::new())).to_string(),
        "RecordError(batchIndex=0, message='')"
    );
    let quoted = ProduceRecordError::new(4, Some("oops".into()));
    assert_eq!(quoted.batch_index(), 4);
    assert_eq!(quoted.message(), Some("oops"));
    assert_eq!(
        quoted.to_string(),
        "RecordError(batchIndex=4, message='oops')"
    );

    let empty = ProducePartitionResponse::partition_response("t", 0, 8);
    assert!(empty.record_errors.is_empty());
    assert!(empty.error_message.is_none());
    for version in [8, 9] {
        let mut buf = BytesMut::new();
        encode_produce_response(&mut buf, version, std::slice::from_ref(&empty)).unwrap();
        let mut cur = buf.as_ref();
        let (decoded, endpoints, ..) = decode_produce_response(&mut cur, version).unwrap();
        assert!(endpoints.is_empty());
        assert_eq!(decoded, std::slice::from_ref(&empty));
        expect_end(
            &cur,
            if version == 8 {
                "Produce v8 RecordErrors empty has unread bytes"
            } else {
                "Produce v9 RecordErrors empty has unread bytes"
            },
        )
        .unwrap();
    }

    let mut with_errors =
        ProducePartitionResponse::partition_response("t", 1, crate::error::INVALID_RECORD);
    with_errors.record_errors = vec![
        ProduceRecordError::new(0, None),
        ProduceRecordError::new(0, Some("dup".into())),
        ProduceRecordError::new(2, Some("bad".into())),
    ];
    with_errors.error_message = Some("batch dropped".into());
    for version in [8, 9] {
        let mut buf = BytesMut::new();
        encode_produce_response(&mut buf, version, std::slice::from_ref(&with_errors)).unwrap();
        let mut cur = buf.as_ref();
        let (decoded, endpoints, ..) = decode_produce_response(&mut cur, version).unwrap();
        assert!(endpoints.is_empty());
        assert_eq!(decoded, std::slice::from_ref(&with_errors));
        expect_end(
            &cur,
            if version == 8 {
                "Produce v8 RecordErrors has unread bytes"
            } else {
                "Produce v9 RecordErrors has unread bytes"
            },
        )
        .unwrap();
    }

    with_errors.current_leader_id = 2;
    with_errors.current_leader_epoch = 7;
    for version in [10, 12] {
        let mut buf = BytesMut::new();
        encode_produce_response(&mut buf, version, std::slice::from_ref(&with_errors)).unwrap();
        let mut cur = buf.as_ref();
        let (decoded, endpoints, ..) = decode_produce_response(&mut cur, version).unwrap();
        assert!(endpoints.is_empty());
        assert_eq!(decoded, std::slice::from_ref(&with_errors));
        expect_end(
            &cur,
            if version == 10 {
                "Produce v10 RecordErrors CurrentLeader has unread bytes"
            } else {
                "Produce v12 RecordErrors CurrentLeader has unread bytes"
            },
        )
        .unwrap();
    }

    let mut buf = BytesMut::new();
    encode_produce_response(&mut buf, 3, std::slice::from_ref(&with_errors)).unwrap();
    let mut cur = buf.as_ref();
    let (decoded, ..) = decode_produce_response(&mut cur, 3).unwrap();
    assert!(cur.is_empty(), "{} bytes left over", cur.len());
    let part = decoded.first().expect("one partition");
    assert!(
        part.record_errors.is_empty(),
        "Produce v3 omits RecordErrors even when the body has them"
    );
    assert!(part.error_message.is_none());
    assert_eq!(part.current_leader_id, MetadataResponse::NO_LEADER_ID);
    assert_eq!(
        part.current_leader_epoch,
        RecordBatch::NO_PARTITION_LEADER_EPOCH
    );
}
#[test]
fn produce_v3_transactional_id_is_not_null() {
    let rec = Record {
        offset: 0,
        timestamp: 1,
        key: None,
        value: Some(Bytes::from_static(b"x")),
        headers: vec![],
    };
    let topics = vec![ProduceTopicData {
        topic: "t".into(),
        partitions: vec![ProducePartitionData {
            index: 0,
            records: RecordBatch::from_records(vec![rec]),
        }],
    }];
    let mut buf = BytesMut::new();
    encode_produce_request(&mut buf, 3, Some("tx-1"), -1, 1000, &topics).unwrap();
    let (txn, acks, _, _) = decode_produce_request(&mut &buf[..], 3).unwrap();
    assert_eq!(txn.as_deref(), Some("tx-1"));
    assert_eq!(acks, -1);
}
#[test]
fn produce_v9_roundtrip_reads_every_byte() {
    let rec = Record {
        offset: 0,
        timestamp: 42,
        key: None,
        value: Some(Bytes::from_static(b"hi")),
        headers: vec![],
    };
    let topics = vec![ProduceTopicData {
        topic: "t".into(),
        partitions: vec![ProducePartitionData {
            index: 0,
            records: RecordBatch::from_records(vec![rec]),
        }],
    }];
    let mut buf = BytesMut::new();
    encode_produce_request(&mut buf, 9, None, 1, 1500, &topics).unwrap();
    let mut cur = &buf[..];
    let (txn, acks, timeout, decoded) = decode_produce_request(&mut cur, 9).unwrap();
    assert_eq!(txn, None);
    assert_eq!(acks, 1);
    assert_eq!(timeout, 1500);
    assert_eq!(decoded[0].topic, "t");
    assert_eq!(
        decoded[0].partitions[0].records.records[0].value.as_deref(),
        Some(&b"hi"[..])
    );
    assert!(cur.is_empty(), "{} bytes left over", cur.len());

    buf.clear();
    encode_produce_request(&mut buf, 12, None, 1, 1500, &topics).unwrap();
    let mut cur = &buf[..];
    let (txn, acks, timeout, decoded) = decode_produce_request(&mut cur, 12).unwrap();
    assert_eq!(txn, None);
    assert_eq!(acks, 1);
    assert_eq!(timeout, 1500);
    assert_eq!(decoded[0].topic, "t");
    assert!(cur.is_empty(), "{} bytes left over", cur.len());

    let mut txn_buf = BytesMut::new();
    encode_produce_request(&mut txn_buf, 8, Some("tx-1"), 1, 1500, &topics).unwrap();
    let mut cur = &txn_buf[..];
    let (txn, _, _, _) = decode_produce_request(&mut cur, 8).unwrap();
    assert_eq!(txn.as_deref(), Some("tx-1"));
    assert!(
        cur.is_empty(),
        "Produce v8 request leftover {} bytes",
        cur.len()
    );

    buf.clear();
    assert!(
        encode_produce_request(&mut buf, 13, None, 1, 1500, &topics).is_err(),
        "name-only helpers require explicit topic IDs at Produce v13"
    );
}
#[test]
fn produce_v9_response_matches_compact_layout() {
    // Compact Topics {Name "t", compact Partitions {0, error 0,
    // base 0, logAppend -1, logStart 0, empty RecordErrors, null
    // ErrorMessage, tagged}, tagged}, throttle 0, tagged.
    const RESP: &[u8] = &[
        0x02, 0x02, 0x74, 0x02, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00,
        0x00, 0x00, 0x00, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0x00, 0x00, 0x00, 0x00,
        0x00, 0x00, 0x00, 0x00, 0x01, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00,
    ];
    let parts = [ProducePartitionResponse {
        topic: "t".into(),
        partition: 0,
        error_code: 0,
        base_offset: 0,
        log_append_time_ms: RecordBatch::NO_TIMESTAMP,
        log_start_offset: 0,
        current_leader_id: -1,
        current_leader_epoch: -1,
        record_errors: Vec::new(),
        error_message: None,
    }];
    let mut buf = BytesMut::new();
    encode_produce_response(&mut buf, 9, &parts).unwrap();
    assert_eq!(&buf[..], RESP);
    let mut cur = &buf[..];
    let got = decode_produce_response(&mut cur, 9).unwrap();
    assert_eq!(got.0, parts);
    assert!(got.1.is_empty());
    assert!(cur.is_empty(), "{} bytes left over", cur.len());

    buf.clear();
    encode_produce_response(&mut buf, 12, &parts).unwrap();
    assert_eq!(
        &buf[..],
        RESP,
        "Produce v12 with omitted CurrentLeader matches v9 bytes"
    );
    let mut cur = &buf[..];
    let got = decode_produce_response(&mut cur, 12).unwrap();
    assert_eq!(got.0, parts);
    assert!(got.1.is_empty());
    assert!(cur.is_empty(), "{} bytes left over", cur.len());
}
#[test]
fn produce_v11_current_leader_tagged_reads_every_byte() {
    // Same as v9 compact response except partition tagged field 0:
    // LeaderId 2, LeaderEpoch 7, empty nested tagged fields (9 bytes).
    const RESP: &[u8] = &[
        0x02, 0x02, 0x74, 0x02, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00,
        0x00, 0x00, 0x00, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0x00, 0x00, 0x00, 0x00,
        0x00, 0x00, 0x00, 0x00, 0x01, 0x00, 0x01, 0x00, 0x09, 0x00, 0x00, 0x00, 0x02, 0x00, 0x00,
        0x00, 0x07, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00,
    ];
    let parts = [ProducePartitionResponse {
        topic: "t".into(),
        partition: 0,
        error_code: 0,
        base_offset: 0,
        log_append_time_ms: RecordBatch::NO_TIMESTAMP,
        log_start_offset: 0,
        current_leader_id: 2,
        current_leader_epoch: 7,
        record_errors: Vec::new(),
        error_message: None,
    }];
    let mut buf = BytesMut::new();
    encode_produce_response(&mut buf, 11, &parts).unwrap();
    assert_eq!(&buf[..], RESP);
    let mut cur = &buf[..];
    let got = decode_produce_response(&mut cur, 11).unwrap();
    assert_eq!(got.0, parts);
    assert!(got.1.is_empty());
    assert!(cur.is_empty(), "{} bytes left over", cur.len());
    buf.clear();
    encode_produce_response(&mut buf, 10, &parts).unwrap();
    assert_eq!(&buf[..], RESP, "Produce v10 CurrentLeader matches v11");
    buf.clear();
    encode_produce_response(&mut buf, 12, &parts).unwrap();
    assert_eq!(&buf[..], RESP, "Produce v12 CurrentLeader matches v11");
    buf.clear();
    assert!(
        encode_produce_response(&mut buf, 13, &parts).is_err(),
        "name-only helpers require explicit topic IDs at Produce v13"
    );
}
