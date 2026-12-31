use super::*;
use std::collections::HashMap;

#[test]
fn share_offset_getters_match_wire() {
    let req_topic = DescribeShareGroupOffsetsTopic::new("t", vec![0, 1]);
    assert_eq!(req_topic.topic_name(), "t");
    assert_eq!(req_topic.partitions(), &[0, 1]);
    let empty = DescribeShareGroupOffsetsGroup::new("g");
    assert_eq!(empty.group_id(), "g");
    assert_eq!(empty.topics(), Some(&[][..]));
    let all = DescribeShareGroupOffsetsGroup::all("g2");
    assert_eq!(all.group_id(), "g2");
    assert!(all.topics().is_none());
    let part = DescribedShareGroupOffsetsPartition {
        partition_index: 0,
        start_offset: 7,
        leader_epoch: 3,
        error_code: 0,
        error_message: None,
    };
    assert_eq!(part.partition_index(), 0);
    assert_eq!(part.start_offset(), 7);
    assert_eq!(part.leader_epoch(), 3);
    assert_eq!(part.error_code(), 0);
    assert!(part.error_message().is_none());
    let topic = DescribedShareGroupOffsetsTopic {
        topic_name: "t".into(),
        topic_id: [1; 16],
        partitions: vec![part.clone()],
    };
    assert_eq!(topic.topic_name(), "t");
    assert_eq!(topic.topic_id(), [1; 16]);
    assert_eq!(topic.partitions(), std::slice::from_ref(&part));
    let described = DescribedShareGroupOffsets {
        group_id: "sg".into(),
        topics: vec![topic.clone()],
        error_code: 0,
        error_message: None,
    };
    assert_eq!(described.group_id(), "sg");
    assert_eq!(described.topics(), std::slice::from_ref(&topic));
    assert_eq!(described.error_code(), 0);
    let alter_part = AlterShareGroupOffsetsPartition::new(0, 9);
    assert_eq!(alter_part.partition_index(), 0);
    assert_eq!(alter_part.start_offset(), 9);
    let alter_topic = AlterShareGroupOffsetsTopic::new("t", vec![alter_part.clone()]);
    assert_eq!(alter_topic.topic_name(), "t");
    assert_eq!(alter_topic.partitions(), std::slice::from_ref(&alter_part));
    let altered_part = AlteredShareGroupOffsetsPartition {
        partition_index: 0,
        error_code: 0,
        error_message: None,
    };
    assert_eq!(altered_part.partition_index(), 0);
    assert_eq!(altered_part.error_code(), 0);
    let altered_topic = AlteredShareGroupOffsetsTopic {
        topic_name: "t".into(),
        topic_id: [2; 16],
        partitions: vec![altered_part.clone()],
    };
    assert_eq!(altered_topic.topic_name(), "t");
    assert_eq!(altered_topic.topic_id(), [2; 16]);
    assert_eq!(
        altered_topic.partitions(),
        std::slice::from_ref(&altered_part)
    );
    let altered = AlteredShareGroupOffsets {
        throttle_time_ms: 0,
        error_code: 0,
        error_message: None,
        topics: vec![altered_topic.clone()],
    };
    assert_eq!(altered.throttle_time_ms(), 0);
    assert_eq!(altered.error_code(), 0);
    assert!(altered.error_message().is_none());
    assert_eq!(altered.topics(), std::slice::from_ref(&altered_topic));
    let del_req = DeleteShareGroupOffsetsTopic::new("t");
    assert_eq!(del_req.topic_name(), "t");
    let del_topic = DeletedShareGroupOffsetsTopic {
        topic_name: "t".into(),
        topic_id: [3; 16],
        error_code: 0,
        error_message: None,
    };
    assert_eq!(del_topic.topic_name(), "t");
    assert_eq!(del_topic.topic_id(), [3; 16]);
    assert_eq!(del_topic.error_code(), 0);
    let deleted = DeletedShareGroupOffsets {
        throttle_time_ms: 0,
        error_code: 0,
        error_message: None,
        topics: vec![del_topic.clone()],
    };
    assert_eq!(deleted.throttle_time_ms(), 0);
    assert_eq!(deleted.error_code(), 0);
    assert_eq!(deleted.topics(), std::slice::from_ref(&del_topic));
}

#[test]
fn describe_share_group_offsets_request_round_trips() {
    let groups = vec![
        DescribeShareGroupOffsetsGroup {
            group_id: "orders".into(),
            topics: Some(vec![
                DescribeShareGroupOffsetsTopic::new("orders", vec![0, 1]),
                DescribeShareGroupOffsetsTopic::new("payments", vec![]),
            ]),
        },
        DescribeShareGroupOffsetsGroup::all("share"),
    ];
    let mut buf = BytesMut::new();
    encode_describe_share_group_offsets_request(&mut buf, &groups).unwrap();
    let mut cur = &buf[..];
    let decoded = decode_describe_share_group_offsets_request(&mut cur).unwrap();
    assert!(cur.is_empty());
    assert_eq!(decoded, groups);
}

#[test]
fn describe_share_group_offsets_refs_match_owned_groups() {
    let groups = vec![
        DescribeShareGroupOffsetsGroup {
            group_id: "orders-group".into(),
            topics: Some(vec![DescribeShareGroupOffsetsTopic::new(
                "orders-topic-name-is-long",
                vec![0, 2],
            )]),
        },
        DescribeShareGroupOffsetsGroup::all("payments-group"),
    ];
    let refs: Vec<&DescribeShareGroupOffsetsGroup> = groups.iter().collect();
    for version in [0_i16, 1] {
        let mut expected = BytesMut::new();
        encode_describe_share_group_offsets_request_versioned(&mut expected, version, &groups)
            .unwrap();
        let mut got = BytesMut::new();
        encode_describe_share_group_offsets_request_refs(&mut got, version, &refs).unwrap();
        assert_eq!(got.as_ref(), expected.as_ref(), "version {version}");
    }
}

#[test]
fn describe_share_group_offsets_response_round_trips() {
    let mut topic_id = [0u8; 16];
    topic_id[15] = 9;
    let groups = vec![DescribedShareGroupOffsets {
        group_id: "orders".into(),
        topics: vec![DescribedShareGroupOffsetsTopic {
            topic_name: "orders".into(),
            topic_id,
            partitions: vec![
                DescribedShareGroupOffsetsPartition {
                    partition_index: 0,
                    start_offset: 10,
                    leader_epoch: 1,
                    error_code: 0,
                    error_message: None,
                },
                DescribedShareGroupOffsetsPartition {
                    partition_index: 1,
                    start_offset: -1,
                    leader_epoch: -1,
                    error_code: 3,
                    error_message: Some("busy".into()),
                },
            ],
        }],
        error_code: 0,
        error_message: Some("listed".into()),
    }];
    let mut buf = BytesMut::new();
    encode_describe_share_group_offsets_response_with_throttle(&mut buf, &groups, 12).unwrap();
    let mut cur = &buf[..];
    let (decoded, throttle) = decode_describe_share_group_offsets_response(&mut cur).unwrap();
    assert!(cur.is_empty());
    assert_eq!(decoded, groups);
    assert_eq!(throttle, 12);
}

#[test]
fn describe_share_group_offsets_response_with_lag_round_trips() {
    let groups = vec![DescribedShareGroupOffsetsWithLag {
        group_id: "orders".into(),
        topics: vec![DescribedShareGroupOffsetsTopicWithLag {
            topic_name: "orders".into(),
            topic_id: [0; 16],
            partitions: vec![DescribedShareGroupOffsetsPartitionWithLag {
                partition: DescribedShareGroupOffsetsPartition {
                    partition_index: 0,
                    start_offset: 10,
                    leader_epoch: 1,
                    error_code: 0,
                    error_message: None,
                },
                raw_lag: 4,
            }],
        }],
        error_code: 0,
        error_message: None,
    }];
    for version in [0_i16, 1] {
        let mut buf = BytesMut::new();
        encode_describe_share_group_offsets_response_versioned(&mut buf, version, &groups, 12)
            .unwrap();
        let mut cur = &buf[..];
        let (decoded, throttle) =
            decode_describe_share_group_offsets_response_versioned(&mut cur, version).unwrap();
        assert!(cur.is_empty());
        assert_eq!(decoded[0].group_id, "orders");
        assert_eq!(throttle, 12);
        if version >= 1 {
            assert_eq!(decoded[0].topics[0].partitions[0].raw_lag, 4);
        }
    }
}

#[test]
fn describe_share_group_offsets_v0_matches_kafka_protocol_0_18() {
    // Independent encode from kafka-protocol 0.18.0 (client encodes
    // the request; broker encodes the response). Apache JSON api 90
    // validVersions 0-1, flexibleVersions 0+, listeners broker only.
    // This crate targets v0 (VERSIONS.max). Not copied from
    // ListGroups (top-level ErrorCode at bytes 4-5), ShareGroupDescribe
    // / DescribeGroups / ConsumerGroupDescribe (first-group ErrorCode
    // at bytes 5-6), DeleteGroups (after GroupId at bytes 7-8), or
    // DescribeProducers (first-partition ErrorCode at bytes 12-13).
    const REQ: &[u8] = &[0x02, 0x02, 0x67, 0x01, 0x00, 0x00];
    const RESP_16: &[u8] = &[
        0x00, 0x00, 0x00, 0x00, 0x02, 0x02, 0x67, 0x01, 0x00, 0x10, 0x00, 0x00, 0x00,
    ];
    let groups = vec![DescribeShareGroupOffsetsGroup::new("g")];
    let mut buf = BytesMut::new();
    encode_describe_share_group_offsets_request(&mut buf, &groups).unwrap();
    assert_eq!(&buf[..], REQ);
    let resp = vec![DescribedShareGroupOffsets::new(
        "g",
        crate::error::NOT_COORDINATOR,
    )];
    buf.clear();
    encode_describe_share_group_offsets_response(&mut buf, &resp).unwrap();
    assert_eq!(&buf[..], RESP_16);
}

#[test]
fn describe_share_group_offsets_v0_roundtrip_is_leftover_empty() {
    let groups = vec![
        DescribeShareGroupOffsetsGroup {
            group_id: "g".into(),
            topics: Some(vec![DescribeShareGroupOffsetsTopic::new("t", vec![0, 1])]),
        },
        DescribeShareGroupOffsetsGroup::all("g2"),
    ];
    let mut buf = BytesMut::new();
    encode_describe_share_group_offsets_request(&mut buf, &groups).unwrap();
    let mut cur = &buf[..];
    assert_eq!(
        decode_describe_share_group_offsets_request(&mut cur).unwrap(),
        groups
    );
    assert!(
        !cur.has_remaining(),
        "DescribeShareGroupOffsets v0 request must be leftover-empty"
    );

    let resp = vec![DescribedShareGroupOffsets {
        group_id: "g".into(),
        topics: vec![DescribedShareGroupOffsetsTopic {
            topic_name: "t".into(),
            topic_id: [0; 16],
            partitions: vec![DescribedShareGroupOffsetsPartition {
                partition_index: 0,
                start_offset: 7,
                leader_epoch: 3,
                error_code: 0,
                error_message: None,
            }],
        }],
        error_code: 0,
        error_message: None,
    }];
    buf.clear();
    encode_describe_share_group_offsets_response(&mut buf, &resp).unwrap();
    let mut cur = &buf[..];
    assert_eq!(
        decode_describe_share_group_offsets_response(&mut cur)
            .unwrap()
            .0,
        resp
    );
    assert!(
        !cur.has_remaining(),
        "DescribeShareGroupOffsets v0 response must be leftover-empty"
    );
}

#[test]
fn describe_share_group_offsets_first_group_error_code_is_at_bytes_8_9() {
    // Official v0 body: throttle INT32, compact Groups of
    // {GroupId, Topics, ErrorCode, ...}. Measured independently
    // from Apache DescribeShareGroupOffsetsResponse.json and a
    // kafka-protocol 0.18.0 broker encode (`features = ["broker"]`)
    // on leftover-empty fixture group "g" (empty Topics). Do not
    // assume bytes 4-5 from ListGroups / DescribeClientQuotas,
    // bytes 5-6 from ShareGroupDescribe / DescribeGroups /
    // ConsumerGroupDescribe, bytes 7-8 from DeleteGroups after
    // GroupId, or bytes 12-13 from DescribeProducers.
    let resp = vec![DescribedShareGroupOffsets::new(
        "g",
        crate::error::NOT_COORDINATOR,
    )];
    let mut buf = BytesMut::new();
    encode_describe_share_group_offsets_response(&mut buf, &resp).unwrap();
    let b8 = buf.get(8).copied().unwrap();
    let b9 = buf.get(9).copied().unwrap();
    assert_eq!(
        i16::from_be_bytes([b8, b9]),
        crate::error::NOT_COORDINATOR,
        "v0 first-group ErrorCode must be the INT16 at bytes 8-9"
    );
    let b4 = buf.get(4).copied().unwrap();
    let b5 = buf.get(5).copied().unwrap();
    assert_ne!(
        i16::from_be_bytes([b4, b5]),
        crate::error::NOT_COORDINATOR,
        "v0 ErrorCode is not a top-level field at bytes 4-5"
    );
    let b5b = buf.get(5).copied().unwrap();
    let b6 = buf.get(6).copied().unwrap();
    assert_ne!(
        i16::from_be_bytes([b5b, b6]),
        crate::error::NOT_COORDINATOR,
        "v0 ErrorCode is not at ShareGroupDescribe first-group bytes 5-6"
    );
    let b7 = buf.get(7).copied().unwrap();
    let b8b = buf.get(8).copied().unwrap();
    assert_ne!(
        i16::from_be_bytes([b7, b8b]),
        crate::error::NOT_COORDINATOR,
        "v0 ErrorCode is not at DeleteGroups after-GroupId bytes 7-8"
    );
    assert!(
        buf.len() < 14,
        "leftover-empty fixture is shorter than DescribeProducers bytes 12-13"
    );
    let mut cur = &buf[..];
    assert_eq!(
        decode_describe_share_group_offsets_response(&mut cur)
            .unwrap()
            .0,
        resp
    );
    assert!(
        !cur.has_remaining(),
        "DescribeShareGroupOffsets v0 ErrorCode body must be leftover-empty"
    );
}

#[test]
fn describe_share_group_offsets_response_throttle_time_ms_matches_java() {
    // Kafka 4.1.0 DescribeShareGroupOffsetsResponse.json ThrottleTimeMs
    // is versions 0+ (INT32 on the spoken v0). Official Java
    // DescribeShareGroupOffsetsRequest.getErrorResponse /
    // DescribeShareGroupOffsetsResponse.throttleTimeMs set / read it
    // (the (throttleTimeMs, groupIds, exception) constructor calls
    // setThrottleTimeMs). encode_describe_share_group_offsets_response
    // still writes the JSON default 0. This crate speaks v0 only
    // (v1 Lag is not spoken). This is not AlterShareGroupOffsets /
    // DeleteShareGroupOffsets ThrottleTimeMs.
    let groups = vec![DescribedShareGroupOffsets::new(
        "g",
        crate::error::NOT_COORDINATOR,
    )];
    let mut buf = BytesMut::new();
    encode_describe_share_group_offsets_response_with_throttle(&mut buf, &groups, 3_600_000)
        .unwrap();
    let mut cur = buf.as_ref();
    let (decoded, throttle) = decode_describe_share_group_offsets_response(&mut cur).unwrap();
    assert_eq!(decoded, groups);
    assert_eq!(throttle, 3_600_000);
    assert!(
        cur.is_empty(),
        "DescribeShareGroupOffsets v0 ThrottleTimeMs leftover-empty"
    );

    let mut with = BytesMut::new();
    encode_describe_share_group_offsets_response_with_throttle(&mut with, &groups, 3_600_000)
        .unwrap();
    let mut zero = BytesMut::new();
    encode_describe_share_group_offsets_response_with_throttle(&mut zero, &groups, 0).unwrap();
    assert_ne!(
        &with[..],
        &zero[..],
        "v0 ThrottleTimeMs is not always the JSON default 0"
    );
    let mut conv = BytesMut::new();
    encode_describe_share_group_offsets_response(&mut conv, &groups).unwrap();
    assert_eq!(
        &conv[..],
        &zero[..],
        "encode_describe_share_group_offsets_response still writes ThrottleTimeMs 0"
    );
}

#[test]
fn describe_share_group_offsets_response_error_counts_matches_java() {
    // Java 4.1.0 DescribeShareGroupOffsetsResponse.errorCounts:
    // groupLevelErrors is filled only when group.errorCode() != NONE
    // (HashMap.put last-wins on groupId), then every partition
    // errorCode including NONE. Official Java
    // DescribeShareGroupOffsetsResponse.errorCounts (4.1.0; 4.0.0
    // 404 as the current name). There is no top-level errorCode.
    // Java DescribeShareGroupOffsetsResponse has no error() helper.
    // This crate speaks 0. This is not AlterShareGroupOffsets
    // errorCounts / DeleteShareGroupOffsets errorCounts /
    // ShareGroupDescribe errorCounts / OffsetFetch errorCounts.
    assert!(DescribeShareGroupOffsetsResponse::error_counts(&[]).is_empty());
    assert!(
        DescribeShareGroupOffsetsResponse::error_counts(&[DescribedShareGroupOffsets::new(
            "ok", 0
        )])
        .is_empty(),
        "group-level NONE with no partitions is not counted"
    );
    assert_eq!(
        DescribeShareGroupOffsetsResponse::error_counts(&[DescribedShareGroupOffsets::new(
            "gone",
            crate::error::GROUP_ID_NOT_FOUND
        )]),
        HashMap::from([(crate::error::GROUP_ID_NOT_FOUND, 1)])
    );
    let none_part = DescribedShareGroupOffsets {
        group_id: "ok".into(),
        topics: vec![DescribedShareGroupOffsetsTopic {
            topic_name: "t".into(),
            topic_id: [1u8; 16],
            partitions: vec![DescribedShareGroupOffsetsPartition {
                partition_index: 0,
                start_offset: -1,
                leader_epoch: -1,
                error_code: 0,
                error_message: None,
            }],
        }],
        error_code: 0,
        error_message: None,
    };
    assert_eq!(
        DescribeShareGroupOffsetsResponse::error_counts(std::slice::from_ref(&none_part)),
        HashMap::from([(0, 1)]),
        "partition NONE is counted even when the group-level code is NONE"
    );
    let gone_with_part = DescribedShareGroupOffsets {
        group_id: "gone".into(),
        topics: vec![DescribedShareGroupOffsetsTopic {
            topic_name: "t".into(),
            topic_id: [2u8; 16],
            partitions: vec![DescribedShareGroupOffsetsPartition {
                partition_index: 0,
                start_offset: -1,
                leader_epoch: -1,
                error_code: 0,
                error_message: None,
            }],
        }],
        error_code: crate::error::GROUP_ID_NOT_FOUND,
        error_message: None,
    };
    assert_eq!(
        DescribeShareGroupOffsetsResponse::error_counts(std::slice::from_ref(&gone_with_part)),
        HashMap::from([(crate::error::GROUP_ID_NOT_FOUND, 1), (0, 1)])
    );
    let last_wins = vec![
        DescribedShareGroupOffsets {
            group_id: "g".into(),
            topics: vec![DescribedShareGroupOffsetsTopic {
                topic_name: "a".into(),
                topic_id: [3u8; 16],
                partitions: vec![DescribedShareGroupOffsetsPartition {
                    partition_index: 0,
                    start_offset: -1,
                    leader_epoch: -1,
                    error_code: 0,
                    error_message: None,
                }],
            }],
            error_code: crate::error::GROUP_ID_NOT_FOUND,
            error_message: None,
        },
        DescribedShareGroupOffsets {
            group_id: "g".into(),
            topics: vec![DescribedShareGroupOffsetsTopic {
                topic_name: "b".into(),
                topic_id: [4u8; 16],
                partitions: vec![DescribedShareGroupOffsetsPartition {
                    partition_index: 1,
                    start_offset: -1,
                    leader_epoch: -1,
                    error_code: 0,
                    error_message: None,
                }],
            }],
            error_code: crate::error::NOT_COORDINATOR,
            error_message: None,
        },
    ];
    assert_eq!(
        DescribeShareGroupOffsetsResponse::error_counts(&last_wins),
        HashMap::from([(crate::error::NOT_COORDINATOR, 1), (0, 2)]),
        "duplicate groupId last-wins the group-level code; every partition is counted"
    );
    let none_does_not_overwrite = vec![
        DescribedShareGroupOffsets::new("g", crate::error::GROUP_ID_NOT_FOUND),
        DescribedShareGroupOffsets::new("g", 0),
    ];
    assert_eq!(
        DescribeShareGroupOffsetsResponse::error_counts(&none_does_not_overwrite),
        HashMap::from([(crate::error::GROUP_ID_NOT_FOUND, 1)]),
        "group-level NONE does not HashMap.put, so the earlier non-NONE stays"
    );
    let mut resp = BytesMut::new();
    encode_describe_share_group_offsets_response(&mut resp, std::slice::from_ref(&gone_with_part))
        .unwrap();
    let mut cur = &resp[..];
    let (decoded, ..) = decode_describe_share_group_offsets_response(&mut cur).unwrap();
    assert_eq!(
        DescribeShareGroupOffsetsResponse::error_counts(&decoded),
        HashMap::from([(crate::error::GROUP_ID_NOT_FOUND, 1), (0, 1)]),
        "DescribeShareGroupOffsets v0 errorCounts must count group-level non-NONE plus partitions"
    );
    assert!(
        cur.is_empty(),
        "DescribeShareGroupOffsets v0 errorCounts leftover-empty; leftover {} bytes",
        cur.len()
    );
}

#[test]
fn describe_share_group_offsets_response_has_group_error_matches_java() {
    // Java 4.1.0 DescribeShareGroupOffsetsResponse.hasGroupError:
    // groupLevelErrors.containsKey(groupId). The data constructor
    // puts only when group.errorCode() != NONE (HashMap.put
    // last-wins the exception; NONE does not put). Partition-level
    // codes are ignored. Official Java
    // DescribeShareGroupOffsetsResponse.hasGroupError (4.1.0;
    // 4.0.0 404 as the current name). Java groupError returns
    // Throwable (not mapped). Java getErrorDescribedGroup is
    // Request.error_described_group. This crate speaks 0. This is
    // not errorCounts / getErrorResponse / AlterShareGroupOffsets /
    // DeleteShareGroupOffsets.
    assert!(
        !DescribeShareGroupOffsetsResponse::has_group_error(&[], "g"),
        "empty Groups is not hasGroupError"
    );
    assert!(
        !DescribeShareGroupOffsetsResponse::has_group_error(
            &[DescribedShareGroupOffsets::new("g", 0)],
            "g"
        ),
        "group-level NONE is not hasGroupError"
    );
    assert!(
        !DescribeShareGroupOffsetsResponse::has_group_error(
            &[DescribedShareGroupOffsets::new(
                "g",
                crate::error::GROUP_AUTHORIZATION_FAILED
            )],
            "missing"
        ),
        "a missing groupId is not hasGroupError"
    );
    assert!(DescribeShareGroupOffsetsResponse::has_group_error(
        &[DescribedShareGroupOffsets::new(
            "g",
            crate::error::GROUP_AUTHORIZATION_FAILED
        )],
        "g"
    ));
    let first_error_then_none = vec![
        DescribedShareGroupOffsets::new("g", crate::error::GROUP_AUTHORIZATION_FAILED),
        DescribedShareGroupOffsets::new("g", 0),
    ];
    assert!(
        DescribeShareGroupOffsetsResponse::has_group_error(&first_error_then_none, "g"),
        "group-level NONE does not HashMap.put, so the earlier non-NONE still counts"
    );
    let part_err = DescribedShareGroupOffsets {
        group_id: "g".into(),
        topics: vec![DescribedShareGroupOffsetsTopic {
            topic_name: "t".into(),
            topic_id: [5u8; 16],
            partitions: vec![DescribedShareGroupOffsetsPartition {
                partition_index: 0,
                start_offset: -1,
                leader_epoch: -1,
                error_code: crate::error::UNKNOWN_TOPIC_OR_PARTITION,
                error_message: None,
            }],
        }],
        error_code: 0,
        error_message: None,
    };
    assert!(
        !DescribeShareGroupOffsetsResponse::has_group_error(std::slice::from_ref(&part_err), "g"),
        "partition-level error with group-level NONE is not hasGroupError"
    );
    let full = DescribedShareGroupOffsets {
        group_id: "g".into(),
        topics: vec![DescribedShareGroupOffsetsTopic {
            topic_name: "t".into(),
            topic_id: [6u8; 16],
            partitions: vec![DescribedShareGroupOffsetsPartition {
                partition_index: 0,
                start_offset: -1,
                leader_epoch: -1,
                error_code: 0,
                error_message: None,
            }],
        }],
        error_code: crate::error::GROUP_AUTHORIZATION_FAILED,
        error_message: None,
    };
    assert!(DescribeShareGroupOffsetsResponse::has_group_error(
        std::slice::from_ref(&full),
        "g"
    ));
    let mut resp = BytesMut::new();
    encode_describe_share_group_offsets_response(&mut resp, std::slice::from_ref(&full)).unwrap();
    let mut cur = &resp[..];
    let (decoded, ..) = decode_describe_share_group_offsets_response(&mut cur).unwrap();
    assert!(
        DescribeShareGroupOffsetsResponse::has_group_error(&decoded, "g"),
        "DescribeShareGroupOffsets v0 hasGroupError must follow the decoded group-level ErrorCode"
    );
    assert!(
        cur.is_empty(),
        "DescribeShareGroupOffsets v0 hasGroupError leftover-empty; leftover {} bytes",
        cur.len()
    );
}

#[test]
fn describe_share_group_offsets_request_error_response_matches_java() {
    // Java 4.1.0 DescribeShareGroupOffsetsRequest.getErrorResponse:
    // new DescribeShareGroupOffsetsResponse(throttleTimeMs,
    // groupIds(), e). Copies group ids. Topics stay empty.
    // Group-level ErrorCode is Errors.forException. ErrorMessage is
    // exception.getMessage() except UNKNOWN_SERVER_ERROR (English
    // Errors.message); this crate fills the JSON default null.
    // Request Topics are not copied. Official Java
    // DescribeShareGroupOffsetsRequest.getErrorResponse (4.1.0;
    // 4.0.0 404 as the current name). Official Java sets
    // throttleTimeMs from the argument; convenience encode writes
    // 0. Java groupError (Throwable) is not mapped.
    // getErrorDescribedGroup is mapped separately. This crate
    // speaks 0. Group-level ErrorCode
    // is per-group at bytes 8-9 on leftover-empty empty-Topics
    // fixture "g". This is not errorCounts / ListTransactions
    // getErrorResponse / AlterShareGroupOffsets getErrorResponse.
    let err = crate::error::INVALID_REQUEST;
    let empty = DescribeShareGroupOffsetsRequest::error_response(Vec::<String>::new(), err);
    assert!(empty.is_empty(), "empty request copies no groups");
    let mut buf = BytesMut::new();
    encode_describe_share_group_offsets_response(&mut buf, &empty).unwrap();
    let mut cur = buf.as_ref();
    let (decoded, throttle) = decode_describe_share_group_offsets_response(&mut cur).unwrap();
    assert_eq!(decoded, empty);
    assert_eq!(throttle, 0);
    assert!(
        cur.is_empty(),
        "DescribeShareGroupOffsets v0 getErrorResponse leftover-empty; leftover {} bytes",
        cur.len()
    );

    let one = DescribeShareGroupOffsetsRequest::error_response(["g"], err);
    assert_eq!(one, vec![DescribedShareGroupOffsets::new("g", err)]);
    assert!(
        one.first().is_some_and(|g| g.topics.is_empty()),
        "getErrorResponse must not invent Topics"
    );
    assert_eq!(
        one.first().and_then(|g| g.error_message.as_ref()),
        None,
        "getErrorResponse must not invent ErrorMessage"
    );
    buf.clear();
    encode_describe_share_group_offsets_response(&mut buf, &one).unwrap();
    assert_eq!(
        &buf[8..10],
        err.to_be_bytes(),
        "DescribeShareGroupOffsets v0 group-level ErrorCode is at bytes 8-9"
    );
    let mut cur = buf.as_ref();
    let (decoded, throttle) = decode_describe_share_group_offsets_response(&mut cur).unwrap();
    assert_eq!(decoded, one);
    assert_eq!(throttle, 0);
    assert!(
        cur.is_empty(),
        "DescribeShareGroupOffsets v0 getErrorResponse leftover-empty; leftover {} bytes",
        cur.len()
    );

    let two = DescribeShareGroupOffsetsRequest::error_response(["g", "g2"], err);
    assert_eq!(
        two,
        vec![
            DescribedShareGroupOffsets::new("g", err),
            DescribedShareGroupOffsets::new("g2", err),
        ]
    );
    buf.clear();
    encode_describe_share_group_offsets_response(&mut buf, &two).unwrap();
    let mut cur = buf.as_ref();
    let (decoded, throttle) = decode_describe_share_group_offsets_response(&mut cur).unwrap();
    assert_eq!(decoded, two);
    assert_eq!(throttle, 0);
    assert!(
        cur.is_empty(),
        "DescribeShareGroupOffsets v0 getErrorResponse leftover-empty; leftover {} bytes",
        cur.len()
    );

    let mut with = BytesMut::new();
    encode_describe_share_group_offsets_response_with_throttle(&mut with, &one, 3_600_000).unwrap();
    let mut zero = BytesMut::new();
    encode_describe_share_group_offsets_response_with_throttle(&mut zero, &one, 0).unwrap();
    assert_ne!(
        &with[..],
        &zero[..],
        "v0 ThrottleTimeMs is not always the JSON default 0"
    );
    let mut conv = BytesMut::new();
    encode_describe_share_group_offsets_response(&mut conv, &one).unwrap();
    assert_eq!(
        &conv[..],
        &zero[..],
        "error_response convenience encode still writes ThrottleTimeMs 0"
    );
}

#[test]
fn describe_share_group_offsets_request_error_described_group_matches_java() {
    // Java 4.1.0 DescribeShareGroupOffsetsRequest.getErrorDescribedGroup:
    // new DescribeShareGroupOffsetsResponseGroup().setGroupId
    // .setErrorCode(error.code()).setErrorMessage(error.message()).
    // Topics stay empty (JSON default). This crate fills ErrorMessage
    // as the JSON default null, not the English Errors.message.
    // Official Java
    // DescribeShareGroupOffsetsRequest.getErrorDescribedGroup
    // (4.1.0; 4.0.0 404 as the current name). This crate speaks 0.
    // This is not getErrorResponse / hasGroupError /
    // DescribeGroups getErrorDescribedGroupList /
    // ConsumerGroupDescribe getErrorDescribedGroupList /
    // ShareGroupDescribe getErrorDescribedGroupList.
    let err = crate::error::COORDINATOR_LOAD_IN_PROGRESS;
    let one = DescribeShareGroupOffsetsRequest::error_described_group("g", err);
    assert_eq!(one, DescribedShareGroupOffsets::new("g", err));
    assert!(
        one.topics.is_empty(),
        "getErrorDescribedGroup must not invent Topics"
    );
    assert_eq!(
        one.error_message.as_ref(),
        None,
        "getErrorDescribedGroup must not invent ErrorMessage"
    );
    let mut buf = BytesMut::new();
    encode_describe_share_group_offsets_response(&mut buf, std::slice::from_ref(&one)).unwrap();
    assert_eq!(
        &buf[8..10],
        err.to_be_bytes(),
        "DescribeShareGroupOffsets v0 group-level ErrorCode is at bytes 8-9"
    );
    let mut cur = buf.as_ref();
    let (decoded, throttle) = decode_describe_share_group_offsets_response(&mut cur).unwrap();
    assert_eq!(decoded.as_slice(), std::slice::from_ref(&one));
    assert_eq!(throttle, 0);
    assert!(
        DescribeShareGroupOffsetsResponse::has_group_error(&decoded, "g"),
        "getErrorDescribedGroup non-NONE must be hasGroupError"
    );
    assert!(
        cur.is_empty(),
        "DescribeShareGroupOffsets v0 getErrorDescribedGroup leftover-empty; leftover {} bytes",
        cur.len()
    );
    let none = DescribeShareGroupOffsetsRequest::error_described_group("ok", 0);
    assert_eq!(none, DescribedShareGroupOffsets::new("ok", 0));
    assert!(
        !DescribeShareGroupOffsetsResponse::has_group_error(std::slice::from_ref(&none), "ok"),
        "getErrorDescribedGroup NONE is not hasGroupError"
    );
}

#[test]
fn alter_share_group_offsets_request_round_trips() {
    let topics = vec![AlterShareGroupOffsetsTopic {
        topic_name: "orders".into(),
        partitions: vec![
            AlterShareGroupOffsetsPartition::new(0, 10),
            AlterShareGroupOffsetsPartition::new(1, 20),
        ],
    }];
    let mut buf = BytesMut::new();
    encode_alter_share_group_offsets_request(&mut buf, "orders", &topics).unwrap();
    let mut cur = &buf[..];
    let (group_id, decoded) = decode_alter_share_group_offsets_request(&mut cur).unwrap();
    assert!(cur.is_empty());
    assert_eq!(group_id, "orders");
    assert_eq!(decoded, topics);
}

#[test]
fn alter_share_group_offsets_response_round_trips() {
    let response = AlteredShareGroupOffsets {
        throttle_time_ms: 12,
        error_code: 0,
        error_message: Some("altered".into()),
        topics: vec![AlteredShareGroupOffsetsTopic {
            topic_name: "orders".into(),
            topic_id: [0; 16],
            partitions: vec![
                AlteredShareGroupOffsetsPartition {
                    partition_index: 0,
                    error_code: 0,
                    error_message: None,
                },
                AlteredShareGroupOffsetsPartition {
                    partition_index: 1,
                    error_code: 3,
                    error_message: Some("busy".into()),
                },
            ],
        }],
    };
    let mut buf = BytesMut::new();
    encode_alter_share_group_offsets_response(&mut buf, &response).unwrap();
    let mut cur = &buf[..];
    let decoded = decode_alter_share_group_offsets_response(&mut cur).unwrap();
    assert!(cur.is_empty());
    assert_eq!(decoded, response);
}

#[test]
fn alter_share_group_offsets_v0_matches_kafka_protocol_0_18() {
    // Independent encode from kafka-protocol 0.18.0 (client encodes
    // the request; broker encodes the response). Apache JSON api 91
    // validVersions 0, flexibleVersions 0+, listeners broker only.
    // This crate targets v0 (VERSIONS.max). Not copied from
    // ListGroups (top-level ErrorCode at bytes 4-5, different
    // fields after the INT16), ShareGroupDescribe / DescribeGroups
    // / ConsumerGroupDescribe (first-group ErrorCode at bytes 5-6),
    // DeleteGroups (after GroupId at bytes 7-8),
    // DescribeShareGroupOffsets (first-group after GroupId and
    // Topics at bytes 8-9), or DescribeProducers (first-partition
    // ErrorCode at bytes 12-13).
    const REQ: &[u8] = &[0x02, 0x67, 0x01, 0x00];
    const RESP_16: &[u8] = &[0x00, 0x00, 0x00, 0x00, 0x00, 0x10, 0x00, 0x01, 0x00];
    let mut buf = BytesMut::new();
    encode_alter_share_group_offsets_request(&mut buf, "g", &[]).unwrap();
    assert_eq!(&buf[..], REQ);
    let resp = AlteredShareGroupOffsets::new(crate::error::NOT_COORDINATOR);
    buf.clear();
    encode_alter_share_group_offsets_response(&mut buf, &resp).unwrap();
    assert_eq!(&buf[..], RESP_16);
}

#[test]
fn alter_share_group_offsets_v0_roundtrip_is_leftover_empty() {
    let topics = vec![
        AlterShareGroupOffsetsTopic::new(
            "t",
            vec![
                AlterShareGroupOffsetsPartition::new(0, 7),
                AlterShareGroupOffsetsPartition::new(1, 9),
            ],
        ),
        AlterShareGroupOffsetsTopic::new("t2", vec![]),
    ];
    let mut buf = BytesMut::new();
    encode_alter_share_group_offsets_request(&mut buf, "g", &topics).unwrap();
    let mut cur = &buf[..];
    assert_eq!(
        decode_alter_share_group_offsets_request(&mut cur).unwrap(),
        ("g".into(), topics)
    );
    assert!(
        !cur.has_remaining(),
        "AlterShareGroupOffsets v0 request must be leftover-empty"
    );

    let resp = AlteredShareGroupOffsets {
        throttle_time_ms: 0,
        error_code: 0,
        error_message: None,
        topics: vec![AlteredShareGroupOffsetsTopic {
            topic_name: "t".into(),
            topic_id: [0; 16],
            partitions: vec![AlteredShareGroupOffsetsPartition {
                partition_index: 0,
                error_code: 0,
                error_message: None,
            }],
        }],
    };
    buf.clear();
    encode_alter_share_group_offsets_response(&mut buf, &resp).unwrap();
    let mut cur = &buf[..];
    assert_eq!(
        decode_alter_share_group_offsets_response(&mut cur).unwrap(),
        resp
    );
    assert!(
        !cur.has_remaining(),
        "AlterShareGroupOffsets v0 response must be leftover-empty"
    );
}

#[test]
fn alter_share_group_offsets_top_level_error_code_is_at_bytes_4_5() {
    // Official v0 body: throttle INT32, then top-level ErrorCode
    // INT16, then compact nullable ErrorMessage, then compact
    // Responses. Measured independently from Apache
    // AlterShareGroupOffsetsResponse.json and a kafka-protocol
    // 0.18.0 broker encode (`features = ["broker"]`) on leftover-
    // empty fixture group "g" (empty Responses). Do not assume
    // bytes 4-5 from ListGroups / DescribeClientQuotas, bytes 5-6
    // from ShareGroupDescribe / DescribeGroups /
    // ConsumerGroupDescribe, bytes 7-8 from DeleteGroups after
    // GroupId, bytes 8-9 from DescribeShareGroupOffsets first-
    // group, or bytes 12-13 from DescribeProducers. The hop code
    // is this top-level INT16, not the first-partition ErrorCode
    // (bytes 31-32 when leftover-empty topic "t" partition 0 is
    // present).
    let resp = AlteredShareGroupOffsets::new(crate::error::NOT_COORDINATOR);
    let mut buf = BytesMut::new();
    encode_alter_share_group_offsets_response(&mut buf, &resp).unwrap();
    let b4 = buf.get(4).copied().unwrap();
    let b5 = buf.get(5).copied().unwrap();
    assert_eq!(
        i16::from_be_bytes([b4, b5]),
        crate::error::NOT_COORDINATOR,
        "v0 top-level ErrorCode must be the INT16 at bytes 4-5"
    );
    let b6 = buf.get(6).copied().unwrap();
    assert_ne!(
        i16::from_be_bytes([b5, b6]),
        crate::error::NOT_COORDINATOR,
        "v0 ErrorCode is not at ShareGroupDescribe first-group bytes 5-6"
    );
    let b7 = buf.get(7).copied().unwrap();
    let b8 = buf.get(8).copied().unwrap();
    assert_ne!(
        i16::from_be_bytes([b7, b8]),
        crate::error::NOT_COORDINATOR,
        "v0 ErrorCode is not at DeleteGroups after-GroupId bytes 7-8"
    );
    assert!(
        buf.len() < 10,
        "leftover-empty fixture is shorter than DescribeShareGroupOffsets bytes 8-9"
    );
    assert!(
        buf.len() < 14,
        "leftover-empty fixture is shorter than DescribeProducers bytes 12-13"
    );
    let mut cur = &buf[..];
    assert_eq!(
        decode_alter_share_group_offsets_response(&mut cur).unwrap(),
        resp
    );
    assert!(
        !cur.has_remaining(),
        "AlterShareGroupOffsets v0 ErrorCode body must be leftover-empty"
    );

    let with_part = AlteredShareGroupOffsets {
        throttle_time_ms: 0,
        error_code: crate::error::NOT_COORDINATOR,
        error_message: None,
        topics: vec![AlteredShareGroupOffsetsTopic {
            topic_name: "t".into(),
            topic_id: [0; 16],
            partitions: vec![AlteredShareGroupOffsetsPartition {
                partition_index: 0,
                error_code: 0,
                error_message: None,
            }],
        }],
    };
    buf.clear();
    encode_alter_share_group_offsets_response(&mut buf, &with_part).unwrap();
    let b4 = buf.get(4).copied().unwrap();
    let b5 = buf.get(5).copied().unwrap();
    assert_eq!(
        i16::from_be_bytes([b4, b5]),
        crate::error::NOT_COORDINATOR,
        "v0 hop ErrorCode stays the top-level INT16 at bytes 4-5"
    );
    let b31 = buf.get(31).copied().unwrap();
    let b32 = buf.get(32).copied().unwrap();
    assert_eq!(
        i16::from_be_bytes([b31, b32]),
        0,
        "v0 first-partition ErrorCode is the INT16 at bytes 31-32 and is not the hop code"
    );
    let mut cur = &buf[..];
    assert_eq!(
        decode_alter_share_group_offsets_response(&mut cur).unwrap(),
        with_part
    );
    assert!(
        !cur.has_remaining(),
        "AlterShareGroupOffsets v0 first-partition body must be leftover-empty"
    );
}

#[test]
fn alter_share_group_offsets_response_throttle_time_ms_matches_java() {
    // Kafka 4.1.0 AlterShareGroupOffsetsResponse.json ThrottleTimeMs
    // is versions 0+ (INT32 on the spoken v0). Official Java
    // AlterShareGroupOffsetsRequest.getErrorResponse /
    // AlterShareGroupOffsetsResponse.throttleTimeMs set / read it.
    // Encode writes AlteredShareGroupOffsets.throttle_time_ms
    // (JSON default 0; AlteredShareGroupOffsets::new fills 0).
    // This crate speaks v0 only. This is not
    // DescribeShareGroupOffsets / DeleteShareGroupOffsets
    // ThrottleTimeMs.
    let zero = AlteredShareGroupOffsets::new(crate::error::NOT_COORDINATOR);
    let with = AlteredShareGroupOffsets {
        throttle_time_ms: 3_600_000,
        error_code: crate::error::NOT_COORDINATOR,
        error_message: None,
        topics: Vec::new(),
    };
    let mut buf = BytesMut::new();
    encode_alter_share_group_offsets_response(&mut buf, &with).unwrap();
    let mut cur = buf.as_ref();
    let got = decode_alter_share_group_offsets_response(&mut cur).unwrap();
    assert_eq!(got, with);
    assert_eq!(got.throttle_time_ms, 3_600_000);
    assert!(
        cur.is_empty(),
        "AlterShareGroupOffsets v0 ThrottleTimeMs leftover-empty"
    );

    let mut with_buf = BytesMut::new();
    encode_alter_share_group_offsets_response(&mut with_buf, &with).unwrap();
    let mut zero_buf = BytesMut::new();
    encode_alter_share_group_offsets_response(&mut zero_buf, &zero).unwrap();
    assert_ne!(
        &with_buf[..],
        &zero_buf[..],
        "v0 ThrottleTimeMs is not always the JSON default 0"
    );
    assert_eq!(
        zero.throttle_time_ms(),
        0,
        "AlteredShareGroupOffsets::new still fills ThrottleTimeMs 0"
    );
}

#[test]
fn alter_share_group_offsets_response_error_counts_matches_java() {
    // Java 4.1.0 AlterShareGroupOffsetsResponse.errorCounts:
    // updateErrorCounts(map, Errors.forCode(data.errorCode())) then
    // each partition errorCode, including NONE. Official Java
    // AlterShareGroupOffsetsResponse.errorCounts (4.1.0; 4.0.0 404
    // as the current name). Topics have no errorCode. Java
    // AlterShareGroupOffsetsResponse has no error() helper. This
    // crate speaks 0. This is not DeleteShareGroupOffsets
    // errorCounts / DescribeShareGroupOffsets errorCounts /
    // ShareAcknowledge errorCounts / AlterPartitionReassignments
    // errorCounts.
    assert_eq!(
        AlteredShareGroupOffsets::new(0).error_counts(),
        HashMap::from([(0, 1)]),
        "NONE is a singleton 1, not an empty map"
    );
    let full = AlteredShareGroupOffsets {
        throttle_time_ms: 0,
        error_code: crate::error::NOT_COORDINATOR,
        error_message: None,
        topics: vec![AlteredShareGroupOffsetsTopic {
            topic_name: "t".into(),
            topic_id: [7u8; 16],
            partitions: vec![
                AlteredShareGroupOffsetsPartition {
                    partition_index: 0,
                    error_code: 0,
                    error_message: None,
                },
                AlteredShareGroupOffsetsPartition {
                    partition_index: 1,
                    error_code: crate::error::UNKNOWN_TOPIC_OR_PARTITION,
                    error_message: None,
                },
            ],
        }],
    };
    assert_eq!(
        full.error_counts(),
        HashMap::from([
            (crate::error::NOT_COORDINATOR, 1),
            (0, 1),
            (crate::error::UNKNOWN_TOPIC_OR_PARTITION, 1),
        ])
    );
    let mut resp = BytesMut::new();
    encode_alter_share_group_offsets_response(&mut resp, &full).unwrap();
    let mut cur = &resp[..];
    let decoded = decode_alter_share_group_offsets_response(&mut cur).unwrap();
    assert_eq!(
        decoded.error_counts(),
        HashMap::from([
            (crate::error::NOT_COORDINATOR, 1),
            (0, 1),
            (crate::error::UNKNOWN_TOPIC_OR_PARTITION, 1),
        ]),
        "AlterShareGroupOffsets v0 errorCounts must count top-level plus partitions"
    );
    assert!(
        cur.is_empty(),
        "AlterShareGroupOffsets v0 errorCounts leftover-empty; leftover {} bytes",
        cur.len()
    );
}

#[test]
fn alter_share_group_offsets_request_error_response_matches_java() {
    // Java 4.1.0 AlterShareGroupOffsetsRequest.getErrorResponse:
    // Errors.forException then getErrorResponse(throttleTimeMs,
    // error) which setErrorCode / setThrottleTimeMs /
    // setErrorMessage(error.message()). Responses stay empty.
    // Request GroupId / Topics are not copied. Official Java
    // AlterShareGroupOffsetsRequest.getErrorResponse (4.1.0; 4.0.0
    // 404 as the current name). Official Java sets throttleTimeMs
    // from the argument; AlteredShareGroupOffsets::new fills 0.
    // Official Java also sets the English Errors.message; this
    // crate fills the JSON default null. Static overloads
    // getErrorResponse(Errors) / getErrorResponse(short, String)
    // are not mapped. This crate speaks 0. Top-level ErrorCode is
    // at bytes 4-5. This is not errorCounts /
    // DescribeShareGroupOffsets getErrorResponse /
    // DeleteShareGroupOffsets getErrorResponse.
    assert_eq!(
        AlterShareGroupOffsetsRequest::error_response(0),
        AlteredShareGroupOffsets::new(0)
    );
    let err = AlterShareGroupOffsetsRequest::error_response(crate::error::INVALID_REQUEST);
    assert_eq!(
        err,
        AlteredShareGroupOffsets::new(crate::error::INVALID_REQUEST)
    );
    assert_eq!(
        err.error_message, None,
        "getErrorResponse must not invent ErrorMessage"
    );
    assert!(
        err.topics.is_empty(),
        "getErrorResponse must not invent Responses"
    );
    assert_eq!(
        err.throttle_time_ms, 0,
        "AlteredShareGroupOffsets::new still fills ThrottleTimeMs 0"
    );
    let mut resp = BytesMut::new();
    encode_alter_share_group_offsets_response(&mut resp, &err).unwrap();
    assert_eq!(
        &resp[4..6],
        crate::error::INVALID_REQUEST.to_be_bytes(),
        "AlterShareGroupOffsets v0 ErrorCode is at bytes 4-5"
    );
    let mut cur = &resp[..];
    let decoded = decode_alter_share_group_offsets_response(&mut cur).unwrap();
    assert_eq!(decoded, err);
    assert!(
        cur.is_empty(),
        "AlterShareGroupOffsets v0 getErrorResponse leftover-empty; leftover {} bytes",
        cur.len()
    );
    let mut with = err.clone();
    with.throttle_time_ms = 3_600_000;
    let mut with_buf = BytesMut::new();
    encode_alter_share_group_offsets_response(&mut with_buf, &with).unwrap();
    let mut zero_buf = BytesMut::new();
    encode_alter_share_group_offsets_response(&mut zero_buf, &err).unwrap();
    assert_ne!(
        &with_buf[..],
        &zero_buf[..],
        "v0 ThrottleTimeMs is not always the JSON default 0"
    );
    let mut conv = BytesMut::new();
    encode_alter_share_group_offsets_response(&mut conv, &err).unwrap();
    assert_eq!(
        &conv[..],
        &zero_buf[..],
        "error_response still fills ThrottleTimeMs 0"
    );
}

#[test]
fn delete_share_group_offsets_request_round_trips() {
    let topics = vec![
        DeleteShareGroupOffsetsTopic::new("orders"),
        DeleteShareGroupOffsetsTopic::new("payments"),
    ];
    let mut buf = BytesMut::new();
    encode_delete_share_group_offsets_request(&mut buf, "orders", &topics).unwrap();
    let mut cur = &buf[..];
    let (group_id, decoded) = decode_delete_share_group_offsets_request(&mut cur).unwrap();
    assert!(cur.is_empty());
    assert_eq!(group_id, "orders");
    assert_eq!(decoded, topics);
}

#[test]
fn delete_share_group_offsets_response_round_trips() {
    let response = DeletedShareGroupOffsets {
        throttle_time_ms: 12,
        error_code: 0,
        error_message: Some("deleted".into()),
        topics: vec![
            DeletedShareGroupOffsetsTopic {
                topic_name: "orders".into(),
                topic_id: [0; 16],
                error_code: 0,
                error_message: None,
            },
            DeletedShareGroupOffsetsTopic {
                topic_name: "payments".into(),
                topic_id: [1; 16],
                error_code: 3,
                error_message: Some("busy".into()),
            },
        ],
    };
    let mut buf = BytesMut::new();
    encode_delete_share_group_offsets_response(&mut buf, &response).unwrap();
    let mut cur = &buf[..];
    let decoded = decode_delete_share_group_offsets_response(&mut cur).unwrap();
    assert!(cur.is_empty());
    assert_eq!(decoded, response);
}

#[test]
fn delete_share_group_offsets_v0_matches_kafka_protocol_0_18() {
    // Independent encode from kafka-protocol 0.18.0 (client encodes
    // the request; broker encodes the response). Apache JSON api 92
    // validVersions 0, flexibleVersions 0+, listeners broker only.
    // This crate targets v0 (VERSIONS.max). Not copied from
    // AlterShareGroupOffsets / ListGroups (top-level ErrorCode at
    // bytes 4-5, different fields after the INT16),
    // ShareGroupDescribe / DescribeGroups / ConsumerGroupDescribe
    // (first-group ErrorCode at bytes 5-6), DeleteGroups (after
    // GroupId at bytes 7-8), DescribeShareGroupOffsets (first-group
    // after GroupId and Topics at bytes 8-9), or DescribeProducers
    // (first-partition ErrorCode at bytes 12-13).
    const REQ: &[u8] = &[0x02, 0x67, 0x01, 0x00];
    const RESP_16: &[u8] = &[0x00, 0x00, 0x00, 0x00, 0x00, 0x10, 0x00, 0x01, 0x00];
    let mut buf = BytesMut::new();
    encode_delete_share_group_offsets_request(&mut buf, "g", &[]).unwrap();
    assert_eq!(&buf[..], REQ);
    let resp = DeletedShareGroupOffsets::new(crate::error::NOT_COORDINATOR);
    buf.clear();
    encode_delete_share_group_offsets_response(&mut buf, &resp).unwrap();
    assert_eq!(&buf[..], RESP_16);
}

#[test]
fn delete_share_group_offsets_v0_roundtrip_is_leftover_empty() {
    let topics = vec![
        DeleteShareGroupOffsetsTopic::new("t"),
        DeleteShareGroupOffsetsTopic::new("t2"),
    ];
    let mut buf = BytesMut::new();
    encode_delete_share_group_offsets_request(&mut buf, "g", &topics).unwrap();
    let mut cur = &buf[..];
    assert_eq!(
        decode_delete_share_group_offsets_request(&mut cur).unwrap(),
        ("g".into(), topics)
    );
    assert!(
        !cur.has_remaining(),
        "DeleteShareGroupOffsets v0 request must be leftover-empty"
    );

    let resp = DeletedShareGroupOffsets {
        throttle_time_ms: 0,
        error_code: 0,
        error_message: None,
        topics: vec![DeletedShareGroupOffsetsTopic {
            topic_name: "t".into(),
            topic_id: [0; 16],
            error_code: 0,
            error_message: None,
        }],
    };
    buf.clear();
    encode_delete_share_group_offsets_response(&mut buf, &resp).unwrap();
    let mut cur = &buf[..];
    assert_eq!(
        decode_delete_share_group_offsets_response(&mut cur).unwrap(),
        resp
    );
    assert!(
        !cur.has_remaining(),
        "DeleteShareGroupOffsets v0 response must be leftover-empty"
    );
}

#[test]
fn delete_share_group_offsets_top_level_error_code_is_at_bytes_4_5() {
    // Official v0 body: throttle INT32, then top-level ErrorCode
    // INT16, then compact nullable ErrorMessage, then compact
    // Responses. Measured independently from Apache
    // DeleteShareGroupOffsetsResponse.json and a kafka-protocol
    // 0.18.0 broker encode (`features = ["broker"]`) on leftover-
    // empty fixture group "g" (empty Responses). Do not assume
    // bytes 4-5 from AlterShareGroupOffsets / ListGroups /
    // DescribeClientQuotas, bytes 5-6 from ShareGroupDescribe /
    // DescribeGroups / ConsumerGroupDescribe, bytes 7-8 from
    // DeleteGroups after GroupId, bytes 8-9 from
    // DescribeShareGroupOffsets first-group, or bytes 12-13 from
    // DescribeProducers. The hop code is this top-level INT16, not
    // the first-topic ErrorCode (bytes 26-27 when leftover-empty
    // topic "t" is present). This API has no first-partition
    // ErrorCode.
    let resp = DeletedShareGroupOffsets::new(crate::error::NOT_COORDINATOR);
    let mut buf = BytesMut::new();
    encode_delete_share_group_offsets_response(&mut buf, &resp).unwrap();
    let b4 = buf.get(4).copied().unwrap();
    let b5 = buf.get(5).copied().unwrap();
    assert_eq!(
        i16::from_be_bytes([b4, b5]),
        crate::error::NOT_COORDINATOR,
        "v0 top-level ErrorCode must be the INT16 at bytes 4-5"
    );
    let b6 = buf.get(6).copied().unwrap();
    assert_ne!(
        i16::from_be_bytes([b5, b6]),
        crate::error::NOT_COORDINATOR,
        "v0 ErrorCode is not at ShareGroupDescribe first-group bytes 5-6"
    );
    let b7 = buf.get(7).copied().unwrap();
    let b8 = buf.get(8).copied().unwrap();
    assert_ne!(
        i16::from_be_bytes([b7, b8]),
        crate::error::NOT_COORDINATOR,
        "v0 ErrorCode is not at DeleteGroups after-GroupId bytes 7-8"
    );
    assert!(
        buf.len() < 10,
        "leftover-empty fixture is shorter than DescribeShareGroupOffsets bytes 8-9"
    );
    assert!(
        buf.len() < 14,
        "leftover-empty fixture is shorter than DescribeProducers bytes 12-13"
    );
    let mut cur = &buf[..];
    assert_eq!(
        decode_delete_share_group_offsets_response(&mut cur).unwrap(),
        resp
    );
    assert!(
        !cur.has_remaining(),
        "DeleteShareGroupOffsets v0 ErrorCode body must be leftover-empty"
    );

    let with_topic = DeletedShareGroupOffsets {
        throttle_time_ms: 0,
        error_code: crate::error::NOT_COORDINATOR,
        error_message: None,
        topics: vec![DeletedShareGroupOffsetsTopic {
            topic_name: "t".into(),
            topic_id: [0; 16],
            error_code: 0,
            error_message: None,
        }],
    };
    buf.clear();
    encode_delete_share_group_offsets_response(&mut buf, &with_topic).unwrap();
    let b4 = buf.get(4).copied().unwrap();
    let b5 = buf.get(5).copied().unwrap();
    assert_eq!(
        i16::from_be_bytes([b4, b5]),
        crate::error::NOT_COORDINATOR,
        "v0 hop ErrorCode stays the top-level INT16 at bytes 4-5"
    );
    let b26 = buf.get(26).copied().unwrap();
    let b27 = buf.get(27).copied().unwrap();
    assert_eq!(
        i16::from_be_bytes([b26, b27]),
        0,
        "v0 first-topic ErrorCode is the INT16 at bytes 26-27 and is not the hop code"
    );
    let mut cur = &buf[..];
    assert_eq!(
        decode_delete_share_group_offsets_response(&mut cur).unwrap(),
        with_topic
    );
    assert!(
        !cur.has_remaining(),
        "DeleteShareGroupOffsets v0 first-topic body must be leftover-empty"
    );
}

#[test]
fn delete_share_group_offsets_response_throttle_time_ms_matches_java() {
    // Kafka 4.1.0 DeleteShareGroupOffsetsResponse.json ThrottleTimeMs
    // is versions 0+ (INT32 on the spoken v0). Official Java
    // DeleteShareGroupOffsetsRequest.getErrorResponse /
    // DeleteShareGroupOffsetsResponse.throttleTimeMs set / read it.
    // Encode writes DeletedShareGroupOffsets.throttle_time_ms
    // (JSON default 0; DeletedShareGroupOffsets::new fills 0).
    // Official getErrorDeleteResponseData leaves ThrottleTimeMs at
    // the JSON default. This crate speaks v0 only. This is not
    // AlterShareGroupOffsets / DescribeShareGroupOffsets
    // ThrottleTimeMs.
    let zero = DeletedShareGroupOffsets::new(crate::error::NOT_COORDINATOR);
    let with = DeletedShareGroupOffsets {
        throttle_time_ms: 3_600_000,
        error_code: crate::error::NOT_COORDINATOR,
        error_message: None,
        topics: Vec::new(),
    };
    let mut buf = BytesMut::new();
    encode_delete_share_group_offsets_response(&mut buf, &with).unwrap();
    let mut cur = buf.as_ref();
    let got = decode_delete_share_group_offsets_response(&mut cur).unwrap();
    assert_eq!(got, with);
    assert_eq!(got.throttle_time_ms, 3_600_000);
    assert!(
        cur.is_empty(),
        "DeleteShareGroupOffsets v0 ThrottleTimeMs leftover-empty"
    );

    let mut with_buf = BytesMut::new();
    encode_delete_share_group_offsets_response(&mut with_buf, &with).unwrap();
    let mut zero_buf = BytesMut::new();
    encode_delete_share_group_offsets_response(&mut zero_buf, &zero).unwrap();
    assert_ne!(
        &with_buf[..],
        &zero_buf[..],
        "v0 ThrottleTimeMs is not always the JSON default 0"
    );
    assert_eq!(
        zero.throttle_time_ms(),
        0,
        "DeletedShareGroupOffsets::new still fills ThrottleTimeMs 0"
    );
}

#[test]
fn delete_share_group_offsets_response_error_counts_matches_java() {
    // Java 4.1.0 DeleteShareGroupOffsetsResponse.errorCounts:
    // updateErrorCounts(map, Errors.forCode(data.errorCode())) then
    // each topic errorCode, including NONE. Official Java
    // DeleteShareGroupOffsetsResponse.errorCounts (4.1.0; 4.0.0 404
    // as the current name). There is no partition errorCode. Java
    // DeleteShareGroupOffsetsResponse has no error() helper. This
    // crate speaks 0. This is not AlterShareGroupOffsets
    // errorCounts / DescribeShareGroupOffsets errorCounts /
    // OffsetDelete errorCounts / DeleteTopics errorCounts.
    assert_eq!(
        DeletedShareGroupOffsets::new(0).error_counts(),
        HashMap::from([(0, 1)]),
        "NONE is a singleton 1, not an empty map"
    );
    let full = DeletedShareGroupOffsets {
        throttle_time_ms: 0,
        error_code: crate::error::NOT_COORDINATOR,
        error_message: None,
        topics: vec![
            DeletedShareGroupOffsetsTopic {
                topic_name: "ok".into(),
                topic_id: [7u8; 16],
                error_code: 0,
                error_message: None,
            },
            DeletedShareGroupOffsetsTopic {
                topic_name: "gone".into(),
                topic_id: [8u8; 16],
                error_code: crate::error::UNKNOWN_TOPIC_OR_PARTITION,
                error_message: None,
            },
        ],
    };
    assert_eq!(
        full.error_counts(),
        HashMap::from([
            (crate::error::NOT_COORDINATOR, 1),
            (0, 1),
            (crate::error::UNKNOWN_TOPIC_OR_PARTITION, 1),
        ])
    );
    let mut resp = BytesMut::new();
    encode_delete_share_group_offsets_response(&mut resp, &full).unwrap();
    let mut cur = &resp[..];
    let decoded = decode_delete_share_group_offsets_response(&mut cur).unwrap();
    assert_eq!(
        decoded.error_counts(),
        HashMap::from([
            (crate::error::NOT_COORDINATOR, 1),
            (0, 1),
            (crate::error::UNKNOWN_TOPIC_OR_PARTITION, 1),
        ]),
        "DeleteShareGroupOffsets v0 errorCounts must count top-level plus topics"
    );
    assert!(
        cur.is_empty(),
        "DeleteShareGroupOffsets v0 errorCounts leftover-empty; leftover {} bytes",
        cur.len()
    );
}

#[test]
fn delete_share_group_offsets_request_error_response_matches_java() {
    // Java 4.1.0 DeleteShareGroupOffsetsRequest.getErrorResponse:
    // Errors.forException then getErrorResponse(throttleTimeMs,
    // error) which setErrorCode / setThrottleTimeMs /
    // setErrorMessage(error.message()). Responses stay empty.
    // Request GroupId / Topics are not copied. Official Java
    // DeleteShareGroupOffsetsRequest.getErrorResponse (4.1.0; 4.0.0
    // 404 as the current name). Official Java sets throttleTimeMs
    // from the argument; DeletedShareGroupOffsets::new fills 0.
    // Official Java also sets the English Errors.message; this
    // crate fills the JSON default null. Overloads
    // getErrorResponse(int, short, String) /
    // getErrorDeleteResponseData are not mapped. This crate
    // speaks 0. Top-level ErrorCode is at bytes 4-5. This is not
    // errorCounts / AlterShareGroupOffsets getErrorResponse /
    // DescribeShareGroupOffsets getErrorResponse.
    assert_eq!(
        DeleteShareGroupOffsetsRequest::error_response(0),
        DeletedShareGroupOffsets::new(0)
    );
    let err = DeleteShareGroupOffsetsRequest::error_response(crate::error::INVALID_REQUEST);
    assert_eq!(
        err,
        DeletedShareGroupOffsets::new(crate::error::INVALID_REQUEST)
    );
    assert_eq!(
        err.error_message, None,
        "getErrorResponse must not invent ErrorMessage"
    );
    assert!(
        err.topics.is_empty(),
        "getErrorResponse must not invent Responses"
    );
    assert_eq!(
        err.throttle_time_ms, 0,
        "DeletedShareGroupOffsets::new still fills ThrottleTimeMs 0"
    );
    let mut resp = BytesMut::new();
    encode_delete_share_group_offsets_response(&mut resp, &err).unwrap();
    assert_eq!(
        &resp[4..6],
        crate::error::INVALID_REQUEST.to_be_bytes(),
        "DeleteShareGroupOffsets v0 ErrorCode is at bytes 4-5"
    );
    let mut cur = &resp[..];
    let decoded = decode_delete_share_group_offsets_response(&mut cur).unwrap();
    assert_eq!(decoded, err);
    assert!(
        cur.is_empty(),
        "DeleteShareGroupOffsets v0 getErrorResponse leftover-empty; leftover {} bytes",
        cur.len()
    );
    let mut with = err.clone();
    with.throttle_time_ms = 3_600_000;
    let mut with_buf = BytesMut::new();
    encode_delete_share_group_offsets_response(&mut with_buf, &with).unwrap();
    let mut zero_buf = BytesMut::new();
    encode_delete_share_group_offsets_response(&mut zero_buf, &err).unwrap();
    assert_ne!(
        &with_buf[..],
        &zero_buf[..],
        "v0 ThrottleTimeMs is not always the JSON default 0"
    );
    let mut conv = BytesMut::new();
    encode_delete_share_group_offsets_response(&mut conv, &err).unwrap();
    assert_eq!(
        &conv[..],
        &zero_buf[..],
        "error_response still fills ThrottleTimeMs 0"
    );
}
