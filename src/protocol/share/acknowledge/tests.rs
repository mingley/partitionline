use super::super::{ACK_ACCEPT, ACK_REJECT, ACK_RELEASE};
use super::*;

#[test]
fn share_acknowledge_encodes_several_partitions() {
    let mut buf = BytesMut::new();
    encode_share_acknowledge_request(
        &mut buf,
        1,
        "sg",
        "m1",
        2,
        [7u8; 16],
        &[
            (
                0,
                vec![AcknowledgementBatch {
                    first_offset: 1,
                    last_offset: 3,
                    types: vec![ACK_ACCEPT],
                }],
            ),
            (
                1,
                vec![AcknowledgementBatch {
                    first_offset: 8,
                    last_offset: 8,
                    types: vec![ACK_REJECT],
                }],
            ),
        ],
    )
    .unwrap();
    let (_gid, _mid, epoch, acks) = decode_share_acknowledge_request(&mut &buf[..], 1).unwrap();
    assert_eq!(epoch, 2);
    assert_eq!(acks.len(), 2);
    assert_eq!(acks[0].1, 0);
    assert_eq!(acks[1].1, 1);
    assert_eq!(acks[1].2[0].types, vec![ACK_REJECT]);
}
#[test]
fn share_acknowledge_close_session_has_no_topics() {
    let mut buf = BytesMut::new();
    encode_share_acknowledge_request(&mut buf, 1, "sg", "m1", -1, [0u8; 16], &[]).unwrap();
    let (_gid, _mid, epoch, acks) = decode_share_acknowledge_request(&mut &buf[..], 1).unwrap();
    assert_eq!(epoch, -1);
    assert!(acks.is_empty());
}
#[test]
fn share_acknowledge_v0_matches_v1_and_rejects_v3() {
    // Same request/response fields.
    let partitions = [(
        0,
        vec![AcknowledgementBatch {
            first_offset: 0,
            last_offset: 1,
            types: vec![ACK_ACCEPT],
        }],
    )];
    let mut v0 = BytesMut::new();
    encode_share_acknowledge_request(&mut v0, 0, "sg", "m1", 1, [0u8; 16], &partitions).unwrap();
    let mut v1 = BytesMut::new();
    encode_share_acknowledge_request(&mut v1, 1, "sg", "m1", 1, [0u8; 16], &partitions).unwrap();
    assert_eq!(v0.as_ref(), v1.as_ref(), "v0 and v1 request bodies match");
    let mut cur = v0.as_ref();
    let (gid, mid, epoch, acks) = decode_share_acknowledge_request(&mut cur, 0).unwrap();
    assert_eq!((gid.as_str(), mid.as_str(), epoch), ("sg", "m1", 1));
    assert_eq!(acks[0].2[0].types, vec![ACK_ACCEPT]);
    assert!(!cur.has_remaining(), "v0 request has unread bytes");
    let err = encode_share_acknowledge_request(
        &mut BytesMut::new(),
        3,
        "sg",
        "m1",
        1,
        [0u8; 16],
        &partitions,
    )
    .unwrap_err();
    assert!(
        err.to_string().contains("not implemented"),
        "v3 is not spoken, got {err}"
    );
    let mut empty: &[u8] = &[];
    let err = decode_share_acknowledge_request(&mut empty, 3).unwrap_err();
    assert!(
        err.to_string().contains("not implemented"),
        "v3 decode is not spoken, got {err}"
    );
    assert_eq!(crate::protocol::api_keys::pick_version(0, 0, 0, 1), Some(0));
    assert_eq!(crate::protocol::api_keys::pick_version(1, 1, 0, 1), Some(1));
    assert_eq!(crate::protocol::api_keys::pick_version(0, 1, 0, 1), Some(1));
    assert_eq!(crate::protocol::api_keys::pick_version(2, 2, 0, 1), None);

    v0.clear();
    encode_share_acknowledge_response(&mut v0, 0, 0).unwrap();
    v1.clear();
    encode_share_acknowledge_response(&mut v1, 1, 0).unwrap();
    assert_eq!(v0.as_ref(), v1.as_ref(), "v0 and v1 response bodies match");
    let mut cur = v0.as_ref();
    assert_eq!(decode_share_acknowledge_response(&mut cur, 0).unwrap(), 0);
    assert!(!cur.has_remaining(), "v0 response has unread bytes");
    v0.clear();
    let err = encode_share_acknowledge_response(&mut v0, 3, 0).unwrap_err();
    assert!(
        err.to_string().contains("not implemented"),
        "v3 response is not spoken, got {err}"
    );
}
#[test]
fn share_acknowledge_partition_response_reads_every_byte() {
    let err =
        ShareAcknowledgeResponsePartition::partition_response(3, crate::error::UNKNOWN_TOPIC_ID);
    assert_eq!(
        err,
        ShareAcknowledgeResponsePartition {
            partition: 3,
            error_code: crate::error::UNKNOWN_TOPIC_ID,
            error_message: None,
            current_leader_id: 0,
            current_leader_epoch: 0,
        }
    );
    let topics = vec![ShareAcknowledgeResponseTopic {
        topic_id: [7u8; 16],
        partitions: vec![
            ShareAcknowledgeResponsePartition::partition_response(
                0,
                crate::error::UNKNOWN_TOPIC_ID,
            ),
            ShareAcknowledgeResponsePartition::partition_response(
                3,
                crate::error::UNKNOWN_TOPIC_ID,
            ),
        ],
    }];
    for version in [0i16, 1] {
        let mut buf = BytesMut::new();
        encode_share_acknowledge_topics_response(&mut buf, version, 0, &topics).unwrap();
        let mut cur = buf.as_ref();
        let (top, decoded, ..) =
            decode_share_acknowledge_topics_response(&mut cur, version).unwrap();
        assert_eq!(top, 0);
        assert_eq!(decoded, topics);
        assert!(
            !cur.has_remaining(),
            "ShareAcknowledge v{version} partitionResponse {} bytes left over",
            cur.remaining()
        );
        assert_eq!(
            decode_share_acknowledge_response(&mut buf.as_ref(), version).unwrap(),
            0
        );
    }
    let empty: Vec<ShareAcknowledgeResponseTopic> = Vec::new();
    for version in [0i16, 1] {
        let mut via_topics = BytesMut::new();
        encode_share_acknowledge_topics_response(&mut via_topics, version, 0, &empty).unwrap();
        let mut via_empty = BytesMut::new();
        encode_share_acknowledge_response(&mut via_empty, version, 0).unwrap();
        assert_eq!(
            via_topics.as_ref(),
            via_empty.as_ref(),
            "empty Responses matches getErrorResponse encode"
        );
        let mut cur = via_topics.as_ref();
        let (top, decoded, ..) =
            decode_share_acknowledge_topics_response(&mut cur, version).unwrap();
        assert_eq!(top, 0);
        assert_eq!(decoded, empty);
        assert!(
            !cur.has_remaining(),
            "ShareAcknowledge v{version} empty partitionResponse {} bytes left over",
            cur.remaining()
        );
    }
}
#[test]
fn share_acknowledge_response_node_endpoints_matches_java() {
    // Kafka 4.0.0 / 4.1 ShareAcknowledgeResponse.json NodeEndpoints is versions 0+
    // (untagged compact array on every spoken version). v0 and v1 bodies match.
    // Inner layout matches Produce / Fetch / ShareFetch NodeEndpoint.
    let topics = vec![ShareAcknowledgeResponseTopic {
        topic_id: [7u8; 16],
        partitions: vec![ShareAcknowledgeResponsePartition {
            partition: 0,
            error_code: 6,
            error_message: None,
            current_leader_id: 0,
            current_leader_epoch: 0,
        }],
    }];
    let endpoints = [crate::protocol::api::NodeEndpoint {
        node_id: 3,
        host: "h".into(),
        port: 1,
        rack: Some("r".into()),
    }];
    for version in [0_i16, 1] {
        let mut buf = BytesMut::new();
        encode_share_acknowledge_topics_response_with_endpoints(
            &mut buf, version, 0, &topics, &endpoints,
        )
        .unwrap();
        let mut cur = buf.as_ref();
        let (top, got, eps, ..) =
            decode_share_acknowledge_topics_response(&mut cur, version).unwrap();
        assert_eq!(top, 0);
        assert_eq!(got, topics);
        assert_eq!(eps, endpoints);
        assert!(
            cur.is_empty(),
            "ShareAcknowledge v{version} NodeEndpoints has unread bytes"
        );
    }

    let mut with = BytesMut::new();
    encode_share_acknowledge_topics_response_with_endpoints(&mut with, 0, 0, &topics, &endpoints)
        .unwrap();
    let mut empty = BytesMut::new();
    encode_share_acknowledge_topics_response_with_endpoints(&mut empty, 0, 0, &topics, &[])
        .unwrap();
    assert_ne!(
        &with[..],
        &empty[..],
        "ShareAcknowledge NodeEndpoints is not always empty"
    );
    let mut conv = BytesMut::new();
    encode_share_acknowledge_topics_response(&mut conv, 0, 0, &topics).unwrap();
    assert_eq!(
        &conv[..],
        &empty[..],
        "encode_share_acknowledge_topics_response still writes empty NodeEndpoints"
    );

    let mut v1_with = BytesMut::new();
    encode_share_acknowledge_topics_response_with_endpoints(
        &mut v1_with,
        1,
        0,
        &topics,
        &endpoints,
    )
    .unwrap();
    assert_eq!(
        &with[..],
        &v1_with[..],
        "v0 and v1 ShareAcknowledge NodeEndpoints layout match; do not confuse with ShareFetch AcquisitionLockTimeoutMs"
    );
}
#[test]
fn share_acknowledge_response_current_leader_matches_java() {
    // Kafka 4.0.0 / 4.1 ShareAcknowledgeResponse.json partition CurrentLeader is
    // versions 0+ (untagged nested LeaderIdAndEpoch on every spoken version).
    // LeaderId INT32 then LeaderEpoch INT32 then nested tagged fields. Apache
    // ShareAcknowledgeResponse.java has no currentLeader helper. v0 and v1 bodies
    // match.
    let defaults = vec![ShareAcknowledgeResponseTopic {
        topic_id: [7u8; 16],
        partitions: vec![ShareAcknowledgeResponsePartition {
            partition: 0,
            error_code: 6,
            error_message: None,
            current_leader_id: 0,
            current_leader_epoch: 0,
        }],
    }];
    let with_leader = vec![ShareAcknowledgeResponseTopic {
        topic_id: [7u8; 16],
        partitions: vec![ShareAcknowledgeResponsePartition {
            partition: 0,
            error_code: 6,
            error_message: None,
            current_leader_id: 2,
            current_leader_epoch: 7,
        }],
    }];
    for version in [0_i16, 1] {
        let mut buf = BytesMut::new();
        encode_share_acknowledge_topics_response(&mut buf, version, 0, &with_leader).unwrap();
        let mut cur = buf.as_ref();
        let (top, got, ..) = decode_share_acknowledge_topics_response(&mut cur, version).unwrap();
        assert_eq!(top, 0);
        assert_eq!(got, with_leader);
        assert!(
            cur.is_empty(),
            "ShareAcknowledge v{version} CurrentLeader has unread bytes"
        );
    }

    let mut with = BytesMut::new();
    encode_share_acknowledge_topics_response(&mut with, 0, 0, &with_leader).unwrap();
    let mut empty = BytesMut::new();
    encode_share_acknowledge_topics_response(&mut empty, 0, 0, &defaults).unwrap();
    assert_ne!(
        &with[..],
        &empty[..],
        "ShareAcknowledge CurrentLeader is not always 0/0"
    );

    let pr = ShareAcknowledgeResponsePartition::partition_response(0, 6);
    assert_eq!(pr.current_leader_id, 0);
    assert_eq!(pr.current_leader_epoch, 0);
    let mut conv = BytesMut::new();
    encode_share_acknowledge_topics_response(
        &mut conv,
        0,
        0,
        &[ShareAcknowledgeResponseTopic {
            topic_id: [7u8; 16],
            partitions: vec![pr],
        }],
    )
    .unwrap();
    assert_eq!(
        &conv[..],
        &empty[..],
        "partition_response still writes CurrentLeader 0/0"
    );

    let mut v1_with = BytesMut::new();
    encode_share_acknowledge_topics_response(&mut v1_with, 1, 0, &with_leader).unwrap();
    assert_eq!(
        &with[..],
        &v1_with[..],
        "v0 and v1 CurrentLeader layout match; ShareAcknowledge has no AcquisitionLockTimeoutMs"
    );
}
#[test]
fn share_acknowledge_response_error_message_matches_java() {
    // Kafka 4.0.0 / 4.1 ShareAcknowledgeResponse.json partition ErrorMessage is
    // versions 0+ (nullable compact STRING on every spoken version). Apache
    // ShareAcknowledgeResponse.java has no errorMessage helper. v0 and v1 bodies
    // match.
    let defaults = vec![ShareAcknowledgeResponseTopic {
        topic_id: [7u8; 16],
        partitions: vec![ShareAcknowledgeResponsePartition {
            partition: 0,
            error_code: 6,
            error_message: None,
            current_leader_id: 0,
            current_leader_epoch: 0,
        }],
    }];
    let with_msg = vec![ShareAcknowledgeResponseTopic {
        topic_id: [7u8; 16],
        partitions: vec![ShareAcknowledgeResponsePartition {
            partition: 0,
            error_code: 6,
            error_message: Some("e".into()),
            current_leader_id: 0,
            current_leader_epoch: 0,
        }],
    }];
    let with_empty = vec![ShareAcknowledgeResponseTopic {
        topic_id: [7u8; 16],
        partitions: vec![ShareAcknowledgeResponsePartition {
            partition: 0,
            error_code: 6,
            error_message: Some(String::new()),
            current_leader_id: 0,
            current_leader_epoch: 0,
        }],
    }];
    for version in [0_i16, 1] {
        let mut buf = BytesMut::new();
        encode_share_acknowledge_topics_response(&mut buf, version, 0, &with_msg).unwrap();
        let mut cur = buf.as_ref();
        let (top, got, ..) = decode_share_acknowledge_topics_response(&mut cur, version).unwrap();
        assert_eq!(top, 0);
        assert_eq!(got, with_msg);
        assert!(
            cur.is_empty(),
            "ShareAcknowledge v{version} ErrorMessage has unread bytes"
        );
    }

    let mut with = BytesMut::new();
    encode_share_acknowledge_topics_response(&mut with, 0, 0, &with_msg).unwrap();
    let mut empty = BytesMut::new();
    encode_share_acknowledge_topics_response(&mut empty, 0, 0, &defaults).unwrap();
    assert_ne!(
        &with[..],
        &empty[..],
        "ShareAcknowledge ErrorMessage is not always null"
    );

    let mut empty_present = BytesMut::new();
    encode_share_acknowledge_topics_response(&mut empty_present, 0, 0, &with_empty).unwrap();
    assert_ne!(
        &empty_present[..],
        &empty[..],
        "empty-but-present ErrorMessage is not JSON null"
    );
    let mut cur = empty_present.as_ref();
    let (top, got, ..) = decode_share_acknowledge_topics_response(&mut cur, 0).unwrap();
    assert_eq!(top, 0);
    assert_eq!(got, with_empty);
    assert!(cur.is_empty(), "{} bytes left over", cur.len());

    let pr = ShareAcknowledgeResponsePartition::partition_response(0, 6);
    assert!(pr.error_message.is_none());
    let mut conv = BytesMut::new();
    encode_share_acknowledge_topics_response(
        &mut conv,
        0,
        0,
        &[ShareAcknowledgeResponseTopic {
            topic_id: [7u8; 16],
            partitions: vec![pr],
        }],
    )
    .unwrap();
    assert_eq!(
        &conv[..],
        &empty[..],
        "partition_response still writes ErrorMessage null"
    );

    let mut v1_with = BytesMut::new();
    encode_share_acknowledge_topics_response(&mut v1_with, 1, 0, &with_msg).unwrap();
    assert_eq!(
        &with[..],
        &v1_with[..],
        "v0 and v1 ErrorMessage layout match; ShareAcknowledge has no AcquisitionLockTimeoutMs"
    );
}
#[test]
fn share_acknowledge_response_throttle_time_ms_matches_java() {
    // Kafka 4.0.0 / 4.1 ShareAcknowledgeResponse.json ThrottleTimeMs is versions
    // 0+ (INT32 on every spoken version; ignorable). v0 and v1 bodies match.
    let topics = vec![ShareAcknowledgeResponseTopic {
        topic_id: [7u8; 16],
        partitions: vec![ShareAcknowledgeResponsePartition {
            partition: 0,
            error_code: 6,
            error_message: None,
            current_leader_id: 0,
            current_leader_epoch: 0,
        }],
    }];
    for version in [0_i16, 1] {
        let mut buf = BytesMut::new();
        encode_share_acknowledge_topics_response_with_throttle(
            &mut buf, version, 0, &topics, 3_600_000,
        )
        .unwrap();
        let mut cur = buf.as_ref();
        let (top, got, endpoints, throttle, ..) =
            decode_share_acknowledge_topics_response(&mut cur, version).unwrap();
        assert_eq!(top, 0);
        assert_eq!(got, topics);
        assert!(endpoints.is_empty());
        assert_eq!(throttle, 3_600_000);
        assert!(
            cur.is_empty(),
            "ShareAcknowledge v{version} ThrottleTimeMs has unread bytes"
        );
    }

    let mut with = BytesMut::new();
    encode_share_acknowledge_topics_response_with_throttle(&mut with, 0, 0, &topics, 3_600_000)
        .unwrap();
    let mut zero = BytesMut::new();
    encode_share_acknowledge_topics_response_with_throttle(&mut zero, 0, 0, &topics, 0).unwrap();
    assert_ne!(
        &with[..],
        &zero[..],
        "v0 ThrottleTimeMs is not always the JSON default 0"
    );
    let mut conv = BytesMut::new();
    encode_share_acknowledge_topics_response(&mut conv, 0, 0, &topics).unwrap();
    assert_eq!(
        &conv[..],
        &zero[..],
        "encode_share_acknowledge_topics_response still writes ThrottleTimeMs 0"
    );
    let mut endpoints_zero = BytesMut::new();
    encode_share_acknowledge_topics_response_with_endpoints(
        &mut endpoints_zero,
        0,
        0,
        &topics,
        &[],
    )
    .unwrap();
    assert_eq!(
        &endpoints_zero[..],
        &zero[..],
        "encode_share_acknowledge_topics_response_with_endpoints still writes ThrottleTimeMs 0"
    );
    let mut error_enc = BytesMut::new();
    encode_share_acknowledge_response(&mut error_enc, 0, 0).unwrap();
    let mut empty_topics = BytesMut::new();
    encode_share_acknowledge_topics_response_with_throttle(&mut empty_topics, 0, 0, &[], 0)
        .unwrap();
    assert_eq!(
        &error_enc[..],
        &empty_topics[..],
        "encode_share_acknowledge_response still writes ThrottleTimeMs 0"
    );

    let mut v1_with = BytesMut::new();
    encode_share_acknowledge_topics_response_with_throttle(&mut v1_with, 1, 0, &topics, 3_600_000)
        .unwrap();
    assert_eq!(
        &with[..],
        &v1_with[..],
        "v0 and v1 both write ThrottleTimeMs (JSON 0+); ShareAcknowledge has no AcquisitionLockTimeoutMs"
    );
}
#[test]
fn share_acknowledge_request_error_response_matches_java() {
    // Java 4.0 ShareAcknowledgeRequest.getErrorResponse: empty Responses,
    // ThrottleTimeMs from the argument, top-level ErrorCode from the exception.
    check_error_response(0, 16, 3_600_000);
    check_error_response(0, 0, 0);
    check_error_response(1, 16, 3_600_000);
    check_error_response(1, 0, 0);
    let mut named = BytesMut::new();
    ShareAcknowledgeRequest::error_response(&mut named, 0, 16, 0).unwrap();
    let mut conv = BytesMut::new();
    encode_share_acknowledge_response(&mut conv, 0, 16).unwrap();
    assert_eq!(
        &named[..],
        &conv[..],
        "encode_share_acknowledge_response still writes ThrottleTimeMs 0"
    );
    let mut with = BytesMut::new();
    ShareAcknowledgeRequest::error_response(&mut with, 0, 16, 3_600_000).unwrap();
    assert_ne!(
        &with[..],
        &conv[..],
        "getErrorResponse ThrottleTimeMs is not always the JSON default 0"
    );
}
#[test]
fn share_acknowledge_response_top_level_error_message_matches_java() {
    // Kafka 4.0.0 / 4.1 ShareAcknowledgeResponse.json top-level ErrorMessage is
    // versions 0+ (nullable compact STRING on every spoken version). Apache
    // ShareAcknowledgeResponse.java has no errorMessage helper.
    // encode_share_acknowledge_topics_response still writes null. v0 and v1 bodies
    // match.
    let topics = vec![ShareAcknowledgeResponseTopic {
        topic_id: [7u8; 16],
        partitions: vec![ShareAcknowledgeResponsePartition {
            partition: 0,
            error_code: 6,
            error_message: None,
            current_leader_id: 0,
            current_leader_epoch: 0,
        }],
    }];
    let with_part = vec![ShareAcknowledgeResponseTopic {
        topic_id: [7u8; 16],
        partitions: vec![ShareAcknowledgeResponsePartition {
            partition: 0,
            error_code: 6,
            error_message: Some("e".into()),
            current_leader_id: 0,
            current_leader_epoch: 0,
        }],
    }];
    for version in [0_i16, 1] {
        let mut buf = BytesMut::new();
        encode_share_acknowledge_topics_response_with_error_message(
            &mut buf,
            version,
            0,
            &topics,
            Some("e"),
        )
        .unwrap();
        let mut cur = buf.as_ref();
        let (top, got, endpoints, throttle, msg) =
            decode_share_acknowledge_topics_response(&mut cur, version).unwrap();
        assert_eq!(top, 0);
        assert_eq!(got, topics);
        assert!(endpoints.is_empty());
        assert_eq!(throttle, 0);
        assert_eq!(msg.as_deref(), Some("e"));
        assert!(
            cur.is_empty(),
            "ShareAcknowledge v{version} top-level ErrorMessage has unread bytes"
        );
    }

    let mut with = BytesMut::new();
    encode_share_acknowledge_topics_response_with_error_message(
        &mut with,
        0,
        0,
        &topics,
        Some("e"),
    )
    .unwrap();
    let mut empty = BytesMut::new();
    encode_share_acknowledge_topics_response_with_error_message(&mut empty, 0, 0, &topics, None)
        .unwrap();
    assert_ne!(
        &with[..],
        &empty[..],
        "ShareAcknowledge top-level ErrorMessage is not always null"
    );
    let mut conv = BytesMut::new();
    encode_share_acknowledge_topics_response(&mut conv, 0, 0, &topics).unwrap();
    assert_eq!(
        &conv[..],
        &empty[..],
        "encode_share_acknowledge_topics_response still writes top-level ErrorMessage null"
    );

    let mut part_msg = BytesMut::new();
    encode_share_acknowledge_topics_response(&mut part_msg, 0, 0, &with_part).unwrap();
    assert_ne!(
        &with[..],
        &part_msg[..],
        "top-level ErrorMessage is not partition ErrorMessage"
    );

    let mut empty_present = BytesMut::new();
    encode_share_acknowledge_topics_response_with_error_message(
        &mut empty_present,
        0,
        0,
        &topics,
        Some(""),
    )
    .unwrap();
    assert_ne!(
        &empty_present[..],
        &empty[..],
        "empty-but-present top-level ErrorMessage is not JSON null"
    );
    let mut cur = empty_present.as_ref();
    let (top, got, .., msg) = decode_share_acknowledge_topics_response(&mut cur, 0).unwrap();
    assert_eq!(top, 0);
    assert_eq!(got, topics);
    assert_eq!(msg.as_deref(), Some(""));
    assert!(cur.is_empty(), "{} bytes left over", cur.len());

    let mut v1_with = BytesMut::new();
    encode_share_acknowledge_topics_response_with_error_message(
        &mut v1_with,
        1,
        0,
        &topics,
        Some("e"),
    )
    .unwrap();
    assert_eq!(
        &with[..],
        &v1_with[..],
        "v0 and v1 top-level ErrorMessage layout match; ShareAcknowledge has no AcquisitionLockTimeoutMs"
    );
}
#[test]
fn share_acknowledge_response_error_counts_matches_java() {
    assert_eq!(
        ShareAcknowledgeResponse::error_counts(0, &[]),
        HashMap::from([(0, 1)])
    );
    let topics = vec![
        ShareAcknowledgeResponseTopic {
            topic_id: [1u8; 16],
            partitions: vec![
                ShareAcknowledgeResponsePartition::partition_response(0, 0),
                ShareAcknowledgeResponsePartition::partition_response(
                    1,
                    crate::error::UNKNOWN_TOPIC_ID,
                ),
            ],
        },
        ShareAcknowledgeResponseTopic {
            topic_id: [2u8; 16],
            partitions: vec![ShareAcknowledgeResponsePartition::partition_response(0, 0)],
        },
    ];
    assert_eq!(
        ShareAcknowledgeResponse::error_counts(0, &topics),
        HashMap::from([(0, 3), (crate::error::UNKNOWN_TOPIC_ID, 1)])
    );
    let top = ShareAcknowledgeResponse::error_counts(crate::error::GROUP_AUTHORIZATION_FAILED, &[]);
    assert_eq!(
        top,
        HashMap::from([(crate::error::GROUP_AUTHORIZATION_FAILED, 1)])
    );
    let same = ShareAcknowledgeResponse::error_counts(
        crate::error::UNKNOWN_TOPIC_ID,
        &[ShareAcknowledgeResponseTopic {
            topic_id: [3u8; 16],
            partitions: vec![ShareAcknowledgeResponsePartition::partition_response(
                0,
                crate::error::UNKNOWN_TOPIC_ID,
            )],
        }],
    );
    assert_eq!(same, HashMap::from([(crate::error::UNKNOWN_TOPIC_ID, 2)]));
}
#[test]
fn share_acknowledge_response_to_message_matches_java() {
    // Java ShareAcknowledgeResponse.toMessage: LinkedHashMap by
    // topicId, first-seen order, setPartitionIndex from the key.
    // Non-adjacent same topicId still merges.
    assert!(ShareAcknowledgeResponse::to_message(&[]).is_empty());
    let a = [1u8; 16];
    let b = [2u8; 16];
    let body0 = ShareAcknowledgeResponsePartition::partition_response(99, 0);
    let body1 =
        ShareAcknowledgeResponsePartition::partition_response(1, crate::error::UNKNOWN_TOPIC_ID);
    let body2 = ShareAcknowledgeResponsePartition::partition_response(2, 0);
    let grouped = ShareAcknowledgeResponse::to_message(&[
        (a, 0, body0.clone()),
        (b, 1, body1),
        (a, 3, body2),
    ]);
    assert_eq!(
        grouped,
        vec![
            ShareAcknowledgeResponseTopic {
                topic_id: a,
                partitions: vec![
                    ShareAcknowledgeResponsePartition {
                        partition: 0,
                        error_code: 0,
                        error_message: None,
                        current_leader_id: 0,
                        current_leader_epoch: 0,
                    },
                    ShareAcknowledgeResponsePartition {
                        partition: 3,
                        error_code: 0,
                        error_message: None,
                        current_leader_id: 0,
                        current_leader_epoch: 0,
                    },
                ],
            },
            ShareAcknowledgeResponseTopic {
                topic_id: b,
                partitions: vec![ShareAcknowledgeResponsePartition {
                    partition: 1,
                    error_code: crate::error::UNKNOWN_TOPIC_ID,
                    error_message: None,
                    current_leader_id: 0,
                    current_leader_epoch: 0,
                }],
            },
        ]
    );
    assert_eq!(
        grouped
            .first()
            .and_then(|topic| topic.partitions.first())
            .map(|part| part.partition),
        Some(0),
        "setPartitionIndex copies the key partition onto the body"
    );
    assert_eq!(body0.partition, 99);
    for version in [0i16, 1] {
        let mut buf = BytesMut::new();
        encode_share_acknowledge_topics_response(&mut buf, version, 0, &grouped).unwrap();
        let mut cur = buf.as_ref();
        let (top, decoded, ..) =
            decode_share_acknowledge_topics_response(&mut cur, version).unwrap();
        assert_eq!(top, 0);
        assert_eq!(decoded, grouped);
        assert!(
            !cur.has_remaining(),
            "ShareAcknowledge v{version} toMessage {} bytes left over",
            cur.remaining()
        );
    }
}
#[tokio::test(flavor = "current_thread")]
async fn cooperative_share_acknowledge_matches_sync_bytes() {
    let batches = vec![
        AcknowledgementBatch {
            first_offset: 1,
            last_offset: 3,
            types: vec![ACK_ACCEPT],
        },
        AcknowledgementBatch {
            first_offset: 5,
            last_offset: 5,
            types: vec![ACK_REJECT],
        },
    ];
    let renew = vec![AcknowledgementBatch {
        first_offset: 8,
        last_offset: 9,
        types: vec![ACK_RENEW],
    }];
    for version in [0_i16, 1, 2] {
        let mut sync_buf = BytesMut::new();
        let mut coop_buf = BytesMut::new();
        let sync_result = encode_one_share_acknowledge(
            &mut sync_buf,
            version,
            "group",
            "member",
            3,
            &[4; 16],
            1,
            &batches,
        );
        let coop_result = encode_one_share_acknowledge(
            &mut coop_buf,
            version,
            "group",
            "member",
            3,
            &[4; 16],
            1,
            &batches,
        );
        assert_eq!(sync_result.is_ok(), coop_result.is_ok());
        assert_eq!(sync_buf, coop_buf);
        let topics = vec![ShareAckTopic {
            topic_id: [4; 16],
            partitions: vec![(1, batches.clone()), (2, batches.clone())],
        }];
        sync_buf.clear();
        coop_buf.clear();
        let sync_topics =
            encode_share_acknowledge_topics(&mut sync_buf, version, "group", "member", 3, &topics);
        let coop_topics =
            encode_share_acknowledge_topics(&mut coop_buf, version, "group", "member", 3, &topics);
        assert_eq!(sync_topics.is_ok(), coop_topics.is_ok());
        assert_eq!(sync_buf, coop_buf);
        sync_buf.clear();
        coop_buf.clear();
        let sync_renew = encode_one_share_acknowledge(
            &mut sync_buf,
            version,
            "group",
            "member",
            3,
            &[4; 16],
            1,
            &renew,
        );
        let coop_renew = encode_one_share_acknowledge(
            &mut coop_buf,
            version,
            "group",
            "member",
            3,
            &[4; 16],
            1,
            &renew,
        );
        assert_eq!(sync_renew.is_ok(), coop_renew.is_ok());
        assert_eq!(sync_buf, coop_buf);
    }
}
#[test]
fn share_acknowledge_request_for_consumer_matches_java() {
    // Java ShareAcknowledgeRequest.Builder.forConsumer: HashMap by
    // topicId, inner HashMap by partitionIndex.
    // setAcknowledgementBatches replaces (last wins). Empty map is
    // empty Topics. Intervening ids still merge. Topic name is not
    // used.
    assert!(ShareAcknowledgeRequest::for_consumer(std::iter::empty::<(
        [u8; 16],
        i32,
        Vec<AcknowledgementBatch>
    )>())
    .is_empty());
    let a = [1u8; 16];
    let b = [2u8; 16];
    let b0 = AcknowledgementBatch {
        first_offset: 0,
        last_offset: 1,
        types: vec![ACK_ACCEPT],
    };
    let b1 = AcknowledgementBatch {
        first_offset: 2,
        last_offset: 3,
        types: vec![ACK_RELEASE],
    };
    let b2 = AcknowledgementBatch {
        first_offset: 4,
        last_offset: 5,
        types: vec![ACK_REJECT],
    };
    let grouped = ShareAcknowledgeRequest::for_consumer([
        (a, 0, vec![b0.clone()]),
        (b, 1, vec![b1.clone()]),
        (a, 2, vec![b2.clone()]),
    ]);
    assert_eq!(
        grouped,
        vec![
            ShareAckTopic {
                topic_id: a,
                partitions: vec![(0, vec![b0.clone()]), (2, vec![b2.clone()])],
            },
            ShareAckTopic {
                topic_id: b,
                partitions: vec![(1, vec![b1.clone()])],
            },
        ]
    );
    let last_wins =
        ShareAcknowledgeRequest::for_consumer([(a, 0, vec![b0.clone()]), (a, 0, vec![b2.clone()])]);
    assert_eq!(
        last_wins,
        vec![ShareAckTopic {
            topic_id: a,
            partitions: vec![(0, vec![b2.clone()])],
        }]
    );
    let order = ShareAcknowledgeRequest::for_consumer([
        (a, 0, vec![b0]),
        (a, 1, vec![b1.clone()]),
        (a, 0, vec![b2.clone()]),
    ]);
    assert_eq!(
        order,
        vec![ShareAckTopic {
            topic_id: a,
            partitions: vec![(0, vec![b2]), (1, vec![b1])],
        }]
    );
    check_share_ack_for_consumer(0, &grouped);
    check_share_ack_for_consumer(0, &[]);
    check_share_ack_for_consumer(1, &grouped);
    check_share_ack_for_consumer(1, &[]);
}
#[test]
fn one_share_acknowledge_matches_the_topic_encoder() {
    let topic_id = [9u8; 16];
    let batches = [AcknowledgementBatch {
        first_offset: 1,
        last_offset: 3,
        types: vec![ACK_ACCEPT],
    }];
    let topics = [ShareAckTopic {
        topic_id,
        partitions: vec![(0, batches.to_vec())],
    }];
    for version in [0_i16, 1, 2] {
        let mut owned = BytesMut::new();
        encode_share_acknowledge_topics(&mut owned, version, "g", "m", 4, &topics).unwrap();
        let mut borrowed = BytesMut::new();
        encode_one_share_acknowledge(&mut borrowed, version, "g", "m", 4, &topic_id, 0, &batches)
            .unwrap();
        assert_eq!(&owned[..], &borrowed[..], "v{version}");
    }
}
fn check_share_ack_for_consumer(version: i16, topics: &[ShareAckTopic]) {
    let mut buf = BytesMut::new();
    encode_share_acknowledge_topics(&mut buf, version, "g", "m", 1, topics).unwrap();
    let mut cur = buf.as_ref();
    let (gid, mid, epoch, flat) = decode_share_acknowledge_request(&mut cur, version).unwrap();
    assert_eq!(gid, "g");
    assert_eq!(mid, "m");
    assert_eq!(epoch, 1);
    assert_eq!(
        ShareAcknowledgeRequest::for_consumer(flat).as_slice(),
        topics
    );
    let empty = if topics.is_empty() { "empty " } else { "" };
    assert!(
        !cur.has_remaining(),
        "ShareAcknowledge v{version} Builder.forConsumer {empty}{} bytes left over",
        cur.remaining()
    );
}
#[test]
fn share_acknowledge_response_of_matches_java() {
    // Java 4.0 ShareAcknowledgeResponse.of: toMessage(error, throttleTimeMs,
    // iterator, nodeEndpoints). ErrorMessage stays the generated default null.
    // Convenience encode still writes throttle 0 and empty NodeEndpoints.
    let a = [1u8; 16];
    let b = [2u8; 16];
    let body = ShareAcknowledgeResponsePartition::partition_response(99, 0);
    let entries = [
        (a, 0, body.clone()),
        (b, 1, body.clone()),
        (a, 3, body.clone()),
    ];
    let topics = ShareAcknowledgeResponse::to_message(&entries);
    assert_eq!(topics.len(), 2, "non-adjacent same topicId still merges");

    let mut none = BytesMut::new();
    ShareAcknowledgeResponse::of(&mut none, 0, 0, 0, &entries, &[]).unwrap();
    let mut conv = BytesMut::new();
    encode_share_acknowledge_topics_response(&mut conv, 0, 0, &topics).unwrap();
    assert_eq!(none, conv, "of(NONE, 0, empty) matches convenience encode");
    let mut v1_none = BytesMut::new();
    ShareAcknowledgeResponse::of(&mut v1_none, 1, 0, 0, &entries, &[]).unwrap();
    assert_eq!(none, v1_none, "v0 and v1 of bodies match");

    let err = crate::error::GROUP_AUTHORIZATION_FAILED;
    let throttle = 3_600_000;
    for version in [0i16, 1] {
        let mut buf = BytesMut::new();
        ShareAcknowledgeResponse::of(&mut buf, version, err, throttle, &entries, &[]).unwrap();
        let mut cur = buf.as_ref();
        let (error_code, decoded, endpoints, throttle_time_ms, error_message) =
            decode_share_acknowledge_topics_response(&mut cur, version).unwrap();
        assert!(cur.is_empty(), "{} bytes left over", cur.len());
        assert_eq!(decoded, topics);
        assert!(endpoints.is_empty());
        assert_eq!(throttle_time_ms, throttle);
        assert_eq!(error_message, None);
        assert_eq!(error_code, err);
    }

    check_share_acknowledge_of_encode(0, err, throttle, &entries, &[]);
    check_share_acknowledge_of_encode(1, err, throttle, &entries, &[]);
    check_share_acknowledge_of_encode(0, 0, 0, &[], &[]);
    check_share_acknowledge_of_encode(1, 0, 0, &[], &[]);

    let mut of_throttle = BytesMut::new();
    ShareAcknowledgeResponse::of(&mut of_throttle, 1, err, throttle, &entries, &[]).unwrap();
    let mut with_throttle = BytesMut::new();
    encode_share_acknowledge_topics_response_with_throttle(
        &mut with_throttle,
        1,
        err,
        &topics,
        throttle,
    )
    .unwrap();
    assert_eq!(
        of_throttle, with_throttle,
        "of with empty endpoints matches with_throttle"
    );

    let endpoint = NodeEndpoint::new(1, "h", 9092, None);
    let mut of_ep = BytesMut::new();
    ShareAcknowledgeResponse::of(
        &mut of_ep,
        1,
        err,
        0,
        &entries,
        std::slice::from_ref(&endpoint),
    )
    .unwrap();
    check_share_acknowledge_of_encode(1, err, 0, &entries, std::slice::from_ref(&endpoint));
    let mut with_ep = BytesMut::new();
    encode_share_acknowledge_topics_response_with_endpoints(
        &mut with_ep,
        1,
        err,
        &topics,
        std::slice::from_ref(&endpoint),
    )
    .unwrap();
    assert_eq!(of_ep, with_ep, "of with throttle 0 matches with_endpoints");

    let mut of_both = BytesMut::new();
    ShareAcknowledgeResponse::of(
        &mut of_both,
        1,
        err,
        throttle,
        &entries,
        std::slice::from_ref(&endpoint),
    )
    .unwrap();
    check_share_acknowledge_of_encode(0, err, throttle, &entries, std::slice::from_ref(&endpoint));
    check_share_acknowledge_of_encode(1, err, throttle, &entries, std::slice::from_ref(&endpoint));
    assert_ne!(
        of_both, of_throttle,
        "of writes NodeEndpoints from the argument"
    );
    assert_ne!(of_both, of_ep, "of writes ThrottleTimeMs from the argument");
    let mut error_resp = BytesMut::new();
    ShareAcknowledgeRequest::error_response(&mut error_resp, 1, err, throttle).unwrap();
    assert_ne!(
        of_both, error_resp,
        "Request.getErrorResponse writes empty Responses"
    );
}
fn check_share_acknowledge_of_encode(
    version: i16,
    error_code: i16,
    throttle_time_ms: i32,
    entries: &[([u8; 16], i32, ShareAcknowledgeResponsePartition)],
    endpoints: &[NodeEndpoint],
) {
    let mut buf = BytesMut::new();
    ShareAcknowledgeResponse::of(
        &mut buf,
        version,
        error_code,
        throttle_time_ms,
        entries,
        endpoints,
    )
    .unwrap();
    let mut cur = buf.as_ref();
    drop(decode_share_acknowledge_topics_response(&mut cur, version).unwrap());
    assert!(cur.is_empty(), "{} bytes left over", cur.len());
}

fn check_error_response(version: i16, error_code: i16, throttle_time_ms: i32) {
    let mut buf = BytesMut::new();
    ShareAcknowledgeRequest::error_response(&mut buf, version, error_code, throttle_time_ms)
        .unwrap();
    let mut cur = buf.as_ref();
    let (got_error, topics, endpoints, got_throttle, error_message) =
        decode_share_acknowledge_topics_response(&mut cur, version).unwrap();
    assert_eq!(got_error, error_code);
    assert!(topics.is_empty());
    assert!(endpoints.is_empty());
    assert_eq!(got_throttle, throttle_time_ms);
    assert!(error_message.is_none());
    assert!(cur.is_empty(), "{} bytes left over", cur.len());
}
