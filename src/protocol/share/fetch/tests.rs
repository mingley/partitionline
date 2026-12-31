use super::super::{ACK_ACCEPT, ACK_RELEASE};
use super::*;
use crate::protocol::records::Record;

#[test]
fn share_fetch_error_roundtrip() {
    let mut buf = BytesMut::new();
    encode_share_fetch_error(&mut buf, 1, crate::error::INVALID_SHARE_SESSION_EPOCH).unwrap();
    let mut cur = &buf[..];
    let _th = crate::protocol::buf::get_i32(&mut cur).unwrap();
    let err = crate::protocol::buf::get_i16(&mut cur).unwrap();
    assert_eq!(err, crate::error::INVALID_SHARE_SESSION_EPOCH);
}
#[test]
fn share_fetch_error_throttle_time_ms_matches_java() {
    // Kafka 4.1 ShareFetchRequest.getErrorResponse calls
    // ShareFetchResponse.of(error, throttleTimeMs, empty map, empty endpoints, 0).
    // ThrottleTimeMs is JSON 0+ INT32 first field. encode_share_fetch_error still
    // writes 0. v1 AcquisitionLockTimeoutMs stays 0 on this path (Java of last
    // argument), not the success-path 15000. Decode returns the top-level
    // ErrorCode and does not fail on a non-zero code. Empty-Responses v0 != v1
    // (AcquisitionLockTimeoutMs). Top-level ErrorCode is at bytes 4–5.
    let err = crate::error::INVALID_SHARE_SESSION_EPOCH;
    for version in [0_i16, 1] {
        let mut buf = BytesMut::new();
        encode_share_fetch_error_with_throttle(&mut buf, version, err, 3_600_000).unwrap();
        let mut cur = buf.as_ref();
        assert_eq!(crate::protocol::buf::get_i32(&mut cur).unwrap(), 3_600_000);
        assert_eq!(crate::protocol::buf::get_i16(&mut cur).unwrap(), err);
        assert_eq!(
            crate::protocol::buf::get_string(&mut cur, true).unwrap(),
            None
        );
        if version >= 1 {
            assert_eq!(
                crate::protocol::buf::get_i32(&mut cur).unwrap(),
                0,
                "ShareFetch error v1 AcquisitionLockTimeoutMs stays 0"
            );
        }
        assert_eq!(
            crate::protocol::buf::get_array_len(&mut cur, true)
                .unwrap()
                .unwrap_or(0),
            0
        );
        assert_eq!(
            crate::protocol::buf::get_array_len(&mut cur, true)
                .unwrap()
                .unwrap_or(0),
            0
        );
        crate::protocol::buf::skip_tagged_fields(&mut cur).unwrap();
        assert!(
            cur.is_empty(),
            "ShareFetch error v{version} ThrottleTimeMs has unread bytes"
        );
    }

    let mut with = BytesMut::new();
    encode_share_fetch_error_with_throttle(&mut with, 0, err, 3_600_000).unwrap();
    let mut zero = BytesMut::new();
    encode_share_fetch_error_with_throttle(&mut zero, 0, err, 0).unwrap();
    assert_ne!(
        &with[..],
        &zero[..],
        "v0 error ThrottleTimeMs is not always the JSON default 0"
    );
    let mut conv = BytesMut::new();
    encode_share_fetch_error(&mut conv, 0, err).unwrap();
    assert_eq!(
        &conv[..],
        &zero[..],
        "encode_share_fetch_error still writes ThrottleTimeMs 0"
    );
    assert_eq!(
        &with[..4],
        &3_600_000i32.to_be_bytes(),
        "ShareFetch error ThrottleTimeMs is the first field"
    );
    assert_eq!(
        &with[4..6],
        &err.to_be_bytes(),
        "ShareFetch error ErrorCode is at bytes 4–5"
    );

    let mut v1_with = BytesMut::new();
    encode_share_fetch_error_with_throttle(&mut v1_with, 1, err, 3_600_000).unwrap();
    assert_ne!(
        &with[..],
        &v1_with[..],
        "v1 error adds AcquisitionLockTimeoutMs 0 after ErrorMessage"
    );
}
#[test]
fn share_fetch_request_error_response_matches_java() {
    // Java 4.1 ShareFetchRequest.getErrorResponse: empty Responses, ThrottleTimeMs
    // from the argument, top-level ErrorCode from the exception,
    // AcquisitionLockTimeoutMs 0 (Java of last argument).
    let err = crate::error::INVALID_SHARE_SESSION_EPOCH;
    check_share_fetch_error_response(0, err, 3_600_000);
    check_share_fetch_error_response(0, 0, 0);
    check_share_fetch_error_response(1, err, 3_600_000);
    check_share_fetch_error_response(1, 0, 0);
    let mut named = BytesMut::new();
    ShareFetchRequest::error_response(&mut named, 0, err, 0).unwrap();
    let mut conv = BytesMut::new();
    encode_share_fetch_error(&mut conv, 0, err).unwrap();
    assert_eq!(
        &named[..],
        &conv[..],
        "encode_share_fetch_error still writes ThrottleTimeMs 0"
    );
    let mut with = BytesMut::new();
    ShareFetchRequest::error_response(&mut with, 0, err, 3_600_000).unwrap();
    assert_ne!(
        &with[..],
        &conv[..],
        "getErrorResponse ThrottleTimeMs is not always the JSON default 0"
    );
}
fn check_share_fetch_error_response(version: i16, error_code: i16, throttle_time_ms: i32) {
    let mut buf = BytesMut::new();
    ShareFetchRequest::error_response(&mut buf, version, error_code, throttle_time_ms).unwrap();
    let mut cur = buf.as_ref();
    let (topics, endpoints, got_throttle, error_message, lock, got_error) =
        decode_share_fetch_response(&mut cur, version).unwrap();
    assert_eq!(got_error, error_code);
    assert!(topics.is_empty());
    assert!(endpoints.is_empty());
    assert_eq!(got_throttle, throttle_time_ms);
    assert!(error_message.is_none());
    assert_eq!(lock, 0, "Java ShareFetchResponse.of last argument is 0");
    assert!(cur.is_empty(), "{} bytes left over", cur.len());
}
#[test]
fn share_fetch_v0_omits_v1_fields_and_rejects_v3() {
    let req_topics = vec![ShareFetchTopic {
        topic_id: [0u8; 16],
        partitions: vec![ShareFetchPartition {
            partition: 0,
            partition_max_bytes: 1024,
            acknowledgements: vec![],
        }],
    }];
    let mut v0 = BytesMut::new();
    encode_share_fetch_request(&mut v0, 0, "sg", "m1", 0, 10, 1, 1024, 16, &req_topics).unwrap();
    let mut v1 = BytesMut::new();
    encode_share_fetch_request(&mut v1, 1, "sg", "m1", 0, 10, 1, 1024, 16, &req_topics).unwrap();
    assert_ne!(
        v0.as_ref(),
        v1.as_ref(),
        "v0 PartitionMaxBytes and v1 MaxRecords/BatchSize differ on the wire"
    );
    let mut cur = v0.as_ref();
    let (gid, mid, epoch, max_records, got, ..) = decode_share_fetch_request(&mut cur, 0).unwrap();
    assert_eq!(
        (gid.as_str(), mid.as_str(), epoch, max_records),
        ("sg", "m1", 0, 0),
        "v0 omits MaxRecords; decode fills 0"
    );
    assert_eq!(got[0].partitions[0].partition, 0);
    assert_eq!(
        got[0].partitions[0].partition_max_bytes, 1024,
        "v0 stores PartitionMaxBytes"
    );
    assert!(!cur.has_remaining(), "v0 request has unread bytes");
    let err = encode_share_fetch_request(
        &mut BytesMut::new(),
        3,
        "sg",
        "m1",
        0,
        10,
        1,
        1024,
        16,
        &req_topics,
    )
    .unwrap_err();
    assert!(
        err.to_string().contains("not implemented"),
        "v3 is not spoken, got {err}"
    );
    let mut empty: &[u8] = &[];
    let err = decode_share_fetch_request(&mut empty, 3).unwrap_err();
    assert!(
        err.to_string().contains("not implemented"),
        "v3 decode is not spoken, got {err}"
    );
    assert_eq!(crate::protocol::api_keys::pick_version(0, 0, 0, 1), Some(0));
    assert_eq!(crate::protocol::api_keys::pick_version(1, 1, 0, 1), Some(1));
    assert_eq!(crate::protocol::api_keys::pick_version(0, 1, 0, 1), Some(1));
    assert_eq!(crate::protocol::api_keys::pick_version(2, 2, 0, 1), None);

    let resp = vec![ShareFetchedTopic {
        topic_id: [0u8; 16],
        partitions: vec![ShareFetchedPartition {
            partition: 0,
            error_code: 0,
            error_message: None,
            acknowledge_error_code: 0,
            acknowledge_error_message: None,
            current_leader_id: 0,
            current_leader_epoch: 0,
            records: Vec::new(),
            acquired: Vec::new(),
        }],
    }];
    v0.clear();
    encode_share_fetch_response(&mut v0, 0, &resp).unwrap();
    v1.clear();
    encode_share_fetch_response(&mut v1, 1, &resp).unwrap();
    assert_ne!(
        v0.as_ref(),
        v1.as_ref(),
        "v1 AcquisitionLockTimeoutMs is absent on v0"
    );
    let mut cur = v0.as_ref();
    let (decoded, endpoints, ..) = decode_share_fetch_response(&mut cur, 0).unwrap();
    assert_eq!(decoded, resp);
    assert!(endpoints.is_empty());
    assert!(!cur.has_remaining(), "v0 response has unread bytes");
    v0.clear();
    let err = encode_share_fetch_response(&mut v0, 3, &resp).unwrap_err();
    assert!(
        err.to_string().contains("not implemented"),
        "v3 response is not spoken, got {err}"
    );
}
#[test]
fn share_fetch_response_node_endpoints_matches_java() {
    // Kafka 4.0.0 / 4.1 ShareFetchResponse.json NodeEndpoints is versions 0+
    // (untagged compact array on every spoken version). Inner layout matches
    // Produce / Fetch NodeEndpoint.
    let topics = vec![ShareFetchedTopic {
        topic_id: [7u8; 16],
        partitions: vec![ShareFetchedPartition {
            partition: 0,
            error_code: 6,
            error_message: None,
            acknowledge_error_code: 0,
            acknowledge_error_message: None,
            current_leader_id: 0,
            current_leader_epoch: 0,
            records: Vec::new(),
            acquired: Vec::new(),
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
        encode_share_fetch_response_with_endpoints(&mut buf, version, &topics, &endpoints).unwrap();
        let mut cur = buf.as_ref();
        let (got, eps, ..) = decode_share_fetch_response(&mut cur, version).unwrap();
        assert_eq!(got, topics);
        assert_eq!(eps, endpoints);
        assert!(
            cur.is_empty(),
            "ShareFetch v{version} NodeEndpoints has unread bytes"
        );
    }

    let mut with = BytesMut::new();
    encode_share_fetch_response_with_endpoints(&mut with, 0, &topics, &endpoints).unwrap();
    let mut empty = BytesMut::new();
    encode_share_fetch_response_with_endpoints(&mut empty, 0, &topics, &[]).unwrap();
    assert_ne!(
        &with[..],
        &empty[..],
        "ShareFetch NodeEndpoints is not always empty"
    );
    let mut conv = BytesMut::new();
    encode_share_fetch_response(&mut conv, 0, &topics).unwrap();
    assert_eq!(
        &conv[..],
        &empty[..],
        "encode_share_fetch_response still writes empty NodeEndpoints"
    );

    let mut v1_with = BytesMut::new();
    encode_share_fetch_response_with_endpoints(&mut v1_with, 1, &topics, &endpoints).unwrap();
    assert_ne!(
        &with[..],
        &v1_with[..],
        "v0 and v1 NodeEndpoints share compact layout; v1 still adds AcquisitionLockTimeoutMs"
    );
}
#[test]
fn share_fetch_response_current_leader_matches_java() {
    // Kafka 4.0.0 / 4.1 ShareFetchResponse.json partition CurrentLeader is
    // versions 0+ (untagged nested LeaderIdAndEpoch on every spoken version).
    // LeaderId INT32 then LeaderEpoch INT32 then nested tagged fields. Apache
    // ShareFetchResponse.java has no currentLeader helper. This does not start
    // ShareAcknowledge CurrentLeader.
    let defaults = vec![ShareFetchedTopic {
        topic_id: [7u8; 16],
        partitions: vec![ShareFetchedPartition {
            partition: 0,
            error_code: 6,
            error_message: None,
            acknowledge_error_code: 0,
            acknowledge_error_message: None,
            current_leader_id: 0,
            current_leader_epoch: 0,
            records: Vec::new(),
            acquired: Vec::new(),
        }],
    }];
    let with_leader = vec![ShareFetchedTopic {
        topic_id: [7u8; 16],
        partitions: vec![ShareFetchedPartition {
            partition: 0,
            error_code: 6,
            error_message: None,
            acknowledge_error_code: 0,
            acknowledge_error_message: None,
            current_leader_id: 2,
            current_leader_epoch: 7,
            records: Vec::new(),
            acquired: Vec::new(),
        }],
    }];
    for version in [0_i16, 1] {
        let mut buf = BytesMut::new();
        encode_share_fetch_response(&mut buf, version, &with_leader).unwrap();
        let mut cur = buf.as_ref();
        let (got, ..) = decode_share_fetch_response(&mut cur, version).unwrap();
        assert_eq!(got, with_leader);
        assert!(
            cur.is_empty(),
            "ShareFetch v{version} CurrentLeader has unread bytes"
        );
    }

    let mut with = BytesMut::new();
    encode_share_fetch_response(&mut with, 0, &with_leader).unwrap();
    let mut empty = BytesMut::new();
    encode_share_fetch_response(&mut empty, 0, &defaults).unwrap();
    assert_ne!(
        &with[..],
        &empty[..],
        "ShareFetch CurrentLeader is not always 0/0"
    );

    let pr = ShareFetchedPartition::partition_response(0, 6);
    assert_eq!(pr.current_leader_id, 0);
    assert_eq!(pr.current_leader_epoch, 0);
    let mut conv = BytesMut::new();
    encode_share_fetch_response(
        &mut conv,
        0,
        &[ShareFetchedTopic {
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
    encode_share_fetch_response(&mut v1_with, 1, &with_leader).unwrap();
    assert_ne!(
        &with[..],
        &v1_with[..],
        "v0 and v1 CurrentLeader share layout; v1 still adds AcquisitionLockTimeoutMs"
    );
}
#[test]
fn share_fetch_response_error_message_matches_java() {
    // Kafka 4.0.0 / 4.1 ShareFetchResponse.json partition ErrorMessage is versions
    // 0+ (nullable compact STRING on every spoken version). Apache
    // ShareFetchResponse.java has no errorMessage helper. This does not start
    // AcknowledgeErrorCode / AcknowledgeErrorMessage.
    let defaults = vec![ShareFetchedTopic {
        topic_id: [7u8; 16],
        partitions: vec![ShareFetchedPartition {
            partition: 0,
            error_code: 6,
            error_message: None,
            acknowledge_error_code: 0,
            acknowledge_error_message: None,
            current_leader_id: 0,
            current_leader_epoch: 0,
            records: Vec::new(),
            acquired: Vec::new(),
        }],
    }];
    let with_msg = vec![ShareFetchedTopic {
        topic_id: [7u8; 16],
        partitions: vec![ShareFetchedPartition {
            partition: 0,
            error_code: 6,
            error_message: Some("e".into()),
            acknowledge_error_code: 0,
            acknowledge_error_message: None,
            current_leader_id: 0,
            current_leader_epoch: 0,
            records: Vec::new(),
            acquired: Vec::new(),
        }],
    }];
    let with_empty = vec![ShareFetchedTopic {
        topic_id: [7u8; 16],
        partitions: vec![ShareFetchedPartition {
            partition: 0,
            error_code: 6,
            error_message: Some(String::new()),
            acknowledge_error_code: 0,
            acknowledge_error_message: None,
            current_leader_id: 0,
            current_leader_epoch: 0,
            records: Vec::new(),
            acquired: Vec::new(),
        }],
    }];
    for version in [0_i16, 1] {
        let mut buf = BytesMut::new();
        encode_share_fetch_response(&mut buf, version, &with_msg).unwrap();
        let mut cur = buf.as_ref();
        let (got, ..) = decode_share_fetch_response(&mut cur, version).unwrap();
        assert_eq!(got, with_msg);
        assert!(
            cur.is_empty(),
            "ShareFetch v{version} ErrorMessage has unread bytes"
        );
    }

    let mut with = BytesMut::new();
    encode_share_fetch_response(&mut with, 0, &with_msg).unwrap();
    let mut empty = BytesMut::new();
    encode_share_fetch_response(&mut empty, 0, &defaults).unwrap();
    assert_ne!(
        &with[..],
        &empty[..],
        "ShareFetch ErrorMessage is not always null"
    );

    let mut empty_present = BytesMut::new();
    encode_share_fetch_response(&mut empty_present, 0, &with_empty).unwrap();
    assert_ne!(
        &empty_present[..],
        &empty[..],
        "empty-but-present ErrorMessage is not JSON null"
    );
    let mut cur = empty_present.as_ref();
    let (got, ..) = decode_share_fetch_response(&mut cur, 0).unwrap();
    assert_eq!(got, with_empty);
    assert!(cur.is_empty(), "{} bytes left over", cur.len());

    let pr = ShareFetchedPartition::partition_response(0, 6);
    assert!(pr.error_message.is_none());
    let mut conv = BytesMut::new();
    encode_share_fetch_response(
        &mut conv,
        0,
        &[ShareFetchedTopic {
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
    encode_share_fetch_response(&mut v1_with, 1, &with_msg).unwrap();
    assert_ne!(
        &with[..],
        &v1_with[..],
        "v0 and v1 ErrorMessage share compact layout; v1 still adds AcquisitionLockTimeoutMs"
    );
}
#[test]
fn share_fetch_response_acknowledge_error_code_matches_java() {
    // Kafka 4.0.0 / 4.1 ShareFetchResponse.json AcknowledgeErrorCode is versions
    // 0+ (INT16 on every spoken version). Apache ShareFetchResponse.java has no
    // acknowledgeErrorCode helper. errorCounts uses ErrorCode, not
    // AcknowledgeErrorCode. JSON lists INVALID_RECORD_STATE as acknowledge-only.
    // This does not start AcknowledgeErrorMessage.
    let defaults = vec![ShareFetchedTopic {
        topic_id: [7u8; 16],
        partitions: vec![ShareFetchedPartition {
            partition: 0,
            error_code: 6,
            error_message: None,
            acknowledge_error_code: 0,
            acknowledge_error_message: None,
            current_leader_id: 0,
            current_leader_epoch: 0,
            records: Vec::new(),
            acquired: Vec::new(),
        }],
    }];
    let with_ack = vec![ShareFetchedTopic {
        topic_id: [7u8; 16],
        partitions: vec![ShareFetchedPartition {
            partition: 0,
            error_code: 6,
            error_message: None,
            acknowledge_error_code: crate::error::INVALID_RECORD_STATE,
            acknowledge_error_message: None,
            current_leader_id: 0,
            current_leader_epoch: 0,
            records: Vec::new(),
            acquired: Vec::new(),
        }],
    }];
    for version in [0_i16, 1] {
        let mut buf = BytesMut::new();
        encode_share_fetch_response(&mut buf, version, &with_ack).unwrap();
        let mut cur = buf.as_ref();
        let (got, ..) = decode_share_fetch_response(&mut cur, version).unwrap();
        assert_eq!(got, with_ack);
        assert!(
            cur.is_empty(),
            "ShareFetch v{version} AcknowledgeErrorCode has unread bytes"
        );
    }

    let mut with = BytesMut::new();
    encode_share_fetch_response(&mut with, 0, &with_ack).unwrap();
    let mut empty = BytesMut::new();
    encode_share_fetch_response(&mut empty, 0, &defaults).unwrap();
    assert_ne!(
        &with[..],
        &empty[..],
        "ShareFetch AcknowledgeErrorCode is not always 0"
    );

    let pr = ShareFetchedPartition::partition_response(0, 6);
    assert_eq!(pr.acknowledge_error_code, 0);
    let mut conv = BytesMut::new();
    encode_share_fetch_response(
        &mut conv,
        0,
        &[ShareFetchedTopic {
            topic_id: [7u8; 16],
            partitions: vec![pr],
        }],
    )
    .unwrap();
    assert_eq!(
        &conv[..],
        &empty[..],
        "partition_response still writes AcknowledgeErrorCode 0"
    );

    assert_eq!(
        ShareFetchResponse::error_counts(0, &with_ack),
        HashMap::from([(0, 1), (6, 1)]),
        "errorCounts uses ErrorCode, not AcknowledgeErrorCode"
    );

    let mut v1_with = BytesMut::new();
    encode_share_fetch_response(&mut v1_with, 1, &with_ack).unwrap();
    assert_ne!(
        &with[..],
        &v1_with[..],
        "v0 and v1 AcknowledgeErrorCode share layout; v1 still adds AcquisitionLockTimeoutMs"
    );
}
#[test]
fn share_fetch_response_acknowledge_error_message_matches_java() {
    // Kafka 4.0.0 / 4.1 ShareFetchResponse.json AcknowledgeErrorMessage is
    // versions 0+ (nullable compact STRING on every spoken version). Apache
    // ShareFetchResponse.java has no acknowledgeErrorMessage helper. This does not
    // start ShareAcknowledge ErrorMessage.
    let defaults = vec![ShareFetchedTopic {
        topic_id: [7u8; 16],
        partitions: vec![ShareFetchedPartition {
            partition: 0,
            error_code: 6,
            error_message: None,
            acknowledge_error_code: 0,
            acknowledge_error_message: None,
            current_leader_id: 0,
            current_leader_epoch: 0,
            records: Vec::new(),
            acquired: Vec::new(),
        }],
    }];
    let with_msg = vec![ShareFetchedTopic {
        topic_id: [7u8; 16],
        partitions: vec![ShareFetchedPartition {
            partition: 0,
            error_code: 6,
            error_message: None,
            acknowledge_error_code: 0,
            acknowledge_error_message: Some("e".into()),
            current_leader_id: 0,
            current_leader_epoch: 0,
            records: Vec::new(),
            acquired: Vec::new(),
        }],
    }];
    let with_empty = vec![ShareFetchedTopic {
        topic_id: [7u8; 16],
        partitions: vec![ShareFetchedPartition {
            partition: 0,
            error_code: 6,
            error_message: None,
            acknowledge_error_code: 0,
            acknowledge_error_message: Some(String::new()),
            current_leader_id: 0,
            current_leader_epoch: 0,
            records: Vec::new(),
            acquired: Vec::new(),
        }],
    }];
    let with_fetch_msg = vec![ShareFetchedTopic {
        topic_id: [7u8; 16],
        partitions: vec![ShareFetchedPartition {
            partition: 0,
            error_code: 6,
            error_message: Some("e".into()),
            acknowledge_error_code: 0,
            acknowledge_error_message: None,
            current_leader_id: 0,
            current_leader_epoch: 0,
            records: Vec::new(),
            acquired: Vec::new(),
        }],
    }];
    for version in [0_i16, 1] {
        let mut buf = BytesMut::new();
        encode_share_fetch_response(&mut buf, version, &with_msg).unwrap();
        let mut cur = buf.as_ref();
        let (got, ..) = decode_share_fetch_response(&mut cur, version).unwrap();
        assert_eq!(got, with_msg);
        assert!(
            cur.is_empty(),
            "ShareFetch v{version} AcknowledgeErrorMessage has unread bytes"
        );
    }

    let mut with = BytesMut::new();
    encode_share_fetch_response(&mut with, 0, &with_msg).unwrap();
    let mut empty = BytesMut::new();
    encode_share_fetch_response(&mut empty, 0, &defaults).unwrap();
    assert_ne!(
        &with[..],
        &empty[..],
        "ShareFetch AcknowledgeErrorMessage is not always null"
    );

    let mut fetch_msg = BytesMut::new();
    encode_share_fetch_response(&mut fetch_msg, 0, &with_fetch_msg).unwrap();
    assert_ne!(
        &with[..],
        &fetch_msg[..],
        "AcknowledgeErrorMessage is not fetch ErrorMessage"
    );

    let mut empty_present = BytesMut::new();
    encode_share_fetch_response(&mut empty_present, 0, &with_empty).unwrap();
    assert_ne!(
        &empty_present[..],
        &empty[..],
        "empty-but-present AcknowledgeErrorMessage is not JSON null"
    );
    let mut cur = empty_present.as_ref();
    let (got, ..) = decode_share_fetch_response(&mut cur, 0).unwrap();
    assert_eq!(got, with_empty);
    assert!(cur.is_empty(), "{} bytes left over", cur.len());

    let pr = ShareFetchedPartition::partition_response(0, 6);
    assert!(pr.acknowledge_error_message.is_none());
    let mut conv = BytesMut::new();
    encode_share_fetch_response(
        &mut conv,
        0,
        &[ShareFetchedTopic {
            topic_id: [7u8; 16],
            partitions: vec![pr],
        }],
    )
    .unwrap();
    assert_eq!(
        &conv[..],
        &empty[..],
        "partition_response still writes AcknowledgeErrorMessage null"
    );

    let mut v1_with = BytesMut::new();
    encode_share_fetch_response(&mut v1_with, 1, &with_msg).unwrap();
    assert_ne!(
        &with[..],
        &v1_with[..],
        "v0 and v1 AcknowledgeErrorMessage share compact layout; v1 still adds AcquisitionLockTimeoutMs"
    );
}
#[test]
fn share_fetch_response_throttle_time_ms_matches_java() {
    // Kafka 4.0.0 / 4.1 ShareFetchResponse.json ThrottleTimeMs is versions 0+
    // (INT32 on every spoken version).
    let topics = vec![ShareFetchedTopic {
        topic_id: [7u8; 16],
        partitions: vec![ShareFetchedPartition {
            partition: 0,
            error_code: 6,
            error_message: None,
            acknowledge_error_code: 0,
            acknowledge_error_message: None,
            current_leader_id: 0,
            current_leader_epoch: 0,
            records: Vec::new(),
            acquired: Vec::new(),
        }],
    }];
    for version in [0_i16, 1] {
        let mut buf = BytesMut::new();
        encode_share_fetch_response_with_throttle(&mut buf, version, &topics, 3_600_000).unwrap();
        let mut cur = buf.as_ref();
        let (got, endpoints, throttle, ..) =
            decode_share_fetch_response(&mut cur, version).unwrap();
        assert_eq!(got, topics);
        assert!(endpoints.is_empty());
        assert_eq!(throttle, 3_600_000);
        assert!(
            cur.is_empty(),
            "ShareFetch v{version} ThrottleTimeMs has unread bytes"
        );
    }

    let mut with = BytesMut::new();
    encode_share_fetch_response_with_throttle(&mut with, 0, &topics, 3_600_000).unwrap();
    let mut zero = BytesMut::new();
    encode_share_fetch_response_with_throttle(&mut zero, 0, &topics, 0).unwrap();
    assert_ne!(
        &with[..],
        &zero[..],
        "v0 ThrottleTimeMs is not always the JSON default 0"
    );
    let mut conv = BytesMut::new();
    encode_share_fetch_response(&mut conv, 0, &topics).unwrap();
    assert_eq!(
        &conv[..],
        &zero[..],
        "encode_share_fetch_response still writes ThrottleTimeMs 0"
    );
    let mut endpoints_zero = BytesMut::new();
    encode_share_fetch_response_with_endpoints(&mut endpoints_zero, 0, &topics, &[]).unwrap();
    assert_eq!(
        &endpoints_zero[..],
        &zero[..],
        "encode_share_fetch_response_with_endpoints still writes ThrottleTimeMs 0"
    );

    let mut v1_with = BytesMut::new();
    encode_share_fetch_response_with_throttle(&mut v1_with, 1, &topics, 3_600_000).unwrap();
    assert_ne!(
        &with[..],
        &v1_with[..],
        "v0 and v1 both write ThrottleTimeMs (JSON 0+); v1 still adds AcquisitionLockTimeoutMs"
    );
}
#[test]
fn share_fetch_response_top_level_error_message_matches_java() {
    // Kafka 4.0.0 / 4.1 ShareFetchResponse.json top-level ErrorMessage is versions
    // 0+ (nullable compact STRING on every spoken version). Apache
    // ShareFetchResponse.java has no errorMessage helper.
    // encode_share_fetch_response still writes null. Convenience encode of this
    // helper still writes ErrorCode 0.
    let topics = vec![ShareFetchedTopic {
        topic_id: [7u8; 16],
        partitions: vec![ShareFetchedPartition {
            partition: 0,
            error_code: 6,
            error_message: None,
            acknowledge_error_code: 0,
            acknowledge_error_message: None,
            current_leader_id: 0,
            current_leader_epoch: 0,
            records: Vec::new(),
            acquired: Vec::new(),
        }],
    }];
    let with_part = vec![ShareFetchedTopic {
        topic_id: [7u8; 16],
        partitions: vec![ShareFetchedPartition {
            partition: 0,
            error_code: 6,
            error_message: Some("e".into()),
            acknowledge_error_code: 0,
            acknowledge_error_message: None,
            current_leader_id: 0,
            current_leader_epoch: 0,
            records: Vec::new(),
            acquired: Vec::new(),
        }],
    }];
    for version in [0_i16, 1] {
        let mut buf = BytesMut::new();
        encode_share_fetch_response_with_error_message(&mut buf, version, &topics, Some("e"))
            .unwrap();
        let mut cur = buf.as_ref();
        let (got, endpoints, throttle, msg, ..) =
            decode_share_fetch_response(&mut cur, version).unwrap();
        assert_eq!(got, topics);
        assert!(endpoints.is_empty());
        assert_eq!(throttle, 0);
        assert_eq!(msg.as_deref(), Some("e"));
        assert!(
            cur.is_empty(),
            "ShareFetch v{version} top-level ErrorMessage has unread bytes"
        );
    }

    let mut with = BytesMut::new();
    encode_share_fetch_response_with_error_message(&mut with, 0, &topics, Some("e")).unwrap();
    let mut empty = BytesMut::new();
    encode_share_fetch_response_with_error_message(&mut empty, 0, &topics, None).unwrap();
    assert_ne!(
        &with[..],
        &empty[..],
        "ShareFetch top-level ErrorMessage is not always null"
    );
    let mut conv = BytesMut::new();
    encode_share_fetch_response(&mut conv, 0, &topics).unwrap();
    assert_eq!(
        &conv[..],
        &empty[..],
        "encode_share_fetch_response still writes top-level ErrorMessage null"
    );

    let mut part_msg = BytesMut::new();
    encode_share_fetch_response(&mut part_msg, 0, &with_part).unwrap();
    assert_ne!(
        &with[..],
        &part_msg[..],
        "top-level ErrorMessage is not partition ErrorMessage"
    );

    let mut empty_present = BytesMut::new();
    encode_share_fetch_response_with_error_message(&mut empty_present, 0, &topics, Some(""))
        .unwrap();
    assert_ne!(
        &empty_present[..],
        &empty[..],
        "empty-but-present top-level ErrorMessage is not JSON null"
    );
    let mut cur = empty_present.as_ref();
    let (got, .., msg, _, _) = decode_share_fetch_response(&mut cur, 0).unwrap();
    assert_eq!(got, topics);
    assert_eq!(msg.as_deref(), Some(""));
    assert!(cur.is_empty(), "{} bytes left over", cur.len());

    let mut v1_with = BytesMut::new();
    encode_share_fetch_response_with_error_message(&mut v1_with, 1, &topics, Some("e")).unwrap();
    assert_ne!(
        &with[..],
        &v1_with[..],
        "v0 and v1 top-level ErrorMessage share compact layout; v1 still adds AcquisitionLockTimeoutMs"
    );
}
#[test]
fn share_fetch_response_acquisition_lock_timeout_ms_matches_java() {
    // Kafka 4.1 ShareFetchResponse.json AcquisitionLockTimeoutMs is versions 1+
    // (INT32 after ErrorMessage). Kafka 4.1.0 JSON has no default; generated Java
    // int32 default is 0. v0 omits even when the body is non-zero and decode fills
    // 0. Error-path encode still writes 0 (Java of last argument). Decode returns
    // the top-level ErrorCode and does not fail on a non-zero code.
    let topics = vec![ShareFetchedTopic {
        topic_id: [7u8; 16],
        partitions: vec![ShareFetchedPartition {
            partition: 0,
            error_code: 6,
            error_message: None,
            acknowledge_error_code: 0,
            acknowledge_error_message: None,
            current_leader_id: 0,
            current_leader_epoch: 0,
            records: Vec::new(),
            acquired: Vec::new(),
        }],
    }];
    for version in [0_i16, 1] {
        let mut buf = BytesMut::new();
        encode_share_fetch_response_with_acquisition_lock_timeout(
            &mut buf, version, &topics, 3_600_000,
        )
        .unwrap();
        let mut cur = buf.as_ref();
        let (got, endpoints, throttle, msg, lock, ..) =
            decode_share_fetch_response(&mut cur, version).unwrap();
        assert_eq!(got, topics);
        assert!(endpoints.is_empty());
        assert_eq!(throttle, 0);
        assert_eq!(msg, None);
        if version >= 1 {
            assert_eq!(lock, 3_600_000);
        } else {
            assert_eq!(
                lock, 0,
                "ShareFetch v{version} omits AcquisitionLockTimeoutMs even when the body has a non-zero value"
            );
        }
        assert!(
            cur.is_empty(),
            "ShareFetch v{version} AcquisitionLockTimeoutMs has unread bytes"
        );
    }

    let mut v0_with = BytesMut::new();
    encode_share_fetch_response_with_acquisition_lock_timeout(&mut v0_with, 0, &topics, 3_600_000)
        .unwrap();
    let mut v0_zero = BytesMut::new();
    encode_share_fetch_response_with_acquisition_lock_timeout(&mut v0_zero, 0, &topics, 0).unwrap();
    assert_eq!(
        &v0_with[..],
        &v0_zero[..],
        "v0 omits AcquisitionLockTimeoutMs even when the body has a non-zero value"
    );
    let mut conv_v0 = BytesMut::new();
    encode_share_fetch_response(&mut conv_v0, 0, &topics).unwrap();
    assert_eq!(
        &conv_v0[..],
        &v0_zero[..],
        "encode_share_fetch_response v0 has no AcquisitionLockTimeoutMs"
    );

    let mut with = BytesMut::new();
    encode_share_fetch_response_with_acquisition_lock_timeout(&mut with, 1, &topics, 3_600_000)
        .unwrap();
    let mut zero = BytesMut::new();
    encode_share_fetch_response_with_acquisition_lock_timeout(&mut zero, 1, &topics, 0).unwrap();
    assert_ne!(
        &with[..],
        &zero[..],
        "v1 AcquisitionLockTimeoutMs is not always the generated Java default 0"
    );
    let mut conv = BytesMut::new();
    encode_share_fetch_response(&mut conv, 1, &topics).unwrap();
    let mut fifteen = BytesMut::new();
    encode_share_fetch_response_with_acquisition_lock_timeout(&mut fifteen, 1, &topics, 15_000)
        .unwrap();
    assert_eq!(
        &conv[..],
        &fifteen[..],
        "encode_share_fetch_response still writes AcquisitionLockTimeoutMs 15000"
    );
    assert_ne!(
        &conv[..],
        &with[..],
        "encode_share_fetch_response still writes 15000, not the helper value"
    );
    let mut endpoints_fifteen = BytesMut::new();
    encode_share_fetch_response_with_endpoints(&mut endpoints_fifteen, 1, &topics, &[]).unwrap();
    assert_eq!(
        &endpoints_fifteen[..],
        &fifteen[..],
        "encode_share_fetch_response_with_endpoints still writes AcquisitionLockTimeoutMs 15000"
    );
    let mut throttle_zero = BytesMut::new();
    encode_share_fetch_response_with_throttle(&mut throttle_zero, 1, &topics, 0).unwrap();
    assert_eq!(
        &throttle_zero[..],
        &fifteen[..],
        "encode_share_fetch_response_with_throttle still writes AcquisitionLockTimeoutMs 15000"
    );

    let mut throttle_same = BytesMut::new();
    encode_share_fetch_response_with_throttle(&mut throttle_same, 1, &topics, 3_600_000).unwrap();
    assert_ne!(
        &with[..],
        &throttle_same[..],
        "AcquisitionLockTimeoutMs is not ThrottleTimeMs"
    );
    assert_eq!(
        &with[..4],
        &0i32.to_be_bytes(),
        "ShareFetch success-path ThrottleTimeMs stays 0 on this helper"
    );
    assert_eq!(
        &with[4..6],
        &0i16.to_be_bytes(),
        "ShareFetch success-path ErrorCode stays 0"
    );
    assert_eq!(
        with[6], 0,
        "ShareFetch success-path ErrorMessage stays null (compact)"
    );
    assert_eq!(
        &with[7..11],
        &3_600_000i32.to_be_bytes(),
        "ShareFetch v1 AcquisitionLockTimeoutMs is after ErrorMessage"
    );
    assert_ne!(
        &v0_with[..],
        &with[..],
        "v1 adds AcquisitionLockTimeoutMs after ErrorMessage"
    );
}
#[test]
fn a_second_share_fetch_response_reuses_its_shells() {
    let topics = vec![ShareFetchedTopic {
        topic_id: [7u8; 16],
        partitions: vec![ShareFetchedPartition {
            partition: 3,
            error_code: 0,
            error_message: None,
            acknowledge_error_code: 0,
            acknowledge_error_message: None,
            current_leader_id: 0,
            current_leader_epoch: 0,
            records: Vec::new(),
            acquired: vec![AcquiredRange {
                first_offset: 1,
                last_offset: 4,
                delivery_count: 1,
            }],
        }],
    }];
    let mut buf = BytesMut::new();
    encode_share_fetch_response(&mut buf, 1, &topics).unwrap();
    let bytes = buf.freeze();
    let mut first_cur = bytes.clone();
    let ((first, _, _, _, _, _), _, spare) =
        decode_share_fetch_response_reusing(&mut first_cur, 1, usize::MAX, Vec::new()).unwrap();
    assert!(spare.is_empty());
    assert!(first_cur.is_empty());
    assert_eq!(first, topics);
    let topics_ptr = first.as_ptr();
    let parts_ptr = first.first().map(|topic| topic.partitions.as_ptr());
    let acquired_ptr = first
        .first()
        .and_then(|topic| topic.partitions.first())
        .map(|part| part.acquired.as_ptr());
    let mut second_cur = bytes.clone();
    let ((second, _, _, _, _, _), _, spare) =
        decode_share_fetch_response_reusing(&mut second_cur, 1, usize::MAX, first).unwrap();
    assert!(spare.is_empty());
    assert_eq!(second, topics);
    assert_eq!(second.as_ptr(), topics_ptr);
    assert_eq!(
        second.first().map(|topic| topic.partitions.as_ptr()),
        parts_ptr
    );
    assert_eq!(
        second
            .first()
            .and_then(|topic| topic.partitions.first())
            .map(|part| part.acquired.as_ptr()),
        acquired_ptr
    );
    let mut empty = BytesMut::new();
    encode_share_fetch_response(&mut empty, 1, &[]).unwrap();
    let mut empty_cur = empty.freeze();
    let ((decoded, _, _, _, _, _), _, kept) =
        decode_share_fetch_response_reusing(&mut empty_cur, 1, usize::MAX, second).unwrap();
    assert!(decoded.is_empty());
    assert_eq!(decoded.capacity(), 0);
    assert_eq!(kept.as_ptr(), topics_ptr);
    assert_eq!(
        kept.first().map(|topic| topic.partitions.as_ptr()),
        parts_ptr
    );
    assert_eq!(
        kept.first()
            .and_then(|topic| topic.partitions.first())
            .map(|part| part.acquired.as_ptr()),
        acquired_ptr
    );
    let mut limited = bytes.clone();
    let err = decode_share_fetch_response_with_limit(&mut limited, 1, 0)
        .expect_err("a zero budget cannot hold a topic");
    assert!(
        err.to_string()
            .contains("ShareFetch decoded-record budget exceeded"),
        "{err}"
    );
}
#[test]
fn a_second_share_fetch_response_reuses_its_record_list() {
    let topics = vec![ShareFetchedTopic {
        topic_id: [7u8; 16],
        partitions: vec![ShareFetchedPartition {
            partition: 3,
            error_code: 0,
            error_message: None,
            acknowledge_error_code: 0,
            acknowledge_error_message: None,
            current_leader_id: 0,
            current_leader_epoch: 0,
            records: vec![RecordBatch::from_records(vec![Record {
                offset: 4,
                timestamp: 9,
                key: None,
                value: Some(Bytes::from_static(b"s")),
                headers: Vec::new(),
            }])],
            acquired: vec![AcquiredRange {
                first_offset: 4,
                last_offset: 4,
                delivery_count: 1,
            }],
        }],
    }];
    let mut buf = BytesMut::new();
    encode_share_fetch_response(&mut buf, 1, &topics).unwrap();
    let bytes = buf.freeze();
    let mut first_cur = bytes.clone();
    let ((mut first, _, _, _, _, _), _, _) =
        decode_share_fetch_response_reusing(&mut first_cur, 1, usize::MAX, Vec::new()).unwrap();
    assert_eq!(first, topics);
    let list_ptr = first
        .first()
        .and_then(|topic| topic.partitions.first())
        .and_then(|part| part.records.first())
        .map(|batch| batch.records.as_ptr());
    for topic in &mut first {
        for part in &mut topic.partitions {
            for batch in &mut part.records {
                batch.records.clear();
            }
        }
    }
    let mut second_cur = bytes.clone();
    let ((second, _, _, _, _, _), _, _) =
        decode_share_fetch_response_reusing(&mut second_cur, 1, usize::MAX, first).unwrap();
    assert_eq!(second, topics);
    assert_eq!(
        second
            .first()
            .and_then(|topic| topic.partitions.first())
            .and_then(|part| part.records.first())
            .map(|batch| batch.records.as_ptr()),
        list_ptr
    );
}
#[test]
fn small_share_record_sets_reserve_once_before_decoding_and_reuse() {
    let batch = RecordBatch::from_records(vec![Record {
        offset: 0,
        timestamp: 1,
        key: None,
        value: Some(Bytes::from_static(b"s")),
        headers: Vec::new(),
    }]);
    let mut encoded = BytesMut::new();
    for _ in 0..5 {
        records::encode_record_batch(&mut encoded, &batch).unwrap();
    }
    let encoded = encoded.freeze();
    for (capacity, occupied) in [(0, 0), (2, 0), (4, 1), (8, 0)] {
        let mut batches = Vec::with_capacity(capacity);
        for _ in 0..occupied {
            batches.push(batch.clone());
        }
        reserve_small_share_batch_list(&encoded, &mut batches, usize::MAX).unwrap();
        assert!(batches.capacity() >= 5);
        let pointer = batches.as_ptr();
        let capacity = batches.capacity();
        for _ in 0..2 {
            let mut cursor = encoded.clone();
            let mut remaining = records::DEFAULT_MAX_RECORD_BATCH_DECODE_BYTES;
            let mut used = 0;
            consume_share_batches(&mut cursor, &mut remaining, &mut batches, &mut used).unwrap();
            assert_eq!(used, 5);
            assert_eq!(batches.len(), 5);
            assert_eq!(batches.as_ptr(), pointer);
            assert_eq!(batches.capacity(), capacity);
            assert!(batches.iter().all(|decoded| decoded == &batch));
            reserve_small_share_batch_list(&encoded, &mut batches, usize::MAX).unwrap();
        }
    }
}
#[test]
fn share_batch_hints_remain_bounded_and_preserve_first_crc_error() {
    let batch = RecordBatch::from_records(vec![Record {
        offset: 0,
        timestamp: 1,
        key: None,
        value: Some(Bytes::from_static(b"s")),
        headers: Vec::new(),
    }]);
    let mut encoded = BytesMut::new();
    records::encode_record_batch(&mut encoded, &batch).unwrap();
    let one = encoded.freeze();
    let mut many = BytesMut::new();
    for _ in 0..257 {
        many.extend_from_slice(&one);
    }
    let many = many.freeze();
    let mut batches = Vec::new();
    reserve_small_share_batch_list(&many, &mut batches, usize::MAX).unwrap();
    assert_eq!(batches.capacity(), 0);
    let too_large = Bytes::from(vec![0; 64 * 1024 + 1]);
    reserve_small_share_batch_list(&too_large, &mut batches, usize::MAX).unwrap();
    assert_eq!(batches.capacity(), 0);
    reserve_small_share_batch_list(&one, &mut batches, 0).unwrap();
    assert_eq!(batches.capacity(), 0);

    let mut malformed = one.to_vec();
    *malformed.last_mut().unwrap() ^= 1;
    malformed.extend_from_slice(&[0; 8]);
    malformed.extend_from_slice(&(-1_i32).to_be_bytes());
    let malformed = Bytes::from(malformed);
    reserve_small_share_batch_list(&malformed, &mut batches, usize::MAX).unwrap();
    assert_eq!(batches.capacity(), 0);
    let expected = records::decode_record_batch(&mut malformed.clone()).unwrap_err();
    let mut cursor = malformed;
    let mut remaining = records::DEFAULT_MAX_RECORD_BATCH_DECODE_BYTES;
    let mut used = 0;
    let actual =
        consume_share_batches(&mut cursor, &mut remaining, &mut batches, &mut used).unwrap_err();
    assert_eq!(actual.to_string(), expected.to_string());
    assert!(actual
        .to_string()
        .contains("Record is corrupt (stored crc ="));
}
#[test]
fn a_share_fetch_with_several_batches_sizes_the_batch_list_once() {
    let batch = || {
        RecordBatch::from_records(vec![Record {
            offset: 0,
            timestamp: 1,
            key: None,
            value: Some(Bytes::from_static(b"s")),
            headers: Vec::new(),
        }])
    };
    let topics = vec![ShareFetchedTopic {
        topic_id: [7u8; 16],
        partitions: vec![ShareFetchedPartition {
            partition: 3,
            error_code: 0,
            error_message: None,
            acknowledge_error_code: 0,
            acknowledge_error_message: None,
            current_leader_id: 0,
            current_leader_epoch: 0,
            records: vec![batch(), batch(), batch(), batch(), batch()],
            acquired: Vec::new(),
        }],
    }];
    let mut buf = BytesMut::new();
    encode_share_fetch_response(&mut buf, 1, &topics).unwrap();
    let mut cur = buf.freeze();
    let ((decoded, _, _, _, _, _), _, _) =
        decode_share_fetch_response_reusing(&mut cur, 1, usize::MAX, Vec::new()).unwrap();
    let batches = decoded
        .first()
        .and_then(|topic| topic.partitions.first())
        .map(|part| &part.records)
        .expect("batches");
    assert_eq!(batches.len(), 5);
    assert_eq!(
        batches.capacity(),
        Vec::<RecordBatch>::with_capacity(5).capacity()
    );
}
#[test]
fn share_fetch_response_error_code_matches_java() {
    // Kafka 4.1 ShareFetchResponse.json ErrorCode is versions 0+ (INT16 after
    // ThrottleTimeMs). JSON default is 0. Decode returns it and does not fail on a
    // non-zero code. v1 AcquisitionLockTimeoutMs stays 15000 on this helper;
    // error-path encode still writes 0 (Java of last argument) and empty
    // Responses.
    let err = crate::error::INVALID_SHARE_SESSION_EPOCH;
    let topics = vec![ShareFetchedTopic {
        topic_id: [7u8; 16],
        partitions: vec![ShareFetchedPartition {
            partition: 0,
            error_code: 6,
            error_message: None,
            acknowledge_error_code: 0,
            acknowledge_error_message: None,
            current_leader_id: 0,
            current_leader_epoch: 0,
            records: Vec::new(),
            acquired: Vec::new(),
        }],
    }];
    for version in [0_i16, 1] {
        let mut buf = BytesMut::new();
        encode_share_fetch_response_with_error_code(&mut buf, version, &topics, err).unwrap();
        let mut cur = buf.as_ref();
        let (got, endpoints, throttle, msg, lock, error_code) =
            decode_share_fetch_response(&mut cur, version).unwrap();
        assert_eq!(got, topics);
        assert!(endpoints.is_empty());
        assert_eq!(throttle, 0);
        assert_eq!(msg, None);
        if version >= 1 {
            assert_eq!(lock, 15_000);
        } else {
            assert_eq!(lock, 0);
        }
        assert_eq!(error_code, err);
        assert_ne!(
            error_code, 6,
            "top-level ErrorCode is not partition ErrorCode"
        );
        assert!(
            cur.is_empty(),
            "ShareFetch v{version} ErrorCode has unread bytes"
        );
    }

    let mut with = BytesMut::new();
    encode_share_fetch_response_with_error_code(&mut with, 0, &topics, err).unwrap();
    let mut zero = BytesMut::new();
    encode_share_fetch_response_with_error_code(&mut zero, 0, &topics, 0).unwrap();
    assert_ne!(
        &with[..],
        &zero[..],
        "v0 ErrorCode is not always the JSON default 0"
    );
    let mut conv = BytesMut::new();
    encode_share_fetch_response(&mut conv, 0, &topics).unwrap();
    assert_eq!(
        &conv[..],
        &zero[..],
        "encode_share_fetch_response still writes ErrorCode 0"
    );
    let mut lock_zero = BytesMut::new();
    encode_share_fetch_response_with_acquisition_lock_timeout(&mut lock_zero, 0, &topics, 0)
        .unwrap();
    assert_eq!(
        &lock_zero[..],
        &zero[..],
        "encode_share_fetch_response_with_acquisition_lock_timeout still writes ErrorCode 0"
    );
    assert_eq!(
        &with[..4],
        &0i32.to_be_bytes(),
        "ShareFetch success-path ThrottleTimeMs stays 0 on this helper"
    );
    assert_eq!(
        &with[4..6],
        &err.to_be_bytes(),
        "ShareFetch ErrorCode is at bytes 4–5"
    );

    let mut v1_with = BytesMut::new();
    encode_share_fetch_response_with_error_code(&mut v1_with, 1, &topics, err).unwrap();
    assert_ne!(
        &with[..],
        &v1_with[..],
        "v0 and v1 both write ErrorCode (JSON 0+); v1 still adds AcquisitionLockTimeoutMs"
    );

    let mut err_path = BytesMut::new();
    encode_share_fetch_error(&mut err_path, 1, err).unwrap();
    assert_ne!(
        &v1_with[..],
        &err_path[..],
        "success-path ErrorCode helper is not encode_share_fetch_error (lock 15000 vs 0, topics vs empty)"
    );
    let mut err_cur = err_path.as_ref();
    let (got, endpoints, throttle, msg, lock, error_code) =
        decode_share_fetch_response(&mut err_cur, 1).unwrap();
    assert!(got.is_empty());
    assert!(endpoints.is_empty());
    assert_eq!(throttle, 0);
    assert_eq!(msg, None);
    assert_eq!(
        lock, 0,
        "ShareFetch error v1 AcquisitionLockTimeoutMs stays 0"
    );
    assert_eq!(error_code, err);
    assert!(err_cur.is_empty(), "{} bytes left over", err_cur.len());
}
#[test]
fn share_fetch_partition_response_reads_every_byte() {
    let err = ShareFetchedPartition::partition_response(3, crate::error::UNKNOWN_TOPIC_ID);
    assert_eq!(
        err,
        ShareFetchedPartition {
            partition: 3,
            error_code: crate::error::UNKNOWN_TOPIC_ID,
            error_message: None,
            acknowledge_error_code: 0,
            acknowledge_error_message: None,
            current_leader_id: 0,
            current_leader_epoch: 0,
            records: Vec::new(),
            acquired: Vec::new(),
        }
    );
    let topics = vec![ShareFetchedTopic {
        topic_id: [7u8; 16],
        partitions: vec![
            ShareFetchedPartition::partition_response(0, crate::error::UNKNOWN_TOPIC_ID),
            ShareFetchedPartition::partition_response(3, crate::error::UNKNOWN_TOPIC_ID),
        ],
    }];
    for version in [0i16, 1] {
        let mut buf = BytesMut::new();
        encode_share_fetch_response(&mut buf, version, &topics).unwrap();
        let mut cur = buf.as_ref();
        let (decoded, ..) = decode_share_fetch_response(&mut cur, version).unwrap();
        assert_eq!(decoded, topics);
        assert!(
            !cur.has_remaining(),
            "ShareFetch v{version} partitionResponse {} bytes left over",
            cur.remaining()
        );
    }
    let empty: Vec<ShareFetchedTopic> = Vec::new();
    for version in [0i16, 1] {
        let mut buf = BytesMut::new();
        encode_share_fetch_response(&mut buf, version, &empty).unwrap();
        let mut cur = buf.as_ref();
        let (decoded, ..) = decode_share_fetch_response(&mut cur, version).unwrap();
        assert_eq!(decoded, empty);
        assert!(
            !cur.has_remaining(),
            "ShareFetch v{version} empty partitionResponse {} bytes left over",
            cur.remaining()
        );
    }
}
#[test]
fn share_fetch_response_records_size_matches_java() {
    // Java ShareFetchResponse.recordsSize: 0 when records are null or
    // MemoryRecords.EMPTY. Otherwise sizeInBytes of the records blob.
    let rec = Record {
        offset: 0,
        timestamp: 1,
        key: None,
        value: Some(Bytes::from_static(b"s")),
        headers: vec![],
    };
    let mut part = ShareFetchedPartition::partition_response(0, 0);
    assert_eq!(part.records_size().unwrap(), 0);
    part.records = vec![RecordBatch::from_records(vec![rec])];
    let size = part.records_size().unwrap();
    assert!(size > 0, "non-empty recordsSize must be the blob length");
    let mut recs = BytesMut::new();
    let batch = part.records.first().expect("one batch");
    records::encode_record_batch(&mut recs, batch).unwrap();
    assert_eq!(
        size,
        buf::i32_from_usize(recs.len()).unwrap(),
        "recordsSize must match encoded records blob"
    );
    let topics = vec![ShareFetchedTopic {
        topic_id: [0u8; 16],
        partitions: vec![part.clone()],
    }];
    for version in [0i16, 1] {
        let mut buf = BytesMut::new();
        encode_share_fetch_response(&mut buf, version, &topics).unwrap();
        let mut cur = buf.as_ref();
        let (decoded, ..) = decode_share_fetch_response(&mut cur, version).unwrap();
        assert!(
            !cur.has_remaining(),
            "ShareFetch v{version} recordsSize {} bytes left over",
            cur.remaining()
        );
        let got = decoded
            .first()
            .and_then(|t| t.partitions.first())
            .expect("one partition");
        assert_eq!(
            got.records_size().unwrap(),
            size,
            "v{version} decoded recordsSize must match"
        );
    }
}
fn share_fetch_records_byte_index(buf: &[u8], version: i16) -> usize {
    let total = buf.len();
    let mut cur = buf;
    let _throttle = buf::get_i32(&mut cur).unwrap();
    let _error = buf::get_i16(&mut cur).unwrap();
    let _msg = buf::get_string(&mut cur, true).unwrap();
    if version >= 1 {
        let _lock = buf::get_i32(&mut cur).unwrap();
    }
    let n = buf::get_array_len(&mut cur, true).unwrap().unwrap_or(0);
    assert_eq!(n, 1, "one topic");
    let _id = buf::get_uuid(&mut cur).unwrap();
    let pn = buf::get_array_len(&mut cur, true).unwrap().unwrap_or(0);
    assert_eq!(pn, 1, "one partition");
    let _partition = buf::get_i32(&mut cur).unwrap();
    let _p_err = buf::get_i16(&mut cur).unwrap();
    let _p_msg = buf::get_string(&mut cur, true).unwrap();
    let _ack = buf::get_i16(&mut cur).unwrap();
    let _ack_msg = buf::get_string(&mut cur, true).unwrap();
    let _leader = decode_leader(&mut cur).unwrap();
    total - cur.len()
}
#[test]
fn share_fetch_response_records_nullable_versions_matches_java() {
    // Kafka 4.0.0 ShareFetchResponse.json Records nullableVersions is 0+. Kafka
    // 4.1.0 nullableVersions is 0 only (v1 not nullable). Generated decoder throws
    // RuntimeException "non-nullable field records was serialized as null" on v1.
    // recordsOrFail maps null to EMPTY. encode_share_fetch_response still writes
    // empty (compact 0x01), not null (0x00).
    let topics = vec![ShareFetchedTopic {
        topic_id: [7u8; 16],
        partitions: vec![ShareFetchedPartition::partition_response(0, 0)],
    }];
    for version in [0_i16, 1] {
        let mut empty = BytesMut::new();
        encode_share_fetch_response(&mut empty, version, &topics).unwrap();
        let at = share_fetch_records_byte_index(&empty, version);
        assert_eq!(
            empty[at], 0x01,
            "encode_share_fetch_response still writes empty Records not null"
        );
        let mut null_recs = empty.clone();
        null_recs[at] = 0x00;
        assert_ne!(
            &empty[..],
            &null_recs[..],
            "ShareFetch v{version} compact null Records is not empty"
        );
        if version == 0 {
            let mut cur = null_recs.as_ref();
            let (decoded, ..) = decode_share_fetch_response(&mut cur, version).unwrap();
            let got = decoded
                .first()
                .and_then(|t| t.partitions.first())
                .expect("one partition");
            assert!(got.records.is_empty(), "v0 null Records is empty");
            assert_eq!(got.records_size().unwrap(), 0);
            assert!(
                cur.is_empty(),
                "ShareFetch v{version} Records nullableVersions has unread bytes"
            );
        } else {
            let mut cur = null_recs.as_ref();
            let err = decode_share_fetch_response(&mut cur, version).unwrap_err();
            assert!(
                err.to_string()
                    .contains("non-nullable field records was serialized as null"),
                "v1 null Records is protocol, got {err}"
            );
        }
    }

    let mut v0 = BytesMut::new();
    encode_share_fetch_response(&mut v0, 0, &topics).unwrap();
    let mut v1 = BytesMut::new();
    encode_share_fetch_response(&mut v1, 1, &topics).unwrap();
    assert_ne!(
        &v0[..],
        &v1[..],
        "v0 and v1 both write empty Records not null; v1 still adds AcquisitionLockTimeoutMs"
    );
}
#[test]
fn share_fetch_response_error_counts_matches_java() {
    assert_eq!(
        ShareFetchResponse::error_counts(0, &[]),
        HashMap::from([(0, 1)])
    );
    let topics = vec![ShareFetchedTopic {
        topic_id: [1u8; 16],
        partitions: vec![
            ShareFetchedPartition::partition_response(0, 0),
            ShareFetchedPartition::partition_response(1, crate::error::UNKNOWN_TOPIC_ID),
        ],
    }];
    assert_eq!(
        ShareFetchResponse::error_counts(0, &topics),
        HashMap::from([(0, 2), (crate::error::UNKNOWN_TOPIC_ID, 1)])
    );
    assert_eq!(
        ShareFetchResponse::error_counts(crate::error::GROUP_AUTHORIZATION_FAILED, &[]),
        HashMap::from([(crate::error::GROUP_AUTHORIZATION_FAILED, 1)])
    );
    let same = ShareFetchResponse::error_counts(
        crate::error::UNKNOWN_TOPIC_ID,
        &[ShareFetchedTopic {
            topic_id: [2u8; 16],
            partitions: vec![ShareFetchedPartition::partition_response(
                0,
                crate::error::UNKNOWN_TOPIC_ID,
            )],
        }],
    );
    assert_eq!(same, HashMap::from([(crate::error::UNKNOWN_TOPIC_ID, 2)]));
}
#[test]
fn share_fetch_response_response_data_matches_java() {
    // Java ShareFetchResponse.responseData: look up topicId in
    // topicNames and skip a missing name (name != null). Keys are
    // TopicIdPartition (topic_id, name, partition). LinkedHashMap.put
    // overwrites the same triple.
    let topic_id = [1u8; 16];
    let unknown_id = [2u8; 16];
    let p0 = ShareFetchedPartition::partition_response(0, 0);
    let p1 = ShareFetchedPartition::partition_response(1, crate::error::UNKNOWN_TOPIC_ID);
    let overwrite =
        ShareFetchedPartition::partition_response(0, crate::error::NOT_LEADER_OR_FOLLOWER);
    let topics = vec![
        ShareFetchedTopic {
            topic_id,
            partitions: vec![p0.clone(), p1.clone()],
        },
        ShareFetchedTopic {
            topic_id,
            partitions: vec![overwrite.clone()],
        },
        ShareFetchedTopic {
            topic_id: unknown_id,
            partitions: vec![ShareFetchedPartition::partition_response(0, 0)],
        },
    ];
    assert!(ShareFetchResponse::response_data(&[], &HashMap::new()).is_empty());
    assert!(ShareFetchResponse::response_data(&topics, &HashMap::new()).is_empty());
    let names = HashMap::from([(topic_id, "t".into())]);
    assert_eq!(
        ShareFetchResponse::response_data(&topics, &names),
        HashMap::from([
            ((topic_id, "t".into(), 0), overwrite.clone()),
            ((topic_id, "t".into(), 1), p1.clone()),
        ])
    );
    for version in [0i16, 1] {
        let mut buf = BytesMut::new();
        encode_share_fetch_response(&mut buf, version, &topics).unwrap();
        let mut cur = buf.as_ref();
        let (decoded, ..) = decode_share_fetch_response(&mut cur, version).unwrap();
        assert_eq!(decoded, topics);
        assert_eq!(
            ShareFetchResponse::response_data(&decoded, &names),
            ShareFetchResponse::response_data(&topics, &names)
        );
        assert!(
            !cur.has_remaining(),
            "ShareFetch v{version} responseData {} bytes left over",
            cur.remaining()
        );
    }
}
#[test]
fn share_fetch_request_forgotten_topics_matches_java() {
    // Java ShareFetchRequest.forgottenTopics: look up topicId in
    // topicNames and still insert when the name is null. ArrayList
    // keeps duplicate partitions. responseData skips a missing name.
    let topic_id = [1u8; 16];
    let forgotten = vec![
        ShareForgottenTopic {
            topic_id,
            partitions: vec![0, 1],
        },
        ShareForgottenTopic {
            topic_id,
            partitions: vec![0],
        },
    ];
    let empty_names = HashMap::new();
    assert!(ShareFetchRequest::forgotten_topics(&[], &empty_names).is_empty());
    let unresolved = ShareFetchRequest::forgotten_topics(&forgotten, &empty_names);
    assert_eq!(
        unresolved,
        vec![
            (topic_id, None, 0),
            (topic_id, None, 1),
            (topic_id, None, 0),
        ],
        "missing name is still inserted"
    );
    let names = HashMap::from([(topic_id, "orders-topic-name-is-long".into())]);
    assert_eq!(
        ShareFetchRequest::forgotten_topics(&forgotten, &names),
        vec![
            (topic_id, Some("orders-topic-name-is-long".into()), 0),
            (topic_id, Some("orders-topic-name-is-long".into()), 1),
            (topic_id, Some("orders-topic-name-is-long".into()), 0),
        ]
    );

    let fetch = vec![ShareFetchTopic {
        topic_id,
        partitions: vec![ShareFetchPartition {
            partition: 0,
            partition_max_bytes: 1024,
            acknowledgements: vec![],
        }],
    }];
    for version in [0_i16, 1] {
        let got = ShareFetchRequest::forgotten_topics(&forgotten, &names);
        assert_eq!(got.len(), 3);
        let mut buf = BytesMut::new();
        encode_share_fetch_request(&mut buf, version, "sg", "m1", 0, 10, 1, 1024, 16, &fetch)
            .unwrap();
        let mut cur = buf.as_ref();
        let (_gid, _mid, _epoch, _max, _decoded, ..) =
            decode_share_fetch_request(&mut cur, version).unwrap();
        assert!(
            !cur.has_remaining(),
            "ShareFetch v{version} forgottenTopics {} bytes left over",
            cur.remaining()
        );
    }
    for version in [0_i16, 1] {
        let got = ShareFetchRequest::forgotten_topics(&[], &empty_names);
        assert!(got.is_empty());
        let mut buf = BytesMut::new();
        encode_share_fetch_request(&mut buf, version, "sg", "m1", 0, 10, 1, 1024, 16, &fetch)
            .unwrap();
        let mut cur = buf.as_ref();
        let (_gid, _mid, _epoch, _max, _decoded, ..) =
            decode_share_fetch_request(&mut cur, version).unwrap();
        assert!(
            !cur.has_remaining(),
            "ShareFetch v{version} forgottenTopics empty {} bytes left over",
            cur.remaining()
        );
    }
}
#[test]
fn share_fetch_request_forgotten_matches_java() {
    // Kafka 4.0.0 / 4.1 ShareFetchRequest.json ForgottenTopicsData is
    // versions 0+ (always on the wire for spoken v0–v1). TopicId UUID
    // then compact []int32 Partitions plus nested tagged fields.
    // encode_share_fetch_request still writes empty.
    let topics: Vec<ShareFetchTopic> = Vec::new();
    let forgotten = [ShareForgottenTopic {
        topic_id: [7u8; 16],
        partitions: vec![1, 1],
    }];
    for version in [0_i16, 1] {
        let mut buf = BytesMut::new();
        encode_share_fetch_request_with_forgotten(
            &mut buf, version, "sg", "m1", 0, 10, 1, 1024, 16, &topics, &forgotten,
        )
        .unwrap();
        let mut cur = buf.as_ref();
        let (.., got, _, _, _, _) = decode_share_fetch_request(&mut cur, version).unwrap();
        assert_eq!(got.as_slice(), forgotten.as_slice());
        assert!(
            cur.is_empty(),
            "ShareFetch v{version} ForgottenTopicsData has unread bytes"
        );
    }

    let mut with = BytesMut::new();
    encode_share_fetch_request_with_forgotten(
        &mut with, 0, "sg", "m1", 0, 10, 1, 1024, 16, &topics, &forgotten,
    )
    .unwrap();
    let mut empty = BytesMut::new();
    encode_share_fetch_request_with_forgotten(
        &mut empty,
        0,
        "sg",
        "m1",
        0,
        10,
        1,
        1024,
        16,
        &topics,
        &[],
    )
    .unwrap();
    assert_ne!(
        &with[..],
        &empty[..],
        "ShareFetch ForgottenTopicsData is not always empty"
    );
    let mut conv = BytesMut::new();
    encode_share_fetch_request(&mut conv, 0, "sg", "m1", 0, 10, 1, 1024, 16, &topics).unwrap();
    assert_eq!(
        &conv[..],
        &empty[..],
        "encode_share_fetch_request still writes empty ForgottenTopicsData"
    );

    let mut v1_with = BytesMut::new();
    encode_share_fetch_request_with_forgotten(
        &mut v1_with,
        1,
        "sg",
        "m1",
        0,
        10,
        1,
        1024,
        16,
        &topics,
        &forgotten,
    )
    .unwrap();
    assert_ne!(
        &with[..],
        &v1_with[..],
        "v0 and v1 ForgottenTopicsData share TopicId layout; v1 still adds MaxRecords / BatchSize"
    );
}
#[test]
fn share_fetch_request_batch_size_matches_java() {
    // Kafka 4.1 ShareFetchRequest.json BatchSize is versions 1+ (INT32 after
    // MaxRecords). Kafka 4.1.0 JSON has no default; generated Java int32 default
    // is 0. v0 omits even when the body is non-zero and decode fills 0.
    let topics = vec![ShareFetchTopic {
        topic_id: [7u8; 16],
        partitions: vec![ShareFetchPartition {
            partition: 0,
            partition_max_bytes: 0,
            acknowledgements: vec![],
        }],
    }];
    for version in [0_i16, 1] {
        let mut buf = BytesMut::new();
        encode_share_fetch_request_with_batch_size(
            &mut buf, version, "sg", "m1", 0, 10, 1, 1024, 16, &topics, 3_600_000,
        )
        .unwrap();
        let mut cur = buf.as_ref();
        let (gid, mid, epoch, max_records, got, forgotten, batch_size, ..) =
            decode_share_fetch_request(&mut cur, version).unwrap();
        assert_eq!(gid.as_str(), "sg");
        assert_eq!(mid.as_str(), "m1");
        assert_eq!(epoch, 0);
        assert!(forgotten.is_empty());
        assert_eq!(got, topics);
        if version >= 1 {
            assert_eq!(max_records, 16);
            assert_eq!(batch_size, 3_600_000);
        } else {
            assert_eq!(max_records, 0, "v0 omits MaxRecords");
            assert_eq!(
                batch_size, 0,
                "ShareFetch v{version} omits BatchSize even when the body has a non-zero value"
            );
        }
        assert!(
            cur.is_empty(),
            "ShareFetch request v{version} BatchSize has unread bytes"
        );
    }

    let mut v0_with = BytesMut::new();
    encode_share_fetch_request_with_batch_size(
        &mut v0_with,
        0,
        "sg",
        "m1",
        0,
        10,
        1,
        1024,
        16,
        &topics,
        3_600_000,
    )
    .unwrap();
    let mut v0_zero = BytesMut::new();
    encode_share_fetch_request_with_batch_size(
        &mut v0_zero,
        0,
        "sg",
        "m1",
        0,
        10,
        1,
        1024,
        16,
        &topics,
        0,
    )
    .unwrap();
    assert_eq!(
        &v0_with[..],
        &v0_zero[..],
        "v0 omits BatchSize even when the body has a non-zero value"
    );
    let mut conv_v0 = BytesMut::new();
    encode_share_fetch_request(&mut conv_v0, 0, "sg", "m1", 0, 10, 1, 1024, 16, &topics).unwrap();
    assert_eq!(
        &conv_v0[..],
        &v0_zero[..],
        "encode_share_fetch_request v0 has no BatchSize"
    );

    let mut with = BytesMut::new();
    encode_share_fetch_request_with_batch_size(
        &mut with, 1, "sg", "m1", 0, 10, 1, 1024, 16, &topics, 3_600_000,
    )
    .unwrap();
    let mut as_max = BytesMut::new();
    encode_share_fetch_request_with_batch_size(
        &mut as_max,
        1,
        "sg",
        "m1",
        0,
        10,
        1,
        1024,
        16,
        &topics,
        16,
    )
    .unwrap();
    assert_ne!(
        &with[..],
        &as_max[..],
        "v1 BatchSize is not always copied from MaxRecords"
    );
    let mut conv = BytesMut::new();
    encode_share_fetch_request(&mut conv, 1, "sg", "m1", 0, 10, 1, 1024, 16, &topics).unwrap();
    assert_eq!(
        &conv[..],
        &as_max[..],
        "encode_share_fetch_request still writes BatchSize as MaxRecords"
    );
    let mut forgotten_copy = BytesMut::new();
    encode_share_fetch_request_with_forgotten(
        &mut forgotten_copy,
        1,
        "sg",
        "m1",
        0,
        10,
        1,
        1024,
        16,
        &topics,
        &[],
    )
    .unwrap();
    assert_eq!(
        &forgotten_copy[..],
        &as_max[..],
        "encode_share_fetch_request_with_forgotten still writes BatchSize as MaxRecords"
    );
    assert_ne!(
        &v0_with[..],
        &with[..],
        "v1 adds MaxRecords and BatchSize after MaxBytes"
    );
}
#[test]
fn share_fetch_request_max_wait_ms_matches_java() {
    // Kafka 4.0.0 / 4.1 ShareFetchRequest.json MaxWaitMs is versions 0+ (INT32
    // after ShareSessionEpoch). Encode already takes max_wait_ms; decode
    // previously discarded it.
    let topics = vec![ShareFetchTopic {
        topic_id: [7u8; 16],
        partitions: vec![ShareFetchPartition {
            partition: 0,
            partition_max_bytes: 0,
            acknowledgements: vec![],
        }],
    }];
    for version in [0_i16, 1] {
        let mut buf = BytesMut::new();
        encode_share_fetch_request(
            &mut buf, version, "sg", "m1", 0, 3_600_000, 1, 1024, 16, &topics,
        )
        .unwrap();
        let mut cur = buf.as_ref();
        let (gid, mid, epoch, max_records, got, forgotten, batch_size, max_wait, ..) =
            decode_share_fetch_request(&mut cur, version).unwrap();
        assert_eq!(gid.as_str(), "sg");
        assert_eq!(mid.as_str(), "m1");
        assert_eq!(epoch, 0);
        assert!(forgotten.is_empty());
        assert_eq!(got, topics);
        assert_eq!(max_wait, 3_600_000);
        if version >= 1 {
            assert_eq!(max_records, 16);
            assert_eq!(batch_size, 16);
        } else {
            assert_eq!(max_records, 0);
            assert_eq!(batch_size, 0);
        }
        assert!(
            cur.is_empty(),
            "ShareFetch request v{version} MaxWaitMs has unread bytes"
        );
    }

    let mut with = BytesMut::new();
    encode_share_fetch_request(&mut with, 0, "sg", "m1", 0, 3_600_000, 1, 1024, 16, &topics)
        .unwrap();
    let mut ten = BytesMut::new();
    encode_share_fetch_request(&mut ten, 0, "sg", "m1", 0, 10, 1, 1024, 16, &topics).unwrap();
    assert_ne!(&with[..], &ten[..], "v0 MaxWaitMs is not always 10");
    let mut cur = ten.as_ref();
    let (.., max_wait, _, _) = decode_share_fetch_request(&mut cur, 0).unwrap();
    assert_eq!(max_wait, 10);

    let mut v1_with = BytesMut::new();
    encode_share_fetch_request(
        &mut v1_with,
        1,
        "sg",
        "m1",
        0,
        3_600_000,
        1,
        1024,
        16,
        &topics,
    )
    .unwrap();
    assert_ne!(
        &with[..],
        &v1_with[..],
        "v0 and v1 both write MaxWaitMs (JSON 0+); v1 still adds MaxRecords / BatchSize"
    );
}
#[test]
fn share_fetch_request_min_bytes_matches_java() {
    // Kafka 4.0.0 / 4.1 ShareFetchRequest.json MinBytes is versions 0+ (INT32
    // after MaxWaitMs). Encode already takes min_bytes; decode previously
    // discarded it.
    let topics = vec![ShareFetchTopic {
        topic_id: [7u8; 16],
        partitions: vec![ShareFetchPartition {
            partition: 0,
            partition_max_bytes: 0,
            acknowledgements: vec![],
        }],
    }];
    for version in [0_i16, 1] {
        let mut buf = BytesMut::new();
        encode_share_fetch_request(
            &mut buf, version, "sg", "m1", 0, 10, 3_600_000, 1024, 16, &topics,
        )
        .unwrap();
        let mut cur = buf.as_ref();
        let (gid, mid, epoch, max_records, got, forgotten, batch_size, max_wait, min_bytes, ..) =
            decode_share_fetch_request(&mut cur, version).unwrap();
        assert_eq!(gid.as_str(), "sg");
        assert_eq!(mid.as_str(), "m1");
        assert_eq!(epoch, 0);
        assert!(forgotten.is_empty());
        assert_eq!(got, topics);
        assert_eq!(max_wait, 10);
        assert_eq!(min_bytes, 3_600_000);
        if version >= 1 {
            assert_eq!(max_records, 16);
            assert_eq!(batch_size, 16);
        } else {
            assert_eq!(max_records, 0);
            assert_eq!(batch_size, 0);
        }
        assert!(
            cur.is_empty(),
            "ShareFetch request v{version} MinBytes has unread bytes"
        );
    }

    let mut with = BytesMut::new();
    encode_share_fetch_request(
        &mut with, 0, "sg", "m1", 0, 10, 3_600_000, 1024, 16, &topics,
    )
    .unwrap();
    let mut one = BytesMut::new();
    encode_share_fetch_request(&mut one, 0, "sg", "m1", 0, 10, 1, 1024, 16, &topics).unwrap();
    assert_ne!(&with[..], &one[..], "v0 MinBytes is not always 1");
    let mut cur = one.as_ref();
    let (.., min_bytes, _) = decode_share_fetch_request(&mut cur, 0).unwrap();
    assert_eq!(min_bytes, 1);

    let mut v1_with = BytesMut::new();
    encode_share_fetch_request(
        &mut v1_with,
        1,
        "sg",
        "m1",
        0,
        10,
        3_600_000,
        1024,
        16,
        &topics,
    )
    .unwrap();
    assert_ne!(
        &with[..],
        &v1_with[..],
        "v0 and v1 both write MinBytes (JSON 0+); v1 still adds MaxRecords / BatchSize"
    );
}
#[test]
fn share_fetch_request_max_bytes_matches_java() {
    // Kafka 4.0.0 / 4.1 ShareFetchRequest.json MaxBytes is versions 0+ (INT32
    // after MinBytes; JSON default 0x7fffffff). Encode already takes max_bytes;
    // decode previously discarded it.
    let topics = vec![ShareFetchTopic {
        topic_id: [7u8; 16],
        partitions: vec![ShareFetchPartition {
            partition: 0,
            partition_max_bytes: 0,
            acknowledgements: vec![],
        }],
    }];
    for version in [0_i16, 1] {
        let mut buf = BytesMut::new();
        encode_share_fetch_request(
            &mut buf, version, "sg", "m1", 0, 10, 1, 3_600_000, 16, &topics,
        )
        .unwrap();
        let mut cur = buf.as_ref();
        let (
            gid,
            mid,
            epoch,
            max_records,
            got,
            forgotten,
            batch_size,
            max_wait,
            min_bytes,
            max_bytes,
        ) = decode_share_fetch_request(&mut cur, version).unwrap();
        assert_eq!(gid.as_str(), "sg");
        assert_eq!(mid.as_str(), "m1");
        assert_eq!(epoch, 0);
        assert!(forgotten.is_empty());
        assert_eq!(got, topics);
        assert_eq!(max_wait, 10);
        assert_eq!(min_bytes, 1);
        assert_eq!(max_bytes, 3_600_000);
        if version >= 1 {
            assert_eq!(max_records, 16);
            assert_eq!(batch_size, 16);
        } else {
            assert_eq!(max_records, 0);
            assert_eq!(batch_size, 0);
        }
        assert!(
            cur.is_empty(),
            "ShareFetch request v{version} MaxBytes has unread bytes"
        );
    }

    let mut with = BytesMut::new();
    encode_share_fetch_request(&mut with, 0, "sg", "m1", 0, 10, 1, 3_600_000, 16, &topics).unwrap();
    let mut kilo = BytesMut::new();
    encode_share_fetch_request(&mut kilo, 0, "sg", "m1", 0, 10, 1, 1024, 16, &topics).unwrap();
    assert_ne!(&with[..], &kilo[..], "v0 MaxBytes is not always 1024");
    let mut cur = kilo.as_ref();
    let (.., max_bytes) = decode_share_fetch_request(&mut cur, 0).unwrap();
    assert_eq!(max_bytes, 1024);
    let mut json_default = BytesMut::new();
    encode_share_fetch_request(
        &mut json_default,
        0,
        "sg",
        "m1",
        0,
        10,
        1,
        i32::MAX,
        16,
        &topics,
    )
    .unwrap();
    assert_ne!(
        &with[..],
        &json_default[..],
        "v0 MaxBytes is not always JSON default 0x7fffffff"
    );
    let mut cur = json_default.as_ref();
    let (.., max_bytes) = decode_share_fetch_request(&mut cur, 0).unwrap();
    assert_eq!(max_bytes, i32::MAX);

    let mut v1_with = BytesMut::new();
    encode_share_fetch_request(
        &mut v1_with,
        1,
        "sg",
        "m1",
        0,
        10,
        1,
        3_600_000,
        16,
        &topics,
    )
    .unwrap();
    assert_ne!(
        &with[..],
        &v1_with[..],
        "v0 and v1 both write MaxBytes (JSON 0+); v1 still adds MaxRecords / BatchSize"
    );
}
#[test]
fn share_fetch_request_update_forgotten_data_matches_java() {
    // Java ShareFetchRequest.Builder.updateForgottenData: HashMap by
    // topic id; partitions append (duplicates kept). Grouped entries
    // are appended to ForgottenTopicsData (same id is a second list
    // entry, not a merge). encode_share_fetch_request still writes empty.
    let none: Vec<([u8; 16], i32)> = Vec::new();
    assert!(ShareFetchRequest::update_forgotten_data(&[], none.clone()).is_empty());

    let id_a = [1u8; 16];
    let id_b = [2u8; 16];
    let forget = [(id_a, 0i32), (id_b, 1), (id_a, 2), (id_a, 0)];
    let grouped = ShareFetchRequest::update_forgotten_data(&[], forget);
    assert_eq!(
        grouped,
        vec![
            ShareForgottenTopic {
                topic_id: id_a,
                partitions: vec![0, 2, 0],
            },
            ShareForgottenTopic {
                topic_id: id_b,
                partitions: vec![1],
            },
        ]
    );

    let existing = [ShareForgottenTopic {
        topic_id: id_a,
        partitions: vec![9],
    }];
    let appended = ShareFetchRequest::update_forgotten_data(&existing, forget);
    assert_eq!(
        appended,
        vec![
            ShareForgottenTopic {
                topic_id: id_a,
                partitions: vec![9],
            },
            ShareForgottenTopic {
                topic_id: id_a,
                partitions: vec![0, 2, 0],
            },
            ShareForgottenTopic {
                topic_id: id_b,
                partitions: vec![1],
            },
        ],
        "a second call with the same id appends, it does not merge"
    );

    let fetch = vec![ShareFetchTopic {
        topic_id: id_a,
        partitions: vec![ShareFetchPartition {
            partition: 0,
            partition_max_bytes: 1024,
            acknowledgements: vec![],
        }],
    }];
    for version in [0_i16, 1] {
        let got = ShareFetchRequest::update_forgotten_data(&[], forget);
        assert_eq!(got.len(), 2);
        let mut buf = BytesMut::new();
        encode_share_fetch_request(&mut buf, version, "sg", "m1", 0, 10, 1, 1024, 16, &fetch)
            .unwrap();
        let mut cur = buf.as_ref();
        let (_gid, _mid, _epoch, _max, _decoded, ..) =
            decode_share_fetch_request(&mut cur, version).unwrap();
        assert!(
            !cur.has_remaining(),
            "ShareFetch v{version} updateForgottenData {} bytes left over",
            cur.remaining()
        );
    }
    for version in [0_i16, 1] {
        let got = ShareFetchRequest::update_forgotten_data(&[], none.clone());
        assert!(got.is_empty());
        let mut buf = BytesMut::new();
        encode_share_fetch_request(&mut buf, version, "sg", "m1", 0, 10, 1, 1024, 16, &fetch)
            .unwrap();
        let mut cur = buf.as_ref();
        let (_gid, _mid, _epoch, _max, _decoded, ..) =
            decode_share_fetch_request(&mut cur, version).unwrap();
        assert!(
            !cur.has_remaining(),
            "ShareFetch v{version} updateForgottenData empty {} bytes left over",
            cur.remaining()
        );
    }
}
#[test]
fn share_fetch_request_for_consumer_matches_java() {
    // Java ShareFetchRequest.Builder.forConsumer: HashMap by topicId,
    // inner HashMap by partitionIndex. Send last-wins the partition
    // body. Acks replace batches on an existing partition and keep
    // PartitionMaxBytes. Closing skips send; ack-only max bytes is 0.
    // Empty is empty Topics. Intervening ids still merge. Topic name
    // is not used.
    assert!(ShareFetchRequest::for_consumer(
        false,
        1024,
        std::iter::empty::<([u8; 16], i32)>(),
        std::iter::empty::<([u8; 16], i32, Vec<AcknowledgementBatch>)>(),
    )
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
    let grouped = ShareFetchRequest::for_consumer(
        false,
        1024,
        [(a, 0), (b, 1), (a, 2)],
        std::iter::empty::<([u8; 16], i32, Vec<AcknowledgementBatch>)>(),
    );
    assert_eq!(
        grouped,
        vec![
            ShareFetchTopic {
                topic_id: a,
                partitions: vec![
                    ShareFetchPartition {
                        partition: 0,
                        partition_max_bytes: 1024,
                        acknowledgements: vec![],
                    },
                    ShareFetchPartition {
                        partition: 2,
                        partition_max_bytes: 1024,
                        acknowledgements: vec![],
                    },
                ],
            },
            ShareFetchTopic {
                topic_id: b,
                partitions: vec![ShareFetchPartition {
                    partition: 1,
                    partition_max_bytes: 1024,
                    acknowledgements: vec![],
                }],
            },
        ]
    );
    let last_wins = ShareFetchRequest::for_consumer(
        false,
        2048,
        [(a, 0), (a, 0)],
        std::iter::empty::<([u8; 16], i32, Vec<AcknowledgementBatch>)>(),
    );
    assert_eq!(
        last_wins,
        vec![ShareFetchTopic {
            topic_id: a,
            partitions: vec![ShareFetchPartition {
                partition: 0,
                partition_max_bytes: 2048,
                acknowledgements: vec![],
            }],
        }]
    );
    let with_acks = ShareFetchRequest::for_consumer(
        false,
        1024,
        [(a, 0)],
        [(a, 0, vec![b0.clone()]), (a, 1, vec![b1.clone()])],
    );
    assert_eq!(
        with_acks,
        vec![ShareFetchTopic {
            topic_id: a,
            partitions: vec![
                ShareFetchPartition {
                    partition: 0,
                    partition_max_bytes: 1024,
                    acknowledgements: vec![b0.clone()],
                },
                ShareFetchPartition {
                    partition: 1,
                    partition_max_bytes: 1024,
                    acknowledgements: vec![b1.clone()],
                },
            ],
        }]
    );
    let ack_last_wins = ShareFetchRequest::for_consumer(
        false,
        1024,
        [(a, 0)],
        [(a, 0, vec![b0.clone()]), (a, 0, vec![b1.clone()])],
    );
    assert_eq!(
        ack_last_wins
            .first()
            .and_then(|topic| topic.partitions.first())
            .map(|part| part.acknowledgements.as_slice()),
        Some(std::slice::from_ref(&b1))
    );
    let closing =
        ShareFetchRequest::for_consumer(true, 1024, [(a, 0), (b, 1)], [(a, 0, vec![b0.clone()])]);
    assert_eq!(
        closing,
        vec![ShareFetchTopic {
            topic_id: a,
            partitions: vec![ShareFetchPartition {
                partition: 0,
                partition_max_bytes: 0,
                acknowledgements: vec![b0],
            }],
        }],
        "closing skips send; ack-only PartitionMaxBytes is 0"
    );
    check_share_fetch_for_consumer(0, &grouped);
    check_share_fetch_for_consumer(0, &[]);
    check_share_fetch_for_consumer(1, &grouped);
    check_share_fetch_for_consumer(1, &[]);
}
fn check_share_fetch_for_consumer(version: i16, topics: &[ShareFetchTopic]) {
    let mut buf = BytesMut::new();
    encode_share_fetch_request(&mut buf, version, "g", "m", 1, 10, 1, 1024, 16, topics).unwrap();
    let mut cur = buf.as_ref();
    let (gid, mid, epoch, _max, decoded, ..) =
        decode_share_fetch_request(&mut cur, version).unwrap();
    assert_eq!(gid, "g");
    assert_eq!(mid, "m");
    assert_eq!(epoch, 1);
    if version == 0 {
        assert_eq!(decoded.as_slice(), topics);
    } else {
        let zeroed: Vec<ShareFetchTopic> = topics
            .iter()
            .map(|topic| ShareFetchTopic {
                topic_id: topic.topic_id,
                partitions: topic
                    .partitions
                    .iter()
                    .map(|part| ShareFetchPartition {
                        partition: part.partition,
                        partition_max_bytes: 0,
                        acknowledgements: part.acknowledgements.clone(),
                    })
                    .collect(),
            })
            .collect();
        assert_eq!(decoded, zeroed);
    }
    let empty = if topics.is_empty() { "empty " } else { "" };
    assert!(
        !cur.has_remaining(),
        "ShareFetch v{version} Builder.forConsumer {empty}{} bytes left over",
        cur.remaining()
    );
}
#[test]
fn share_fetch_request_share_fetch_data_matches_java() {
    // Java ShareFetchRequest.shareFetchData: LinkedHashMap by
    // TopicIdPartition. Missing name is still inserted (null). Last
    // partition overwrites. Values are PartitionMaxBytes.
    assert!(ShareFetchRequest::share_fetch_data(&[], &HashMap::new()).is_empty());
    let a = [1u8; 16];
    let b = [2u8; 16];
    let topics = vec![
        ShareFetchTopic {
            topic_id: a,
            partitions: vec![
                ShareFetchPartition {
                    partition: 0,
                    partition_max_bytes: 1024,
                    acknowledgements: vec![],
                },
                ShareFetchPartition {
                    partition: 0,
                    partition_max_bytes: 2048,
                    acknowledgements: vec![],
                },
                ShareFetchPartition {
                    partition: 1,
                    partition_max_bytes: 512,
                    acknowledgements: vec![],
                },
            ],
        },
        ShareFetchTopic {
            topic_id: b,
            partitions: vec![ShareFetchPartition {
                partition: 2,
                partition_max_bytes: 256,
                acknowledgements: vec![],
            }],
        },
    ];
    let empty_names = HashMap::new();
    let unresolved = ShareFetchRequest::share_fetch_data(&topics, &empty_names);
    assert_eq!(
        unresolved,
        HashMap::from([
            ((a, None, 0), 2048),
            ((a, None, 1), 512),
            ((b, None, 2), 256),
        ]),
        "missing name is still inserted; later partition overwrites"
    );
    let names = HashMap::from([(a, "t".into()), (b, "u".into())]);
    assert_eq!(
        ShareFetchRequest::share_fetch_data(&topics, &names),
        HashMap::from([
            ((a, Some("t".into()), 0), 2048),
            ((a, Some("t".into()), 1), 512),
            ((b, Some("u".into()), 2), 256),
        ])
    );
    check_share_fetch_share_fetch_data(0, &topics);
    check_share_fetch_share_fetch_data(0, &[]);
    check_share_fetch_share_fetch_data(1, &topics);
    check_share_fetch_share_fetch_data(1, &[]);
}
fn check_share_fetch_share_fetch_data(version: i16, topics: &[ShareFetchTopic]) {
    let mut buf = BytesMut::new();
    encode_share_fetch_request(&mut buf, version, "g", "m", 1, 10, 1, 1024, 16, topics).unwrap();
    let mut cur = buf.as_ref();
    let (_gid, _mid, _epoch, _max, decoded, ..) =
        decode_share_fetch_request(&mut cur, version).unwrap();
    let names = HashMap::new();
    let _got = ShareFetchRequest::share_fetch_data(&decoded, &names);
    let empty = if topics.is_empty() { "empty " } else { "" };
    assert!(
        !cur.has_remaining(),
        "ShareFetch v{version} shareFetchData {empty}{} bytes left over",
        cur.remaining()
    );
}
#[test]
fn share_fetch_response_to_message_matches_java() {
    // Java ShareFetchResponse.toMessage: LinkedHashMap by topicId,
    // first-seen order, setPartitionIndex from the key. Non-adjacent
    // same topicId still merges.
    assert!(ShareFetchResponse::to_message(&[]).is_empty());
    let a = [1u8; 16];
    let b = [2u8; 16];
    let body0 = ShareFetchedPartition::partition_response(99, 0);
    let body1 = ShareFetchedPartition::partition_response(1, crate::error::UNKNOWN_TOPIC_ID);
    let body2 = ShareFetchedPartition::partition_response(2, 0);
    let grouped = ShareFetchResponse::to_message(&[
        (a, 0, body0.clone()),
        (b, 1, body1.clone()),
        (a, 3, body2.clone()),
    ]);
    assert_eq!(
        grouped,
        vec![
            ShareFetchedTopic {
                topic_id: a,
                partitions: vec![
                    ShareFetchedPartition {
                        partition: 0,
                        error_code: 0,
                        error_message: None,
                        acknowledge_error_code: 0,
                        acknowledge_error_message: None,
                        current_leader_id: 0,
                        current_leader_epoch: 0,
                        records: Vec::new(),
                        acquired: Vec::new(),
                    },
                    ShareFetchedPartition {
                        partition: 3,
                        error_code: 0,
                        error_message: None,
                        acknowledge_error_code: 0,
                        acknowledge_error_message: None,
                        current_leader_id: 0,
                        current_leader_epoch: 0,
                        records: Vec::new(),
                        acquired: Vec::new(),
                    },
                ],
            },
            ShareFetchedTopic {
                topic_id: b,
                partitions: vec![ShareFetchedPartition {
                    partition: 1,
                    error_code: crate::error::UNKNOWN_TOPIC_ID,
                    error_message: None,
                    acknowledge_error_code: 0,
                    acknowledge_error_message: None,
                    current_leader_id: 0,
                    current_leader_epoch: 0,
                    records: Vec::new(),
                    acquired: Vec::new(),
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
        encode_share_fetch_response(&mut buf, version, &grouped).unwrap();
        let mut cur = buf.as_ref();
        let (decoded, ..) = decode_share_fetch_response(&mut cur, version).unwrap();
        assert_eq!(decoded, grouped);
        assert!(
            !cur.has_remaining(),
            "ShareFetch v{version} toMessage {} bytes left over",
            cur.remaining()
        );
    }
}
#[test]
fn share_fetch_response_size_of_matches_java() {
    // Java 4.0 ShareFetchResponse.sizeOf: 4 plus toMessage(NONE, 0, iterator,
    // empty).size. Convenience encode still writes throttle 0, ErrorCode 0, v1
    // AcquisitionLockTimeoutMs 15000.
    let empty = ShareFetchResponse::size_of(0, &[]).unwrap();
    let mut buf = BytesMut::new();
    encode_share_fetch_response(&mut buf, 0, &[]).unwrap();
    let body_len = buf::i32_from_usize(buf.len()).unwrap();
    assert_eq!(empty, body_len + 4, "sizeOf is 4 plus the encoded body");
    assert_ne!(empty, body_len);
    check_share_fetch_size_of(0, &[]);

    let a = [1u8; 16];
    let b = [2u8; 16];
    let body = ShareFetchedPartition::partition_response(99, 0);
    let entries = [
        (a, 0, body.clone()),
        (b, 1, body.clone()),
        (a, 3, body.clone()),
    ];
    let topics = ShareFetchResponse::to_message(&entries);
    assert_eq!(topics.len(), 2, "non-adjacent same topicId still merges");
    for version in [0i16, 1] {
        let size = ShareFetchResponse::size_of(version, &entries).unwrap();
        buf.clear();
        encode_share_fetch_response(&mut buf, version, &topics).unwrap();
        let encoded_len = buf::i32_from_usize(buf.len()).unwrap();
        assert_eq!(size, encoded_len + 4);
        check_share_fetch_size_of(version, &topics);
    }

    check_share_fetch_size_of(0, &[]);
    check_share_fetch_size_of(1, &[]);
    check_share_fetch_size_of(0, &topics);
    check_share_fetch_size_of(1, &topics);

    let consecutive = [
        (a, 0, body.clone()),
        (a, 3, body.clone()),
        (b, 1, body.clone()),
    ];
    assert_eq!(
        ShareFetchResponse::size_of(0, &entries).unwrap(),
        ShareFetchResponse::size_of(0, &consecutive).unwrap(),
        "LinkedHashMap by topicId merges non-adjacent entries"
    );

    buf.clear();
    encode_share_fetch_response_with_throttle(&mut buf, 1, &topics, 3_600_000).unwrap();
    let mut convenience = BytesMut::new();
    encode_share_fetch_response(&mut convenience, 1, &topics).unwrap();
    assert_eq!(
        buf.len(),
        convenience.len(),
        "ThrottleTimeMs is a fixed-width INT32"
    );
    buf.clear();
    encode_share_fetch_response_with_acquisition_lock_timeout(&mut buf, 1, &topics, 0).unwrap();
    assert_eq!(
        buf.len(),
        convenience.len(),
        "AcquisitionLockTimeoutMs is a fixed-width INT32"
    );
    buf.clear();
    encode_share_fetch_response_with_error_code(
        &mut buf,
        1,
        &topics,
        crate::error::GROUP_AUTHORIZATION_FAILED,
    )
    .unwrap();
    assert_eq!(
        buf.len(),
        convenience.len(),
        "ErrorCode is a fixed-width INT16"
    );
}
fn check_share_fetch_size_of(version: i16, topics: &[ShareFetchedTopic]) {
    let mut buf = BytesMut::new();
    encode_share_fetch_response(&mut buf, version, topics).unwrap();
    let mut cur = buf.as_ref();
    drop(decode_share_fetch_response(&mut cur, version).unwrap());
    assert!(cur.is_empty(), "{} bytes left over", cur.len());
}
#[test]
fn share_fetch_response_of_matches_java() {
    // Java 4.0 ShareFetchResponse.of: toMessage(error, throttleTimeMs, iterator,
    // nodeEndpoints). AcquisitionLockTimeoutMs stays the generated default 0.
    // Convenience encode still writes throttle 0, ErrorCode 0, v1
    // AcquisitionLockTimeoutMs 15000, empty NodeEndpoints.
    let a = [1u8; 16];
    let b = [2u8; 16];
    let body = ShareFetchedPartition::partition_response(99, 0);
    let entries = [
        (a, 0, body.clone()),
        (b, 1, body.clone()),
        (a, 3, body.clone()),
    ];
    let topics = ShareFetchResponse::to_message(&entries);
    assert_eq!(topics.len(), 2, "non-adjacent same topicId still merges");

    let mut v0_none = BytesMut::new();
    ShareFetchResponse::of(&mut v0_none, 0, 0, 0, &entries, &[]).unwrap();
    let mut v0_conv = BytesMut::new();
    encode_share_fetch_response(&mut v0_conv, 0, &topics).unwrap();
    assert_eq!(
        v0_none, v0_conv,
        "v0 of(NONE, 0, empty) matches convenience encode"
    );

    let mut v1_none = BytesMut::new();
    ShareFetchResponse::of(&mut v1_none, 1, 0, 0, &entries, &[]).unwrap();
    let mut v1_conv = BytesMut::new();
    encode_share_fetch_response(&mut v1_conv, 1, &topics).unwrap();
    assert_ne!(
        v1_none, v1_conv,
        "v1 of writes AcquisitionLockTimeoutMs 0; convenience encode writes 15000"
    );

    let err = crate::error::GROUP_AUTHORIZATION_FAILED;
    let throttle = 3_600_000;
    for version in [0i16, 1] {
        let mut buf = BytesMut::new();
        ShareFetchResponse::of(&mut buf, version, err, throttle, &entries, &[]).unwrap();
        let mut cur = buf.as_ref();
        let (decoded, endpoints, throttle_time_ms, error_message, lock_ms, error_code) =
            decode_share_fetch_response(&mut cur, version).unwrap();
        assert!(cur.is_empty(), "{} bytes left over", cur.len());
        assert_eq!(decoded, topics);
        assert!(endpoints.is_empty());
        assert_eq!(throttle_time_ms, throttle);
        assert_eq!(error_message, None);
        assert_eq!(error_code, err);
        assert_eq!(lock_ms, 0);
    }

    check_share_fetch_of_encode(0, err, throttle, &entries, &[]);
    check_share_fetch_of_encode(1, err, throttle, &entries, &[]);
    check_share_fetch_of_encode(0, 0, 0, &[], &[]);
    check_share_fetch_of_encode(1, 0, 0, &[], &[]);

    let mut of_buf = BytesMut::new();
    ShareFetchResponse::of(&mut of_buf, 1, err, throttle, &entries, &[]).unwrap();
    let mut with_throttle = BytesMut::new();
    encode_share_fetch_response_with_throttle(&mut with_throttle, 1, &topics, throttle).unwrap();
    assert_ne!(
        of_buf, with_throttle,
        "of writes ErrorCode and AcquisitionLockTimeoutMs 0"
    );
    let mut with_err = BytesMut::new();
    encode_share_fetch_response_with_error_code(&mut with_err, 1, &topics, err).unwrap();
    assert_ne!(
        of_buf, with_err,
        "of writes ThrottleTimeMs from the argument"
    );

    let endpoint = NodeEndpoint::new(1, "h", 9092, None);
    let mut with_ep = BytesMut::new();
    ShareFetchResponse::of(
        &mut with_ep,
        1,
        err,
        throttle,
        &entries,
        std::slice::from_ref(&endpoint),
    )
    .unwrap();
    check_share_fetch_of_encode(1, err, throttle, &entries, std::slice::from_ref(&endpoint));
    let mut conv_ep = BytesMut::new();
    encode_share_fetch_response_with_endpoints(
        &mut conv_ep,
        1,
        &topics,
        std::slice::from_ref(&endpoint),
    )
    .unwrap();
    assert_ne!(
        with_ep, conv_ep,
        "of writes throttle / ErrorCode / AcquisitionLockTimeoutMs 0; with_endpoints writes 0 / 0 / 15000"
    );
}
fn check_share_fetch_of_encode(
    version: i16,
    error_code: i16,
    throttle_time_ms: i32,
    entries: &[([u8; 16], i32, ShareFetchedPartition)],
    endpoints: &[NodeEndpoint],
) {
    let mut buf = BytesMut::new();
    ShareFetchResponse::of(
        &mut buf,
        version,
        error_code,
        throttle_time_ms,
        entries,
        endpoints,
    )
    .unwrap();
    let mut cur = buf.as_ref();
    drop(decode_share_fetch_response(&mut cur, version).unwrap());
    assert!(cur.is_empty(), "{} bytes left over", cur.len());
}
