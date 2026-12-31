use super::acknowledge::{
    check_share_acknowledge_version, decode_share_acknowledge_request,
    decode_share_acknowledge_response, decode_share_acknowledge_topics_response_with_lock_timeout,
    encode_share_acknowledge_request, encode_share_acknowledge_response, ShareAcknowledgeRequest,
};
use super::fetch::{
    check_share_fetch_version, decode_share_fetch_request, decode_share_fetch_response,
    decode_share_fetch_response_reusing, encode_share_fetch_request, encode_share_fetch_response,
    AcquiredRange, ShareFetchPartition, ShareFetchRequest, ShareFetchTopic, ShareFetchedPartition,
    ShareFetchedTopic,
};
use super::*;
use crate::protocol::records::{Record, RecordBatch};
use bytes::Bytes;

#[test]
fn share_fetch_and_acknowledge_roundtrip() {
    let rec = Record {
        offset: 0,
        timestamp: 1,
        key: None,
        value: Some(Bytes::from_static(b"s")),
        headers: vec![],
    };
    let topics = vec![ShareFetchedTopic {
        topic_id: [0u8; 16],
        partitions: vec![ShareFetchedPartition {
            partition: 0,
            error_code: 0,
            error_message: None,
            acknowledge_error_code: 0,
            acknowledge_error_message: None,
            current_leader_id: 0,
            current_leader_epoch: 0,
            records: vec![RecordBatch::from_records(vec![rec])],
            acquired: vec![AcquiredRange {
                first_offset: 0,
                last_offset: 0,
                delivery_count: 1,
            }],
        }],
    }];
    let mut buf = BytesMut::new();
    encode_share_fetch_response(&mut buf, 1, &topics).unwrap();
    let (decoded, ..) = decode_share_fetch_response(&mut &buf[..], 1).unwrap();
    assert_eq!(decoded[0].partitions[0].acquired[0].first_offset, 0);
    assert_eq!(
        decoded[0].partitions[0].records[0].records[0]
            .value
            .as_deref(),
        Some(&b"s"[..])
    );
    let ((cooperative, ..), _, _) =
        decode_share_fetch_response_reusing(&mut &buf[..], 1, usize::MAX, Vec::new()).unwrap();
    assert_eq!(
        cooperative[0].partitions[0].records[0].records[0]
            .value
            .as_deref(),
        Some(&b"s"[..])
    );
    assert_eq!(
        cooperative[0].partitions[0].acquired[0].delivery_count,
        decoded[0].partitions[0].acquired[0].delivery_count
    );

    let req_topics = vec![ShareFetchTopic {
        topic_id: [0u8; 16],
        partitions: vec![ShareFetchPartition {
            partition: 0,
            partition_max_bytes: 1024,
            acknowledgements: vec![],
        }],
    }];
    buf.clear();
    encode_share_fetch_request(&mut buf, 1, "sg", "m1", 0, 10, 1, 1024, 16, &req_topics).unwrap();
    let mut cur = &buf[..];
    let (gid, mid, epoch, max_records, got, ..) = decode_share_fetch_request(&mut cur, 1).unwrap();
    assert_eq!(
        (gid.as_str(), mid.as_str(), epoch, max_records),
        ("sg", "m1", 0, 16)
    );
    assert_eq!(got[0].partitions[0].partition, 0);
    assert_eq!(
        got[0].partitions[0].partition_max_bytes, 0,
        "v1 omits PartitionMaxBytes; decode fills 0"
    );
    assert!(!cur.has_remaining(), "v1 request has unread bytes");

    buf.clear();
    encode_share_acknowledge_request(
        &mut buf,
        1,
        "sg",
        "m1",
        1,
        [0u8; 16],
        &[(
            0,
            vec![AcknowledgementBatch {
                first_offset: 0,
                last_offset: 2,
                types: vec![ACK_ACCEPT],
            }],
        )],
    )
    .unwrap();
    let (gid, mid, _e, acks) = decode_share_acknowledge_request(&mut &buf[..], 1).unwrap();
    assert_eq!(gid, "sg");
    assert_eq!(mid, "m1");
    assert_eq!(acks[0].2[0].types, vec![ACK_ACCEPT]);
    assert_eq!(acks[0].2[0].last_offset, 2);
    buf.clear();
    encode_share_acknowledge_response(&mut buf, 1, 0).unwrap();
    assert_eq!(
        decode_share_acknowledge_response(&mut &buf[..], 1).unwrap(),
        0
    );
}
#[test]
fn share_fetch_and_acknowledge_support_current_versions_and_reject_unknown() {
    assert_eq!(SHARE_FETCH_SUPPORTED_VERSIONS, [0, 1, 2]);
    assert_eq!(SHARE_ACKNOWLEDGE_SUPPORTED_VERSIONS, [0, 1, 2]);
    assert_eq!(SHARE_FETCH_CRATE_MAX_VERSION, 2);
    assert_eq!(SHARE_ACKNOWLEDGE_CRATE_MAX_VERSION, 2);
    for version in [0_i16, 1, 2] {
        assert_eq!(check_share_fetch_version(version).unwrap(), version);
        assert_eq!(check_share_acknowledge_version(version).unwrap(), version);
        let mut bytes = BytesMut::new();
        ShareFetchRequest::error_response(&mut bytes, version, 122, 13).unwrap();
        let mut cur = bytes.as_ref();
        let (topics, endpoints, throttle, message, lock_timeout, code) =
            decode_share_fetch_response(&mut cur, version).unwrap();
        assert!(cur.is_empty());
        assert!(topics.is_empty());
        assert!(endpoints.is_empty());
        assert_eq!((throttle, message, lock_timeout, code), (13, None, 0, 122));
        bytes.clear();
        ShareAcknowledgeRequest::error_response(&mut bytes, version, 30, 9).unwrap();
        let mut cur = bytes.as_ref();
        let (code, topics, endpoints, throttle, message, lock_timeout) =
            decode_share_acknowledge_topics_response_with_lock_timeout(&mut cur, version).unwrap();
        assert!(cur.is_empty());
        assert!(topics.is_empty());
        assert!(endpoints.is_empty());
        assert_eq!((code, throttle, message, lock_timeout), (30, 9, None, 0));
    }
    for version in [-1, 3] {
        assert!(check_share_fetch_version(version).is_err());
        assert!(check_share_acknowledge_version(version).is_err());
    }
    assert_eq!(
        crate::protocol::api_keys::pick_version(2, 2, 0, SHARE_FETCH_CRATE_MAX_VERSION),
        Some(2)
    );
    assert_eq!(
        crate::protocol::api_keys::pick_version(1, 2, 0, SHARE_ACKNOWLEDGE_CRATE_MAX_VERSION),
        Some(2)
    );
}
