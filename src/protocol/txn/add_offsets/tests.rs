use super::*;

#[test]
fn add_offsets_to_txn_response_throttle_time_ms_matches_java() {
    // Kafka 4.0.0 AddOffsetsToTxnResponse.json ThrottleTimeMs is versions 0+
    // (INT32 on spoken v0–v4; first field). KIP-219 only changes
    // shouldClientThrottle (v1+). Empty-error v0 == v1 == v2 (classic); v3 == v4
    // (flexible; TRANSACTION_ABORTABLE same layout). Top-level ErrorCode is at
    // bytes 4–5.
    for version in [0, 1, 2, 3, 4] {
        let mut buf = BytesMut::new();
        encode_add_offsets_to_txn_response_with_throttle(&mut buf, version, 0, 3_600_000).unwrap();
        let mut cur = buf.as_ref();
        let (decoded, throttle) = decode_add_offsets_to_txn_response(&mut cur, version).unwrap();
        assert_eq!(decoded, 0);
        assert_eq!(throttle, 3_600_000);
        assert!(
            cur.is_empty(),
            "AddOffsetsToTxn v{version} ThrottleTimeMs has unread bytes"
        );
    }

    let mut with = BytesMut::new();
    encode_add_offsets_to_txn_response_with_throttle(&mut with, 0, 0, 3_600_000).unwrap();
    let mut zero = BytesMut::new();
    encode_add_offsets_to_txn_response_with_throttle(&mut zero, 0, 0, 0).unwrap();
    assert_ne!(
        &with[..],
        &zero[..],
        "v0 ThrottleTimeMs is not always the JSON default 0"
    );
    let mut conv = BytesMut::new();
    encode_add_offsets_to_txn_response(&mut conv, 0, 0).unwrap();
    assert_eq!(
        &conv[..],
        &zero[..],
        "encode_add_offsets_to_txn_response still writes ThrottleTimeMs 0"
    );

    let mut v1_with = BytesMut::new();
    encode_add_offsets_to_txn_response_with_throttle(&mut v1_with, 1, 0, 3_600_000).unwrap();
    let mut v2_with = BytesMut::new();
    encode_add_offsets_to_txn_response_with_throttle(&mut v2_with, 2, 0, 3_600_000).unwrap();
    assert_eq!(
        &with[..],
        &v1_with[..],
        "empty-error ThrottleTimeMs bodies: v0 == v1"
    );
    assert_eq!(
        &v1_with[..],
        &v2_with[..],
        "empty-error ThrottleTimeMs bodies: v1 == v2"
    );
    let mut v3_with = BytesMut::new();
    encode_add_offsets_to_txn_response_with_throttle(&mut v3_with, 3, 0, 3_600_000).unwrap();
    assert_ne!(&v2_with[..], &v3_with[..], "v3 adds compact tagged fields");
    let mut v4_with = BytesMut::new();
    encode_add_offsets_to_txn_response_with_throttle(&mut v4_with, 4, 0, 3_600_000).unwrap();
    assert_eq!(
        &v3_with[..],
        &v4_with[..],
        "empty-error ThrottleTimeMs bodies: v3 == v4"
    );
}
#[test]
fn add_offsets_to_txn_request_error_response_matches_java() {
    // Java 4.0 AddOffsetsToTxnRequest.getErrorResponse: ThrottleTimeMs from the
    // argument, ErrorCode from the exception. Convenience encode still writes
    // ThrottleTimeMs 0.
    check_add_offsets_to_txn_error_response(0, 16, 3_600_000);
    check_add_offsets_to_txn_error_response(0, 0, 0);
    check_add_offsets_to_txn_error_response(2, 16, 3_600_000);
    check_add_offsets_to_txn_error_response(3, 16, 3_600_000);
    check_add_offsets_to_txn_error_response(4, 16, 3_600_000);
    check_add_offsets_to_txn_error_response(4, 0, 0);

    let mut expected = BytesMut::new();
    encode_add_offsets_to_txn_response_with_throttle(&mut expected, 0, 16, 3_600_000).unwrap();
    let mut got = BytesMut::new();
    AddOffsetsToTxnRequest::error_response(&mut got, 0, 16, 3_600_000).unwrap();
    assert_eq!(
        &got[..],
        &expected[..],
        "AddOffsetsToTxn v0 getErrorResponse must match with_throttle encode"
    );
    let mut conv = BytesMut::new();
    encode_add_offsets_to_txn_response(&mut conv, 0, 16).unwrap();
    assert_ne!(
        &got[..],
        &conv[..],
        "getErrorResponse writes ThrottleTimeMs from the argument, not convenience 0"
    );
}
fn check_add_offsets_to_txn_error_response(version: i16, error_code: i16, throttle_time_ms: i32) {
    let mut buf = BytesMut::new();
    AddOffsetsToTxnRequest::error_response(&mut buf, version, error_code, throttle_time_ms)
        .unwrap();
    let mut cur = buf.as_ref();
    let (decoded, throttle) = decode_add_offsets_to_txn_response(&mut cur, version).unwrap();
    assert_eq!(decoded, error_code);
    assert_eq!(throttle, throttle_time_ms);
    assert!(cur.is_empty(), "{} bytes left over", cur.len());
}
#[test]
fn add_offsets_to_txn_response_error_counts_matches_java() {
    // Java AddOffsetsToTxnResponse.errorCounts:
    // Collections.singletonMap(Errors.forCode(data.errorCode()), 1), including
    // NONE. Java AddOffsetsToTxnResponse has no error() helper.
    assert_eq!(
        AddOffsetsToTxnResponse::error_counts(0),
        HashMap::from([(0, 1)]),
        "NONE is a singleton 1, not an empty map"
    );
    assert_eq!(
        AddOffsetsToTxnResponse::error_counts(crate::error::NOT_COORDINATOR),
        HashMap::from([(crate::error::NOT_COORDINATOR, 1)])
    );
    for version in 0..=4_i16 {
        let mut resp = BytesMut::new();
        encode_add_offsets_to_txn_response(&mut resp, version, crate::error::NOT_COORDINATOR)
            .unwrap();
        let mut cur = &resp[..];
        let (err, ..) = decode_add_offsets_to_txn_response(&mut cur, version).unwrap();
        assert_eq!(
            AddOffsetsToTxnResponse::error_counts(err),
            HashMap::from([(crate::error::NOT_COORDINATOR, 1)]),
            "AddOffsetsToTxn v{version} errorCounts must count the decoded code"
        );
        assert!(cur.is_empty(), "{} bytes left over", cur.len());
    }
}
#[test]
fn add_offsets_to_txn_request_producer_id_matches_java() {
    // Kafka 4.0.0 AddOffsetsToTxnRequest.json ProducerId is versions 0+ (INT64
    // after TransactionalId / before ProducerEpoch). Encode already writes
    // producer_id. Decode previously discarded it.
    for version in [0_i16, 1, 2, 3, 4] {
        let mut buf = BytesMut::new();
        encode_add_offsets_to_txn_request(&mut buf, version, "tx", 9, 1, "g").unwrap();
        let mut cur = buf.as_ref();
        let (tid, gid, producer_id, ..) =
            decode_add_offsets_to_txn_request(&mut cur, version).unwrap();
        assert_eq!((tid.as_str(), gid.as_str()), ("tx", "g"));
        assert_eq!(producer_id, 9);
        assert!(
            cur.is_empty(),
            "AddOffsetsToTxn v{version} ProducerId has unread bytes"
        );
    }

    let mut nine = BytesMut::new();
    encode_add_offsets_to_txn_request(&mut nine, 0, "tx", 9, 1, "g").unwrap();
    let mut ten = BytesMut::new();
    encode_add_offsets_to_txn_request(&mut ten, 0, "tx", 10, 1, "g").unwrap();
    assert_ne!(
        &nine[..],
        &ten[..],
        "v0 ProducerId is not always the same INT64"
    );
    let mut cur = nine.as_ref();
    let (_tid, _gid, producer_id, ..) = decode_add_offsets_to_txn_request(&mut cur, 0).unwrap();
    assert_eq!(producer_id, 9);
    assert!(cur.is_empty(), "{} bytes left over", cur.len());
    let mut cur = ten.as_ref();
    let (_tid, _gid, producer_id, ..) = decode_add_offsets_to_txn_request(&mut cur, 0).unwrap();
    assert_eq!(producer_id, 10);
    assert_eq!(
        nine.get(4..12),
        Some([0, 0, 0, 0, 0, 0, 0, 9].as_slice()),
        "v0 classic ProducerId follows TransactionalId STRING tx"
    );

    let mut v1 = BytesMut::new();
    encode_add_offsets_to_txn_request(&mut v1, 1, "tx", 9, 1, "g").unwrap();
    assert_eq!(&nine[..], &v1[..], "ProducerId bodies: v0 == v1");
    let mut v2 = BytesMut::new();
    encode_add_offsets_to_txn_request(&mut v2, 2, "tx", 9, 1, "g").unwrap();
    assert_eq!(&v1[..], &v2[..], "ProducerId bodies: v1 == v2");
    let mut v3 = BytesMut::new();
    encode_add_offsets_to_txn_request(&mut v3, 3, "tx", 9, 1, "g").unwrap();
    assert_ne!(
        &v2[..],
        &v3[..],
        "v3 adds compact strings and tagged fields"
    );
    let mut v4 = BytesMut::new();
    encode_add_offsets_to_txn_request(&mut v4, 4, "tx", 9, 1, "g").unwrap();
    assert_eq!(&v3[..], &v4[..], "ProducerId bodies: v3 == v4");
}
#[test]
fn add_offsets_to_txn_request_producer_epoch_matches_java() {
    // Kafka 4.0.0 AddOffsetsToTxnRequest.json ProducerEpoch is versions 0+ (INT16
    // after ProducerId / before GroupId). Encode already writes producer_epoch.
    // Decode previously discarded it.
    for version in [0_i16, 1, 2, 3, 4] {
        let mut buf = BytesMut::new();
        encode_add_offsets_to_txn_request(&mut buf, version, "tx", 9, 1, "g").unwrap();
        let mut cur = buf.as_ref();
        let (tid, gid, producer_id, producer_epoch) =
            decode_add_offsets_to_txn_request(&mut cur, version).unwrap();
        assert_eq!((tid.as_str(), gid.as_str()), ("tx", "g"));
        assert_eq!(producer_id, 9);
        assert_eq!(producer_epoch, 1);
        assert!(
            cur.is_empty(),
            "AddOffsetsToTxn v{version} ProducerEpoch has unread bytes"
        );
    }

    let mut one = BytesMut::new();
    encode_add_offsets_to_txn_request(&mut one, 0, "tx", 9, 1, "g").unwrap();
    let mut two = BytesMut::new();
    encode_add_offsets_to_txn_request(&mut two, 0, "tx", 9, 2, "g").unwrap();
    assert_ne!(
        &one[..],
        &two[..],
        "v0 ProducerEpoch is not always the same INT16"
    );
    let mut cur = one.as_ref();
    let (.., producer_epoch) = decode_add_offsets_to_txn_request(&mut cur, 0).unwrap();
    assert_eq!(producer_epoch, 1);
    assert!(cur.is_empty(), "{} bytes left over", cur.len());
    let mut cur = two.as_ref();
    let (.., producer_epoch) = decode_add_offsets_to_txn_request(&mut cur, 0).unwrap();
    assert_eq!(producer_epoch, 2);
    assert_eq!(
        one.get(12..14),
        Some([0, 1].as_slice()),
        "v0 classic ProducerEpoch follows TransactionalId STRING tx and ProducerId"
    );

    let mut v1 = BytesMut::new();
    encode_add_offsets_to_txn_request(&mut v1, 1, "tx", 9, 1, "g").unwrap();
    assert_eq!(&one[..], &v1[..], "ProducerEpoch bodies: v0 == v1");
    let mut v2 = BytesMut::new();
    encode_add_offsets_to_txn_request(&mut v2, 2, "tx", 9, 1, "g").unwrap();
    assert_eq!(&v1[..], &v2[..], "ProducerEpoch bodies: v1 == v2");
    let mut v3 = BytesMut::new();
    encode_add_offsets_to_txn_request(&mut v3, 3, "tx", 9, 1, "g").unwrap();
    assert_ne!(
        &v2[..],
        &v3[..],
        "v3 adds compact strings and tagged fields"
    );
    let mut v4 = BytesMut::new();
    encode_add_offsets_to_txn_request(&mut v4, 4, "tx", 9, 1, "g").unwrap();
    assert_eq!(&v3[..], &v4[..], "ProducerEpoch bodies: v3 == v4");
}
#[test]
fn add_offsets_to_txn_v3_roundtrip_reads_every_byte() {
    let mut req = BytesMut::new();
    encode_add_offsets_to_txn_request(&mut req, 3, "tx", 9, 1, "g").unwrap();
    let mut cur = &req[..];
    let (tid, gid, ..) = decode_add_offsets_to_txn_request(&mut cur, 3).unwrap();
    assert_eq!((tid.as_str(), gid.as_str()), ("tx", "g"));
    assert!(cur.is_empty(), "{} bytes left over", cur.len());

    let mut resp = BytesMut::new();
    encode_add_offsets_to_txn_response(&mut resp, 3, 0).unwrap();
    let mut cur = &resp[..];
    assert_eq!(
        decode_add_offsets_to_txn_response(&mut cur, 3).unwrap().0,
        0
    );
    assert!(cur.is_empty(), "{} bytes left over", cur.len());

    req.clear();
    encode_add_offsets_to_txn_request(&mut req, 4, "tx", 9, 1, "g").unwrap();
    let mut cur = &req[..];
    let (tid, gid, ..) = decode_add_offsets_to_txn_request(&mut cur, 4).unwrap();
    assert_eq!((tid.as_str(), gid.as_str()), ("tx", "g"));
    assert!(cur.is_empty(), "AddOffsetsToTxn v4 shares the v3 layout");
    req.clear();
    assert!(
        encode_add_offsets_to_txn_request(&mut req, 5, "tx", 9, 1, "g").is_err(),
        "AddOffsetsToTxn v5+ is not spoken"
    );
}
#[test]
fn add_offsets_to_txn_v3_request_matches_compact_layout() {
    // Compact "tx", pid 9, epoch 1, compact "g", tagged.
    const REQ: &[u8] = &[
        0x03, 0x74, 0x78, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x09, 0x00, 0x01, 0x02, 0x67,
        0x00,
    ];
    let mut buf = BytesMut::new();
    encode_add_offsets_to_txn_request(&mut buf, 3, "tx", 9, 1, "g").unwrap();
    assert_eq!(&buf[..], REQ);
}
#[test]
fn add_offsets_to_txn_v3_response_matches_compact_layout() {
    // Throttle 0, error 0, tagged.
    const RESP: &[u8] = &[0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00];
    let mut buf = BytesMut::new();
    encode_add_offsets_to_txn_response(&mut buf, 3, 0).unwrap();
    assert_eq!(&buf[..], RESP);
}
