use super::super::add_offsets::AddOffsetsToTxnResponse;
use super::super::add_partitions::AddPartitionsToTxnResponse;
use super::super::markers::{WritableTxnMarker, WritableTxnMarkerTopic};
use super::super::offset_commit::{TxnOffsetCommitRequest, TxnOffsetCommitResponse};
use super::*;

#[test]
fn transaction_v2_version_caps_match_java() {
    assert_eq!(EndTxnRequest::LAST_STABLE_VERSION_BEFORE_TRANSACTION_V2, 4);
    assert_eq!(
        TxnOffsetCommitRequest::LAST_STABLE_VERSION_BEFORE_TRANSACTION_V2,
        4
    );
    assert!(!AddPartitionsToTxnResponse::should_client_throttle(0));
    assert!(AddPartitionsToTxnResponse::should_client_throttle(1));
    assert!(!AddOffsetsToTxnResponse::should_client_throttle(0));
    assert!(AddOffsetsToTxnResponse::should_client_throttle(1));
    assert!(!EndTxnResponse::should_client_throttle(0));
    assert!(EndTxnResponse::should_client_throttle(1));
    assert!(!TxnOffsetCommitResponse::should_client_throttle(0));
    assert!(TxnOffsetCommitResponse::should_client_throttle(1));
}
#[test]
fn transaction_result_matches_java() {
    assert!(!TransactionResult::Abort.id());
    assert!(TransactionResult::Commit.id());
    assert_eq!(TransactionResult::from_id(false), TransactionResult::Abort);
    assert_eq!(TransactionResult::from_id(true), TransactionResult::Commit);
    assert_eq!(TransactionResult::Abort.to_string(), "ABORT");
    assert_eq!(TransactionResult::Commit.to_string(), "COMMIT");
    let mut buf = BytesMut::new();
    encode_end_txn_request(&mut buf, 0, "tx", 9, 1, TransactionResult::Commit.id()).unwrap();
    let mut cur = buf.as_ref();
    let (_, _, _, committed) = decode_end_txn_request(&mut cur, 0).unwrap();
    assert!(committed);
    assert_eq!(
        TransactionResult::from_id(committed),
        TransactionResult::Commit
    );
    let marker = WritableTxnMarker {
        producer_id: 1000,
        producer_epoch: 0,
        transaction_result: TransactionResult::Abort.id(),
        topics: vec![WritableTxnMarkerTopic {
            name: "t".into(),
            partitions: vec![0, 1],
        }],
        coordinator_epoch: 1,
    };
    assert_eq!(
        marker.to_string(),
        "TxnMarkerEntry{producerId=1000, producerEpoch=0, coordinatorEpoch=1, result=ABORT, partitions=[t-0, t-1]}"
    );
    let commit = WritableTxnMarker {
        producer_id: 1,
        producer_epoch: 2,
        transaction_result: TransactionResult::Commit.id(),
        topics: vec![],
        coordinator_epoch: 3,
    };
    assert_eq!(
        commit.to_string(),
        "TxnMarkerEntry{producerId=1, producerEpoch=2, coordinatorEpoch=3, result=COMMIT, partitions=[]}"
    );
}
#[test]
fn end_txn_response_throttle_time_ms_matches_java() {
    // Kafka 4.0.0 EndTxnResponse.json ThrottleTimeMs is versions 0+ (INT32 on
    // spoken v0–v5; first field). KIP-219 only changes shouldClientThrottle (v1+).
    // Empty-error v0 == v1 == v2 (classic); v3 == v4 (flexible;
    // TRANSACTION_ABORTABLE same layout); v5 adds ProducerId / ProducerEpoch.
    // Top-level ErrorCode is at bytes 4–5.
    for version in [0, 1, 2, 3, 4, 5] {
        let mut buf = BytesMut::new();
        encode_end_txn_response_with_throttle(
            &mut buf,
            version,
            0,
            RecordBatch::NO_PRODUCER_ID,
            RecordBatch::NO_PRODUCER_EPOCH,
            3_600_000,
        )
        .unwrap();
        let mut cur = buf.as_ref();
        let (decoded, pid, epoch, throttle) = decode_end_txn_response(&mut cur, version).unwrap();
        assert_eq!(decoded, 0);
        assert_eq!(pid, RecordBatch::NO_PRODUCER_ID);
        assert_eq!(epoch, RecordBatch::NO_PRODUCER_EPOCH);
        assert_eq!(throttle, 3_600_000);
        assert!(
            cur.is_empty(),
            "EndTxn v{version} ThrottleTimeMs has unread bytes"
        );
    }

    let mut with = BytesMut::new();
    encode_end_txn_response_with_throttle(
        &mut with,
        0,
        0,
        RecordBatch::NO_PRODUCER_ID,
        RecordBatch::NO_PRODUCER_EPOCH,
        3_600_000,
    )
    .unwrap();
    let mut zero = BytesMut::new();
    encode_end_txn_response_with_throttle(
        &mut zero,
        0,
        0,
        RecordBatch::NO_PRODUCER_ID,
        RecordBatch::NO_PRODUCER_EPOCH,
        0,
    )
    .unwrap();
    assert_ne!(
        &with[..],
        &zero[..],
        "v0 ThrottleTimeMs is not always the JSON default 0"
    );
    let mut conv = BytesMut::new();
    encode_end_txn_response(
        &mut conv,
        0,
        0,
        RecordBatch::NO_PRODUCER_ID,
        RecordBatch::NO_PRODUCER_EPOCH,
    )
    .unwrap();
    assert_eq!(
        &conv[..],
        &zero[..],
        "encode_end_txn_response still writes ThrottleTimeMs 0"
    );

    let mut v1_with = BytesMut::new();
    encode_end_txn_response_with_throttle(
        &mut v1_with,
        1,
        0,
        RecordBatch::NO_PRODUCER_ID,
        RecordBatch::NO_PRODUCER_EPOCH,
        3_600_000,
    )
    .unwrap();
    let mut v2_with = BytesMut::new();
    encode_end_txn_response_with_throttle(
        &mut v2_with,
        2,
        0,
        RecordBatch::NO_PRODUCER_ID,
        RecordBatch::NO_PRODUCER_EPOCH,
        3_600_000,
    )
    .unwrap();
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
    encode_end_txn_response_with_throttle(
        &mut v3_with,
        3,
        0,
        RecordBatch::NO_PRODUCER_ID,
        RecordBatch::NO_PRODUCER_EPOCH,
        3_600_000,
    )
    .unwrap();
    assert_ne!(&v2_with[..], &v3_with[..], "v3 adds compact tagged fields");
    let mut v4_with = BytesMut::new();
    encode_end_txn_response_with_throttle(
        &mut v4_with,
        4,
        0,
        RecordBatch::NO_PRODUCER_ID,
        RecordBatch::NO_PRODUCER_EPOCH,
        3_600_000,
    )
    .unwrap();
    assert_eq!(
        &v3_with[..],
        &v4_with[..],
        "empty-error ThrottleTimeMs bodies: v3 == v4"
    );
    let mut v5_with = BytesMut::new();
    encode_end_txn_response_with_throttle(
        &mut v5_with,
        5,
        0,
        RecordBatch::NO_PRODUCER_ID,
        RecordBatch::NO_PRODUCER_EPOCH,
        3_600_000,
    )
    .unwrap();
    assert_ne!(
        &v4_with[..],
        &v5_with[..],
        "v5 adds ProducerId / ProducerEpoch"
    );
}
#[test]
fn end_txn_request_build_matches_java() {
    // Java 4.0 EndTxnRequest.Builder.build: !isTransactionV2Enabled caps the
    // version at LAST_STABLE_VERSION_BEFORE_TRANSACTION_V2.
    assert_eq!(EndTxnRequest::build(0, true), 0);
    assert_eq!(EndTxnRequest::build(0, false), 0);
    assert_eq!(EndTxnRequest::build(3, true), 3);
    assert_eq!(EndTxnRequest::build(4, false), 4);
    assert_eq!(EndTxnRequest::build(5, true), 5);
    assert_eq!(
        EndTxnRequest::build(5, false),
        EndTxnRequest::LAST_STABLE_VERSION_BEFORE_TRANSACTION_V2,
        "v5 without transaction V2 is capped at 4"
    );

    for version in 0..=5_i16 {
        let built = EndTxnRequest::build(version, true);
        assert_eq!(built, version);
        let mut buf = BytesMut::new();
        encode_end_txn_request(&mut buf, built, "tx", 9, 1, TransactionResult::Commit.id())
            .unwrap();
        let mut cur = &buf[..];
        let _decoded = decode_end_txn_request(&mut cur, built).unwrap();
        assert!(cur.is_empty(), "{} bytes left over", cur.len());
    }
    let capped = EndTxnRequest::build(5, false);
    assert_eq!(capped, 4);
    let mut buf = BytesMut::new();
    encode_end_txn_request(&mut buf, capped, "tx", 9, 1, TransactionResult::Abort.id()).unwrap();
    let mut cur = &buf[..];
    let (.., committed) = decode_end_txn_request(&mut cur, capped).unwrap();
    assert!(!committed);
    assert!(cur.is_empty(), "{} bytes left over", cur.len());
}
#[test]
fn end_txn_roundtrip() {
    let mut buf = BytesMut::new();
    encode_end_txn_request(&mut buf, 0, "tx", 9, 1, true).unwrap();
    let mut cur = &buf[..];
    let (tid, pid, epoch, committed) = decode_end_txn_request(&mut cur, 0).unwrap();
    assert_eq!((tid.as_str(), pid, epoch, committed), ("tx", 9, 1, true));
    assert!(cur.is_empty());
    let mut resp = BytesMut::new();
    encode_end_txn_response(
        &mut resp,
        0,
        0,
        RecordBatch::NO_PRODUCER_ID,
        RecordBatch::NO_PRODUCER_EPOCH,
    )
    .unwrap();
    let mut cur = &resp[..];
    assert_eq!(
        decode_end_txn_response(&mut cur, 0).unwrap(),
        (
            0,
            RecordBatch::NO_PRODUCER_ID,
            RecordBatch::NO_PRODUCER_EPOCH,
            0
        )
    );
    assert!(cur.is_empty());
}
#[test]
fn end_txn_v3_roundtrip_reads_every_byte() {
    let mut req = BytesMut::new();
    encode_end_txn_request(&mut req, 3, "tx", 9, 1, true).unwrap();
    let mut cur = &req[..];
    let (tid, pid, epoch, committed) = decode_end_txn_request(&mut cur, 3).unwrap();
    assert_eq!((tid.as_str(), pid, epoch, committed), ("tx", 9, 1, true));
    assert!(cur.is_empty(), "{} bytes left over", cur.len());

    let mut resp = BytesMut::new();
    encode_end_txn_response(
        &mut resp,
        3,
        0,
        RecordBatch::NO_PRODUCER_ID,
        RecordBatch::NO_PRODUCER_EPOCH,
    )
    .unwrap();
    let mut cur = &resp[..];
    assert_eq!(
        decode_end_txn_response(&mut cur, 3).unwrap(),
        (
            0,
            RecordBatch::NO_PRODUCER_ID,
            RecordBatch::NO_PRODUCER_EPOCH,
            0
        )
    );
    assert!(cur.is_empty(), "{} bytes left over", cur.len());

    req.clear();
    encode_end_txn_request(&mut req, 4, "tx", 9, 1, false).unwrap();
    let mut cur = &req[..];
    let (tid, pid, epoch, committed) = decode_end_txn_request(&mut cur, 4).unwrap();
    assert_eq!((tid.as_str(), pid, epoch, committed), ("tx", 9, 1, false));
    assert!(cur.is_empty(), "EndTxn v4 shares the v3 layout");

    req.clear();
    encode_end_txn_request(&mut req, 5, "tx", 9, 1, true).unwrap();
    let mut cur = &req[..];
    let (tid, pid, epoch, committed) = decode_end_txn_request(&mut cur, 5).unwrap();
    assert_eq!((tid.as_str(), pid, epoch, committed), ("tx", 9, 1, true));
    assert!(cur.is_empty(), "EndTxn v5 request shares the v3 layout");

    let mut resp = BytesMut::new();
    encode_end_txn_response(&mut resp, 5, 0, 9, 2).unwrap();
    let mut cur = &resp[..];
    assert_eq!(decode_end_txn_response(&mut cur, 5).unwrap(), (0, 9, 2, 0));
    assert!(cur.is_empty(), "{} bytes left over", cur.len());
    req.clear();
    assert!(
        encode_end_txn_request(&mut req, 6, "tx", 9, 1, true).is_err(),
        "EndTxn v6+ is not spoken"
    );
}
#[test]
fn end_txn_v3_request_matches_compact_layout() {
    // Compact "tx", pid 9, epoch 1, committed true, tagged.
    const REQ: &[u8] = &[
        0x03, 0x74, 0x78, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x09, 0x00, 0x01, 0x01, 0x00,
    ];
    let mut buf = BytesMut::new();
    encode_end_txn_request(&mut buf, 3, "tx", 9, 1, true).unwrap();
    assert_eq!(&buf[..], REQ);
}
#[test]
fn end_txn_v3_response_matches_compact_layout() {
    // Throttle 0, error 0, tagged.
    const RESP: &[u8] = &[0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00];
    let mut buf = BytesMut::new();
    encode_end_txn_response(
        &mut buf,
        3,
        0,
        RecordBatch::NO_PRODUCER_ID,
        RecordBatch::NO_PRODUCER_EPOCH,
    )
    .unwrap();
    assert_eq!(&buf[..], RESP);
}
#[test]
fn end_txn_v5_response_matches_compact_layout() {
    // Throttle 0, error 0, pid 9, epoch 2, tagged.
    const RESP: &[u8] = &[
        0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x09, 0x00,
        0x02, 0x00,
    ];
    let mut buf = BytesMut::new();
    encode_end_txn_response(&mut buf, 5, 0, 9, 2).unwrap();
    assert_eq!(&buf[..], RESP);
}
#[test]
fn end_txn_error_response_matches_java() {
    // Java EndTxnRequest.getErrorResponse sets throttleTimeMs from
    // the argument. Crate convenience encode still writes 0.
    // ProducerId / ProducerEpoch stay JSON defaults (-1) on v5+.
    for version in [0_i16, 3, 5] {
        let mut expected = BytesMut::new();
        encode_end_txn_response(
            &mut expected,
            version,
            16,
            RecordBatch::NO_PRODUCER_ID,
            RecordBatch::NO_PRODUCER_EPOCH,
        )
        .unwrap();
        let mut got = BytesMut::new();
        EndTxnRequest::error_response(&mut got, version, 16, 0).unwrap();
        assert_eq!(
            &got[..],
            &expected[..],
            "EndTxn v{version} getErrorResponse must match sentinel encode"
        );
        let mut cur = &got[..];
        let (err, pid, epoch, ..) = decode_end_txn_response(&mut cur, version).unwrap();
        assert_eq!(err, 16);
        assert_eq!(pid, RecordBatch::NO_PRODUCER_ID);
        assert_eq!(epoch, RecordBatch::NO_PRODUCER_EPOCH);
        assert!(cur.is_empty(), "{} bytes left over", cur.len());
    }
    let mut v3 = BytesMut::new();
    EndTxnRequest::error_response(&mut v3, 3, 16, 0).unwrap();
    let mut v5 = BytesMut::new();
    EndTxnRequest::error_response(&mut v5, 5, 16, 0).unwrap();
    assert_ne!(
        &v3[..],
        &v5[..],
        "v5 getErrorResponse includes ProducerId / ProducerEpoch JSON defaults"
    );
}
#[test]
fn end_txn_request_error_response_matches_java() {
    // Java 4.0 EndTxnRequest.getErrorResponse writes ErrorCode from
    // Errors.forException and ThrottleTimeMs from the argument. ProducerId /
    // ProducerEpoch stay JSON defaults (-1) on v5+. Convenience encode still
    // writes ThrottleTimeMs 0.
    let code = 16_i16;
    for version in [0_i16, 3, 5] {
        let mut buf = BytesMut::new();
        EndTxnRequest::error_response(&mut buf, version, code, 3_600_000).unwrap();
        let mut cur = buf.as_ref();
        let (err, pid, epoch, throttle) = decode_end_txn_response(&mut cur, version).unwrap();
        assert_eq!(err, code);
        assert_eq!(pid, RecordBatch::NO_PRODUCER_ID);
        assert_eq!(epoch, RecordBatch::NO_PRODUCER_EPOCH);
        assert_eq!(throttle, 3_600_000);
        check_end_txn_error_response(version, cur);

        let mut expected = BytesMut::new();
        encode_end_txn_response_with_throttle(
            &mut expected,
            version,
            code,
            RecordBatch::NO_PRODUCER_ID,
            RecordBatch::NO_PRODUCER_EPOCH,
            3_600_000,
        )
        .unwrap();
        assert_eq!(&buf[..], &expected[..]);
    }

    let mut conv = BytesMut::new();
    encode_end_txn_response(
        &mut conv,
        0,
        code,
        RecordBatch::NO_PRODUCER_ID,
        RecordBatch::NO_PRODUCER_EPOCH,
    )
    .unwrap();
    let mut with = BytesMut::new();
    EndTxnRequest::error_response(&mut with, 0, code, 3_600_000).unwrap();
    assert_ne!(
        &with[..],
        &conv[..],
        "EndTxn Request.getErrorResponse must write the throttleTimeMs argument"
    );
    let mut zero = BytesMut::new();
    EndTxnRequest::error_response(&mut zero, 0, code, 0).unwrap();
    assert_eq!(
        &zero[..],
        &conv[..],
        "EndTxn Request.getErrorResponse throttle 0 matches convenience encode"
    );
    let mut v3 = BytesMut::new();
    EndTxnRequest::error_response(&mut v3, 3, code, 3_600_000).unwrap();
    let mut v5 = BytesMut::new();
    EndTxnRequest::error_response(&mut v5, 5, code, 3_600_000).unwrap();
    assert_ne!(
        &v3[..],
        &v5[..],
        "v5 Request.getErrorResponse includes ProducerId / ProducerEpoch JSON defaults"
    );
}
fn check_end_txn_error_response(version: i16, cur: &[u8]) {
    let msg = match version {
        0 => "EndTxn v0 Request.getErrorResponse has unread bytes",
        3 => "EndTxn v3 Request.getErrorResponse has unread bytes",
        5 => "EndTxn v5 Request.getErrorResponse has unread bytes",
        _ => "EndTxn Request.getErrorResponse has unread bytes",
    };
    assert!(cur.is_empty(), "{msg}; {} bytes left over", cur.len());
}
#[test]
fn end_txn_response_error_counts_matches_java() {
    // Java EndTxnResponse.errorCounts:
    // Collections.singletonMap(Errors.forCode(data.errorCode()), 1), including
    // NONE.
    assert_eq!(
        EndTxnResponse::error_counts(0),
        HashMap::from([(0, 1)]),
        "NONE is a singleton 1, not an empty map"
    );
    assert_eq!(
        EndTxnResponse::error_counts(crate::error::NOT_COORDINATOR),
        HashMap::from([(crate::error::NOT_COORDINATOR, 1)])
    );
    for version in 0..=5_i16 {
        let mut resp = BytesMut::new();
        encode_end_txn_response(
            &mut resp,
            version,
            crate::error::NOT_COORDINATOR,
            RecordBatch::NO_PRODUCER_ID,
            RecordBatch::NO_PRODUCER_EPOCH,
        )
        .unwrap();
        let mut cur = &resp[..];
        let (err, ..) = decode_end_txn_response(&mut cur, version).unwrap();
        assert_eq!(
            EndTxnResponse::error_counts(err),
            HashMap::from([(crate::error::NOT_COORDINATOR, 1)]),
            "EndTxn v{version} errorCounts must count the decoded code"
        );
        assert!(cur.is_empty(), "{} bytes left over", cur.len());
    }
}
