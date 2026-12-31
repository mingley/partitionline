use super::add_offsets::{
    decode_add_offsets_to_txn_request, decode_add_offsets_to_txn_response,
    encode_add_offsets_to_txn_request, encode_add_offsets_to_txn_response_with_throttle,
};
use super::end_txn::{
    decode_end_txn_request, decode_end_txn_response, encode_end_txn_request,
    encode_end_txn_response_with_throttle, EndTxnRequest,
};
use crate::protocol::records::RecordBatch;
use bytes::BytesMut;

#[test]
fn add_offsets_and_end_txn_round_trips() {
    for version in [0_i16, 2, 3, 4] {
        let mut buf = BytesMut::new();
        encode_add_offsets_to_txn_request(&mut buf, version, "txn-1", 9, 1, "group").unwrap();
        let mut cur = &buf[..];
        let (tid, gid, producer_id, epoch) =
            decode_add_offsets_to_txn_request(&mut cur, version).unwrap();
        assert!(cur.is_empty());
        assert_eq!(tid, "txn-1");
        assert_eq!(gid, "group");
        assert_eq!(producer_id, 9);
        assert_eq!(epoch, 1);

        let mut out = BytesMut::new();
        encode_add_offsets_to_txn_response_with_throttle(&mut out, version, 0, 5).unwrap();
        let mut cur = &out[..];
        let (error, throttle) = decode_add_offsets_to_txn_response(&mut cur, version).unwrap();
        assert!(cur.is_empty());
        assert_eq!(error, 0);
        assert_eq!(throttle, 5);
    }
    for version in [0_i16, 2, 3, 5] {
        let mut buf = BytesMut::new();
        encode_end_txn_request(&mut buf, version, "txn-1", 9, 1, true).unwrap();
        let mut cur = &buf[..];
        let (tid, producer_id, epoch, committed) =
            decode_end_txn_request(&mut cur, version).unwrap();
        assert!(cur.is_empty());
        assert_eq!(tid, "txn-1");
        assert_eq!(producer_id, 9);
        assert_eq!(epoch, 1);
        assert!(committed);

        let mut out = BytesMut::new();
        encode_end_txn_response_with_throttle(&mut out, version, 0, 9, 2, 5).unwrap();
        let mut cur = &out[..];
        let (error, producer_id, epoch, throttle) =
            decode_end_txn_response(&mut cur, version).unwrap();
        assert!(cur.is_empty());
        assert_eq!(error, 0);
        assert_eq!(throttle, 5);
        if version > EndTxnRequest::LAST_STABLE_VERSION_BEFORE_TRANSACTION_V2 {
            assert_eq!(producer_id, 9);
            assert_eq!(epoch, 2);
        } else {
            assert_eq!(producer_id, RecordBatch::NO_PRODUCER_ID);
            assert_eq!(epoch, RecordBatch::NO_PRODUCER_EPOCH);
        }
    }
}
