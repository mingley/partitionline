use super::super::batch::RecordBatch;
use super::super::decode::decode_record_batch_reusing;
use super::super::encode::{
    batch_header_from, encode_record_batch, write_record_batch, BatchHeader, EncodeRecord,
};
use super::super::record_wire::encode_record;
use super::super::short_keys::try_plain_short_key;
use super::super::tests::{decode_record_err, record_body_before_headers, wrap_record_body};
use super::*;
use bytes::BufMut;
use bytes::BytesMut;

#[test]
fn decode_record_invalid_headers_match_java() {
    let mut negative_count = record_body_before_headers();
    buf::put_varint(&mut negative_count, -1);
    let negative_count_err = decode_record_err(&negative_count);
    assert!(
        negative_count_err.contains("Found invalid number of record headers -1"),
        "{negative_count_err}"
    );

    let mut too_many = record_body_before_headers();
    buf::put_varint(&mut too_many, 10);
    let too_many_err = decode_record_err(&too_many);
    assert!(
        too_many_err.contains(
            "Found invalid number of record headers. 10 is larger than the remaining size of the buffer"
        ),
        "{too_many_err}"
    );

    let mut negative_key = record_body_before_headers();
    buf::put_varint(&mut negative_key, 1);
    buf::put_varint(&mut negative_key, -1);
    let negative_key_err = decode_record_err(&negative_key);
    assert!(
        negative_key_err.contains("Invalid negative header key size -1"),
        "{negative_key_err}"
    );

    let mut leftover = record_body_before_headers();
    buf::put_varint(&mut leftover, 0);
    let consumed = leftover.len();
    leftover.put_u8(0);
    let size = leftover.len();
    let leftover_err = decode_record_err(&leftover);
    assert!(
        leftover_err.contains(&format!(
            "Invalid record size: expected to read {size} bytes in record payload, but instead read {consumed}"
        )),
        "{leftover_err}"
    );

    let mut short = BytesMut::new();
    buf::put_varint(&mut short, 10);
    short.extend_from_slice(&[0, 1, 2]);
    let short_err = decode_record(&mut &short[..], 0, 0)
        .unwrap_err()
        .to_string();
    assert!(
        short_err.contains(
            "Invalid record size: expected 10 bytes in record payload, but instead the buffer has only 3 remaining bytes."
        ),
        "{short_err}"
    );
}

#[test]
fn decode_record_rejects_nonzero_attributes() {
    let mut encoded = BytesMut::new();
    assert!(encode_record(
        &mut encoded,
        &EncodeRecord {
            timestamp: 0,
            key: None,
            value: None,
            headers: &[],
        },
        0,
        0,
        &mut Vec::new(),
    )
    .is_ok());
    let bytes = encoded.to_vec();
    assert_eq!(bytes.get(1).copied(), Some(0));
    let mut good = Bytes::from(bytes.clone());
    assert!(decode_record_from_bytes(&mut good, 0, 0).is_ok());
    let mut flipped = bytes;
    if let Some(slot) = flipped.get_mut(1) {
        *slot = 1;
    }
    let mut bad = Bytes::from(flipped.clone());
    assert!(decode_record_from_bytes(&mut bad, 0, 0).is_err());
    let source = Bytes::from(flipped);
    let mut at = 0;
    assert!(try_plain_short_key::<true>(&source, &mut at, 0, 0).is_none());
    assert_eq!(at, 0);
}

#[test]
fn decode_record_rejects_offset_and_timestamp_overflow() {
    assert_eq!(record_offset(10, 3), Some(13));
    assert_eq!(record_timestamp(1_000, 3), Some(1_003));
    assert_eq!(record_offset(i64::MAX, 1), None);
    assert_eq!(record_timestamp(i64::MAX, 1), None);

    let mut offset_body = BytesMut::new();
    offset_body.put_i8(0);
    buf::put_varlong(&mut offset_body, 0);
    buf::put_varint(&mut offset_body, 1);
    buf::put_varint(&mut offset_body, -1);
    buf::put_varint(&mut offset_body, -1);
    buf::put_varint(&mut offset_body, 0);
    let offset_rec = wrap_record_body(&offset_body);
    let offset_err = decode_record(&mut &offset_rec[..], i64::MAX, 0)
        .unwrap_err()
        .to_string();
    assert!(
        offset_err.contains("record offset overflow"),
        "{offset_err}"
    );

    let mut timestamp_body = BytesMut::new();
    timestamp_body.put_i8(0);
    buf::put_varlong(&mut timestamp_body, 1);
    buf::put_varint(&mut timestamp_body, 0);
    buf::put_varint(&mut timestamp_body, -1);
    buf::put_varint(&mut timestamp_body, -1);
    buf::put_varint(&mut timestamp_body, 0);
    let timestamp_rec = wrap_record_body(&timestamp_body);
    let timestamp_err = decode_record(&mut &timestamp_rec[..], 0, i64::MAX)
        .unwrap_err()
        .to_string();
    assert!(
        timestamp_err.contains("record timestamp overflow"),
        "{timestamp_err}"
    );

    let rec = Record {
        offset: 0,
        timestamp: 0,
        key: None,
        value: Some(Bytes::from_static(b"x")),
        headers: vec![],
    };
    let mut encoded = BytesMut::new();
    encode_record_batch(
        &mut encoded,
        &RecordBatch::from_records(vec![rec.clone(), rec]),
    )
    .unwrap();
    RecordBatch::set_last_offset(&mut encoded, i64::MIN).unwrap();
    assert_eq!(
        RecordBatch::encoded_last_offset(&encoded).unwrap(),
        i64::MIN
    );

    let overflow = Record {
        offset: 0,
        timestamp: i64::MIN,
        key: None,
        value: Some(Bytes::from_static(b"x")),
        headers: vec![],
    };
    let mut batch = RecordBatch::from_records(vec![
        Record {
            timestamp: i64::MAX,
            ..overflow.clone()
        },
        overflow,
    ]);
    batch.base_timestamp = i64::MAX;
    let err = write_record_batch(
        &mut BytesMut::new(),
        &batch_header_from(&batch).unwrap(),
        batch.records.iter().map(EncodeRecord::from_record),
    )
    .unwrap_err()
    .to_string();
    assert!(err.contains("record timestamp overflow"), "{err}");
    let size_err = RecordBatch::size_in_bytes_from(0, &batch.records)
        .unwrap_err()
        .to_string();
    assert!(size_err.contains("record timestamp overflow"), "{size_err}");
    let offset_err = RecordBatch::size_in_bytes_from(i64::MAX, &batch.records)
        .unwrap_err()
        .to_string();
    assert!(
        offset_err.contains("offset delta exceeds i32"),
        "{offset_err}"
    );

    let mut at_end = RecordBatch::from_records(vec![
        Record {
            offset: 0,
            timestamp: 0,
            key: None,
            value: Some(Bytes::from_static(b"a")),
            headers: vec![],
        },
        Record {
            offset: 1,
            timestamp: 0,
            key: None,
            value: Some(Bytes::from_static(b"b")),
            headers: vec![],
        },
    ]);
    at_end.base_offset = i64::MAX;
    let mut buf = BytesMut::from(&b"prefix"[..]);
    let encode_err = encode_record_batch(&mut buf, &at_end)
        .unwrap_err()
        .to_string();
    assert!(
        encode_err.contains("record offset overflow"),
        "{encode_err}"
    );
    assert_eq!(&buf[..], b"prefix");

    let one = Record {
        offset: 0,
        timestamp: 1,
        key: None,
        value: Some(Bytes::from_static(b"a")),
        headers: vec![],
    };
    let mut mismatched = BytesMut::from(&b"keep"[..]);
    let count_err = write_record_batch(
        &mut mismatched,
        &BatchHeader {
            count: 2,
            base_timestamp: 1,
            max_timestamp: 1,
            ..BatchHeader::default()
        },
        std::iter::once(EncodeRecord::from_record(&one)),
    )
    .unwrap_err()
    .to_string();
    assert!(
        count_err.contains("record count differs from header"),
        "{count_err}"
    );
    assert_eq!(&mismatched[..], b"keep");
    let batch_err = decode_record_batch_reusing(
        &mut &encoded[..],
        DEFAULT_MAX_RECORD_BATCH_DECODE_BYTES,
        Vec::new(),
    )
    .unwrap_err()
    .to_string();
    assert!(batch_err.contains("record offset overflow"), "{batch_err}");
}

#[test]
fn wire_negative_delta_wrap_is_not_accepted_by_checked_decoder() {
    let mut body = BytesMut::new();
    body.put_i8(0);
    buf::put_varlong(&mut body, -1);
    buf::put_varint(&mut body, -1);
    buf::put_varint(&mut body, -1);
    buf::put_varint(&mut body, -1);
    buf::put_varint(&mut body, 0);
    let encoded = wrap_record_body(&body);
    let mut wrapped: &[u8] = encoded.as_ref();
    let mut metadata = DecodeMetadataBudget::for_wire_limit(DEFAULT_MAX_RECORD_BATCH_DECODE_BYTES);
    let decoded =
        decode_record_mode::<true, _>(&mut wrapped, i64::MIN, i64::MIN, &mut metadata).unwrap();
    assert_eq!(decoded.offset, i64::MAX);
    assert_eq!(decoded.timestamp, i64::MAX);
    let mut checked: &[u8] = encoded.as_ref();
    assert!(decode_record(&mut checked, i64::MIN, i64::MIN).is_err());
}

#[test]
fn decode_record_uses_wire_offset_delta() {
    let mut inner = BytesMut::new();
    inner.put_i8(0);
    buf::put_varlong(&mut inner, 3);
    buf::put_varint(&mut inner, 7);
    buf::put_varint(&mut inner, -1);
    buf::put_varint(&mut inner, 1);
    inner.extend_from_slice(b"x");
    buf::put_varint(&mut inner, 0);
    let mut rec = BytesMut::new();
    buf::put_varint(&mut rec, buf::i32_from_usize(inner.len()).unwrap());
    rec.extend_from_slice(&inner);
    let decoded = decode_record(&mut &rec[..], 100, 1_000).unwrap();
    assert_eq!(decoded.offset, 107);
    assert_eq!(decoded.timestamp, 1_003);
    assert_eq!(decoded.value.as_deref(), Some(&b"x"[..]));
}
