use super::super::encode::encode_record_batch;
use super::super::tests::{put_batch_length, put_magic};
use super::*;
use bytes::{Bytes, BytesMut};

#[test]
fn estimate_size_in_bytes_matches_java() {
    assert_eq!(
        Records::record_batch_header_size_in_bytes(),
        RecordBatch::RECORD_BATCH_OVERHEAD
    );
    assert_eq!(
        Records::estimate_size_in_bytes(Compression::None, &[]).unwrap(),
        0
    );
    assert_eq!(
        Records::estimate_size_in_bytes(Compression::Gzip, &[]).unwrap(),
        1024
    );
    let rec = Record {
        offset: 10,
        timestamp: 5,
        key: None,
        value: Some(Bytes::from_static(b"a")),
        headers: vec![],
    };
    let uncompressed = RecordBatch::size_in_bytes_of(std::slice::from_ref(&rec)).unwrap();
    assert_eq!(
        Records::estimate_size_in_bytes(Compression::None, std::slice::from_ref(&rec)).unwrap(),
        uncompressed
    );
    assert_eq!(
        Records::estimate_size_in_bytes_from(10, Compression::None, std::slice::from_ref(&rec))
            .unwrap(),
        uncompressed
    );
    let gzip =
        Records::estimate_size_in_bytes(Compression::Gzip, std::slice::from_ref(&rec)).unwrap();
    assert_eq!(gzip, (uncompressed / 2).clamp(1024, 65_536));
    let huge = vec![Record {
        offset: 0,
        timestamp: 0,
        key: None,
        value: Some(Bytes::from(vec![0u8; 200_000])),
        headers: vec![],
    }];
    assert_eq!(
        Records::estimate_size_in_bytes(Compression::Snappy, &huge).unwrap(),
        65_536
    );
}

#[test]
fn has_matching_magic_matches_java_abstract_records() {
    assert!(Records::has_matching_magic(
        &[],
        RecordBatch::CURRENT_MAGIC_VALUE
    ));
    assert!(Records::has_matching_magic(&[], 0));
    assert!(Records::first_batch(&[]).is_none());
    assert!(Records::last_batch(&[]).is_none());

    let first = RecordBatch::from_records(vec![Record {
        offset: 0,
        timestamp: 1,
        key: None,
        value: Some(Bytes::from_static(b"a")),
        headers: vec![],
    }]);
    let mut second = RecordBatch::from_records(vec![Record {
        offset: 0,
        timestamp: 2,
        key: None,
        value: Some(Bytes::from_static(b"b")),
        headers: vec![],
    }]);
    second.base_offset = 10;
    let batches = [first, second];
    assert!(Records::has_matching_magic(
        &batches,
        RecordBatch::CURRENT_MAGIC_VALUE
    ));
    assert!(!Records::has_matching_magic(&batches, 0));
    assert_eq!(
        Records::first_batch(&batches).map(RecordBatch::base_offset),
        Some(0)
    );
    assert_eq!(
        Records::last_batch(&batches).map(RecordBatch::base_offset),
        Some(10)
    );
    assert_eq!(
        Records::first_batch(std::slice::from_ref(&batches[0])).map(RecordBatch::base_offset),
        Some(0)
    );
    assert_eq!(
        Records::last_batch(std::slice::from_ref(&batches[0])).map(RecordBatch::base_offset),
        Some(0)
    );
}

#[test]
fn first_batch_size_matches_java_memory_records() {
    assert_eq!(Records::first_batch_size(&[]).unwrap(), None);
    assert_eq!(Records::first_batch_size(&[0; 16]).unwrap(), None);
    let mut almost = [0u8; 16];
    put_batch_length(&mut almost, 1i32);
    assert_eq!(Records::first_batch_size(&almost).unwrap(), None);

    let mut buf = [0u8; 17];
    put_batch_length(&mut buf, 14i32);
    put_magic(&mut buf, 2);
    assert_eq!(Records::first_batch_size(&buf).unwrap(), Some(26));
    put_magic(&mut buf, 0);
    assert_eq!(Records::first_batch_size(&buf).unwrap(), Some(26));

    let mut small = [0u8; 17];
    put_batch_length(&mut small, 13i32);
    put_magic(&mut small, 2);
    let err = Records::first_batch_size(&small).unwrap_err().to_string();
    assert!(
        err.contains("Record size 13 is less than the minimum record overhead (14)"),
        "{err}"
    );

    let mut neg = [0u8; 17];
    put_batch_length(&mut neg, -1i32);
    let err = Records::first_batch_size(&neg).unwrap_err().to_string();
    assert!(
        err.contains("Record size -1 is less than the minimum record overhead (14)"),
        "{err}"
    );

    let mut min = [0u8; 17];
    put_batch_length(&mut min, i32::MIN);
    let err = Records::first_batch_size(&min).unwrap_err().to_string();
    assert!(
        err.contains("Record size -2147483648 is less than the minimum record overhead (14)"),
        "{err}"
    );

    let mut bad_magic = [0u8; 17];
    put_batch_length(&mut bad_magic, 14i32);
    put_magic(&mut bad_magic, 3);
    let err = Records::first_batch_size(&bad_magic)
        .unwrap_err()
        .to_string();
    assert!(err.contains("Invalid magic found in record: 3"), "{err}");

    let mut signed_magic = [0u8; 17];
    put_batch_length(&mut signed_magic, 14i32);
    put_magic(&mut signed_magic, 0xff);
    let err = Records::first_batch_size(&signed_magic)
        .unwrap_err()
        .to_string();
    assert!(err.contains("Invalid magic found in record: -1"), "{err}");

    let batch = RecordBatch::from_records(vec![Record {
        offset: 0,
        timestamp: 1,
        key: None,
        value: Some(Bytes::from_static(b"a")),
        headers: vec![],
    }]);
    let mut encoded = BytesMut::new();
    encode_record_batch(&mut encoded, &batch).unwrap();
    let encoded_len = i32::try_from(encoded.len()).unwrap();
    assert_eq!(
        Records::first_batch_size(&encoded).unwrap(),
        Some(encoded_len)
    );
    assert_eq!(encoded_len, batch.size_in_bytes().unwrap());
    assert_eq!(Records::valid_bytes(&encoded).unwrap(), encoded_len);
}

#[test]
fn valid_bytes_matches_java_memory_records() {
    assert_eq!(Records::valid_bytes(&[]).unwrap(), 0);
    assert_eq!(Records::valid_bytes(&[0; 11]).unwrap(), 0);

    let err = Records::valid_bytes(&[0; 16]).unwrap_err().to_string();
    assert!(
        err.contains("Record size 0 is less than the minimum record overhead (14)"),
        "{err}"
    );

    let mut almost = [0u8; 16];
    put_batch_length(&mut almost, 1i32);
    let err = Records::valid_bytes(&almost).unwrap_err().to_string();
    assert!(
        err.contains("Record size 1 is less than the minimum record overhead (14)"),
        "{err}"
    );
    assert!(Records::first_batch_size(&almost).unwrap().is_none());

    let batch = RecordBatch::from_records(vec![Record {
        offset: 0,
        timestamp: 1,
        key: None,
        value: Some(Bytes::from_static(b"a")),
        headers: vec![],
    }]);
    let mut encoded = BytesMut::new();
    encode_record_batch(&mut encoded, &batch).unwrap();
    let encoded_len = i32::try_from(encoded.len()).unwrap();

    let mut truncated = encoded.to_vec();
    truncated.extend_from_slice(&[0u8; 11]);
    assert_eq!(Records::valid_bytes(&truncated).unwrap(), encoded_len);

    let mut two = encoded.clone();
    two.extend_from_slice(&encoded);
    assert_eq!(
        Records::valid_bytes(&two).unwrap(),
        encoded_len.wrapping_mul(2)
    );

    let mut tail_corrupt = encoded.to_vec();
    let mut almost = [0u8; 16];
    put_batch_length(&mut almost, 1i32);
    tail_corrupt.extend_from_slice(&almost);
    let err = Records::valid_bytes(&tail_corrupt).unwrap_err().to_string();
    assert!(
        err.contains("Record size 1 is less than the minimum record overhead (14)"),
        "{err}"
    );

    let err = next_batch_size(&[0u8; 17], 10).unwrap_err().to_string();
    assert!(
        err.contains("Record size 0 is less than the minimum record overhead (14)"),
        "{err}"
    );
    let mut over = [0u8; 17];
    put_batch_length(&mut over, 20i32);
    put_magic(&mut over, 2);
    let err = next_batch_size(&over, 19).unwrap_err().to_string();
    assert!(
        err.contains("Record size 20 exceeds the largest allowable message size (19)."),
        "{err}"
    );
    assert_eq!(next_batch_size(&over, 20).unwrap(), Some(32));
    let mut header_only = [0u8; 12];
    put_batch_length(&mut header_only, 14i32);
    assert_eq!(next_batch_size(&header_only, 20).unwrap(), None);
    let err = next_batch_size(&[0; 12], 20).unwrap_err().to_string();
    assert!(
        err.contains("Record size 0 is less than the minimum record overhead (14)"),
        "{err}"
    );
}
