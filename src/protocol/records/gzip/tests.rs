use super::super::batch::RecordBatch;
use super::super::decode::decode_record_batch;
use super::super::encode::encode_record_batch;
use super::super::record::Record;

use super::super::ATTR_COMPRESSION_CODEC;
use super::*;
use bytes::{Bytes, BytesMut};

#[test]
fn gzip_record_batch_roundtrip() {
    let rec = Record {
        offset: 0,
        timestamp: 9,
        key: None,
        value: Some(Bytes::from_static(b"gzip-payload")),
        headers: vec![],
    };
    let batch = RecordBatch::from_records(vec![rec]).with_compression(Compression::Gzip);
    assert_eq!(
        batch.attributes & ATTR_COMPRESSION_CODEC,
        Compression::Gzip as i16
    );
    assert!(batch.is_compressed());
    let mut buf = BytesMut::new();
    encode_record_batch(&mut buf, &batch).unwrap();
    let decoded = decode_record_batch(&mut &buf[..]).unwrap();
    assert_eq!(
        decoded.records[0].value.as_deref(),
        Some(&b"gzip-payload"[..])
    );
    assert_eq!(
        decoded.attributes & ATTR_COMPRESSION_CODEC,
        Compression::Gzip as i16
    );
}

#[test]
fn gzip_bounded_decompression_and_bomb() {
    let payload = vec![0x42u8; 2048];
    let compressed = Compression::Gzip.codec_compress(&payload).unwrap();

    // Exactly at limit succeeds
    let decomp = gzip_decompress(&compressed, 2048).unwrap();
    assert_eq!(decomp, payload);

    // One-over limit fails
    let err = gzip_decompress(&compressed, 2047).unwrap_err().to_string();
    assert!(
        err.contains("Decompressed batch exceeds maximum allowable size"),
        "{err}"
    );

    // Gzip bomb (500 KB zeroes compressed) with a 10 KB limit
    let bomb_payload = vec![0u8; 500 * 1024];
    let bomb_compressed = Compression::Gzip.codec_compress(&bomb_payload).unwrap();
    let bomb_err = gzip_decompress(&bomb_compressed, 10 * 1024)
        .unwrap_err()
        .to_string();
    assert!(
        bomb_err.contains("Decompressed batch exceeds maximum allowable size"),
        "{bomb_err}"
    );

    // Truncated gzip stream fails with corruption/EOF error, not expansion limit error
    let truncated = &compressed[..compressed.len() / 2];
    let trunc_err = gzip_decompress(truncated, 2048).unwrap_err().to_string();
    assert!(
        !trunc_err.contains("Decompressed batch exceeds maximum allowable size"),
        "{trunc_err}"
    );
}
