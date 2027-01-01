use super::super::batch::RecordBatch;
use super::super::compression::Compression;
use super::super::decode::decode_record_batch;
use super::super::encode::encode_record_batch;
use super::super::record::Record;

use super::super::{ATTR_COMPRESSION_CODEC, DEFAULT_MAX_RECORD_BATCH_DECODE_BYTES};
use super::*;
use bytes::Bytes;

#[tokio::test(flavor = "current_thread")]
async fn offloaded_snappy_matches_one_shot() {
    let src = vec![b'x'; INLINE_LIMIT.saturating_add(1)];
    let mut one = Vec::new();
    snappy_compress_into(&src, &mut one).unwrap();
    let mut section = BytesMut::from(src.as_slice());
    let mut two = Vec::new();
    snappy_compress_section(&mut section, &mut two)
        .await
        .unwrap();
    assert_eq!(one, two);
    assert_eq!(section, src.as_slice());
}

#[test]
fn snappy_record_batch_roundtrip() {
    let rec = Record {
        offset: 0,
        timestamp: 11,
        key: None,
        value: Some(Bytes::from_static(b"snappy-payload")),
        headers: vec![],
    };
    let batch = RecordBatch::from_records(vec![rec]).with_compression(Compression::Snappy);
    assert_eq!(
        batch.attributes & ATTR_COMPRESSION_CODEC,
        Compression::Snappy as i16
    );
    let mut buf = BytesMut::new();
    encode_record_batch(&mut buf, &batch).unwrap();
    assert!(
        buf.windows(MAGIC.len()).any(|w| w == MAGIC),
        "produce path must emit snappy-java framing"
    );
    let decoded = decode_record_batch(&mut &buf[..]).unwrap();
    assert_eq!(
        decoded.records[0].value.as_deref(),
        Some(&b"snappy-payload"[..])
    );
    assert_eq!(
        decoded.attributes & ATTR_COMPRESSION_CODEC,
        Compression::Snappy as i16
    );
}

#[test]
fn snappy_decompress_raw_block_from_librdkafka() {
    let payload = b"raw-snappy-from-c-client";
    let raw = snap::raw::Encoder::new().compress_vec(payload).unwrap();
    assert_eq!(
        snappy_decompress(&raw, DEFAULT_MAX_RECORD_BATCH_DECODE_BYTES).unwrap(),
        payload
    );
    let framed = Compression::Snappy.codec_compress(payload).unwrap();
    assert!(framed.starts_with(MAGIC));
    assert_eq!(
        snappy_decompress(&framed, DEFAULT_MAX_RECORD_BATCH_DECODE_BYTES).unwrap(),
        payload
    );
}

#[test]
fn snappy_raw_and_framed_bounded_decompression_and_bomb() {
    let payload = vec![0x37u8; 2048];

    // 1. Raw snappy
    let raw_compressed = snap::raw::Encoder::new().compress_vec(&payload).unwrap();

    // Raw: exactly at limit succeeds
    let raw_decomp = snappy_decompress(&raw_compressed, 2048).unwrap();
    assert_eq!(raw_decomp, payload);

    // Raw: one-over limit fails
    let err = snappy_decompress(&raw_compressed, 2047)
        .unwrap_err()
        .to_string();
    assert!(
        err.contains("Decompressed batch exceeds maximum allowable size"),
        "{err}"
    );

    // Raw: bomb claiming 100 MB uncompressed via varint header with 10 KB limit
    // 100_000_000 = 0x05F5E100 -> varint: [0x80, 0xC2, 0xD7, 0x2F]
    let raw_bomb = [0x80, 0xC2, 0xD7, 0x2F, 0x00, 0x00];
    let raw_bomb_err = snappy_decompress(&raw_bomb, 10 * 1024)
        .unwrap_err()
        .to_string();
    assert!(
        raw_bomb_err.contains("Decompressed batch exceeds maximum allowable size"),
        "{raw_bomb_err}"
    );

    // 2. Framed snappy (snappy-java format)
    let framed = Compression::Snappy.codec_compress(&payload).unwrap();

    // Framed: exactly at limit succeeds
    let framed_decomp = snappy_decompress(&framed, 2048).unwrap();
    assert_eq!(framed_decomp, payload);

    // Framed: one-over limit fails
    let err = snappy_decompress(&framed, 2047).unwrap_err().to_string();
    assert!(
        err.contains("Decompressed batch exceeds maximum allowable size"),
        "{err}"
    );

    // Framed: bomb chunk claiming 100 MB
    let mut framed_bomb = Vec::new();
    framed_bomb.extend_from_slice(MAGIC);
    framed_bomb.extend_from_slice(&1u32.to_be_bytes());
    framed_bomb.extend_from_slice(&1u32.to_be_bytes());
    let chunk_block = [0x80, 0xC2, 0xD7, 0x2F, 0x00, 0x00];
    let clen = buf::u32_from_usize(chunk_block.len()).unwrap();
    framed_bomb.extend_from_slice(&clen.to_be_bytes());
    framed_bomb.extend_from_slice(&chunk_block);
    let framed_bomb_err = snappy_decompress(&framed_bomb, 10 * 1024)
        .unwrap_err()
        .to_string();
    assert!(
        framed_bomb_err.contains("Decompressed batch exceeds maximum allowable size"),
        "{framed_bomb_err}"
    );

    // Framed: truncated chunk fails with short chunk error, not expansion error
    let truncated_framed = &framed[..framed.len() - 5];
    let trunc_err = snappy_decompress(truncated_framed, 2048)
        .unwrap_err()
        .to_string();
    assert!(
        !trunc_err.contains("Decompressed batch exceeds maximum allowable size"),
        "{trunc_err}"
    );
}
