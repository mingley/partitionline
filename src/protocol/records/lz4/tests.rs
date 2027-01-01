use super::super::batch::RecordBatch;
use super::super::compression::Compression;
use super::super::decode::decode_record_batch;
use super::super::encode::encode_record_batch;
use super::super::record::Record;

use super::super::{ATTR_COMPRESSION_CODEC, DEFAULT_MAX_RECORD_BATCH_DECODE_BYTES};
use super::*;
use bytes::{Bytes, BytesMut};
use std::io::Write;

#[test]
fn lz4_record_batch_roundtrip() {
    let rec = Record {
        offset: 0,
        timestamp: 13,
        key: None,
        value: Some(Bytes::from_static(b"lz4-payload")),
        headers: vec![],
    };
    let batch = RecordBatch::from_records(vec![rec]).with_compression(Compression::Lz4);
    assert_eq!(
        batch.attributes & ATTR_COMPRESSION_CODEC,
        Compression::Lz4 as i16
    );
    let mut buf = BytesMut::new();
    encode_record_batch(&mut buf, &batch).unwrap();
    assert!(
        buf.windows(4).any(|w| w == [0x04, 0x22, 0x4d, 0x18]),
        "produce path must emit LZ4 frame magic"
    );
    let decoded = decode_record_batch(&mut &buf[..]).unwrap();
    assert_eq!(
        decoded.records[0].value.as_deref(),
        Some(&b"lz4-payload"[..])
    );
    assert_eq!(
        decoded.attributes & ATTR_COMPRESSION_CODEC,
        Compression::Lz4 as i16
    );
}

#[test]
fn lz4_frame_roundtrip_shipped_codec() {
    let payload = vec![b'x'; 4096];
    let framed = Compression::Lz4.codec_compress(&payload).unwrap();
    assert_eq!(&framed[..4], &[0x04, 0x22, 0x4d, 0x18]);
    let decoded = lz4_decompress(&framed, DEFAULT_MAX_RECORD_BATCH_DECODE_BYTES).unwrap();
    assert_eq!(decoded, payload);
    assert!(decoded.capacity() >= payload.len());
}

#[test]
fn lz4_bounded_decompression_and_bomb() {
    let payload = vec![0x5au8; 2048];
    let compressed = Compression::Lz4.codec_compress(&payload).unwrap();

    // Exactly at limit succeeds
    let decomp = lz4_decompress(&compressed, 2048).unwrap();
    assert_eq!(decomp, payload);

    // One-over limit fails
    let err = lz4_decompress(&compressed, 2047).unwrap_err().to_string();
    assert!(
        err.contains("Decompressed batch exceeds maximum allowable size"),
        "{err}"
    );

    // LZ4 frame declaring 100 MB content_size with 10 KB limit
    use lz4_flex::frame::{BlockMode, BlockSize, FrameEncoder, FrameInfo};
    let bomb_info = FrameInfo::new()
        .block_mode(BlockMode::Independent)
        .block_size(BlockSize::Max64KB)
        .content_size(Some(13));
    let mut enc = FrameEncoder::with_frame_info(bomb_info, Vec::new());
    enc.write_all(b"short-payload").unwrap();
    let mut bomb_framed = enc.finish().unwrap();
    // Tamper content_size in frame header (bytes 6..14) to claim 100 MB
    bomb_framed[6..14].copy_from_slice(&(100u64 * 1024 * 1024).to_le_bytes());
    let bomb_err = lz4_decompress(&bomb_framed, 10 * 1024)
        .unwrap_err()
        .to_string();
    assert!(
        bomb_err.contains("Decompressed batch exceeds maximum allowable size"),
        "{bomb_err}"
    );

    // LZ4 frame without content_size expanding past limit
    let no_size_info = FrameInfo::new()
        .block_mode(BlockMode::Independent)
        .block_size(BlockSize::Max64KB)
        .content_size(None);
    let mut enc_large = FrameEncoder::with_frame_info(no_size_info, Vec::new());
    enc_large.write_all(&vec![0u8; 100 * 1024]).unwrap();
    let large_framed = enc_large.finish().unwrap();
    let large_err = lz4_decompress(&large_framed, 10 * 1024)
        .unwrap_err()
        .to_string();
    assert!(
        large_err.contains("Decompressed batch exceeds maximum allowable size"),
        "{large_err}"
    );

    // Truncated LZ4 stream fails with truncation error, not expansion error
    let truncated = &compressed[..compressed.len() / 2];
    let trunc_err = lz4_decompress(truncated, 2048).unwrap_err().to_string();
    assert!(
        !trunc_err.contains("Decompressed batch exceeds maximum allowable size"),
        "{trunc_err}"
    );
}

fn build_raw_lz4_frame(
    flg: u8,
    bd: u8,
    content_size: Option<u64>,
    blocks: &[(bool, &[u8])],
) -> Vec<u8> {
    let mut frame = vec![0x04, 0x22, 0x4D, 0x18, flg, bd];
    if let Some(size) = content_size {
        frame.extend_from_slice(&size.to_le_bytes());
    }
    let hc = header_checksum(&frame[4..]).unwrap();
    frame.push(hc);
    for &(is_uncompressed, data) in blocks {
        let len_u32 = u32::try_from(data.len()).unwrap();
        let raw = if is_uncompressed {
            len_u32 | 0x8000_0000
        } else {
            len_u32
        };
        frame.extend_from_slice(&raw.to_le_bytes());
        frame.extend_from_slice(data);
    }
    frame.extend_from_slice(&0u32.to_le_bytes());
    frame
}

fn assert_lz4_matches_frame_decoder(src: &[u8], max_bytes: usize) {
    let fast = lz4_decompress(src, max_bytes);
    let fallback = match declared_size(src) {
        Some(size) if size > u64::try_from(max_bytes).unwrap() => Err(decoded_too_large()),
        _ => read_bounded(lz4_flex::frame::FrameDecoder::new(src), max_bytes, 0),
    };
    match (fast, fallback) {
        (Ok(a), Ok(b)) => assert_eq!(a, b),
        (Err(a), Err(b)) => assert_eq!(a.to_string(), b.to_string()),
        (a, b) => panic!("fast vs FrameDecoder mismatch: fast={a:?}, fallback={b:?}"),
    }
}

#[test]
fn lz4_fast_path_single_and_multi_block_independent_frames() {
    use lz4_flex::frame::{BlockMode, BlockSize, FrameEncoder, FrameInfo};

    // Single-block and multi-block frames across all supported BD sizes (64K..4M).
    for (bd_code, block_size, payload_len) in [
        (4u8, BlockSize::Max64KB, 16 * 1024),
        (4u8, BlockSize::Max64KB, 200 * 1024),
        (5u8, BlockSize::Max256KB, 300 * 1024),
        (6u8, BlockSize::Max1MB, 64 * 1024),
        (7u8, BlockSize::Max4MB, 64 * 1024),
    ] {
        let payload: Vec<u8> = (0..payload_len)
            .map(|i| u8::try_from((i * 31 + i / 257) % 251).unwrap())
            .collect();
        for with_size in [Some(payload.len() as u64), None] {
            let info = FrameInfo::new()
                .block_mode(BlockMode::Independent)
                .block_size(block_size)
                .content_size(with_size);
            let mut enc = FrameEncoder::with_frame_info(info, Vec::new());
            enc.write_all(&payload).unwrap();
            let framed = enc.finish().unwrap();
            assert_eq!(framed[5] >> 4, bd_code);
            let decoded = lz4_decompress(&framed, payload.len()).unwrap();
            assert_eq!(decoded, payload);
            assert_lz4_matches_frame_decoder(&framed, payload.len());
        }
    }

    // Mixed compressed + uncompressed blocks in one independent frame.
    let part1 = vec![b'a'; 500];
    let part2 = b"incompressible-raw-block-bytes".to_vec();
    let part3 = vec![b'z'; 700];
    let comp1 = lz4_flex::block::compress(&part1);
    let comp3 = lz4_flex::block::compress(&part3);
    let total_len = (part1.len() + part2.len() + part3.len()) as u64;
    for (flg, content_size) in [(0x68, Some(total_len)), (0x60, None)] {
        let frame = build_raw_lz4_frame(
            flg,
            4 << 4,
            content_size,
            &[(false, &comp1), (true, &part2), (false, &comp3)],
        );
        let mut expected = part1.clone();
        expected.extend_from_slice(&part2);
        expected.extend_from_slice(&part3);
        let decoded = lz4_decompress(&frame, expected.len()).unwrap();
        assert_eq!(decoded, expected);
        assert_lz4_matches_frame_decoder(&frame, expected.len());
    }
}

#[test]
fn lz4_fast_path_size_bounds_and_mismatched_content_size() {
    use lz4_flex::frame::{BlockMode, BlockSize, FrameEncoder, FrameInfo};

    // Empty frames (with and without content_size) at max_bytes = 0.
    for content_size in [Some(0u64), None] {
        let flg = if content_size.is_some() { 0x68 } else { 0x60 };
        let empty_frame = build_raw_lz4_frame(flg, 4 << 4, content_size, &[]);
        assert_eq!(lz4_decompress(&empty_frame, 0).unwrap(), Vec::<u8>::new());
        assert_lz4_matches_frame_decoder(&empty_frame, 0);
    }

    // Frame without content_size at exact max_bytes vs max_bytes - 1.
    let payload = vec![0x33u8; 4096];
    let info = FrameInfo::new()
        .block_mode(BlockMode::Independent)
        .block_size(BlockSize::Max64KB)
        .content_size(None);
    let mut enc = FrameEncoder::with_frame_info(info, Vec::new());
    enc.write_all(&payload).unwrap();
    let no_size_frame = enc.finish().unwrap();
    assert_eq!(lz4_decompress(&no_size_frame, 4096).unwrap(), payload);
    let err = lz4_decompress(&no_size_frame, 4095)
        .unwrap_err()
        .to_string();
    assert!(
        err.contains("Decompressed batch exceeds maximum allowable size"),
        "{err}"
    );

    // Uncompressed block exceeding max_bytes (both with omitted and matching content_size).
    let raw_block = vec![0x55u8; 1024];
    let raw_no_size = build_raw_lz4_frame(0x60, 4 << 4, None, &[(true, &raw_block)]);
    assert_eq!(lz4_decompress(&raw_no_size, 1024).unwrap(), raw_block);
    let raw_err = lz4_decompress(&raw_no_size, 1023).unwrap_err().to_string();
    assert!(
        raw_err.contains("Decompressed batch exceeds maximum allowable size"),
        "{raw_err}"
    );

    // Mismatched content_size with valid HC (both too small and too large) must fall back
    // to FrameDecoder and produce the exact same error.
    let comp = lz4_flex::block::compress(&payload);
    for wrong_size in [100u64, 8192u64] {
        let mismatched = build_raw_lz4_frame(0x68, 4 << 4, Some(wrong_size), &[(false, &comp)]);
        assert_lz4_matches_frame_decoder(&mismatched, 16 * 1024);
        assert!(lz4_decompress(&mismatched, 16 * 1024).is_err());
    }
    // Uncompressed block exceeding declared content_size within max_bytes.
    let raw_mismatch = build_raw_lz4_frame(0x68, 4 << 4, Some(512), &[(true, &raw_block)]);
    assert_lz4_matches_frame_decoder(&raw_mismatch, 4096);
    assert!(lz4_decompress(&raw_mismatch, 4096).is_err());
}

#[test]
fn lz4_fast_path_fallbacks_and_trailing_bytes_match_frame_decoder() {
    use lz4_flex::frame::{BlockMode, BlockSize, FrameEncoder, FrameInfo};

    let payload: Vec<u8> = (0..150 * 1024)
        .map(|i| u8::try_from((i * 17) % 251).unwrap())
        .collect();

    // Linked blocks, block checksums, and content checksums must all fall back cleanly.
    for (block_mode, block_checksums, content_checksum) in [
        (BlockMode::Linked, false, false),
        (BlockMode::Independent, true, false),
        (BlockMode::Independent, false, true),
        (BlockMode::Linked, true, true),
    ] {
        let info = FrameInfo::new()
            .block_mode(block_mode)
            .block_size(BlockSize::Max64KB)
            .block_checksums(block_checksums)
            .content_checksum(content_checksum)
            .content_size(Some(payload.len() as u64));
        let mut enc = FrameEncoder::with_frame_info(info, Vec::new());
        enc.write_all(&payload).unwrap();
        let framed = enc.finish().unwrap();
        assert_lz4_matches_frame_decoder(&framed, payload.len());
        assert_eq!(lz4_decompress(&framed, payload.len()).unwrap(), payload);
    }

    // Corrupted header checksum, reserved FLG/BD bits, DictID, wrong version, bad BD size.
    let base = Compression::Lz4.codec_compress(b"hello lz4 world").unwrap();
    let mut bad_hc = base.clone();
    bad_hc[14] ^= 0x01;
    assert_lz4_matches_frame_decoder(&bad_hc, 1024);
    assert!(lz4_decompress(&bad_hc, 1024).is_err());

    for mut frame in [
        build_raw_lz4_frame(0x62, 4 << 4, None, &[]), // FLG reserved bit
        build_raw_lz4_frame(0x20, 4 << 4, None, &[]), // FLG wrong version
        build_raw_lz4_frame(0x60, (4 << 4) | 0x01, None, &[]), // BD reserved bit
        build_raw_lz4_frame(0x60, 3 << 4, None, &[]), // BD unsupported block size
        build_raw_lz4_frame(0x61, 4 << 4, Some(0), &[]), // DictID bit
    ] {
        // Ensure empty input / truncated frames also match FrameDecoder.
        assert_lz4_matches_frame_decoder(&frame, 1024);
        frame.truncate(frame.len().saturating_sub(2));
        assert_lz4_matches_frame_decoder(&frame, 1024);
    }

    // Empty input and truncated frames at various cut points.
    assert_lz4_matches_frame_decoder(&[], 1024);
    for cut in 1..base.len() {
        assert_lz4_matches_frame_decoder(&base[..cut], 1024);
    }

    // Trailing bytes after EndMark (garbage and concatenated second frame) must match FrameDecoder.
    let mut with_garbage = base.clone();
    with_garbage.extend_from_slice(&[0xDE, 0xAD, 0xBE, 0xEF]);
    assert_lz4_matches_frame_decoder(&with_garbage, 1024);

    let mut two_frames = base.clone();
    two_frames.extend_from_slice(&base);
    assert_lz4_matches_frame_decoder(&two_frames, 1024);
}

#[test]
fn lz4_fast_path_many_small_blocks_and_high_compression_without_content_size() {
    // 500 small compressed blocks with BD=7 (4 MiB) and no content_size must
    // stay fast without zeroing 4 MiB per block, and high-ratio blocks
    // (>4x expansion) must retry cleanly with the block budget.
    let small_plain = b"hello-lz4-block-";
    let small_comp = lz4_flex::block::compress(small_plain);
    let many_blocks = vec![(false, small_comp.as_slice()); 500];
    let many_frame = build_raw_lz4_frame(0x60, 7 << 4, None, &many_blocks);
    let decoded = lz4_decompress(&many_frame, 500 * small_plain.len()).unwrap();
    assert_eq!(decoded.len(), 500 * small_plain.len());
    assert!(decoded
        .chunks_exact(small_plain.len())
        .all(|c| c == small_plain));

    // High-compression block (>4 KiB and >4x compressed size) without content_size.
    let zeros = vec![0u8; 32 * 1024];
    let zeros_comp = lz4_flex::block::compress(&zeros);
    assert!(zeros_comp.len() * 4 < zeros.len());
    let tail = b"raw-tail";
    let high_ratio_frame = build_raw_lz4_frame(
        0x60,
        7 << 4,
        None,
        &[(false, zeros_comp.as_slice()), (true, tail.as_slice())],
    );
    let decoded_high = lz4_decompress(&high_ratio_frame, 64 * 1024).unwrap();
    assert_eq!(decoded_high.len(), zeros.len() + tail.len());
    assert_eq!(&decoded_high[..zeros.len()], &zeros[..]);
    assert_eq!(&decoded_high[zeros.len()..], tail);
    // Reject when total exceeds max_bytes.
    assert!(lz4_decompress(&high_ratio_frame, zeros.len()).is_err());
}
