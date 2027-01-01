use super::super::encode::{
    uncompressed_section_len, write_record_batch, write_record_batch_scratch,
};
use super::super::record::Record;
use super::*;
use bytes::Bytes;

#[test]
fn compress_scratch_reuse_is_byte_identical_and_bounded() {
    let rec = Record {
        offset: 0,
        timestamp: 5,
        key: Some(Bytes::from_static(b"key-key!")),
        value: Some(Bytes::from_static(
            b"0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef",
        )),
        headers: vec![],
    };
    let records = vec![rec; 200];
    let header = BatchHeader {
        attributes: Compression::Snappy as i16,
        base_timestamp: 0,
        max_timestamp: 5,
        count: 200,
        ..BatchHeader::default()
    };
    let mut reference = BytesMut::new();
    write_record_batch(
        &mut reference,
        &header,
        records.iter().map(EncodeRecord::from_record),
    )
    .unwrap();
    // 1 KiB caps with a ~15 KiB section: reuse must stay byte-identical
    // while the shrink policy keeps retained capacity bounded.
    let mut scratch = CompressScratch::with_caps(1024, 1024);
    for _ in 0..2 {
        let mut buf = BytesMut::new();
        write_record_batch_scratch(
            &mut buf,
            &header,
            records.iter().map(EncodeRecord::from_record),
            &mut scratch,
        )
        .unwrap();
        assert_eq!(buf, reference);
    }
    assert!(
        scratch.section.capacity() <= 2048,
        "section capacity {} exceeds 2x cap",
        scratch.section.capacity()
    );
    assert!(
        scratch.packed.capacity() <= 2048,
        "packed capacity {} exceeds 2x cap",
        scratch.packed.capacity()
    );
    // Uncompressed batches never touch the scratch buffers.
    let mut plain_scratch = CompressScratch::new();
    let plain_header = BatchHeader {
        count: 200,
        base_timestamp: 0,
        max_timestamp: 5,
        ..BatchHeader::default()
    };
    let mut plain_buf = BytesMut::new();
    write_record_batch_scratch(
        &mut plain_buf,
        &plain_header,
        records.iter().map(EncodeRecord::from_record),
        &mut plain_scratch,
    )
    .unwrap();
    assert_eq!(plain_scratch.section.capacity(), 0);
    assert_eq!(plain_scratch.packed.capacity(), 0);
}

#[test]
fn a_compressed_section_is_sized_once() {
    let rec = Record {
        offset: 0,
        timestamp: 5,
        key: Some(Bytes::from_static(b"key-key!")),
        value: Some(Bytes::from_static(
            b"0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef",
        )),
        headers: vec![],
    };
    let records = vec![rec; 200];
    let header = BatchHeader {
        attributes: Compression::Snappy as i16,
        base_timestamp: 0,
        max_timestamp: 5,
        count: 200,
        ..BatchHeader::default()
    };
    let encoded = records.iter().map(EncodeRecord::from_record);
    let section = uncompressed_section_len(&header, encoded).unwrap();
    assert!(section > 1024);
    let mut scratch = CompressScratch::new();
    scratch.reserve_section(section);
    let capacity = scratch.section.capacity();
    assert!(capacity >= section);
    let _framed = pack_compressed_batch(
        &header,
        records.iter().map(EncodeRecord::from_record),
        &mut scratch,
    )
    .unwrap();
    assert_eq!(scratch.section.capacity(), capacity);
    scratch.reserve_section(section);
    assert_eq!(scratch.section.capacity(), capacity);
    let _again = pack_compressed_batch(
        &header,
        records.iter().map(EncodeRecord::from_record),
        &mut scratch,
    )
    .unwrap();
    assert_eq!(scratch.section.capacity(), capacity);
}

#[tokio::test(flavor = "current_thread")]
async fn yielding_compression_decodes_to_the_section() {
    let mut scratch = CompressScratch::new();
    for index in 0..40_000_u32 {
        let text = format!("user-{},", index.wrapping_mul(2_654_435_761));
        scratch.section.extend_from_slice(text.as_bytes());
    }
    for codec in [Compression::Gzip, Compression::Snappy, Compression::Lz4] {
        scratch.compress_yielding(codec).await.unwrap();
        let decoded = codec.codec_decompress(&scratch.packed).unwrap();
        assert!(decoded == scratch.section, "{codec:?}");
    }
}
