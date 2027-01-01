use super::super::budget::{MAX_INITIAL_RECORD_METADATA_BYTES, MIN_DECODE_METADATA_BYTES};
use super::super::encode::{
    batch_header_from, encode_record_batch, write_record_batch, EncodeRecord,
};
use super::super::encoded_batch::EncodedBatch;
use super::super::gzip::gzip_compress_into;
use super::super::header::Header;
use super::super::layout::Records;
use super::super::tests::{
    gzip_batch, one_batch, patch_batch_count, ptr_in_bytes, put_batch_length, put_magic,
    put_record_count, record_body_before_headers, restamp_crc, sample_record,
    test_batch_with_records, wrap_record_body,
};
use super::*;
use bytes::BufMut;
use bytes::BytesMut;

fn open(batch: EncodedBatch, records: Vec<Record>, metadata: DecodeMetadataBudget) -> OpenBatch {
    let start = BatchStart::read(batch).unwrap();
    OpenBatch::new(start, records, metadata).unwrap()
}

#[test]
fn idempotent_batch_preserves_pid_and_seq() {
    let rec = Record {
        offset: 0,
        timestamp: 1,
        key: None,
        value: Some(Bytes::from_static(b"idem")),
        headers: vec![],
    };
    let mut batch = RecordBatch::from_records(vec![rec]);
    batch.producer_id = 99;
    batch.producer_epoch = 2;
    batch.base_sequence = 17;
    let mut buf = BytesMut::new();
    encode_record_batch(&mut buf, &batch).unwrap();
    let decoded = decode_record_batch(&mut &buf[..]).unwrap();
    assert_eq!(decoded.producer_id, 99);
    assert_eq!(decoded.producer_epoch, 2);
    assert_eq!(decoded.base_sequence, 17);
    assert_eq!(decoded.records[0].value.as_deref(), Some(&b"idem"[..]));
}

#[test]
fn record_batch_roundtrip() {
    let rec = Record {
        offset: 0,
        timestamp: 1_700_000_000_000,
        key: Some(Bytes::from_static(b"k")),
        value: Some(Bytes::from_static(b"hello")),
        headers: vec![
            Header::new("h", Bytes::from_static(b"v")),
            Header::null("empty"),
        ],
    };
    let batch = RecordBatch::from_records(vec![rec]);
    let mut buf = BytesMut::new();
    encode_record_batch(&mut buf, &batch).unwrap();
    let decoded = decode_record_batch(&mut &buf[..]).unwrap();
    assert_eq!(decoded, batch);
}

#[test]
fn null_key_is_not_empty_key() {
    let null_key = Record {
        offset: 0,
        timestamp: 0,
        key: None,
        value: Some(Bytes::from_static(b"v")),
        headers: vec![],
    };
    let empty_key = Record {
        offset: 0,
        timestamp: 0,
        key: Some(Bytes::new()),
        value: Some(Bytes::from_static(b"v")),
        headers: vec![],
    };
    let mut a = BytesMut::new();
    let mut b = BytesMut::new();
    encode_record_batch(&mut a, &RecordBatch::from_records(vec![null_key.clone()])).unwrap();
    encode_record_batch(&mut b, &RecordBatch::from_records(vec![empty_key.clone()])).unwrap();
    assert_ne!(&a[..], &b[..]);
    assert_eq!(
        null_key.to_string(),
        "DefaultRecord(offset=0, timestamp=0, key=0 bytes, value=1 bytes)"
    );
    assert_eq!(
        empty_key.to_string(),
        "DefaultRecord(offset=0, timestamp=0, key=0 bytes, value=1 bytes)"
    );
    assert_eq!(
        decode_record_batch(&mut &a[..]).unwrap().records[0].key,
        None
    );
    assert_eq!(
        decode_record_batch(&mut &b[..]).unwrap().records[0].key,
        Some(Bytes::new())
    );
}

#[test]
fn decode_record_batches_stops_at_truncated_tail() {
    let mut raw = one_batch(b"one");
    raw.extend_from_slice(&one_batch(b"two"));
    raw.extend_from_slice(&[0u8; 8]);
    let batches = decode_record_batches(&mut &raw[..]).unwrap();
    assert_eq!(batches.len(), 2);
    assert_eq!(
        batches.capacity(),
        Vec::<RecordBatch>::with_capacity(2).capacity()
    );
    let mut five = one_batch(b"one");
    for _ in 0..4 {
        five.extend_from_slice(&one_batch(b"two"));
    }
    let batches = decode_record_batches(&mut &five[..]).unwrap();
    assert_eq!(batches.len(), 5);
    assert_eq!(
        batches.capacity(),
        Vec::<RecordBatch>::with_capacity(5).capacity()
    );
    assert_eq!(batches[0].records[0].value.as_deref(), Some(&b"one"[..]));
    assert_eq!(batches[1].records[0].value.as_deref(), Some(&b"two"[..]));
}

#[test]
fn decode_record_batch_from_bytes_shares_value() {
    let rec = Record {
        offset: 0,
        timestamp: 1,
        key: Some(Bytes::from_static(b"k")),
        value: Some(Bytes::from_static(b"zero-copy-value")),
        headers: vec![],
    };
    let mut buf = BytesMut::new();
    encode_record_batch(&mut buf, &RecordBatch::from_records(vec![rec])).unwrap();
    let frozen = buf.freeze();
    let decoded = decode_record_batch(&mut frozen.clone()).unwrap();
    let key = decoded.records[0].key.as_ref().unwrap();
    let value = decoded.records[0].value.as_ref().unwrap();
    assert!(
        ptr_in_bytes(key.as_ptr(), &frozen),
        "key must be a view into the fetch frame"
    );
    assert!(
        ptr_in_bytes(value.as_ptr(), &frozen),
        "value must be a view into the fetch frame"
    );
}

#[test]
fn decode_record_batch_count_checks_match_java() {
    let rec = sample_record();
    let mut two = BytesMut::new();
    encode_record_batch(
        &mut two,
        &RecordBatch::from_records(vec![rec.clone(), rec.clone()]),
    )
    .unwrap();

    let mut leftover = two.clone();
    patch_batch_count(&mut leftover, 1);
    let leftover_err = decode_record_batch(&mut leftover.as_ref())
        .unwrap_err()
        .to_string();
    assert!(
        leftover_err.contains("Incorrect declared batch size, records still remaining in file"),
        "{leftover_err}"
    );

    let mut one = BytesMut::new();
    encode_record_batch(&mut one, &RecordBatch::from_records(vec![rec.clone()])).unwrap();
    let mut eof = one.clone();
    patch_batch_count(&mut eof, 2);
    let eof_err = decode_record_batch(&mut eof.as_ref())
        .unwrap_err()
        .to_string();
    assert!(
        eof_err.contains("Incorrect declared batch size, premature EOF reached"),
        "{eof_err}"
    );

    let mut negative = one.clone();
    patch_batch_count(&mut negative, -1);
    let negative_err = decode_record_batch(&mut negative.as_ref())
        .unwrap_err()
        .to_string();
    assert!(
        negative_err.contains("Found invalid record count -1 in magic v2 batch"),
        "{negative_err}"
    );

    let mut zero = two.clone();
    patch_batch_count(&mut zero, 0);
    let zero_err = decode_record_batch(&mut zero.as_ref())
        .unwrap_err()
        .to_string();
    assert!(
        zero_err.contains("Incorrect declared batch size, records still remaining in file"),
        "{zero_err}"
    );

    let mut empty = vec![0u8; RecordBatch::RECORD_BATCH_OVERHEAD as usize];
    put_batch_length(
        &mut empty,
        RecordBatch::RECORD_BATCH_OVERHEAD - Records::LOG_OVERHEAD,
    );
    put_magic(
        &mut empty,
        u8::try_from(RecordBatch::MAGIC_VALUE_V2).unwrap(),
    );
    put_record_count(&mut empty, 0);
    restamp_crc(&mut empty);
    let skipped = decode_record_batch(&mut empty.as_slice()).unwrap();
    assert!(skipped.records.is_empty());
}

#[test]
fn malformed_first_record_precedes_batch_count_eof() {
    let mut inner = record_body_before_headers();
    buf::put_varint(&mut inner, 1);
    buf::put_varint(&mut inner, -1);
    let record = wrap_record_body(&inner);
    let frame = test_batch_with_records(2, 0, &record);
    let error = decode_record_batch(&mut frame.as_ref()).unwrap_err();
    assert!(
        error
            .to_string()
            .contains("Invalid negative header key size -1"),
        "{error}"
    );
}

#[test]
fn impossible_count_does_not_reserve_for_absent_records() {
    let frame = test_batch_with_records(2, 0, &[]);
    let batch = take_checked_batch(&mut frame.as_ref()).unwrap();
    let mut open = open(
        batch,
        Vec::new(),
        DecodeMetadataBudget::for_wire_limit(DEFAULT_MAX_RECORD_BATCH_DECODE_BYTES),
    );
    assert_eq!(open.batch.records.capacity(), 0);
    let error = open.pull::<false>(2).unwrap_err();
    assert!(
        error.to_string().contains("premature EOF reached"),
        "{error}"
    );
}

#[test]
fn malformed_large_section_keeps_initial_record_reservation_bounded() {
    let mut inner = record_body_before_headers();
    buf::put_varint(&mut inner, 1);
    buf::put_varint(&mut inner, -1);
    let mut records = wrap_record_body(&inner).to_vec();
    records.resize(256 * 1024, 0);
    let frame = test_batch_with_records(10_000, 0, &records);
    let batch = take_checked_batch(&mut frame.as_ref()).unwrap();
    let mut open = open(
        batch,
        Vec::new(),
        DecodeMetadataBudget::for_wire_limit(DEFAULT_MAX_RECORD_BATCH_DECODE_BYTES),
    );
    assert!(
        open.batch.records.capacity() * std::mem::size_of::<Record>()
            <= MAX_INITIAL_RECORD_METADATA_BYTES
    );
    let error = open.pull::<false>(1).unwrap_err();
    assert!(
        error
            .to_string()
            .contains("Invalid negative header key size -1"),
        "{error}"
    );
}

#[test]
fn reused_record_capacity_keeps_its_existing_peak_budget() {
    let count = 1290;
    let reused_capacity = 750;
    let batch = RecordBatch::from_records(vec![sample_record(); count]);
    let mut frame = BytesMut::new();
    encode_record_batch(&mut frame, &batch).unwrap();
    let encoded = take_checked_batch(&mut frame.as_ref()).unwrap();
    let budget =
        DecodeMetadataBudget::with_limit((count + reused_capacity) * std::mem::size_of::<Record>());
    let mut open = open(encoded, Vec::with_capacity(reused_capacity), budget);
    open.pull::<false>(count).unwrap();
    let mut charged = budget;
    let decoded = open.finish(&mut charged).unwrap();
    assert_eq!(decoded.records.len(), count);
    assert!(decoded
        .records
        .iter()
        .all(|record| record.value == batch.records[0].value));
}

#[tokio::test(flavor = "current_thread")]
async fn a_long_batch_decodes_the_same_in_one_turn_or_several() {
    for codec in [
        Compression::None,
        Compression::Gzip,
        Compression::Snappy,
        Compression::Lz4,
        #[cfg(feature = "zstd")]
        Compression::Zstd,
    ] {
        let batch = gzip_batch(30_000).with_compression(codec);
        let mut frame = BytesMut::new();
        encode_record_batch(&mut frame, &batch).unwrap();
        let limit = DEFAULT_MAX_RECORD_BATCH_DECODE_BYTES;
        let decoded = decode_record_batch(&mut frame.as_ref()).unwrap();
        let reused =
            decode_record_batch_reusing(&mut frame.as_ref(), limit, Vec::with_capacity(1)).unwrap();
        let encoded = take_checked_batch(&mut frame.as_ref()).unwrap();
        let mut metadata = DecodeMetadataBudget::for_wire_limit(limit);
        let yielded = decode_checked_batch_yielding(encoded, limit, &mut metadata)
            .await
            .unwrap();
        assert_eq!(decoded.records, batch.records);
        assert_eq!(reused.records, batch.records);
        assert_eq!(yielded.records, batch.records);
    }
}

#[test]
fn decode_record_batch_ensure_valid_match_java() {
    let mut too_small = BytesMut::new();
    too_small.put_i64(0);
    too_small.put_i32(0);
    let small_err = decode_record_batch(&mut too_small.as_ref())
        .unwrap_err()
        .to_string();
    assert!(
        small_err.contains(
            "Record batch is corrupt (the size 12 is smaller than the minimum allowed overhead 61)"
        ),
        "{small_err}"
    );

    let mut buf = BytesMut::new();
    encode_record_batch(&mut buf, &RecordBatch::from_records(vec![sample_record()])).unwrap();
    let crc_off = RecordBatch::CRC_OFFSET as usize;
    let attr = crc_off + 4;
    buf[attr] ^= 0xff;
    let stored = u32::from_be_bytes(buf[crc_off..crc_off + 4].try_into().unwrap());
    let computed = crc32c::crc32c(&buf[attr..]);
    let crc_err = decode_record_batch(&mut buf.as_ref())
        .unwrap_err()
        .to_string();
    assert!(
        crc_err.contains(&format!(
            "Record is corrupt (stored crc = {stored}, computed crc = {computed})"
        )),
        "{crc_err}"
    );
}

#[test]
fn a_zero_count_batch_with_trailing_bytes_is_rejected() {
    let mut empty = vec![0u8; 49];
    let magic_at = usize::try_from(Records::MAGIC_OFFSET - Records::LOG_OVERHEAD).unwrap();
    let crc_at = usize::try_from(RecordBatch::CRC_OFFSET - Records::LOG_OVERHEAD).unwrap();
    let attributes_at =
        usize::try_from(RecordBatch::ATTRIBUTES_OFFSET - Records::LOG_OVERHEAD).unwrap();
    empty[magic_at] = u8::try_from(RecordBatch::MAGIC_VALUE_V2).unwrap();
    let crc = crc32c::crc32c(&empty[attributes_at..]);
    empty[crc_at..attributes_at].copy_from_slice(&crc.to_be_bytes());
    let encoded = |body: &[u8]| EncodedBatch {
        base_offset: 0,
        attributes: 0,
        body: Bytes::copy_from_slice(body),
    };
    let decode = |batch| {
        let mut metadata = DecodeMetadataBudget::for_wire_limit(1024);
        decode_checked_batch::<false>(batch, 1024, Vec::new(), &mut metadata)
    };
    assert!(decode(encoded(&empty)).is_ok());
    let mut trailing = empty;
    trailing.push(1);
    let crc = crc32c::crc32c(&trailing[attributes_at..]);
    trailing[crc_at..attributes_at].copy_from_slice(&crc.to_be_bytes());
    let framed = encoded(&trailing);
    assert!(decode(framed.clone()).is_err());
    let visited = framed.try_visit_short_keys(|_, _| {});
    assert!(visited.is_ok());
    if let Ok(visited) = visited {
        assert!(visited.is_none());
    }
}

#[test]
fn wire_signed_wrap_roundtrips_but_consumer_and_producer_reject_overflow() {
    let records = vec![
        Record {
            offset: i64::MAX,
            timestamp: i64::MAX,
            key: Some(Bytes::from_static(b"first")),
            value: None,
            headers: Vec::new(),
        },
        Record {
            offset: i64::MIN,
            timestamp: i64::MIN,
            key: None,
            value: Some(Bytes::from_static(b"second")),
            headers: Vec::new(),
        },
    ];
    let mut batch = RecordBatch::from_records(records.clone());
    batch.records = records.clone();
    batch.base_offset = i64::MAX;
    batch.base_timestamp = i64::MAX;
    batch.max_timestamp = i64::MAX;
    for codec in [
        Compression::None,
        Compression::Gzip,
        Compression::Snappy,
        Compression::Lz4,
        #[cfg(feature = "zstd")]
        Compression::Zstd,
    ] {
        let batch = batch.clone().with_compression(codec);
        let mut encoded = BytesMut::from(&b"prefix"[..]);
        encode_record_batch(&mut encoded, &batch).unwrap();
        let wire = encoded.get(6..).unwrap();
        let decoded = decode_record_batch(&mut &*wire).unwrap();
        assert_eq!(decoded.records, records);
        let strict = decode_record_batch_reusing(
            &mut &*wire,
            DEFAULT_MAX_RECORD_BATCH_DECODE_BYTES,
            Vec::new(),
        );
        assert!(strict.is_err());

        let mut producer = BytesMut::from(&b"prefix"[..]);
        assert!(write_record_batch(
            &mut producer,
            &batch_header_from(&batch).unwrap(),
            batch.records.iter().map(EncodeRecord::from_record),
        )
        .is_err());
        assert_eq!(producer.as_ref(), b"prefix");
    }
}

#[test]
fn crc_valid_inflated_counts_obey_the_shared_metadata_budget() {
    let raw = vec![0u8; 1024 * 1024];
    let count = 120_000;
    let plain = test_batch_with_records(count, 0, &raw);
    let error = decode_record_batch_with_limit(&mut plain.as_ref(), raw.len()).unwrap_err();
    assert!(error.to_string().contains("decoded record metadata"));

    let mut compressed = Vec::new();
    gzip_compress_into(&raw, &mut compressed).unwrap();
    assert!(compressed.len() < raw.len() / 10);
    let gzip = test_batch_with_records(count, Compression::Gzip as i16, &compressed);
    let error = decode_record_batch_with_limit(&mut gzip.as_ref(), raw.len()).unwrap_err();
    assert!(error.to_string().contains("decoded record metadata"));

    let mut body = BytesMut::new();
    body.put_i8(0);
    buf::put_varlong(&mut body, 0);
    buf::put_varint(&mut body, 0);
    buf::put_varint(&mut body, -1);
    buf::put_varint(&mut body, -1);
    buf::put_varint(&mut body, 3_000);
    body.resize(body.len() + 6_000, 0);
    let record = wrap_record_body(&body);
    let frame = test_batch_with_records(1, 0, &record);
    let error = decode_record_batch_with_limit(&mut frame.as_ref(), record.len()).unwrap_err();
    assert!(error.to_string().contains("decoded record metadata"));
}

#[test]
fn tiny_limits_and_reused_capacity_are_accounted_without_losing_valid_records() {
    let minimal = [0x0cu8, 0, 0, 0, 1, 1, 0];
    let one = test_batch_with_records(1, 0, &minimal);
    let reused_slots = MIN_DECODE_METADATA_BYTES / std::mem::size_of::<Record>() + 1;
    let reused = Vec::with_capacity(reused_slots);
    let decoded = decode_record_batch_reusing(&mut one.as_ref(), minimal.len(), reused).unwrap();
    assert_eq!(decoded.records.len(), 1);
    assert!(
        decoded
            .records
            .capacity()
            .saturating_mul(std::mem::size_of::<Record>())
            <= MIN_DECODE_METADATA_BYTES
    );

    let mut four_bytes = Vec::new();
    for _ in 0..4 {
        four_bytes.extend_from_slice(&minimal);
    }
    let four = test_batch_with_records(4, 0, &four_bytes);
    let decoded =
        decode_record_batch_reusing(&mut four.as_ref(), four_bytes.len(), Vec::with_capacity(2))
            .unwrap();
    assert_eq!(decoded.records.len(), 4);
    assert!(decoded.records.capacity() >= 4);
}

#[test]
fn header_metadata_is_aggregated_across_records_and_batches() {
    let make_record = |count: i32| {
        let mut body = BytesMut::new();
        body.put_i8(0);
        buf::put_varlong(&mut body, 0);
        buf::put_varint(&mut body, 0);
        buf::put_varint(&mut body, -1);
        buf::put_varint(&mut body, -1);
        buf::put_varint(&mut body, count);
        body.resize(body.len() + usize::try_from(count).unwrap() * 2, 0);
        wrap_record_body(&body)
    };
    let larger_record = make_record(700);
    let larger_batch = test_batch_with_records(1, 0, &larger_record);
    assert!(decode_record_batch(&mut larger_batch.as_ref()).is_ok());

    // 600 headers fit the 64 KiB floor including the temporary 512-to-600
    // Vec growth peak, but two retained 600-header Vecs do not.
    let record = make_record(600);
    let one = test_batch_with_records(1, 0, &record);
    assert!(decode_record_batch_with_limit(&mut one.as_ref(), record.len()).is_ok());
    let mut two_records = BytesMut::new();
    two_records.extend_from_slice(&record);
    two_records.extend_from_slice(&record);
    let two = test_batch_with_records(2, 0, &two_records);
    let error = decode_record_batch_with_limit(&mut two.as_ref(), two_records.len()).unwrap_err();
    assert!(error.to_string().contains("decoded record metadata"));

    let mut batches = BytesMut::new();
    batches.extend_from_slice(&one);
    batches.extend_from_slice(&one);
    let error = decode_record_batches_with_limit(&mut batches.as_ref(), record.len()).unwrap_err();
    assert!(error.to_string().contains("decoded record metadata"));
}

#[test]
fn decode_record_batch_honors_base_offset_plus_delta() {
    let rec = Record {
        offset: 0,
        timestamp: 5,
        key: None,
        value: Some(Bytes::from_static(b"off")),
        headers: vec![],
    };
    let mut batch = RecordBatch::from_records(vec![rec.clone(), rec]);
    batch.base_offset = 50;
    let mut buf = BytesMut::new();
    encode_record_batch(&mut buf, &batch).unwrap();
    let decoded = decode_record_batch(&mut &buf[..]).unwrap();
    assert_eq!(decoded.records[0].offset, 50);
    assert_eq!(decoded.records[1].offset, 51);
}

#[test]
fn record_batch_decode_with_limit_and_crc() {
    for compression in [
        Compression::None,
        Compression::Gzip,
        Compression::Snappy,
        Compression::Lz4,
    ] {
        let rec = Record {
            offset: 0,
            timestamp: 10,
            key: Some(Bytes::from_static(b"test-key")),
            value: Some(Bytes::from(vec![0x42u8; 512])),
            headers: vec![],
        };
        let batch = RecordBatch::from_records(vec![rec]).with_compression(compression);
        let mut buf = BytesMut::new();
        encode_record_batch(&mut buf, &batch).unwrap();

        // Decode with default limit succeeds
        let decoded_default = decode_record_batches(&mut &buf[..]).unwrap();
        assert_eq!(decoded_default.len(), 1);
        assert_eq!(
            decoded_default[0].records[0].value.as_deref(),
            Some(&vec![0x42u8; 512][..])
        );

        // Decode with large explicit limit succeeds
        let decoded_explicit =
            decode_record_batch_with_limit(&mut &buf[..], 64 * 1024 * 1024).unwrap();
        assert_eq!(
            decoded_explicit.records[0].value.as_deref(),
            Some(&vec![0x42u8; 512][..])
        );

        // Decode with tiny limit fails if compressed
        if compression != Compression::None {
            let err = decode_record_batch_with_limit(&mut &buf[..], 10)
                .unwrap_err()
                .to_string();
            assert!(
                err.contains("Decompressed batch exceeds maximum allowable size"),
                "compression {compression}: {err}"
            );
        }

        // CRC corruption fails with CRC error, NOT expansion error
        let mut corrupted = buf.clone();
        let attr = RecordBatch::CRC_OFFSET as usize + 4;
        corrupted[attr] ^= 0xff;
        let crc_err = decode_record_batch_with_limit(&mut &corrupted[..], 10)
            .unwrap_err()
            .to_string();
        assert!(
            crc_err.contains("Record is corrupt (stored crc ="),
            "expected CRC error for {compression}, got: {crc_err}"
        );
    }
}
