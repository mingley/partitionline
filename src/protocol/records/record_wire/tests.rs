use super::super::compression::Compression;
use super::super::encode::{encode_record_batch, write_record_batch_scratch, BatchHeader};
use super::super::layout::Records;
use super::super::scratch::CompressScratch;
use super::super::timestamp_type::TimestampType;
use super::*;
use bytes::Bytes;

#[test]
fn header_wire_widths_stay_on_the_scratch_across_batches() {
    let rec = Record {
        offset: 0,
        timestamp: 1,
        key: None,
        value: Some(Bytes::from_static(b"v")),
        headers: vec![Header::new("h", Bytes::from_static(b"x"))],
    };
    let header = BatchHeader {
        count: 1,
        base_timestamp: 1,
        max_timestamp: 1,
        ..BatchHeader::default()
    };
    let mut scratch = CompressScratch::new();
    for _ in 0..2 {
        let mut buf = BytesMut::new();
        write_record_batch_scratch(
            &mut buf,
            &header,
            std::iter::once(EncodeRecord::from_record(&rec)),
            &mut scratch,
        )
        .unwrap();
    }
    assert!(scratch.header_wires.capacity() >= 1);
    let kept = scratch.header_wires.capacity();
    let mut buf = BytesMut::new();
    write_record_batch_scratch(
        &mut buf,
        &header,
        std::iter::once(EncodeRecord::from_record(&rec)),
        &mut scratch,
    )
    .unwrap();
    assert!(scratch.header_wires.capacity() >= kept);
    let headers: Vec<_> = (0..8)
        .map(|index| Header::new(format!("h{index}"), Bytes::from_static(b"x")))
        .collect();
    let wide = Record {
        offset: 0,
        timestamp: 1,
        key: None,
        value: Some(Bytes::from_static(b"v")),
        headers,
    };
    let mut wide_scratch = CompressScratch::new();
    let mut wide_buf = BytesMut::new();
    write_record_batch_scratch(
        &mut wide_buf,
        &header,
        std::iter::once(EncodeRecord::from_record(&wide)),
        &mut wide_scratch,
    )
    .unwrap();
    assert_eq!(
        wide_scratch.header_wires.capacity(),
        Vec::<HeaderWire>::with_capacity(8).capacity()
    );
    let wide_kept = wide_scratch.header_wires.capacity();
    wide_buf.clear();
    write_record_batch_scratch(
        &mut wide_buf,
        &header,
        std::iter::once(EncodeRecord::from_record(&wide)),
        &mut wide_scratch,
    )
    .unwrap();
    assert_eq!(wide_scratch.header_wires.capacity(), wide_kept);
}

#[test]
fn record_and_batch_size_in_bytes_match_java() {
    let rec = Record {
        offset: 0,
        timestamp: 10,
        key: Some(Bytes::from_static(b"k")),
        value: Some(Bytes::from_static(b"val")),
        headers: vec![Header::new("h", Bytes::from_static(b"v"))],
    };
    let offset_delta = 3;
    let timestamp_delta = 5;
    let body = rec
        .size_of_body_in_bytes(offset_delta, timestamp_delta)
        .unwrap();
    let size = rec.size_in_bytes(offset_delta, timestamp_delta).unwrap();
    assert_eq!(size, body + buf::size_of_varint(body));
    let mut encoded = BytesMut::new();
    let mut wires = Vec::new();
    encode_record(
        &mut encoded,
        &EncodeRecord::from_record(&rec),
        offset_delta,
        timestamp_delta,
        &mut wires,
    )
    .unwrap();
    assert_eq!(size, buf::i32_from_usize(encoded.len()).unwrap());
    let wire_capacity = wires.capacity();
    encode_record(
        &mut BytesMut::new(),
        &EncodeRecord::from_record(&rec),
        offset_delta,
        timestamp_delta,
        &mut wires,
    )
    .unwrap();
    assert!(wires.capacity() >= wire_capacity);
    assert!(wire_capacity >= 1);

    let rec_a = Record {
        offset: 0,
        timestamp: 100,
        key: None,
        value: Some(Bytes::from_static(b"a")),
        headers: vec![],
    };
    let rec_b = Record {
        offset: 1,
        timestamp: 110,
        key: None,
        value: Some(Bytes::from_static(b"bb")),
        headers: vec![],
    };
    let batch = RecordBatch::from_records(vec![rec_a.clone(), rec_b.clone()]);
    let mut buf = BytesMut::new();
    encode_record_batch(&mut buf, &batch).unwrap();
    let encoded_len = buf::i32_from_usize(buf.len()).unwrap();
    assert_eq!(batch.size_in_bytes().unwrap(), encoded_len);
    assert_eq!(
        RecordBatch::size_in_bytes_of(&batch.records).unwrap(),
        encoded_len
    );

    assert_eq!(RecordBatch::size_in_bytes_of(&[]).unwrap(), 0);
    let empty_batch = RecordBatch::from_records(vec![]);
    assert_eq!(
        empty_batch.size_in_bytes().unwrap(),
        RecordBatch::RECORD_BATCH_OVERHEAD
    );

    let aligned_a = Record {
        offset: 10,
        timestamp: 5,
        key: None,
        value: Some(Bytes::from_static(b"a")),
        headers: vec![],
    };
    let aligned_b = Record {
        offset: 11,
        timestamp: 7,
        key: None,
        value: Some(Bytes::from_static(b"a")),
        headers: vec![],
    };
    assert_eq!(
        RecordBatch::size_in_bytes_from(10, &[aligned_a.clone(), aligned_b.clone()]).unwrap(),
        RecordBatch::size_in_bytes_of(&[aligned_a.clone(), aligned_b]).unwrap()
    );
    let far_b = Record {
        offset: 74,
        timestamp: 5,
        key: None,
        value: Some(Bytes::from_static(b"a")),
        headers: vec![],
    };
    assert_ne!(
        RecordBatch::size_in_bytes_from(10, &[aligned_a.clone(), far_b.clone()]).unwrap(),
        RecordBatch::size_in_bytes_of(&[aligned_a, far_b]).unwrap()
    );

    let crc = batch.checksum().unwrap();
    let off = buf::usize_from_i32(RecordBatch::CRC_OFFSET).unwrap();
    let crc_bytes = buf.get(off..off + 4).unwrap();
    assert_eq!(crc, u32::from_be_bytes(crc_bytes.try_into().unwrap()));
    assert_eq!(
        batch.to_string(),
        format!(
            "RecordBatch(magic=2, offsets=[0, 1], sequence=[-1, -1], isTransactional=false, isControlBatch=false, compression=none, timestampType=CreateTime, crc={crc})"
        )
    );

    let gz = batch.clone().with_compression(Compression::Gzip);
    let mut gz_buf = BytesMut::new();
    encode_record_batch(&mut gz_buf, &gz).unwrap();
    assert_eq!(
        gz.size_in_bytes().unwrap(),
        buf::i32_from_usize(gz_buf.len()).unwrap()
    );
    let gz_crc = gz.checksum().unwrap();
    assert_eq!(
        gz.to_string(),
        format!(
            "RecordBatch(magic=2, offsets=[0, 1], sequence=[-1, -1], isTransactional=false, isControlBatch=false, compression=gzip, timestampType=CreateTime, crc={gz_crc})"
        )
    );
    let lat = batch.with_timestamp_type(TimestampType::LogAppendTime);
    assert!(lat.to_string().contains("timestampType=LogAppendTime"));
}

#[test]
fn record_size_upper_bound_matches_java() {
    let rec = Record {
        offset: 0,
        timestamp: 0,
        key: None,
        value: Some(Bytes::from_static(b"abcd")),
        headers: vec![],
    };
    let size_of = buf::i32_from_usize(
        size_of_key_value_headers(rec.key(), rec.value(), rec.headers()).unwrap(),
    )
    .unwrap();
    let upper = rec.record_size_upper_bound().unwrap();
    assert_eq!(upper, Record::MAX_RECORD_OVERHEAD + size_of);
    assert!(upper >= rec.size_in_bytes(0, 0).unwrap());
    let batch_upper =
        RecordBatch::estimate_batch_size_upper_bound(rec.key(), rec.value(), rec.headers())
            .unwrap();
    assert_eq!(batch_upper, RecordBatch::RECORD_BATCH_OVERHEAD + upper);
    assert_eq!(
        Records::estimate_size_in_bytes_upper_bound(rec.key(), rec.value(), rec.headers()).unwrap(),
        batch_upper
    );
    assert_eq!(batch_upper, 89);
}
