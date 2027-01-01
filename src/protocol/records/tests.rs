use super::batch::RecordBatch;
use super::compression::Compression;
use super::decode_record::decode_record;
use super::encode::{encode_record_batch, finish_record_batch, start_record_batch, BatchHeader};
use super::layout::Records;
use super::record::Record;
use crate::protocol::buf;
use bytes::BufMut;
use bytes::{Bytes, BytesMut};

fn put_be_i32(bytes: &mut [u8], at: i32, value: i32) {
    let at = usize::try_from(at).unwrap();
    bytes[at..at + 4].copy_from_slice(&value.to_be_bytes());
}

pub(super) fn put_batch_length(bytes: &mut [u8], length: i32) {
    put_be_i32(bytes, Records::SIZE_OFFSET, length);
}

pub(super) fn put_record_count(bytes: &mut [u8], count: i32) {
    put_be_i32(bytes, RecordBatch::RECORDS_COUNT_OFFSET, count);
}

pub(super) fn put_last_offset_delta(bytes: &mut [u8], delta: i32) {
    put_be_i32(bytes, RecordBatch::LAST_OFFSET_DELTA_OFFSET, delta);
}

pub(super) fn put_base_timestamp(bytes: &mut [u8], timestamp: i64) {
    let at = usize::try_from(RecordBatch::BASE_TIMESTAMP_OFFSET).unwrap();
    bytes[at..at + 8].copy_from_slice(&timestamp.to_be_bytes());
}

pub(super) fn put_attributes(bytes: &mut [u8], attributes: i16) {
    let at = usize::try_from(RecordBatch::ATTRIBUTES_OFFSET).unwrap();
    let end = usize::try_from(RecordBatch::LAST_OFFSET_DELTA_OFFSET).unwrap();
    bytes[at..end].copy_from_slice(&attributes.to_be_bytes());
}

pub(super) fn put_magic(bytes: &mut [u8], magic: u8) {
    bytes[usize::try_from(Records::MAGIC_OFFSET).unwrap()] = magic;
}

pub(super) fn restamp_crc(bytes: &mut [u8]) {
    let crc_at = usize::try_from(RecordBatch::CRC_OFFSET).unwrap();
    let attributes_at = usize::try_from(RecordBatch::ATTRIBUTES_OFFSET).unwrap();
    let crc = crc32c::crc32c(&bytes[attributes_at..]);
    bytes[crc_at..attributes_at].copy_from_slice(&crc.to_be_bytes());
}

pub(super) fn gzip_batch(count: u32) -> RecordBatch {
    let records = (0..count)
        .map(|index| Record {
            offset: i64::from(index),
            timestamp: 1,
            key: None,
            value: Some(Bytes::from_static(b"x")),
            headers: Vec::new(),
        })
        .collect();
    RecordBatch {
        base_offset: 0,
        partition_leader_epoch: RecordBatch::NO_PARTITION_LEADER_EPOCH,
        attributes: Compression::Gzip as i16,
        base_timestamp: 1,
        max_timestamp: 1,
        producer_id: RecordBatch::NO_PRODUCER_ID,
        producer_epoch: RecordBatch::NO_PRODUCER_EPOCH,
        base_sequence: RecordBatch::NO_SEQUENCE,
        records,
    }
}

pub(super) fn one_batch(value: &'static [u8]) -> BytesMut {
    let rec = Record {
        offset: 0,
        timestamp: 1,
        key: None,
        value: Some(Bytes::from_static(value)),
        headers: vec![],
    };
    let mut buf = BytesMut::new();
    encode_record_batch(&mut buf, &RecordBatch::from_records(vec![rec])).unwrap();
    buf
}

pub(super) fn ptr_in_bytes(ptr: *const u8, buf: &Bytes) -> bool {
    let start = buf.as_ptr();
    let end = start.wrapping_add(buf.len());
    ptr >= start && ptr < end
}

pub(super) fn wrap_record_body(inner: &[u8]) -> BytesMut {
    let mut rec = BytesMut::new();
    buf::put_varint(&mut rec, buf::i32_from_usize(inner.len()).unwrap());
    rec.extend_from_slice(inner);
    rec
}

pub(super) fn decode_record_err(inner: &[u8]) -> String {
    let rec = wrap_record_body(inner);
    decode_record(&mut &rec[..], 0, 0).unwrap_err().to_string()
}

pub(super) fn record_body_before_headers() -> BytesMut {
    let mut inner = BytesMut::new();
    inner.put_i8(0);
    buf::put_varlong(&mut inner, 0);
    buf::put_varint(&mut inner, 0);
    buf::put_varint(&mut inner, -1);
    buf::put_varint(&mut inner, -1);
    inner
}

pub(super) fn sample_record() -> Record {
    Record {
        offset: 0,
        timestamp: 1,
        key: None,
        value: Some(Bytes::from_static(b"x")),
        headers: vec![],
    }
}

pub(super) fn patch_batch_count(buf: &mut [u8], count: i32) {
    let count_off = RecordBatch::RECORDS_COUNT_OFFSET as usize;
    let crc_off = RecordBatch::CRC_OFFSET as usize;
    buf[count_off..count_off + 4].copy_from_slice(&count.to_be_bytes());
    let crc_start = crc_off + 4;
    let crc = crc32c::crc32c(&buf[crc_start..]);
    buf[crc_off..crc_off + 4].copy_from_slice(&crc.to_be_bytes());
}

pub(super) fn test_batch_with_records(count: i32, attributes: i16, payload: &[u8]) -> BytesMut {
    let mut frame = BytesMut::new();
    let header = BatchHeader {
        count,
        attributes,
        ..BatchHeader::default()
    };
    let (start, length, crc, crc_start) = start_record_batch(&mut frame, &header);
    frame.extend_from_slice(payload);
    finish_record_batch(&mut frame, start, length, crc, crc_start).unwrap();
    assert!(RecordBatch::is_valid(&frame).unwrap());
    frame
}
