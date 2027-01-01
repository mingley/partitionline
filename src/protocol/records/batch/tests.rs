use super::super::decode::decode_record_batch;
use super::super::encode::{encode_record_batch, BatchHeader};
use super::super::header::Header;
use super::*;
use bytes::{Bytes, BytesMut};

#[test]
fn record_and_batch_getters_match_java() {
    let rec = Record {
        offset: 7,
        timestamp: 9,
        key: Some(Bytes::from_static(b"k")),
        value: Some(Bytes::from_static(b"val")),
        headers: vec![Header::new("h", Bytes::from_static(b"v"))],
    };
    assert_eq!(rec.offset(), 7);
    assert_eq!(rec.timestamp(), 9);
    assert_eq!(rec.key(), Some(&b"k"[..]));
    assert!(rec.has_key());
    assert_eq!(rec.key_size(), 1);
    assert_eq!(rec.value(), Some(&b"val"[..]));
    assert!(rec.has_value());
    assert_eq!(rec.value_size(), 3);
    assert_eq!(rec.headers().len(), 1);
    assert_eq!(rec.last_header("h").map(Header::key), Some("h"));
    assert_eq!(rec.headers_for_key("h").count(), 1);
    assert!(rec.has_magic(MAGIC_V2));
    assert!(rec.has_magic(3));
    assert!(!rec.has_magic(1));
    assert!(!rec.is_compressed());
    assert!(!rec.has_timestamp_type(TimestampType::CreateTime));
    assert!(!rec.has_timestamp_type(TimestampType::LogAppendTime));
    assert_eq!(
        rec.to_string(),
        "DefaultRecord(offset=7, timestamp=9, key=1 bytes, value=3 bytes)"
    );
    let empty = Record {
        offset: 0,
        timestamp: 0,
        key: None,
        value: None,
        headers: vec![],
    };
    assert!(!empty.has_key());
    assert!(!empty.has_value());
    assert_eq!(empty.key_size(), -1);
    assert_eq!(empty.value_size(), -1);
    assert_eq!(empty.headers(), Record::EMPTY_HEADERS);
    assert_eq!(Record::MAX_RECORD_OVERHEAD, 21);
    assert_eq!(
        empty.to_string(),
        "DefaultRecord(offset=0, timestamp=0, key=0 bytes, value=0 bytes)"
    );
    let batch = RecordBatch::from_records(vec![rec])
        .with_transactional(true)
        .with_control_batch(true);
    assert!(batch.is_transactional());
    assert!(batch.is_control_batch());
    assert_eq!(batch.magic(), MAGIC_V2);
    assert_eq!(batch.magic(), RecordBatch::MAGIC_VALUE_V2);
    assert_eq!(batch.magic(), RecordBatch::CURRENT_MAGIC_VALUE);
    assert_eq!(RecordBatch::MAGIC_VALUE_V0, 0);
    assert_eq!(RecordBatch::MAGIC_VALUE_V1, 1);
    assert_eq!(RecordBatch::MAGIC_VALUE_V2, 2);
    assert_eq!(RecordBatch::CURRENT_MAGIC_VALUE, 2);
    assert_eq!(RecordBatch::RECORD_BATCH_OVERHEAD, 61);
    assert_eq!(RecordBatch::CRC_OFFSET, 17);
    assert_eq!(RecordBatch::ATTRIBUTES_OFFSET, 21);
    assert_eq!(RecordBatch::LAST_OFFSET_DELTA_OFFSET, 23);
    assert_eq!(RecordBatch::BASE_TIMESTAMP_OFFSET, 27);
    assert_eq!(RecordBatch::PRODUCER_ID_OFFSET, 43);
    assert_eq!(RecordBatch::BASE_SEQUENCE_OFFSET, 53);
    assert_eq!(RecordBatch::RECORDS_COUNT_OFFSET, 57);
    assert_eq!(batch.base_offset(), 0);
    assert_eq!(batch.last_offset(), 0);
    assert_eq!(batch.next_offset(), 1);
    assert_eq!(batch.last_sequence(), RecordBatch::NO_SEQUENCE);
    assert!(!batch.is_compressed());
    assert_eq!(batch.count(), 1);
    assert_eq!(batch.count_or_null(), Some(1));
    assert_eq!(batch.records().len(), 1);
    assert_eq!(
        batch.partition_leader_epoch(),
        RecordBatch::NO_PARTITION_LEADER_EPOCH
    );
    assert_eq!(batch.base_timestamp(), 9);
    assert_eq!(batch.max_timestamp(), 9);
    assert_eq!(batch.offset_of_max_timestamp(), Some(0));
    assert!(batch.delete_horizon_ms().is_none());
    let horizon = batch.clone().with_delete_horizon(true);
    assert_eq!(horizon.delete_horizon_ms(), Some(9));
    assert!(horizon
        .with_delete_horizon(false)
        .delete_horizon_ms()
        .is_none());
    assert_eq!(batch.producer_id(), RecordBatch::NO_PRODUCER_ID);
    assert!(!batch.has_producer_id());
    assert_eq!(batch.producer_epoch(), RecordBatch::NO_PRODUCER_EPOCH);
    assert_eq!(batch.base_sequence(), RecordBatch::NO_SEQUENCE);
    assert_eq!(batch.compression_type().unwrap(), Compression::None);
    let empty_batch = RecordBatch::from_records(vec![]);
    assert_eq!(empty_batch.count(), 0);
    assert_eq!(empty_batch.count_or_null(), Some(0));
    assert_eq!(empty_batch.last_offset(), -1);
    assert_eq!(empty_batch.next_offset(), 0);
    assert_eq!(empty_batch.last_sequence(), RecordBatch::NO_SEQUENCE);
    assert!(empty_batch.offset_of_max_timestamp().is_none());
    let mut early = empty.clone();
    early.timestamp = 5;
    let mut late = empty.clone();
    late.timestamp = 9;
    let mixed = RecordBatch::from_records(vec![early, late]);
    assert_eq!(mixed.max_timestamp(), 9);
    assert_eq!(mixed.offset_of_max_timestamp(), Some(1));
    let mut first = empty.clone();
    first.timestamp = 9;
    let mut second = empty.clone();
    second.timestamp = 9;
    let tie = RecordBatch::from_records(vec![first, second]);
    assert_eq!(tie.offset_of_max_timestamp(), Some(0));
    assert_eq!(RecordBatch::NO_TIMESTAMP, -1);
    assert_eq!(RecordBatch::NO_PRODUCER_ID, -1);
    assert_eq!(RecordBatch::NO_PRODUCER_EPOCH, -1);
    assert_eq!(RecordBatch::NO_SEQUENCE, -1);
    assert_eq!(RecordBatch::NO_PARTITION_LEADER_EPOCH, -1);
    let header = BatchHeader::default();
    assert_eq!(
        header.partition_leader_epoch,
        RecordBatch::NO_PARTITION_LEADER_EPOCH
    );
    assert_eq!(header.producer_id, RecordBatch::NO_PRODUCER_ID);
    assert_eq!(header.producer_epoch, RecordBatch::NO_PRODUCER_EPOCH);
    assert_eq!(header.base_sequence, RecordBatch::NO_SEQUENCE);
    let mut zero_pid = RecordBatch::from_records(vec![empty.clone()]);
    zero_pid.producer_id = 0;
    assert!(
        RecordBatch::NO_PRODUCER_ID < zero_pid.producer_id,
        "Java AbstractRecordBatch.hasProducerId is NO_PRODUCER_ID < producerId"
    );
    assert!(zero_pid.has_producer_id());
    let mut with_pid = RecordBatch::from_records(vec![empty.clone()]);
    with_pid.producer_id = 5;
    with_pid.producer_epoch = 1;
    with_pid.base_sequence = 0;
    with_pid.partition_leader_epoch = 3;
    assert!(with_pid.has_producer_id());
    assert_eq!(with_pid.producer_id(), 5);
    assert_eq!(with_pid.producer_epoch(), 1);
    assert_eq!(with_pid.base_sequence(), 0);
    assert_eq!(with_pid.last_sequence(), 0);
    assert_eq!(with_pid.partition_leader_epoch(), 3);
    let mut three = RecordBatch::from_records(vec![empty.clone(), empty.clone(), empty.clone()]);
    three.base_sequence = 10;
    assert_eq!(three.last_sequence(), 12);
    let mut wrap = RecordBatch::from_records(vec![empty.clone(), empty]);
    wrap.base_sequence = i32::MAX;
    assert_eq!(wrap.last_sequence(), 0);
    assert_eq!(RecordBatch::increment_sequence(i32::MAX, 1), 0);
    assert_eq!(RecordBatch::decrement_sequence(0, 1), i32::MAX);
    let mut buf = BytesMut::new();
    encode_record_batch(&mut buf, &batch).unwrap();
    let decoded = decode_record_batch(&mut &buf[..]).unwrap();
    assert!(decoded.is_transactional());
    assert!(decoded.is_control_batch());
    assert_eq!(decoded.records[0].offset(), 0);
    assert_eq!(decoded.records[0].value(), Some(&b"val"[..]));
    let cleared = decoded.with_transactional(false).with_control_batch(false);
    assert!(!cleared.is_transactional());
    assert!(!cleared.is_control_batch());
}
