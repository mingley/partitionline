use super::super::decode::decode_record_batch;
use super::super::tests::{
    put_attributes, put_base_timestamp, put_batch_length, put_last_offset_delta, put_record_count,
    sample_record,
};
use super::super::MAGIC_V2;
use super::*;
use bytes::BufMut;

#[test]
fn magic_v2_header_offsets_match_the_broker_layout() {
    // Same positions as `partitionline-broker/src/batch.rs`.
    assert_eq!(Records::OFFSET_OFFSET, 0);
    assert_eq!(Records::OFFSET_LENGTH, 8);
    assert_eq!(Records::SIZE_OFFSET, 8);
    assert_eq!(Records::SIZE_LENGTH, 4);
    assert_eq!(Records::LOG_OVERHEAD, 12);
    assert_eq!(Records::MAGIC_OFFSET, 16);
    assert_eq!(Records::MAGIC_LENGTH, 1);
    assert_eq!(Records::HEADER_SIZE_UP_TO_MAGIC, 17);
    assert_eq!(RecordBatch::RECORD_BATCH_OVERHEAD, 61);
    assert_eq!(MAGIC_V2, 2);
}

#[test]
fn is_valid_matches_java_default_record_batch() {
    let mut encoded = BytesMut::new();
    encode_record_batch(
        &mut encoded,
        &RecordBatch::from_records(vec![sample_record()]),
    )
    .unwrap();
    assert!(RecordBatch::is_valid(&encoded).unwrap());

    let mut flipped = encoded.clone();
    let attr = RecordBatch::ATTRIBUTES_OFFSET as usize;
    flipped[attr] ^= 0xff;
    assert!(!RecordBatch::is_valid(&flipped).unwrap());

    assert!(!RecordBatch::is_valid(&[0; 12]).unwrap());
    let err = RecordBatch::is_valid(&[0; 11]).unwrap_err().to_string();
    assert!(err.contains("need 4 bytes"), "{err}");

    let mut undersized = encoded.clone();
    put_batch_length(&mut undersized, 0i32);
    assert!(!RecordBatch::is_valid(&undersized).unwrap());

    let mut short_crc = [0u8; 12];
    put_batch_length(&mut short_crc, 49i32);
    let err = RecordBatch::is_valid(&short_crc).unwrap_err().to_string();
    assert!(err.contains("need 4 bytes"), "{err}");

    let mut header_only = [0u8; 21];
    put_batch_length(&mut header_only, 49i32);
    assert!(RecordBatch::is_valid(&header_only).unwrap());
}

#[test]
fn encoded_size_in_bytes_matches_java_default_record_batch() {
    let mut encoded = BytesMut::new();
    encode_record_batch(
        &mut encoded,
        &RecordBatch::from_records(vec![sample_record()]),
    )
    .unwrap();
    let encoded_len = i32::try_from(encoded.len()).unwrap();
    assert_eq!(
        RecordBatch::encoded_size_in_bytes(&encoded).unwrap(),
        encoded_len
    );
    assert_eq!(
        RecordBatch::from_records(vec![sample_record()])
            .size_in_bytes()
            .unwrap(),
        encoded_len
    );

    assert_eq!(RecordBatch::encoded_size_in_bytes(&[0; 12]).unwrap(), 12);

    let err = RecordBatch::encoded_size_in_bytes(&[0; 11])
        .unwrap_err()
        .to_string();
    assert!(err.contains("need 4 bytes"), "{err}");

    let mut wrap = [0u8; 12];
    put_batch_length(&mut wrap, i32::MAX);
    assert_eq!(
        RecordBatch::encoded_size_in_bytes(&wrap).unwrap(),
        Records::LOG_OVERHEAD.wrapping_add(i32::MAX)
    );

    let mut declared = encoded.clone();
    put_batch_length(&mut declared, 100i32);
    assert_eq!(RecordBatch::encoded_size_in_bytes(&declared).unwrap(), 112);
    assert_ne!(
        RecordBatch::encoded_size_in_bytes(&declared).unwrap(),
        encoded_len
    );
}

#[test]
fn ensure_valid_matches_java_default_record_batch() {
    let mut encoded = BytesMut::new();
    encode_record_batch(
        &mut encoded,
        &RecordBatch::from_records(vec![sample_record()]),
    )
    .unwrap();
    RecordBatch::ensure_valid(&encoded).unwrap();

    let size_err = RecordBatch::ensure_valid(&[0; 12]).unwrap_err().to_string();
    assert!(
        size_err.contains(
            "Record batch is corrupt (the size 12 is smaller than the minimum allowed overhead 61)"
        ),
        "{size_err}"
    );

    let short = RecordBatch::ensure_valid(&[0; 11]).unwrap_err().to_string();
    assert!(short.contains("need 4 bytes"), "{short}");

    let mut undersized = encoded.clone();
    put_batch_length(&mut undersized, 0i32);
    let under = RecordBatch::ensure_valid(&undersized)
        .unwrap_err()
        .to_string();
    assert!(
        under.contains(
            "Record batch is corrupt (the size 12 is smaller than the minimum allowed overhead 61)"
        ),
        "{under}"
    );

    let mut flipped = encoded.clone();
    let attr = RecordBatch::ATTRIBUTES_OFFSET as usize;
    flipped[attr] ^= 0xff;
    let crc_off = RecordBatch::CRC_OFFSET as usize;
    let stored = u32::from_be_bytes(flipped[crc_off..crc_off + 4].try_into().unwrap());
    let computed = crc32c::crc32c(&flipped[attr..]);
    let crc_err = RecordBatch::ensure_valid(&flipped).unwrap_err().to_string();
    assert!(
        crc_err.contains(&format!(
            "Record is corrupt (stored crc = {stored}, computed crc = {computed})"
        )),
        "{crc_err}"
    );

    let mut short_crc = [0u8; 12];
    put_batch_length(&mut short_crc, 49i32);
    let err = RecordBatch::ensure_valid(&short_crc)
        .unwrap_err()
        .to_string();
    assert!(err.contains("need 4 bytes"), "{err}");

    let mut header_only = [0u8; 21];
    put_batch_length(&mut header_only, 49i32);
    RecordBatch::ensure_valid(&header_only).unwrap();

    let mut trailing = encoded.clone();
    trailing.put_u8(0xff);
    assert!(!RecordBatch::is_valid(&trailing).unwrap());
    let trail_err = RecordBatch::ensure_valid(&trailing)
        .unwrap_err()
        .to_string();
    assert!(trail_err.contains("Record is corrupt"), "{trail_err}");
    let mut trail_slice = trailing.as_ref();
    drop(decode_record_batch(&mut trail_slice).unwrap());
    assert_eq!(trail_slice, &[0xff]);
}

#[test]
fn encoded_last_offset_matches_java_default_record_batch() {
    let empty = RecordBatch::from_records(vec![]);
    let mut empty_buf = BytesMut::new();
    encode_record_batch(&mut empty_buf, &empty).unwrap();
    assert_eq!(RecordBatch::encoded_last_offset(&empty_buf).unwrap(), 0);
    assert_eq!(empty.last_offset(), -1);
    assert_eq!(RecordBatch::encoded_next_offset(&empty_buf).unwrap(), 1);
    assert_eq!(empty.next_offset(), 0);

    let mut two = BytesMut::new();
    encode_record_batch(
        &mut two,
        &RecordBatch::from_records(vec![sample_record(), sample_record()]),
    )
    .unwrap();
    assert_eq!(RecordBatch::encoded_last_offset(&two).unwrap(), 1);
    assert_eq!(RecordBatch::encoded_next_offset(&two).unwrap(), 2);

    let mut mutated = two.clone();
    put_last_offset_delta(&mut mutated, 5i32);
    assert_eq!(RecordBatch::encoded_last_offset(&mutated).unwrap(), 5);
    assert_eq!(RecordBatch::encoded_next_offset(&mutated).unwrap(), 6);

    let mut wrap = [0u8; 27];
    wrap[0..8].copy_from_slice(&i64::MAX.to_be_bytes());
    put_last_offset_delta(&mut wrap, 1i32);
    assert_eq!(RecordBatch::encoded_last_offset(&wrap).unwrap(), i64::MIN);
    assert_eq!(
        RecordBatch::encoded_next_offset(&wrap).unwrap(),
        i64::MIN.wrapping_add(1)
    );

    let short_base = RecordBatch::encoded_last_offset(&[0; 7])
        .unwrap_err()
        .to_string();
    assert!(short_base.contains("need 8 bytes"), "{short_base}");

    let short_delta = RecordBatch::encoded_last_offset(&[0; 26])
        .unwrap_err()
        .to_string();
    assert!(short_delta.contains("need 4 bytes"), "{short_delta}");
}

#[test]
fn encoded_last_sequence_matches_java_default_record_batch() {
    let empty = RecordBatch::from_records(vec![]);
    let mut empty_buf = BytesMut::new();
    encode_record_batch(&mut empty_buf, &empty).unwrap();
    assert_eq!(
        RecordBatch::encoded_last_sequence(&empty_buf).unwrap(),
        RecordBatch::NO_SEQUENCE
    );
    assert_eq!(empty.last_sequence(), RecordBatch::NO_SEQUENCE);

    let mut batch = RecordBatch::from_records(vec![sample_record(), sample_record()]);
    batch.base_sequence = 5;
    let mut encoded = BytesMut::new();
    encode_record_batch(&mut encoded, &batch).unwrap();
    assert_eq!(RecordBatch::encoded_last_sequence(&encoded).unwrap(), 6);
    assert_eq!(batch.last_sequence(), 6);

    let mut mutated = encoded.clone();
    put_last_offset_delta(&mut mutated, 5i32);
    assert_eq!(RecordBatch::encoded_last_sequence(&mutated).unwrap(), 10);
    assert_eq!(batch.last_sequence(), 6);

    let mut no_seq = [0u8; 57];
    put_last_offset_delta(&mut no_seq, 5i32);
    no_seq[53..57].copy_from_slice(&RecordBatch::NO_SEQUENCE.to_be_bytes());
    assert_eq!(
        RecordBatch::encoded_last_sequence(&no_seq).unwrap(),
        RecordBatch::NO_SEQUENCE
    );

    let mut wrap = [0u8; 57];
    put_last_offset_delta(&mut wrap, 1i32);
    wrap[53..57].copy_from_slice(&i32::MAX.to_be_bytes());
    assert_eq!(
        RecordBatch::encoded_last_sequence(&wrap).unwrap(),
        RecordBatch::increment_sequence(i32::MAX, 1)
    );

    let short = RecordBatch::encoded_last_sequence(&[0; 52])
        .unwrap_err()
        .to_string();
    assert!(short.contains("need 4 bytes"), "{short}");
}

#[test]
fn encoded_delete_horizon_ms_matches_java_default_record_batch() {
    let plain = RecordBatch::from_records(vec![sample_record()]);
    let mut plain_buf = BytesMut::new();
    encode_record_batch(&mut plain_buf, &plain).unwrap();
    assert_eq!(
        RecordBatch::encoded_delete_horizon_ms(&plain_buf).unwrap(),
        None
    );
    assert!(plain.delete_horizon_ms().is_none());

    let horizon = plain.clone().with_delete_horizon(true);
    let mut horizon_buf = BytesMut::new();
    encode_record_batch(&mut horizon_buf, &horizon).unwrap();
    assert_eq!(
        RecordBatch::encoded_delete_horizon_ms(&horizon_buf).unwrap(),
        Some(1)
    );
    assert_eq!(horizon.delete_horizon_ms(), Some(1));

    let mut mutated = horizon_buf.clone();
    put_base_timestamp(&mut mutated, 99i64);
    assert_eq!(
        RecordBatch::encoded_delete_horizon_ms(&mutated).unwrap(),
        Some(99)
    );
    assert_eq!(horizon.delete_horizon_ms(), Some(1));

    assert_eq!(
        RecordBatch::encoded_delete_horizon_ms(&[0; 23]).unwrap(),
        None
    );
    let short_attr = RecordBatch::encoded_delete_horizon_ms(&[0; 22])
        .unwrap_err()
        .to_string();
    assert!(short_attr.contains("need 2 bytes"), "{short_attr}");

    let mut flag_only = [0u8; 23];
    put_attributes(&mut flag_only, ATTR_DELETE_HORIZON);
    let short_ts = RecordBatch::encoded_delete_horizon_ms(&flag_only)
        .unwrap_err()
        .to_string();
    assert!(short_ts.contains("need 8 bytes"), "{short_ts}");
}

#[test]
fn encoded_is_transactional_matches_java_default_record_batch() {
    let plain = RecordBatch::from_records(vec![sample_record()]);
    let mut plain_buf = BytesMut::new();
    encode_record_batch(&mut plain_buf, &plain).unwrap();
    assert!(!RecordBatch::encoded_is_transactional(&plain_buf).unwrap());
    assert!(!RecordBatch::encoded_is_control_batch(&plain_buf).unwrap());
    assert_eq!(
        RecordBatch::encoded_timestamp_type(&plain_buf).unwrap(),
        TimestampType::CreateTime
    );

    let flagged = plain
        .clone()
        .with_transactional(true)
        .with_control_batch(true)
        .with_timestamp_type(TimestampType::LogAppendTime);
    let mut flagged_buf = BytesMut::new();
    encode_record_batch(&mut flagged_buf, &flagged).unwrap();
    assert!(RecordBatch::encoded_is_transactional(&flagged_buf).unwrap());
    assert!(RecordBatch::encoded_is_control_batch(&flagged_buf).unwrap());
    assert_eq!(
        RecordBatch::encoded_timestamp_type(&flagged_buf).unwrap(),
        TimestampType::LogAppendTime
    );
    assert!(flagged.is_transactional());
    assert!(flagged.is_control_batch());
    assert_eq!(flagged.timestamp_type(), TimestampType::LogAppendTime);

    let mut mutated = flagged_buf.clone();
    put_attributes(&mut mutated, 0i16);
    assert!(!RecordBatch::encoded_is_transactional(&mutated).unwrap());
    assert!(!RecordBatch::encoded_is_control_batch(&mutated).unwrap());
    assert_eq!(
        RecordBatch::encoded_timestamp_type(&mutated).unwrap(),
        TimestampType::CreateTime
    );
    assert!(flagged.is_transactional());
    assert!(flagged.is_control_batch());
    assert_eq!(flagged.timestamp_type(), TimestampType::LogAppendTime);

    assert!(!RecordBatch::encoded_is_transactional(&[0; 23]).unwrap());
    assert!(!RecordBatch::encoded_is_control_batch(&[0; 23]).unwrap());
    assert_eq!(
        RecordBatch::encoded_timestamp_type(&[0; 23]).unwrap(),
        TimestampType::CreateTime
    );
    let short = RecordBatch::encoded_is_transactional(&[0; 22])
        .unwrap_err()
        .to_string();
    assert!(short.contains("need 2 bytes"), "{short}");
    let short_ctrl = RecordBatch::encoded_is_control_batch(&[0; 22])
        .unwrap_err()
        .to_string();
    assert!(short_ctrl.contains("need 2 bytes"), "{short_ctrl}");
    let short_ts = RecordBatch::encoded_timestamp_type(&[0; 22])
        .unwrap_err()
        .to_string();
    assert!(short_ts.contains("need 2 bytes"), "{short_ts}");
}

#[test]
fn encoded_has_producer_id_matches_java_abstract_record_batch() {
    let plain = RecordBatch::from_records(vec![sample_record()]);
    let mut plain_buf = BytesMut::new();
    encode_record_batch(&mut plain_buf, &plain).unwrap();
    assert!(!RecordBatch::encoded_has_producer_id(&plain_buf).unwrap());
    assert!(!plain.has_producer_id());

    let mut with_id = plain.clone();
    with_id.producer_id = 7;
    let mut with_id_buf = BytesMut::new();
    encode_record_batch(&mut with_id_buf, &with_id).unwrap();
    assert!(RecordBatch::encoded_has_producer_id(&with_id_buf).unwrap());
    assert!(with_id.has_producer_id());

    let mut mutated = with_id_buf.clone();
    mutated[43..51].copy_from_slice(&RecordBatch::NO_PRODUCER_ID.to_be_bytes());
    assert!(!RecordBatch::encoded_has_producer_id(&mutated).unwrap());
    assert!(with_id.has_producer_id());

    // Java `NO_PRODUCER_ID < 0` is true: a zero producer id counts as set.
    assert!(RecordBatch::encoded_has_producer_id(&[0; 51]).unwrap());

    let short = RecordBatch::encoded_has_producer_id(&[0; 42])
        .unwrap_err()
        .to_string();
    assert!(short.contains("need 8 bytes"), "{short}");
}

#[test]
fn encoded_count_or_null_matches_java_default_record_batch() {
    let empty = RecordBatch::from_records(vec![]);
    let mut empty_buf = BytesMut::new();
    encode_record_batch(&mut empty_buf, &empty).unwrap();
    assert_eq!(
        RecordBatch::encoded_count_or_null(&empty_buf).unwrap(),
        Some(0)
    );
    assert_eq!(empty.count_or_null(), Some(0));

    let one = RecordBatch::from_records(vec![sample_record()]);
    let mut one_buf = BytesMut::new();
    encode_record_batch(&mut one_buf, &one).unwrap();
    assert_eq!(
        RecordBatch::encoded_count_or_null(&one_buf).unwrap(),
        Some(1)
    );
    assert_eq!(one.count_or_null(), Some(1));

    let mut mutated = one_buf.clone();
    put_record_count(&mut mutated, 99i32);
    assert_eq!(
        RecordBatch::encoded_count_or_null(&mutated).unwrap(),
        Some(99)
    );
    assert_eq!(one.count_or_null(), Some(1));

    let mut negative = [0u8; 61];
    put_record_count(&mut negative, -1i32);
    assert_eq!(
        RecordBatch::encoded_count_or_null(&negative).unwrap(),
        Some(-1)
    );

    assert_eq!(
        RecordBatch::encoded_count_or_null(&[0; 61]).unwrap(),
        Some(0)
    );
    let short = RecordBatch::encoded_count_or_null(&[0; 56])
        .unwrap_err()
        .to_string();
    assert!(short.contains("need 4 bytes"), "{short}");
}

#[test]
fn set_last_offset_matches_java_default_record_batch() {
    let one = RecordBatch::from_records(vec![sample_record()]);
    let mut one_buf = BytesMut::new();
    encode_record_batch(&mut one_buf, &one).unwrap();
    assert_eq!(RecordBatch::encoded_last_offset(&one_buf).unwrap(), 0);
    RecordBatch::set_last_offset(&mut one_buf, 10).unwrap();
    assert_eq!(RecordBatch::encoded_last_offset(&one_buf).unwrap(), 10);
    assert_eq!(RecordBatch::encoded_next_offset(&one_buf).unwrap(), 11);
    assert_eq!(one.last_offset(), 0);
    assert!(RecordBatch::is_valid(&one_buf).unwrap());
    let decoded = decode_record_batch(&mut &one_buf[..]).unwrap();
    assert_eq!(decoded.base_offset, 10);
    assert_eq!(decoded.records[0].offset, 10);

    let mut two = BytesMut::new();
    encode_record_batch(
        &mut two,
        &RecordBatch::from_records(vec![sample_record(), sample_record()]),
    )
    .unwrap();
    put_last_offset_delta(&mut two, 5i32);
    RecordBatch::set_last_offset(&mut two, 10).unwrap();
    assert_eq!(&two[0..8], &5i64.to_be_bytes());
    assert_eq!(RecordBatch::encoded_last_offset(&two).unwrap(), 10);

    let empty = RecordBatch::from_records(vec![]);
    let mut empty_buf = BytesMut::new();
    encode_record_batch(&mut empty_buf, &empty).unwrap();
    RecordBatch::set_last_offset(&mut empty_buf, 7).unwrap();
    assert_eq!(RecordBatch::encoded_last_offset(&empty_buf).unwrap(), 7);
    assert_eq!(empty.last_offset(), -1);

    let mut wrap = [0u8; 27];
    put_last_offset_delta(&mut wrap, 1i32);
    RecordBatch::set_last_offset(&mut wrap, i64::MIN).unwrap();
    assert_eq!(&wrap[0..8], &i64::MAX.to_be_bytes());
    assert_eq!(RecordBatch::encoded_last_offset(&wrap).unwrap(), i64::MIN);

    let mut zeros = [0u8; 27];
    RecordBatch::set_last_offset(&mut zeros, 42).unwrap();
    assert_eq!(&zeros[0..8], &42i64.to_be_bytes());

    let short = RecordBatch::set_last_offset(&mut [0u8; 26], 1)
        .unwrap_err()
        .to_string();
    assert!(short.contains("need 4 bytes"), "{short}");
}
