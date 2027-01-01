use super::super::batch::RecordBatch;
use super::super::compression::Compression;
use super::super::decode_record::read_offset_delta;
use super::super::decode_record::try_plain_record;
use super::super::encode::{encode_record_batch, EncodeRecord};
use super::super::framing::next_framed_batch;
use super::super::record::Record;
use super::super::record_wire::encode_record;
use super::super::tests::{sample_record, test_batch_with_records};
use super::*;
use bytes::BytesMut;

#[test]
fn short_visit_uses_the_checked_header_and_preserves_a_partial_tail() {
    let mut batch = RecordBatch::from_records(vec![
        sample_record(),
        Record {
            timestamp: 9,
            ..sample_record()
        },
    ])
    .with_timestamp_type(TimestampType::LogAppendTime);
    batch.base_offset = 45;
    batch.partition_leader_epoch = 7;
    let mut encoded = BytesMut::new();
    encode_record_batch(&mut encoded, &batch).unwrap();
    let mut wire = encoded.clone();
    wire.extend_from_slice(&encoded[..encoded.len() - 1]);
    let mut wire = wire.freeze();
    let frame = next_framed_batch(&mut wire).unwrap().unwrap();
    assert_eq!(frame.reserve_hint(), 2);
    let mut visited = Vec::new();
    let header = frame
        .try_visit_short_keys(|record, _| visited.push((record.offset, record.timestamp)))
        .unwrap()
        .unwrap();
    assert_eq!(visited, [(45, 1), (46, 9)]);
    assert_eq!(header.partition_leader_epoch, 7);
    assert_eq!(header.timestamp_type, TimestampType::LogAppendTime);
    assert_eq!(header.max_timestamp, 9);
    assert!(next_framed_batch(&mut wire).unwrap().is_none());
    assert_eq!(wire, &encoded[..encoded.len() - 1]);
}

#[test]
fn short_visit_falls_back_on_negative_counts_and_compression() {
    for raw in [
        test_batch_with_records(-1, 0, &[]),
        test_batch_with_records(1, Compression::Gzip as i16, b"x"),
    ] {
        let frame = next_framed_batch(&mut raw.freeze()).unwrap().unwrap();
        assert_eq!(frame.reserve_hint(), 0);
        assert!(frame.start_short_visit().is_none());
    }
}

#[test]
fn short_offset_deltas_match_the_generic_reader_through_three_bytes() {
    for delta in [
        i32::MIN,
        -1_048_577,
        -1_048_576,
        -8_193,
        -8_192,
        -64,
        0,
        63,
        64,
        8_191,
        8_192,
        1_048_575,
        1_048_576,
        i32::MAX,
    ] {
        let mut wire = BytesMut::from(&b"prefix"[..]);
        let start = wire.len();
        buf::put_varint(&mut wire, delta);
        for end in start..wire.len() {
            assert_eq!(read_offset_delta(&wire[..end], start), None);
        }
        let mut cursor = &wire[start..];
        let expected = buf::get_varint(&mut cursor).unwrap();
        assert!(cursor.is_empty());
        assert_eq!(
            read_offset_delta(&wire, start),
            (wire.len() - start <= 3).then_some((expected, wire.len()))
        );
    }
}

#[tokio::test]
async fn three_byte_offset_deltas_keep_contiguous_batches_on_the_short_visit() {
    let record = Record {
        offset: 0,
        timestamp: 7,
        key: None,
        value: Some(Bytes::from_static(b"v")),
        headers: Vec::new(),
    };
    let batch = RecordBatch::from_records(vec![record; 16_384]);
    let mut wire = BytesMut::new();
    encode_record_batch(&mut wire, &batch).unwrap();
    let frame = next_framed_batch(&mut wire.freeze()).unwrap().unwrap();
    assert_eq!(frame.checked_plain_end(0, 16_384).await, Some(16_384));
    assert_eq!(frame.checked_plain_end(0, 16_383).await, None);
    let mut next = 0;
    let result = frame
        .try_visit_short_keys_cooperative(|record, _| {
            assert_eq!(record.offset, next);
            assert_eq!(record.timestamp, 7);
            assert_eq!(record.value.as_deref(), Some(&b"v"[..]));
            next += 1;
        })
        .await
        .unwrap();
    assert!(result.is_some());
    assert_eq!(next, 16_384);
}

#[test]
fn short_key_visits_match_plain_records_at_one_byte_boundaries() {
    fn compare(bytes: &[u8], base: i64, time: i64) {
        let mut source = BytesMut::from(&b"prefix"[..]);
        let start = source.len();
        source.extend_from_slice(bytes);
        let source = source.freeze();
        let mut rest = source.slice(start..);
        let expected = try_plain_record(&mut rest, base, time);
        let mut at = start;
        let actual = try_plain_short_key::<true>(&source, &mut at, base, time);
        let mut checked = start;
        let validation = try_plain_short_key::<false>(&source, &mut checked, base, time);
        assert_eq!(at, source.len() - rest.len());
        assert_eq!(checked, at);
        assert_eq!(actual.is_some(), expected.is_some());
        assert_eq!(validation.is_some(), expected.is_some());
        if let (Some(record), Some(visit), Some(check)) = (expected, actual, validation) {
            assert_eq!(
                (visit.offset, visit.timestamp),
                (record.offset, record.timestamp)
            );
            assert_eq!(
                (check.offset, check.timestamp),
                (record.offset, record.timestamp)
            );
            assert!(check.key.is_none() && check.value.is_none());
            let key = visit.key.as_ref().map(|(k, n)| &k[..usize::from(*n)]);
            assert_eq!(key, record.key.as_deref());
            assert_eq!(visit.value, record.value);
        }
    }

    for value in [
        None,
        Some(&[][..]),
        Some(&[42; 57][..]),
        Some(&[42; 58][..]),
    ] {
        for (offset, timestamp) in [
            (63, -64),
            (-64, 63),
            (64, 0),
            (0, -65),
            (8191, 0),
            (8192, 0),
            (-8193, 0),
            (1_048_575, 0),
            (1_048_576, 0),
        ] {
            let mut encoded = BytesMut::new();
            let record = EncodeRecord {
                timestamp,
                key: None,
                value,
                headers: &[],
            };
            encode_record(&mut encoded, &record, offset, timestamp, &mut Vec::new()).unwrap();
            for end in 0..=encoded.len() {
                compare(&encoded[..end], 7, 10);
            }
        }
    }
    let one = [14, 0, 1, 2, 1, 2, 42, 0];
    compare(&one, i64::MAX, 0);
    compare(&one, 0, i64::MIN);
    for index in 0..one.len() {
        for byte in u8::MIN..=u8::MAX {
            let mut changed = one;
            changed[index] = byte;
            compare(&changed, 7, 10);
        }
    }
}
