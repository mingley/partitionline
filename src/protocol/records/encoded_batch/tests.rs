use super::super::encode::encode_record_batch;
use super::super::framing::split_record_batches_cooperative_with_budget;
use super::super::record::Record;
use super::super::slot_list::{BatchList, SlotList};
use super::super::tests::{put_last_offset_delta, restamp_crc};
use super::*;
use bytes::BytesMut;

async fn split(bytes: Bytes) -> BatchList {
    let mut metadata = DecodeMetadataBudget::for_wire_limit(DEFAULT_MAX_RECORD_BATCH_DECODE_BYTES);
    split_record_batches_cooperative_with_budget(bytes, &mut metadata)
        .await
        .unwrap()
}

#[tokio::test]
async fn encoded_batch_declared_count_matches_header() {
    let rec = Record {
        offset: 0,
        timestamp: 1,
        key: None,
        value: Some(Bytes::from_static(b"n")),
        headers: vec![],
    };
    let mut buf = BytesMut::new();
    encode_record_batch(
        &mut buf,
        &RecordBatch::from_records(vec![rec.clone(), rec.clone()]),
    )
    .unwrap();
    let batches = split(buf.freeze()).await;
    assert!(matches!(batches, BatchList::One(_)));
    assert_eq!(batches.len(), 1);
    assert_eq!(batches.first().map(EncodedBatch::declared_count), Some(2));
    assert_eq!(batches.first().map(EncodedBatch::reserve_hint), Some(2));
    assert!(matches!(split(Bytes::new()).await, BatchList::Empty));
    let mut two = BytesMut::new();
    encode_record_batch(&mut two, &RecordBatch::from_records(vec![rec.clone()])).unwrap();
    encode_record_batch(&mut two, &RecordBatch::from_records(vec![rec.clone()])).unwrap();
    let batches = split(two.freeze()).await;
    assert!(matches!(batches, BatchList::Many(_)));
    assert_eq!(batches.len(), 2);
    let BatchList::Many(many) = batches else {
        panic!("two batches");
    };
    assert_eq!(
        many.capacity(),
        Vec::<EncodedBatch>::with_capacity(2).capacity()
    );
    let mut five = BytesMut::new();
    for _ in 0..5 {
        encode_record_batch(&mut five, &RecordBatch::from_records(vec![rec.clone()])).unwrap();
    }
    let batches = split(five.freeze()).await;
    let BatchList::Many(many) = batches else {
        panic!("five batches");
    };
    assert_eq!(many.len(), 5);
    assert_eq!(
        many.capacity(),
        Vec::<EncodedBatch>::with_capacity(5).capacity()
    );
    let mut sized = SlotList::with_capacity(5);
    for value in 0..5 {
        sized.push(value);
    }
    let SlotList::Many(values) = sized else {
        panic!("five slots");
    };
    assert_eq!(values.len(), 5);
    assert_eq!(values.capacity(), Vec::<i32>::with_capacity(5).capacity());
    let mut slots = SlotList::with_capacity(1);
    assert!(slots.is_empty());
    slots.push(1);
    assert!(matches!(slots, SlotList::One(1)));
    slots.push(2);
    assert!(matches!(slots, SlotList::Many(_)));
    assert_eq!(&*slots, &[1, 2]);
}

#[test]
fn reserve_hint_ignores_a_count_larger_than_the_section() {
    let mut body = vec![0u8; 45];
    body.extend_from_slice(&i32::MAX.to_be_bytes());
    let batch = EncodedBatch {
        base_offset: 0,
        attributes: 0,
        body: Bytes::from(body),
    };
    assert_eq!(batch.declared_count(), usize::try_from(i32::MAX).unwrap());
    assert_eq!(batch.reserve_hint(), 0);
}

#[tokio::test]
async fn header_exclusive_end_keeps_a_compacted_batch_tail() {
    let mut encoded = BytesMut::new();
    encode_record_batch(
        &mut encoded,
        &RecordBatch::from_records(vec![
            Record {
                offset: 0,
                timestamp: 1,
                key: None,
                value: Some(Bytes::from_static(b"a")),
                headers: Vec::new(),
            },
            Record {
                offset: 0,
                timestamp: 2,
                key: None,
                value: Some(Bytes::from_static(b"b")),
                headers: Vec::new(),
            },
        ]),
    )
    .unwrap();
    put_last_offset_delta(&mut encoded, 10i32);
    restamp_crc(&mut encoded);
    let batches = split(Bytes::from(encoded)).await;
    let end = batches.first().and_then(EncodedBatch::header_exclusive_end);
    assert_eq!(end, Some(11));
}
