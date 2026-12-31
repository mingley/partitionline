use super::*;

use crate::consumer::tests::rec;

#[test]
fn topic_name_inlines_short_names_and_heaps_long_ones() {
    let short = TopicName::from("nb-fetch");
    assert_eq!(short.as_str(), "nb-fetch");
    assert!(matches!(short, TopicName::Inline(_, _)));
    let cloned = short.clone();
    assert_eq!(cloned, short);
    assert_eq!(cloned, "nb-fetch");
    assert_eq!(String::from("nb-fetch"), cloned);
    let long = "topic-name-longer-than-twenty-three";
    let heaped = TopicName::from(long);
    let cloned = heaped.clone();
    assert!(matches!(
        (&heaped, &cloned),
        (TopicName::Heap(left), TopicName::Heap(right)) if Arc::ptr_eq(left, right)
    ));
    assert_eq!(heaped.as_str(), long);
    assert_eq!(String::from(heaped.as_str()), long);
    assert_eq!(TopicPartition::new(&short, 0).topic, "nb-fetch");
    assert_eq!(TopicPartition::new(&heaped, 1).topic, long);
}
#[test]
fn record_bytes_convert_to_producer_bytes() {
    let short = RecordBytes::from(&b"key"[..]);
    assert_eq!(Bytes::from(short), &b"key"[..]);

    let long = Bytes::from(vec![42; RECORD_BYTES_INLINE + 1]);
    let original = long.as_ptr();
    let converted = Bytes::from(RecordBytes::from(long));
    assert_eq!(converted.as_ptr(), original);
    assert_eq!(converted, vec![42; RECORD_BYTES_INLINE + 1]);
}
#[test]
fn consumer_records_partitions_and_filters() {
    let mut last_a0 = rec("a", 0, 3);
    last_a0.leader_epoch = Some(7);
    let recs = ConsumerRecords::from(vec![
        rec("a", 0, 1),
        rec("a", 1, 2),
        last_a0,
        rec("b", 0, 4),
    ]);
    assert_eq!(recs.count(), 4);
    assert_eq!(recs.len(), 4);
    assert!(!recs.is_empty());
    assert!(ConsumerRecords::empty().is_empty());
    assert_eq!(ConsumerRecords::empty().count(), 0);
    assert_eq!(
        recs.partitions(),
        vec![
            TopicPartition::new("a", 0),
            TopicPartition::new("a", 1),
            TopicPartition::new("b", 0),
        ]
    );
    let a0: Vec<_> = recs.records(("a", 0)).map(|r| r.offset).collect();
    assert_eq!(a0, vec![1, 3]);
    assert_eq!(recs.records_for_topic("a").count(), 3);
    assert_eq!(recs.records_for_topic("missing").count(), 0);
    let via_ref: Vec<_> = (&recs).into_iter().map(|r| r.offset).collect();
    assert_eq!(via_ref, vec![1, 2, 3, 4]);
    assert_eq!(
        recs.next_offsets(),
        vec![
            (
                TopicPartition::new("a", 0),
                OffsetAndMetadata::new(4).with_leader_epoch(7)
            ),
            (TopicPartition::new("a", 1), OffsetAndMetadata::new(3),),
            (TopicPartition::new("b", 0), OffsetAndMetadata::new(5),),
        ]
    );
    let mut later = rec("a", 0, 8);
    later.leader_epoch = Some(9);
    let one = ConsumerRecords::from(vec![rec("a", 0, 1), rec("a", 0, 2)]);
    assert_eq!(one.partitions(), vec![TopicPartition::new("a", 0)]);
    assert_eq!(
        one.next_offsets(),
        vec![(TopicPartition::new("a", 0), OffsetAndMetadata::new(3))]
    );
    let at_end = ConsumerRecords::from(vec![rec("a", 0, i64::MAX)]);
    assert_eq!(at_end.partitions(), vec![TopicPartition::new("a", 0)]);
    assert!(at_end.next_offsets().is_empty());
    let interleaved = ConsumerRecords::from(vec![rec("a", 0, 1), rec("b", 0, 4), later]);
    assert_eq!(
        interleaved.partitions(),
        vec![TopicPartition::new("a", 0), TopicPartition::new("b", 0)]
    );
    assert_eq!(
        interleaved.next_offsets(),
        vec![
            (
                TopicPartition::new("a", 0),
                OffsetAndMetadata::new(9).with_leader_epoch(9)
            ),
            (TopicPartition::new("b", 0), OffsetAndMetadata::new(5)),
        ]
    );
}
#[test]
fn a_record_at_i64_max_has_no_next_offset() {
    assert_eq!(exclusive_fetch_offset(10), Some(11));
    assert_eq!(exclusive_fetch_offset(i64::MAX), None);
    let recs = ConsumerRecords::from(vec![rec("a", 0, i64::MAX), rec("b", 0, 4)]);
    assert_eq!(
        recs.next_offsets(),
        vec![(TopicPartition::new("b", 0), OffsetAndMetadata::new(5))]
    );
}
