use super::*;

use crate::share::tests::rec;

#[test]
fn share_records_partitions_and_filters() {
    let mut last_p0 = rec(0, 3);
    last_p0.leader_epoch = Some(7);
    let recs = ShareRecords::from(vec![rec(0, 1), rec(1, 2), last_p0]);
    assert_eq!(recs.count(), 3);
    assert_eq!(recs.len(), 3);
    assert!(!recs.is_empty());
    assert!(ShareRecords::empty().is_empty());
    assert!(ShareRecords::empty().next_offsets().is_empty());
    let at_end = ShareRecords::from(vec![rec(0, i64::MAX), rec(1, 4)]);
    assert_eq!(
        at_end.next_offsets(),
        vec![(
            crate::TopicPartition::new("t", 1),
            crate::OffsetAndMetadata::new(5)
        )]
    );
    assert_eq!(recs.records_for_topic("t").count(), 3);
    assert_eq!(recs.records_for_topic("missing").count(), 0);
    assert_eq!(
        recs.partitions(),
        vec![
            crate::TopicPartition::new("t", 0),
            crate::TopicPartition::new("t", 1),
        ]
    );
    let p0: Vec<_> = recs
        .records(crate::TopicPartition::new("t", 0))
        .map(|r| r.offset())
        .collect();
    assert_eq!(p0, vec![1, 3]);
    assert_eq!(
        recs.next_offsets(),
        vec![
            (
                crate::TopicPartition::new("t", 0),
                crate::OffsetAndMetadata::new(4).with_leader_epoch(7)
            ),
            (
                crate::TopicPartition::new("t", 1),
                crate::OffsetAndMetadata::new(3),
            ),
        ]
    );
    let via_ref: Vec<_> = (&recs).into_iter().map(|r| r.offset()).collect();
    assert_eq!(via_ref, vec![1, 2, 3]);
    let first = &recs[0];
    assert_eq!(first.topic(), "t");
    assert_eq!(first.partition(), 0);
    assert_eq!(first.offset(), 1);
    assert_eq!(first.timestamp(), 0);
    assert_eq!(first.timestamp_type(), TimestampType::CreateTime);
    assert!(first.key().is_none());
    assert!(first.value().is_none());
    assert!(first.headers().is_empty());
    assert!(first.last_header("k").is_none());
    assert_eq!(first.delivery_count(), 1);
    assert!(first.leader_epoch().is_none());
    assert_eq!(first.serialized_key_size(), ShareRecord::NULL_SIZE);
    assert_eq!(first.serialized_value_size(), ShareRecord::NULL_SIZE);
    assert_eq!(ShareRecord::NO_TIMESTAMP, crate::RecordBatch::NO_TIMESTAMP);
    assert_eq!(ShareRecord::NULL_SIZE, -1);
    assert_eq!(
        first.to_string(),
        "ConsumerRecord(topic = t, partition = 0, leaderEpoch = null, offset = 1, CreateTime = 0, deliveryCount = 1, serialized key size = -1, serialized value size = -1, headers = RecordHeaders(headers = [], isReadOnly = true), key = null, value = null)"
    );
}
