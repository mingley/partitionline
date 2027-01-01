use super::*;

#[test]
fn record_metadata_shares_the_produce_topic() {
    let rec = ProduceRecord::to("events");
    let md = record_metadata(&rec.topic, 1, 4, 2, &rec, -1, 5);
    assert!(Arc::ptr_eq(&md.topic, &rec.topic));
    assert_eq!(md.offset(), 6);
    assert_eq!(md.topic(), "events");
}

#[test]
fn record_metadata_getters_match_java() {
    let md = RecordMetadata {
        topic: "events".into(),
        partition: 2,
        offset: 9,
        timestamp: 1_700_000_000_000,
        serialized_key_size: 3,
        serialized_value_size: 5,
    };
    assert_eq!(md.topic(), "events");
    assert_eq!(md.partition(), 2);
    assert_eq!(md.offset(), 9);
    assert!(md.has_offset());
    assert_eq!(md.timestamp(), 1_700_000_000_000);
    assert!(md.has_timestamp());
    assert_eq!(md.serialized_key_size(), 3);
    assert_eq!(md.serialized_value_size(), 5);
    assert_eq!(
        md.topic_partition(),
        crate::TopicPartition::new("events", 2)
    );
    assert_eq!(md.to_string(), "events-2@9");
    assert_eq!(RecordMetadata::UNKNOWN_PARTITION, -1);
    assert_eq!(RecordMetadata::INVALID_OFFSET, -1);
    assert_eq!(
        RecordMetadata::INVALID_OFFSET,
        crate::protocol::api::ProducePartitionResponse::INVALID_OFFSET
    );
    let acks0 = RecordMetadata {
        topic: "events".into(),
        partition: 0,
        offset: RecordMetadata::INVALID_OFFSET,
        timestamp: RecordBatch::NO_TIMESTAMP,
        serialized_key_size: -1,
        serialized_value_size: -1,
    };
    assert!(!acks0.has_offset());
    assert!(!acks0.has_timestamp());
    assert_eq!(acks0.to_string(), "events-0@-1");
    assert_eq!(
        ProduceRecord::to("t").to_string(),
        "ProducerRecord(topic=t, partition=null, headers=RecordHeaders(headers = [], isReadOnly = false), key=null, value=null, timestamp=null)"
    );
}

#[test]
fn record_metadata_constructor_matches_java() {
    let tp = crate::TopicPartition::new("events", 2);
    let md = RecordMetadata::new(&tp, 10, 3, 1_700_000_000_000, 3, 5);
    assert_eq!(md.topic(), "events");
    assert_eq!(md.partition(), 2);
    assert_eq!(md.offset(), 13);
    assert!(md.has_offset());
    assert_eq!(md.timestamp(), 1_700_000_000_000);
    assert_eq!(md.serialized_key_size(), 3);
    assert_eq!(md.serialized_value_size(), 5);
    assert_eq!(md.to_string(), "events-2@13");

    let first = RecordMetadata::new(&tp, 10, 0, 1, -1, 4);
    assert_eq!(first.offset(), 10);
    assert_eq!(first.serialized_key_size(), -1);

    let unknown = RecordMetadata::new(
        &tp,
        RecordMetadata::INVALID_OFFSET,
        7,
        RecordBatch::NO_TIMESTAMP,
        -1,
        -1,
    );
    assert_eq!(unknown.offset(), RecordMetadata::INVALID_OFFSET);
    assert!(!unknown.has_offset());
    assert!(!unknown.has_timestamp());
    assert_eq!(unknown.to_string(), "events-2@-1");

    let subtracted = RecordMetadata::new(&tp, 10, -1, 0, 0, 0);
    assert_eq!(subtracted.offset(), 9);

    let zero_base = RecordMetadata::new(&tp, 0, 4, 0, 0, 0);
    assert_eq!(zero_base.offset(), 4);
}

#[test]
fn produce_record_constructor_checks_match_java() {
    let part = reject_java_producer_record(&ProduceRecord::to("t").partition(-1), false)
        .unwrap_err()
        .to_string();
    assert!(
        part.contains(
            "Invalid partition: -1. Partition number should always be non-negative or null."
        ),
        "{part}"
    );
    let ts = reject_java_producer_record(&ProduceRecord::to("t").timestamp(-1), false)
        .unwrap_err()
        .to_string();
    assert!(
        ts.contains("Invalid timestamp: -1. Timestamp should always be non-negative or null."),
        "{ts}"
    );
    reject_java_producer_record(&ProduceRecord::to("t").partition(0).timestamp(0), false).unwrap();
    reject_java_producer_record(&ProduceRecord::to("t"), false).unwrap();
    let empty = reject_java_producer_record(&ProduceRecord::to(""), false)
        .unwrap_err()
        .to_string();
    assert!(
        empty.contains("Topic name is invalid: the empty string is not allowed"),
        "{empty}"
    );
}
