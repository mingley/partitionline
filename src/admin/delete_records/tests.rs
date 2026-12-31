use super::*;

#[test]
fn records_to_delete_before_offset_converts_to_i64() {
    assert_eq!(i64::from(RecordsToDelete::before_offset(42)), 42);
    assert_eq!(RecordsToDelete::before_offset(7).offset(), 7);
    assert_eq!(
        RecordsToDelete::before_offset(42).to_string(),
        "(beforeOffset = 42)"
    );
    assert_eq!(
        RecordsToDelete::before_offset(
            crate::protocol::admin::DeleteRecordsRequest::HIGH_WATERMARK
        )
        .offset(),
        crate::protocol::admin::DeleteRecordsRequest::HIGH_WATERMARK
    );
}

#[test]
fn deleted_records_matches_java() {
    assert_eq!(DeletedRecords::INVALID_LOW_WATERMARK, -1);
    let ok = DeletedRecords::new(42);
    assert_eq!(ok.low_watermark(), 42);
    assert_eq!(ok.error_code(), 0);
    let with_err = DeletedRecords::with_error_code(7, 6);
    assert_eq!(with_err.low_watermark(), 7);
    assert_eq!(with_err.error_code(), 6);
    let pair: (i64, i16) = with_err.into();
    assert_eq!(pair, (7, 6));
    assert_eq!(DeletedRecords::from((9, 0)).low_watermark(), 9);
    assert_eq!(
        DeletedRecords::with_error_code(DeletedRecords::INVALID_LOW_WATERMARK, 6).low_watermark(),
        DeletedRecords::INVALID_LOW_WATERMARK
    );
}

#[tokio::test(flavor = "current_thread")]
async fn delete_records_topics_keeps_duplicate_partitions() {
    let records = [
        (crate::TopicPartition::new("t", 0), 10),
        (crate::TopicPartition::new("t", 0), 20),
        (crate::TopicPartition::new("t", 1), 30),
    ];
    let topics = delete_records_topics(&records, &[0, 1, 2]);
    assert_eq!(topics.len(), 1);
    assert_eq!(topics[0].topic, "t");
    assert_eq!(topics[0].partitions.len(), 3);
    assert_eq!(topics[0].partitions[0].offset, 10);
    assert_eq!(topics[0].partitions[1].offset, 20);
    assert_eq!(topics[0].partitions[2].partition, 1);
}
