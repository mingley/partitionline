use super::record::TopicName;
use super::*;
use crate::protocol::records::TimestampType;
use bytes::Bytes;

pub(super) fn many_fetched(count: i64) -> Vec<FetchedRecord> {
    let topic = TopicName::from("orders");
    let value = Bytes::from_static(b"x");
    let mut records = Vec::with_capacity(usize::try_from(count).unwrap_or(0));
    for offset in 0..count {
        records.push(FetchedRecord {
            topic: topic.clone(),
            partition: 0,
            offset,
            timestamp: 1,
            timestamp_type: TimestampType::CreateTime,
            key: None,
            value: Some(value.clone()),
            headers: Vec::new(),
            leader_epoch: Some(4),
        });
    }
    records
}
pub(super) fn fetched_at(topic: &str, partition: i32, offset: i64) -> FetchedRecord {
    FetchedRecord {
        topic: TopicName::from(topic),
        partition,
        offset,
        timestamp: 0,
        timestamp_type: TimestampType::CreateTime,
        key: None,
        value: None,
        headers: Vec::new(),
        leader_epoch: None,
    }
}
pub(super) fn rec(topic: &str, partition: i32, offset: i64) -> FetchedRecord {
    FetchedRecord {
        topic: topic.into(),
        partition,
        offset,
        timestamp: 0,
        timestamp_type: TimestampType::CreateTime,
        key: None,
        value: None,
        headers: Vec::new(),
        leader_epoch: None,
    }
}
