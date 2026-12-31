use super::*;
use crate::protocol::records::TimestampType;

pub(super) async fn share_group_for_dial_test() -> (ShareGroup, tokio::net::TcpListener) {
    let parked = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = parked.local_addr().unwrap().to_string();
    let consumer = BrokerConn::connect(&addr, "share-consumer", Duration::from_secs(1))
        .await
        .unwrap();
    let coord = BrokerConn::connect(&addr, "share-coordinator", Duration::from_secs(1))
        .await
        .unwrap();
    let leader = BrokerConn::connect(&addr, "share-leader", Duration::from_secs(1))
        .await
        .unwrap();
    let group = ShareGroup::test_holding(
        Consumer::test_holding(ConsumerConfig::default(), consumer),
        coord,
        leader,
    );
    (group, parked)
}
pub(super) fn rec(partition: i32, offset: i64) -> ShareRecord {
    ShareRecord {
        topic: "t".into(),
        partition,
        offset,
        timestamp: 0,
        timestamp_type: TimestampType::CreateTime,
        key: None,
        value: None,
        headers: Vec::new(),
        delivery_count: 1,
        leader_epoch: None,
    }
}
