use super::*;

#[test]
fn group_join_futures_can_move_between_runtime_threads() {
    fn assert_send_sync<T: Send + Sync>() {}
    fn assert_send<T: Send>(_: T) {}
    assert_send_sync::<ConsumerGroup>();
    let config = ConsumerConfig::bootstrap(["127.0.0.1:9092"]);
    let classic = ConsumerGroup::join(config.clone(), "group", "topic");
    let sticky = ConsumerGroup::join_sticky(config.clone(), "group", "topic");
    let consumer = ConsumerGroup::join_consumer(config, "group", "topic");
    assert!(std::mem::size_of_val(&classic) < 8 * 1024);
    assert!(std::mem::size_of_val(&sticky) < 8 * 1024);
    assert!(std::mem::size_of_val(&consumer) < 8 * 1024);
    assert_send(classic);
    assert_send(sticky);
    assert_send(consumer);
}
pub(super) fn fetched_orders(count: i32) -> crate::protocol::group::FetchedOffsetTopic {
    use crate::protocol::group::{FetchedOffset, FetchedOffsetTopic};
    FetchedOffsetTopic {
        topic: "orders".into(),
        partitions: (0..count)
            .map(|index| FetchedOffset {
                partition: index,
                offset: i64::from(index),
                leader_epoch: -1,
                metadata: String::new(),
                error_code: 0,
            })
            .collect(),
    }
}
