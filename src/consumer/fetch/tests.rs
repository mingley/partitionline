use super::super::fetch_apply::{reserve_fetch_records, take_fetch_partition};
use super::super::reuse::{park_spare, take_spare};
use super::*;
use crate::protocol::fetch::fetch_metadata_budget;

#[test]
fn a_fetch_topic_reuses_its_leader_list() {
    let leaders = [2, 2, -1];
    assert!(fetch_response_is_leader(&leaders, true, true, 0, 2));
    assert!(fetch_response_is_leader(&leaders, true, true, 1, 2));
    assert!(!fetch_response_is_leader(&leaders, true, true, 1, 9));
    assert!(!fetch_response_is_leader(&leaders, true, true, 2, 2));
    assert!(!fetch_response_is_leader(&leaders, false, true, 0, 2));
    assert!(!fetch_response_is_leader(&leaders, true, false, 0, 2));
}
#[test]
fn a_repeated_fetch_partition_is_applied_once() {
    let topic_t = Arc::<str>::from("t");
    let topic_u = Arc::<str>::from("u");
    let mut seen = HashMap::new();
    assert!(take_fetch_partition(&mut seen, &topic_t, 0));
    assert!(!take_fetch_partition(&mut seen, &topic_t, 0));
    assert!(take_fetch_partition(&mut seen, &topic_t, 1));
    assert!(take_fetch_partition(&mut seen, &topic_u, 0));
    assert!(Arc::ptr_eq(
        seen.get_key_value("t").map(|(name, _)| name).unwrap(),
        &topic_t
    ));
}
#[tokio::test]
async fn a_fetch_plan_drops_empty_topics_and_keeps_filled_ones() {
    let mut plan: HashMap<i32, HashMap<std::sync::Arc<str>, Vec<FetchPartition>>> = HashMap::new();
    let mut topics = HashMap::new();
    let _stored = topics.insert(
        std::sync::Arc::<str>::from("orders"),
        vec![FetchPartition::partition_data(0, 4, -1, 1, Some(1), None)],
    );
    let _stored = topics.insert(std::sync::Arc::<str>::from("idle"), Vec::new());
    let _stored = plan.insert(1, topics);
    let _stored = plan.insert(2, HashMap::new());
    Consumer::prune_fetch_plan(&mut plan).await;
    assert!(!plan.contains_key(&2));
    let kept = plan.get(&1).and_then(|topics| topics.get("orders"));
    assert_eq!(kept.map(|parts| parts.len()), Some(1));
    assert_eq!(
        kept.and_then(|parts| parts.first())
            .map(|part| part.fetch_offset),
        Some(4)
    );
    assert!(plan
        .get(&1)
        .is_some_and(|topics| topics.get("idle").is_none()));
    Consumer::clear_fetch_plan(&mut plan);
    assert!(plan
        .get(&1)
        .is_some_and(|topics| topics.get("orders").is_some_and(|parts| parts.is_empty())));
}
#[tokio::test]
async fn an_unfinished_partition_stops_the_fetch_check() {
    let paused = PartitionMap::new();
    let mut completed = PartitionMap::new();
    let orders: std::sync::Arc<str> = std::sync::Arc::from("orders");
    let payments: std::sync::Arc<str> = std::sync::Arc::from("payments");
    let _stored = completed.insert_shared(&orders, 0, ());
    let assigned = vec![
        (std::sync::Arc::clone(&orders), 0, 1),
        (std::sync::Arc::clone(&payments), 1, 2),
    ];
    assert!(
        !Consumer::assigned_fetches_finished(&assigned, &paused, &completed),
        "payments is still fetching"
    );
    let _stored = completed.insert_shared(&payments, 1, ());
    assert!(Consumer::assigned_fetches_finished(
        &assigned, &paused, &completed
    ));
    let assigned = vec![(std::sync::Arc::clone(&payments), 1, 2)];
    let mut paused = PartitionMap::new();
    let _stored = paused.insert_shared(&payments, 1, ());
    assert!(Consumer::assigned_fetches_finished(
        &assigned,
        &paused,
        &PartitionMap::new()
    ));
}
#[test]
fn fetch_future_can_move_between_runtime_threads() {
    fn assert_send<T: Send>(_: T) {}
    fn check(consumer: &mut Consumer) {
        assert_send(consumer.fetch());
    }
    let _ = check as fn(&mut Consumer);
}
#[test]
fn a_multi_leader_fetch_does_not_wait_past_the_deadline() {
    let window = Duration::from_millis(10);
    assert_eq!(
        multi_leader_grace(Duration::ZERO, Duration::from_secs(1)),
        window
    );
    assert_eq!(
        multi_leader_grace(Duration::from_millis(4), Duration::from_millis(20)),
        Duration::from_millis(6)
    );
    assert_eq!(
        multi_leader_grace(Duration::from_millis(4), Duration::from_millis(3)),
        Duration::from_millis(3)
    );
    assert_eq!(
        multi_leader_grace(window, Duration::from_secs(1)),
        Duration::ZERO
    );
    assert_eq!(
        multi_leader_grace(Duration::ZERO, Duration::ZERO),
        Duration::ZERO
    );
}
#[test]
fn a_fetch_reply_list_keeps_its_capacity() {
    let mut spare = Vec::new();
    let mut taken = take_spare(&mut spare, 1);
    taken.push(FetchReply {
        node: 1,
        version: 4,
        received_at: Instant::now(),
        body: Ok(Bytes::new()),
        early: false,
    });
    let capacity = taken.capacity();
    assert!(capacity > 0);
    park_spare(&mut spare, taken);
    assert!(spare.capacity() >= capacity);
    let again = take_spare(&mut spare, 1);
    assert!(again.capacity() >= capacity);
    assert!(again.is_empty());
    assert!(spare.is_empty());
}
#[test]
fn an_empty_fetch_does_not_allocate_a_record_buffer() {
    let mut out = Vec::new();
    let mut metadata = fetch_metadata_budget();
    reserve_fetch_records(&mut out, 0, false, 4, &mut metadata).unwrap();
    assert_eq!(out.capacity(), 0);
    assert!(out.is_empty());
    reserve_fetch_records(&mut out, 3, true, 4, &mut metadata).unwrap();
    assert!(out.capacity() >= 3);
    let mut compressed = Vec::new();
    reserve_fetch_records(&mut compressed, 0, true, 4, &mut metadata).unwrap();
    assert!(compressed.capacity() >= 4);
    assert!(compressed.is_empty());
}
#[test]
fn a_fetch_completion_map_keeps_its_buckets() {
    let mut slot = PartitionMap::new();
    let _ = slot.insert("orders", 0, ());
    let _ = slot.insert("payments", 1, ());
    let capacity = slot.topics.capacity();
    let mut completed = std::mem::replace(&mut slot, PartitionMap::new());
    completed.clear();
    assert!(completed.is_empty());
    assert!(completed.topics.capacity() >= capacity);
    let _ = completed.insert("orders", 0, ());
    let _ = completed.insert("payments", 3, ());
    assert!(completed.topics.capacity() >= capacity);
    slot = completed;
    assert!(slot.topics.capacity() >= capacity);
}
