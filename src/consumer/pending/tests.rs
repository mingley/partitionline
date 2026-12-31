use super::super::record::{next_offsets_from, partitions_from};
use super::super::topic_partition::TopicPartition;
use super::*;
use crate::consumer::tests::{fetched_at, many_fetched};

#[tokio::test]
async fn a_capped_drain_returns_the_ready_prefix_without_walking_later_runs() {
    let mut records = many_fetched(4096);
    for record in &mut records {
        record.partition = i32::from(record.offset % 2 != 0);
    }
    let mut pending = PendingRecords::new();
    let _spare = pending.extend_reusing(records);
    let mut bytes = 4096;
    let mut totals = FetchTotals::new();
    let paused = PartitionMap::new();
    let first = tokio::select! {
        biased;
        records = pending.drain(&paused, 1, &mut bytes, &mut totals) => records,
        () = std::future::ready(()) => panic!("a one-record poll scanned the queued suffix"),
    };
    assert_eq!(first.len(), 1);
    assert_eq!(first[0].offset, 0);
    assert_eq!(bytes, 4095);
    assert_eq!(totals.get("orders"), Some(&(1, 1)));
    assert_eq!(pending.order.len(), 4095);
}
#[test]
fn pending_prepend_keeps_returned_records_ahead_of_the_buffer() {
    let mut pending = PendingRecords::new();
    pending.extend(vec![fetched_at("t", 0, 1), fetched_at("t", 1, 4)]);
    pending.prepend_now(vec![fetched_at("t", 0, 0), fetched_at("t", 1, 3)]);
    let mut bytes = 0usize;
    let drained = pending.drain_now(&PartitionMap::new(), 10, &mut bytes);
    assert_eq!(
        drained
            .iter()
            .map(|record| (record.partition, record.offset))
            .collect::<Vec<_>>(),
        vec![(0, 0), (1, 3), (0, 1), (1, 4)]
    );
    assert!(drained.capacity() >= 4);
    let mut pending = PendingRecords::new();
    pending.extend(vec![
        fetched_at("t", 0, 1),
        fetched_at("t", 0, 2),
        fetched_at("t", 0, 3),
    ]);
    let mut bytes = 0usize;
    let limited = pending.drain_now(&PartitionMap::new(), 2, &mut bytes);
    assert_eq!(limited.len(), 2);
    assert!(limited.capacity() >= 2);
}
#[test]
fn a_drained_fetch_keeps_the_partition_queue() {
    let mut pending = PendingRecords::new();
    pending.extend(vec![fetched_at("orders", 0, 1), fetched_at("orders", 0, 2)]);
    let capacity = pending
        .partitions
        .get("orders", 0)
        .map(|queue| queue.capacity())
        .expect("queue");
    let mut bytes = 0usize;
    let drained = pending.drain_now(&PartitionMap::new(), 10, &mut bytes);
    assert_eq!(drained.len(), 2);
    assert!(pending.is_empty());
    let kept = pending.partitions.get("orders", 0).expect("queue");
    assert!(kept.is_empty());
    assert!(kept.capacity() >= capacity);
    pending.extend(vec![fetched_at("orders", 0, 3)]);
    let again = pending.partitions.get("orders", 0).expect("queue");
    assert_eq!(again.len(), 1);
    assert!(again.capacity() >= capacity);
    assert_eq!(again.front().map(|record| record.offset), Some(3));
    let mut bytes = 0usize;
    let next = pending.drain_now(&PartitionMap::new(), 10, &mut bytes);
    assert_eq!(next.len(), 1);
    assert_eq!(next.first().map(|record| record.offset), Some(3));
    assert!(pending.is_empty());
    assert!(pending.partitions.get("orders", 0).is_some());
}
#[test]
fn a_fetch_sizes_each_partition_queue_once() {
    let mut pending = PendingRecords::new();
    pending.extend(vec![
        fetched_at("orders", 0, 1),
        fetched_at("orders", 0, 2),
        fetched_at("orders", 0, 3),
        fetched_at("orders", 0, 4),
        fetched_at("payments", 1, 8),
        fetched_at("payments", 1, 9),
    ]);
    let orders = pending
        .partitions
        .get("orders", 0)
        .map(|queue| queue.capacity())
        .expect("orders");
    let payments = pending
        .partitions
        .get("payments", 1)
        .map(|queue| queue.capacity())
        .expect("payments");
    assert!(orders >= 4);
    assert!(payments >= 2);
    let order_capacity = pending.order.capacity();
    assert!(order_capacity >= 2);
    assert_eq!(
        pending.partitions.get("orders", 0).map(|queue| queue.len()),
        Some(4)
    );
    let mut bytes = 0usize;
    let _drained = pending.drain_now(&PartitionMap::new(), 10, &mut bytes);
    pending.extend(vec![
        fetched_at("orders", 0, 5),
        fetched_at("orders", 0, 6),
        fetched_at("orders", 0, 7),
        fetched_at("orders", 0, 8),
        fetched_at("payments", 1, 10),
        fetched_at("payments", 1, 11),
    ]);
    assert_eq!(
        pending
            .partitions
            .get("orders", 0)
            .map(|queue| queue.capacity()),
        Some(orders)
    );
    assert_eq!(
        pending
            .partitions
            .get("payments", 1)
            .map(|queue| queue.capacity()),
        Some(payments)
    );
    assert_eq!(pending.order.capacity(), order_capacity);
}
#[test]
fn single_partition_fetch_adopts_and_recycles_the_record_allocation() {
    let mut pending = PendingRecords::new();
    let mut records = vec![fetched_at("t", 0, 0), fetched_at("t", 0, 1)];
    let original = records.as_ptr();
    assert!(pending.adopt_single_partition(&mut records));
    assert!(records.is_empty());
    let queue = pending.partitions.get("t", 0).expect("staged queue");
    assert_eq!(queue.as_slices().0.as_ptr(), original);

    let mut next = vec![fetched_at("t", 0, 2)];
    assert!(!pending.adopt_single_partition(&mut next));
    assert_eq!(next.len(), 1);
    let mut bytes = 0;
    let first = pending.drain_now(&PartitionMap::new(), 2, &mut bytes);
    assert_eq!(
        first.iter().map(|rec| rec.offset).collect::<Vec<_>>(),
        [0, 1]
    );
    assert!(pending.adopt_single_partition(&mut next));
    assert!(next.is_empty());
    assert_eq!(next.as_ptr(), original);
    let last = pending.drain_now(&PartitionMap::new(), 1, &mut bytes);
    assert_eq!(last[0].offset, 2);
}
#[test]
fn a_capped_fetch_returns_its_record_buffer() {
    let mut pending = PendingRecords::new();
    let mut records = Vec::with_capacity(4);
    records.push(fetched_at("orders", 0, 1));
    records.push(fetched_at("orders", 0, 2));
    let capacity = records.capacity();
    let emptied = pending.extend_reusing(records);
    assert!(emptied.is_empty());
    assert!(emptied.capacity() >= capacity);
    let mut bytes = 0usize;
    let drained = pending.drain_now(&PartitionMap::new(), 1, &mut bytes);
    assert_eq!(drained.len(), 1);
    assert_eq!(drained.first().map(|record| record.offset), Some(1));
    assert_eq!(
        pending
            .partitions
            .get("orders", 0)
            .map(|queue| queue.front().map(|record| record.offset)),
        Some(Some(2))
    );
}
#[test]
fn a_later_run_keeps_the_newest_offset() {
    let orders = TopicName::from("orders");
    let payments = TopicName::from("payments");
    let records = [
        (orders.clone(), 0, 1i64),
        (payments.clone(), 1, 4),
        (orders, 0, 9),
    ];
    let listed = next_offsets_from(
        &records,
        |record| &record.0,
        |record| record.1,
        |record| record.2,
        |_| Some(7),
    );
    assert_eq!(listed.len(), 2);
    let (first_tp, first_offset) = listed.first().expect("orders");
    assert_eq!(first_tp.topic(), "orders");
    assert_eq!(first_tp.partition(), 0);
    assert_eq!(first_offset.offset(), 10);
    assert_eq!(first_offset.leader_epoch(), Some(7));
    let (second_tp, second_offset) = listed.get(1).expect("payments");
    assert_eq!(second_tp.topic(), "payments");
    assert_eq!(second_tp.partition(), 1);
    assert_eq!(second_offset.offset(), 5);
}
#[test]
fn a_repeated_partition_is_listed_once() {
    let topic = TopicName::from("orders");
    let records = [(topic.clone(), 1), (topic.clone(), 0), (topic, 1)];
    let listed = partitions_from(&records, |record| &record.0, |record| record.1);
    assert_eq!(listed.len(), 2);
    assert_eq!(listed.first().map(TopicPartition::partition), Some(1));
    assert_eq!(listed.get(1).map(TopicPartition::partition), Some(0));
}
#[tokio::test]
async fn truncation_drops_records_at_the_new_cursor() {
    let mut records = vec![
        fetched_at("t", 0, 1),
        fetched_at("t", 0, 4),
        fetched_at("u", 0, 4),
    ];
    let dropped = records.get(1).map(record_bytes);
    let removed = drop_records_at_cursors(&mut records, &[("t", 0, 4)]);
    assert_eq!(Some(removed), dropped);
    let kept: Vec<_> = records
        .iter()
        .map(|record| (record.topic.as_str(), record.offset))
        .collect();
    assert_eq!(kept, vec![("t", 1), ("u", 4)]);
}
