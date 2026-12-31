use super::super::partition_map::PartitionMap;
use super::super::pending::PendingRecords;
use super::super::record::RecordBytes;
use super::*;
use crate::consumer::tests::fetched_at;
use crate::protocol::records::Header;

#[tokio::test]
async fn capped_drain_counts_payload_by_topic_and_releases_header_bytes() {
    let record = |topic, offset| {
        let mut rec = fetched_at(topic, 0, offset);
        rec.key = Some(RecordBytes::from(&b"k"[..]));
        rec.value = Some(Bytes::from_static(b"ab"));
        rec.headers.push(Header::new("h", "xyz"));
        rec
    };
    let records = vec![
        record("a", 0),
        record("b", 0),
        record("a", 1),
        record("a", 2),
    ];
    let mut pending = PendingRecords::new();
    let _spare = pending.extend_reusing(records);
    let mut bytes = 28;
    let mut totals = FetchTotals::from([(Arc::from("a"), (99, 999))]);
    let mut paused = PartitionMap::new();
    let _ = paused.insert("b", 0, ());
    let first = pending.drain(&paused, 2, &mut bytes, &mut totals).await;
    assert_eq!(first.iter().map(|r| r.offset).collect::<Vec<_>>(), [0, 1]);
    assert_eq!(bytes, 14);
    assert_eq!(totals.get("a"), Some(&(2, 6)));
    assert!(!totals.contains_key("b"));

    paused.clear();
    let last = pending.drain(&paused, 2, &mut bytes, &mut totals).await;
    assert_eq!(
        last.iter()
            .map(|r| (r.topic.as_str(), r.offset))
            .collect::<Vec<_>>(),
        [("b", 0), ("a", 2)]
    );
    assert_eq!(bytes, 0);
    assert_eq!(totals.get("a"), Some(&(1, 3)));
    assert_eq!(totals.get("b"), Some(&(1, 3)));
}
#[tokio::test]
async fn fetch_totals_keep_their_buckets() {
    // A fresh map with just the live keys would lose this reserved capacity.
    let mut totals = HashMap::with_capacity(64);
    let _ = totals.insert(Arc::from("idle"), (0, 0));
    let orders: Arc<str> = Arc::from("orders");
    let payments: Arc<str> = Arc::from("payments");
    let _ = totals.insert(Arc::clone(&orders), (2, 8));
    let _ = totals.insert(Arc::clone(&payments), (1, 4));
    let capacity = totals.capacity();
    let orders_key = totals
        .get_key_value(orders.as_ref())
        .map(|(key, _)| Arc::clone(key));
    let mut metrics = HashMap::new();
    let bytes = note_returned_totals(&mut totals, &mut metrics, 3, Duration::from_millis(1));
    assert_eq!(bytes, Some(12));
    assert!(!totals.contains_key("idle"));
    assert!(!metrics.contains_key("idle"));
    assert!(totals.capacity() >= capacity);
    assert_eq!(totals.get(orders.as_ref()), Some(&(0, 0)));
    assert_eq!(totals.get(payments.as_ref()), Some(&(0, 0)));
    assert!(orders_key.is_some_and(|key| totals
        .get_key_value(orders.as_ref())
        .is_some_and(|(kept, _)| Arc::ptr_eq(&key, kept))));
    assert_eq!(
        metrics
            .get(orders.as_ref())
            .map(|tracker| tracker.snapshot(String::new()).records_fetched),
        Some(2)
    );
    let kept = totals.capacity();
    let bytes = note_returned_totals(&mut totals, &mut metrics, 0, Duration::from_millis(1));
    assert_eq!(bytes, Some(0));
    assert_eq!(totals.get(orders.as_ref()), Some(&(0, 0)));
    assert_eq!(totals.get(payments.as_ref()), Some(&(0, 0)));
    assert!(totals.capacity() >= kept);
    let bytes = note_returned_totals(&mut totals, &mut metrics, 1, Duration::from_millis(1));
    assert_eq!(bytes, None);
    assert_eq!(totals.get(orders.as_ref()), Some(&(0, 0)));
    assert!(totals.capacity() >= kept);
}
