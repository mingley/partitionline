use super::*;

#[test]
fn shared_topic_inserts_keep_the_callers_allocation() {
    let long: Arc<str> = Arc::from("topic-name-longer-than-twenty-three");
    let stored = Arc::as_ptr(&long);
    let mut completed = PartitionMap::new();
    let _ = completed.insert_shared(&long, 0, ());
    let _ = completed.insert_shared(&long, 1, ());
    let mut preferred = PartitionMap::new();
    let _ = preferred.insert_shared(&long, 2, 7i32);
    assert_eq!(heap_topic_ptr(&completed), stored);
    assert_eq!(heap_topic_ptr(&preferred), stored);
    assert!(completed.contains(long.as_ref(), 0));
    assert!(completed.contains(long.as_ref(), 1));
    assert_eq!(preferred.get(long.as_ref(), 2).copied(), Some(7));
    let short: Arc<str> = Arc::from("orders");
    let _ = completed.insert_shared(&short, 0, ());
    let inline = completed
        .topics
        .keys()
        .find(|topic| topic.as_str() == "orders");
    assert!(matches!(inline, Some(TopicName::Inline(_, _))));
}
fn heap_topic_ptr<V>(map: &PartitionMap<V>) -> *const str {
    let topic = map
        .topics
        .keys()
        .find(|topic| topic.as_str().len() > 23)
        .expect("long topic");
    let TopicName::Heap(shared) = topic else {
        panic!("long topic was copied");
    };
    Arc::as_ptr(shared)
}
