use super::super::fetch::shared_text;
use super::super::topics::share_topic_by_id;
use super::*;

#[test]
fn an_unchanged_share_identity_keeps_its_allocation() {
    let mut cached = Arc::<str>::from("member");
    let first = shared_text(&mut cached, "member");
    let second = shared_text(&mut cached, "member");
    assert!(Arc::ptr_eq(&first, &second));
    let rotated = shared_text(&mut cached, "rotated");
    assert!(!Arc::ptr_eq(&first, &rotated));
    assert_eq!(rotated.as_ref(), "rotated");
    assert!(Arc::ptr_eq(&rotated, &cached));
}
#[test]
fn a_share_ack_name_keeps_the_assignment_topic() {
    let topic: Arc<str> = Arc::from("topic-name-longer-than-twenty-three");
    let stored = Arc::as_ptr(&topic);
    let id = [4u8; 16];
    let mut ids = HashMap::new();
    let _ = ids.insert(Arc::clone(&topic), id);
    let name = share_topic_by_id(&ids, id)
        .map(Arc::clone)
        .expect("known id");
    assert!(std::ptr::addr_eq(Arc::as_ptr(&name), stored));
}
#[test]
fn a_share_assignment_keeps_the_cached_topic_name() {
    let orders: Arc<str> = Arc::from("topic-name-longer-than-twenty-three");
    let stored = Arc::as_ptr(&orders);
    let id = [1u8; 16];
    let mut id_to_name = HashMap::new();
    let _ = id_to_name.insert(id, Arc::clone(&orders));
    let name_to_id = HashMap::<Arc<str>, [u8; 16]>::new();
    let update = next_share_assignment(
        &[
            ShareTopicPartitions {
                topic_id: id,
                partitions: vec![0, 1],
            },
            ShareTopicPartitions {
                topic_id: id,
                partitions: vec![2],
            },
        ],
        &id_to_name,
        &name_to_id,
        &[],
    )
    .expect("cached name");
    assert_eq!(
        update
            .topic_ids
            .get_key_value(orders.as_ref())
            .map(|(name, _)| Arc::as_ptr(name)),
        Some(stored)
    );
    assert!(update
        .assigned
        .iter()
        .all(|(topic, _)| std::ptr::addr_eq(Arc::as_ptr(topic), stored)));
    assert_eq!(update.assigned.len(), 3);
}
#[test]
fn an_unresolved_share_assignment_keeps_the_previous_one() {
    let orders = [1u8; 16];
    let unknown = [9u8; 16];
    let mut id_to_name = HashMap::new();
    let _ = id_to_name.insert(orders, "orders".to_owned());
    let mut name_to_id = HashMap::new();
    let _ = name_to_id.insert("orders".to_owned(), orders);
    let subscribed = vec!["orders".to_owned(), "payments".to_owned()];
    assert!(next_share_assignment(
        &[ShareTopicPartitions {
            topic_id: unknown,
            partitions: vec![0, 1],
        }],
        &id_to_name,
        &name_to_id,
        &subscribed,
    )
    .is_none());
    assert!(next_share_assignment(
        &[ShareTopicPartitions {
            topic_id: [0u8; 16],
            partitions: vec![0],
        }],
        &id_to_name,
        &name_to_id,
        &subscribed,
    )
    .is_none());
    let resolved = next_share_assignment(
        &[
            ShareTopicPartitions {
                topic_id: orders,
                partitions: vec![1, -1, 1, 0],
            },
            ShareTopicPartitions {
                topic_id: orders,
                partitions: vec![0, 3],
            },
            ShareTopicPartitions {
                topic_id: unknown,
                partitions: vec![3],
            },
        ],
        &id_to_name,
        &name_to_id,
        &subscribed,
    )
    .expect("known topic replaces the assignment");
    let shared = resolved
        .topic_ids
        .get_key_value("orders")
        .map(|(name, _)| Arc::as_ptr(name));
    assert_eq!(
        resolved
            .assigned
            .iter()
            .map(|(topic, partition)| (topic.as_ref(), *partition))
            .collect::<Vec<_>>(),
        vec![("orders", 1), ("orders", 0), ("orders", 3)]
    );
    assert!(resolved
        .assigned
        .iter()
        .all(|(topic, _)| Some(Arc::as_ptr(topic)) == shared));
    let only = vec!["orders".to_owned()];
    let mapped = next_share_assignment(
        &[ShareTopicPartitions {
            topic_id: unknown,
            partitions: vec![2],
        }],
        &HashMap::<[u8; 16], String>::new(),
        &HashMap::<String, [u8; 16]>::new(),
        &only,
    )
    .expect("one subscription names the only topic");
    assert_eq!(
        mapped
            .assigned
            .iter()
            .map(|(topic, partition)| (topic.as_ref(), *partition))
            .collect::<Vec<_>>(),
        vec![("orders", 2)]
    );
    assert_eq!(
        mapped
            .topic_ids
            .get_key_value("orders")
            .map(|(name, _)| Arc::as_ptr(name)),
        mapped.assigned.first().map(|(topic, _)| Arc::as_ptr(topic))
    );
    assert_eq!(mapped.topic_ids.get("orders").copied(), Some(unknown));
    let cleared = next_share_assignment(&[], &id_to_name, &name_to_id, &subscribed)
        .expect("empty assignment revokes");
    assert!(cleared.assigned.is_empty());
}
