use super::*;
use crate::share::leader_plan::remember_share_leader_topic;

#[test]
fn an_unchanged_share_subscription_keeps_its_buffer() {
    let topics = vec!["orders".to_string()];
    let mut req = crate::protocol::share::ShareGroupHeartbeatRequest {
        group_id: "group".to_string(),
        member_id: "member".to_string(),
        member_epoch: 1,
        rack_id: None,
        subscribed_topic_names: Some(topics.clone()),
    };
    super::reuse_share_subscription(&mut req, &topics);
    let ptr = req.subscribed_topic_names.as_ref().map(Vec::as_ptr);
    super::reuse_share_subscription(&mut req, &topics);
    assert_eq!(req.subscribed_topic_names.as_ref().map(Vec::as_ptr), ptr);
    let changed = ["payments".to_string()];
    super::reuse_share_subscription(&mut req, &changed);
    assert_eq!(
        req.subscribed_topic_names.as_deref(),
        Some(changed.as_slice())
    );
}
#[test]
fn a_repeated_share_topic_keeps_the_loaded_name() {
    let orders: Arc<str> = Arc::from("topic-name-longer-than-twenty-three");
    let copy: Arc<str> = Arc::from("topic-name-longer-than-twenty-three");
    let mut cached = None;
    assert!(remember_share_leader_topic(&mut cached, &orders));
    assert_eq!(cached.as_ref().map(Arc::as_ptr), Some(Arc::as_ptr(&orders)));
    assert!(!remember_share_leader_topic(&mut cached, &orders));
    assert!(!remember_share_leader_topic(&mut cached, &copy));
    assert_eq!(cached.as_ref().map(Arc::as_ptr), Some(Arc::as_ptr(&orders)));
    let payments: Arc<str> = Arc::from("payments");
    assert!(remember_share_leader_topic(&mut cached, &payments));
    assert_eq!(
        cached.as_ref().map(Arc::as_ptr),
        Some(Arc::as_ptr(&payments))
    );
}
#[tokio::test]
async fn a_recreated_share_topic_replaces_its_stored_id() {
    assert_eq!(
        refreshed_share_topic_id(Some([1u8; 16]), Some([2u8; 16])),
        Some([2u8; 16])
    );
    assert!(share_topic_recreated([1u8; 16], Some([2u8; 16])));
    assert_eq!(
        refreshed_share_topic_id(Some([1u8; 16]), Some([0u8; 16])),
        Some([1u8; 16])
    );
    assert!(!share_topic_recreated([1u8; 16], Some([0u8; 16])));
    assert!(!share_topic_recreated([1u8; 16], Some([1u8; 16])));
    assert_eq!(
        refreshed_share_topic_id(None, Some([4u8; 16])),
        Some([4u8; 16])
    );
    let mut stored = HashMap::new();
    let _ = stored.insert(Arc::<str>::from("orders"), [1u8; 16]);
    let mut metadata = HashMap::new();
    let _ = metadata.insert("orders".to_owned(), [1u8; 16]);
    let assigned = [("orders".to_owned(), 0)];
    assert!(share_topic_ids_current(&stored, &assigned, &metadata));
    let _ = metadata.insert("orders".to_owned(), [2u8; 16]);
    assert!(!share_topic_ids_current(&stored, &assigned, &metadata));
    metadata.clear();
    assert!(share_topic_ids_current(&stored, &assigned, &metadata));
    let assigned = [("payments".to_owned(), 1)];
    assert!(share_topic_ids_current(&stored, &assigned, &metadata));
    let _ = metadata.insert("payments".to_owned(), [4u8; 16]);
    assert!(!share_topic_ids_current(&stored, &assigned, &metadata));
}
#[test]
fn a_share_topic_id_is_not_guessed_from_the_first_subscription() {
    let orders = [1u8; 16];
    let trades = [2u8; 16];
    let names = [("orders", &orders), ("trades", &trades)];
    let named = share_topic_name(names, orders);
    assert!(named.is_ok());
    if let Ok(name) = named {
        assert_eq!(name, "orders");
    }
    assert!(share_topic_name(names, [9u8; 16]).is_err());
    assert!(share_topic_name([("orders", &orders), ("other", &orders)], orders).is_err());
    assert!(share_topic_name([("", &orders)], orders).is_err());
}
#[test]
fn a_fetched_share_topic_keeps_the_stored_name() {
    let long: Arc<str> = Arc::from("topic-name-longer-than-twenty-three");
    let stored = Arc::as_ptr(&long);
    let id = [7u8; 16];
    let mut topic_ids = HashMap::new();
    let _ = topic_ids.insert(Arc::clone(&long), id);
    let topic = super::topic_name_for_fetch(&topic_ids, id).expect("long name");
    let crate::consumer::TopicName::Heap(shared) = &topic else {
        panic!("long topic was copied");
    };
    assert_eq!(Arc::as_ptr(shared), stored);
    let again = super::topic_name_for_fetch(&topic_ids, id).expect("long name");
    let crate::consumer::TopicName::Heap(second) = &again else {
        panic!("long topic was copied");
    };
    assert_eq!(Arc::as_ptr(second), stored);
    let short_id = [8u8; 16];
    let _ = topic_ids.insert(Arc::<str>::from("orders"), short_id);
    let inline = super::topic_name_for_fetch(&topic_ids, short_id).expect("short name");
    assert!(matches!(inline, crate::consumer::TopicName::Inline(_, _)));
    assert!(super::topic_name_for_fetch(&topic_ids, [9u8; 16]).is_err());
}
