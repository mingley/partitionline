use super::super::config::ConsumerConfig;
use super::super::topic_partition::TopicPartition;
use super::*;
use crate::net::BrokerConn;
use crate::protocol::api_keys::METADATA;
use std::time::Duration;

#[tokio::test]
async fn canceled_bulk_assignment_during_metadata_keeps_the_previous_position_and_identity() {
    use tokio::io::AsyncReadExt;

    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap().to_string();
    let conn = BrokerConn::connect(&addr, "assign-many", Duration::from_secs(2))
        .await
        .unwrap();
    let mut consumer = Consumer::test_holding(ConsumerConfig::default(), conn);
    consumer.metadata_version = 9;
    let topic: Arc<str> = Arc::from("orders");
    consumer.push_assigned(Arc::clone(&topic), 3, 71);
    consumer.set_last_fetched_epoch("orders", 3, 8);
    let _ = consumer
        .assigned_topic_ids
        .entry(topic)
        .or_default()
        .insert(3, [7; 16]);
    let (mut peer, _) = listener.accept().await.unwrap();
    // An independent peer receives Metadata and never replies. Cancel only
    // after the request has left the client.
    tokio::select! {
        biased;
        result = consumer.assign_many([(TopicPartition::new("replacement", 1), 42)]) => panic!("completed before reply: {result:?}"),
        header = async {
            let mut frame = [0u8; 6];
            let _ = peer.read_exact(&mut frame).await.unwrap();
            frame
        } => assert_eq!(i16::from_be_bytes([header[4], header[5]]), METADATA)
    }
    assert_eq!(
        consumer.assignment(),
        vec![TopicPartition::new("orders", 3)]
    );
    assert_eq!(consumer.position("orders", 3).unwrap(), 71);
    assert_eq!(consumer.fetched_epochs, [8]);
    assert_eq!(consumer.assigned_topic_ids["orders"][&3], [7; 16]);
}
#[tokio::test]
async fn a_topic_id_shared_by_two_names_is_not_resolved() {
    let mut by_name = HashMap::new();
    let mut by_id = HashMap::new();
    resolved_topic_identities(
        &[
            crate::protocol::api::TopicMetadata::error(0, Some("orders"), [7u8; 16]),
            crate::protocol::api::TopicMetadata::error(0, Some("trades"), [7u8; 16]),
        ],
        &HashMap::new(),
        &mut by_name,
        &mut by_id,
    );
    assert_eq!(by_name.get("orders").copied(), Some([7u8; 16]));
    assert_eq!(by_name.get("trades").copied(), Some([7u8; 16]));
    assert!(!by_id.contains_key(&[7u8; 16]));
    let named = fetch_topic_name("", [7u8; 16], &by_id);
    assert!(named.is_ok());
    if let Ok(name) = named {
        assert!(name.is_none());
    }
    let agreed = fetch_topic_name(
        "",
        [1u8; 16],
        &HashMap::from([([1u8; 16], "orders".to_owned())]),
    );
    assert!(agreed.is_ok());
    if let Ok(name) = agreed {
        assert_eq!(name.as_deref(), Some("orders"));
    }
    assert!(fetch_topic_name(
        "trades",
        [1u8; 16],
        &HashMap::from([([1u8; 16], "orders".to_owned())])
    )
    .is_err());
    let plain = fetch_topic_name("orders", [0u8; 16], &HashMap::<[u8; 16], String>::new());
    assert!(plain.is_ok());
    if let Ok(name) = plain {
        assert_eq!(name.as_deref(), Some("orders"));
    }
}
#[tokio::test]
async fn resolved_topic_identities_share_the_cached_name() {
    let name: Arc<str> = Arc::from("topic-name-longer-than-twenty-three");
    let stored = Arc::as_ptr(&name);
    let cached = HashMap::from([(Arc::clone(&name), [1u8; 16])]);
    let mut by_name = HashMap::new();
    let mut by_id = HashMap::new();
    resolved_topic_identities(
        &[crate::protocol::api::TopicMetadata::error(
            0,
            Some(name.as_ref()),
            [1u8; 16],
        )],
        &cached,
        &mut by_name,
        &mut by_id,
    );
    assert_eq!(
        by_name
            .get_key_value(name.as_ref())
            .map(|(key, _)| Arc::as_ptr(key)),
        Some(stored)
    );
    assert_eq!(by_id.get(&[1u8; 16]).map(Arc::as_ptr), Some(stored));
}
#[tokio::test]
async fn a_later_zero_topic_id_does_not_erase_the_cached_id() {
    let cached = HashMap::from([(std::sync::Arc::<str>::from("t"), [1u8; 16])]);
    let mut by_name = HashMap::new();
    let mut by_id = HashMap::new();
    resolved_topic_identities(
        &[
            crate::protocol::api::TopicMetadata::error(0, Some("t"), [1u8; 16]),
            crate::protocol::api::TopicMetadata::error(0, Some("t"), [0u8; 16]),
            crate::protocol::api::TopicMetadata::error(0, Some("u"), [2u8; 16]),
        ],
        &cached,
        &mut by_name,
        &mut by_id,
    );
    assert_eq!(by_name.get("t").copied(), Some([1u8; 16]));
    assert_eq!(by_name.get("u").copied(), Some([2u8; 16]));
    assert_eq!(by_id.get(&[1u8; 16]).map(|name| name.as_ref()), Some("t"));
    let mut by_name = HashMap::new();
    resolved_topic_identities(
        &[
            crate::protocol::api::TopicMetadata::error(0, Some("t"), [4u8; 16]),
            crate::protocol::api::TopicMetadata::error(0, Some("t"), [0u8; 16]),
        ],
        &HashMap::new(),
        &mut by_name,
        &mut HashMap::new(),
    );
    assert_eq!(
        by_name.get("t").copied(),
        Some([4u8; 16]),
        "a zero copy must not erase an earlier id in the same response"
    );
    let mut names = HashMap::new();
    let mut ids = HashMap::new();
    resolved_topic_identities(
        &[crate::protocol::api::TopicMetadata::error(
            0,
            Some("orders"),
            [1u8; 16],
        )],
        &HashMap::new(),
        &mut names,
        &mut ids,
    );
    let name_ptr = names
        .get_key_value("orders")
        .map(|(name, _)| name.as_ptr())
        .unwrap_or(std::ptr::null());
    let id_ptr = ids
        .get(&[1u8; 16])
        .map(|name| name.as_ptr())
        .unwrap_or(std::ptr::null());
    let buckets = names.capacity();
    resolved_topic_identities(
        &[crate::protocol::api::TopicMetadata::error(
            0,
            Some("orders"),
            [1u8; 16],
        )],
        &HashMap::new(),
        &mut names,
        &mut ids,
    );
    assert!(names.capacity() >= buckets);
    assert_eq!(
        names.get_key_value("orders").map(|(name, _)| name.as_ptr()),
        Some(name_ptr)
    );
    assert_eq!(ids.get(&[1u8; 16]).map(|name| name.as_ptr()), Some(id_ptr));
}
#[tokio::test]
async fn a_changed_topic_id_is_a_new_log() {
    let assigned = vec![(Arc::<str>::from("t"), 0, 4), (Arc::<str>::from("u"), 1, 0)];
    let mut assigned_ids: HashMap<Arc<str>, HashMap<i32, [u8; 16]>> = HashMap::new();
    let _ = assigned_ids
        .entry(Arc::from("t"))
        .or_default()
        .insert(0, [1u8; 16]);
    let _ = assigned_ids
        .entry(Arc::from("u"))
        .or_default()
        .insert(1, [4u8; 16]);
    let mut metadata_ids = HashMap::new();
    let _ = metadata_ids.insert("t".to_string(), [2u8; 16]);
    let _ = metadata_ids.insert("u".to_string(), [4u8; 16]);
    assert_eq!(
        recreated_topic_partitions(&assigned, &assigned_ids, &metadata_ids),
        vec![("t".to_string(), 0, [2u8; 16])]
    );
    let _ = metadata_ids.insert("t".to_string(), [0u8; 16]);
    assert!(recreated_topic_partitions(&assigned, &assigned_ids, &metadata_ids).is_empty());
    assigned_ids.clear();
    let _ = metadata_ids.insert("t".to_string(), [2u8; 16]);
    assert!(
        recreated_topic_partitions(&assigned, &assigned_ids, &metadata_ids).is_empty(),
        "the first stored id is not a recreation"
    );
}
