use super::super::delivered_topic_ids::{
    clear_delivered_topic_ids, nested_topic_id, remember_shared_topic_id,
};
use super::super::heartbeat::kip848_heartbeat_epoch;
use super::*;

#[test]
fn a_delivered_topic_id_map_keeps_its_buckets() {
    let topic: Arc<str> = Arc::from("topic-name-longer-than-twenty-three");
    let stored = Arc::as_ptr(&topic);
    let other: Arc<str> = Arc::from("another-topic-name-longer-than-twenty-three");
    let mut ids = HashMap::new();
    remember_shared_topic_id(&mut ids, &topic, 0, [1u8; 16]);
    remember_shared_topic_id(&mut ids, &topic, 1, [1u8; 16]);
    remember_shared_topic_id(&mut ids, &other, 0, [2u8; 16]);
    let buckets = ids.capacity();
    let inner = ids.get(topic.as_ref()).map(HashMap::capacity);
    clear_delivered_topic_ids(&mut ids);
    remember_shared_topic_id(&mut ids, &topic, 0, [3u8; 16]);
    ids.retain(|_, parts| !parts.is_empty());
    assert!(ids.capacity() >= buckets);
    assert!(ids.get(topic.as_ref()).map(HashMap::capacity) >= inner);
    assert_eq!(
        ids.get_key_value(topic.as_ref())
            .map(|(name, _)| Arc::as_ptr(name)),
        Some(stored)
    );
    assert_eq!(nested_topic_id(&ids, topic.as_ref(), 0), Some([3u8; 16]));
    assert_eq!(nested_topic_id(&ids, topic.as_ref(), 1), None);
    assert_eq!(nested_topic_id(&ids, other.as_ref(), 0), None);
}
#[test]
fn a_delivered_topic_id_keeps_the_assignment_name() {
    let topic: Arc<str> = Arc::from("topic-name-longer-than-twenty-three");
    let stored = Arc::as_ptr(&topic);
    let mut ids = HashMap::new();
    remember_shared_topic_id(&mut ids, &topic, 0, [1u8; 16]);
    remember_shared_topic_id(&mut ids, &topic, 1, [1u8; 16]);
    assert_eq!(
        ids.get_key_value(topic.as_ref())
            .map(|(name, _)| Arc::as_ptr(name)),
        Some(stored)
    );
    assert_eq!(nested_topic_id(&ids, topic.as_ref(), 1), Some([1u8; 16]));
    let copy: Arc<str> = Arc::from(topic.as_ref());
    remember_shared_topic_id(&mut ids, &copy, 2, [1u8; 16]);
    assert_eq!(
        ids.get_key_value(topic.as_ref())
            .map(|(name, _)| Arc::as_ptr(name)),
        Some(stored)
    );
}
#[test]
fn kip848_fenced_epoch_restarts_at_join() {
    assert_eq!(
        kip848_heartbeat_epoch(error::FENCED_MEMBER_EPOCH, 8, 8),
        ConsumerGroupHeartbeatRequest::JOIN_GROUP_MEMBER_EPOCH
    );
    assert_eq!(
        kip848_heartbeat_epoch(error::UNKNOWN_MEMBER_ID, 8, 8),
        ConsumerGroupHeartbeatRequest::JOIN_GROUP_MEMBER_EPOCH
    );
    assert_eq!(kip848_heartbeat_epoch(0, 6, 4), 6);
    assert_eq!(kip848_heartbeat_epoch(0, 0, 4), 4);
    assert_eq!(kip848_heartbeat_epoch(error::STALE_MEMBER_EPOCH, 2, 5), 2);
    assert_eq!(kip848_heartbeat_epoch(error::STALE_MEMBER_EPOCH, 0, 5), 0);
    assert_eq!(
        kip848_heartbeat_epoch(error::STALE_MEMBER_EPOCH, -1, 5),
        ConsumerGroupHeartbeatRequest::JOIN_GROUP_MEMBER_EPOCH
    );
}
#[tokio::test]
async fn kip848_wanted_maps_topic_id_to_subscribed_name() {
    let assignment = vec![TopicPartitions {
        topic_id: [9u8; 16],
        partitions: vec![1, 3],
    }];
    assert_eq!(
        wanted_from_kip848(
            &["orders".into()],
            &HashMap::<[u8; 16], String>::new(),
            &assignment,
        ),
        vec![("orders".into(), 1), ("orders".into(), 3)]
    );
    let mut ids: HashMap<[u8; 16], String> = HashMap::new();
    let _ = ids.insert([1u8; 16], "payments".into());
    let multi = vec![
        TopicPartitions {
            topic_id: [1u8; 16],
            partitions: vec![0],
        },
        TopicPartitions {
            topic_id: [2u8; 16],
            partitions: vec![1],
        },
    ];
    assert_eq!(
        wanted_from_kip848(&["orders".into(), "payments".into()], &ids, &multi),
        vec![("payments".into(), 0)]
    );
    let messy = vec![TopicPartitions {
        topic_id: [1u8; 16],
        partitions: vec![0, -1, 0, 2],
    }];
    assert_eq!(
        wanted_from_kip848(&["payments".into()], &ids, &messy),
        vec![("payments".into(), 0), ("payments".into(), 2)]
    );
    let repeated = vec![
        TopicPartitions {
            topic_id: [1u8; 16],
            partitions: vec![0, 2],
        },
        TopicPartitions {
            topic_id: [1u8; 16],
            partitions: vec![2, 4],
        },
    ];
    assert_eq!(
        wanted_from_kip848(&["payments".into()], &ids, &repeated),
        vec![
            ("payments".into(), 0),
            ("payments".into(), 2),
            ("payments".into(), 4)
        ]
    );
    let unknown = vec![TopicPartitions {
        topic_id: [9u8; 16],
        partitions: vec![1],
    }];
    let unresolved = wanted_from_kip848(&["orders".into(), "payments".into()], &ids, &unknown);
    assert!(unresolved.is_empty());
    assert!(!kip848_assignment_can_apply(&unresolved, &unknown));
    assert!(kip848_assignment_can_apply(&[], &[]));
    let zero = vec![TopicPartitions {
        topic_id: [0u8; 16],
        partitions: vec![0, 1],
    }];
    assert!(wanted_from_kip848(&["orders".into(), "payments".into()], &ids, &zero).is_empty());
    assert_eq!(
        wanted_from_kip848(
            &["orders".into()],
            &HashMap::<[u8; 16], String>::new(),
            &zero,
        ),
        vec![("orders".into(), 0), ("orders".into(), 1)]
    );
}
