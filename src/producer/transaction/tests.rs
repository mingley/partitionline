use super::offsets::{group_txn_offsets, unique_offset_topics};
use super::partitions::{
    forget_txn_part, group_txn_partitions, remember_txn_part, txn_part_present, TxnPartSet,
};
use super::*;
use crate::producer::test_support::*;
use std::sync::Arc;

#[tokio::test]
async fn transactional_offsets_group_by_first_seen_topic() {
    let offsets = [
        (
            crate::TopicPartition::new("orders", 1),
            crate::OffsetAndMetadata::from_wire(4, 7, "a".into()),
        ),
        (
            crate::TopicPartition::new("payments", 0),
            crate::OffsetAndMetadata::from_wire(1, 2, String::new()),
        ),
        (
            crate::TopicPartition::new("orders", 0),
            crate::OffsetAndMetadata::from_wire(9, 7, "b".into()),
        ),
    ];
    let names = unique_offset_topics(&offsets);
    assert_eq!(names.first().copied(), Some("orders"));
    assert_eq!(names.get(1).copied(), Some("payments"));
    assert_eq!(names.len(), 2);
    let cluster = parking_lot::Mutex::new(crate::cluster::Cluster::default());
    let grouped = group_txn_offsets(&offsets, &cluster);
    assert_eq!(grouped.first().map(|topic| topic.topic), Some("orders"));
    assert_eq!(
        grouped.first().map(|topic| {
            topic
                .partitions
                .iter()
                .map(|partition| {
                    (
                        partition.partition,
                        partition.offset,
                        partition.leader_epoch,
                    )
                })
                .collect::<Vec<_>>()
        }),
        Some(vec![(1, 4, 7), (0, 9, 7)])
    );
    assert_eq!(grouped.get(1).map(|topic| topic.topic), Some("payments"));
    assert_eq!(
        grouped
            .get(1)
            .and_then(|topic| topic.partitions.first())
            .map(|partition| { (partition.partition, partition.offset, partition.metadata,) }),
        Some((0, 1, ""))
    );
}

#[tokio::test]
async fn transactional_partitions_share_one_topic_entry() {
    let mut set = TxnPartSet::new();
    let orders = Arc::<str>::from("orders");
    let orders_again = Arc::<str>::from("orders");
    remember_txn_part(&mut set, &orders, 0);
    remember_txn_part(&mut set, &orders_again, 1);
    remember_txn_part(&mut set, &orders, 0);
    assert_eq!(set.len(), 1);
    assert!(txn_part_present(&set, &orders_again, 0));
    assert!(txn_part_present(&set, &orders, 1));
    assert!(!txn_part_present(&set, &orders, 2));
    let payments = Arc::<str>::from("payments");
    remember_txn_part_owned(&mut set, Arc::clone(&payments), 3);
    assert_eq!(set.len(), 2);
    assert!(txn_part_present(&set, &payments, 3));
    forget_txn_part(&mut set, &orders, 0);
    assert!(!txn_part_present(&set, &orders, 0));
    assert!(txn_part_present(&set, &orders, 1));
    forget_txn_part(&mut set, &orders_again, 1);
    assert!(!set.contains_key("orders"));
    assert!(txn_part_present(&set, &payments, 3));
    let parts = [
        (Arc::clone(&orders), 1),
        (Arc::clone(&payments), 0),
        (Arc::clone(&orders), 0),
    ];
    let grouped = group_txn_partitions(&parts);
    assert_eq!(grouped.first().map(|topic| topic.topic), Some("orders"));
    assert_eq!(
        grouped.first().map(|topic| topic.partitions.as_slice()),
        Some(&[1, 0][..])
    );
    assert_eq!(grouped.get(1).map(|topic| topic.topic), Some("payments"));
    assert_eq!(
        grouped.get(1).map(|topic| topic.partitions.as_slice()),
        Some(&[0][..])
    );
}

#[test]
fn send_offsets_group_metadata_checks_match_java() {
    let bad = crate::ConsumerGroupMetadata {
        group_id: "g".into(),
        generation_id: 1,
        member_id: crate::ConsumerGroupMetadata::UNKNOWN_MEMBER_ID.into(),
        group_instance_id: None,
    };
    let err = reject_java_group_metadata(&bad).unwrap_err().to_string();
    assert!(
        err.contains(
            "Passed in group metadata GroupMetadata(groupId = g, generationId = 1, memberId = , groupInstanceId = ) has generationId > 0 but the member.id is unknown"
        ),
        "{err}"
    );
    reject_java_group_metadata(&crate::ConsumerGroupMetadata::new("g")).unwrap();
    reject_java_group_metadata(&crate::ConsumerGroupMetadata {
        group_id: "g".into(),
        generation_id: 1,
        member_id: "m".into(),
        group_instance_id: None,
    })
    .unwrap();
    reject_java_group_metadata(&crate::ConsumerGroupMetadata {
        group_id: "g".into(),
        generation_id: 0,
        member_id: crate::ConsumerGroupMetadata::UNKNOWN_MEMBER_ID.into(),
        group_instance_id: None,
    })
    .unwrap();
}

#[test]
fn transactional_methods_without_transactional_id_match_java() {
    let err = reject_java_no_transaction_manager().to_string();
    assert!(
        err.contains(
            "Cannot use transactional methods without enabling transactions by setting the transactional.id configuration property"
        ),
        "{err}"
    );
}
