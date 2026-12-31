use super::super::metadata::unique_coord_topics;
use super::*;

#[tokio::test(flavor = "current_thread")]
async fn applied_epoch_offsets_keep_the_newer_epoch() {
    use crate::protocol::epoch::{EpochEndOffset, OffsetForLeaderTopicResult};
    let topics = vec![OffsetForLeaderTopicResult::new(
        "orders",
        vec![
            EpochEndOffset::new(0, 0, 4, 10),
            EpochEndOffset::new(0, 0, 2, 10),
        ],
    )];
    let mut cluster = Cluster::default();
    let retry = walk_epoch_topics(&mut cluster, &[("orders", 1)], &topics, |_, _, _, _| {})
        .unwrap_or_else(|error| panic!("{error}"));
    assert_eq!(cluster.leader_epoch("orders", 0), 4);
    assert_eq!(retry, vec![("orders", 1)]);
}
#[test]
fn undefined_epoch_end_does_not_rewind_the_fetch_position() {
    assert_eq!(truncated_fetch_offset(10, 4), Some(4));
    assert_eq!(truncated_fetch_offset(4, 4), None);
    assert_eq!(truncated_fetch_offset(0, 0), None);
    assert_eq!(
        truncated_fetch_offset(
            3,
            crate::protocol::epoch::EpochEndOffset::UNDEFINED_EPOCH_OFFSET
        ),
        None
    );
}
#[tokio::test(flavor = "current_thread")]
async fn offset_for_leader_epoch_resolves_the_fetched_epoch() {
    let mut cluster = Cluster::default();
    let _ = cluster
        .leader_epochs
        .insert(std::sync::Arc::from("t"), vec![4, 6]);
    let topics = offset_for_leader_epoch_topics(
        &cluster,
        &[2, crate::RecordBatch::NO_PARTITION_LEADER_EPOCH],
        &[("t", 0), ("t", 1)],
    );
    assert_eq!(topics.len(), 1);
    assert!(std::ptr::eq(topics[0].0, "t"));
    assert_eq!(topics[0].1[0].partition, 0);
    assert_eq!(topics[0].1[0].current_leader_epoch, 4);
    assert_eq!(topics[0].1[0].leader_epoch, 2);
    assert_eq!(topics[0].1[1].partition, 1);
    assert_eq!(topics[0].1[1].current_leader_epoch, 6);
    assert_eq!(topics[0].1[1].leader_epoch, 6);
    let _ = cluster
        .leader_epochs
        .insert(std::sync::Arc::from("u"), vec![8]);
    let mixed =
        offset_for_leader_epoch_topics(&cluster, &[1, 3, 5], &[("t", 1), ("u", 0), ("t", 0)]);
    assert_eq!(mixed.len(), 2);
    assert_eq!(mixed[0].0, "t");
    assert_eq!(mixed[0].1[0].partition, 0);
    assert_eq!(mixed[0].1[0].leader_epoch, 5);
    assert_eq!(mixed[0].1[1].partition, 1);
    assert_eq!(mixed[0].1[1].leader_epoch, 1);
    assert_eq!(mixed[1].0, "u");
    assert_eq!(mixed[1].1[0].partition, 0);
    assert_eq!(mixed[1].1[0].leader_epoch, 3);
}
#[test]
fn epoch_recovery_names_are_unique_and_sorted() {
    let names = unique_coord_topics(["payments", "orders", "orders", "payments"]);
    assert_eq!(names, vec!["orders".to_owned(), "payments".to_owned()]);
    let mut reused = Vec::new();
    fill_reused_topics(&mut reused, ["payments", "orders", "orders", "payments"]);
    reused.sort();
    assert_eq!(reused, names);
    let capacity = reused.capacity();
    fill_reused_topics(&mut reused, ["orders"]);
    reused.sort();
    assert_eq!(reused, vec!["orders".to_owned()]);
    assert!(reused.capacity() >= capacity);
}
