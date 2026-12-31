use super::super::offset_queries::{claim_topic_partition, require_unique_offset_partitions};
use super::*;

#[test]
fn an_unknown_list_offset_is_not_a_reset_position() {
    assert_eq!(reset_position(0), Some(0));
    assert_eq!(reset_position(4), Some(4));
    assert_eq!(reset_position(-1), None);
}
#[test]
fn list_offsets_prefix_stops_at_the_first_unresolved_slot() {
    let ok = Some(Ok((0, 0, 0)));
    let failed = Some(Err(Error::Timeout));
    assert!(!prefix_failed(&[]));
    assert!(!prefix_failed(&[ok.clone(), None, failed.clone()]));
    assert!(!prefix_failed(&[None, ok.clone(), failed.clone()]));
    assert!(prefix_failed(&[ok, failed, None]));
}
#[test]
fn a_shared_list_offsets_deadline_keeps_only_the_time_left() {
    let start = Instant::now();
    let deadline = start + Duration::from_millis(100);
    assert_eq!(
        remaining_offset_timeout(deadline, start),
        Duration::from_millis(100)
    );
    assert_eq!(
        remaining_offset_timeout(deadline, start + Duration::from_millis(40)),
        Duration::from_millis(60)
    );
    assert_eq!(
        remaining_offset_timeout(deadline, start + Duration::from_millis(100)),
        Duration::ZERO
    );
    assert_eq!(
        remaining_offset_timeout(deadline, start + Duration::from_millis(150)),
        Duration::ZERO
    );
}
#[tokio::test(flavor = "current_thread")]
async fn grouped_list_offsets_keep_topic_order() {
    let queries = [
        ("orders", 1, -1i64),
        ("orders", 2, -1),
        ("payments", 0, -2),
        ("orders", 0, -1),
    ];
    let mut cluster = Cluster::default();
    cluster.set_leader_epoch("orders", 0, 7);
    cluster.set_leader_epoch("orders", 1, 11);
    cluster.set_leader_epoch("payments", 0, 5);
    let groups = list_offset_topic_groups(&queries, &[0, 1, 2, 3], &cluster);
    assert_eq!(groups.len(), 2);
    assert_eq!(groups[0].0, "orders");
    let orders: Vec<_> = groups[0]
        .1
        .iter()
        .map(|p| (p.partition, p.current_leader_epoch))
        .collect();
    assert_eq!(orders, [(1, 11), (2, -1), (0, 7)]);
    assert_eq!(groups[1].0, "payments");
    assert_eq!(groups[1].1[0].timestamp, -2);
    assert_eq!(groups[1].1[0].current_leader_epoch, 5);
}
#[test]
fn list_offsets_rejects_an_invalid_topic_before_a_request() {
    let err = require_list_offset_target("bad name", 0)
        .unwrap_err()
        .to_string();
    assert!(err.contains("Topic name is invalid"), "{err}");
    assert!(require_list_offset_target("", 0).is_err());
    assert!(require_list_offset_target("orders", -1).is_err());
    assert!(require_list_offset_target("orders", 0).is_ok());
    assert!(require_unique_offset_partitions([("orders", 0), ("orders", 1)]).is_ok());
    let mut claimed: HashMap<&str, HashSet<i32>> = HashMap::new();
    assert!(claim_topic_partition(&mut claimed, "orders", 0));
    assert!(claim_topic_partition(&mut claimed, "orders", 1));
    assert!(!claim_topic_partition(&mut claimed, "orders", 0));
    assert!(claim_topic_partition(&mut claimed, "payments", 0));
    let duplicate = require_unique_offset_partitions([("orders", 0), ("orders", 0)])
        .unwrap_err()
        .to_string();
    assert!(
        duplicate.contains("duplicate offset partition"),
        "{duplicate}"
    );
}
