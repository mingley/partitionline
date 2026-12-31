use super::*;
use crate::share::assignment::fill_unique_names;

#[tokio::test]
async fn a_second_share_plan_reuses_topic_names() {
    let assigned = [("orders".to_string(), 0), ("orders".to_string(), 1)];
    let mut names = Vec::new();
    let topics = assigned.iter().map(|(topic, _)| topic.as_str());
    fill_unique_names(&mut names, topics);
    let ptr = names.first().map(|name| name.as_ptr());
    let topics = assigned.iter().map(|(topic, _)| topic.as_str());
    fill_unique_names(&mut names, topics);
    assert_eq!(names.as_slice(), ["orders".to_string()].as_slice());
    assert_eq!(names.first().map(|name| name.as_ptr()), ptr);

    let orders: Arc<str> = Arc::from("orders");
    let again: Arc<str> = Arc::from("orders");
    let mut plan = HashMap::new();
    super::clear_share_leader_plan(&mut plan);
    super::remember_share_leader(&mut plan, 2, &orders, 0);
    super::remember_share_leader(&mut plan, 2, &again, 1);
    super::prune_share_leader_plan(&mut plan);
    let key_ptr = plan
        .get(&2)
        .and_then(|topics| topics.get_key_value("orders"))
        .map(|(key, _)| Arc::as_ptr(key));
    assert_eq!(key_ptr, Some(Arc::as_ptr(&orders)));
    let parts_ptr = plan
        .get(&2)
        .and_then(|topics| topics.get("orders"))
        .map(Vec::as_ptr);
    super::clear_share_leader_plan(&mut plan);
    super::remember_share_leader(&mut plan, 2, &again, 0);
    super::remember_share_leader(&mut plan, 2, &orders, 1);
    super::prune_share_leader_plan(&mut plan);
    assert_eq!(
        plan.get(&2)
            .and_then(|topics| topics.get("orders"))
            .map(Vec::as_slice),
        Some([0, 1].as_slice())
    );
    assert_eq!(
        plan.get(&2)
            .and_then(|topics| topics.get_key_value("orders"))
            .map(|(key, _)| Arc::as_ptr(key)),
        key_ptr
    );
    assert_eq!(
        plan.get(&2)
            .and_then(|topics| topics.get("orders"))
            .map(Vec::as_ptr),
        parts_ptr
    );
    super::clear_share_leader_plan(&mut plan);
    super::remember_share_leader(&mut plan, 2, &again, 0);
    super::prune_share_leader_plan(&mut plan);
    assert_eq!(
        plan.get(&2)
            .and_then(|topics| topics.get("orders"))
            .map(Vec::as_slice),
        Some([0].as_slice())
    );
    assert_eq!(
        plan.get(&2)
            .and_then(|topics| topics.get_key_value("orders"))
            .map(|(key, _)| Arc::as_ptr(key)),
        key_ptr
    );
}
#[test]
fn share_current_leader_survives_a_metadata_refresh() {
    use crate::protocol::api::NodeEndpoint;
    let mut cluster = crate::cluster::Cluster::default();
    cluster.apply_node_endpoints(&[NodeEndpoint::new(1, "10.0.0.1", 9092, None)]);
    assert!(cluster.apply_current_leader("orders", 0, 1, 2));
    cluster.apply_node_endpoints(&[
        NodeEndpoint::new(2, "[2001:db8::9]", 9092, None),
        NodeEndpoint::new(3, "[[::1]]", 9092, None),
    ]);
    let moved = cluster.apply_current_leader("orders", 0, 2, 5);
    let patch = share_leader_patch(moved, "orders", 0, error::NOT_LEADER_OR_FOLLOWER, 2, 5);
    assert!(patch.is_some());
    assert!(share_leader_patch(true, "orders", 0, error::INVALID_RECORD_STATE, 2, 5).is_none());
    assert!(!cluster.apply_current_leader("orders", 0, 3, 6));
    let mut patches = Vec::new();
    let mut slots = HashMap::new();
    if let Some(patch) = patch {
        remember_share_leader_patch(&mut patches, &mut slots, patch);
    }
    if let Some(older) = share_leader_patch(true, "orders", 0, error::NOT_LEADER_OR_FOLLOWER, 2, 4)
    {
        remember_share_leader_patch(&mut patches, &mut slots, older);
    }
    assert_eq!(patches.first().map(|patch| patch.leader_epoch), Some(5));
    if let Some(newer) = share_leader_patch(true, "orders", 0, error::LEADER_NOT_AVAILABLE, 2, 8) {
        remember_share_leader_patch(&mut patches, &mut slots, newer);
    }
    assert_eq!(patches.len(), 1);
    assert_eq!(patches.first().map(|patch| patch.leader_epoch), Some(8));
    cluster.invalidate_topic("orders");
    assert!(cluster.leader("orders", 0).is_err());
    reapply_share_leader_patches_on(&mut cluster, &patches);
    let restored = cluster.leader("orders", 0);
    assert!(restored.is_ok());
    if let Ok((node, address)) = restored {
        assert_eq!(node, 2);
        assert_eq!(address, "[2001:db8::9]:9092");
    }
}
