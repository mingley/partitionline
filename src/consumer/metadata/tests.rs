use super::super::fetch_session::{fetch_hash_map_insert, fetch_hash_set_insert};
use super::*;
use crate::protocol::records::DecodeMetadataBudget;

#[test]
fn fetch_duplicate_tables_fail_within_metadata_budget_and_keep_entries() {
    let mut metadata = DecodeMetadataBudget::with_limit(16 * 1024);
    let mut seen = HashSet::new();
    let mut accepted = 0_i32;
    while fetch_hash_set_insert(&mut seen, accepted, &mut metadata).is_ok() {
        accepted += 1;
    }
    assert!(accepted > 0 && accepted < 10_000);
    for index in 0..accepted {
        assert!(seen.contains(&index));
    }
    assert!(!fetch_hash_set_insert(&mut seen, 0, &mut metadata).unwrap());
    let mut metadata = DecodeMetadataBudget::with_limit(16 * 1024);
    let mut map = HashMap::new();
    let mut accepted = 0_i32;
    while fetch_hash_map_insert(&mut map, accepted, accepted, &mut metadata).is_ok() {
        accepted += 1;
    }
    assert!(accepted > 0 && accepted < 10_000);
    for index in 0..accepted {
        assert_eq!(map.get(&index), Some(&index));
    }
}
#[tokio::test(flavor = "current_thread")]
async fn missing_topics_keep_the_first_name() {
    let queries = vec![
        ("orders".to_string(), 0, 0),
        ("orders".to_string(), 1, 0),
        ("payments".to_string(), 0, 0),
    ];
    let (names, indexes) =
        collect_missing_leader_names(&queries, &[0, 1, 2], |topic, _| topic == "orders");
    assert_eq!(names, vec!["orders"]);
    assert_eq!(indexes, vec![0, 1]);
}
#[test]
fn a_missing_leader_refreshes_each_topic_once() {
    let orders = Arc::<str>::from("orders");
    let other_orders = Arc::<str>::from("orders");
    let payments = Arc::<str>::from("payments");
    let assigned = [
        (Arc::clone(&orders), 0, 1),
        (other_orders, 1, 2),
        (Arc::clone(&payments), 0, 3),
        (orders, 2, 4),
    ];
    assert_eq!(
        unique_assigned_topics(&assigned),
        vec!["orders".to_owned(), "payments".to_owned()]
    );
    assert!(unique_assigned_topics(&[]).is_empty());
    let long = Arc::<str>::from("orders-topic-name-is-long");
    let repeated = [
        (Arc::clone(&long), 0, 1),
        (Arc::clone(&long), 1, 2),
        (Arc::<str>::from("payments"), 0, 3),
    ];
    let mut topics = Vec::new();
    fill_reused_topics(
        &mut topics,
        repeated.iter().map(|(topic, _, _)| topic.as_ref()),
    );
    let kept = topics.first().map(|topic| topic.as_ptr());
    fill_reused_topics(
        &mut topics,
        repeated.iter().map(|(topic, _, _)| topic.as_ref()),
    );
    assert_eq!(
        topics.iter().map(String::as_str).collect::<Vec<_>>(),
        vec!["orders-topic-name-is-long", "payments"]
    );
    assert_eq!(topics.first().map(|topic| topic.as_ptr()), kept);
    fill_reused_topics(&mut topics, std::iter::once(long.as_ref()));
    assert_eq!(topics.len(), 1);
    assert_eq!(topics.first().map(|topic| topic.as_ptr()), kept);
}
#[test]
fn a_later_topic_copy_is_listed_when_the_first_has_an_error() {
    use crate::protocol::api::{PartitionMetadata, TopicMetadata};

    let partition = |index: i32, leader: i32| PartitionMetadata {
        error_code: 0,
        partition_index: index,
        leader_id: leader,
        leader_epoch: 1,
        replica_nodes: vec![leader],
        isr_nodes: vec![leader],
        offline_replicas: Vec::new(),
    };
    let topic = |name: &str, error_code: i16, parts: Vec<PartitionMetadata>| TopicMetadata {
        error_code,
        name: Some(name.into()),
        topic_id: [0; 16],
        is_internal: false,
        partitions: parts,
        topic_authorized_operations: MetadataResponse::AUTHORIZED_OPERATIONS_OMITTED,
    };
    let md = MetadataResponse {
        throttle_time_ms: 0,
        brokers: Vec::new(),
        cluster_id: None,
        controller_id: 1,
        topics: vec![
            topic("t", 5, Vec::new()),
            topic(
                "t",
                0,
                vec![partition(1, 2), partition(0, 1), partition(0, 9)],
            ),
            topic("u", 3, Vec::new()),
            topic("v", 0, vec![partition(0, 1)]),
        ],
        cluster_authorized_operations: MetadataResponse::AUTHORIZED_OPERATIONS_OMITTED,
        error_code: 0,
    };
    let listed = partition_infos_from(&md, None).unwrap();
    let topics: Vec<_> = listed.iter().map(|info| info.partition()).collect();
    assert_eq!(topics, vec![1, 0, 0]);
    assert_eq!(listed[0].topic(), "t");
    assert_eq!(listed[1].topic(), "t");
    assert_eq!(listed[1].leader(), 1);
    assert_eq!(listed[2].topic(), "v");
    assert!(partition_infos_from(&md, Some("u")).is_err());
    assert!(partition_infos_from(&md, Some("missing"))
        .unwrap()
        .is_empty());
}
#[test]
fn a_later_metadata_copy_supplies_partition_indexes() {
    let none: &[(i16, &[i32])] = &[];
    let empty: &[i32] = &[];
    assert!(matches!(
        listed_partition_indexes(none.iter().copied()),
        ListedPartitions::Missing
    ));
    assert!(matches!(
        listed_partition_indexes([(3, empty)]),
        ListedPartitions::Error(3)
    ));
    assert!(matches!(
        listed_partition_indexes([(5, empty), (0, &[1, 0, 0, -1][..])]),
        ListedPartitions::Indexes(ref indexes) if indexes == &[0, 1]
    ));
    assert!(matches!(
        listed_partition_indexes([(0, &[0, 1][..]), (5, empty)]),
        ListedPartitions::Indexes(ref indexes) if indexes == &[0, 1]
    ));
}
#[test]
fn cached_partition_leaders_match_a_missing_topic() {
    assert_eq!(cached_leader(&[], 0), None);
    assert_eq!(cached_leader(&[1, -1], 0), Some(1));
    assert_eq!(cached_leader(&[1, -1], 1), None);
    assert_eq!(cached_leader(&[1], -1), None);
    assert_eq!(
        cached_epoch(&[], 0),
        crate::RecordBatch::NO_PARTITION_LEADER_EPOCH
    );
    assert_eq!(cached_epoch(&[4], 0), 4);
    assert_eq!(
        cached_epoch(&[4], -1),
        crate::RecordBatch::NO_PARTITION_LEADER_EPOCH
    );
}
#[test]
fn a_repeated_topic_name_reuses_the_partition_cache() {
    let first = Arc::<str>::from("orders");
    let second = Arc::<str>::from("orders");
    let other = Arc::<str>::from("payments");
    assert!(!Arc::ptr_eq(&first, &second));
    let mut ptr = None;
    let mut name = None;
    assert!(!reuse_topic_cache(&mut ptr, &mut name, &first));
    assert!(reuse_topic_cache(&mut ptr, &mut name, &first));
    assert!(reuse_topic_cache(&mut ptr, &mut name, &second));
    assert!(!reuse_topic_cache(&mut ptr, &mut name, &other));
    assert!(reuse_topic_cache(&mut ptr, &mut name, &other));
}
#[tokio::test]
async fn one_topic_assignment_checks_metadata_freshness_once() {
    let topic = Arc::<str>::from("orders");
    let assigned = vec![
        (Arc::clone(&topic), 0, 0),
        (Arc::clone(&topic), 1, 0),
        (topic, 2, 0),
    ];
    let cluster = Cluster::default();
    let open = PartitionMap::new();
    assert!(assignment_metadata_stale(
        &assigned,
        &open,
        &cluster,
        Duration::from_secs(5)
    ));
    let mut done = PartitionMap::new();
    let _ = done.insert("orders", 0, ());
    let _ = done.insert("orders", 1, ());
    let _ = done.insert("orders", 2, ());
    assert!(!assignment_metadata_stale(
        &assigned,
        &done,
        &cluster,
        Duration::from_secs(5)
    ));
    assert!(!assignment_metadata_stale(
        &[],
        &open,
        &cluster,
        Duration::from_secs(5)
    ));
    use crate::protocol::api::NodeEndpoint;
    let mut fresh_cluster = Cluster::default();
    fresh_cluster.apply_node_endpoints(&[NodeEndpoint::new(1, "127.0.0.1", 9092, None)]);
    assert!(fresh_cluster.apply_current_leader("orders", 0, 1, 1));
    let separate = vec![
        (Arc::<str>::from("orders"), 0, 0),
        (Arc::<str>::from("orders"), 1, 0),
    ];
    assert!(!assignment_metadata_stale(
        &separate,
        &open,
        &fresh_cluster,
        Duration::from_secs(30)
    ));
}
