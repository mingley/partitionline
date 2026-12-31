use super::*;

#[test]
fn new_partition_reassignment_matches_java() {
    let neu = NewPartitionReassignment::new([2, 1]).unwrap();
    assert_eq!(neu.target_replicas(), &[2, 1]);
    let err = NewPartitionReassignment::new(Vec::<i32>::new()).unwrap_err();
    assert!(
        err.to_string().contains("without any replicas"),
        "Java NewPartitionReassignment rejects an empty replica list: {err}"
    );
    let assigned = PartitionReassignment::from_new(("t", 0), Some(neu));
    assert_eq!(assigned.topic(), "t");
    assert_eq!(assigned.partition(), 0);
    assert_eq!(assigned.replicas(), Some(&[2, 1][..]));
    let cancelled = PartitionReassignment::from_new(("t", 0), None);
    assert!(cancelled.replicas().is_none());
    let ongoing = OngoingReassignment {
        topic: "t".into(),
        partition: 0,
        replicas: vec![2, 1],
        adding_replicas: vec![2],
        removing_replicas: vec![3],
    };
    assert_eq!(ongoing.topic(), "t");
    assert_eq!(ongoing.partition(), 0);
    assert_eq!(ongoing.replicas(), &[2, 1]);
    assert_eq!(ongoing.adding_replicas(), &[2]);
    assert_eq!(ongoing.removing_replicas(), &[3]);
    assert_eq!(
        ongoing.to_string(),
        "PartitionReassignment(replicas=[2, 1], addingReplicas=[2], removingReplicas=[3])"
    );
    let result = ReassignmentResult {
        topic: "t".into(),
        partition: 0,
        error_code: 0,
        error_message: None,
    };
    assert_eq!(result.topic(), "t");
    assert_eq!(result.partition(), 0);
    assert_eq!(result.error_code(), 0);
    assert!(result.error_message().is_none());
}

#[test]
fn group_reassignments_keeps_duplicate_partitions() {
    let assignments = [
        PartitionReassignment::assign(crate::TopicPartition::new("t", 0), [1, 2]),
        PartitionReassignment::cancel(crate::TopicPartition::new("t", 0)),
        PartitionReassignment::assign(crate::TopicPartition::new("t", 1), [3]),
    ];
    let topics = group_reassignments(&assignments);
    assert_eq!(topics.len(), 1);
    assert_eq!(topics[0].name, "t");
    assert_eq!(topics[0].partitions.len(), 3);
    assert_eq!(topics[0].partitions[0].partition_index, 0);
    assert_eq!(
        topics[0].partitions[0].replicas.as_deref(),
        Some(&[1, 2][..])
    );
    assert_eq!(topics[0].partitions[1].partition_index, 0);
    assert_eq!(topics[0].partitions[1].replicas, None);
    assert_eq!(topics[0].partitions[2].partition_index, 1);
    assert_eq!(topics[0].partitions[2].replicas.as_deref(), Some(&[3][..]));
}

#[tokio::test(flavor = "current_thread")]
async fn group_list_reassignments_keeps_duplicate_partitions() {
    let partitions = [
        crate::TopicPartition::new("t", 0),
        crate::TopicPartition::new("t", 0),
        crate::TopicPartition::new("t", 1),
    ];
    let topics = group_list_reassignments(&partitions);
    assert_eq!(topics.len(), 1);
    assert_eq!(topics[0].name, "t");
    assert_eq!(topics[0].partition_indexes, vec![0, 0, 1]);
}
