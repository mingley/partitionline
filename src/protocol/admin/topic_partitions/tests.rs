use super::*;
use std::collections::HashMap;

fn leftover_describe_topic_partitions_for_topic_names(names: &[String]) {
    let (topics, limit, cursor) =
        DescribeTopicPartitionsRequest::for_topic_names(names.iter().cloned());
    assert_eq!(topics, names);
    assert_eq!(limit, 2000);
    assert!(cursor.is_none());
    let mut buf = BytesMut::new();
    encode_describe_topic_partitions_request(&mut buf, &topics, limit, cursor.as_ref()).unwrap();
    let mut cur = buf.as_ref();
    let (got, got_limit, got_cursor) = decode_describe_topic_partitions_request(&mut cur).unwrap();
    assert_eq!(got, topics);
    assert_eq!(got_limit, 2000);
    assert!(got_cursor.is_none());
    let empty = if names.is_empty() { "empty " } else { "" };
    assert!(
        cur.is_empty(),
        "DescribeTopicPartitions v0 Builder.topicNames {empty}leftover-empty; leftover {} bytes",
        cur.len()
    );
}

#[test]
fn describe_topic_partitions_response_error_counts_matches_java() {
    assert!(DescribeTopicPartitionsResponse::new(vec![])
        .error_counts()
        .is_empty());
    assert!(DescribeTopicPartitionsResponse::should_client_throttle(0));
    let mut topic = DescribedTopicPartitions::new("ok", 0);
    topic.partitions = vec![
        DescribedTopicPartition::new(0),
        DescribedTopicPartition::new(crate::error::NOT_LEADER_OR_FOLLOWER),
    ];
    let missing =
        DescribedTopicPartitions::new("missing", crate::error::UNKNOWN_TOPIC_OR_PARTITION);
    let counts = DescribeTopicPartitionsResponse::new(vec![
        topic,
        missing,
        DescribedTopicPartitions::new("ok2", 0),
    ])
    .error_counts();
    assert_eq!(
        counts,
        HashMap::from([
            (0, 3),
            (crate::error::NOT_LEADER_OR_FOLLOWER, 1),
            (crate::error::UNKNOWN_TOPIC_OR_PARTITION, 1),
        ])
    );
}

#[test]
fn describe_topic_partitions_partition_to_topic_partition_info_matches_java() {
    // Java partitionToTopicPartitionInfo: leader is HashMap.get (null
    // when missing). Replica / ISR / ELR lists use getOrDefault with
    // Node(id, "", -1). JSON-default null ELR is empty.
    let leader = Node::new(1, "host", 9092, Some("r1".into()), false);
    let nodes = HashMap::from([(1, leader.clone())]);
    let partition = DescribedTopicPartition {
        error_code: 0,
        partition_index: 3,
        leader_id: 1,
        leader_epoch: 7,
        replica_nodes: vec![1, 2],
        isr_nodes: vec![1],
        eligible_leader_replicas: None,
        last_known_elr: Some(vec![2]),
        offline_replicas: Vec::new(),
    };
    let info =
        DescribeTopicPartitionsResponse::partition_to_topic_partition_info(&partition, &nodes);
    assert_eq!(info.partition(), 3);
    assert_eq!(info.leader(), Some(&leader));
    assert_eq!(info.replicas().len(), 2);
    assert_eq!(info.replicas().first(), Some(&leader));
    let placeholder = Node::new(2, "", -1, None, false);
    assert_eq!(info.replicas().get(1), Some(&placeholder));
    assert_eq!(info.isr(), std::slice::from_ref(&leader));
    assert!(info.elr().is_empty(), "null ELR maps to empty");
    assert_eq!(info.last_known_elr(), std::slice::from_ref(&placeholder));
    assert_eq!(
        info.to_string(),
        "(partition=3, leader=host:9092 (id: 1 rack: r1 isFenced: false), replicas=host:9092 (id: 1 rack: r1 isFenced: false), :-1 (id: 2 rack: null isFenced: false), isr=host:9092 (id: 1 rack: r1 isFenced: false), elr=, lastKnownElr=:-1 (id: 2 rack: null isFenced: false))"
    );
    let missing_leader = DescribedTopicPartition {
        leader_id: 9,
        ..partition.clone()
    };
    let no_leader =
        DescribeTopicPartitionsResponse::partition_to_topic_partition_info(&missing_leader, &nodes);
    assert_eq!(no_leader.leader(), None);
    assert!(
        no_leader
            .to_string()
            .starts_with("(partition=3, leader=null, replicas="),
        "{}",
        no_leader
    );
    let resp = DescribeTopicPartitionsResponse::new(vec![DescribedTopicPartitions {
        error_code: 0,
        name: Some("t".into()),
        topic_id: [0; 16],
        is_internal: false,
        partitions: vec![partition],
        topic_authorized_operations: AUTHORIZED_OPERATIONS_OMITTED,
    }]);
    let mut buf = BytesMut::new();
    encode_describe_topic_partitions_response(&mut buf, &resp).unwrap();
    let mut cur = &buf[..];
    let decoded = decode_describe_topic_partitions_response(&mut cur).unwrap();
    assert!(
        !cur.has_remaining(),
        "DescribeTopicPartitions partitionToTopicPartitionInfo leftover-empty; leftover {} bytes",
        cur.len()
    );
    let decoded_part = decoded
        .topics
        .first()
        .and_then(|topic| topic.partitions.first())
        .expect("one partition");
    let decoded_info =
        DescribeTopicPartitionsResponse::partition_to_topic_partition_info(decoded_part, &nodes);
    assert_eq!(decoded_info, info);
}

#[test]
fn describe_topic_partitions_error_response_matches_java() {
    // Java DescribeTopicPartitionsRequest.getErrorResponse: one topic
    // per request name, isInternal false, empty partitions. TopicId
    // zeros / TopicAuthorizedOperations omitted are JSON defaults.
    // Request ResponsePartitionLimit / Cursor are not copied. Throttle
    // is JSON default 0.
    let err = crate::error::UNKNOWN_TOPIC_OR_PARTITION;
    let empty = DescribeTopicPartitionsRequest::error_response(Vec::<String>::new(), err);
    assert!(empty.topics.is_empty(), "empty request copies no topics");
    assert!(empty.next_cursor.is_none(), "NextCursor stays omitted");
    let mut buf = BytesMut::new();
    encode_describe_topic_partitions_response(&mut buf, &empty).unwrap();
    let mut cur = &buf[..];
    assert_eq!(
        decode_describe_topic_partitions_response(&mut cur).unwrap(),
        empty
    );
    assert!(
        !cur.has_remaining(),
        "DescribeTopicPartitions empty getErrorResponse leftover-empty; leftover {} bytes",
        cur.len()
    );

    let one = DescribeTopicPartitionsRequest::error_response(["t"], err);
    assert_eq!(
        one,
        DescribeTopicPartitionsResponse::new(vec![DescribedTopicPartitions::new("t", err)])
    );
    assert!(!one.topics[0].is_internal);
    assert!(one.topics[0].partitions.is_empty());
    assert_eq!(one.topics[0].topic_id, [0; 16]);
    assert_eq!(
        one.topics[0].topic_authorized_operations,
        AUTHORIZED_OPERATIONS_OMITTED
    );
    buf.clear();
    encode_describe_topic_partitions_response(&mut buf, &one).unwrap();
    let mut cur = &buf[..];
    assert_eq!(
        decode_describe_topic_partitions_response(&mut cur).unwrap(),
        one
    );
    assert!(
        !cur.has_remaining(),
        "DescribeTopicPartitions one-topic getErrorResponse leftover-empty; leftover {} bytes",
        cur.len()
    );

    let two = DescribeTopicPartitionsRequest::error_response(["t", "t2"], err);
    assert_eq!(two.topics.len(), 2, "request names are copied");
    assert_eq!(two.topics[0].name.as_deref(), Some("t"));
    assert_eq!(two.topics[1].name.as_deref(), Some("t2"));
    assert!(
        two.topics.iter().all(|t| t.partitions.is_empty()),
        "getErrorResponse must not invent partitions"
    );
    buf.clear();
    encode_describe_topic_partitions_response(&mut buf, &two).unwrap();
    let mut cur = &buf[..];
    assert_eq!(
        decode_describe_topic_partitions_response(&mut cur).unwrap(),
        two
    );
    assert!(
        !cur.has_remaining(),
        "DescribeTopicPartitions two-topic getErrorResponse leftover-empty; leftover {} bytes",
        cur.len()
    );
}

#[test]
fn describe_topic_partitions_request_for_topic_names_matches_java() {
    // Java 4.0 DescribeTopicPartitionsRequest.Builder(List topics):
    // Topics from names; ResponsePartitionLimit stays JSON default
    // 2000; Cursor stays null. Official Java
    // DescribeTopicPartitionsRequest.Builder(List). Encode still
    // writes independently. This crate speaks 0. This is not
    // getErrorResponse.
    let (empty, empty_limit, empty_cursor) =
        DescribeTopicPartitionsRequest::for_topic_names(Vec::<String>::new());
    assert!(empty.is_empty(), "empty names is empty Topics");
    assert_eq!(empty_limit, 2000);
    assert!(empty_cursor.is_none(), "Cursor stays null");
    leftover_describe_topic_partitions_for_topic_names(&empty);

    let (one, one_limit, one_cursor) = DescribeTopicPartitionsRequest::for_topic_names(["t"]);
    assert_eq!(one, vec!["t".to_string()]);
    assert_eq!(one_limit, 2000);
    assert!(one_cursor.is_none(), "Cursor stays null");
    leftover_describe_topic_partitions_for_topic_names(&one);

    let (two, two_limit, two_cursor) = DescribeTopicPartitionsRequest::for_topic_names(["t", "t2"]);
    assert_eq!(two, vec!["t".to_string(), "t2".to_string()]);
    assert_eq!(two_limit, 2000);
    assert!(two_cursor.is_none(), "Cursor stays null");
    leftover_describe_topic_partitions_for_topic_names(&two);
}

#[test]
fn describe_topic_partitions_request_round_trips() {
    let topics = vec!["orders".to_string(), "payments".to_string()];
    let cursor = TopicPartitionCursor::new("orders", 1);
    for listed in [None, Some(&cursor)] {
        let mut buf = BytesMut::new();
        encode_describe_topic_partitions_request(&mut buf, &topics, 100, listed).unwrap();
        let mut cur = &buf[..];
        let (decoded, limit, got) = decode_describe_topic_partitions_request(&mut cur).unwrap();
        assert!(cur.is_empty());
        assert_eq!(decoded, topics);
        assert_eq!(limit, 100);
        assert_eq!(got.as_ref(), listed);
    }
}

#[test]
fn describe_topic_partitions_response_round_trips() {
    let response = DescribeTopicPartitionsResponse {
        throttle_time_ms: 12,
        topics: vec![DescribedTopicPartitions {
            error_code: 0,
            name: Some("orders".into()),
            topic_id: [0; 16],
            is_internal: false,
            partitions: vec![DescribedTopicPartition {
                error_code: 0,
                partition_index: 0,
                leader_id: 1,
                leader_epoch: 2,
                replica_nodes: vec![1, 2],
                isr_nodes: vec![1],
                eligible_leader_replicas: None,
                last_known_elr: Some(vec![2]),
                offline_replicas: vec![],
            }],
            topic_authorized_operations: 7,
        }],
        next_cursor: Some(TopicPartitionCursor::new("orders", 1)),
    };
    let mut buf = BytesMut::new();
    encode_describe_topic_partitions_response(&mut buf, &response).unwrap();
    let mut cur = &buf[..];
    let decoded = decode_describe_topic_partitions_response(&mut cur).unwrap();
    assert!(cur.is_empty());
    assert_eq!(decoded, response);
}

#[test]
fn describe_topic_partitions_v0_matches_kafka_protocol_0_18() {
    // Independent encode from kafka-protocol 0.18.0 (client encodes
    // the request; broker encodes the response). Apache JSON api 75
    // validVersions 0, flexibleVersions 0+, listeners broker only.
    // This crate targets v0 (VERSIONS.max). Not copied from
    // DeleteShareGroupOffsets / AlterShareGroupOffsets / ListGroups
    // (top-level ErrorCode at bytes 4-5), ShareGroupDescribe /
    // DescribeGroups / ConsumerGroupDescribe (first-group ErrorCode
    // at bytes 5-6), DeleteGroups (after GroupId at bytes 7-8),
    // DescribeShareGroupOffsets (first-group after GroupId and
    // Topics at bytes 8-9), or DescribeProducers (first-partition
    // ErrorCode at bytes 12-13).
    const REQ: &[u8] = &[0x02, 0x02, 0x74, 0x00, 0x00, 0x00, 0x07, 0xd0, 0xff, 0x00];
    const RESP_29: &[u8] = &[
        0x00, 0x00, 0x00, 0x00, 0x02, 0x00, 0x1d, 0x02, 0x74, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00,
        0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x01, 0x80, 0x00, 0x00,
        0x00, 0x00, 0xff, 0x00,
    ];
    let mut buf = BytesMut::new();
    encode_describe_topic_partitions_request(&mut buf, &["t".into()], 2000, None).unwrap();
    assert_eq!(&buf[..], REQ);
    let resp = DescribeTopicPartitionsResponse::new(vec![DescribedTopicPartitions::new(
        "t",
        crate::error::TOPIC_AUTHORIZATION_FAILED,
    )]);
    buf.clear();
    encode_describe_topic_partitions_response(&mut buf, &resp).unwrap();
    assert_eq!(&buf[..], RESP_29);
}

#[test]
fn describe_topic_partitions_v0_roundtrip_is_leftover_empty() {
    let topics = vec!["t".into(), "t2".into()];
    let cursor = TopicPartitionCursor::new("t", 3);
    let mut buf = BytesMut::new();
    encode_describe_topic_partitions_request(&mut buf, &topics, 2000, Some(&cursor)).unwrap();
    let mut cur = &buf[..];
    assert_eq!(
        decode_describe_topic_partitions_request(&mut cur).unwrap(),
        (topics, 2000, Some(cursor.clone()))
    );
    assert!(
        !cur.has_remaining(),
        "DescribeTopicPartitions v0 request must be leftover-empty"
    );

    let resp = DescribeTopicPartitionsResponse {
        throttle_time_ms: 0,
        topics: vec![DescribedTopicPartitions {
            error_code: 0,
            name: Some("t".into()),
            topic_id: [0; 16],
            is_internal: false,
            partitions: vec![DescribedTopicPartition {
                error_code: 0,
                partition_index: 0,
                leader_id: 1,
                leader_epoch: 0,
                replica_nodes: vec![1],
                isr_nodes: vec![1],
                eligible_leader_replicas: None,
                last_known_elr: None,
                offline_replicas: Vec::new(),
            }],
            topic_authorized_operations: AUTHORIZED_OPERATIONS_OMITTED,
        }],
        next_cursor: Some(cursor),
    };
    buf.clear();
    encode_describe_topic_partitions_response(&mut buf, &resp).unwrap();
    let mut cur = &buf[..];
    assert_eq!(
        decode_describe_topic_partitions_response(&mut cur).unwrap(),
        resp
    );
    assert!(
        !cur.has_remaining(),
        "DescribeTopicPartitions v0 response must be leftover-empty"
    );
}

#[test]
fn describe_topic_partitions_first_topic_error_code_is_at_bytes_5_6() {
    // Official v0 body: throttle INT32, compact Topics, then each
    // topic starts with ErrorCode INT16. There is no top-level
    // ErrorCode. Measured independently from Apache
    // DescribeTopicPartitionsResponse.json and a kafka-protocol
    // 0.18.0 broker encode (`features = ["broker"]`) on leftover-
    // empty fixture topic "t" (empty Partitions). Do not assume
    // bytes 4-5 from DeleteShareGroupOffsets / AlterShareGroupOffsets
    // / ListGroups, bytes 5-6 from ShareGroupDescribe /
    // DescribeGroups / ConsumerGroupDescribe, bytes 7-8 from
    // DeleteGroups after GroupId, bytes 8-9 from
    // DescribeShareGroupOffsets first-group, or bytes 12-13 from
    // DescribeProducers. The first ErrorCode is this first-topic
    // INT16. First-partition ErrorCode (bytes 27-28 when leftover-
    // empty partition 0 is present) is not the first ErrorCode.
    let resp = DescribeTopicPartitionsResponse::new(vec![DescribedTopicPartitions::new(
        "t",
        crate::error::TOPIC_AUTHORIZATION_FAILED,
    )]);
    let mut buf = BytesMut::new();
    encode_describe_topic_partitions_response(&mut buf, &resp).unwrap();
    let b4 = buf.get(4).copied().unwrap();
    let b5 = buf.get(5).copied().unwrap();
    let b6 = buf.get(6).copied().unwrap();
    assert_ne!(
        i16::from_be_bytes([b4, b5]),
        crate::error::TOPIC_AUTHORIZATION_FAILED,
        "v0 ErrorCode is not a top-level field at bytes 4-5"
    );
    assert_eq!(
        i16::from_be_bytes([b5, b6]),
        crate::error::TOPIC_AUTHORIZATION_FAILED,
        "v0 first-topic ErrorCode must be the INT16 at bytes 5-6"
    );
    let b7 = buf.get(7).copied().unwrap();
    let b8 = buf.get(8).copied().unwrap();
    assert_ne!(
        i16::from_be_bytes([b7, b8]),
        crate::error::TOPIC_AUTHORIZATION_FAILED,
        "v0 ErrorCode is not at DeleteGroups after-GroupId bytes 7-8"
    );
    let b8b = buf.get(8).copied().unwrap();
    let b9 = buf.get(9).copied().unwrap();
    assert_ne!(
        i16::from_be_bytes([b8b, b9]),
        crate::error::TOPIC_AUTHORIZATION_FAILED,
        "v0 ErrorCode is not at DescribeShareGroupOffsets first-group bytes 8-9"
    );
    let b12 = buf.get(12).copied().unwrap();
    let b13 = buf.get(13).copied().unwrap();
    assert_ne!(
        i16::from_be_bytes([b12, b13]),
        crate::error::TOPIC_AUTHORIZATION_FAILED,
        "v0 ErrorCode is not at DescribeProducers first-partition bytes 12-13"
    );
    let mut cur = &buf[..];
    assert_eq!(
        decode_describe_topic_partitions_response(&mut cur).unwrap(),
        resp
    );
    assert!(
        !cur.has_remaining(),
        "DescribeTopicPartitions v0 ErrorCode body must be leftover-empty"
    );

    let with_part = DescribeTopicPartitionsResponse::new(vec![DescribedTopicPartitions {
        error_code: crate::error::TOPIC_AUTHORIZATION_FAILED,
        name: Some("t".into()),
        topic_id: [0; 16],
        is_internal: false,
        partitions: vec![DescribedTopicPartition::new(
            crate::error::UNKNOWN_TOPIC_OR_PARTITION,
        )],
        topic_authorized_operations: AUTHORIZED_OPERATIONS_OMITTED,
    }]);
    buf.clear();
    encode_describe_topic_partitions_response(&mut buf, &with_part).unwrap();
    let b5 = buf.get(5).copied().unwrap();
    let b6 = buf.get(6).copied().unwrap();
    assert_eq!(
        i16::from_be_bytes([b5, b6]),
        crate::error::TOPIC_AUTHORIZATION_FAILED,
        "v0 first ErrorCode stays the first-topic INT16 at bytes 5-6"
    );
    let b27 = buf.get(27).copied().unwrap();
    let b28 = buf.get(28).copied().unwrap();
    assert_eq!(
        i16::from_be_bytes([b27, b28]),
        crate::error::UNKNOWN_TOPIC_OR_PARTITION,
        "v0 first-partition ErrorCode is the INT16 at bytes 27-28 and is not the first ErrorCode"
    );
    let mut cur = &buf[..];
    assert_eq!(
        decode_describe_topic_partitions_response(&mut cur).unwrap(),
        with_part
    );
    assert!(
        !cur.has_remaining(),
        "DescribeTopicPartitions v0 first-partition body must be leftover-empty"
    );
}

#[test]
fn describe_topic_partitions_response_throttle_time_ms_matches_java() {
    // Kafka 4.0.0 DescribeTopicPartitionsResponse.json ThrottleTimeMs
    // is versions 0+ (INT32 on the spoken v0; ignorable). Official
    // Java DescribeTopicPartitionsRequest.getErrorResponse /
    // DescribeTopicPartitionsResponse.prepareResponse /
    // DescribeTopicPartitionsResponse.throttleTimeMs set / read it.
    // Encode writes DescribeTopicPartitionsResponse.throttle_time_ms
    // (JSON default 0; DescribeTopicPartitionsResponse::new and
    // DescribeTopicPartitionsRequest::error_response fill 0). This
    // crate speaks v0 only. This is not ListConfigResources
    // ThrottleTimeMs.
    let zero = DescribeTopicPartitionsRequest::error_response(
        ["t"],
        crate::error::TOPIC_AUTHORIZATION_FAILED,
    );
    let mut with = zero.clone();
    with.throttle_time_ms = 3_600_000;
    let mut buf = BytesMut::new();
    encode_describe_topic_partitions_response(&mut buf, &with).unwrap();
    let mut cur = buf.as_ref();
    let got = decode_describe_topic_partitions_response(&mut cur).unwrap();
    assert_eq!(got, with);
    assert_eq!(got.throttle_time_ms, 3_600_000);
    assert!(
        cur.is_empty(),
        "DescribeTopicPartitions v0 ThrottleTimeMs leftover-empty"
    );

    let mut with_buf = BytesMut::new();
    encode_describe_topic_partitions_response(&mut with_buf, &with).unwrap();
    let mut zero_buf = BytesMut::new();
    encode_describe_topic_partitions_response(&mut zero_buf, &zero).unwrap();
    assert_ne!(
        &with_buf[..],
        &zero_buf[..],
        "v0 ThrottleTimeMs is not always the JSON default 0"
    );
    assert_eq!(
        zero.throttle_time_ms, 0,
        "DescribeTopicPartitionsRequest::error_response still fills ThrottleTimeMs 0"
    );
}
