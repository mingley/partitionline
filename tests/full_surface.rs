//! Mock-broker coverage of produce, fetch, SASL, admin, and compression.
#![expect(
    unused_results,
    reason = "tests often discard RecordMetadata and admin delete results"
)]
#![expect(
    clippy::let_underscore_must_use,
    reason = "tests discard admin delete results"
)]

mod common;

use partitionline::protocol::admin::DeleteRecordsRequest;
use partitionline::protocol::api_keys::{
    ALTER_CLIENT_QUOTAS, ALTER_CONFIGS, ALTER_PARTITION_REASSIGNMENTS, ALTER_REPLICA_LOG_DIRS,
    ALTER_USER_SCRAM_CREDENTIALS, API_VERSIONS, CONSUMER_GROUP_DESCRIBE, CONSUMER_GROUP_HEARTBEAT,
    CREATE_ACLS, CREATE_DELEGATION_TOKEN, CREATE_PARTITIONS, CREATE_TOPICS, DELETE_ACLS,
    DELETE_GROUPS, DELETE_RECORDS, DELETE_TOPICS, DESCRIBE_ACLS, DESCRIBE_CLIENT_QUOTAS,
    DESCRIBE_CLUSTER, DESCRIBE_CONFIGS, DESCRIBE_DELEGATION_TOKEN, DESCRIBE_GROUPS,
    DESCRIBE_LOG_DIRS, DESCRIBE_PRODUCERS, DESCRIBE_TOPIC_PARTITIONS, DESCRIBE_TRANSACTIONS,
    DESCRIBE_USER_SCRAM_CREDENTIALS, END_TXN, EXPIRE_DELEGATION_TOKEN, FIND_COORDINATOR, HEARTBEAT,
    INCREMENTAL_ALTER_CONFIGS, JOIN_GROUP, LEAVE_GROUP, LIST_CONFIG_RESOURCES, LIST_GROUPS,
    LIST_PARTITION_REASSIGNMENTS, LIST_TRANSACTIONS, METADATA, OFFSET_COMMIT, OFFSET_DELETE,
    OFFSET_FETCH, OFFSET_FOR_LEADER_EPOCH, PRODUCE, RENEW_DELEGATION_TOKEN, SASL_AUTHENTICATE,
    SASL_HANDSHAKE, SHARE_ACKNOWLEDGE, SHARE_FETCH, SHARE_GROUP_DESCRIBE, SHARE_GROUP_HEARTBEAT,
    SYNC_GROUP, TXN_OFFSET_COMMIT, UNREGISTER_BROKER, UPDATE_FEATURES,
};
use partitionline::protocol::group::{COORDINATOR_GROUP, COORDINATOR_TRANSACTION};
use partitionline::{
    error, AbortTransactionSpec, AcknowledgeType, AclBinding, AclBindingFilter, AclCreationResult,
    AclResourceType, Admin, AdminConfig, AlterConfig, AlterConfigOpType,
    AlterReplicaLogDirsDirectory, AlterReplicaLogDirsRequest, AlterReplicaLogDirsTopic,
    AlterShareGroupOffsetsTopic, AssignReplicasToDirsDirectory, AssignReplicasToDirsPartition,
    AssignReplicasToDirsRequest, AssignReplicasToDirsTopic, ClientQuotaAlteration,
    ClientQuotaEntity, ClientQuotaFilter, ClientQuotaFilterComponent, ClientQuotaOp, Compression,
    Config, ConfigEntry, ConfigReplacement, ConfigResource, ConfigResourceType,
    ConfigResourceUpdate, ConfigSource, ConfigType, Consumer, ConsumerConfig, ConsumerGroup,
    CreatableRenewer, CreateDelegationTokenRequest, DeleteShareGroupOffsetsTopic, DeletedRecords,
    DescribableLogDirTopic, DescribeClusterBroker, DescribeDelegationTokenOwner,
    DescribeDelegationTokenRequest, DescribeLogDirsRequest, DescribeShareGroupOffsetsGroup,
    EndpointType, Error, ExpireDelegationTokenRequest, FeatureUpdate, GroupProtocol, GroupState,
    GroupType, IsolationLevel, ListConsumerGroupOffsetsSpec, NewPartitionReassignment,
    NewPartitions, NewTopic, Node, OffsetAndMetadata, OffsetSpec, OidcConfig, OngoingReassignment,
    PartitionReassignment, ProduceRecord, Producer, ProducerConfig, RecordBatch, RecordsToDelete,
    RenewDelegationTokenRequest, ReplicaLogDirInfo, ScramMechanism, ShareGroup,
    ShareRequestMetadata, TimestampType, TopicCollection, TopicPartition, TopicPartitionReplica,
    TransactionState, TransactionTopic, UpgradeType, UserScramCredentialAlteration,
    UserScramCredentialDeletion, UserScramCredentialUpsertion, Uuid, AUTHORIZED_OPERATIONS_OMITTED,
    CONFIG_RESOURCE_CLIENT_METRICS, DEFAULT_LEAVE_GROUP_REASON, EARLIEST_TIMESTAMP,
    LATEST_TIMESTAMP, SCRAM_SHA_256, SCRAM_SHA_512,
};
use std::time::{Duration, Instant};

#[tokio::test]
async fn try_send_flush_writes_record() {
    let mock = common::Mock::start().await;
    let mut pcfg = ProducerConfig::bootstrap([mock.addr.clone()]);
    pcfg.linger = Duration::ZERO;
    let producer = Producer::new(pcfg).await.unwrap();
    assert_eq!(
        mock.last_api_versions_version(),
        Some(4),
        "Producer must prefer ApiVersions v4 when the broker advertises it"
    );
    let rec = ProduceRecord::to("t").value(&b"try-send"[..]);
    let deadline = std::time::Instant::now() + Duration::from_secs(2);
    loop {
        match producer.try_send(rec.clone()) {
            Ok(()) => break,
            Err(Error::QueueFull) => {
                assert!(
                    std::time::Instant::now() < deadline,
                    "try_send never left QueueFull"
                );
                tokio::task::yield_now().await;
            }
            Err(e) => panic!("try_send: {e}"),
        }
    }
    producer.flush().await.unwrap();
    assert_eq!(
        mock.last_produce_version(),
        Some(12),
        "Producer must prefer Produce v12 when the broker advertises it"
    );
    producer.close().await.unwrap();
    let mut ccfg = ConsumerConfig::bootstrap([mock.addr.clone()]);
    ccfg.max_wait_ms = 10;
    let mut consumer = Consumer::new(ccfg).await.unwrap();
    consumer.assign("t", 0, 0).await.unwrap();
    let recs = consumer.fetch().await.unwrap();
    assert_eq!(recs[0].value.as_deref(), Some(&b"try-send"[..]));
    assert_eq!(recs[0].timestamp_type(), TimestampType::CreateTime);
    assert_eq!(recs[0].timestamp_type, TimestampType::CreateTime);
}

#[tokio::test]
async fn api_versions_retries_v3_on_unsupported_version() {
    let mock = common::Mock::start().await;
    mock.set_api_max(API_VERSIONS, 3);
    let mut pcfg = ProducerConfig::bootstrap([mock.addr.clone()]);
    pcfg.linger = Duration::ZERO;
    let producer = Producer::new(pcfg).await.unwrap();
    assert_eq!(
        mock.api_versions_versions(),
        vec![4, 3],
        "KIP-511 retries ApiVersions at the advertised max"
    );
    assert_eq!(mock.last_api_versions_version(), Some(3));
    producer.close().await.unwrap();
}

#[tokio::test]
async fn api_versions_retries_v0_on_unsupported_version() {
    let mock = common::Mock::start().await;
    mock.set_api_max(API_VERSIONS, 0);
    let mut pcfg = ProducerConfig::bootstrap([mock.addr.clone()]);
    pcfg.linger = Duration::ZERO;
    let producer = Producer::new(pcfg).await.unwrap();
    assert_eq!(
        mock.api_versions_versions(),
        vec![4, 0],
        "KIP-511 falls back to v0 when the advertised max is 0"
    );
    assert_eq!(mock.last_api_versions_version(), Some(0));
    producer.close().await.unwrap();
}

#[tokio::test]
async fn metadata_negotiates_v13_when_advertised() {
    let mock = common::Mock::start().await;
    let mut pcfg = ProducerConfig::bootstrap([mock.addr.clone()]);
    pcfg.linger = Duration::ZERO;
    let producer = Producer::new(pcfg).await.unwrap();
    let md = producer
        .send(ProduceRecord::to("t").value(&b"md13"[..]))
        .await
        .unwrap();
    assert_eq!(md.serialized_key_size(), -1);
    assert_eq!(md.serialized_value_size(), 4);
    assert!(md.has_timestamp());
    assert_eq!(md.to_string(), format!("t-0@{}", md.offset()));
    assert_eq!(
        mock.last_metadata_version(),
        Some(13),
        "Producer must prefer Metadata v13 when the broker advertises it"
    );
    producer.close().await.unwrap();

    let mock = common::Mock::start().await;
    mock.set_api_max(METADATA, 12);
    let mut pcfg = ProducerConfig::bootstrap([mock.addr.clone()]);
    pcfg.linger = Duration::ZERO;
    let producer = Producer::new(pcfg).await.unwrap();
    producer
        .send(ProduceRecord::to("t").value(&b"md12"[..]))
        .await
        .unwrap();
    assert_eq!(
        mock.last_metadata_version(),
        Some(12),
        "client must speak Metadata v12 when the broker max is 12"
    );
    producer.close().await.unwrap();
}

#[tokio::test]
async fn fetch_uses_base_offset_plus_record_delta() {
    let mock = common::Mock::start().await;
    let mut pcfg = ProducerConfig::bootstrap([mock.addr.clone()]);
    pcfg.linger = Duration::ZERO;
    let producer = Producer::new(pcfg).await.unwrap();
    for value in [b"a" as &[u8], b"b", b"c"] {
        producer
            .send(ProduceRecord::to("t").value(value))
            .await
            .unwrap();
    }
    producer.close().await.unwrap();

    let mut ccfg = ConsumerConfig::bootstrap([mock.addr.clone()]);
    ccfg.max_wait_ms = 10;
    let mut consumer = Consumer::new(ccfg).await.unwrap();
    consumer.assign("t", 0, 0).await.unwrap();
    let recs = consumer.fetch().await.unwrap();
    let offsets: Vec<i64> = recs.iter().map(|r| r.offset).collect();
    assert_eq!(offsets, vec![0, 1, 2]);
    assert_eq!(
        recs.iter()
            .map(|r| r.value.as_deref().unwrap())
            .collect::<Vec<_>>(),
        [b"a" as &[u8], b"b", b"c"]
    );
    assert_eq!(consumer.positions(), vec![(TopicPartition::new("t", 0), 3)]);

    consumer.seek("t", 0, 1).unwrap();
    let recs = consumer.fetch().await.unwrap();
    assert_eq!(
        recs.iter().map(|r| r.offset).collect::<Vec<_>>(),
        vec![1, 2]
    );
    assert_eq!(consumer.positions(), vec![(TopicPartition::new("t", 0), 3)]);
}

async fn try_send_n(producer: &Producer, n: usize, value: &'static [u8]) {
    let mut queued = 0usize;
    let deadline = std::time::Instant::now() + Duration::from_secs(2);
    while queued < n {
        match producer.try_send(ProduceRecord::to("t").value(value)) {
            Ok(()) => queued += 1,
            Err(Error::QueueFull) => {
                assert!(
                    std::time::Instant::now() < deadline,
                    "try_send never left QueueFull"
                );
                tokio::task::yield_now().await;
            }
            Err(e) => panic!("try_send: {e}"),
        }
    }
}

#[tokio::test]
async fn try_send_follows_moved_leader() {
    let mock = common::Mock::start_two_node().await;
    let mut pcfg = ProducerConfig::bootstrap([mock.addr.clone()]);
    pcfg.linger = Duration::ZERO;
    let producer = Producer::new(pcfg).await.unwrap();

    const FIRST: usize = 8;
    const SECOND: usize = 8;
    const THIRD: usize = 8;

    try_send_n(&producer, FIRST, b"a").await;
    producer.flush().await.unwrap();
    assert_eq!(mock.log_len("t", 0), FIRST);
    let first_nodes = mock.produce_nodes();
    assert!(
        !first_nodes.is_empty() && first_nodes.iter().all(|&n| n == 2),
        "cache populate must produce to leader node 2, got {first_nodes:?}"
    );

    mock.set_partition_leader("t", 0, 1);

    try_send_n(&producer, SECOND, b"b").await;
    producer.flush().await.unwrap();
    assert_eq!(mock.log_len("t", 0), FIRST + SECOND);
    let after_move = mock.produce_nodes();
    assert!(
        after_move.contains(&1),
        "retry after leader move must land on node 1, got {after_move:?}"
    );

    let reqs_after_move = mock.produce_request_nodes().len();
    try_send_n(&producer, THIRD, b"c").await;
    producer.flush().await.unwrap();
    assert_eq!(mock.log_len("t", 0), FIRST + SECOND + THIRD);
    let later: Vec<i32> = mock
        .produce_request_nodes()
        .into_iter()
        .skip(reqs_after_move)
        .collect();
    assert!(
        !later.is_empty() && later.iter().all(|&n| n == 1),
        "try_send after FastRoute rebuild must hit new leader only, got {later:?}"
    );
    producer.close().await.unwrap();
}

#[tokio::test]
async fn produce_follows_node_endpoints_without_metadata() {
    let mock = common::Mock::start_two_node().await;
    mock.hide_broker_from_metadata(1);
    let mut pcfg = ProducerConfig::bootstrap([mock.addr.clone()]);
    pcfg.linger = Duration::ZERO;
    let producer = Producer::new(pcfg).await.unwrap();

    producer
        .send(ProduceRecord::to("t").value(&b"a"[..]))
        .await
        .unwrap();
    assert!(
        mock.produce_nodes().contains(&2),
        "first produce must land on Metadata leader node 2, got {:?}",
        mock.produce_nodes()
    );
    let after_first = mock.metadata_calls();

    mock.set_partition_leader("t", 0, 1);
    producer
        .send(ProduceRecord::to("t").value(&b"b"[..]))
        .await
        .unwrap();
    assert!(
        mock.produce_nodes().contains(&1),
        "NodeEndpoints must route produce to hidden broker 1, got {:?}",
        mock.produce_nodes()
    );
    assert_eq!(
        mock.metadata_calls(),
        after_first,
        "unknown CurrentLeader plus NodeEndpoints must skip Metadata"
    );
    producer.close().await.unwrap();
}

#[tokio::test]
async fn fetch_follows_node_endpoints_without_metadata() {
    let mock = common::Mock::start_two_node().await;
    mock.hide_broker_from_metadata(1);
    let mut pcfg = ProducerConfig::bootstrap([mock.addr.clone()]);
    pcfg.linger = Duration::ZERO;
    let producer = Producer::new(pcfg).await.unwrap();
    producer
        .send(ProduceRecord::to("t").value(&b"ne"[..]))
        .await
        .unwrap();
    producer.close().await.unwrap();

    let mut ccfg = ConsumerConfig::bootstrap([mock.addr.clone()]);
    ccfg.max_wait_ms = 10;
    let mut consumer = Consumer::new(ccfg).await.unwrap();
    consumer.assign("t", 0, 0).await.unwrap();
    let recs = consumer.fetch().await.unwrap();
    assert_eq!(recs[0].value.as_deref(), Some(&b"ne"[..]));
    assert!(
        mock.fetch_nodes().contains(&2),
        "first fetch must hit Metadata leader node 2, got {:?}",
        mock.fetch_nodes()
    );
    let after_first = mock.metadata_calls();

    mock.set_partition_leader("t", 0, 1);
    let _ = consumer.fetch().await.unwrap();
    assert!(
        mock.fetch_nodes().contains(&1),
        "NodeEndpoints must route fetch to hidden broker 1, got {:?}",
        mock.fetch_nodes()
    );
    assert_eq!(
        mock.metadata_calls(),
        after_first,
        "unknown CurrentLeader plus NodeEndpoints must skip Metadata"
    );
}

#[tokio::test]
async fn idempotent_produce_gets_pid_and_offset() {
    let mock = common::Mock::start().await;
    let mut pcfg = ProducerConfig::bootstrap([mock.addr.clone()]);
    pcfg.linger = Duration::ZERO;
    pcfg.enable_idempotence = true;
    let producer = Producer::new(pcfg).await.unwrap();
    let md = producer
        .send(ProduceRecord::to("t").value(&b"idem-hello"[..]))
        .await
        .unwrap();
    assert_eq!(md.offset, 0);
    producer.close().await.unwrap();
    let pid = mock.last_producer_id().expect("mock saw a produce batch");
    assert!(
        pid >= 0,
        "idempotent produce must set producer_id, got {pid}"
    );
    assert_ne!(pid, -1);
    assert_eq!(
        mock.last_init_producer_id_version(),
        Some(5),
        "Producer must prefer InitProducerId v5 when the broker advertises it"
    );
    assert_eq!(
        mock.last_init_producer_id_producer_id(),
        Some(RecordBatch::NO_PRODUCER_ID),
        "first InitProducerId must send ProducerId NO_PRODUCER_ID"
    );
    assert_eq!(
        mock.last_init_producer_id_producer_epoch(),
        Some(RecordBatch::NO_PRODUCER_EPOCH),
        "first InitProducerId must send ProducerEpoch NO_PRODUCER_EPOCH"
    );
}

#[tokio::test]
async fn idempotent_unknown_producer_id_bumps_epoch_and_retries() {
    let mock = common::Mock::start().await;
    mock.set_produce_error_times(error::UNKNOWN_PRODUCER_ID, 1);
    let mut pcfg = ProducerConfig::bootstrap([mock.addr.clone()]);
    pcfg.linger = Duration::ZERO;
    pcfg.enable_idempotence = true;
    let producer = Producer::new(pcfg).await.unwrap();
    let md = producer
        .send(ProduceRecord::to("t").value(&b"unk-pid"[..]))
        .await
        .unwrap();
    assert_eq!(md.offset, 0);
    assert_eq!(
        mock.last_produce_producer_epoch(),
        Some(1),
        "idempotent UNKNOWN_PRODUCER_ID must bump epoch locally and retry"
    );
    producer.close().await.unwrap();
}

#[tokio::test]
async fn idempotent_unknown_producer_id_repeated_errors_bump_each_time() {
    let mock = common::Mock::start().await;
    mock.set_produce_error_times(error::UNKNOWN_PRODUCER_ID, 3);
    let mut pcfg = ProducerConfig::bootstrap([mock.addr.clone()]);
    pcfg.linger = Duration::ZERO;
    pcfg.enable_idempotence = true;
    pcfg.retry_backoff = Duration::from_millis(20);
    pcfg.retry_backoff_max = Duration::from_millis(20);
    pcfg.delivery_timeout = Duration::from_secs(10);
    let producer = Producer::new(pcfg).await.unwrap();
    let pid = producer.__test_producer_id();
    let md = producer
        .send(
            ProduceRecord::to("t")
                .partition(0)
                .value(&b"unk-pid-x3"[..]),
        )
        .await
        .expect("repeated UNKNOWN_PRODUCER_ID must recover via local epoch bumps");
    assert_eq!(md.offset, 0);
    assert_eq!(
        mock.last_produce_producer_epoch(),
        Some(3),
        "three UNKNOWN_PRODUCER_ID errors must advance the epoch three times"
    );
    assert_eq!(
        mock.log_len("t", 0),
        1,
        "retried batch must be appended exactly once"
    );
    assert_eq!(
        mock.init_producer_id_nodes().len(),
        1,
        "local epoch bumps must not request a new producer identity"
    );
    let seqs = mock.produce_sequences();
    assert_eq!(
        seqs,
        vec![(pid, 3, 0, 1)],
        "only the successful attempt is recorded, with the bumped epoch"
    );
    producer.close().await.unwrap();
}

#[tokio::test]
async fn idempotent_unknown_producer_id_retained_batch_resequenced() {
    let mock = common::Mock::start().await;
    mock.set_produce_error_times(error::UNKNOWN_PRODUCER_ID, 1);
    let mut pcfg = ProducerConfig::bootstrap([mock.addr.clone()]);
    pcfg.linger = Duration::ZERO;
    pcfg.enable_idempotence = true;
    pcfg.connections = 1;
    pcfg.max_in_flight = 5;
    pcfg.retry_backoff = Duration::from_millis(20);
    pcfg.retry_backoff_max = Duration::from_millis(20);
    pcfg.delivery_timeout = Duration::from_secs(10);
    let producer = Producer::new(pcfg).await.unwrap();
    let pid = producer.__test_producer_id();

    // First send fires before the second is enqueued, so the second batch is
    // retained with an assigned sequence while the epoch bump happens.
    let p1 = producer.clone();
    let fut1 = tokio::spawn(async move {
        p1.send(
            ProduceRecord::to("t")
                .partition(0)
                .value(&b"retained-a"[..]),
        )
        .await
    });
    while mock.produce_request_nodes().is_empty() {
        tokio::time::sleep(Duration::from_millis(1)).await;
    }
    let p2 = producer.clone();
    let fut2 = tokio::spawn(async move {
        p2.send(
            ProduceRecord::to("t")
                .partition(0)
                .value(&b"retained-b"[..]),
        )
        .await
    });
    let (res1, res2) = tokio::join!(fut1, fut2);
    let md1 = res1.unwrap().expect("first retained batch must succeed");
    let md2 = res2.unwrap().expect("second retained batch must succeed");

    let mut offsets = [md1.offset, md2.offset];
    offsets.sort_unstable();
    assert_eq!(
        offsets,
        [0, 1],
        "both retained batches must land exactly once with distinct offsets, got [{md1}, {md2}]"
    );
    assert_eq!(
        mock.log_len("t", 0),
        2,
        "epoch recovery must not duplicate or drop the retained batch"
    );
    assert_eq!(
        mock.last_produce_producer_epoch(),
        Some(1),
        "recovery must use the bumped epoch"
    );
    // The failing batch retries under the new epoch with a re-assigned
    // sequence, so no attempt may reuse (epoch 1, seq 0) twice.
    let seqs = mock.produce_sequences();
    assert_eq!(
        seqs,
        vec![(pid, 1, 0, 1), (pid, 1, 1, 1)],
        "retained batch must be re-sequenced under the bumped epoch, got {seqs:?}"
    );
    producer.close().await.unwrap();
}

/// Send two one-record batches so the second is on the wire before the broker
/// answers the first with `code`.
async fn pipelined_pair(
    code: i16,
    idempotent: bool,
) -> (
    common::Mock,
    partitionline::Result<i64>,
    partitionline::Result<i64>,
) {
    let mock = common::Mock::start().await;
    mock.set_produce_delay(Duration::from_millis(100));
    mock.set_produce_error_times(code, 1);
    let mut pcfg = ProducerConfig::bootstrap([mock.addr.clone()]);
    pcfg.linger = Duration::ZERO;
    pcfg.enable_idempotence = idempotent;
    pcfg.connections = 1;
    pcfg.max_in_flight = 5;
    pcfg.retry_backoff = Duration::from_millis(20);
    pcfg.retry_backoff_max = Duration::from_millis(20);
    pcfg.delivery_timeout = Duration::from_secs(10);
    let producer = Producer::new(pcfg).await.unwrap();
    let send = |value: &'static [u8]| {
        let producer = producer.clone();
        tokio::spawn(async move {
            let record = ProduceRecord::to("t").partition(0).value(value);
            producer.send(record).await.map(|sent| sent.offset)
        })
    };
    let first = send(b"first");
    while mock.produce_request_nodes().is_empty() {
        tokio::time::sleep(Duration::from_millis(1)).await;
    }
    let second = send(b"second");
    let results = (first.await.unwrap(), second.await.unwrap());
    producer.close().await.unwrap_or(());
    (mock, results.0, results.1)
}

#[tokio::test]
async fn a_rejected_batch_does_not_fail_the_batch_behind_it() {
    let (mock, first, second) = pipelined_pair(error::INVALID_TOPIC_EXCEPTION, false).await;
    assert_eq!(
        first.unwrap_err().broker_code(),
        Some(error::INVALID_TOPIC_EXCEPTION)
    );
    assert_eq!(second.unwrap(), 0);
    assert_eq!(mock.log_len("t", 0), 1);
}

#[tokio::test]
async fn idempotent_batch_behind_a_retried_batch_is_not_failed() {
    for code in [error::NOT_ENOUGH_REPLICAS, error::UNKNOWN_PRODUCER_ID] {
        let (mock, first, second) = pipelined_pair(code, true).await;
        let mut offsets = [first.unwrap(), second.unwrap()];
        offsets.sort_unstable();
        assert_eq!(offsets, [0, 1], "after broker error {code}");
        assert_eq!(mock.log_len("t", 0), 2, "after broker error {code}");
    }
}

#[tokio::test]
async fn idempotent_batch_behind_a_failed_batch_is_sent_again() {
    let started = std::time::Instant::now();
    let (mock, first, second) = pipelined_pair(error::INVALID_TOPIC_EXCEPTION, true).await;
    assert_eq!(
        first.unwrap_err().broker_code(),
        Some(error::INVALID_TOPIC_EXCEPTION)
    );
    assert_eq!(second.unwrap(), 0);
    assert_eq!(mock.log_len("t", 0), 1);
    assert!(started.elapsed() < Duration::from_secs(5));
}

#[tokio::test]
async fn idempotent_unknown_producer_id_other_partition_progresses() {
    let mock = common::Mock::start_two_node().await;
    mock.set_topic_partitions("t", 2);
    let mut pcfg = ProducerConfig::bootstrap([mock.addr.clone()]);
    pcfg.linger = Duration::ZERO;
    pcfg.enable_idempotence = true;
    pcfg.retry_backoff = Duration::from_millis(20);
    pcfg.retry_backoff_max = Duration::from_millis(20);
    pcfg.delivery_timeout = Duration::from_secs(10);
    let producer = Producer::new(pcfg).await.unwrap();

    // Baseline on the untouched partition under the initial epoch.
    let base = producer
        .send(ProduceRecord::to("t").partition(1).value(&b"p1-base"[..]))
        .await
        .unwrap();
    assert_eq!(base.offset, 0);

    // The next failure restarts the partition it hits under a new epoch. Its
    // retry comes last, after the other partition's send.
    mock.set_produce_error_times(error::UNKNOWN_PRODUCER_ID, 1);
    let p0 = producer.clone();
    let f0 = tokio::spawn(async move {
        p0.send(ProduceRecord::to("t").partition(0).value(&b"p0-after"[..]))
            .await
    });
    let p1 = producer.clone();
    let f1 = tokio::spawn(async move {
        p1.send(ProduceRecord::to("t").partition(1).value(&b"p1-after"[..]))
            .await
    });
    let (r0, r1) = tokio::join!(f0, f1);
    let m0 = r0.unwrap().expect("partition 0 must recover");
    let m1 = r1.unwrap().expect("partition 1 must keep progressing");
    assert_eq!(m0.offset, 0);
    assert_eq!(m1.offset, 1);
    assert_eq!(mock.log_len("t", 0), 1);
    assert_eq!(mock.log_len("t", 1), 2);
    assert_eq!(
        mock.last_produce_producer_epoch(),
        Some(1),
        "the rejected partition must retry under the bumped epoch"
    );
    producer.close().await.unwrap();
}

#[tokio::test]
async fn idempotent_unknown_producer_id_after_lost_ack_still_recovers() {
    let mock = common::Mock::start().await;
    let mut pcfg = ProducerConfig::bootstrap([mock.addr.clone()]);
    pcfg.linger = Duration::ZERO;
    pcfg.enable_idempotence = true;
    pcfg.retry_backoff = Duration::from_millis(20);
    pcfg.retry_backoff_max = Duration::from_millis(20);
    pcfg.delivery_timeout = Duration::from_secs(10);
    let producer = Producer::new(pcfg).await.unwrap();
    let pid = producer.__test_producer_id();

    // Phase 1: response loss. The batch is appended before the response is
    // dropped, so the same-epoch retry dedups to the original offset.
    mock.set_produce_drop_response_times(1);
    let lost = producer
        .send(ProduceRecord::to("t").partition(0).value(&b"lost-ack"[..]))
        .await
        .expect("lost ack must recover via same-epoch retry");
    assert_eq!(lost.offset, 0);
    assert_eq!(mock.log_len("t", 0), 1);

    // Phase 2: the broker then forgets the producer id. Recovery bumps the
    // epoch and restarts sequences at zero; the post-bump batch must append
    // cleanly after the pre-bump history on the same producer.
    mock.set_produce_error_times(error::UNKNOWN_PRODUCER_ID, 1);
    let md = producer
        .send(
            ProduceRecord::to("t")
                .partition(0)
                .value(&b"after-unknown"[..]),
        )
        .await
        .expect("UNKNOWN_PRODUCER_ID after a lost ack must still recover");
    assert_eq!(md.offset, 1);
    assert_eq!(mock.log_len("t", 0), 2);
    assert_eq!(mock.last_produce_producer_epoch(), Some(1));
    let seqs = mock.produce_sequences();
    assert_eq!(
        seqs,
        vec![(pid, 0, 0, 1), (pid, 0, 0, 1), (pid, 1, 0, 1)],
        "lost-ack retry keeps (epoch 0, seq 0); post-bump batch restarts at seq 0, got {seqs:?}"
    );
    producer.close().await.unwrap();
}

/// A batch whose answer was lost must be retried under its own epoch and
/// sequence, or the broker stores it again. Another partition losing its
/// producer state must not change either.
#[tokio::test]
async fn unknown_producer_id_leaves_a_lost_ack_elsewhere_recognizable() {
    let mock = common::Mock::start().await;
    mock.set_topic_partitions("t", 2);
    let mut pcfg = ProducerConfig::bootstrap([mock.addr.clone()]);
    pcfg.linger = Duration::ZERO;
    pcfg.enable_idempotence = true;
    pcfg.connections = 2;
    pcfg.retry_backoff = Duration::from_millis(300);
    pcfg.retry_backoff_max = Duration::from_millis(300);
    let producer = Producer::new(pcfg).await.unwrap();
    let record = |partition| {
        ProduceRecord::to("t")
            .partition(partition)
            .value(&b"value"[..])
    };
    producer.send(record(0)).await.unwrap();
    producer.send(record(1)).await.unwrap();

    // Partition 0 is stored, but its answer never arrives.
    mock.set_produce_drop_response_times(1);
    let sender = producer.clone();
    let lost = tokio::spawn(async move { sender.send(record(0)).await });
    common::wait_pred("partition 0 stored the record", || {
        mock.log_len("t", 0) == 2
    })
    .await;

    // The broker forgets the producer on partition 1 before the retry.
    mock.set_produce_error_times(error::UNKNOWN_PRODUCER_ID, 1);
    producer.send(record(1)).await.unwrap();
    lost.await.unwrap().unwrap();

    let sent = mock.produce_sequences();
    assert_eq!(mock.log_len("t", 0), 2, "stored twice: {sent:?}");
    assert_eq!(mock.log_len("t", 1), 2);
    producer.close().await.unwrap();
}

/// Every batch in flight is rejected when the broker forgets the producer.
/// They must all be stored again, once, in order.
#[tokio::test]
async fn unknown_producer_id_keeps_batches_in_flight_in_order() {
    for batch_records in [1, 10] {
        let mock = common::Mock::start().await;
        let mut pcfg = ProducerConfig::bootstrap([mock.addr.clone()]);
        pcfg.linger = Duration::ZERO;
        pcfg.enable_idempotence = true;
        pcfg.connections = 1;
        pcfg.max_in_flight = 5;
        pcfg.batch_records = batch_records;
        let producer = Producer::new(pcfg).await.unwrap();
        let record = |n: u8| ProduceRecord::to("t").partition(0).value(vec![n]);
        let mut expected = 0;
        for _ in 0..4 {
            let sent = producer.send_all((0..100).map(record)).await.unwrap();
            let offsets: Vec<i64> = sent.iter().map(|md| md.offset).collect();
            let in_order: Vec<i64> = (expected..expected + 100).collect();
            assert_eq!(offsets, in_order, "{:?}", mock.produce_sequences());
            expected += 100;
            mock.forget_producers();
        }
        producer.close().await.unwrap();
    }
}

#[tokio::test]
async fn idempotent_epoch_exhaustion_renews_producer_identity() {
    let mock = common::Mock::start().await;
    let mut pcfg = ProducerConfig::bootstrap([mock.addr.clone()]);
    pcfg.linger = Duration::ZERO;
    pcfg.enable_idempotence = true;
    pcfg.retry_backoff = Duration::from_millis(20);
    pcfg.retry_backoff_max = Duration::from_millis(20);
    pcfg.delivery_timeout = Duration::from_secs(10);
    let producer = Producer::new(pcfg).await.unwrap();
    let old_pid = producer.__test_producer_id();
    assert!(old_pid >= 0);

    // Drive the epoch to exhaustion: no local bump can follow i16::MAX, so
    // recovery must request a brand-new producer identity instead.
    producer.__test_set_producer_epoch(i16::MAX);
    mock.set_produce_error_times(error::UNKNOWN_PRODUCER_ID, 1);
    let md = producer
        .send(
            ProduceRecord::to("t")
                .partition(0)
                .value(&b"epoch-exhausted"[..]),
        )
        .await
        .expect("i16::MAX epoch exhaustion must renew the producer identity");
    assert_eq!(md.offset, 0);
    assert_eq!(
        mock.init_producer_id_nodes().len(),
        2,
        "exhaustion must issue a second InitProducerId"
    );
    assert_eq!(
        mock.last_init_producer_id_producer_id(),
        Some(RecordBatch::NO_PRODUCER_ID),
        "exhaustion must request a new identity, not an epoch bump of the old one"
    );
    let new_pid = producer.__test_producer_id();
    assert_ne!(new_pid, old_pid, "exhaustion must rotate the producer id");
    assert_eq!(producer.__test_producer_epoch(), 0);
    assert_eq!(mock.last_produce_producer_epoch(), Some(0));
    assert_eq!(mock.log_len("t", 0), 1);

    // Sequences restart under the new identity and keep advancing.
    let md2 = producer
        .send(
            ProduceRecord::to("t")
                .partition(0)
                .value(&b"after-renew"[..]),
        )
        .await
        .unwrap();
    assert_eq!(md2.offset, 1);
    let seqs = mock.produce_sequences();
    assert_eq!(
        seqs,
        vec![(new_pid, 0, 0, 1), (new_pid, 0, 1, 1)],
        "sequences must restart at zero under the new identity, got {seqs:?}"
    );
    producer.close().await.unwrap();
}

#[tokio::test]
async fn transactional_abort_reinit_sends_last_pid_epoch() {
    let mock = common::Mock::start().await;
    mock.set_api_max(END_TXN, 4);
    let mut pcfg = ProducerConfig::bootstrap([mock.addr.clone()]);
    pcfg.linger = Duration::ZERO;
    pcfg.transactional_id = Some("tx-bump".into());
    let producer = Producer::new(pcfg).await.unwrap();
    assert_eq!(
        mock.last_init_producer_id_producer_id(),
        Some(RecordBatch::NO_PRODUCER_ID)
    );
    assert_eq!(
        mock.last_init_producer_id_producer_epoch(),
        Some(RecordBatch::NO_PRODUCER_EPOCH)
    );
    producer.begin_transaction().await.unwrap();
    mock.set_produce_error_times(error::UNKNOWN_PRODUCER_ID, 1);
    let err = producer
        .send(ProduceRecord::to("t").value(&b"fenced"[..]))
        .await
        .unwrap_err();
    assert_eq!(err.broker_code(), Some(error::UNKNOWN_PRODUCER_ID));
    producer.abort_transaction().await.unwrap();
    assert_eq!(
        mock.last_init_producer_id_producer_id(),
        Some(1000),
        "KIP-360 resume must send the last producer id, not -1"
    );
    assert_eq!(
        mock.last_init_producer_id_producer_epoch(),
        Some(0),
        "KIP-360 resume must send the last producer epoch"
    );
    assert_eq!(
        mock.last_end_txn_version(),
        Some(4),
        "test fixture advertises EndTxn max 4 so InitProducerId performs the bump"
    );
    producer.begin_transaction().await.unwrap();
    let md = producer
        .send(ProduceRecord::to("t").value(&b"after-bump"[..]))
        .await
        .unwrap();
    assert_eq!(md.offset, 0);
    assert_eq!(
        mock.last_produce_producer_epoch(),
        Some(1),
        "InitProducerId epoch bump must apply on the next Produce"
    );
    producer.abort_transaction().await.unwrap();
    producer.close().await.unwrap();
}

#[tokio::test]
async fn transactional_commit_after_unknown_pid_still_fails() {
    let mock = common::Mock::start().await;
    let mut pcfg = ProducerConfig::bootstrap([mock.addr.clone()]);
    pcfg.linger = Duration::ZERO;
    pcfg.transactional_id = Some("tx-commit-fail".into());
    let producer = Producer::new(pcfg).await.unwrap();
    producer.begin_transaction().await.unwrap();
    mock.set_produce_error_times(error::UNKNOWN_PRODUCER_ID, 1);
    let err = producer
        .send(ProduceRecord::to("t").value(&b"fenced"[..]))
        .await
        .unwrap_err();
    assert_eq!(err.broker_code(), Some(error::UNKNOWN_PRODUCER_ID));
    let commit_err = producer.commit_transaction().await.unwrap_err();
    assert_eq!(
        commit_err.broker_code(),
        Some(error::UNKNOWN_PRODUCER_ID),
        "commit must still fail flush after a failed Produce; only abort ignores it"
    );
    producer.abort_transaction().await.unwrap();
    producer.close().await.unwrap();
}

#[tokio::test]
async fn transactional_fenced_produce_is_fatal_classic() {
    // Classic coordinator (EndTxn v4): PRODUCER_FENCED on Produce fences the
    // producer for good. Every transactional operation fails with the
    // remembered fencing error, no EndTxn is sent, and no local replacement
    // identity is invented.
    let mock = common::Mock::start().await;
    mock.set_api_max(END_TXN, 4);
    let mut pcfg = ProducerConfig::bootstrap([mock.addr.clone()]);
    pcfg.linger = Duration::ZERO;
    pcfg.transactional_id = Some("tx-fence-classic".into());
    let producer = Producer::new(pcfg).await.unwrap();
    producer.begin_transaction().await.unwrap();
    mock.set_produce_error_times(error::PRODUCER_FENCED, 1);
    let err = producer
        .send(ProduceRecord::to("t").value(&b"fenced"[..]))
        .await
        .unwrap_err();
    assert_eq!(
        err.broker_code(),
        Some(error::PRODUCER_FENCED),
        "got {err:?}"
    );
    assert_eq!(
        producer
            .commit_transaction()
            .await
            .unwrap_err()
            .broker_code(),
        Some(error::PRODUCER_FENCED),
        "commit on a fenced producer must fail"
    );
    assert_eq!(
        producer
            .begin_transaction()
            .await
            .unwrap_err()
            .broker_code(),
        Some(error::PRODUCER_FENCED),
        "begin on a fenced producer must fail"
    );
    assert_eq!(
        producer
            .send_offsets_to_transaction("g", [(TopicPartition::new("t", 0), 1)])
            .await
            .unwrap_err()
            .broker_code(),
        Some(error::PRODUCER_FENCED),
        "send_offsets on a fenced producer must fail"
    );
    assert_eq!(
        producer
            .abort_transaction()
            .await
            .unwrap_err()
            .broker_code(),
        Some(error::PRODUCER_FENCED),
        "even abort must fail once fenced (Java beginAbort)"
    );
    assert_eq!(
        producer
            .send(ProduceRecord::to("t").value(&b"late"[..]))
            .await
            .unwrap_err()
            .broker_code(),
        Some(error::PRODUCER_FENCED),
        "sends must fail fast once fenced"
    );
    assert_eq!(
        mock.end_txn_calls(),
        0,
        "a fenced producer must not send EndTxn"
    );
    assert_eq!(
        producer.__test_producer_epoch(),
        0,
        "fencing must not bump the epoch locally"
    );
    assert_eq!(
        mock.init_producer_id_nodes().len(),
        1,
        "fencing must not re-init or invent an identity"
    );
    assert_eq!(
        producer.close().await.unwrap_err().broker_code(),
        Some(error::PRODUCER_FENCED)
    );
}

#[tokio::test]
async fn transactional_fenced_produce_is_fatal_v2() {
    // Transaction V2 (EndTxn v5): fencing is still terminal. In particular
    // no EndTxn v5 runs, so the broker never hands this producer a recovery
    // identity either.
    let mock = common::Mock::start().await;
    let mut pcfg = ProducerConfig::bootstrap([mock.addr.clone()]);
    pcfg.linger = Duration::ZERO;
    pcfg.transactional_id = Some("tx-fence-v2".into());
    let producer = Producer::new(pcfg).await.unwrap();
    producer.begin_transaction().await.unwrap();
    mock.set_produce_error_times(error::PRODUCER_FENCED, 1);
    let err = producer
        .send(ProduceRecord::to("t").value(&b"fenced"[..]))
        .await
        .unwrap_err();
    assert_eq!(
        err.broker_code(),
        Some(error::PRODUCER_FENCED),
        "got {err:?}"
    );
    assert_eq!(
        producer
            .commit_transaction()
            .await
            .unwrap_err()
            .broker_code(),
        Some(error::PRODUCER_FENCED)
    );
    assert_eq!(
        producer
            .abort_transaction()
            .await
            .unwrap_err()
            .broker_code(),
        Some(error::PRODUCER_FENCED)
    );
    assert_eq!(
        producer
            .begin_transaction()
            .await
            .unwrap_err()
            .broker_code(),
        Some(error::PRODUCER_FENCED)
    );
    assert_eq!(
        mock.end_txn_calls(),
        0,
        "a fenced producer must not send EndTxn, not even v5"
    );
    assert_eq!(producer.__test_producer_epoch(), 0);
    assert_eq!(mock.init_producer_id_nodes().len(), 1);
    assert_eq!(
        producer.close().await.unwrap_err().broker_code(),
        Some(error::PRODUCER_FENCED)
    );
}

#[tokio::test]
async fn transactional_replacement_producer_fences_first() {
    // No forced errors: the mock broker assigns the same pid with a bumped
    // epoch to the second producer for one transactional.id and auto-fences
    // the stale identity, like a real broker. The fenced producer is
    // bricked; the replacement transacts normally.
    let mock = common::Mock::start().await;
    let mut acfg = ProducerConfig::bootstrap([mock.addr.clone()]);
    acfg.linger = Duration::ZERO;
    acfg.transactional_id = Some("tx-fence".into());
    let a = Producer::new(acfg).await.unwrap();
    assert_eq!(a.__test_producer_epoch(), 0);
    let a_pid = a.__test_producer_id();
    a.begin_transaction().await.unwrap();
    a.send(ProduceRecord::to("t").value(&b"a1"[..]))
        .await
        .unwrap();

    let mut bcfg = ProducerConfig::bootstrap([mock.addr.clone()]);
    bcfg.linger = Duration::ZERO;
    bcfg.transactional_id = Some("tx-fence".into());
    let b = Producer::new(bcfg).await.unwrap();
    assert_eq!(
        b.__test_producer_id(),
        a_pid,
        "replacement keeps the producer id"
    );
    assert_eq!(b.__test_producer_epoch(), 1, "replacement bumps the epoch");

    let err = a
        .send(ProduceRecord::to("t").value(&b"a2"[..]))
        .await
        .unwrap_err();
    assert_eq!(
        err.broker_code(),
        Some(error::PRODUCER_FENCED),
        "stale identity must be fenced by the broker"
    );
    assert_eq!(
        a.commit_transaction().await.unwrap_err().broker_code(),
        Some(error::PRODUCER_FENCED)
    );
    assert_eq!(
        a.abort_transaction().await.unwrap_err().broker_code(),
        Some(error::PRODUCER_FENCED)
    );
    assert_eq!(
        a.__test_producer_epoch(),
        0,
        "fenced producer keeps its stale epoch"
    );

    b.begin_transaction().await.unwrap();
    b.send(ProduceRecord::to("t").value(&b"b1"[..]))
        .await
        .unwrap();
    b.send_offsets_to_transaction("g-fence", [(TopicPartition::new("t", 0), 7)])
        .await
        .unwrap();
    b.commit_transaction().await.unwrap();
    assert_eq!(mock.committed_offset("g-fence", "t", 0), Some(7));
    assert_eq!(
        mock.log_len("t", 0),
        2,
        "a1 and b1 appended; the fenced a2 rejected"
    );
    assert_eq!(
        a.close().await.unwrap_err().broker_code(),
        Some(error::PRODUCER_FENCED)
    );
    b.close().await.unwrap();
}

#[tokio::test]
async fn transactional_abort_required_blocks_commit_until_abort_classic() {
    // Classic coordinator (EndTxn v4): UNKNOWN_PRODUCER_ID makes the
    // transaction abort-required. Commit/begin/send_offsets stay blocked
    // (stickily, without sending EndTxn) until abort; abort recovers via the
    // KIP-360 re-init with the last broker-authorized identity.
    let mock = common::Mock::start().await;
    mock.set_api_max(END_TXN, 4);
    mock.set_topic_partitions("t", 2);
    let mut pcfg = ProducerConfig::bootstrap([mock.addr.clone()]);
    pcfg.linger = Duration::ZERO;
    pcfg.transactional_id = Some("tx-abort-classic".into());
    let producer = Producer::new(pcfg).await.unwrap();
    producer.begin_transaction().await.unwrap();
    mock.set_produce_error_times(error::UNKNOWN_PRODUCER_ID, 1);
    let err = producer
        .send(ProduceRecord::to("t").partition(0).value(&b"lost"[..]))
        .await
        .unwrap_err();
    assert_eq!(
        err.broker_code(),
        Some(error::UNKNOWN_PRODUCER_ID),
        "got {err:?}"
    );
    assert_eq!(
        producer.__test_producer_epoch(),
        0,
        "no local epoch bump before abort"
    );
    assert_eq!(
        producer
            .commit_transaction()
            .await
            .unwrap_err()
            .broker_code(),
        Some(error::UNKNOWN_PRODUCER_ID),
        "commit must fail without sending EndTxn"
    );
    assert_eq!(
        producer
            .commit_transaction()
            .await
            .unwrap_err()
            .broker_code(),
        Some(error::UNKNOWN_PRODUCER_ID),
        "abort-required is sticky until abort"
    );
    assert_eq!(mock.end_txn_calls(), 0);
    assert_eq!(
        producer
            .begin_transaction()
            .await
            .unwrap_err()
            .broker_code(),
        Some(error::UNKNOWN_PRODUCER_ID),
        "begin must fail until abort"
    );
    assert_eq!(
        producer
            .send_offsets_to_transaction("g", [(TopicPartition::new("t", 0), 1)])
            .await
            .unwrap_err()
            .broker_code(),
        Some(error::UNKNOWN_PRODUCER_ID),
        "send_offsets must fail until abort"
    );
    // Sends stay legal in the still-open broker transaction (a fresh
    // partition has a fresh sequence; partition 0's sequence is consumed by
    // the failed batch).
    producer
        .send(
            ProduceRecord::to("t")
                .partition(1)
                .value(&b"still-open"[..]),
        )
        .await
        .unwrap();
    producer.abort_transaction().await.unwrap();
    assert_eq!(mock.end_txn_calls(), 1);
    assert_eq!(mock.last_end_txn_committed(), Some(false));
    assert_eq!(
        mock.last_init_producer_id_producer_id(),
        Some(1000),
        "KIP-360 resume must send the last producer id, not -1"
    );
    assert_eq!(
        mock.last_init_producer_id_producer_epoch(),
        Some(0),
        "KIP-360 resume must send the last producer epoch"
    );
    assert_eq!(
        producer.__test_producer_epoch(),
        1,
        "recovery identity comes from the broker re-init"
    );
    producer.begin_transaction().await.unwrap();
    producer
        .send(ProduceRecord::to("t").value(&b"after"[..]))
        .await
        .unwrap();
    assert_eq!(
        mock.last_produce_producer_epoch(),
        Some(1),
        "next transaction must produce with the bumped epoch"
    );
    producer.commit_transaction().await.unwrap();
    assert_eq!(mock.end_txn_calls(), 2);
    assert_eq!(mock.last_end_txn_committed(), Some(true));
    producer.close().await.unwrap();
}

#[tokio::test]
async fn transactional_abort_required_v2_recovers_without_reinit() {
    // Transaction V2: the abort-required state clears through the EndTxn v5
    // response identity. No InitProducerId re-init may follow.
    let mock = common::Mock::start().await;
    let mut pcfg = ProducerConfig::bootstrap([mock.addr.clone()]);
    pcfg.linger = Duration::ZERO;
    pcfg.transactional_id = Some("tx-abort-v2".into());
    let producer = Producer::new(pcfg).await.unwrap();
    producer.begin_transaction().await.unwrap();
    mock.set_produce_error_times(error::UNKNOWN_PRODUCER_ID, 1);
    let err = producer
        .send(ProduceRecord::to("t").value(&b"lost"[..]))
        .await
        .unwrap_err();
    assert_eq!(
        err.broker_code(),
        Some(error::UNKNOWN_PRODUCER_ID),
        "got {err:?}"
    );
    assert_eq!(
        producer
            .commit_transaction()
            .await
            .unwrap_err()
            .broker_code(),
        Some(error::UNKNOWN_PRODUCER_ID)
    );
    assert_eq!(mock.end_txn_calls(), 0);
    producer.abort_transaction().await.unwrap();
    assert_eq!(mock.end_txn_calls(), 1);
    assert_eq!(mock.last_end_txn_committed(), Some(false));
    assert_eq!(
        mock.init_producer_id_nodes().len(),
        1,
        "EndTxn v5 already bumped; no re-init may follow"
    );
    assert_eq!(
        producer.__test_producer_epoch(),
        1,
        "recovery identity comes from the EndTxn v5 response"
    );
    producer.begin_transaction().await.unwrap();
    producer
        .send(ProduceRecord::to("t").value(&b"after"[..]))
        .await
        .unwrap();
    assert_eq!(mock.last_produce_producer_epoch(), Some(1));
    producer.commit_transaction().await.unwrap();
    assert_eq!(mock.end_txn_calls(), 2);
    producer.close().await.unwrap();
}

#[tokio::test]
async fn transactional_fatal_produce_errors_fence_producer() {
    // INVALID_PRODUCER_ID_MAPPING and TRANSACTIONAL_ID_AUTHORIZATION_FAILED
    // on Produce are fatal (pinned Java maybeTransitionToErrorState), not
    // bump-recoverable: no re-init, no local epoch change, no EndTxn.
    for (code, tid) in [
        (error::INVALID_PRODUCER_ID_MAPPING, "tx-fatal-pid-mapping"),
        (
            error::TRANSACTIONAL_ID_AUTHORIZATION_FAILED,
            "tx-fatal-txn-auth",
        ),
    ] {
        let mock = common::Mock::start().await;
        let mut pcfg = ProducerConfig::bootstrap([mock.addr.clone()]);
        pcfg.linger = Duration::ZERO;
        pcfg.transactional_id = Some(tid.into());
        let producer = Producer::new(pcfg).await.unwrap();
        producer.begin_transaction().await.unwrap();
        mock.set_produce_error_times(code, 1);
        let err = producer
            .send(ProduceRecord::to("t").value(&b"fenced"[..]))
            .await
            .unwrap_err();
        assert_eq!(err.broker_code(), Some(code), "tid {tid}: {err:?}");
        assert_eq!(
            producer
                .commit_transaction()
                .await
                .unwrap_err()
                .broker_code(),
            Some(code),
            "tid {tid}"
        );
        assert_eq!(
            producer
                .abort_transaction()
                .await
                .unwrap_err()
                .broker_code(),
            Some(code),
            "tid {tid}"
        );
        assert_eq!(
            producer
                .begin_transaction()
                .await
                .unwrap_err()
                .broker_code(),
            Some(code),
            "tid {tid}"
        );
        assert_eq!(mock.end_txn_calls(), 0, "tid {tid}");
        assert_eq!(producer.__test_producer_epoch(), 0, "tid {tid}");
        assert_eq!(mock.init_producer_id_nodes().len(), 1, "tid {tid}");
        assert_eq!(
            producer.close().await.unwrap_err().broker_code(),
            Some(code)
        );
    }
}

#[tokio::test]
async fn transactional_commit_and_abort_require_open_transaction() {
    // Committing or aborting with no open transaction is a programming error:
    // fail locally without sending EndTxn (which the broker would reject with
    // INVALID_TXN_STATE and fence the producer).
    let mock = common::Mock::start().await;
    let mut pcfg = ProducerConfig::bootstrap([mock.addr.clone()]);
    pcfg.linger = Duration::ZERO;
    pcfg.transactional_id = Some("tx-naked".into());
    let producer = Producer::new(pcfg).await.unwrap();
    let err = producer.commit_transaction().await.unwrap_err();
    assert!(
        matches!(err, Error::Protocol(_)) && err.to_string().contains("no transaction in progress"),
        "commit without begin must fail locally, got {err:?}"
    );
    let err = producer.abort_transaction().await.unwrap_err();
    assert!(
        matches!(err, Error::Protocol(_)) && err.to_string().contains("no transaction in progress"),
        "abort without begin must fail locally, got {err:?}"
    );
    assert_eq!(mock.end_txn_calls(), 0);
    producer.begin_transaction().await.unwrap();
    producer
        .send(ProduceRecord::to("t").value(&b"v"[..]))
        .await
        .unwrap();
    producer.commit_transaction().await.unwrap();
    assert_eq!(mock.end_txn_calls(), 1);
    let err = producer.abort_transaction().await.unwrap_err();
    assert!(
        err.to_string().contains("no transaction in progress"),
        "abort after commit must fail locally, got {err:?}"
    );
    assert_eq!(mock.end_txn_calls(), 1);
    producer.close().await.unwrap();
}

#[tokio::test]
async fn transactional_end_txn_commit_loss_retries_to_single_outcome() {
    // The broker applies two EndTxn commits but both replies are lost, so the
    // first commit times out ambiguously. Retrying EndTxn is idempotent:
    // produced records and consumed offsets land in the single committed
    // outcome, never in two different outcomes.
    let mock = common::Mock::start().await;
    let mut pcfg = ProducerConfig::bootstrap([mock.addr.clone()]);
    pcfg.linger = Duration::ZERO;
    pcfg.request_timeout = Duration::from_millis(300);
    pcfg.transactional_id = Some("tx-loss-commit".into());
    let producer = Producer::new(pcfg).await.unwrap();
    producer.begin_transaction().await.unwrap();
    let md = producer
        .send(ProduceRecord::to("t").value(&b"v"[..]))
        .await
        .unwrap();
    assert_eq!(md.offset, 0);
    producer
        .send_offsets_to_transaction("g-loss", [(TopicPartition::new("t", 0), 9)])
        .await
        .unwrap();
    assert_eq!(mock.txn_pending_offsets_len(), 1);
    assert_eq!(
        mock.committed_offset("g-loss", "t", 0),
        None,
        "offsets stage until EndTxn commits"
    );
    mock.set_end_txn_drop_response_times(2);
    let err = producer.commit_transaction().await.unwrap_err();
    assert!(
        matches!(err, Error::Timeout | Error::Io(_)),
        "lost commit must surface transport ambiguity, got {err:?}"
    );
    producer.commit_transaction().await.unwrap();
    assert_eq!(
        mock.end_txn_calls(),
        3,
        "two applied-but-lost commits plus the retry"
    );
    assert_eq!(mock.last_end_txn_committed(), Some(true));
    assert_eq!(mock.log_len("t", 0), 1, "output committed once");
    assert_eq!(
        mock.committed_offset("g-loss", "t", 0),
        Some(9),
        "consumed offset committed in the same outcome"
    );
    assert_eq!(mock.txn_pending_offsets_len(), 0);
    producer.close().await.unwrap();
}

#[tokio::test]
async fn transactional_abort_after_ambiguous_commit_leaves_nothing() {
    // Both EndTxn commits are lost before reaching the broker, so the first
    // commit times out ambiguously. Aborting then discards the staged
    // offsets and the produced records together: neither is committed.
    let mock = common::Mock::start().await;
    let mut pcfg = ProducerConfig::bootstrap([mock.addr.clone()]);
    pcfg.linger = Duration::ZERO;
    pcfg.request_timeout = Duration::from_millis(300);
    pcfg.transactional_id = Some("tx-loss-abort".into());
    let producer = Producer::new(pcfg).await.unwrap();
    producer.begin_transaction().await.unwrap();
    let md = producer
        .send(ProduceRecord::to("t").value(&b"v"[..]))
        .await
        .unwrap();
    assert_eq!(md.offset, 0);
    producer
        .send_offsets_to_transaction("g-abort", [(TopicPartition::new("t", 0), 5)])
        .await
        .unwrap();
    assert_eq!(mock.txn_pending_offsets_len(), 1);
    mock.set_end_txn_drop_request_times(2);
    let err = producer.commit_transaction().await.unwrap_err();
    assert!(
        matches!(err, Error::Timeout | Error::Io(_)),
        "lost commit must surface transport ambiguity, got {err:?}"
    );
    producer.abort_transaction().await.unwrap();
    assert_eq!(mock.end_txn_calls(), 1, "only the abort reached the broker");
    assert_eq!(mock.last_end_txn_committed(), Some(false));
    assert_eq!(
        mock.committed_offset("g-abort", "t", 0),
        None,
        "staged offsets discarded with the abort"
    );
    assert_eq!(mock.txn_pending_offsets_len(), 0);
    assert!(
        mock.txn_aborted_records()
            .contains(&("t".to_string(), 0, 0)),
        "produced output aborted with the transaction: {:?}",
        mock.txn_aborted_records()
    );
    // The producer is fully recovered: the next transaction commits both.
    producer.begin_transaction().await.unwrap();
    producer
        .send(ProduceRecord::to("t").value(&b"v2"[..]))
        .await
        .unwrap();
    producer
        .send_offsets_to_transaction("g-abort", [(TopicPartition::new("t", 0), 6)])
        .await
        .unwrap();
    producer.commit_transaction().await.unwrap();
    assert_eq!(mock.end_txn_calls(), 2);
    assert_eq!(mock.committed_offset("g-abort", "t", 0), Some(6));
    producer.close().await.unwrap();
}

#[tokio::test]
async fn transactional_end_txn_errors_classified() {
    // UNKNOWN_PRODUCER_ID on EndTxn-commit is abortable: the commit fails,
    // the transaction stays open, and abort recovers (v2 applies the bump,
    // so no re-init follows). PRODUCER_FENCED is fatal.
    let mock = common::Mock::start().await;
    let mut pcfg = ProducerConfig::bootstrap([mock.addr.clone()]);
    pcfg.linger = Duration::ZERO;
    pcfg.transactional_id = Some("tx-endtxn-59".into());
    let producer = Producer::new(pcfg).await.unwrap();
    producer.begin_transaction().await.unwrap();
    producer
        .send(ProduceRecord::to("t").value(&b"v"[..]))
        .await
        .unwrap();
    mock.set_end_txn_error_times(error::UNKNOWN_PRODUCER_ID, 1);
    let err = producer.commit_transaction().await.unwrap_err();
    assert_eq!(
        err.broker_code(),
        Some(error::UNKNOWN_PRODUCER_ID),
        "got {err:?}"
    );
    assert_eq!(mock.end_txn_calls(), 1);
    assert_eq!(
        producer
            .commit_transaction()
            .await
            .unwrap_err()
            .broker_code(),
        Some(error::UNKNOWN_PRODUCER_ID),
        "failed commit leaves the transaction abort-required"
    );
    assert_eq!(mock.end_txn_calls(), 1, "blocked commit sends no EndTxn");
    producer.abort_transaction().await.unwrap();
    assert_eq!(mock.last_end_txn_committed(), Some(false));
    assert_eq!(
        mock.init_producer_id_nodes().len(),
        1,
        "EndTxn v5 already bumped; no re-init may follow"
    );
    producer.begin_transaction().await.unwrap();
    producer
        .send(ProduceRecord::to("t").value(&b"v2"[..]))
        .await
        .unwrap();
    producer.commit_transaction().await.unwrap();
    assert_eq!(mock.end_txn_calls(), 3);
    producer.close().await.unwrap();

    let mock = common::Mock::start().await;
    let mut pcfg = ProducerConfig::bootstrap([mock.addr.clone()]);
    pcfg.linger = Duration::ZERO;
    pcfg.transactional_id = Some("tx-endtxn-90".into());
    let producer = Producer::new(pcfg).await.unwrap();
    producer.begin_transaction().await.unwrap();
    producer
        .send(ProduceRecord::to("t").value(&b"v"[..]))
        .await
        .unwrap();
    mock.set_end_txn_error_times(error::PRODUCER_FENCED, 1);
    let err = producer.commit_transaction().await.unwrap_err();
    assert_eq!(
        err.broker_code(),
        Some(error::PRODUCER_FENCED),
        "got {err:?}"
    );
    assert_eq!(
        producer
            .abort_transaction()
            .await
            .unwrap_err()
            .broker_code(),
        Some(error::PRODUCER_FENCED),
        "EndTxn fencing is fatal: even abort fails"
    );
    assert_eq!(
        producer
            .begin_transaction()
            .await
            .unwrap_err()
            .broker_code(),
        Some(error::PRODUCER_FENCED)
    );
    assert_eq!(mock.end_txn_calls(), 1);
    producer.close().await.unwrap();
}

#[tokio::test]
async fn transactional_send_offsets_outside_transaction_rejected() {
    // Consumed offsets can only join the single outcome of the open broker
    // transaction: sending them with no transaction in progress fails
    // locally without a TxnOffsetCommit RPC.
    let mock = common::Mock::start().await;
    let mut pcfg = ProducerConfig::bootstrap([mock.addr.clone()]);
    pcfg.linger = Duration::ZERO;
    pcfg.transactional_id = Some("tx-offsets-outside".into());
    let producer = Producer::new(pcfg).await.unwrap();
    let err = producer
        .send_offsets_to_transaction("g", [(TopicPartition::new("t", 0), 1)])
        .await
        .unwrap_err();
    assert!(
        matches!(err, Error::Protocol(_)) && err.to_string().contains("no transaction in progress"),
        "got {err:?}"
    );
    assert_eq!(
        mock.txn_offset_commit_calls(),
        0,
        "no TxnOffsetCommit outside a transaction"
    );
    producer.begin_transaction().await.unwrap();
    producer.commit_transaction().await.unwrap();
    let err = producer
        .send_offsets_to_transaction("g", [(TopicPartition::new("t", 0), 2)])
        .await
        .unwrap_err();
    assert!(err.to_string().contains("no transaction in progress"));
    assert_eq!(mock.txn_offset_commit_calls(), 0);
    assert_eq!(
        mock.committed_offset("g", "t", 0),
        None,
        "rejected offsets never reach the broker"
    );
    producer.close().await.unwrap();
}

#[tokio::test]
async fn transactional_txn_offset_commit_errors_classified() {
    // GROUP_AUTHORIZATION_FAILED on TxnOffsetCommit is abortable: offsets
    // stay unstaged, commit is blocked, and abort recovers. PRODUCER_FENCED
    // is fatal.
    let mock = common::Mock::start().await;
    let mut pcfg = ProducerConfig::bootstrap([mock.addr.clone()]);
    pcfg.linger = Duration::ZERO;
    pcfg.transactional_id = Some("tx-toc-30".into());
    let producer = Producer::new(pcfg).await.unwrap();
    producer.begin_transaction().await.unwrap();
    producer
        .send(ProduceRecord::to("t").value(&b"v"[..]))
        .await
        .unwrap();
    mock.set_txn_offset_commit_error_times(error::GROUP_AUTHORIZATION_FAILED, 1);
    let err = producer
        .send_offsets_to_transaction("g-toc", [(TopicPartition::new("t", 0), 3)])
        .await
        .unwrap_err();
    assert_eq!(
        err.broker_code(),
        Some(error::GROUP_AUTHORIZATION_FAILED),
        "got {err:?}"
    );
    assert_eq!(
        producer
            .commit_transaction()
            .await
            .unwrap_err()
            .broker_code(),
        Some(error::GROUP_AUTHORIZATION_FAILED),
        "commit blocked until abort"
    );
    assert_eq!(mock.end_txn_calls(), 0);
    producer.abort_transaction().await.unwrap();
    assert_eq!(
        mock.committed_offset("g-toc", "t", 0),
        None,
        "failed offsets never staged"
    );
    producer.begin_transaction().await.unwrap();
    producer
        .send(ProduceRecord::to("t").value(&b"v2"[..]))
        .await
        .unwrap();
    producer
        .send_offsets_to_transaction("g-toc", [(TopicPartition::new("t", 0), 4)])
        .await
        .unwrap();
    producer.commit_transaction().await.unwrap();
    assert_eq!(mock.committed_offset("g-toc", "t", 0), Some(4));
    producer.close().await.unwrap();

    let mock = common::Mock::start().await;
    let mut pcfg = ProducerConfig::bootstrap([mock.addr.clone()]);
    pcfg.linger = Duration::ZERO;
    pcfg.transactional_id = Some("tx-toc-90".into());
    let producer = Producer::new(pcfg).await.unwrap();
    producer.begin_transaction().await.unwrap();
    producer
        .send(ProduceRecord::to("t").value(&b"v"[..]))
        .await
        .unwrap();
    mock.set_txn_offset_commit_error_times(error::PRODUCER_FENCED, 1);
    let err = producer
        .send_offsets_to_transaction("g-toc", [(TopicPartition::new("t", 0), 3)])
        .await
        .unwrap_err();
    assert_eq!(
        err.broker_code(),
        Some(error::PRODUCER_FENCED),
        "got {err:?}"
    );
    assert_eq!(
        producer
            .abort_transaction()
            .await
            .unwrap_err()
            .broker_code(),
        Some(error::PRODUCER_FENCED),
        "TxnOffsetCommit fencing is fatal"
    );
    assert_eq!(mock.end_txn_calls(), 0);
    producer.close().await.unwrap();
}

#[tokio::test]
async fn transactional_add_offsets_errors_classified_classic() {
    // Classic offsets path (TxnOffsetCommit v4 runs AddOffsetsToTxn first):
    // GROUP_AUTHORIZATION_FAILED is abortable and abort recovers through the
    // KIP-360 re-init; TRANSACTIONAL_ID_AUTHORIZATION_FAILED is fatal.
    let mock = common::Mock::start().await;
    mock.set_api_max(END_TXN, 4);
    mock.set_api_max(TXN_OFFSET_COMMIT, 4);
    let mut pcfg = ProducerConfig::bootstrap([mock.addr.clone()]);
    pcfg.linger = Duration::ZERO;
    pcfg.transactional_id = Some("tx-addoff-30".into());
    let producer = Producer::new(pcfg).await.unwrap();
    producer.begin_transaction().await.unwrap();
    mock.set_add_offsets_error_times(error::GROUP_AUTHORIZATION_FAILED, 1);
    let err = producer
        .send_offsets_to_transaction("g-addoff", [(TopicPartition::new("t", 0), 3)])
        .await
        .unwrap_err();
    assert_eq!(
        err.broker_code(),
        Some(error::GROUP_AUTHORIZATION_FAILED),
        "got {err:?}"
    );
    assert!(
        err.to_string().contains("AddOffsetsToTxn"),
        "classic path must send AddOffsetsToTxn, got {err:?}"
    );
    assert_eq!(
        producer
            .commit_transaction()
            .await
            .unwrap_err()
            .broker_code(),
        Some(error::GROUP_AUTHORIZATION_FAILED),
        "commit blocked until abort"
    );
    assert_eq!(mock.end_txn_calls(), 0);
    producer.abort_transaction().await.unwrap();
    assert_eq!(
        mock.committed_offset("g-addoff", "t", 0),
        None,
        "failed offsets never staged"
    );
    producer.begin_transaction().await.unwrap();
    producer
        .send_offsets_to_transaction("g-addoff", [(TopicPartition::new("t", 0), 4)])
        .await
        .unwrap();
    assert!(
        mock.last_add_offsets_to_txn_version().is_some(),
        "classic recovery path must send AddOffsetsToTxn"
    );
    producer.commit_transaction().await.unwrap();
    assert_eq!(mock.committed_offset("g-addoff", "t", 0), Some(4));
    producer.close().await.unwrap();

    let mock = common::Mock::start().await;
    mock.set_api_max(END_TXN, 4);
    mock.set_api_max(TXN_OFFSET_COMMIT, 4);
    let mut pcfg = ProducerConfig::bootstrap([mock.addr.clone()]);
    pcfg.linger = Duration::ZERO;
    pcfg.transactional_id = Some("tx-addoff-53".into());
    let producer = Producer::new(pcfg).await.unwrap();
    producer.begin_transaction().await.unwrap();
    mock.set_add_offsets_error_times(error::TRANSACTIONAL_ID_AUTHORIZATION_FAILED, 1);
    let err = producer
        .send_offsets_to_transaction("g-addoff", [(TopicPartition::new("t", 0), 3)])
        .await
        .unwrap_err();
    assert_eq!(
        err.broker_code(),
        Some(error::TRANSACTIONAL_ID_AUTHORIZATION_FAILED)
    );
    assert_eq!(
        producer
            .abort_transaction()
            .await
            .unwrap_err()
            .broker_code(),
        Some(error::TRANSACTIONAL_ID_AUTHORIZATION_FAILED),
        "AddOffsetsToTxn auth failure is fatal"
    );
    assert_eq!(mock.end_txn_calls(), 0);
    assert_eq!(producer.__test_producer_epoch(), 0);
    producer.close().await.unwrap();
}

#[tokio::test]
async fn idempotent_unkeyed_multi_conn_stays_in_order() {
    let mock = common::Mock::start().await;
    let mut pcfg = ProducerConfig::bootstrap([mock.addr.clone()]);
    pcfg.linger = Duration::ZERO;
    pcfg.enable_idempotence = true;
    pcfg.connections = 8;
    let producer = Producer::new(pcfg).await.unwrap();
    const N: usize = 1024;
    let mut queued = 0usize;
    while queued < N {
        match producer.try_send(ProduceRecord::to("t").value(&b"seq"[..])) {
            Ok(()) => queued += 1,
            Err(Error::QueueFull) => tokio::task::yield_now().await,
            Err(e) => panic!("try_send: {e}"),
        }
    }
    producer.flush().await.unwrap();
    assert_eq!(
        mock.log_len("t", 0),
        N,
        "broker must append every record (error 45 means sequences arrived out of order)"
    );
    producer.close().await.unwrap();
}

#[tokio::test]
async fn idempotent_lost_ack_single_batch_retry_succeeds_without_duplicate() {
    let mock = common::Mock::start().await;
    mock.set_produce_drop_response_times(1);
    let mut pcfg = ProducerConfig::bootstrap([mock.addr.clone()]);
    pcfg.linger = Duration::ZERO;
    pcfg.enable_idempotence = true;
    pcfg.retry_backoff = Duration::from_millis(20);
    pcfg.retry_backoff_max = Duration::from_millis(20);
    pcfg.delivery_timeout = Duration::from_secs(5);
    let producer = Producer::new(pcfg).await.unwrap();

    let md = producer
        .send(
            ProduceRecord::to("t")
                .partition(0)
                .value(&b"lost-ack-one"[..]),
        )
        .await
        .expect("send must succeed on retry after lost ack");

    assert_eq!(md.topic.as_ref(), "t");
    assert_eq!(md.partition, 0);
    assert_eq!(md.offset, 0);

    // Verify broker log only contains the record once (no duplicate append)
    assert_eq!(
        mock.log_len("t", 0),
        1,
        "broker must not append the record twice upon retry"
    );

    // Verify proper PID, epoch, and sequence were used across attempts
    let pid = mock.last_producer_id().expect("producer id must be set");
    assert!(pid >= 0);
    assert_eq!(mock.last_produce_producer_epoch(), Some(0));

    let seqs = mock.produce_sequences();
    assert!(
        seqs.len() >= 2,
        "expected at least 2 produce attempts (initial + retry), got {:?}",
        seqs
    );
    // Both initial and retry attempts must share the same PID, epoch, base_sequence (0), and count (1)
    assert_eq!(seqs[0], (pid, 0, 0, 1), "initial attempt sequence");
    assert_eq!(seqs[1], (pid, 0, 0, 1), "retry attempt sequence must match");

    producer.close().await.unwrap();
}

#[tokio::test]
async fn idempotent_lost_ack_several_inflight_batches_same_partition() {
    let mock = common::Mock::start().await;
    mock.set_produce_delay_times(Duration::from_millis(50), 3);
    mock.set_produce_drop_response_times(1);
    let mut pcfg = ProducerConfig::bootstrap([mock.addr.clone()]);
    pcfg.linger = Duration::ZERO;
    pcfg.enable_idempotence = true;
    pcfg.max_in_flight = 5;
    pcfg.retry_backoff = Duration::from_millis(20);
    pcfg.retry_backoff_max = Duration::from_millis(20);
    pcfg.delivery_timeout = Duration::from_secs(5);
    let producer = Producer::new(pcfg).await.unwrap();

    let p1 = producer.clone();
    let fut1 = tokio::spawn(async move {
        p1.send(ProduceRecord::to("t").partition(0).value(&b"batch-0"[..]))
            .await
    });
    while mock.produce_request_nodes().is_empty() {
        tokio::time::sleep(Duration::from_millis(1)).await;
    }
    let p2 = producer.clone();
    let fut2 = tokio::spawn(async move {
        p2.send(ProduceRecord::to("t").partition(0).value(&b"batch-1"[..]))
            .await
    });
    while mock.produce_request_nodes().len() < 2 {
        tokio::time::sleep(Duration::from_millis(1)).await;
    }
    let p3 = producer.clone();
    let fut3 = tokio::spawn(async move {
        p3.send(ProduceRecord::to("t").partition(0).value(&b"batch-2"[..]))
            .await
    });

    let (res1, res2, res3) = tokio::join!(fut1, fut2, fut3);
    let md1 = res1.unwrap().expect("batch 0 must succeed");
    let md2 = res2.unwrap().expect("batch 1 must succeed");
    let md3 = res3.unwrap().expect("batch 2 must succeed");

    assert_eq!(md1.offset, 0);
    assert_eq!(md2.offset, 1);
    assert_eq!(md3.offset, 2);

    // Verify broker log has exactly 3 records, in order, without duplicates
    assert_eq!(
        mock.log_len("t", 0),
        3,
        "all 3 batches must be present without duplicate appends"
    );

    let pid = mock.last_producer_id().expect("producer id must be set");
    assert!(pid >= 0);
    assert_eq!(mock.last_produce_producer_epoch(), Some(0));

    assert_eq!(producer.metrics().bytes_buffered, 0);
    assert_eq!(producer.retries_in_flight(), 0);
    producer.close().await.unwrap();
}

#[tokio::test]
async fn idempotent_lost_ack_several_inflight_appended_before_disconnect() {
    let mock = common::Mock::start().await;
    // Appends 2 batches before dropping the response / disconnecting
    mock.set_produce_delay_times(Duration::from_millis(50), 3);
    mock.set_produce_drop_response_after_n_appends(2);
    let mut pcfg = ProducerConfig::bootstrap([mock.addr.clone()]);
    pcfg.linger = Duration::ZERO;
    pcfg.enable_idempotence = true;
    pcfg.max_in_flight = 5;
    pcfg.retry_backoff = Duration::from_millis(20);
    pcfg.retry_backoff_max = Duration::from_millis(20);
    pcfg.delivery_timeout = Duration::from_secs(5);
    let producer = Producer::new(pcfg).await.unwrap();

    let p1 = producer.clone();
    let fut1 = tokio::spawn(async move {
        p1.send(ProduceRecord::to("t").partition(0).value(&b"rec-0"[..]))
            .await
    });
    while mock.produce_request_nodes().is_empty() {
        tokio::time::sleep(Duration::from_millis(1)).await;
    }
    let p2 = producer.clone();
    let fut2 = tokio::spawn(async move {
        p2.send(ProduceRecord::to("t").partition(0).value(&b"rec-1"[..]))
            .await
    });
    while mock.produce_request_nodes().len() < 2 {
        tokio::time::sleep(Duration::from_millis(1)).await;
    }
    let p3 = producer.clone();
    let fut3 = tokio::spawn(async move {
        p3.send(ProduceRecord::to("t").partition(0).value(&b"rec-2"[..]))
            .await
    });

    let (r1, r2, r3) = tokio::join!(fut1, fut2, fut3);
    let md1 = r1.unwrap().expect("rec 0 must succeed");
    let md2 = r2.unwrap().expect("rec 1 must succeed");
    let md3 = r3.unwrap().expect("rec 2 must succeed");

    assert_eq!(md1.offset, 0);
    assert_eq!(md2.offset, 1);
    assert_eq!(md3.offset, 2);

    assert_eq!(
        mock.log_len("t", 0),
        3,
        "broker must contain exactly 3 records, none duplicated"
    );

    assert_eq!(producer.metrics().bytes_buffered, 0);
    assert_eq!(producer.retries_in_flight(), 0);
    producer.close().await.unwrap();
}

#[tokio::test]
async fn idempotent_lost_ack_with_progressing_partition() {
    let mock = common::Mock::start_two_node().await;
    mock.set_topic_partitions("t", 2);
    // In start_two_node, ("t", 0) is led by node 2, and other partitions (e.g. ("t", 1)) default to node 1.
    // Configure node 2 to drop produce responses after appending, while node 1 progresses without interruption.
    mock.set_produce_delay_times(Duration::from_millis(40), 6);
    mock.set_produce_drop_response_times_for_node(2, 1);

    let mut pcfg = ProducerConfig::bootstrap([mock.addr.clone()]);
    pcfg.linger = Duration::ZERO;
    pcfg.enable_idempotence = true;
    pcfg.max_in_flight = 5;
    pcfg.retry_backoff = Duration::from_millis(20);
    pcfg.retry_backoff_max = Duration::from_millis(20);
    pcfg.delivery_timeout = Duration::from_secs(5);
    let producer = Producer::new(pcfg).await.unwrap();

    // Concurrently send several in-flight batches on partition 0 (hits node 2, lost ack, retries)
    // while another partition (partition 1 on node 1) progresses normally.
    let p0_task = {
        let p = producer.clone();
        let m = mock.clone();
        tokio::spawn(async move {
            let p1 = p.clone();
            let f1 = tokio::spawn(async move {
                p1.send(
                    ProduceRecord::to("t")
                        .partition(0)
                        .value(&b"p0-batch-1"[..]),
                )
                .await
            });
            while m
                .produce_request_nodes()
                .iter()
                .filter(|&&n| n == 2)
                .count()
                < 1
            {
                tokio::time::sleep(Duration::from_millis(1)).await;
            }
            let p2 = p.clone();
            let f2 = tokio::spawn(async move {
                p2.send(
                    ProduceRecord::to("t")
                        .partition(0)
                        .value(&b"p0-batch-2"[..]),
                )
                .await
            });
            while m
                .produce_request_nodes()
                .iter()
                .filter(|&&n| n == 2)
                .count()
                < 2
            {
                tokio::time::sleep(Duration::from_millis(1)).await;
            }
            let p3 = p.clone();
            let f3 = tokio::spawn(async move {
                p3.send(
                    ProduceRecord::to("t")
                        .partition(0)
                        .value(&b"p0-batch-3"[..]),
                )
                .await
            });
            let (r1, r2, r3) = tokio::join!(f1, f2, f3);
            (
                r1.unwrap().unwrap(),
                r2.unwrap().unwrap(),
                r3.unwrap().unwrap(),
            )
        })
    };

    let p1_task = {
        let p = producer.clone();
        tokio::spawn(async move {
            let m1 = p
                .send(
                    ProduceRecord::to("t")
                        .partition(1)
                        .value(&b"p1-batch-1"[..]),
                )
                .await
                .unwrap();
            let m2 = p
                .send(
                    ProduceRecord::to("t")
                        .partition(1)
                        .value(&b"p1-batch-2"[..]),
                )
                .await
                .unwrap();
            let m3 = p
                .send(
                    ProduceRecord::to("t")
                        .partition(1)
                        .value(&b"p1-batch-3"[..]),
                )
                .await
                .unwrap();
            (m1, m2, m3)
        })
    };

    let (p0_res, p1_res) = tokio::join!(p0_task, p1_task);
    let (p0_m1, p0_m2, p0_m3) = p0_res.unwrap();
    let (p1_m1, p1_m2, p1_m3) = p1_res.unwrap();

    // Both partitions must receive offsets in order without duplicate appends
    assert_eq!((p0_m1.offset, p0_m2.offset, p0_m3.offset), (0, 1, 2));
    assert_eq!((p1_m1.offset, p1_m2.offset, p1_m3.offset), (0, 1, 2));

    assert_eq!(mock.log_len("t", 0), 3, "partition 0 log len");
    assert_eq!(mock.log_len("t", 1), 3, "partition 1 log len");

    assert_eq!(producer.metrics().bytes_buffered, 0);
    assert_eq!(producer.retries_in_flight(), 0);
    producer.close().await.unwrap();
}

#[tokio::test]
async fn idempotent_lost_ack_multi_record_batch_retries_without_duplicate() {
    let mock = common::Mock::start().await;
    mock.set_produce_drop_response_times(1);
    let mut pcfg = ProducerConfig::bootstrap([mock.addr.clone()]);
    pcfg.linger = Duration::from_millis(40);
    pcfg.enable_idempotence = true;
    pcfg.retry_backoff = Duration::from_millis(20);
    pcfg.retry_backoff_max = Duration::from_millis(20);
    pcfg.delivery_timeout = Duration::from_secs(5);
    let producer = Producer::new(pcfg).await.unwrap();

    let mds = producer
        .send_all([
            ProduceRecord::to("t").partition(0).value(&b"rec-a"[..]),
            ProduceRecord::to("t").partition(0).value(&b"rec-b"[..]),
        ])
        .await
        .expect("send_all must succeed");

    assert_eq!(mds[0].offset, 0);
    assert_eq!(mds[1].offset, 1);
    assert_eq!(
        mock.log_len("t", 0),
        2,
        "batch of 2 records must not be duplicated"
    );

    assert_eq!(producer.metrics().bytes_buffered, 0);
    assert_eq!(producer.retries_in_flight(), 0);
    producer.close().await.unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 3)]
async fn send_all_cost_does_not_grow_with_the_square_of_its_input() {
    const RECORDS: usize = 30_000;
    let mock = common::Mock::start().await;
    let producer = Producer::new(ProducerConfig::bootstrap([mock.addr.clone()]))
        .await
        .unwrap();
    let records = (0..RECORDS).map(|_| ProduceRecord::to("t").partition(0).value(&b"v"[..]));
    // Visiting every waiting record for each one sent takes minutes here.
    let sent = tokio::time::timeout(Duration::from_secs(30), producer.send_all(records))
        .await
        .expect("send_all is slow")
        .unwrap();
    assert_eq!(sent.len(), RECORDS);
    producer.close().await.unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 3)]
async fn a_linger_that_ends_while_the_worker_decides_still_sends() {
    let mock = common::Mock::start().await;
    // A linger this short often ends between the worker's check for a ready
    // batch and the timer it sets next.
    for nanos in [500, 1_000, 2_000, 4_000, 8_000, 16_000] {
        let mut pcfg = ProducerConfig::bootstrap([mock.addr.clone()]);
        pcfg.linger = Duration::from_nanos(nanos);
        let producer = Producer::new(pcfg).await.unwrap();
        for _ in 0..200 {
            let record = ProduceRecord::to("t").partition(0).value(&b"v"[..]);
            let _sent = tokio::time::timeout(Duration::from_secs(5), producer.send(record))
                .await
                .expect("the record was never sent")
                .unwrap();
        }
        producer.close().await.unwrap();
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 3)]
async fn idempotent_batches_survive_lost_connections_while_new_records_arrive() {
    const RECORDS: usize = 12_000;
    let mock = common::Mock::start().await;
    let mut pcfg = ProducerConfig::bootstrap([mock.addr.clone()]);
    pcfg.linger = Duration::from_millis(1);
    pcfg.enable_idempotence = true;
    pcfg.connections = 1;
    pcfg.batch_records = 500;
    // Longer than the test may take, so a missing record was lost, not late.
    pcfg.delivery_timeout = Duration::from_secs(300);
    pcfg.retry_backoff = Duration::from_millis(1);
    pcfg.retry_backoff_max = Duration::from_millis(1);
    let producer = Producer::new(pcfg).await.unwrap();
    // Records keep arriving between the members of each batch that comes back.
    for index in 0..RECORDS {
        if index % 2_000 == 1_000 {
            mock.set_produce_drop_response_times(1);
        }
        let record = || ProduceRecord::to("t").partition(0).value(&b"value"[..]);
        while let Err(error) = producer.try_send(record()) {
            assert!(matches!(error, Error::QueueFull), "{error}");
            tokio::time::sleep(Duration::from_millis(1)).await;
        }
        if index % 16 == 0 {
            tokio::task::yield_now().await;
        }
    }
    // A batch that is never sent again would hold up this flush.
    producer
        .flush_timeout(Duration::from_secs(60))
        .await
        .unwrap();
    assert_eq!(mock.log_len("t", 0), RECORDS);
    producer.close().await.unwrap();
}

#[tokio::test]
async fn idempotent_sequences_wrap_past_the_largest_one() {
    let mock = common::Mock::start().await;
    mock.set_first_sequence(i32::MAX - 2);
    let mut pcfg = ProducerConfig::bootstrap([mock.addr.clone()]);
    pcfg.linger = Duration::from_millis(20);
    pcfg.enable_idempotence = true;
    pcfg.retry_backoff = Duration::from_millis(5);
    let producer = Producer::new(pcfg).await.unwrap();
    producer.__test_set_next_sequence("t", 0, i64::from(i32::MAX - 2));
    let record = || ProduceRecord::to("t").partition(0).value(&b"value"[..]);
    // One batch before the largest sequence, one across it and one after it.
    // The second batch holds i32::MAX and then 0.
    for (round, base) in [i32::MAX - 2, i32::MAX, 1, 3].into_iter().enumerate() {
        // The answer to the batch across the end is lost, so it is sent twice.
        if round == 1 {
            mock.set_produce_drop_response_times(1);
        }
        producer.send_all([record(), record()]).await.unwrap();
        assert_eq!(mock.last_produce_base_sequence(), Some(base));
        assert_eq!(mock.log_len("t", 0), 2 * (round + 1));
    }
    producer.close().await.unwrap();
}

#[tokio::test]
async fn idempotent_sends_work_again_after_an_outage_past_the_delivery_timeout() {
    for connections in [1, 4] {
        let mock = common::Mock::start().await;
        let mut pcfg = ProducerConfig::bootstrap([mock.addr.clone()]);
        pcfg.linger = Duration::from_millis(1);
        pcfg.enable_idempotence = true;
        pcfg.connections = connections;
        pcfg.retry_backoff = Duration::from_millis(5);
        pcfg.retry_backoff_max = Duration::from_millis(5);
        pcfg.delivery_timeout = Duration::from_secs(3);
        let producer = Producer::new(pcfg).await.unwrap();
        let record = || ProduceRecord::to("t").partition(0).value(&b"value"[..]);
        producer.send(record()).await.unwrap();
        mock.set_produce_error(error::NOT_ENOUGH_REPLICAS);
        assert!(producer.send(record()).await.is_err());
        mock.set_produce_error(0);
        // The broker never saw the failed record, so it expects its sequence.
        let sent = [
            producer.send(record()).await,
            producer.send(record()).await,
            producer.send(record()).await,
        ];
        assert!(sent.iter().all(Result::is_ok), "{sent:?}");
        assert_eq!(mock.log_len("t", 0), 4);
        producer.close().await.unwrap();
    }
}

#[tokio::test]
async fn retried_records_wait_for_a_starting_broker_to_report_their_topic() {
    let mock = common::Mock::start().await;
    let mut pcfg = ProducerConfig::bootstrap([mock.addr.clone()]);
    pcfg.linger = Duration::from_millis(5);
    pcfg.enable_idempotence = true;
    pcfg.retry_backoff = Duration::from_millis(5);
    pcfg.retry_backoff_max = Duration::from_millis(5);
    let producer = Producer::new(pcfg).await.unwrap();
    let record = || ProduceRecord::to("t").partition(0).value(&b"value"[..]);
    producer.send(record()).await.unwrap();
    mock.set_produce_drop_response_times(1);
    mock.set_metadata_unknown_topics_times(4);
    let sent = producer.send_all([record(), record(), record()]).await;
    assert_eq!(sent.expect("the retry must outlast the restart").len(), 3);
    assert_eq!(mock.log_len("t", 0), 4);
    assert_eq!(producer.retries_in_flight(), 0);
    producer.close().await.unwrap();
}

#[tokio::test]
async fn idempotent_lost_ack_ambiguous_expiration_remains_explicit() {
    let mock = common::Mock::start().await;
    // Always drop response so retry cannot complete within short delivery deadline
    mock.set_produce_drop_response_times(100);

    let mut pcfg = ProducerConfig::bootstrap([mock.addr.clone()]);
    pcfg.linger = Duration::ZERO;
    pcfg.enable_idempotence = true;
    pcfg.delivery_timeout = Duration::from_millis(150);
    pcfg.retry_backoff = Duration::from_millis(40);
    pcfg.retry_backoff_max = Duration::from_millis(40);
    let producer = Producer::new(pcfg).await.unwrap();

    let res = producer
        .send(
            ProduceRecord::to("t")
                .partition(0)
                .value(&b"will-expire"[..]),
        )
        .await;

    // Transmitted record whose ack was lost must return Error::Timeout (ambiguous delivery),
    // never Error::Closed or false broker success.
    assert!(
        matches!(res, Err(Error::Timeout)),
        "expected Timeout for ambiguous delivery expiration, got {res:?}"
    );

    // Buffer reservations and retries in flight must be fully cleaned up
    assert_eq!(producer.metrics().bytes_buffered, 0);
    assert_eq!(producer.retries_in_flight(), 0);
    producer.close().await.unwrap();
}

#[tokio::test]
async fn produce_fetch_follow_metadata_leader() {
    let mock = common::Mock::start_two_node().await;
    let mut pcfg = ProducerConfig::bootstrap([mock.addr.clone()]);
    pcfg.linger = Duration::ZERO;
    let producer = Producer::new(pcfg).await.unwrap();
    let md = producer
        .send(ProduceRecord::to("t").value(&b"leader"[..]))
        .await
        .unwrap();
    assert_eq!(md.partition, 0);
    assert_eq!(md.offset, 0);
    producer.close().await.unwrap();
    let produced = mock.produce_nodes();
    assert!(
        produced.contains(&2),
        "successful produce must land on leader node 2, got {produced:?}"
    );
    assert_eq!(mock.log_len("t", 0), 1);

    let mut ccfg = ConsumerConfig::bootstrap([mock.addr.clone()]);
    ccfg.max_wait_ms = 10;
    let mut consumer = Consumer::new(ccfg).await.unwrap();
    consumer.assign("t", 0, 0).await.unwrap();
    let recs = consumer.fetch().await.unwrap();
    assert_eq!(recs[0].value.as_deref(), Some(&b"leader"[..]));
    let fetched = mock.fetch_nodes();
    assert!(
        fetched.contains(&2),
        "successful fetch must hit leader node 2, got {fetched:?}"
    );
}

#[tokio::test]
async fn fetch_from_follower_when_rack_matches() {
    let mock = common::Mock::start_two_node().await;
    let mut pcfg = ProducerConfig::bootstrap([mock.addr.clone()]);
    pcfg.linger = Duration::ZERO;
    let producer = Producer::new(pcfg).await.unwrap();
    let md = producer
        .send(ProduceRecord::to("t").value(&b"rack"[..]))
        .await
        .unwrap();
    producer.close().await.unwrap();
    let mut ccfg = ConsumerConfig::bootstrap([mock.addr.clone()]);
    ccfg.max_wait_ms = 10;
    ccfg.rack = Some("r1".into());
    let mut consumer = Consumer::new(ccfg).await.unwrap();
    consumer.assign("t", md.partition, md.offset).await.unwrap();
    let recs = consumer.fetch().await.unwrap();
    assert_eq!(recs[0].value.as_deref(), Some(&b"rack"[..]));
    let fetched = mock.fetch_nodes();
    assert!(
        fetched.contains(&1),
        "racked consumer must fetch follower node 1, got {fetched:?}"
    );
    assert_eq!(mock.last_fetch_rack(), "r1");
}

#[tokio::test]
async fn offset_for_leader_epoch_follows_partition_leader() {
    let mock = common::Mock::start_two_node().await;
    let mut pcfg = ProducerConfig::bootstrap([mock.addr.clone()]);
    pcfg.linger = Duration::ZERO;
    let producer = Producer::new(pcfg).await.unwrap();
    let md = producer
        .send(ProduceRecord::to("t").value(&b"ofle-lead"[..]))
        .await
        .unwrap();

    let mut ccfg = ConsumerConfig::bootstrap([mock.addr.clone()]);
    ccfg.max_wait_ms = 10;
    ccfg.rack = Some("r1".into());
    let mut consumer = Consumer::new(ccfg).await.unwrap();
    consumer.assign("t", md.partition, md.offset).await.unwrap();
    let recs = consumer.fetch().await.unwrap();
    assert_eq!(recs[0].value.as_deref(), Some(&b"ofle-lead"[..]));
    let fetched = mock.fetch_nodes();
    assert!(
        fetched.contains(&1),
        "racked consumer must fetch follower node 1 before the epoch bump, got {fetched:?}"
    );
    assert!(
        mock.last_offset_for_leader_epoch().is_none(),
        "unfenced follower fetch must not speak OffsetForLeaderEpoch"
    );

    producer
        .send(ProduceRecord::to("t").value(&b"ofle-lead-2"[..]))
        .await
        .unwrap();
    producer.close().await.unwrap();
    let bumped = mock.bump_leader_epoch("t", md.partition);
    assert!(bumped > 0);
    let recs = consumer.fetch().await.unwrap();
    assert_eq!(recs[0].value.as_deref(), Some(&b"ofle-lead-2"[..]));
    let ofle = mock
        .last_offset_for_leader_epoch()
        .expect("fenced follower fetch must speak OffsetForLeaderEpoch");
    assert_eq!(ofle.0, "t");
    assert_eq!(ofle.1, md.partition);
    assert_eq!(
        ofle.2, 0,
        "lookup epoch is the epoch already fetched, not the new leader epoch {bumped}"
    );
    assert_eq!(
        mock.last_offset_for_leader_epoch_node(),
        Some(2),
        "OffsetForLeaderEpoch must land on the partition leader, not the fenced follower"
    );
    assert_eq!(
        mock.offset_for_leader_epoch_not_leader(),
        0,
        "Metadata refresh must send OffsetForLeaderEpoch to the leader without a follower 6"
    );
    assert_eq!(
        mock.last_offset_for_leader_epoch_version(),
        Some(4),
        "Consumer must prefer OffsetForLeaderEpoch v4 when the broker advertises it"
    );
}

#[tokio::test]
async fn fetch_without_rack_stays_on_leader() {
    let mock = common::Mock::start_two_node().await;
    let mut pcfg = ProducerConfig::bootstrap([mock.addr.clone()]);
    pcfg.linger = Duration::ZERO;
    let producer = Producer::new(pcfg).await.unwrap();
    let md = producer
        .send(ProduceRecord::to("t").value(&b"lead"[..]))
        .await
        .unwrap();
    producer.close().await.unwrap();
    let mut ccfg = ConsumerConfig::bootstrap([mock.addr.clone()]);
    ccfg.max_wait_ms = 10;
    let mut consumer = Consumer::new(ccfg).await.unwrap();
    consumer.assign("t", md.partition, md.offset).await.unwrap();
    let recs = consumer.fetch().await.unwrap();
    assert_eq!(recs[0].value.as_deref(), Some(&b"lead"[..]));
    let fetched = mock.fetch_nodes();
    assert!(
        fetched.contains(&2),
        "no-rack fetch must hit leader node 2, got {fetched:?}"
    );
    assert!(
        !fetched.contains(&1),
        "no-rack fetch must not hit follower, got {fetched:?}"
    );
    assert!(mock.last_fetch_rack().is_empty());
}

#[tokio::test]
async fn fetch_recovers_from_fenced_leader_epoch() {
    let mock = common::Mock::start().await;
    let mut pcfg = ProducerConfig::bootstrap([mock.addr.clone()]);
    pcfg.linger = Duration::ZERO;
    let producer = Producer::new(pcfg).await.unwrap();
    let md = producer
        .send(ProduceRecord::to("t").value(&b"epoch"[..]))
        .await
        .unwrap();
    producer.close().await.unwrap();
    let mut ccfg = ConsumerConfig::bootstrap([mock.addr.clone()]);
    ccfg.max_wait_ms = 10;
    let mut consumer = Consumer::new(ccfg).await.unwrap();
    consumer.assign("t", md.partition, md.offset).await.unwrap();
    let bumped = mock.bump_leader_epoch("t", md.partition);
    assert!(bumped > 0);
    let recs = consumer.fetch().await.unwrap();
    assert_eq!(recs[0].value.as_deref(), Some(&b"epoch"[..]));
    let ofle = mock
        .last_offset_for_leader_epoch()
        .expect("fenced fetch must speak OffsetForLeaderEpoch");
    assert_eq!(ofle.0, "t");
    assert_eq!(ofle.1, md.partition);
}

#[tokio::test]
async fn offset_for_leader_epoch_batches_fenced_partitions() {
    let mock = common::Mock::start().await;
    let mut admin = Admin::connect(mock.addr.clone()).await.unwrap();
    let created = admin
        .create_topics(
            &[NewTopic::new("ofle-a", 1, 1), NewTopic::new("ofle-b", 2, 1)],
            10_000,
            false,
        )
        .await
        .unwrap();
    assert_eq!(created[0].error_code, 0);
    assert_eq!(created[1].error_code, 0);

    let mut pcfg = ProducerConfig::bootstrap([mock.addr.clone()]);
    pcfg.linger = Duration::ZERO;
    let producer = Producer::new(pcfg).await.unwrap();
    producer
        .send(ProduceRecord::to("ofle-a").partition(0).value(&b"a0"[..]))
        .await
        .unwrap();
    producer
        .send(ProduceRecord::to("ofle-b").partition(0).value(&b"b0"[..]))
        .await
        .unwrap();
    producer
        .send(ProduceRecord::to("ofle-b").partition(1).value(&b"b1"[..]))
        .await
        .unwrap();
    producer.close().await.unwrap();

    let mut ccfg = ConsumerConfig::bootstrap([mock.addr.clone()]);
    ccfg.max_wait_ms = 10;
    let mut consumer = Consumer::new(ccfg).await.unwrap();
    consumer.assign("ofle-a", 0, 0).await.unwrap();
    consumer.assign("ofle-b", 0, 0).await.unwrap();
    consumer.assign("ofle-b", 1, 0).await.unwrap();
    let _ = mock.bump_leader_epoch("ofle-a", 0);
    let _ = mock.bump_leader_epoch("ofle-b", 0);
    let _ = mock.bump_leader_epoch("ofle-b", 1);
    let recs = consumer.fetch().await.unwrap();
    assert_eq!(recs.len(), 3);
    assert_eq!(
        mock.offset_for_leader_epoch_calls(),
        1,
        "one OffsetForLeaderEpoch RPC per leader, not one per fenced partition"
    );
    assert_eq!(
        mock.last_offset_for_leader_epoch_n(),
        Some(3),
        "fenced Fetch partitions must recover with Topics/Partitions of N"
    );
}

#[tokio::test]
async fn offset_for_leader_epoch_asks_every_leader_together() {
    let mock = common::Mock::start_two_node().await;
    let mut admin = Admin::connect(mock.addr.clone()).await.unwrap();
    let created = admin
        .create_topics(&[NewTopic::new("u", 1, 1)], 10_000, false)
        .await
        .unwrap();
    assert_eq!(created[0].error_code, 0);
    admin.close().await.unwrap();

    let mut pcfg = ProducerConfig::bootstrap([mock.addr.clone()]);
    pcfg.linger = Duration::ZERO;
    let producer = Producer::new(pcfg).await.unwrap();
    producer
        .send(ProduceRecord::to("t").value(&b"lead"[..]))
        .await
        .unwrap();
    producer
        .send(ProduceRecord::to("u").value(&b"other"[..]))
        .await
        .unwrap();
    producer.close().await.unwrap();

    let mut ccfg = ConsumerConfig::bootstrap([mock.addr.clone()]);
    ccfg.max_wait_ms = 10;
    let mut consumer = Consumer::new(ccfg).await.unwrap();
    consumer.assign("t", 0, 0).await.unwrap();
    consumer.assign("u", 0, 0).await.unwrap();
    let _ = mock.bump_leader_epoch("t", 0);
    let _ = mock.bump_leader_epoch("u", 0);
    let recs = consumer.fetch().await.unwrap();
    assert_eq!(recs.len(), 2);
    let mut nodes = mock.offset_for_leader_epoch_nodes();
    nodes.sort_unstable();
    nodes.dedup();
    assert_eq!(
        nodes,
        vec![1, 2],
        "fenced partitions on different leaders each get OffsetForLeaderEpoch, got {nodes:?}"
    );
    consumer.close().await.unwrap();
}

#[tokio::test]
async fn offset_for_leader_epoch_negotiates_v3_when_broker_caps() {
    let mock = common::Mock::start().await;
    mock.set_api_max(OFFSET_FOR_LEADER_EPOCH, 3);
    let mut pcfg = ProducerConfig::bootstrap([mock.addr.clone()]);
    pcfg.linger = Duration::ZERO;
    let producer = Producer::new(pcfg).await.unwrap();
    let md = producer
        .send(ProduceRecord::to("t").value(&b"ofle3"[..]))
        .await
        .unwrap();
    producer.close().await.unwrap();
    let mut ccfg = ConsumerConfig::bootstrap([mock.addr.clone()]);
    ccfg.max_wait_ms = 10;
    let mut consumer = Consumer::new(ccfg).await.unwrap();
    consumer.assign("t", md.partition, md.offset).await.unwrap();
    let _ = mock.bump_leader_epoch("t", md.partition);
    let recs = consumer.fetch().await.unwrap();
    assert_eq!(recs[0].value.as_deref(), Some(&b"ofle3"[..]));
    assert_eq!(
        mock.last_offset_for_leader_epoch_version(),
        Some(3),
        "client must speak OffsetForLeaderEpoch v3 when the broker max is 3"
    );
}

#[tokio::test]
async fn offset_for_leader_epoch_negotiates_v2_when_broker_caps() {
    let mock = common::Mock::start().await;
    mock.set_api_max(OFFSET_FOR_LEADER_EPOCH, 2);
    let mut pcfg = ProducerConfig::bootstrap([mock.addr.clone()]);
    pcfg.linger = Duration::ZERO;
    let producer = Producer::new(pcfg).await.unwrap();
    let md = producer
        .send(ProduceRecord::to("t").value(&b"ofle2"[..]))
        .await
        .unwrap();
    producer.close().await.unwrap();
    let mut ccfg = ConsumerConfig::bootstrap([mock.addr.clone()]);
    ccfg.max_wait_ms = 10;
    let mut consumer = Consumer::new(ccfg).await.unwrap();
    consumer.assign("t", md.partition, md.offset).await.unwrap();
    let _ = mock.bump_leader_epoch("t", md.partition);
    let recs = consumer.fetch().await.unwrap();
    assert_eq!(recs[0].value.as_deref(), Some(&b"ofle2"[..]));
    assert_eq!(
        mock.last_offset_for_leader_epoch_version(),
        Some(2),
        "client must speak OffsetForLeaderEpoch v2 when the broker max is 2"
    );
}

#[tokio::test]
async fn fetch_unfenced_does_not_speak_offset_for_leader_epoch() {
    let mock = common::Mock::start().await;
    let mut pcfg = ProducerConfig::bootstrap([mock.addr.clone()]);
    pcfg.linger = Duration::ZERO;
    let producer = Producer::new(pcfg).await.unwrap();
    let md = producer
        .send(ProduceRecord::to("t").value(&b"plain"[..]))
        .await
        .unwrap();
    producer.close().await.unwrap();
    let mut ccfg = ConsumerConfig::bootstrap([mock.addr.clone()]);
    ccfg.max_wait_ms = 10;
    let mut consumer = Consumer::new(ccfg).await.unwrap();
    consumer.assign("t", md.partition, md.offset).await.unwrap();
    let recs = consumer.fetch().await.unwrap();
    assert_eq!(recs[0].value.as_deref(), Some(&b"plain"[..]));
    assert!(
        mock.last_offset_for_leader_epoch().is_none(),
        "unfenced fetch must not send OffsetForLeaderEpoch"
    );
}

#[tokio::test]
async fn produce_retries_retriable_then_succeeds() {
    let mock = common::Mock::start().await;
    mock.set_produce_error_times(error::LEADER_NOT_AVAILABLE, 1);
    let mut pcfg = ProducerConfig::bootstrap([mock.addr.clone()]);
    pcfg.linger = Duration::ZERO;
    let producer = Producer::new(pcfg).await.unwrap();
    let md = producer
        .send(ProduceRecord::to("t").value(&b"retry"[..]))
        .await
        .unwrap();
    assert_eq!(md.offset, 0);
    producer.flush().await.unwrap();
    assert_eq!(mock.log_len("t", 0), 1);
    producer.close().await.unwrap();
}

#[tokio::test]
async fn produce_retry_honors_backoff() {
    let mock = common::Mock::start().await;
    mock.set_produce_error_times(error::LEADER_NOT_AVAILABLE, 1);
    let mut pcfg = ProducerConfig::bootstrap([mock.addr.clone()]);
    pcfg.linger = Duration::ZERO;
    pcfg.retry_backoff = Duration::from_millis(50);
    pcfg.retry_backoff_max = Duration::from_millis(50);
    let producer = Producer::new(pcfg).await.unwrap();
    let start = Instant::now();
    let md = producer
        .send(ProduceRecord::to("t").value(&b"retry-backoff"[..]))
        .await
        .unwrap();
    assert_eq!(md.offset, 0);
    assert!(
        start.elapsed() >= Duration::from_millis(50),
        "retriable Produce must wait retry.backoff.ms, elapsed {:?}",
        start.elapsed()
    );
    producer.close().await.unwrap();
}

#[tokio::test]
async fn produce_reconnect_honors_backoff() {
    let mock = common::Mock::start().await;
    let mut pcfg = ProducerConfig::bootstrap([mock.addr.clone()]);
    pcfg.linger = Duration::ZERO;
    pcfg.connections = 1;
    pcfg.reconnect_backoff = Duration::from_millis(50);
    pcfg.reconnect_backoff_max = Duration::from_millis(50);
    let producer = Producer::new(pcfg).await.unwrap();
    mock.refuse_connections(1);
    let start = Instant::now();
    let md = producer
        .send(ProduceRecord::to("t").value(&b"reconnect-backoff"[..]))
        .await
        .unwrap();
    assert_eq!(md.offset, 0);
    assert!(
        start.elapsed() >= Duration::from_millis(50),
        "failed broker connect must wait reconnect.backoff.ms, elapsed {:?}",
        start.elapsed()
    );
    producer.close().await.unwrap();
}

#[tokio::test]
async fn fetch_reconnect_honors_backoff() {
    let mock = common::Mock::start_two_node().await;
    mock.set_topic_partitions("t", 1);
    mock.set_partition_leader("t", 0, 2);
    let mut pcfg = ProducerConfig::bootstrap([mock.addr.clone()]);
    pcfg.linger = Duration::ZERO;
    let producer = Producer::new(pcfg).await.unwrap();
    producer
        .send(ProduceRecord::to("t").value(&b"fetch-reconnect"[..]))
        .await
        .unwrap();
    producer.close().await.unwrap();

    let mut ccfg = ConsumerConfig::bootstrap([mock.addr.clone()]);
    ccfg.max_wait_ms = 10;
    ccfg.retry_backoff = Duration::ZERO;
    ccfg.reconnect_backoff = Duration::from_millis(50);
    ccfg.reconnect_backoff_max = Duration::from_millis(50);
    let mut consumer = Consumer::new(ccfg).await.unwrap();
    consumer.assign("t", 0, 0).await.unwrap();
    mock.refuse_node_connections(2, 1);
    let start = Instant::now();
    let recs = consumer.fetch().await.unwrap();
    assert_eq!(recs.len(), 1);
    assert!(
        start.elapsed() >= Duration::from_millis(50),
        "failed broker connect must wait reconnect.backoff.ms, elapsed {:?}",
        start.elapsed()
    );
}

#[tokio::test]
async fn fetch_reconnects_when_connection_idle() {
    let mock = common::Mock::start().await;
    let mut consumer = Consumer::new(
        ConsumerConfig::bootstrap([mock.addr.clone()])
            .max_wait_ms(10)
            .connections_max_idle(Duration::from_millis(30)),
    )
    .await
    .unwrap();
    consumer.assign("t", 0, 0).await.unwrap();
    let _ = consumer.fetch().await.unwrap();
    let after_fetch = mock.accept_count();
    tokio::time::sleep(Duration::from_millis(50)).await;
    let _ = consumer.fetch().await.unwrap();
    let after_idle = mock.accept_count();
    assert!(
        after_idle > after_fetch,
        "idle Fetch must open a new TCP connection (before {after_fetch}, after {after_idle})"
    );
}

#[tokio::test]
async fn produce_reconnects_when_connection_idle() {
    let mock = common::Mock::start().await;
    let producer = Producer::new(
        ProducerConfig::bootstrap([mock.addr.clone()])
            .linger(Duration::ZERO)
            .connections_max_idle(Duration::from_millis(30)),
    )
    .await
    .unwrap();
    producer
        .send(ProduceRecord::to("t").value(&b"idle-a"[..]))
        .await
        .unwrap();
    let after_send = mock.accept_count();
    tokio::time::sleep(Duration::from_millis(50)).await;
    producer
        .send(ProduceRecord::to("t").value(&b"idle-b"[..]))
        .await
        .unwrap();
    let after_idle = mock.accept_count();
    assert!(
        after_idle > after_send,
        "idle Produce must open a new TCP connection (before {after_send}, after {after_idle})"
    );
    producer.close().await.unwrap();
}

#[tokio::test]
async fn admin_reconnects_when_connection_idle() {
    let mock = common::Mock::start().await;
    let mut admin = Admin::new(
        AdminConfig::bootstrap([mock.addr.clone()]).connections_max_idle(Duration::from_millis(30)),
    )
    .await
    .unwrap();
    admin.describe_cluster().await.unwrap();
    let after_first = mock.accept_count();
    tokio::time::sleep(Duration::from_millis(50)).await;
    admin.describe_cluster().await.unwrap();
    let after_idle = mock.accept_count();
    assert!(
        after_idle > after_first,
        "idle DescribeCluster must open a new TCP connection (before {after_first}, after {after_idle})"
    );
}

#[tokio::test]
async fn admin_list_groups_reconnects_when_connection_idle() {
    let mock = common::Mock::start().await;
    let mut admin = Admin::new(
        AdminConfig::bootstrap([mock.addr.clone()]).connections_max_idle(Duration::from_millis(30)),
    )
    .await
    .unwrap();
    let _ = admin.list_groups(&[], &[]).await.unwrap();
    let after_first = mock.accept_count();
    tokio::time::sleep(Duration::from_millis(50)).await;
    let _ = admin.list_groups(&[], &[]).await.unwrap();
    let after_idle = mock.accept_count();
    assert!(
        after_idle > after_first,
        "idle ListGroups must open a new TCP connection (before {after_first}, after {after_idle})"
    );
}

#[tokio::test]
async fn group_coord_reconnects_when_connection_idle() {
    let mock = common::Mock::start().await;
    let mut group = ConsumerGroup::join(
        ConsumerConfig::bootstrap([mock.addr.clone()])
            .max_wait_ms(10)
            .session_timeout(Duration::from_secs(120))
            .heartbeat_interval(Duration::from_secs(60))
            .connections_max_idle(Duration::from_millis(30)),
        "idle-coord",
        "t",
    )
    .await
    .unwrap();
    assert_eq!(group.group_protocol(), GroupProtocol::Classic);
    let _ = group.committed().await.unwrap();
    let after_first = mock.accept_count();
    tokio::time::sleep(Duration::from_millis(50)).await;
    let _ = group.committed().await.unwrap();
    let after_idle = mock.accept_count();
    assert!(
        after_idle > after_first,
        "idle OffsetFetch must open a new coordinator TCP connection (before {after_first}, after {after_idle})"
    );
    group.close().await.unwrap();
}

#[tokio::test]
async fn admin_reconnect_honors_backoff() {
    let mock = common::Mock::start_two_node().await;
    mock.set_controller(2);
    let mut acfg = AdminConfig::bootstrap([mock.addr.clone()]);
    acfg.reconnect_backoff = Duration::from_millis(50);
    acfg.reconnect_backoff_max = Duration::from_millis(50);
    let mut admin = Admin::new(acfg).await.unwrap();
    mock.refuse_node_connections(2, 1);
    let start = Instant::now();
    let results = admin
        .create_topics(&[NewTopic::new("reconnect-t", 1, 1)], 5_000, false)
        .await
        .unwrap();
    assert_eq!(results[0].error_code, 0);
    assert!(
        start.elapsed() >= Duration::from_millis(50),
        "failed broker connect must wait reconnect.backoff.ms, elapsed {:?}",
        start.elapsed()
    );
}

#[tokio::test]
async fn admin_retry_honors_backoff() {
    let mock = common::Mock::start_two_node().await;
    mock.set_controller(2);
    let mut acfg = AdminConfig::bootstrap([mock.addr.clone()]);
    acfg.retry_backoff = Duration::from_millis(50);
    acfg.retry_backoff_max = Duration::from_millis(50);
    let mut admin = Admin::new(acfg).await.unwrap();
    admin
        .create_topics(&[NewTopic::new("retry-a", 1, 1)], 10_000, false)
        .await
        .unwrap();
    mock.set_controller(1);
    let start = Instant::now();
    let created = admin
        .create_topics(&[NewTopic::new("retry-b", 1, 1)], 10_000, false)
        .await
        .unwrap();
    assert_eq!(created[0].error_code, 0);
    assert_eq!(mock.create_topics_not_controller(), 1);
    assert!(
        start.elapsed() >= Duration::from_millis(50),
        "NOT_CONTROLLER must wait retry.backoff.ms, elapsed {:?}",
        start.elapsed()
    );
}

#[tokio::test]
async fn produce_refreshes_metadata_after_max_age() {
    let mock = common::Mock::start().await;
    let mut pcfg = ProducerConfig::bootstrap([mock.addr.clone()]);
    pcfg.linger = Duration::ZERO;
    pcfg.metadata_max_age = Duration::from_millis(40);
    let producer = Producer::new(pcfg).await.unwrap();
    producer
        .send(ProduceRecord::to("t").value(&b"a"[..]))
        .await
        .unwrap();
    let after_first = mock.metadata_calls();
    assert!(
        after_first >= 1,
        "first send must fetch Metadata, got {after_first}"
    );
    assert_eq!(
        mock.last_metadata_allow_auto(),
        Some(false),
        "producer default allow.auto.create.topics is false"
    );
    producer
        .send(ProduceRecord::to("t").value(&b"b"[..]))
        .await
        .unwrap();
    assert_eq!(
        mock.metadata_calls(),
        after_first,
        "fresh metadata.max.age.ms cache must not Metadata again"
    );
    tokio::time::sleep(Duration::from_millis(50)).await;
    producer
        .send(ProduceRecord::to("t").value(&b"c"[..]))
        .await
        .unwrap();
    assert!(
        mock.metadata_calls() > after_first,
        "stale metadata.max.age.ms must Metadata again, first {after_first} now {}",
        mock.metadata_calls()
    );
    producer.close().await.unwrap();
}

#[tokio::test]
async fn flush_fails_on_broker_produce_error() {
    let mock = common::Mock::start().await;
    mock.set_produce_error(error::OUT_OF_ORDER_SEQUENCE_NUMBER);
    let mut pcfg = ProducerConfig::bootstrap([mock.addr.clone()]);
    pcfg.linger = Duration::ZERO;
    pcfg.connections = 8;
    let producer = Producer::new(pcfg).await.unwrap();
    loop {
        match producer.try_send(ProduceRecord::to("t").value(&b"x"[..])) {
            Ok(()) => break,
            Err(Error::QueueFull) => tokio::task::yield_now().await,
            Err(e) => panic!("try_send: {e}"),
        }
    }
    let err = producer
        .flush()
        .await
        .expect_err("flush must surface broker error");
    match err {
        Error::Broker { code, .. } => assert_eq!(code, error::OUT_OF_ORDER_SEQUENCE_NUMBER),
        other => panic!("expected broker error 45, got {other}"),
    }
    assert_eq!(mock.log_len("t", 0), 0);
}

#[tokio::test]
async fn tls_produce_fetch() {
    let (mock, tls) = common::Mock::start_tls().await;
    let mut pcfg = ProducerConfig::bootstrap([mock.addr.clone()]);
    pcfg.linger = Duration::ZERO;
    pcfg.tls = Some(tls.clone());
    let producer = Producer::new(pcfg).await.unwrap();
    let _md = producer
        .send(ProduceRecord::to("t").value(&b"tls-hello"[..]))
        .await
        .unwrap();
    producer.close().await.unwrap();

    let mut ccfg = ConsumerConfig::bootstrap([mock.addr.clone()]);
    ccfg.max_wait_ms = 10;
    ccfg.tls = Some(tls);
    let mut consumer = Consumer::new(ccfg).await.unwrap();
    consumer.assign("t", 0, 0).await.unwrap();
    let recs = consumer.fetch().await.unwrap();
    assert_eq!(recs[0].value.as_deref(), Some(&b"tls-hello"[..]));
}

#[tokio::test]
async fn transactional_commit_visible_abort_hidden() {
    let mock = common::Mock::start().await;
    let mut pcfg = ProducerConfig::bootstrap([mock.addr.clone()]);
    pcfg.linger = Duration::ZERO;
    pcfg.transactional_id = Some("tx-1".into());
    let producer = Producer::new(pcfg).await.unwrap();
    producer.begin_transaction().await.unwrap();
    producer
        .send(ProduceRecord::to("t").value(&b"committed"[..]))
        .await
        .unwrap();
    producer
        .send_offsets_to_transaction("g", [(TopicPartition::new("t", 0), 1)])
        .await
        .unwrap();
    producer.commit_transaction().await.unwrap();
    producer.begin_transaction().await.unwrap();
    producer
        .send(ProduceRecord::to("t").value(&b"aborted"[..]))
        .await
        .unwrap();
    producer.abort_transaction().await.unwrap();
    producer.close().await.unwrap();
    assert_eq!(
        mock.last_produce_txn_id().as_deref(),
        Some("tx-1"),
        "Produce body must carry transactional_id, not null"
    );

    let mut ccfg0 = ConsumerConfig::bootstrap([mock.addr.clone()]);
    ccfg0.max_wait_ms = 10;
    ccfg0.isolation_level = IsolationLevel::ReadUncommitted;
    let mut uncommitted = Consumer::new(ccfg0).await.unwrap();
    uncommitted.assign("t", 0, 0).await.unwrap();
    let all = uncommitted.fetch().await.unwrap();
    let all_vals: Vec<&[u8]> = all.iter().filter_map(|r| r.value.as_deref()).collect();
    assert!(
        all_vals.iter().any(|v| *v == b"aborted"),
        "mock must return aborted records so the client, not the broker, filters them; got {all_vals:?}"
    );

    let mut ccfg = ConsumerConfig::bootstrap([mock.addr.clone()]);
    ccfg.max_wait_ms = 10;
    ccfg.isolation_level = IsolationLevel::ReadCommitted;
    let mut consumer = Consumer::new(ccfg).await.unwrap();
    consumer.assign("t", 0, 0).await.unwrap();
    let recs = consumer.fetch().await.unwrap();
    let vals: Vec<&[u8]> = recs.iter().filter_map(|r| r.value.as_deref()).collect();
    assert_eq!(vals, vec![&b"committed"[..]]);
    assert!(!vals.iter().any(|v| *v == b"aborted"));
}

#[tokio::test]
async fn transactional_offsets_and_partitions_one_rpc() {
    let mock = common::Mock::start().await;
    let mut admin = Admin::new(AdminConfig::bootstrap([mock.addr.clone()]))
        .await
        .unwrap();
    assert_eq!(
        admin
            .create_topics(&[NewTopic::new("txn3", 3, 1)], 10_000, false)
            .await
            .unwrap()[0]
            .error_code,
        0
    );
    let e0 = mock.bump_leader_epoch("txn3", 0);
    let e1 = mock.bump_leader_epoch("txn3", 1);
    let e2 = mock.bump_leader_epoch("txn3", 2);

    let mut pcfg = ProducerConfig::bootstrap([mock.addr.clone()]);
    pcfg.linger = Duration::from_millis(5);
    pcfg.connections = 1;
    pcfg.transactional_id = Some("tx-batch".into());
    let producer = Producer::new(pcfg).await.unwrap();
    producer.begin_transaction().await.unwrap();
    let deadline = std::time::Instant::now() + Duration::from_secs(2);
    for p in 0..3 {
        let rec = ProduceRecord::to("txn3")
            .partition(p)
            .value(format!("txn-{p}").into_bytes());
        loop {
            match producer.try_send(rec.clone()) {
                Ok(()) => break,
                Err(Error::QueueFull) => {
                    assert!(
                        std::time::Instant::now() < deadline,
                        "try_send never left QueueFull"
                    );
                    tokio::task::yield_now().await;
                }
                Err(e) => panic!("try_send: {e}"),
            }
        }
    }
    producer.flush().await.unwrap();
    assert_eq!(
        mock.add_partitions_to_txn_calls(),
        0,
        "Produce v12 skips AddPartitionsToTxn (transaction V2), got {} calls",
        mock.add_partitions_to_txn_calls()
    );
    assert_eq!(mock.last_add_partitions_to_txn(), 0);
    assert_eq!(
        mock.last_add_partitions_to_txn_version(),
        None,
        "Produce v12 skips AddPartitionsToTxn (transaction V2)"
    );

    producer
        .send_offsets_to_transaction(
            "g",
            [
                (TopicPartition::new("txn3", 0), 1),
                (TopicPartition::new("txn3", 1), 1),
                (TopicPartition::new("txn3", 2), 1),
            ],
        )
        .await
        .unwrap();
    assert_eq!(
        mock.txn_offset_commit_calls(),
        1,
        "TxnOffsetCommit must be one RPC, got {}",
        mock.txn_offset_commit_calls()
    );
    assert_eq!(mock.last_txn_offset_commit_partitions(), 3);
    assert_eq!(
        mock.last_txn_offset_commit_version(),
        Some(5),
        "Producer must prefer TxnOffsetCommit v5 when the broker advertises it"
    );
    assert_eq!(
        mock.last_txn_offset_generation(),
        Some(-1),
        "send_offsets_to_transaction must send generation -1"
    );
    assert_eq!(
        mock.last_txn_offset_member_id().as_deref(),
        Some(""),
        "send_offsets_to_transaction must send empty member id"
    );
    assert_eq!(
        mock.last_add_offsets_to_txn_version(),
        None,
        "TxnOffsetCommit v5 skips AddOffsetsToTxn (transaction V2)"
    );
    assert_eq!(
        mock.last_txn_offset_epochs(),
        vec![e0, e1, e2],
        "TxnOffsetCommit v2+ must send Metadata current_leader_epoch"
    );
    producer.commit_transaction().await.unwrap();
    assert_eq!(
        mock.last_end_txn_version(),
        Some(5),
        "Producer must prefer EndTxn v5 when the broker advertises it"
    );
    producer.begin_transaction().await.unwrap();
    producer
        .send(
            ProduceRecord::to("txn3")
                .partition(0)
                .value(&b"after-v5"[..]),
        )
        .await
        .unwrap();
    producer.flush().await.unwrap();
    assert_eq!(
        mock.last_add_partitions_to_txn_version(),
        None,
        "Produce v12 skips AddPartitionsToTxn (transaction V2)"
    );
    assert_eq!(
        mock.last_add_partitions_producer_epoch(),
        None,
        "Produce v12 skips AddPartitionsToTxn (transaction V2)"
    );
    assert_eq!(
        mock.last_produce_producer_epoch(),
        Some(1),
        "EndTxn v5 must apply the bumped producer epoch on the next Produce"
    );
    producer.close().await.unwrap();
}

#[tokio::test]
async fn transactional_producer_finds_txn_coordinator() {
    let mock = common::Mock::start_two_node().await;
    mock.set_txn_coordinator(2);
    let mut pcfg = ProducerConfig::bootstrap([mock.addr.clone()]);
    pcfg.linger = Duration::ZERO;
    pcfg.transactional_id = Some("tx-coord".into());
    pcfg.transaction_timeout = Duration::from_secs(45);
    let producer = Producer::new(pcfg).await.unwrap();
    assert!(
        mock.find_coordinator_key_types()
            .contains(&COORDINATOR_TRANSACTION),
        "InitProducerId with transactional.id must FindCoordinator key_type=1"
    );
    assert_eq!(
        mock.last_find_coordinator_version(),
        Some(6),
        "Producer must prefer FindCoordinator v6 when the broker advertises it"
    );
    assert_eq!(
        mock.last_init_producer_id_node(),
        Some(2),
        "InitProducerId must land on the transaction coordinator, not bootstrap"
    );
    assert_eq!(
        mock.last_init_producer_id_timeout(),
        Some(45_000),
        "InitProducerId must send transaction.timeout.ms"
    );

    producer.begin_transaction().await.unwrap();
    producer
        .send(ProduceRecord::to("t").value(&b"coord"[..]))
        .await
        .unwrap();
    producer.flush().await.unwrap();
    assert_eq!(
        mock.last_add_partitions_node(),
        None,
        "Produce v12 skips AddPartitionsToTxn (transaction V2)"
    );
    producer
        .send_offsets_to_transaction("g", [(TopicPartition::new("t", 0), 1)])
        .await
        .unwrap();
    assert_eq!(
        mock.last_add_offsets_node(),
        None,
        "TxnOffsetCommit v5 skips AddOffsetsToTxn (transaction V2)"
    );
    assert!(
        mock.find_coordinator_key_types()
            .contains(&COORDINATOR_GROUP),
        "TxnOffsetCommit must FindCoordinator key_type=0"
    );
    assert_eq!(
        mock.last_txn_offset_commit_node(),
        Some(1),
        "TxnOffsetCommit must land on the group coordinator"
    );
    producer.commit_transaction().await.unwrap();
    assert_eq!(mock.last_end_txn_node(), Some(2));
    assert_eq!(
        mock.last_end_txn_version(),
        Some(5),
        "Producer must prefer EndTxn v5 when the broker advertises it"
    );

    mock.move_txn_coordinator();
    producer.begin_transaction().await.unwrap();
    producer
        .send(ProduceRecord::to("t").value(&b"moved"[..]))
        .await
        .unwrap();
    producer.commit_transaction().await.unwrap();
    assert_eq!(
        mock.last_end_txn_node(),
        Some(1),
        "EndTxn must rediscover after NOT_COORDINATOR"
    );
    producer.close().await.unwrap();
}

#[tokio::test]
async fn init_producer_id_rediscovers_after_not_coordinator() {
    let mock = common::Mock::start_two_node().await;
    mock.set_txn_coordinator(2);
    mock.stale_txn_find_once();
    let mut pcfg = ProducerConfig::bootstrap([mock.addr.clone()]);
    pcfg.linger = Duration::ZERO;
    pcfg.transactional_id = Some("tx-stale".into());
    let producer = Producer::new(pcfg).await.unwrap();
    assert_eq!(
        mock.init_producer_id_nodes(),
        vec![1, 2],
        "InitProducerId must hit the stale node then the coordinator"
    );
    assert_eq!(
        mock.init_producer_id_not_coordinator(),
        1,
        "wrong node must return NOT_COORDINATOR (16)"
    );
    assert_eq!(
        mock.last_init_producer_id_node(),
        Some(2),
        "InitProducerId must rediscover and land on the transaction coordinator"
    );
    producer.close().await.unwrap();
}

#[tokio::test]
async fn list_offsets_seek_and_read_committed_isolation() {
    let mock = common::Mock::start().await;
    let mut pcfg = ProducerConfig::bootstrap([mock.addr.clone()]);
    pcfg.linger = Duration::ZERO;
    let producer = Producer::new(pcfg).await.unwrap();
    for i in 0..3 {
        let v = format!("v{i}");
        producer
            .send(ProduceRecord::to("t").value(v.into_bytes()))
            .await
            .unwrap();
    }
    producer.close().await.unwrap();

    let mut ccfg = ConsumerConfig::bootstrap([mock.addr.clone()]);
    ccfg.max_wait_ms = 10;
    ccfg.isolation_level = IsolationLevel::ReadCommitted;
    let mut consumer = Consumer::new(ccfg).await.unwrap();
    let earliest = consumer
        .list_offsets("t", 0, EARLIEST_TIMESTAMP)
        .await
        .unwrap();
    let latest = consumer
        .list_offsets("t", 0, LATEST_TIMESTAMP)
        .await
        .unwrap();
    assert_eq!(earliest, 0);
    assert_eq!(latest, 3);
    let by_ts = consumer.list_offsets("t", 0, 0).await.unwrap();
    assert_eq!(by_ts, 0);

    consumer.assign("t", 0, 0).await.unwrap();
    consumer.seek("t", 0, 1).unwrap();
    let recs = consumer.fetch().await.unwrap();
    assert_eq!(recs[0].offset, 1);
    assert_eq!(mock.last_fetch_isolation(), 1);
}

#[tokio::test]
async fn fetch_sends_split_max_bytes() {
    let mock = common::Mock::start().await;
    let producer =
        Producer::new(ProducerConfig::bootstrap([mock.addr.clone()]).linger(Duration::ZERO))
            .await
            .unwrap();
    producer
        .send(ProduceRecord::to("t").value(&b"a"[..]))
        .await
        .unwrap();
    producer.close().await.unwrap();

    let mut consumer = Consumer::new(
        ConsumerConfig::bootstrap([mock.addr.clone()])
            .max_wait_ms(10)
            .fetch_max_bytes(4096)
            .max_partition_fetch_bytes(2048),
    )
    .await
    .unwrap();
    consumer.assign("t", 0, 0).await.unwrap();
    let recs = consumer.fetch().await.unwrap();
    assert_eq!(recs.len(), 1);
    assert_eq!(mock.last_fetch_max_bytes(), 4096);
    assert_eq!(mock.last_fetch_partition_max_bytes(), 2048);
    assert_eq!(
        mock.last_fetch_version(),
        Some(17),
        "Consumer must prefer Fetch v17 when the broker advertises it"
    );
    consumer.close().await.unwrap();
}

#[tokio::test]
async fn fetch_sends_last_fetched_epoch_after_records() {
    let mock = common::Mock::start().await;
    let producer =
        Producer::new(ProducerConfig::bootstrap([mock.addr.clone()]).linger(Duration::ZERO))
            .await
            .unwrap();
    producer
        .send(ProduceRecord::to("t").value(&b"a"[..]))
        .await
        .unwrap();
    producer.close().await.unwrap();

    let mut consumer =
        Consumer::new(ConsumerConfig::bootstrap([mock.addr.clone()]).max_wait_ms(10))
            .await
            .unwrap();
    consumer.assign("t", 0, 0).await.unwrap();
    let recs = consumer.fetch().await.unwrap();
    assert_eq!(recs.len(), 1);
    assert_eq!(
        mock.last_fetched_epoch(),
        Some(-1),
        "first Fetch has no last consumed batch"
    );

    let recs = consumer.fetch().await.unwrap();
    assert!(recs.is_empty());
    assert_eq!(
        mock.last_fetched_epoch(),
        Some(0),
        "Fetch v12+ must send LastFetchedEpoch from the last consumed batch"
    );

    consumer.seek("t", 0, 0).unwrap();
    let recs = consumer.fetch().await.unwrap();
    assert_eq!(recs.len(), 1);
    assert_eq!(
        mock.last_fetched_epoch(),
        Some(-1),
        "seek must clear LastFetchedEpoch"
    );

    consumer
        .seek_with_metadata(("t", 0), OffsetAndMetadata::new(0).with_leader_epoch(7))
        .unwrap();
    let recs = consumer.fetch().await.unwrap();
    assert_eq!(recs.len(), 1);
    assert_eq!(
        mock.last_fetched_epoch(),
        Some(7),
        "seek_with_metadata must send OffsetAndMetadata leader epoch as LastFetchedEpoch"
    );
    consumer.close().await.unwrap();
}

#[tokio::test]
async fn fetch_truncates_on_diverging_epoch() {
    let mock = common::Mock::start().await;
    let producer =
        Producer::new(ProducerConfig::bootstrap([mock.addr.clone()]).linger(Duration::ZERO))
            .await
            .unwrap();
    producer
        .send_all([
            ProduceRecord::to("t").value(&b"a"[..]),
            ProduceRecord::to("t").value(&b"b"[..]),
            ProduceRecord::to("t").value(&b"c"[..]),
        ])
        .await
        .unwrap();
    producer.close().await.unwrap();

    let mut consumer =
        Consumer::new(ConsumerConfig::bootstrap([mock.addr.clone()]).max_wait_ms(10))
            .await
            .unwrap();
    consumer.assign("t", 0, 0).await.unwrap();
    let recs = consumer.fetch().await.unwrap();
    assert_eq!(recs.len(), 3);
    assert_eq!(consumer.positions(), vec![(TopicPartition::new("t", 0), 3)]);

    mock.set_next_diverging_epoch("t", 0, 0, 1);
    let recs = consumer.fetch().await.unwrap();
    assert_eq!(
        recs.iter().map(|r| r.offset).collect::<Vec<_>>(),
        vec![1, 2],
        "DivergingEpoch must seek to EndOffset and refetch"
    );
    assert_eq!(consumer.positions(), vec![(TopicPartition::new("t", 0), 3)]);
    consumer.close().await.unwrap();
}

#[tokio::test]
async fn list_offsets_sends_current_leader_epoch() {
    let mock = common::Mock::start().await;
    let bumped = mock.bump_leader_epoch("t", 0);
    let mut ccfg = ConsumerConfig::bootstrap([mock.addr.clone()]);
    ccfg.max_wait_ms = 10;
    let mut consumer = Consumer::new(ccfg).await.unwrap();
    let latest = consumer
        .list_offsets("t", 0, LATEST_TIMESTAMP)
        .await
        .unwrap();
    assert_eq!(latest, 0);
    let got = mock
        .last_list_offsets()
        .expect("ListOffsets must send current_leader_epoch");
    assert_eq!(got.0, "t");
    assert_eq!(got.1, 0);
    assert_eq!(
        mock.last_list_offsets_version(),
        Some(10),
        "Consumer must prefer ListOffsets v10 when the broker advertises it"
    );
    assert_eq!(got.2, bumped);
    assert!(
        mock.last_offset_for_leader_epoch().is_none(),
        "fresh metadata epoch must not speak OffsetForLeaderEpoch"
    );
}

#[tokio::test]
async fn list_offsets_omits_unreliable_leader_epoch_below_metadata_v9() {
    let mock = common::Mock::start().await;
    mock.set_api_max(METADATA, 8);
    let bumped = mock.bump_leader_epoch("t", 0);
    assert!(
        bumped >= 0,
        "mock Metadata v8 still writes leader_epoch on the wire"
    );
    let mut ccfg = ConsumerConfig::bootstrap([mock.addr.clone()]);
    ccfg.max_wait_ms = 10;
    let mut consumer = Consumer::new(ccfg).await.unwrap();
    let latest = consumer
        .list_offsets("t", 0, LATEST_TIMESTAMP)
        .await
        .unwrap();
    assert_eq!(latest, 0);
    assert_eq!(
        mock.last_metadata_version(),
        Some(8),
        "broker max 8 must negotiate Metadata v8"
    );
    let got = mock
        .last_list_offsets()
        .expect("ListOffsets must send current_leader_epoch");
    assert_eq!(got.0, "t");
    assert_eq!(got.1, 0);
    assert_eq!(
        got.2,
        partitionline::protocol::records::RecordBatch::NO_PARTITION_LEADER_EPOCH,
        "Metadata versions before 9 must not retain leader epochs for ListOffsets"
    );
    consumer.close().await.unwrap();
}

#[tokio::test]
async fn list_offsets_recovers_from_fenced_leader_epoch() {
    let mock = common::Mock::start().await;
    let mut ccfg = ConsumerConfig::bootstrap([mock.addr.clone()]);
    ccfg.max_wait_ms = 10;
    let mut consumer = Consumer::new(ccfg).await.unwrap();
    let first = consumer
        .list_offsets("t", 0, LATEST_TIMESTAMP)
        .await
        .unwrap();
    assert_eq!(first, 0);
    let bumped = mock.bump_leader_epoch("t", 0);
    assert!(bumped > 0);
    let again = consumer
        .list_offsets("t", 0, LATEST_TIMESTAMP)
        .await
        .unwrap();
    assert_eq!(again, 0);
    let ofle = mock
        .last_offset_for_leader_epoch()
        .expect("fenced ListOffsets must speak OffsetForLeaderEpoch");
    assert_eq!(ofle.0, "t");
    assert_eq!(ofle.1, 0);
    let sent = mock
        .last_list_offsets()
        .expect("retry ListOffsets after recover");
    assert_eq!(sent.2, bumped);
}

#[tokio::test]
async fn list_offsets_follows_partition_leader() {
    let mock = common::Mock::start_two_node().await;
    let mut pcfg = ProducerConfig::bootstrap([mock.addr.clone()]);
    pcfg.linger = Duration::ZERO;
    let producer = Producer::new(pcfg).await.unwrap();
    producer
        .send(ProduceRecord::to("t").value(&b"lo-lead"[..]))
        .await
        .unwrap();
    producer.close().await.unwrap();

    let mut ccfg = ConsumerConfig::bootstrap([mock.addr.clone()]);
    ccfg.max_wait_ms = 10;
    let mut consumer = Consumer::new(ccfg).await.unwrap();
    let latest = consumer
        .list_offsets("t", 0, LATEST_TIMESTAMP)
        .await
        .unwrap();
    assert_eq!(latest, 1);
    assert_eq!(
        mock.last_list_offsets_node(),
        Some(2),
        "ListOffsets must land on the partition leader, not a follower"
    );

    mock.set_partition_leader("t", 0, 1);
    let again = consumer
        .list_offsets("t", 0, LATEST_TIMESTAMP)
        .await
        .unwrap();
    assert_eq!(again, 1);
    assert_eq!(
        mock.list_offsets_not_leader(),
        1,
        "stale leader must return NOT_LEADER_OR_FOLLOWER (6) once"
    );
    assert_eq!(
        mock.last_list_offsets_node(),
        Some(1),
        "ListOffsets must follow Metadata after NOT_LEADER"
    );
}

#[tokio::test]
async fn admin_list_offsets_batches_by_leader() {
    let mock = common::Mock::start_two_node().await;
    let mut admin = Admin::connect(mock.addr.clone()).await.unwrap();
    let created = admin
        .create_topics(&[NewTopic::new("u", 2, 1)], 10_000, false)
        .await
        .unwrap();
    assert_eq!(created[0].error_code, 0);

    let listed = admin
        .list_offsets([
            (("t", 0), LATEST_TIMESTAMP),
            (("u", 0), LATEST_TIMESTAMP),
            (("u", 1), LATEST_TIMESTAMP),
        ])
        .await
        .unwrap();
    assert_eq!(listed.len(), 3);
    assert_eq!(listed[0].0, TopicPartition::new("t", 0));
    assert_eq!(listed[0].0.topic(), "t");
    assert_eq!(listed[0].0.partition(), 0);
    assert_eq!(listed[0].1.offset(), listed[0].1.offset);
    assert_eq!(listed[0].1.timestamp(), listed[0].1.timestamp);
    assert_eq!(listed[1].0, TopicPartition::new("u", 0));
    assert_eq!(listed[2].0, TopicPartition::new("u", 1));
    let requests = mock.list_offsets_requests();
    assert_eq!(
        requests.len(),
        2,
        "t-0 is on node 2; u-0 and u-1 share node 1"
    );
    assert!(
        requests.iter().any(|(node, n, _, _)| *node == 2 && *n == 1),
        "t-0 must be a one-partition ListOffsets on its leader, got {requests:?}"
    );
    assert!(
        requests.iter().any(|(node, n, isolation, timeout)| {
            *node == 1 && *n == 2 && *isolation == 0 && matches!(timeout, Some(1..=30_000))
        }),
        "both u partitions must share one read-uncommitted ListOffsets on node 1, got {requests:?}"
    );

    let committed = admin
        .list_offsets_with_isolation(
            [(("t", 0), LATEST_TIMESTAMP)],
            IsolationLevel::ReadCommitted,
        )
        .await
        .unwrap();
    assert_eq!(committed.len(), 1);
    assert_eq!(
        mock.last_list_offsets_isolation(),
        Some(1),
        "list_offsets_with_isolation must send isolation=1"
    );
    let timed = admin
        .list_offsets_timeout([(("t", 0), LATEST_TIMESTAMP)], Duration::from_secs(5))
        .await
        .unwrap();
    assert_eq!(timed.len(), 1);
    assert!(
        matches!(mock.last_list_offsets_timeout(), Some(1..=5_000)),
        "ListOffsets wire TimeoutMs must be positive and within the remaining caller budget"
    );
    let timed_iso = admin
        .list_offsets_with_isolation_timeout(
            [(("t", 0), LATEST_TIMESTAMP)],
            IsolationLevel::ReadCommitted,
            Duration::from_secs(8),
        )
        .await
        .unwrap();
    assert_eq!(timed_iso.len(), 1);
    assert_eq!(mock.last_list_offsets_isolation(), Some(1));
    assert!(
        matches!(mock.last_list_offsets_timeout(), Some(1..=8_000)),
        "ListOffsets wire TimeoutMs must be positive and within the remaining caller budget"
    );
    let spec = admin
        .list_offsets([(("t", 0), OffsetSpec::latest())])
        .await
        .unwrap();
    assert_eq!(spec.len(), 1);
    assert_eq!(spec[0].0, TopicPartition::new("t", 0));
    assert_eq!(
        mock.last_list_offsets_isolation(),
        Some(0),
        "OffsetSpec::latest uses list_offsets default isolation"
    );
}

#[tokio::test]
async fn consumer_end_offsets_batches_by_leader() {
    let mock = common::Mock::start_two_node().await;
    let mut admin = Admin::connect(mock.addr.clone()).await.unwrap();
    let created = admin
        .create_topics(&[NewTopic::new("u", 2, 1)], 10_000, false)
        .await
        .unwrap();
    assert_eq!(created[0].error_code, 0);
    admin.close().await.unwrap();

    let mut consumer = Consumer::new(ConsumerConfig::bootstrap([mock.addr.clone()]))
        .await
        .unwrap();
    let listed = consumer
        .end_offsets([("t", 0), ("u", 0), ("u", 1)])
        .await
        .unwrap();
    assert_eq!(listed.len(), 3);
    assert_eq!(listed[0].0, TopicPartition::new("t", 0));
    assert_eq!(listed[1].0, TopicPartition::new("u", 0));
    assert_eq!(listed[2].0, TopicPartition::new("u", 1));
    let requests = mock.list_offsets_requests();
    assert!(
        requests.iter().any(|(node, n, _, _)| *node == 2 && *n == 1),
        "t-0 must be a one-partition ListOffsets on its leader, got {requests:?}"
    );
    assert!(
        requests
            .iter()
            .any(|(node, n, isolation, _)| *node == 1 && *n == 2 && *isolation == 0),
        "both u partitions must share one ListOffsets on node 1, got {requests:?}"
    );
    consumer.close().await.unwrap();
}

#[tokio::test]
async fn fetch_offset_out_of_range_jumps_to_log_start() {
    let mock = common::Mock::start().await;
    mock.set_empty_log_start("t", 0, 10);
    let mut ccfg = ConsumerConfig::bootstrap([mock.addr.clone()]);
    ccfg.max_wait_ms = 10;
    let mut consumer = Consumer::new(ccfg).await.unwrap();
    consumer.assign("t", 0, 0).await.unwrap();
    let recs = consumer.fetch().await.unwrap();
    assert!(recs.is_empty());
    assert_eq!(
        consumer.positions(),
        vec![(TopicPartition::new("t", 0), 10)]
    );
}

#[tokio::test]
async fn gzip_produce_fetch() {
    let mock = common::Mock::start().await;
    let mut pcfg = ProducerConfig::bootstrap([mock.addr.clone()]);
    pcfg.linger = Duration::ZERO;
    pcfg.compression = Compression::Gzip;
    let producer = Producer::new(pcfg).await.unwrap();
    producer
        .send(ProduceRecord::to("t").value(&b"gzip-hello"[..]))
        .await
        .unwrap();
    producer.close().await.unwrap();

    let mut ccfg = ConsumerConfig::bootstrap([mock.addr.clone()]);
    ccfg.max_wait_ms = 10;
    let mut consumer = Consumer::new(ccfg).await.unwrap();
    consumer.assign("t", 0, 0).await.unwrap();
    let recs = consumer.fetch().await.unwrap();
    assert_eq!(recs[0].value.as_deref(), Some(&b"gzip-hello"[..]));
}

#[tokio::test]
async fn multi_leader_fetch_dials_overlap() {
    let mock = common::Mock::start_two_node().await;
    mock.set_topic_partitions("t", 2);
    let mut pcfg = ProducerConfig::bootstrap([mock.addr.clone()]);
    pcfg.linger = Duration::ZERO;
    let producer = Producer::new(pcfg).await.unwrap();
    producer
        .send(ProduceRecord::to("t").partition(0).value(&b"fast-a"[..]))
        .await
        .unwrap();
    producer
        .send(ProduceRecord::to("t").partition(1).value(&b"fast-b"[..]))
        .await
        .unwrap();
    producer.close().await.unwrap();
    let mut ccfg = ConsumerConfig::bootstrap([mock.addr.clone()]);
    ccfg.max_wait_ms = 10;
    ccfg.request_timeout = Duration::from_secs(3);
    let mut consumer = Consumer::new(ccfg).await.unwrap();
    consumer
        .assign_many([(("t", 0), 0i64), (("t", 1), 0)])
        .await
        .unwrap();
    let before = mock.api_versions_versions().len();
    mock.set_api_versions_delay(Duration::from_millis(250));
    let started = Instant::now();
    let recs = consumer
        .fetch_timeout(Duration::from_secs(3))
        .await
        .unwrap();
    let elapsed = started.elapsed();
    assert!(
        elapsed < Duration::from_millis(400),
        "leader dials ran one after another: {elapsed:?}"
    );
    assert!(
        mock.api_versions_versions().len() == before + 2,
        "both dedicated leader sockets should negotiate in parallel, saw {}",
        mock.api_versions_versions().len() - before
    );
    assert_eq!(recs.len(), 2, "{recs:?}");
    consumer.close().await.unwrap();
}

#[tokio::test]
async fn snappy_produce_fetch() {
    let mock = common::Mock::start().await;
    let mut pcfg = ProducerConfig::bootstrap([mock.addr.clone()]);
    pcfg.linger = Duration::ZERO;
    pcfg.compression = Compression::Snappy;
    let producer = Producer::new(pcfg).await.unwrap();
    producer
        .send(ProduceRecord::to("t").value(&b"snappy-hello"[..]))
        .await
        .unwrap();
    producer.close().await.unwrap();

    let mut ccfg = ConsumerConfig::bootstrap([mock.addr.clone()]);
    ccfg.max_wait_ms = 10;
    let mut consumer = Consumer::new(ccfg).await.unwrap();
    consumer.assign("t", 0, 0).await.unwrap();
    let recs = consumer.fetch().await.unwrap();
    assert_eq!(recs[0].value.as_deref(), Some(&b"snappy-hello"[..]));
}

#[tokio::test]
async fn lz4_produce_fetch() {
    let mock = common::Mock::start().await;
    let mut pcfg = ProducerConfig::bootstrap([mock.addr.clone()]);
    pcfg.linger = Duration::ZERO;
    pcfg.compression = Compression::Lz4;
    let producer = Producer::new(pcfg).await.unwrap();
    producer
        .send(ProduceRecord::to("t").value(&b"lz4-hello"[..]))
        .await
        .unwrap();
    producer.close().await.unwrap();

    let mut ccfg = ConsumerConfig::bootstrap([mock.addr.clone()]);
    ccfg.max_wait_ms = 10;
    let mut consumer = Consumer::new(ccfg).await.unwrap();
    consumer.assign("t", 0, 0).await.unwrap();
    let recs = consumer.fetch().await.unwrap();
    assert_eq!(recs[0].value.as_deref(), Some(&b"lz4-hello"[..]));
}

#[tokio::test]
async fn sasl_scram_sha256_then_produce() {
    let mock = common::Mock::start_with_scram(("alice".into(), "secret".into())).await;
    let mut pcfg = ProducerConfig::bootstrap([mock.addr.clone()]);
    pcfg.linger = Duration::ZERO;
    pcfg.sasl_scram = Some(("alice".into(), "secret".into()));
    let producer = Producer::new(pcfg).await.unwrap();
    let md = producer
        .send(ProduceRecord::to("t").value(&b"scram-ok"[..]))
        .await
        .unwrap();
    assert_eq!(md.offset, 0);
    producer.close().await.unwrap();
}

#[tokio::test]
async fn sasl_scram_sha512_then_produce() {
    let mock = common::Mock::start_with_scram_sha512(("alice".into(), "secret".into())).await;
    let mut pcfg = ProducerConfig::bootstrap([mock.addr.clone()]);
    pcfg.linger = Duration::ZERO;
    pcfg.sasl_scram_sha512 = Some(("alice".into(), "secret".into()));
    let producer = Producer::new(pcfg).await.unwrap();
    let md = producer
        .send(ProduceRecord::to("t").value(&b"scram512-ok"[..]))
        .await
        .unwrap();
    assert_eq!(md.offset, 0);
    producer.close().await.unwrap();
}

#[tokio::test]
async fn sasl_oauthbearer_then_produce() {
    let mock = common::Mock::start_with_oauthbearer("alice".into()).await;
    let mut pcfg = ProducerConfig::bootstrap([mock.addr.clone()]);
    pcfg.linger = Duration::ZERO;
    pcfg.sasl_oauthbearer = Some("alice".into());
    let producer = Producer::new(pcfg).await.unwrap();
    let md = producer
        .send(ProduceRecord::to("t").value(&b"oauth-ok"[..]))
        .await
        .unwrap();
    assert_eq!(md.offset, 0);
    producer.close().await.unwrap();
}

#[tokio::test]
async fn sasl_oidc_then_produce() {
    let token_url =
        common::start_oidc_token_endpoint("cid".into(), "csecret".into(), "alice".into()).await;
    let mock = common::Mock::start_with_oauthbearer("alice".into()).await;
    let mut pcfg = ProducerConfig::bootstrap([mock.addr.clone()]);
    pcfg.linger = Duration::ZERO;
    pcfg.sasl_oauthbearer_oidc = Some(OidcConfig::new(token_url, "cid", "csecret"));
    let producer = Producer::new(pcfg).await.unwrap();
    let md = producer
        .send(ProduceRecord::to("t").value(&b"oidc-ok"[..]))
        .await
        .unwrap();
    assert_eq!(md.offset, 0);
    producer.close().await.unwrap();
}

#[tokio::test]
async fn sasl_oidc_https_then_produce() {
    let (token_url, tls) =
        common::start_oidc_token_endpoint_tls("cid".into(), "csecret".into(), "alice".into()).await;
    let mock = common::Mock::start_with_oauthbearer("alice".into()).await;
    let mut pcfg = ProducerConfig::bootstrap([mock.addr.clone()]);
    pcfg.linger = Duration::ZERO;
    let mut oidc = OidcConfig::new(token_url, "cid", "csecret");
    oidc.tls = Some(tls);
    pcfg.sasl_oauthbearer_oidc = Some(oidc);
    let producer = Producer::new(pcfg).await.unwrap();
    let md = producer
        .send(ProduceRecord::to("t").value(&b"oidc-https"[..]))
        .await
        .unwrap();
    assert_eq!(md.offset, 0);
    producer.close().await.unwrap();
}

#[tokio::test]
async fn sasl_oidc_https_without_trust_fails() {
    let (token_url, _tls) =
        common::start_oidc_token_endpoint_tls("cid".into(), "csecret".into(), "alice".into()).await;
    let mock = common::Mock::start_with_oauthbearer("alice".into()).await;
    let mut pcfg = ProducerConfig::bootstrap([mock.addr.clone()]);
    pcfg.sasl_oauthbearer_oidc = Some(OidcConfig::new(token_url, "cid", "csecret"));
    let err = match Producer::new(pcfg).await {
        Err(e) => e,
        Ok(_) => panic!("https oidc without trusted CA must fail"),
    };
    match err {
        Error::Io(_) | Error::Protocol(_) | Error::Timeout => {}
        other => panic!("expected tls failure, got {other}"),
    }
}

#[tokio::test]
async fn sasl_oidc_then_fetch() {
    let token_url =
        common::start_oidc_token_endpoint("cid".into(), "csecret".into(), "alice".into()).await;
    let mock = common::Mock::start_with_oauthbearer("alice".into()).await;
    let mut pcfg = ProducerConfig::bootstrap([mock.addr.clone()]);
    pcfg.linger = Duration::ZERO;
    pcfg.sasl_oauthbearer_oidc = Some(OidcConfig::new(token_url.clone(), "cid", "csecret"));
    let producer = Producer::new(pcfg).await.unwrap();
    let md = producer
        .send(ProduceRecord::to("t").value(&b"oidc-fetch"[..]))
        .await
        .unwrap();
    producer.close().await.unwrap();
    let mut ccfg = ConsumerConfig::bootstrap([mock.addr.clone()]);
    ccfg.sasl_oauthbearer_oidc = Some(OidcConfig::new(token_url, "cid", "csecret"));
    let mut consumer = Consumer::new(ccfg).await.unwrap();
    consumer.assign("t", md.partition, md.offset).await.unwrap();
    let recs = consumer.fetch().await.unwrap();
    assert_eq!(recs[0].value.as_deref(), Some(&b"oidc-fetch"[..]));
}

#[tokio::test]
async fn sasl_oidc_bad_secret_fails() {
    let token_url =
        common::start_oidc_token_endpoint("cid".into(), "csecret".into(), "alice".into()).await;
    let mock = common::Mock::start_with_oauthbearer("alice".into()).await;
    let mut pcfg = ProducerConfig::bootstrap([mock.addr.clone()]);
    pcfg.sasl_oauthbearer_oidc = Some(OidcConfig::new(token_url, "cid", "wrong"));
    let err = match Producer::new(pcfg).await {
        Err(e) => e,
        Ok(_) => panic!("bad oidc secret must fail"),
    };
    match err {
        Error::Protocol(m) => assert!(m.contains("401") || m.contains("oidc"), "{m}"),
        other => panic!("expected oidc HTTP failure, got {other}"),
    }
}

#[tokio::test]
async fn sasl_oidc_bad_url_fails() {
    let bound = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = bound.local_addr().unwrap();
    drop(bound);
    let mock = common::Mock::start_with_oauthbearer("alice".into()).await;
    let mut pcfg = ProducerConfig::bootstrap([mock.addr.clone()]);
    pcfg.sasl_oauthbearer_oidc = Some(OidcConfig::new(
        format!("http://{addr}/oauth/token"),
        "cid",
        "csecret",
    ));
    let err = match Producer::new(pcfg).await {
        Err(e) => e,
        Ok(_) => panic!("closed token URL must fail"),
    };
    match err {
        Error::Io(_) | Error::Timeout | Error::Protocol(_) => {}
        other => panic!("expected token URL failure, got {other}"),
    }
}

#[tokio::test]
async fn sasl_oauthbearer_bad_principal_fails() {
    let mock = common::Mock::start_with_oauthbearer("alice".into()).await;
    let mut pcfg = ProducerConfig::bootstrap([mock.addr.clone()]);
    pcfg.sasl_oauthbearer = Some("eve".into());
    let err = match Producer::new(pcfg).await {
        Err(e) => e,
        Ok(_) => panic!("bad oauth principal must fail"),
    };
    match err {
        Error::Broker { code, .. } => assert_eq!(code, error::SASL_AUTHENTICATION_FAILED),
        other => panic!("expected broker SASL_AUTHENTICATION_FAILED, got {other}"),
    }
}

#[tokio::test]
async fn sasl_scram_bad_password_fails() {
    let mock = common::Mock::start_with_scram(("alice".into(), "secret".into())).await;
    let mut pcfg = ProducerConfig::bootstrap([mock.addr.clone()]);
    pcfg.sasl_scram = Some(("alice".into(), "wrong".into()));
    let err = match Producer::new(pcfg).await {
        Err(e) => e,
        Ok(_) => panic!("bad scram password must fail"),
    };
    match err {
        Error::Broker { code, .. } => assert_eq!(code, error::SASL_AUTHENTICATION_FAILED),
        other => panic!("expected broker SASL_AUTHENTICATION_FAILED, got {other}"),
    }
}

#[tokio::test]
async fn sasl_plain_then_produce() {
    let mock = common::Mock::start_with_sasl(Some(("alice".into(), "secret".into()))).await;
    let mut pcfg = ProducerConfig::bootstrap([mock.addr.clone()]);
    pcfg.linger = Duration::ZERO;
    pcfg.sasl_plain = Some(("alice".into(), "secret".into()));
    let producer = Producer::new(pcfg).await.unwrap();
    assert_eq!(
        mock.last_sasl_handshake_version(),
        Some(1),
        "Producer must prefer SaslHandshake v1 when the broker advertises it"
    );
    assert_eq!(
        mock.last_sasl_handshake_correlation(),
        Some(partitionline::net::MIN_RESERVED_CORRELATION_ID),
        "SaslHandshake uses SaslClientAuthenticator reserved correlation ids"
    );
    assert_eq!(
        mock.last_sasl_authenticate_version(),
        Some(2),
        "Producer must prefer SaslAuthenticate v2 when the broker advertises it"
    );
    assert_eq!(
        mock.last_sasl_authenticate_correlation(),
        Some(partitionline::net::MIN_RESERVED_CORRELATION_ID + 1),
        "SaslAuthenticate continues the reserved range after handshake"
    );
    let md = producer
        .send(ProduceRecord::to("t").value(&b"sasl-ok"[..]))
        .await
        .unwrap();
    assert_eq!(md.offset, 0);
    producer.close().await.unwrap();
}

#[tokio::test]
async fn sasl_authenticate_negotiates_v0_when_broker_caps() {
    let mock = common::Mock::start_with_sasl(Some(("alice".into(), "secret".into()))).await;
    mock.set_api_max(SASL_AUTHENTICATE, 0);
    let mut pcfg = ProducerConfig::bootstrap([mock.addr.clone()]);
    pcfg.linger = Duration::ZERO;
    pcfg.sasl_plain = Some(("alice".into(), "secret".into()));
    let producer = Producer::new(pcfg).await.unwrap();
    assert_eq!(
        mock.last_sasl_handshake_version(),
        Some(1),
        "handshake stays v1 when only authenticate is capped"
    );
    assert_eq!(
        mock.last_sasl_authenticate_version(),
        Some(0),
        "client must speak SaslAuthenticate v0 when the broker max is 0"
    );
    producer.close().await.unwrap();
}

#[tokio::test]
async fn sasl_authenticate_negotiates_v1_when_broker_caps() {
    let mock = common::Mock::start_with_sasl(Some(("alice".into(), "secret".into()))).await;
    mock.set_api_max(SASL_AUTHENTICATE, 1);
    let mut pcfg = ProducerConfig::bootstrap([mock.addr.clone()]);
    pcfg.linger = Duration::ZERO;
    pcfg.sasl_plain = Some(("alice".into(), "secret".into()));
    let producer = Producer::new(pcfg).await.unwrap();
    assert_eq!(
        mock.last_sasl_authenticate_version(),
        Some(1),
        "client must speak SaslAuthenticate v1 when the broker max is 1"
    );
    producer.close().await.unwrap();
}

#[tokio::test]
async fn sasl_handshake_negotiates_v0_when_broker_caps() {
    let mock = common::Mock::start_with_sasl(Some(("alice".into(), "secret".into()))).await;
    mock.set_api_max(SASL_HANDSHAKE, 0);
    let mut pcfg = ProducerConfig::bootstrap([mock.addr.clone()]);
    pcfg.linger = Duration::ZERO;
    pcfg.sasl_plain = Some(("alice".into(), "secret".into()));
    let producer = Producer::new(pcfg).await.unwrap();
    assert_eq!(
        mock.last_sasl_handshake_version(),
        Some(0),
        "client must speak SaslHandshake v0 when the broker max is 0"
    );
    producer.close().await.unwrap();
}

#[tokio::test]
async fn two_members_range_partition_all() {
    let mock = common::Mock::start().await;
    let mut admin = Admin::new(AdminConfig::bootstrap([mock.addr.clone()]))
        .await
        .unwrap();
    let created = admin
        .create_topics(&[NewTopic::new("g4", 4, 1)], 10_000, false)
        .await
        .unwrap();
    assert_eq!(created[0].error_code, 0);

    let mut ccfg = ConsumerConfig::bootstrap([mock.addr.clone()]);
    ccfg.max_wait_ms = 10;
    let mut a = ConsumerGroup::join(ccfg.clone(), "rg", "g4").await.unwrap();
    assert_eq!(a.assignment().len(), 4, "solo member gets every partition");

    let b_join = tokio::spawn({
        let ccfg = ccfg.clone();
        async move { ConsumerGroup::join(ccfg, "rg", "g4").await }
    });
    tokio::time::sleep(Duration::from_millis(350)).await;
    drop(a.poll().await);
    let mut b = b_join.await.unwrap().unwrap();
    let a_parts: std::collections::HashSet<i32> =
        a.assignment().iter().map(|tp| tp.partition).collect();
    let b_parts: std::collections::HashSet<i32> =
        b.assignment().iter().map(|tp| tp.partition).collect();
    assert!(a_parts.is_disjoint(&b_parts), "range must not overlap");
    let union: std::collections::HashSet<i32> = a_parts.union(&b_parts).copied().collect();
    assert_eq!(union.len(), 4, "union of assignments is all partitions");
    tokio::time::sleep(Duration::from_millis(350)).await;
    assert!(
        mock.heartbeat_total("rg") >= 2,
        "heartbeat loop must run after join, got {}",
        mock.heartbeat_total("rg")
    );

    a.leave().await.unwrap();
    tokio::time::sleep(Duration::from_millis(350)).await;
    drop(b.poll().await);
    assert_eq!(
        b.assignment().len(),
        4,
        "remaining member covers all partitions after leave"
    );
}

#[tokio::test]
async fn two_members_sticky_partition_all() {
    let mock = common::Mock::start().await;
    let mut admin = Admin::new(AdminConfig::bootstrap([mock.addr.clone()]))
        .await
        .unwrap();
    assert_eq!(
        admin
            .create_topics(&[NewTopic::new("s4", 4, 1)], 10_000, false)
            .await
            .unwrap()[0]
            .error_code,
        0
    );
    let mut ccfg = ConsumerConfig::bootstrap([mock.addr.clone()]);
    ccfg.max_wait_ms = 10;
    let mut a = ConsumerGroup::join_sticky(ccfg.clone(), "sg", "s4")
        .await
        .unwrap();
    let b_join = tokio::spawn({
        let ccfg = ccfg.clone();
        async move { ConsumerGroup::join_sticky(ccfg, "sg", "s4").await }
    });
    tokio::time::sleep(Duration::from_millis(350)).await;
    drop(a.poll().await);
    let b = b_join.await.unwrap().unwrap();
    let a_parts: std::collections::HashSet<i32> =
        a.assignment().iter().map(|tp| tp.partition).collect();
    let b_parts: std::collections::HashSet<i32> =
        b.assignment().iter().map(|tp| tp.partition).collect();
    assert!(a_parts.is_disjoint(&b_parts));
    assert_eq!(a_parts.len(), 2);
    assert_eq!(b_parts.len(), 2);
}

#[tokio::test]
async fn consumer_group_join_fetch_commit() {
    let mock = common::Mock::start().await;
    let mut pcfg = ProducerConfig::bootstrap([mock.addr.clone()]);
    pcfg.linger = Duration::ZERO;
    let producer = Producer::new(pcfg).await.unwrap();
    producer
        .send(ProduceRecord::to("t").value(&b"grouped"[..]))
        .await
        .unwrap();
    producer.close().await.unwrap();

    let mut ccfg = ConsumerConfig::bootstrap([mock.addr.clone()]);
    ccfg.max_wait_ms = 10;
    let mut group = ConsumerGroup::join(ccfg, "g1", "t").await.unwrap();
    assert_eq!(mock.last_group_instance_id(), None);
    assert_eq!(
        mock.last_find_coordinator_version(),
        Some(6),
        "ConsumerGroup must prefer FindCoordinator v6 when the broker advertises it"
    );
    assert_eq!(
        mock.last_offset_fetch_version(),
        Some(9),
        "ConsumerGroup must prefer OffsetFetch v9 when the broker advertises it"
    );
    assert_eq!(
        mock.last_offset_fetch_require_stable(),
        Some(false),
        "ReadUncommitted OffsetFetch must send RequireStable false"
    );
    assert_eq!(
        mock.last_sync_group_version(),
        Some(5),
        "ConsumerGroup must prefer SyncGroup v5 when the broker advertises it"
    );
    assert_eq!(
        mock.last_join_group_version(),
        Some(9),
        "ConsumerGroup must prefer JoinGroup v9 when the broker advertises it"
    );
    assert_eq!(
        mock.join_group_calls(),
        2,
        "dynamic JoinGroup v9 must two-step on MEMBER_ID_REQUIRED"
    );
    assert_eq!(
        mock.last_join_group_reason(),
        None,
        "first JoinGroup must send a null Reason"
    );
    assert_eq!(
        mock.last_join_protocols_n(),
        Some(1),
        "join() must send JoinGroup Protocols of 1"
    );
    let recs = group.poll().await.unwrap();
    assert_eq!(recs.len(), 1);
    assert_eq!(recs[0].value.as_deref(), Some(&b"grouped"[..]));
    group.commit().await.unwrap();
    assert_eq!(
        mock.last_offset_commit_version(),
        Some(9),
        "ConsumerGroup must prefer OffsetCommit v9 when the broker advertises it"
    );
}

#[tokio::test]
async fn join_with_assignors_sends_protocols_of_n() {
    let mock = common::Mock::start().await;
    let mut pcfg = ProducerConfig::bootstrap([mock.addr.clone()]);
    pcfg.linger = Duration::ZERO;
    let producer = Producer::new(pcfg).await.unwrap();
    producer
        .send(ProduceRecord::to("t").value(&b"assignors"[..]))
        .await
        .unwrap();
    producer.close().await.unwrap();

    let mut ccfg = ConsumerConfig::bootstrap([mock.addr.clone()]);
    ccfg.max_wait_ms = 10;
    let mut group = ConsumerGroup::join_with_assignors(
        ccfg,
        "g-assignors",
        "t",
        ["range", "cooperative-sticky"],
    )
    .await
    .unwrap();
    assert_eq!(
        mock.last_join_protocols_n(),
        Some(2),
        "join_with_assignors must send JoinGroup Protocols of N"
    );
    let recs = group.poll().await.unwrap();
    assert_eq!(recs.len(), 1);
    assert_eq!(recs[0].value.as_deref(), Some(&b"assignors"[..]));
    // A rejoin has an owned partition and a generation. Keep advertising both
    // protocols even after the coordinator picked one on the initial join.
    let joins = mock.join_group_calls();
    group.enforce_rebalance();
    let _records = group.poll().await.unwrap();
    assert!(mock.join_group_calls() > joins);
    assert_eq!(mock.last_join_protocols_n(), Some(2));
    group.leave().await.unwrap();
}

#[tokio::test]
async fn find_coordinator_negotiates_below_v6_when_broker_caps() {
    let mock = common::Mock::start().await;
    mock.set_api_max(FIND_COORDINATOR, 4);
    let mut ccfg = ConsumerConfig::bootstrap([mock.addr.clone()]);
    ccfg.max_wait_ms = 10;
    let _group = ConsumerGroup::join(ccfg, "g4", "t").await.unwrap();
    assert_eq!(
        mock.last_find_coordinator_version(),
        Some(4),
        "client must speak FindCoordinator v4 when the broker max is 4"
    );

    let mock = common::Mock::start().await;
    mock.set_api_max(FIND_COORDINATOR, 3);
    let mut ccfg = ConsumerConfig::bootstrap([mock.addr.clone()]);
    ccfg.max_wait_ms = 10;
    let _group = ConsumerGroup::join(ccfg, "g3", "t").await.unwrap();
    assert_eq!(
        mock.last_find_coordinator_version(),
        Some(3),
        "client must speak FindCoordinator v3 when the broker max is 3"
    );
}

#[tokio::test]
async fn offset_commit_negotiates_below_v9_when_broker_caps() {
    let mock = common::Mock::start().await;
    mock.set_api_max(OFFSET_COMMIT, 8);
    let mut ccfg = ConsumerConfig::bootstrap([mock.addr.clone()]);
    ccfg.max_wait_ms = 10;
    let mut group = ConsumerGroup::join(ccfg, "oc8", "t").await.unwrap();
    group.commit().await.unwrap();
    assert_eq!(
        mock.last_offset_commit_version(),
        Some(8),
        "client must speak OffsetCommit v8 when the broker max is 8"
    );
    group.leave().await.unwrap();

    let mock = common::Mock::start().await;
    mock.set_api_max(OFFSET_COMMIT, 7);
    let mut ccfg = ConsumerConfig::bootstrap([mock.addr.clone()]);
    ccfg.max_wait_ms = 10;
    ccfg.group_instance_id = Some("worker-oc7".into());
    let mut group = ConsumerGroup::join(ccfg, "oc7", "t").await.unwrap();
    group.commit().await.unwrap();
    assert_eq!(
        mock.last_offset_commit_version(),
        Some(7),
        "client must speak OffsetCommit v7 when the broker max is 7"
    );
    group.leave().await.unwrap();

    let mock = common::Mock::start().await;
    mock.set_api_max(OFFSET_COMMIT, 6);
    let mut static_ccfg = ConsumerConfig::bootstrap([mock.addr.clone()]);
    static_ccfg.max_wait_ms = 10;
    static_ccfg.group_instance_id = Some("worker-oc6".into());
    let mut static_group = ConsumerGroup::join(static_ccfg, "oc6-static", "t")
        .await
        .unwrap();
    assert!(matches!(
        static_group.commit().await,
        Err(Error::Unsupported(_))
    ));
    static_group.leave().await.unwrap();

    let mut ccfg = ConsumerConfig::bootstrap([mock.addr.clone()]);
    ccfg.max_wait_ms = 10;
    let mut group = ConsumerGroup::join(ccfg, "oc6", "t").await.unwrap();
    group.commit().await.unwrap();
    assert_eq!(
        mock.last_offset_commit_version(),
        Some(6),
        "client must speak OffsetCommit v6 when the broker max is 6"
    );
    group.leave().await.unwrap();

    let mock = common::Mock::start().await;
    mock.set_api_max(OFFSET_COMMIT, 5);
    let mut ccfg = ConsumerConfig::bootstrap([mock.addr.clone()]);
    ccfg.max_wait_ms = 10;
    let mut group = ConsumerGroup::join(ccfg, "oc5", "t").await.unwrap();
    group.commit().await.unwrap();
    assert_eq!(
        mock.last_offset_commit_version(),
        Some(5),
        "client must speak OffsetCommit v5 when the broker max is 5"
    );
    group.leave().await.unwrap();

    let mock = common::Mock::start().await;
    mock.set_api_max(OFFSET_COMMIT, 2);
    let mut ccfg = ConsumerConfig::bootstrap([mock.addr.clone()]);
    ccfg.max_wait_ms = 10;
    let mut group = ConsumerGroup::join(ccfg, "oc2", "t").await.unwrap();
    group.commit().await.unwrap();
    assert_eq!(
        mock.last_offset_commit_version(),
        Some(2),
        "client must speak OffsetCommit v2 when the broker max is 2"
    );
    group.leave().await.unwrap();
}

#[tokio::test]
async fn offset_fetch_negotiates_below_v9_when_broker_caps() {
    let mock = common::Mock::start().await;
    mock.set_api_max(OFFSET_FETCH, 7);
    let mut ccfg = ConsumerConfig::bootstrap([mock.addr.clone()]);
    ccfg.max_wait_ms = 10;
    let _group = ConsumerGroup::join(ccfg, "of7", "t").await.unwrap();
    assert_eq!(
        mock.last_offset_fetch_version(),
        Some(7),
        "client must speak OffsetFetch v7 when the broker max is 7"
    );

    let mock = common::Mock::start().await;
    mock.set_api_max(OFFSET_FETCH, 5);
    let mut ccfg = ConsumerConfig::bootstrap([mock.addr.clone()]);
    ccfg.max_wait_ms = 10;
    let _group = ConsumerGroup::join(ccfg, "of5", "t").await.unwrap();
    assert_eq!(
        mock.last_offset_fetch_version(),
        Some(5),
        "client must speak OffsetFetch v5 when the broker max is 5"
    );

    let mock = common::Mock::start().await;
    mock.set_api_max(OFFSET_FETCH, 4);
    let mut ccfg = ConsumerConfig::bootstrap([mock.addr.clone()]);
    ccfg.max_wait_ms = 10;
    let _group = ConsumerGroup::join(ccfg, "of4", "t").await.unwrap();
    assert_eq!(
        mock.last_offset_fetch_version(),
        Some(4),
        "client must speak OffsetFetch v4 when the broker max is 4"
    );

    let mock = common::Mock::start().await;
    mock.set_api_max(OFFSET_FETCH, 2);
    let mut ccfg = ConsumerConfig::bootstrap([mock.addr.clone()]);
    ccfg.max_wait_ms = 10;
    let _group = ConsumerGroup::join(ccfg, "of2", "t").await.unwrap();
    assert_eq!(
        mock.last_offset_fetch_version(),
        Some(2),
        "client must speak OffsetFetch v2 when the broker max is 2"
    );

    let mock = common::Mock::start().await;
    mock.set_api_max(OFFSET_FETCH, 1);
    let mut ccfg = ConsumerConfig::bootstrap([mock.addr.clone()]);
    ccfg.max_wait_ms = 10;
    let _group = ConsumerGroup::join(ccfg, "of1", "t").await.unwrap();
    assert_eq!(
        mock.last_offset_fetch_version(),
        Some(1),
        "client must speak OffsetFetch v1 when the broker max is 1"
    );
}

#[tokio::test]
async fn offset_fetch_read_committed_sets_require_stable() {
    let mock = common::Mock::start().await;
    let mut ccfg = ConsumerConfig::bootstrap([mock.addr.clone()]);
    ccfg.max_wait_ms = 10;
    ccfg.isolation_level = IsolationLevel::ReadCommitted;
    let _group = ConsumerGroup::join(ccfg, "of-rs", "t").await.unwrap();
    assert_eq!(
        mock.last_offset_fetch_require_stable(),
        Some(true),
        "ReadCommitted OffsetFetch must send RequireStable true"
    );
    assert_eq!(
        mock.last_offset_fetch_null_topics(),
        Some(false),
        "group assign OffsetFetch names assigned partitions"
    );
    assert_eq!(
        mock.last_offset_fetch_group_count(),
        1,
        "classic group assign OffsetFetch is one group"
    );
}

#[tokio::test]
async fn admin_list_consumer_group_offsets_for_groups_falls_back_below_v8() {
    let mock = common::Mock::start().await;
    mock.set_api_max(OFFSET_FETCH, 7);
    let mut admin = Admin::new(AdminConfig::bootstrap([mock.addr.clone()]))
        .await
        .unwrap();
    admin
        .alter_consumer_group_offsets(
            "g1",
            [(TopicPartition::new("t", 0), OffsetAndMetadata::new(1))],
        )
        .await
        .unwrap();
    admin
        .alter_consumer_group_offsets(
            "g2",
            [(TopicPartition::new("t", 0), OffsetAndMetadata::new(2))],
        )
        .await
        .unwrap();
    let before = mock.offset_fetch_calls();
    let listed = admin
        .list_consumer_group_offsets_for_groups([
            (
                "g1",
                ListConsumerGroupOffsetsSpec::topic_partitions([TopicPartition::new("t", 0)]),
            ),
            (
                "g2",
                ListConsumerGroupOffsetsSpec::topic_partitions([TopicPartition::new("t", 0)]),
            ),
        ])
        .await
        .unwrap();
    assert_eq!(listed.len(), 2);
    assert_eq!(listed[0].1[0].1.offset, 1);
    assert_eq!(listed[1].1[0].1.offset, 2);
    assert_eq!(
        mock.last_offset_fetch_version(),
        Some(7),
        "OffsetFetch max 7 must not speak Groups"
    );
    assert_eq!(
        mock.last_offset_fetch_group_count(),
        1,
        "v1–v7 fallback is one group per RPC"
    );
    assert_eq!(
        mock.offset_fetch_calls().saturating_sub(before),
        2,
        "v1–v7 must send one OffsetFetch per group"
    );
    admin.close().await.unwrap();
}

#[tokio::test]
async fn admin_list_consumer_group_offsets_for_groups_batches_find_coordinator() {
    let mock = common::Mock::start().await;
    let mut admin = Admin::new(AdminConfig::bootstrap([mock.addr.clone()]))
        .await
        .unwrap();
    admin
        .alter_consumer_group_offsets(
            "g1",
            [(TopicPartition::new("t", 0), OffsetAndMetadata::new(1))],
        )
        .await
        .unwrap();
    admin
        .alter_consumer_group_offsets(
            "g2",
            [(TopicPartition::new("t", 0), OffsetAndMetadata::new(2))],
        )
        .await
        .unwrap();
    let before_find = mock.find_coordinator_calls();
    let before_fetch = mock.offset_fetch_calls();
    let listed = admin
        .list_consumer_group_offsets_for_groups([
            (
                "g1",
                ListConsumerGroupOffsetsSpec::topic_partitions([TopicPartition::new("t", 0)]),
            ),
            (
                "g2",
                ListConsumerGroupOffsetsSpec::topic_partitions([TopicPartition::new("t", 0)]),
            ),
        ])
        .await
        .unwrap();
    assert_eq!(listed.len(), 2);
    assert_eq!(
        mock.last_find_coordinator_key_count(),
        2,
        "listConsumerGroupOffsets(Map) must send CoordinatorKeys of N on v4+"
    );
    assert_eq!(
        mock.find_coordinator_calls().saturating_sub(before_find),
        1,
        "groups that share a coordinator must be one FindCoordinator"
    );
    assert_eq!(
        mock.offset_fetch_calls().saturating_sub(before_fetch),
        1,
        "groups that share a coordinator must be one OffsetFetch"
    );
    admin.close().await.unwrap();

    let mock = common::Mock::start().await;
    mock.set_api_max(FIND_COORDINATOR, 3);
    let mut admin = Admin::new(AdminConfig::bootstrap([mock.addr.clone()]))
        .await
        .unwrap();
    admin
        .alter_consumer_group_offsets(
            "g1",
            [(TopicPartition::new("t", 0), OffsetAndMetadata::new(1))],
        )
        .await
        .unwrap();
    admin
        .alter_consumer_group_offsets(
            "g2",
            [(TopicPartition::new("t", 0), OffsetAndMetadata::new(2))],
        )
        .await
        .unwrap();
    let before_find = mock.find_coordinator_calls();
    let before_fetch = mock.offset_fetch_calls();
    let listed = admin
        .list_consumer_group_offsets_for_groups([
            (
                "g1",
                ListConsumerGroupOffsetsSpec::topic_partitions([TopicPartition::new("t", 0)]),
            ),
            (
                "g2",
                ListConsumerGroupOffsetsSpec::topic_partitions([TopicPartition::new("t", 0)]),
            ),
        ])
        .await
        .unwrap();
    assert_eq!(listed.len(), 2);
    assert_eq!(
        mock.last_find_coordinator_version(),
        Some(3),
        "client must speak FindCoordinator v3 when the broker max is 3"
    );
    assert_eq!(
        mock.last_find_coordinator_key_count(),
        1,
        "FindCoordinator v1–v3 is one key per RPC"
    );
    assert_eq!(
        mock.find_coordinator_calls().saturating_sub(before_find),
        2,
        "v1–v3 must send one FindCoordinator per group"
    );
    assert_eq!(
        mock.last_offset_fetch_group_count(),
        2,
        "OffsetFetch v8+ Groups of N still batches when FindCoordinator is v3"
    );
    assert_eq!(
        mock.offset_fetch_calls().saturating_sub(before_fetch),
        1,
        "OffsetFetch v8+ is still one RPC per coordinator"
    );
    admin.close().await.unwrap();
}

#[tokio::test]
async fn heartbeat_negotiates_v4_when_broker_advertises() {
    let mock = common::Mock::start().await;
    let mut ccfg = ConsumerConfig::bootstrap([mock.addr.clone()]);
    ccfg.max_wait_ms = 10;
    let group = ConsumerGroup::join(ccfg, "hb4", "t").await.unwrap();
    common::wait_pred("classic Heartbeat v4", || mock.heartbeat_total("hb4") >= 1).await;
    assert_eq!(
        mock.last_heartbeat_version(),
        Some(4),
        "ConsumerGroup must prefer Heartbeat v4 when the broker advertises it"
    );
    group.leave().await.unwrap();
    assert_eq!(
        mock.last_leave_group_version(),
        Some(5),
        "ConsumerGroup must prefer LeaveGroup v5 when the broker advertises it"
    );
}

#[tokio::test]
async fn leave_group_negotiates_v0_when_broker_caps() {
    let mock = common::Mock::start().await;
    mock.set_api_max(LEAVE_GROUP, 0);
    let mut ccfg = ConsumerConfig::bootstrap([mock.addr.clone()]);
    ccfg.max_wait_ms = 10;
    let group = ConsumerGroup::join(ccfg, "lg0", "t").await.unwrap();
    group.leave().await.unwrap();
    assert_eq!(
        mock.last_leave_group_version(),
        Some(0),
        "client must speak LeaveGroup v0 when the broker max is 0"
    );
}

#[tokio::test]
async fn leave_group_negotiates_v3_when_broker_caps() {
    let mock = common::Mock::start().await;
    mock.set_api_max(LEAVE_GROUP, 3);
    let mut ccfg = ConsumerConfig::bootstrap([mock.addr.clone()]);
    ccfg.max_wait_ms = 10;
    ccfg.group_instance_id = Some("worker-lg3".into());
    let group = ConsumerGroup::join(ccfg, "lg3", "t").await.unwrap();
    group.leave().await.unwrap();
    assert_eq!(
        mock.last_leave_group_version(),
        Some(3),
        "client must speak LeaveGroup v3 when the broker max is 3"
    );
    let members = mock.last_leave_group_members().expect("LeaveGroup members");
    assert_eq!(members[0].group_instance_id.as_deref(), Some("worker-lg3"));
    assert_eq!(members[0].reason, None, "v3 omits Reason");
}

#[tokio::test]
async fn heartbeat_negotiates_below_v4_when_broker_caps() {
    let mock = common::Mock::start().await;
    mock.set_api_max(HEARTBEAT, 3);
    let mut ccfg = ConsumerConfig::bootstrap([mock.addr.clone()]);
    ccfg.max_wait_ms = 10;
    let group = ConsumerGroup::join(ccfg, "hb3", "t").await.unwrap();
    common::wait_pred("classic Heartbeat v3", || mock.heartbeat_total("hb3") >= 1).await;
    assert_eq!(
        mock.last_heartbeat_version(),
        Some(3),
        "client must speak Heartbeat v3 when the broker max is 3"
    );
    group.leave().await.unwrap();
}

#[tokio::test]
async fn heartbeat_negotiates_v0_when_broker_caps() {
    let mock = common::Mock::start().await;
    mock.set_api_max(HEARTBEAT, 0);
    let mut ccfg = ConsumerConfig::bootstrap([mock.addr.clone()]);
    ccfg.max_wait_ms = 10;
    let group = ConsumerGroup::join(ccfg, "hb0", "t").await.unwrap();
    common::wait_pred("classic Heartbeat v0", || mock.heartbeat_total("hb0") >= 1).await;
    assert_eq!(
        mock.last_heartbeat_version(),
        Some(0),
        "client must speak Heartbeat v0 when the broker max is 0"
    );
    group.leave().await.unwrap();
}

#[tokio::test]
async fn heartbeat_negotiates_v2_when_broker_caps() {
    let mock = common::Mock::start().await;
    mock.set_api_max(HEARTBEAT, 2);
    let mut ccfg = ConsumerConfig::bootstrap([mock.addr.clone()]);
    ccfg.max_wait_ms = 10;
    ccfg.group_instance_id = Some("worker-hb2".into());
    let group = ConsumerGroup::join(ccfg, "hb2", "t").await.unwrap();
    common::wait_pred("classic Heartbeat v2", || mock.heartbeat_total("hb2") >= 1).await;
    assert_eq!(
        mock.last_heartbeat_version(),
        Some(2),
        "client must speak Heartbeat v2 when the broker max is 2"
    );
    group.leave().await.unwrap();
}

#[tokio::test]
async fn sync_group_negotiates_below_v5_when_broker_caps() {
    let mock = common::Mock::start().await;
    mock.set_api_max(SYNC_GROUP, 4);
    let mut ccfg = ConsumerConfig::bootstrap([mock.addr.clone()]);
    ccfg.max_wait_ms = 10;
    let _group = ConsumerGroup::join(ccfg, "sg4", "t").await.unwrap();
    assert_eq!(
        mock.last_sync_group_version(),
        Some(4),
        "client must speak SyncGroup v4 when the broker max is 4"
    );

    let mock = common::Mock::start().await;
    mock.set_api_max(SYNC_GROUP, 3);
    let mut ccfg = ConsumerConfig::bootstrap([mock.addr.clone()]);
    ccfg.max_wait_ms = 10;
    let _group = ConsumerGroup::join(ccfg, "sg3", "t").await.unwrap();
    assert_eq!(
        mock.last_sync_group_version(),
        Some(3),
        "client must speak SyncGroup v3 when the broker max is 3"
    );
}

#[tokio::test]
async fn sync_group_negotiates_v0_when_broker_caps() {
    let mock = common::Mock::start().await;
    mock.set_api_max(SYNC_GROUP, 0);
    let mut ccfg = ConsumerConfig::bootstrap([mock.addr.clone()]);
    ccfg.max_wait_ms = 10;
    let _group = ConsumerGroup::join(ccfg, "sg0", "t").await.unwrap();
    assert_eq!(
        mock.last_sync_group_version(),
        Some(0),
        "client must speak SyncGroup v0 when the broker max is 0"
    );
}

#[tokio::test]
async fn sync_group_negotiates_v2_when_broker_caps() {
    let mock = common::Mock::start().await;
    mock.set_api_max(SYNC_GROUP, 2);
    let mut ccfg = ConsumerConfig::bootstrap([mock.addr.clone()]);
    ccfg.max_wait_ms = 10;
    ccfg.group_instance_id = Some("worker-sg2".into());
    let _group = ConsumerGroup::join(ccfg, "sg2", "t").await.unwrap();
    assert_eq!(
        mock.last_sync_group_version(),
        Some(2),
        "client must speak SyncGroup v2 when the broker max is 2"
    );
}

#[tokio::test]
async fn join_group_negotiates_below_v9_when_broker_caps() {
    let mock = common::Mock::start().await;
    mock.set_api_max(JOIN_GROUP, 8);
    let mut ccfg = ConsumerConfig::bootstrap([mock.addr.clone()]);
    ccfg.max_wait_ms = 10;
    let _group = ConsumerGroup::join(ccfg, "jg8", "t").await.unwrap();
    assert_eq!(
        mock.last_join_group_version(),
        Some(8),
        "client must speak JoinGroup v8 when the broker max is 8"
    );
    assert_eq!(
        mock.join_group_calls(),
        2,
        "dynamic JoinGroup v8 must two-step on MEMBER_ID_REQUIRED"
    );

    let mock = common::Mock::start().await;
    mock.set_api_max(JOIN_GROUP, 6);
    let mut ccfg = ConsumerConfig::bootstrap([mock.addr.clone()]);
    ccfg.max_wait_ms = 10;
    let _group = ConsumerGroup::join(ccfg, "jg6", "t").await.unwrap();
    assert_eq!(
        mock.last_join_group_version(),
        Some(6),
        "client must speak JoinGroup v6 when the broker max is 6"
    );
    assert_eq!(
        mock.join_group_calls(),
        2,
        "dynamic JoinGroup v6 must two-step on MEMBER_ID_REQUIRED"
    );

    let mock = common::Mock::start().await;
    mock.set_api_max(JOIN_GROUP, 5);
    let mut ccfg = ConsumerConfig::bootstrap([mock.addr.clone()]);
    ccfg.max_wait_ms = 10;
    let _group = ConsumerGroup::join(ccfg, "jg5", "t").await.unwrap();
    assert_eq!(
        mock.last_join_group_version(),
        Some(5),
        "client must speak JoinGroup v5 when the broker max is 5"
    );
    assert_eq!(
        mock.join_group_calls(),
        2,
        "dynamic JoinGroup v5 must two-step on MEMBER_ID_REQUIRED"
    );

    let mock = common::Mock::start().await;
    mock.set_api_max(JOIN_GROUP, 4);
    let mut ccfg = ConsumerConfig::bootstrap([mock.addr.clone()]);
    ccfg.max_wait_ms = 10;
    ccfg.group_instance_id = Some("worker-jg4".into());
    let _group = ConsumerGroup::join(ccfg, "jg4", "t").await.unwrap();
    assert_eq!(
        mock.last_join_group_version(),
        Some(4),
        "client must speak JoinGroup v4 when the broker max is 4"
    );
    assert_eq!(
        mock.join_group_calls(),
        2,
        "JoinGroup v4 does not send group.instance.id; dynamic two-step still applies"
    );

    let mock = common::Mock::start().await;
    mock.set_api_max(JOIN_GROUP, 2);
    let mut ccfg = ConsumerConfig::bootstrap([mock.addr.clone()]);
    ccfg.max_wait_ms = 10;
    let _group = ConsumerGroup::join(ccfg, "jg2", "t").await.unwrap();
    assert_eq!(
        mock.last_join_group_version(),
        Some(2),
        "client must speak JoinGroup v2 when the broker max is 2"
    );
    assert_eq!(
        mock.join_group_calls(),
        1,
        "JoinGroup v2 must join in one RPC (requiresKnownMemberId is false)"
    );
}

#[tokio::test]
async fn consumer_group_commit_one_rpc_then_resume() {
    let mock = common::Mock::start().await;
    let mut admin = Admin::new(AdminConfig::bootstrap([mock.addr.clone()]))
        .await
        .unwrap();
    assert_eq!(
        admin
            .create_topics(&[NewTopic::new("off3", 3, 1)], 10_000, false)
            .await
            .unwrap()[0]
            .error_code,
        0
    );

    let mut pcfg = ProducerConfig::bootstrap([mock.addr.clone()]);
    pcfg.linger = Duration::ZERO;
    let producer = Producer::new(pcfg).await.unwrap();
    for p in 0..3 {
        producer
            .send(
                ProduceRecord::to("off3")
                    .partition(p)
                    .value(format!("first-{p}").into_bytes()),
            )
            .await
            .unwrap();
    }
    producer.flush().await.unwrap();

    let mut ccfg = ConsumerConfig::bootstrap([mock.addr.clone()]);
    ccfg.max_wait_ms = 10;
    let mut group = ConsumerGroup::join(ccfg.clone(), "offg", "off3")
        .await
        .unwrap();
    assert_eq!(group.assignment().len(), 3);
    assert_eq!(
        mock.offset_fetch_calls(),
        1,
        "join OffsetFetch must be one RPC, got {}",
        mock.offset_fetch_calls()
    );
    assert_eq!(mock.last_offset_fetch_partitions(), 3);

    let first = group.poll().await.unwrap();
    assert_eq!(first.len(), 3);
    group.commit().await.unwrap();
    assert_eq!(
        mock.offset_commit_calls(),
        1,
        "commit must be one OffsetCommit, got {}",
        mock.offset_commit_calls()
    );
    assert_eq!(mock.last_offset_commit_partitions(), 3);
    group.leave().await.unwrap();

    for p in 0..3 {
        producer
            .send(
                ProduceRecord::to("off3")
                    .partition(p)
                    .value(format!("second-{p}").into_bytes()),
            )
            .await
            .unwrap();
    }
    producer.close().await.unwrap();

    let mut group = ConsumerGroup::join(ccfg, "offg", "off3").await.unwrap();
    assert_eq!(
        mock.offset_fetch_calls(),
        2,
        "rejoin OffsetFetch must be one more RPC, got {}",
        mock.offset_fetch_calls()
    );
    assert_eq!(mock.last_offset_fetch_partitions(), 3);
    let second = group.poll().await.unwrap();
    let vals: Vec<Vec<u8>> = second
        .iter()
        .filter_map(|r| r.value.as_ref().map(|v| v.to_vec()))
        .collect();
    assert_eq!(second.len(), 3, "must not re-read committed records");
    for p in 0..3 {
        assert!(
            vals.iter().any(|v| v == format!("second-{p}").as_bytes()),
            "missing second-{p}"
        );
        assert!(
            vals.iter().all(|v| v != format!("first-{p}").as_bytes()),
            "replayed first-{p}"
        );
    }
    group.leave().await.unwrap();
}

#[tokio::test]
async fn kip848_join_resumes_committed_offset() {
    let mock = common::Mock::start().await;
    let mut pcfg = ProducerConfig::bootstrap([mock.addr.clone()]);
    pcfg.linger = Duration::ZERO;
    let producer = Producer::new(pcfg).await.unwrap();
    producer
        .send(ProduceRecord::to("t").value(&b"old"[..]))
        .await
        .unwrap();
    producer.flush().await.unwrap();

    let mut ccfg = ConsumerConfig::bootstrap([mock.addr.clone()]);
    ccfg.max_wait_ms = 10;
    let mut group = ConsumerGroup::join_consumer(ccfg.clone(), "g848-off", "t")
        .await
        .unwrap();
    let recs = group.poll().await.unwrap();
    assert_eq!(recs[0].value.as_deref(), Some(&b"old"[..]));
    group.commit().await.unwrap();
    assert_eq!(mock.offset_commit_calls(), 1);
    group.leave().await.unwrap();

    producer
        .send(ProduceRecord::to("t").value(&b"new"[..]))
        .await
        .unwrap();
    producer.close().await.unwrap();

    let mut group = ConsumerGroup::join_consumer(ccfg, "g848-off", "t")
        .await
        .unwrap();
    let recs = group.poll().await.unwrap();
    assert_eq!(
        recs.iter().map(|r| r.value.as_deref()).collect::<Vec<_>>(),
        vec![Some(&b"new"[..])],
        "KIP-848 rejoin must OffsetFetch committed offsets, not restart at 0"
    );
    group.leave().await.unwrap();
}

#[tokio::test]
async fn two_members_kip848_partition_all() {
    let mock = common::Mock::start().await;
    let mut admin = Admin::new(AdminConfig::bootstrap([mock.addr.clone()]))
        .await
        .unwrap();
    let created = admin
        .create_topics(&[NewTopic::new("k4", 4, 1)], 10_000, false)
        .await
        .unwrap();
    assert_eq!(created[0].error_code, 0);

    let mut pcfg = ProducerConfig::bootstrap([mock.addr.clone()]);
    pcfg.linger = Duration::ZERO;
    let producer = Producer::new(pcfg).await.unwrap();
    for p in 0..4 {
        producer
            .send(
                ProduceRecord::to("k4")
                    .partition(p)
                    .value(format!("first-{p}").into_bytes()),
            )
            .await
            .unwrap();
    }
    producer.flush().await.unwrap();

    let mut ccfg = ConsumerConfig::bootstrap([mock.addr.clone()]);
    ccfg.max_wait_ms = 10;
    let mut a = ConsumerGroup::join_consumer(ccfg.clone(), "kg", "k4")
        .await
        .unwrap();
    assert_eq!(
        a.assignment().len(),
        4,
        "solo KIP-848 member gets every partition"
    );
    let first = a.poll().await.unwrap();
    assert_eq!(first.len(), 4, "solo member reads every partition");
    let seen: std::collections::HashSet<(i32, i64)> =
        first.iter().map(|r| (r.partition, r.offset)).collect();

    let mut b = ConsumerGroup::join_consumer(ccfg, "kg", "k4")
        .await
        .unwrap();
    assert_eq!(
        b.assignment().len(),
        2,
        "second member gets a range slice, not every partition"
    );
    assert_eq!(
        mock.join_group_calls(),
        0,
        "KIP-848 two-member must not use JoinGroup"
    );

    let deadline = tokio::time::Instant::now() + Duration::from_secs(2);
    loop {
        let recs = a.poll().await.unwrap();
        for r in recs {
            assert!(
                !seen.contains(&(r.partition, r.offset)),
                "kept partitions must not rewind to OffsetFetch 0 after revoke"
            );
        }
        if a.assignment().len() == 2 {
            break;
        }
        assert!(
            tokio::time::Instant::now() < deadline,
            "first member never applied heartbeat assignment revoke"
        );
        tokio::time::sleep(Duration::from_millis(50)).await;
    }

    let a_parts: std::collections::HashSet<i32> =
        a.assignment().iter().map(|tp| tp.partition).collect();
    let b_parts: std::collections::HashSet<i32> =
        b.assignment().iter().map(|tp| tp.partition).collect();
    assert!(
        a_parts.is_disjoint(&b_parts),
        "KIP-848 assignment must not overlap"
    );
    let union: std::collections::HashSet<i32> = a_parts.union(&b_parts).copied().collect();
    assert_eq!(union.len(), 4, "union of assignments is all partitions");

    a.leave().await.unwrap();
    let deadline = tokio::time::Instant::now() + Duration::from_secs(2);
    loop {
        drop(b.poll().await);
        if b.assignment().len() == 4 {
            break;
        }
        assert!(
            tokio::time::Instant::now() < deadline,
            "remaining member never covered all partitions after leave"
        );
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    b.leave().await.unwrap();
    producer.close().await.unwrap();
}

#[tokio::test]
async fn kip848_join_fetch_leave_without_classic_join() {
    let mock = common::Mock::start().await;
    let mut pcfg = ProducerConfig::bootstrap([mock.addr.clone()]);
    pcfg.linger = Duration::ZERO;
    let producer = Producer::new(pcfg).await.unwrap();
    producer
        .send(ProduceRecord::to("t").value(&b"kip848"[..]))
        .await
        .unwrap();
    producer.close().await.unwrap();

    let mut ccfg = ConsumerConfig::bootstrap([mock.addr.clone()]);
    ccfg.max_wait_ms = 10;
    let mut group = ConsumerGroup::join_consumer(ccfg, "g848", "t")
        .await
        .unwrap();
    assert_eq!(group.group_protocol(), GroupProtocol::Consumer);
    let recs = group.poll().await.unwrap();
    assert_eq!(recs[0].value.as_deref(), Some(&b"kip848"[..]));
    assert!(
        mock.cg_heartbeat_calls() >= 1,
        "must speak ConsumerGroupHeartbeat, got {}",
        mock.cg_heartbeat_calls()
    );
    assert_eq!(
        mock.join_group_calls(),
        0,
        "KIP-848 path must not send JoinGroup"
    );
    assert_eq!(mock.last_group_instance_id(), None);
    assert_eq!(mock.last_group_rack(), None);
    group.leave().await.unwrap();
}

#[tokio::test]
async fn consumer_group_heartbeat_negotiates_v1_when_broker_advertises() {
    let mock = common::Mock::start().await;
    let mut ccfg = ConsumerConfig::bootstrap([mock.addr.clone()]);
    ccfg.max_wait_ms = 10;
    let group = ConsumerGroup::join_consumer(ccfg, "cgh1", "t")
        .await
        .unwrap();
    assert_eq!(
        mock.last_consumer_group_heartbeat_version(),
        Some(1),
        "ConsumerGroup must prefer ConsumerGroupHeartbeat v1 when the broker advertises it"
    );
    let join_id = mock
        .last_consumer_group_heartbeat_join_member_id()
        .expect("join member id");
    assert!(
        !join_id.is_empty(),
        "ConsumerGroupHeartbeat v1 must send a client-generated MemberId (KIP-1082), got {join_id:?}"
    );
    assert_eq!(group.member_id(), join_id);
    group.leave().await.unwrap();
}

#[tokio::test]
async fn consumer_group_heartbeat_negotiates_v0_when_broker_caps() {
    let mock = common::Mock::start().await;
    mock.set_api_max(CONSUMER_GROUP_HEARTBEAT, 0);
    let mut ccfg = ConsumerConfig::bootstrap([mock.addr.clone()]);
    ccfg.max_wait_ms = 10;
    let group = ConsumerGroup::join_consumer(ccfg, "cgh0", "t")
        .await
        .unwrap();
    assert_eq!(
        mock.last_consumer_group_heartbeat_version(),
        Some(0),
        "client must speak ConsumerGroupHeartbeat v0 when the broker max is 0"
    );
    assert_eq!(
        mock.last_consumer_group_heartbeat_join_member_id()
            .as_deref(),
        Some(""),
        "ConsumerGroupHeartbeat v0 join must send empty MemberId"
    );
    group.leave().await.unwrap();
}

#[tokio::test]
async fn share_group_join_leave_without_classic_or_kip848() {
    let mock = common::Mock::start().await;
    let mut ccfg = ConsumerConfig::bootstrap([mock.addr.clone()]);
    ccfg.max_wait_ms = 10;
    let group = ShareGroup::join(ccfg, "sg1", "t").await.unwrap();
    assert!(
        mock.share_heartbeat_calls() >= 1,
        "must speak ShareGroupHeartbeat, got {}",
        mock.share_heartbeat_calls()
    );
    assert_eq!(mock.join_group_calls(), 0);
    assert_eq!(mock.sync_group_calls(), 0);
    assert_eq!(mock.cg_heartbeat_calls(), 0);
    assert_eq!(
        mock.last_share_group_heartbeat_version(),
        Some(1),
        "ShareGroup must prefer ShareGroupHeartbeat v1 when the broker advertises it"
    );
    group.leave().await.unwrap();
}

#[tokio::test]
async fn share_group_heartbeat_negotiates_v0_when_broker_caps() {
    let mock = common::Mock::start().await;
    mock.set_api_max(SHARE_GROUP_HEARTBEAT, 0);
    let mut ccfg = ConsumerConfig::bootstrap([mock.addr.clone()]);
    ccfg.max_wait_ms = 10;
    let group = ShareGroup::join(ccfg, "sg0", "t").await.unwrap();
    assert_eq!(
        mock.last_share_group_heartbeat_version(),
        Some(0),
        "client must speak ShareGroupHeartbeat v0 when the broker max is 0"
    );
    group.leave().await.unwrap();
}

#[tokio::test]
async fn share_fetch_negotiates_v0_when_broker_caps() {
    let mock = common::Mock::start().await;
    mock.set_api_max(SHARE_FETCH, 0);
    let mut pcfg = ProducerConfig::bootstrap([mock.addr.clone()]);
    pcfg.linger = Duration::ZERO;
    let producer = Producer::new(pcfg).await.unwrap();
    producer
        .send(ProduceRecord::to("t").value(&b"share-v0"[..]))
        .await
        .unwrap();
    producer.close().await.unwrap();

    let mut ccfg = ConsumerConfig::bootstrap([mock.addr.clone()]);
    ccfg.max_wait_ms = 10;
    let mut g = ShareGroup::join(ccfg, "sg-sf0", "t").await.unwrap();
    let recs = g.poll().await.unwrap();
    assert_eq!(recs[0].value.as_deref(), Some(&b"share-v0"[..]));
    assert_eq!(
        mock.last_share_fetch_version(),
        Some(0),
        "client must speak ShareFetch v0 when the broker max is 0"
    );
    g.leave().await.unwrap();
}

#[tokio::test]
async fn share_acknowledge_negotiates_v0_when_broker_caps() {
    let mock = common::Mock::start().await;
    mock.set_api_max(SHARE_ACKNOWLEDGE, 0);
    let mut pcfg = ProducerConfig::bootstrap([mock.addr.clone()]);
    pcfg.linger = Duration::ZERO;
    let producer = Producer::new(pcfg).await.unwrap();
    producer
        .send(ProduceRecord::to("t").value(&b"share-ack0"[..]))
        .await
        .unwrap();
    producer.close().await.unwrap();

    let mut ccfg = ConsumerConfig::bootstrap([mock.addr.clone()]);
    ccfg.max_wait_ms = 10;
    let mut g = ShareGroup::join(ccfg, "sg-ack0", "t").await.unwrap();
    assert_eq!(ShareRequestMetadata::INITIAL_EPOCH, 0);
    assert_eq!(ShareRequestMetadata::FINAL_EPOCH, -1);
    assert_eq!(ShareRequestMetadata::next_epoch(i32::MAX), 1);
    let recs = g.poll().await.unwrap();
    assert_eq!(recs[0].value.as_deref(), Some(&b"share-ack0"[..]));
    g.acknowledge(&recs, AcknowledgeType::Accept).await.unwrap();
    assert_eq!(
        mock.last_share_ack_version(),
        Some(0),
        "client must speak ShareAcknowledge v0 when the broker max is 0"
    );
    g.leave().await.unwrap();
}

#[tokio::test]
async fn share_fetch_accept_then_release() {
    let mock = common::Mock::start().await;
    let mut pcfg = ProducerConfig::bootstrap([mock.addr.clone()]);
    pcfg.linger = Duration::ZERO;
    let producer = Producer::new(pcfg).await.unwrap();
    producer
        .send(ProduceRecord::to("t").value(&b"share-a"[..]))
        .await
        .unwrap();
    producer.close().await.unwrap();

    let mut ccfg = ConsumerConfig::bootstrap([mock.addr.clone()]);
    ccfg.max_wait_ms = 10;
    let mut g = ShareGroup::join(ccfg, "sg-ack", "t").await.unwrap();
    let recs = g.poll().await.unwrap();
    assert!(mock.share_fetch_calls() >= 1);
    assert_eq!(
        mock.last_share_fetch_version(),
        Some(1),
        "ShareGroup must prefer ShareFetch v1 when the broker advertises it"
    );
    assert_eq!(recs[0].value.as_deref(), Some(&b"share-a"[..]));
    assert_eq!(recs[0].timestamp_type(), TimestampType::CreateTime);
    assert_eq!(recs[0].timestamp_type, TimestampType::CreateTime);
    assert!(recs[0].headers().is_empty());
    assert!(recs[0].headers.is_empty());
    assert!(recs[0].last_header("k").is_none());
    assert!(recs[0].to_string().starts_with("ConsumerRecord(topic = t"));
    let off = recs[0].offset;
    g.accept(&recs).await.unwrap();
    assert_eq!(
        mock.share_ack_calls(),
        1,
        "accept must be one ShareAcknowledge, not one RPC per record"
    );
    assert_eq!(mock.last_share_ack_epoch(), Some(1));
    assert_eq!(
        mock.last_share_ack_version(),
        Some(1),
        "ShareGroup must prefer ShareAcknowledge v1 when the broker advertises it"
    );
    let again = g.poll().await.unwrap();
    assert!(
        again.iter().all(|r| r.offset != off),
        "accepted record must not be redelivered, got {again:?}"
    );

    let mut pcfg = ProducerConfig::bootstrap([mock.addr.clone()]);
    pcfg.linger = Duration::ZERO;
    let producer = Producer::new(pcfg).await.unwrap();
    producer
        .send(ProduceRecord::to("t").value(&b"share-b"[..]))
        .await
        .unwrap();
    producer.close().await.unwrap();
    let recs = g.poll().await.unwrap();
    let b = recs
        .iter()
        .find(|r| r.value.as_deref() == Some(&b"share-b"[..]))
        .expect("acquired share-b");
    let off_b = b.offset;
    g.release(&recs).await.unwrap();
    let recs = g.poll().await.unwrap();
    assert!(
        recs.iter().any(|r| r.offset == off_b),
        "released record must be acquirable again, got {recs:?}"
    );
    g.leave().await.unwrap();
}

#[tokio::test]
async fn share_two_members_same_partition() {
    let mock = common::Mock::start().await;
    let mut pcfg = ProducerConfig::bootstrap([mock.addr.clone()]);
    pcfg.linger = Duration::ZERO;
    let producer = Producer::new(pcfg).await.unwrap();
    for i in 0..20u8 {
        producer
            .send(ProduceRecord::to("t").value(vec![i]))
            .await
            .unwrap();
    }
    producer.close().await.unwrap();

    let mut c1 = ConsumerConfig::bootstrap([mock.addr.clone()]);
    c1.max_wait_ms = 10;
    let mut g1 = ShareGroup::join(c1, "sg-two", "t").await.unwrap();
    let mut c2 = ConsumerConfig::bootstrap([mock.addr.clone()]);
    c2.max_wait_ms = 10;
    let mut g2 = ShareGroup::join(c2, "sg-two", "t").await.unwrap();
    let r1 = g1.poll().await.unwrap();
    let r2 = g2.poll().await.unwrap();
    assert!(!r1.is_empty(), "member 1 must acquire a record");
    assert!(!r2.is_empty(), "member 2 must acquire a record");
    assert_eq!(r1[0].partition, r2[0].partition);
    assert_ne!(
        r1[0].offset, r2[0].offset,
        "members must not get the same acquired offset"
    );
    g1.leave().await.unwrap();
    g2.leave().await.unwrap();
}

#[tokio::test]
async fn share_accept_batches_one_rpc_and_advances_epoch() {
    let mock = common::Mock::start().await;
    let mut pcfg = ProducerConfig::bootstrap([mock.addr.clone()]);
    pcfg.linger = Duration::ZERO;
    let producer = Producer::new(pcfg).await.unwrap();
    for i in 0..5u8 {
        producer
            .send(ProduceRecord::to("t").value(vec![i]))
            .await
            .unwrap();
    }
    producer.close().await.unwrap();

    let mut ccfg = ConsumerConfig::bootstrap([mock.addr.clone()]);
    ccfg.max_wait_ms = 10;
    let mut g = ShareGroup::join(ccfg, "sg-batch", "t").await.unwrap();
    let recs = g.poll().await.unwrap();
    assert!(
        recs.len() >= 2,
        "need several acquired records, got {recs:?}"
    );
    assert_eq!(mock.last_share_fetch_epoch(), Some(0));
    let offs: Vec<i64> = recs.iter().map(|r| r.offset).collect();
    g.accept(&recs).await.unwrap();
    assert_eq!(mock.share_ack_calls(), 1);
    assert_eq!(mock.last_share_ack_epoch(), Some(1));
    assert_eq!(mock.last_share_ack_partitions(), 1);
    let again = g.poll().await.unwrap();
    assert_eq!(
        mock.last_share_fetch_epoch(),
        Some(2),
        "ShareAcknowledge must increment the share session epoch"
    );
    assert!(
        again.iter().all(|r| !offs.contains(&r.offset)),
        "batched accept must not redeliver, got {again:?}"
    );
    g.leave().await.unwrap();
    assert_eq!(mock.last_share_ack_epoch(), Some(-1));
}

#[tokio::test]
async fn share_reject_does_not_redeliver() {
    let mock = common::Mock::start().await;
    let mut pcfg = ProducerConfig::bootstrap([mock.addr.clone()]);
    pcfg.linger = Duration::ZERO;
    let producer = Producer::new(pcfg).await.unwrap();
    producer
        .send(ProduceRecord::to("t").value(&b"rej"[..]))
        .await
        .unwrap();
    producer.close().await.unwrap();

    let mut ccfg = ConsumerConfig::bootstrap([mock.addr.clone()]);
    ccfg.max_wait_ms = 10;
    let mut g = ShareGroup::join(ccfg, "sg-rej", "t").await.unwrap();
    let recs = g.poll().await.unwrap();
    let off = recs[0].offset;
    g.reject(&recs).await.unwrap();
    assert_eq!(mock.share_ack_calls(), 1);
    let again = g.poll().await.unwrap();
    assert!(
        again.iter().all(|r| r.offset != off),
        "rejected record must not be redelivered, got {again:?}"
    );
    g.leave().await.unwrap();
}

#[tokio::test]
async fn share_leave_without_poll_does_not_acknowledge() {
    let mock = common::Mock::start().await;
    let mut ccfg = ConsumerConfig::bootstrap([mock.addr.clone()]);
    ccfg.max_wait_ms = 10;
    let g = ShareGroup::join(ccfg, "sg-nopoll", "t").await.unwrap();
    g.leave().await.unwrap();
    assert_eq!(mock.share_ack_calls(), 0);
    assert_eq!(mock.last_share_ack_epoch(), None);
}

#[tokio::test]
async fn tls_classic_group_post_join_heartbeat() {
    let (mock, tls) = common::Mock::start_tls().await;
    let mut ccfg = ConsumerConfig::bootstrap([mock.addr.clone()]);
    ccfg.max_wait_ms = 10;
    ccfg.tls = Some(tls);
    let mut g = ConsumerGroup::join(ccfg, "tls-classic", "t").await.unwrap();
    common::wait_pred("classic TLS heartbeat", || {
        mock.heartbeat_total("tls-classic") >= 1
    })
    .await;
    let _recs = g.poll().await.unwrap();
    g.leave().await.unwrap();
}

#[tokio::test]
async fn tls_kip848_post_join_heartbeat() {
    let (mock, tls) = common::Mock::start_tls().await;
    let mut ccfg = ConsumerConfig::bootstrap([mock.addr.clone()]);
    ccfg.max_wait_ms = 10;
    ccfg.tls = Some(tls);
    let mut g = ConsumerGroup::join_consumer(ccfg, "tls-848", "t")
        .await
        .unwrap();
    let join_hbs = mock.cg_heartbeat_calls();
    assert!(join_hbs >= 1);
    common::wait_pred("KIP-848 TLS membership heartbeat", || {
        mock.cg_heartbeat_calls() > join_hbs
    })
    .await;
    let _recs = g.poll().await.unwrap();
    g.leave().await.unwrap();
}

#[tokio::test]
async fn tls_share_group_post_join_heartbeat() {
    let (mock, tls) = common::Mock::start_tls().await;
    let mut ccfg = ConsumerConfig::bootstrap([mock.addr.clone()]);
    ccfg.max_wait_ms = 10;
    ccfg.tls = Some(tls);
    let mut g = ShareGroup::join(ccfg, "tls-share", "t").await.unwrap();
    let join_hbs = mock.share_heartbeat_calls();
    assert!(join_hbs >= 1);
    common::wait_pred("share TLS membership heartbeat", || {
        mock.share_heartbeat_calls() > join_hbs
    })
    .await;
    let _recs = g.poll().await.unwrap();
    g.leave().await.unwrap();
}

#[tokio::test]
async fn sasl_classic_group_post_join_heartbeat() {
    let mock = common::Mock::start_with_sasl(Some(("alice".into(), "secret".into()))).await;
    let mut ccfg = ConsumerConfig::bootstrap([mock.addr.clone()]);
    ccfg.max_wait_ms = 10;
    ccfg.sasl_plain = Some(("alice".into(), "secret".into()));
    let mut g = ConsumerGroup::join(ccfg, "sasl-classic", "t")
        .await
        .unwrap();
    common::wait_pred("classic SASL heartbeat", || {
        mock.heartbeat_total("sasl-classic") >= 1
    })
    .await;
    let _recs = g.poll().await.unwrap();
    g.leave().await.unwrap();
}

#[tokio::test]
async fn sasl_kip848_post_join_heartbeat() {
    let mock = common::Mock::start_with_sasl(Some(("alice".into(), "secret".into()))).await;
    let mut ccfg = ConsumerConfig::bootstrap([mock.addr.clone()]);
    ccfg.max_wait_ms = 10;
    ccfg.sasl_plain = Some(("alice".into(), "secret".into()));
    let mut g = ConsumerGroup::join_consumer(ccfg, "sasl-848", "t")
        .await
        .unwrap();
    let join_hbs = mock.cg_heartbeat_calls();
    assert!(join_hbs >= 1);
    common::wait_pred("KIP-848 SASL membership heartbeat", || {
        mock.cg_heartbeat_calls() > join_hbs
    })
    .await;
    let _recs = g.poll().await.unwrap();
    g.leave().await.unwrap();
}

#[tokio::test]
async fn sasl_share_group_post_join_heartbeat() {
    let mock = common::Mock::start_with_sasl(Some(("alice".into(), "secret".into()))).await;
    let mut ccfg = ConsumerConfig::bootstrap([mock.addr.clone()]);
    ccfg.max_wait_ms = 10;
    ccfg.sasl_plain = Some(("alice".into(), "secret".into()));
    let mut g = ShareGroup::join(ccfg, "sasl-share", "t").await.unwrap();
    let join_hbs = mock.share_heartbeat_calls();
    assert!(join_hbs >= 1);
    common::wait_pred("share SASL membership heartbeat", || {
        mock.share_heartbeat_calls() > join_hbs
    })
    .await;
    let _recs = g.poll().await.unwrap();
    g.leave().await.unwrap();
}

#[tokio::test]
async fn classic_group_recovers_after_coordinator_drop() {
    let mock = common::Mock::start().await;
    let mut ccfg = ConsumerConfig::bootstrap([mock.addr.clone()]);
    ccfg.max_wait_ms = 10;
    let mut g = ConsumerGroup::join(ccfg, "re-classic", "t").await.unwrap();
    common::wait_pred("classic hb before drop", || {
        mock.heartbeat_total("re-classic") >= 1
    })
    .await;
    let before = mock.heartbeat_total("re-classic");
    mock.drop_connections();
    common::wait_pred("classic hb after reconnect", || {
        mock.heartbeat_total("re-classic") > before
    })
    .await;
    let _recs = g.poll().await.unwrap();
    g.leave().await.unwrap();
}

#[tokio::test]
async fn kip848_recovers_after_coordinator_drop() {
    let mock = common::Mock::start().await;
    let mut ccfg = ConsumerConfig::bootstrap([mock.addr.clone()]);
    ccfg.max_wait_ms = 10;
    let mut g = ConsumerGroup::join_consumer(ccfg, "re-848", "t")
        .await
        .unwrap();
    common::wait_pred("kip848 hb before drop", || mock.cg_heartbeat_calls() >= 2).await;
    let before = mock.cg_heartbeat_calls();
    mock.drop_connections();
    common::wait_pred("kip848 hb after reconnect", || {
        mock.cg_heartbeat_calls() > before
    })
    .await;
    let _recs = g.poll().await.unwrap();
    g.leave().await.unwrap();
}

#[tokio::test]
async fn share_group_recovers_after_coordinator_drop() {
    let mock = common::Mock::start().await;
    let mut ccfg = ConsumerConfig::bootstrap([mock.addr.clone()]);
    ccfg.max_wait_ms = 10;
    let mut g = ShareGroup::join(ccfg, "re-share", "t").await.unwrap();
    common::wait_pred("share hb before drop", || mock.share_heartbeat_calls() >= 2).await;
    let before = mock.share_heartbeat_calls();
    mock.drop_connections();
    common::wait_pred("share hb after reconnect", || {
        mock.share_heartbeat_calls() > before
    })
    .await;
    let _recs = g.poll().await.unwrap();
    g.leave().await.unwrap();
}

#[tokio::test]
async fn classic_group_follows_moved_coordinator() {
    let mock = common::Mock::start_two_node().await;
    let mut ccfg = ConsumerConfig::bootstrap([mock.addr.clone()]);
    ccfg.max_wait_ms = 10;
    let mut g = ConsumerGroup::join(ccfg, "mv-classic", "t").await.unwrap();
    common::wait_pred("classic hb on node 1", || {
        mock.membership_heartbeats_on(1) >= 1
    })
    .await;
    mock.move_coordinator();
    common::wait_pred("classic hb on node 2 after move", || {
        mock.membership_heartbeats_on(2) >= 1
    })
    .await;
    let _recs = g.poll().await.unwrap();
    g.leave().await.unwrap();
}

#[tokio::test]
async fn offset_commit_rediscovers_after_not_coordinator() {
    let mock = common::Mock::start_two_node().await;
    let mut pcfg = ProducerConfig::bootstrap([mock.addr.clone()]);
    pcfg.linger = Duration::ZERO;
    let producer = Producer::new(pcfg).await.unwrap();
    producer
        .send(ProduceRecord::to("t").value(&b"oc-nc"[..]))
        .await
        .unwrap();
    producer.close().await.unwrap();

    let mut ccfg = ConsumerConfig::bootstrap([mock.addr.clone()]);
    ccfg.max_wait_ms = 10;
    let mut g = ConsumerGroup::join(ccfg, "oc-nc", "t").await.unwrap();
    let recs = g.poll().await.unwrap();
    assert_eq!(recs[0].value.as_deref(), Some(&b"oc-nc"[..]));
    g.commit().await.unwrap();
    assert_eq!(
        mock.last_offset_commit_node(),
        Some(1),
        "first OffsetCommit must land on the group coordinator"
    );

    mock.move_coordinator();
    g.commit().await.unwrap();
    assert_eq!(
        mock.offset_commit_not_coordinator(),
        1,
        "stale coordinator must return NOT_COORDINATOR (16) on OffsetCommit"
    );
    assert_eq!(
        mock.last_offset_commit_node(),
        Some(2),
        "OffsetCommit must rediscover and land on the new coordinator"
    );
    g.leave().await.unwrap();
}

#[tokio::test]
async fn offset_commit_rediscovers_after_coordinator_load_in_progress() {
    let mock = common::Mock::start().await;
    let mut pcfg = ProducerConfig::bootstrap([mock.addr.clone()]);
    pcfg.linger = Duration::ZERO;
    let producer = Producer::new(pcfg).await.unwrap();
    producer
        .send(ProduceRecord::to("t").value(&b"oc-14"[..]))
        .await
        .unwrap();
    producer.close().await.unwrap();

    let mut ccfg = ConsumerConfig::bootstrap([mock.addr.clone()]);
    ccfg.max_wait_ms = 10;
    let mut g = ConsumerGroup::join(ccfg.clone(), "oc-14", "t")
        .await
        .unwrap();
    let recs = g.poll().await.unwrap();
    assert_eq!(recs[0].value.as_deref(), Some(&b"oc-14"[..]));
    mock.offset_commit_load_once();
    g.commit().await.unwrap();
    assert_eq!(
        mock.offset_commit_load_in_progress(),
        1,
        "coordinator must return COORDINATOR_LOAD_IN_PROGRESS (14) once"
    );
    assert_eq!(
        mock.last_offset_commit_node(),
        Some(1),
        "OffsetCommit must retry after 14 and land on the coordinator"
    );
    g.leave().await.unwrap();

    let mut g2 = ConsumerGroup::join(ccfg, "oc-14", "t").await.unwrap();
    let recs = g2.poll().await.unwrap();
    assert!(
        recs.is_empty(),
        "successful commit after 14 must store the offset"
    );
    g2.leave().await.unwrap();
}

#[tokio::test]
async fn kip848_follows_moved_coordinator() {
    let mock = common::Mock::start_two_node().await;
    let mut ccfg = ConsumerConfig::bootstrap([mock.addr.clone()]);
    ccfg.max_wait_ms = 10;
    let mut g = ConsumerGroup::join_consumer(ccfg, "mv-848", "t")
        .await
        .unwrap();
    common::wait_pred("kip848 hb on node 1", || {
        mock.membership_heartbeats_on(1) >= 1
    })
    .await;
    mock.move_coordinator();
    common::wait_pred("kip848 hb on node 2 after move", || {
        mock.membership_heartbeats_on(2) >= 1
    })
    .await;
    let _recs = g.poll().await.unwrap();
    g.leave().await.unwrap();
}

#[tokio::test]
async fn kip848_broker_heartbeat_interval_scheduling() {
    let mock = common::Mock::start().await;
    let mut ccfg = ConsumerConfig::bootstrap([mock.addr.clone()]);
    ccfg.max_wait_ms = 10;
    // Classic heartbeat_interval default remains 150ms.
    assert_eq!(ccfg.heartbeat_interval, Duration::from_millis(150));

    // Part 1: Classic group heartbeat timing is unchanged.
    let classic_g = ConsumerGroup::join(ccfg.clone(), "classic-timing-check", "t")
        .await
        .unwrap();
    assert_eq!(classic_g.heartbeat_interval(), Duration::from_millis(150));
    assert!(classic_g.next_heartbeat_deadline().is_none());
    classic_g.leave().await.unwrap();

    // Part 2: Broker returns heartbeat_interval_ms of multiple seconds (e.g. 5000ms).
    // Client must schedule the next heartbeat at ~5000ms, NOT ~150ms.
    mock.set_cg_heartbeat_interval_ms(5000);
    assert_eq!(mock.cg_heartbeat_interval_ms(), 5000);

    let g = ConsumerGroup::join_consumer(ccfg.clone(), "kip848-hb-5000", "t")
        .await
        .unwrap();
    // Verify client applied broker interval on join.
    assert_eq!(g.heartbeat_interval(), Duration::from_millis(5000));
    let deadline = g
        .next_heartbeat_deadline()
        .expect("next heartbeat deadline must be recorded");
    assert!(
        deadline >= Instant::now() + Duration::from_millis(4000),
        "deadline must be scheduled at ~5000ms, not ~150ms"
    );

    // Initial join consumed 1 heartbeat call.
    assert_eq!(mock.cg_heartbeat_calls(), 1);

    // Wait 250ms (well past the 150ms default).
    tokio::time::sleep(Duration::from_millis(250)).await;

    // Must NOT have scheduled or sent a heartbeat at ~150ms.
    assert_eq!(
        mock.cg_heartbeat_calls(),
        1,
        "client sent heartbeat at ~150ms despite broker interval of 5000ms"
    );

    // Leave must promptly end the heartbeat task without waiting for the 5-second deadline.
    let t_leave = Instant::now();
    g.leave().await.unwrap();
    assert!(
        t_leave.elapsed() < Duration::from_millis(500),
        "leave must be prompt: {:?}",
        t_leave.elapsed()
    );

    // Part 3: A later response that changes the interval is applied.
    // Start with a short interval (60ms) so the second heartbeat fires quickly.
    mock.set_cg_heartbeat_interval_ms(60);
    let g2 = ConsumerGroup::join_consumer(ccfg.clone(), "kip848-hb-change", "t")
        .await
        .unwrap();
    assert_eq!(g2.heartbeat_interval(), Duration::from_millis(60));
    let initial_calls = mock.cg_heartbeat_calls();

    // Configure mock to return 4000ms on the subsequent heartbeat.
    mock.set_cg_heartbeat_interval_ms(4000);

    // Wait for the background heartbeat to fire with the 60ms interval.
    common::wait_pred("second heartbeat sent", || {
        mock.cg_heartbeat_calls() > initial_calls
    })
    .await;

    // Mock receipt precedes client response application. Observe both client
    // updates before asserting the new schedule.
    common::wait_pred("updated heartbeat interval and deadline applied", || {
        g2.heartbeat_interval() == Duration::from_millis(4000)
            && g2
                .next_heartbeat_deadline()
                .is_some_and(|deadline| deadline >= Instant::now() + Duration::from_millis(3000))
    })
    .await;

    // The client must have received the 4000ms interval and applied it.
    assert_eq!(g2.heartbeat_interval(), Duration::from_millis(4000));
    let updated_deadline = g2
        .next_heartbeat_deadline()
        .expect("updated deadline recorded");
    assert!(
        updated_deadline >= Instant::now() + Duration::from_millis(3000),
        "updated deadline must be ~4000ms out"
    );

    // In a 200ms window, no third heartbeat should be sent because interval changed to 4000ms.
    let calls_after_2 = mock.cg_heartbeat_calls();
    tokio::time::sleep(Duration::from_millis(200)).await;
    assert_eq!(
        mock.cg_heartbeat_calls(),
        calls_after_2,
        "heartbeat must not fire within 200ms when interval changed to 4000ms"
    );
    g2.leave().await.unwrap();

    // Part 4: Invalid intervals (<= 0) are rejected or safely classified.
    // 4a. Invalid interval on join is rejected.
    mock.set_cg_heartbeat_interval_ms(0);
    let err_zero = ConsumerGroup::join_consumer(ccfg.clone(), "kip848-invalid-0", "t").await;
    assert!(
        err_zero.is_err(),
        "join response with heartbeat_interval_ms <= 0 must be rejected"
    );

    mock.set_cg_heartbeat_interval_ms(-100);
    let err_neg = ConsumerGroup::join_consumer(ccfg.clone(), "kip848-invalid-neg", "t").await;
    assert!(
        err_neg.is_err(),
        "join response with negative heartbeat_interval_ms must be rejected"
    );

    // 4b. Invalid interval on subsequent response is safely classified, not spun into a hot loop.
    mock.set_cg_heartbeat_interval_ms(50);
    let g3 = ConsumerGroup::join_consumer(ccfg.clone(), "kip848-invalid-subsequent", "t")
        .await
        .unwrap();
    let calls_before = mock.cg_heartbeat_calls();
    // Broker returns -50 on subsequent heartbeat.
    mock.set_cg_heartbeat_interval_ms(-50);
    common::wait_pred("second heartbeat sent", || {
        mock.cg_heartbeat_calls() > calls_before
    })
    .await;
    // Check that it does not spin in a hot loop!
    let calls_snap = mock.cg_heartbeat_calls();
    tokio::time::sleep(Duration::from_millis(150)).await;
    let calls_after = mock.cg_heartbeat_calls();
    assert!(
        calls_after <= calls_snap + 4,
        "must not spin into a hot loop on invalid interval: {calls_snap} -> {calls_after}"
    );
    g3.leave().await.unwrap();

    // Part 5: Prompt max-poll leave retains prompt behavior even with large heartbeat interval.
    mock.set_cg_heartbeat_interval_ms(5000);
    let mut poll_cfg = ccfg.clone();
    poll_cfg.max_poll_interval = Duration::from_millis(60);
    let mut g_poll = ConsumerGroup::join_consumer(poll_cfg, "kip848-max-poll-prompt", "t")
        .await
        .unwrap();
    let _ = g_poll.poll().await.unwrap(); // starts max-poll tracking
                                          // Do not poll anymore. Max poll should expire in ~60ms.
                                          // The heartbeat task must leave promptly and NOT sleep through the 5000ms heartbeat interval!
    let t_poll_start = Instant::now();
    common::wait_pred("heartbeat task leaves promptly on max-poll", || {
        g_poll.is_left_max_poll()
    })
    .await;
    assert!(
        t_poll_start.elapsed() < Duration::from_secs(2),
        "max poll leave must be prompt (< 2s), took {:?}",
        t_poll_start.elapsed()
    );
    let _ = g_poll.leave().await;
}

#[tokio::test]
async fn share_fetch_follows_partition_leader() {
    let mock = common::Mock::start_two_node().await;
    let mut pcfg = ProducerConfig::bootstrap([mock.addr.clone()]);
    pcfg.linger = Duration::ZERO;
    let producer = Producer::new(pcfg).await.unwrap();
    producer
        .send(ProduceRecord::to("t").value(&b"share-lead"[..]))
        .await
        .unwrap();
    producer.close().await.unwrap();

    let mut ccfg = ConsumerConfig::bootstrap([mock.addr.clone()]);
    ccfg.max_wait_ms = 10;
    let mut g = ShareGroup::join(ccfg, "sg-lead", "t").await.unwrap();
    common::wait_pred("share hb on coordinator 1", || {
        mock.membership_heartbeats_on(1) >= 1
    })
    .await;

    let recs = g.poll().await.unwrap();
    assert_eq!(recs[0].value.as_deref(), Some(&b"share-lead"[..]));
    assert_eq!(
        mock.last_share_fetch_node(),
        Some(2),
        "ShareFetch must land on the share-partition leader, not the coordinator"
    );
    assert_eq!(
        mock.membership_heartbeats_on(2),
        0,
        "ShareGroupHeartbeat must stay on the share coordinator"
    );
    g.accept(&recs).await.unwrap();
    assert_eq!(
        mock.last_share_ack_node(),
        Some(2),
        "ShareAcknowledge must land on the share-partition leader"
    );

    mock.set_partition_leader("t", 0, 1);
    let recs = g.poll().await.unwrap();
    assert!(
        recs.iter()
            .all(|r| r.value.as_deref() != Some(&b"share-lead"[..])),
        "accepted record must stay accepted after the leader hop"
    );
    assert_eq!(
        mock.share_fetch_not_leader(),
        1,
        "stale leader must return NOT_LEADER_OR_FOLLOWER (6) once"
    );
    assert_eq!(
        mock.last_share_fetch_node(),
        Some(1),
        "ShareFetch must follow Metadata after NOT_LEADER"
    );
    g.leave().await.unwrap();
}

#[tokio::test]
async fn share_group_follows_moved_coordinator() {
    let mock = common::Mock::start_two_node().await;
    let mut ccfg = ConsumerConfig::bootstrap([mock.addr.clone()]);
    ccfg.max_wait_ms = 10;
    let mut g = ShareGroup::join(ccfg, "mv-share", "t").await.unwrap();
    common::wait_pred("share hb on node 1", || {
        mock.membership_heartbeats_on(1) >= 1
    })
    .await;
    mock.move_coordinator();
    common::wait_pred("share hb on node 2 after move", || {
        mock.membership_heartbeats_on(2) >= 1
    })
    .await;
    let _recs = g.poll().await.unwrap();
    g.leave().await.unwrap();
}

#[tokio::test]
async fn share_broker_heartbeat_interval_scheduling() {
    let mock = common::Mock::start().await;
    let mut ccfg = ConsumerConfig::bootstrap([mock.addr.clone()]);
    ccfg.max_wait_ms = 10;
    // Mock default for share heartbeat interval is 150ms.
    assert_eq!(mock.share_heartbeat_interval_ms(), 150);

    // Part 1: Broker returns multi-second heartbeat_interval_ms on join (5000ms).
    // Client must schedule the next heartbeat at ~5000ms, NOT ~150ms.
    mock.set_share_heartbeat_interval_ms(5000);
    assert_eq!(mock.share_heartbeat_interval_ms(), 5000);

    let g = ShareGroup::join(ccfg.clone(), "share-hb-5000", "t")
        .await
        .unwrap();
    // Verify client applied broker interval on join.
    assert_eq!(g.heartbeat_interval(), Duration::from_millis(5000));
    let deadline = g
        .next_heartbeat_deadline()
        .expect("next heartbeat deadline must be recorded");
    assert!(
        deadline >= Instant::now() + Duration::from_millis(4000),
        "deadline must be scheduled at ~5000ms, not ~150ms"
    );

    // Initial join consumed 1 heartbeat call.
    assert_eq!(mock.share_heartbeat_calls(), 1);

    // Wait 250ms (well past the 150ms default).
    tokio::time::sleep(Duration::from_millis(250)).await;

    // Must NOT have scheduled or sent a heartbeat at ~150ms.
    assert_eq!(
        mock.share_heartbeat_calls(),
        1,
        "client sent heartbeat at ~150ms despite broker interval of 5000ms"
    );

    // Leave must promptly end the heartbeat task without waiting for the 5-second deadline.
    let t_leave = Instant::now();
    g.leave().await.unwrap();
    assert!(
        t_leave.elapsed() < Duration::from_millis(500),
        "leave must be prompt: {:?}",
        t_leave.elapsed()
    );

    // Part 2: A later response that changes the interval is applied.
    // Start with a short interval (60ms) so the second heartbeat fires quickly.
    mock.set_share_heartbeat_interval_ms(60);
    let g2 = ShareGroup::join(ccfg.clone(), "share-hb-change", "t")
        .await
        .unwrap();
    assert_eq!(g2.heartbeat_interval(), Duration::from_millis(60));
    let initial_calls = mock.share_heartbeat_calls();

    // Configure mock to return 4000ms on the subsequent heartbeat.
    mock.set_share_heartbeat_interval_ms(4000);

    // Wait for the background heartbeat to fire with the 60ms interval.
    common::wait_pred("second share heartbeat sent", || {
        mock.share_heartbeat_calls() > initial_calls
    })
    .await;

    // Mock receipt precedes client response application. Observe both client
    // updates before asserting the new schedule.
    common::wait_pred(
        "updated share heartbeat interval and deadline applied",
        || {
            g2.heartbeat_interval() == Duration::from_millis(4000)
                && g2.next_heartbeat_deadline().is_some_and(|deadline| {
                    deadline >= Instant::now() + Duration::from_millis(3000)
                })
        },
    )
    .await;

    // The client must have received the 4000ms interval and applied it.
    assert_eq!(g2.heartbeat_interval(), Duration::from_millis(4000));
    let updated_deadline = g2
        .next_heartbeat_deadline()
        .expect("updated deadline recorded");
    assert!(
        updated_deadline >= Instant::now() + Duration::from_millis(3000),
        "updated deadline must be ~4000ms out"
    );

    // In a 200ms window, no third heartbeat should be sent because interval changed to 4000ms.
    let calls_after_2 = mock.share_heartbeat_calls();
    tokio::time::sleep(Duration::from_millis(200)).await;
    assert_eq!(
        mock.share_heartbeat_calls(),
        calls_after_2,
        "heartbeat must not fire within 200ms when interval changed to 4000ms"
    );
    g2.leave().await.unwrap();

    // Part 3: Invalid intervals (<= 0) are rejected or safely classified.
    // 3a. Invalid interval on join is rejected.
    mock.set_share_heartbeat_interval_ms(0);
    let err_zero = ShareGroup::join(ccfg.clone(), "share-invalid-0", "t").await;
    assert!(
        err_zero.is_err(),
        "join response with heartbeat_interval_ms <= 0 must be rejected"
    );

    mock.set_share_heartbeat_interval_ms(-100);
    let err_neg = ShareGroup::join(ccfg.clone(), "share-invalid-neg", "t").await;
    assert!(
        err_neg.is_err(),
        "join response with negative heartbeat_interval_ms must be rejected"
    );

    // 3b. Invalid interval on subsequent response is safely classified, not spun into a hot loop.
    mock.set_share_heartbeat_interval_ms(50);
    let mut g3 = ShareGroup::join(ccfg.clone(), "share-invalid-subsequent", "t")
        .await
        .unwrap();
    let calls_before = mock.share_heartbeat_calls();
    // Broker returns -50 on subsequent heartbeat.
    mock.set_share_heartbeat_interval_ms(-50);
    common::wait_pred("second share heartbeat sent", || {
        mock.share_heartbeat_calls() > calls_before
    })
    .await;
    // Check that it does not spin in a hot loop!
    let calls_snap = mock.share_heartbeat_calls();
    tokio::time::sleep(Duration::from_millis(150)).await;
    let calls_after = mock.share_heartbeat_calls();
    assert!(
        calls_after <= calls_snap + 4,
        "must not spin into a hot loop on invalid interval: {calls_snap} -> {calls_after}"
    );
    let poll_res = g3.poll().await;
    assert!(
        poll_res.is_err(),
        "poll should observe classified heartbeat error"
    );
    g3.leave().await.unwrap();

    // Part 4: Unsubscribe clears deadline and resets heartbeat interval.
    mock.set_share_heartbeat_interval_ms(5000);
    let mut g4 = ShareGroup::join(ccfg.clone(), "share-hb-unsub", "t")
        .await
        .unwrap();
    assert!(g4.next_heartbeat_deadline().is_some());
    assert_eq!(g4.heartbeat_interval(), Duration::from_millis(5000));
    g4.unsubscribe().await.unwrap();
    assert!(g4.next_heartbeat_deadline().is_none());
    assert_eq!(g4.heartbeat_interval(), Duration::from_millis(150));
    g4.leave().await.unwrap();
}

#[tokio::test]
async fn producer_skips_dead_bootstrap() {
    let mock = common::Mock::start().await;
    let dead = common::closed_tcp_addr().await;
    let mut pcfg = ProducerConfig::bootstrap([dead, mock.addr.clone()]);
    pcfg.linger = Duration::ZERO;
    let producer = Producer::new(pcfg).await.unwrap();
    producer
        .send(ProduceRecord::to("t").value(&b"boot-p"[..]))
        .await
        .unwrap();
    producer.close().await.unwrap();
}

#[tokio::test]
async fn consumer_skips_dead_bootstrap() {
    let mock = common::Mock::start().await;
    let mut pcfg = ProducerConfig::bootstrap([mock.addr.clone()]);
    pcfg.linger = Duration::ZERO;
    let producer = Producer::new(pcfg).await.unwrap();
    producer
        .send(ProduceRecord::to("t").value(&b"boot-c"[..]))
        .await
        .unwrap();
    producer.close().await.unwrap();

    let dead = common::closed_tcp_addr().await;
    let mut ccfg = ConsumerConfig::bootstrap([dead, mock.addr.clone()]);
    ccfg.max_wait_ms = 10;
    let mut consumer = Consumer::new(ccfg).await.unwrap();
    consumer.assign("t", 0, 0).await.unwrap();
    let recs = consumer.fetch().await.unwrap();
    assert_eq!(recs[0].value.as_deref(), Some(&b"boot-c"[..]));
}

#[tokio::test]
async fn admin_skips_dead_bootstrap() {
    let mock = common::Mock::start().await;
    let dead = common::closed_tcp_addr().await;
    let mut admin = Admin::new(AdminConfig::bootstrap([dead, mock.addr.clone()]))
        .await
        .unwrap();
    let cluster = admin.describe_cluster().await.unwrap();
    assert!(
        !cluster.brokers.is_empty(),
        "admin RPC after bootstrap failover must return brokers, got {cluster:?}"
    );
}

#[tokio::test]
async fn admin_create_then_produce_fetch() {
    let mock = common::Mock::start().await;
    let mut admin = Admin::new(AdminConfig::bootstrap([mock.addr.clone()]))
        .await
        .unwrap();
    let created = admin
        .create_topics(&[NewTopic::new("orders", 3, 1)], 10_000, false)
        .await
        .unwrap();
    assert_eq!(created.len(), 1);
    assert_eq!(created[0].error_code, 0);
    assert_eq!(created[0].name, "orders");

    let mut pcfg = ProducerConfig::bootstrap([mock.addr.clone()]);
    pcfg.linger = Duration::ZERO;
    let producer = Producer::new(pcfg).await.unwrap();
    producer
        .send(
            ProduceRecord::to("orders")
                .value(&b"admin-hello"[..])
                .partition(1),
        )
        .await
        .unwrap();
    producer.close().await.unwrap();

    let mut ccfg = ConsumerConfig::bootstrap([mock.addr.clone()]);
    ccfg.max_wait_ms = 10;
    let mut consumer = Consumer::new(ccfg).await.unwrap();
    consumer.assign_topic("orders", 0).await.unwrap();
    assert_eq!(consumer.assignment().len(), 3);
    let recs = consumer.fetch().await.unwrap();
    assert_eq!(recs.len(), 1);
    assert_eq!(recs[0].partition, 1);
    assert_eq!(recs[0].value.as_deref(), Some(&b"admin-hello"[..]));
}

#[tokio::test]
async fn admin_create_duplicate_is_already_exists() {
    let mock = common::Mock::start().await;
    let mut admin = Admin::connect(mock.addr.clone()).await.unwrap();
    let dup = admin
        .create_topics(&[NewTopic::new("t", 1, 1)], 10_000, false)
        .await
        .unwrap();
    assert_eq!(dup[0].error_code, error::TOPIC_ALREADY_EXISTS);
}

#[tokio::test]
async fn admin_validate_only_does_not_create() {
    let mock = common::Mock::start().await;
    let mut admin = Admin::connect(mock.addr.clone()).await.unwrap();
    let created = admin
        .create_topics(&[NewTopic::new("ghost", 1, 1)], 10_000, true)
        .await
        .unwrap();
    assert_eq!(created[0].error_code, 0);

    let mut pcfg = ProducerConfig::bootstrap([mock.addr.clone()]);
    pcfg.linger = Duration::ZERO;
    let producer = Producer::new(pcfg).await.unwrap();
    let err = producer
        .send(ProduceRecord::to("ghost").value(&b"x"[..]))
        .await
        .expect_err("validate_only must not create the topic");
    match err {
        Error::UnknownTopic(t) => assert_eq!(t, "ghost"),
        other => panic!("expected UnknownTopic, got {other}"),
    }
    producer.close().await.unwrap();
}

#[tokio::test]
async fn admin_delete_and_describe() {
    let mock = common::Mock::start().await;
    let mut admin = Admin::connect(mock.addr.clone()).await.unwrap();
    let created = admin
        .create_topics(
            &[NewTopic::new("orders", 2, 1).config("cleanup.policy", "compact")],
            10_000,
            false,
        )
        .await
        .unwrap();
    assert_eq!(created[0].error_code, 0);

    let described = admin
        .describe_configs(
            &[ConfigResource::topic("orders").keys(["cleanup.policy"])],
            false,
        )
        .await
        .unwrap();
    assert_eq!(described[0].error_code, 0);
    let entry = described[0]
        .entries
        .iter()
        .find(|e| e.name == "cleanup.policy")
        .expect("cleanup.policy");
    assert_eq!(entry.value.as_deref(), Some("compact"));
    assert_eq!(
        mock.last_describe_configs_version(),
        Some(4),
        "Admin must prefer DescribeConfigs v4 when the broker advertises it"
    );
    assert_eq!(entry.config_type, partitionline::CONFIG_TYPE_STRING);
    assert_eq!(entry.config_type(), ConfigType::String);
    assert_eq!(entry.source(), ConfigSource::DynamicTopic);
    assert!(!entry.is_default());
    assert_eq!(entry.name(), "cleanup.policy");
    assert_eq!(entry.value(), Some("compact"));
    assert!(!entry.is_sensitive());
    assert!(entry.documentation().is_none());
    assert_eq!(entry.documentation, None);

    let resource = ConfigResource::topic("orders");
    assert!(!resource.is_default());
    assert_eq!(
        format!("{resource}"),
        "ConfigResource(type=TOPIC, name='orders')"
    );
    assert_eq!(
        format!("{entry}"),
        format!(
            "ConfigEntry(name={}, value={}, source={}, isSensitive={}, isReadOnly={}, synonyms=[], type={}, documentation=null)",
            entry.name(),
            entry.value().unwrap(),
            entry.source(),
            entry.is_sensitive(),
            entry.is_read_only(),
            entry.config_type(),
        )
    );

    let mapped = admin
        .create_topics(
            &[NewTopic::new("orders-map", 1, 1)
                .configs([("cleanup.policy", "compact"), ("retention.ms", "1000")])],
            10_000,
            false,
        )
        .await
        .unwrap();
    assert_eq!(mapped[0].error_code, 0);
    let mapped_cfg = admin
        .describe_configs(
            &[ConfigResource::topic("orders-map").keys(["cleanup.policy", "retention.ms"])],
            false,
        )
        .await
        .unwrap();
    assert_eq!(mapped_cfg[0].error_code, 0);
    let policy = mapped_cfg[0]
        .entries
        .iter()
        .find(|e| e.name == "cleanup.policy")
        .expect("cleanup.policy");
    assert_eq!(policy.value.as_deref(), Some("compact"));
    let retention = mapped_cfg[0]
        .entries
        .iter()
        .find(|e| e.name == "retention.ms")
        .expect("retention.ms");
    assert_eq!(retention.value.as_deref(), Some("1000"));

    let timed = admin
        .describe_configs_timeout(
            &[ConfigResource::topic("orders").keys(["cleanup.policy"])],
            false,
            Duration::from_secs(5),
        )
        .await
        .unwrap();
    assert_eq!(timed[0].error_code, 0);

    let missing = admin
        .describe_configs(&[ConfigResource::topic("nope")], false)
        .await
        .unwrap();
    assert_eq!(missing[0].error_code, error::UNKNOWN_TOPIC_OR_PARTITION);

    let deleted = admin.delete_topics(&["orders"], 10_000).await.unwrap();
    assert_eq!(deleted[0].error_code, 0);
    let gone = admin.delete_topics(&["orders"], 10_000).await.unwrap();
    assert_eq!(gone[0].error_code, error::UNKNOWN_TOPIC_OR_PARTITION);
}

#[tokio::test]
async fn admin_partitions_alter_configs_and_acls() {
    let mock = common::Mock::start().await;
    let mut admin = Admin::connect(mock.addr.clone()).await.unwrap();
    assert_eq!(
        admin
            .create_topics(&[NewTopic::new("acl-t", 1, 1)], 10_000, false)
            .await
            .unwrap()[0]
            .error_code,
        0
    );
    let parts = admin
        .create_partitions(&[NewPartitions::increase_to("acl-t", 3)], 10_000, false)
        .await
        .unwrap();
    assert_eq!(parts[0].error_code, 0);
    let err = admin
        .incremental_alter_configs(
            &ConfigResource::topic("acl-t"),
            &[AlterConfig::set("retention.ms", "1000")],
            false,
        )
        .await
        .unwrap();
    assert_eq!(err, 0);
    let err = admin
        .incremental_alter_configs_timeout(
            &ConfigResource::topic("acl-t"),
            &[AlterConfig::set("retention.ms", "1000")],
            Duration::from_secs(5),
            false,
        )
        .await
        .unwrap();
    assert_eq!(err, 0);
    let described = admin
        .describe_configs(
            &[ConfigResource::topic("acl-t").keys(["retention.ms"])],
            false,
        )
        .await
        .unwrap();
    assert_eq!(
        described[0]
            .entries
            .iter()
            .find(|e| e.name == "retention.ms")
            .and_then(|e| e.value.as_deref()),
        Some("1000")
    );
    let err = admin
        .incremental_alter_configs(
            &ConfigResource::topic("acl-t"),
            &[AlterConfig::set("cleanup.policy", "delete")],
            false,
        )
        .await
        .unwrap();
    assert_eq!(err, 0);
    let err = admin
        .incremental_alter_configs(
            &ConfigResource::topic("acl-t"),
            &[AlterConfig::append("cleanup.policy", "compact")],
            false,
        )
        .await
        .unwrap();
    assert_eq!(err, 0);
    let described = admin
        .describe_configs(
            &[ConfigResource::topic("acl-t").keys(["cleanup.policy"])],
            false,
        )
        .await
        .unwrap();
    assert_eq!(
        described[0]
            .entries
            .iter()
            .find(|e| e.name == "cleanup.policy")
            .and_then(|e| e.value.as_deref()),
        Some("delete,compact")
    );
    let err = admin
        .incremental_alter_configs(
            &ConfigResource::topic("acl-t"),
            &[AlterConfig::append("cleanup.policy", "compact")],
            false,
        )
        .await
        .unwrap();
    assert_eq!(err, 0);
    let described = admin
        .describe_configs(
            &[ConfigResource::topic("acl-t").keys(["cleanup.policy"])],
            false,
        )
        .await
        .unwrap();
    assert_eq!(
        described[0]
            .entries
            .iter()
            .find(|e| e.name == "cleanup.policy")
            .and_then(|e| e.value.as_deref()),
        Some("delete,compact"),
        "APPEND must not duplicate an existing LIST entry"
    );
    let err = admin
        .incremental_alter_configs(
            &ConfigResource::topic("acl-t"),
            &[AlterConfig::subtract("cleanup.policy", "delete")],
            false,
        )
        .await
        .unwrap();
    assert_eq!(err, 0);
    let described = admin
        .describe_configs(
            &[ConfigResource::topic("acl-t").keys(["cleanup.policy"])],
            false,
        )
        .await
        .unwrap();
    assert_eq!(
        described[0]
            .entries
            .iter()
            .find(|e| e.name == "cleanup.policy")
            .and_then(|e| e.value.as_deref()),
        Some("compact")
    );
    let created = admin
        .create_acls(&[AclBinding::allow_topic("acl-t", "User:alice")])
        .await
        .unwrap();
    assert_eq!(created, vec![AclCreationResult::error(0)]);
    assert_eq!(
        mock.last_create_acls_version(),
        Some(3),
        "Admin must prefer CreateAcls v3 when the broker advertises it"
    );
    let listed = admin.describe_acls(AclResourceType::Topic).await.unwrap();
    assert_eq!(listed.len(), 1);
    assert_eq!(listed[0].principal, "User:alice");
    assert_eq!(listed[0].entry().principal(), "User:alice");
    assert_eq!(listed[0].pattern().name(), "acl-t");
    assert_eq!(listed[0].pattern().resource_type(), AclResourceType::Topic);
    assert!(!listed[0].is_unknown());
    assert_eq!(
        format!("{}", listed[0]),
        "(pattern=ResourcePattern(resourceType=TOPIC, name=acl-t, patternType=LITERAL), entry=(principal=User:alice, host=*, operation=ALL, permissionType=ALLOW))"
    );
    assert_eq!(
        format!("{}", AclBindingFilter::any()),
        "(patternFilter=ResourcePattern(resourceType=ANY, name= , patternType=ANY), entryFilter=(principal= , host= , operation=ANY, permissionType=ANY))"
    );
    assert!(listed[0].to_filter().matches(&listed[0]));
    assert_eq!(listed[0].pattern_type, partitionline::ACL_PATTERN_LITERAL);
    assert_eq!(
        mock.last_describe_acls_version(),
        Some(3),
        "Admin must prefer DescribeAcls v3 when the broker advertises it"
    );
    assert_eq!(admin.delete_acls(AclResourceType::Topic).await.unwrap(), 0);
    assert_eq!(
        mock.last_delete_acls_version(),
        Some(3),
        "Admin must prefer DeleteAcls v3 when the broker advertises it"
    );
    assert!(admin
        .describe_acls(AclResourceType::Topic)
        .await
        .unwrap()
        .is_empty());
    let created = admin
        .create_acls_timeout(
            &[AclBinding::allow_topic("acl-t", "User:alice")],
            Duration::from_secs(5),
        )
        .await
        .unwrap();
    assert_eq!(created, vec![AclCreationResult::error(0)]);
    let listed = admin
        .describe_acls_timeout(AclResourceType::Topic, Duration::from_secs(5))
        .await
        .unwrap();
    assert_eq!(listed.len(), 1);
    assert_eq!(
        admin
            .delete_acls_timeout(AclResourceType::Topic, Duration::from_secs(5))
            .await
            .unwrap(),
        0
    );
}

#[tokio::test]
async fn admin_describe_delete_acls_with_filter() {
    let mock = common::Mock::start().await;
    let mut admin = Admin::connect(mock.addr.clone()).await.unwrap();
    let created = admin
        .create_acls(&[
            AclBinding::allow_topic("acl-f", "User:alice"),
            AclBinding::allow_topic("acl-f", "User:bob"),
        ])
        .await
        .unwrap();
    assert_eq!(
        created,
        vec![AclCreationResult::error(0), AclCreationResult::error(0)]
    );

    let all = admin.describe_acls_any().await.unwrap();
    assert_eq!(all.len(), 2);
    assert_eq!(
        mock.last_describe_acls_filter(),
        Some(AclBindingFilter::any()),
        "describeAcls(AclBindingFilter.ANY) sends ResourceType ANY"
    );
    let timed_any = admin
        .describe_acls_any_timeout(Duration::from_secs(5))
        .await
        .unwrap();
    assert_eq!(timed_any.len(), 2);

    let listed = admin
        .describe_acls_with(
            &AclBindingFilter::resource_type(AclResourceType::Topic).principal("User:alice"),
        )
        .await
        .unwrap();
    assert_eq!(listed.len(), 1);
    assert_eq!(listed[0].principal, "User:alice");
    let filter = mock.last_describe_acls_filter().unwrap();
    assert_eq!(filter.principal.as_deref(), Some("User:alice"));
    assert_eq!(filter.operation, partitionline::ACL_OPERATION_ANY);
    assert_eq!(filter.permission, partitionline::ACL_PERMISSION_ANY);

    let listed = admin
        .describe_acls_with_timeout(
            &AclBindingFilter::resource_type(AclResourceType::Topic).principal("User:alice"),
            Duration::from_secs(5),
        )
        .await
        .unwrap();
    assert_eq!(listed.len(), 1);

    let results = admin
        .delete_acls_with(&[
            AclBindingFilter::resource_type(AclResourceType::Topic).principal("User:alice"),
            AclBindingFilter::resource_type(AclResourceType::Topic).principal("User:bob"),
        ])
        .await
        .unwrap();
    assert_eq!(results.len(), 2);
    assert_eq!(results[0].error_code, 0);
    assert_eq!(results[0].matching.len(), 1);
    assert_eq!(results[1].matching.len(), 1);
    assert_eq!(mock.last_delete_acls_n(), Some(2));
    let empty = admin
        .delete_acls_with_timeout(&[], Duration::from_secs(5))
        .await
        .unwrap();
    assert!(empty.is_empty());
    assert_eq!(mock.last_delete_acls_n(), Some(2));
    assert!(admin
        .describe_acls(AclResourceType::Topic)
        .await
        .unwrap()
        .is_empty());
    admin.close().await.unwrap();
}

#[tokio::test]
async fn admin_alter_configs_delete_records_describe_cluster() {
    let mock = common::Mock::start().await;
    let mut admin = Admin::connect(mock.addr.clone()).await.unwrap();
    assert_eq!(
        admin
            .create_topics(&[NewTopic::new("rest", 1, 1)], 10_000, false)
            .await
            .unwrap()[0]
            .error_code,
        0
    );
    let err = admin
        .alter_configs(
            &ConfigResource::topic("rest"),
            &[("retention.ms".into(), Some("2000".into()))],
            false,
        )
        .await
        .unwrap();
    assert_eq!(err, 0);
    let err = admin
        .alter_configs_timeout(
            &ConfigResource::topic("rest"),
            &[("retention.ms".into(), Some("2000".into()))],
            Duration::from_secs(5),
            false,
        )
        .await
        .unwrap();
    assert_eq!(err, 0);
    assert_eq!(
        mock.last_alter_configs_version(),
        Some(2),
        "Admin must prefer AlterConfigs v2 when the broker advertises it"
    );
    let described = admin
        .describe_configs(
            &[ConfigResource::topic("rest").keys(["retention.ms"])],
            false,
        )
        .await
        .unwrap();
    assert_eq!(
        described[0]
            .entries
            .iter()
            .find(|e| e.name == "retention.ms")
            .and_then(|e| e.value.as_deref()),
        Some("2000")
    );

    let mut pcfg = ProducerConfig::bootstrap([mock.addr.clone()]);
    pcfg.linger = Duration::ZERO;
    let producer = Producer::new(pcfg).await.unwrap();
    let md0 = producer
        .send(ProduceRecord::to("rest").value(&b"a"[..]))
        .await
        .unwrap();
    let _md1 = producer
        .send(ProduceRecord::to("rest").value(&b"b"[..]))
        .await
        .unwrap();
    producer.close().await.unwrap();
    let deleted = admin
        .delete_records(("rest", md0.partition), md0.offset + 1, 10_000)
        .await
        .unwrap();
    assert_eq!(deleted.error_code(), 0);
    assert_eq!(deleted.low_watermark(), md0.offset + 1);
    assert_eq!(
        mock.last_delete_records_version(),
        Some(2),
        "Admin must prefer DeleteRecords v2 when the broker advertises it"
    );
    assert_eq!(mock.last_delete_records_partitions(), 1);
    assert_eq!(mock.last_delete_records_timeout(), Some(10_000));
    let timed_deleted = admin
        .delete_records_timeout(
            ("rest", md0.partition),
            md0.offset + 1,
            Duration::from_millis(1500),
        )
        .await
        .unwrap();
    assert_eq!(timed_deleted.error_code(), 0);
    assert_eq!(timed_deleted.low_watermark(), md0.offset + 1);
    assert_eq!(mock.last_delete_records_timeout(), Some(1500));

    let cluster = admin.describe_cluster().await.unwrap();
    assert_eq!(cluster.error_code, 0);
    assert_eq!(cluster.error_code(), 0);
    assert!(cluster.error_message.is_none());
    assert!(cluster.error_message().is_none());
    assert!(!cluster.brokers.is_empty());
    assert!(!cluster.brokers().is_empty());
    assert_eq!(cluster.nodes().len(), cluster.brokers().len());
    assert_eq!(cluster.cluster_id.as_deref(), Some("mock"));
    assert_eq!(cluster.cluster_id(), Some("mock"));
    assert_eq!(
        cluster.controller().map(DescribeClusterBroker::id),
        Some(cluster.controller_id())
    );
    assert_eq!(
        cluster.controller().map(Node::id),
        cluster.controller().map(DescribeClusterBroker::id)
    );
    assert_eq!(
        cluster.controller().map(DescribeClusterBroker::id_string),
        Some(cluster.controller_id().to_string())
    );
    assert!(!cluster.nodes().iter().any(DescribeClusterBroker::is_empty));
    assert_eq!(
        cluster.authorized_operations(),
        AUTHORIZED_OPERATIONS_OMITTED
    );
    assert_eq!(
        cluster.cluster_authorized_operations(),
        AUTHORIZED_OPERATIONS_OMITTED
    );
    assert_eq!(
        mock.last_describe_cluster_version(),
        Some(2),
        "Admin must prefer DescribeCluster v2 when the broker advertises it"
    );
    assert_eq!(cluster.endpoint_type, 1);
    assert_eq!(cluster.endpoint_type(), 1);
    assert!(!cluster.brokers[0].is_fenced);
    assert!(!cluster.brokers()[0].is_fenced());
}

#[tokio::test]
async fn alter_configs_negotiates_v1_when_broker_caps() {
    let mock = common::Mock::start().await;
    mock.set_api_max(ALTER_CONFIGS, 1);
    let mut admin = Admin::connect(mock.addr.clone()).await.unwrap();
    assert_eq!(
        admin
            .create_topics(&[NewTopic::new("ac1", 1, 1)], 10_000, false)
            .await
            .unwrap()[0]
            .error_code,
        0
    );
    let err = admin
        .alter_configs(
            &ConfigResource::topic("ac1"),
            &[("retention.ms".into(), Some("2000".into()))],
            false,
        )
        .await
        .unwrap();
    assert_eq!(err, 0);
    assert_eq!(
        mock.last_alter_configs_version(),
        Some(1),
        "client must speak AlterConfigs v1 when the broker max is 1"
    );
}

#[tokio::test]
async fn admin_alter_configs_for() {
    let mock = common::Mock::start().await;
    let mut admin = Admin::connect(mock.addr.clone()).await.unwrap();
    let created = admin
        .create_topics(
            &[NewTopic::new("ac-a", 1, 1), NewTopic::new("ac-b", 1, 1)],
            10_000,
            false,
        )
        .await
        .unwrap();
    assert_eq!(created[0].error_code, 0);
    assert_eq!(created[1].error_code, 0);

    let empty = admin.alter_configs_for(&[], false).await.unwrap();
    assert!(empty.is_empty());

    let results = admin
        .alter_configs_for(
            &[
                ConfigReplacement::new(
                    ConfigResource::topic("ac-a"),
                    [("retention.ms".into(), Some("1000".into()))],
                ),
                ConfigReplacement::new(
                    ConfigResource::topic("ac-b"),
                    [("retention.ms".into(), Some("2000".into()))],
                ),
            ],
            false,
        )
        .await
        .unwrap();
    assert_eq!(results.len(), 2);
    assert_eq!(results[0].error_code, 0);
    assert_eq!(results[0].name, "ac-a");
    assert_eq!(results[1].error_code, 0);
    assert_eq!(results[1].name, "ac-b");
    assert_eq!(
        mock.last_alter_configs_n(),
        Some(2),
        "alterConfigs(Map) must send Resources of 2 in one RPC"
    );
    let timed = admin
        .alter_configs_for_timeout(
            &[ConfigReplacement::new(
                ConfigResource::topic("ac-a"),
                [("retention.ms".into(), Some("1000".into()))],
            )],
            Duration::from_secs(5),
            false,
        )
        .await
        .unwrap();
    assert_eq!(timed[0].error_code, 0);

    let described = admin
        .describe_configs(
            &[
                ConfigResource::topic("ac-a").keys(["retention.ms"]),
                ConfigResource::topic("ac-b").keys(["retention.ms"]),
            ],
            false,
        )
        .await
        .unwrap();
    assert_eq!(
        described[0]
            .entries
            .iter()
            .find(|e| e.name == "retention.ms")
            .and_then(|e| e.value.as_deref()),
        Some("1000")
    );
    assert_eq!(
        described[1]
            .entries
            .iter()
            .find(|e| e.name == "retention.ms")
            .and_then(|e| e.value.as_deref()),
        Some("2000")
    );
    assert_eq!(
        described[0]
            .config()
            .get("retention.ms")
            .and_then(|e| e.value.as_deref()),
        Some("1000")
    );
    assert_eq!(
        described[1]
            .config()
            .get("retention.ms")
            .and_then(|e| e.value.as_deref()),
        Some("2000")
    );

    let cfg_a = Config::new([ConfigEntry::new("retention.ms", Some("3000".into()))]);
    let err = admin
        .alter_configs_with(&ConfigResource::topic("ac-a"), &cfg_a, false)
        .await
        .unwrap();
    assert_eq!(err, 0);
    let err = admin
        .alter_configs_with_timeout(
            &ConfigResource::topic("ac-a"),
            &cfg_a,
            Duration::from_secs(5),
            false,
        )
        .await
        .unwrap();
    assert_eq!(err, 0);
    let via_config = admin
        .alter_configs_for(
            &[ConfigReplacement::from_config(
                ConfigResource::topic("ac-b"),
                &Config::new([ConfigEntry::new("retention.ms", Some("4000".into()))]),
            )],
            false,
        )
        .await
        .unwrap();
    assert_eq!(via_config[0].error_code, 0);
    let described = admin
        .describe_configs(
            &[
                ConfigResource::topic("ac-a").keys(["retention.ms"]),
                ConfigResource::topic("ac-b").keys(["retention.ms"]),
            ],
            false,
        )
        .await
        .unwrap();
    assert_eq!(
        described[0]
            .config()
            .get("retention.ms")
            .and_then(|e| e.value.as_deref()),
        Some("3000")
    );
    assert_eq!(
        described[1]
            .config()
            .get("retention.ms")
            .and_then(|e| e.value.as_deref()),
        Some("4000")
    );
    admin.close().await.unwrap();
}

#[tokio::test]
async fn delete_records_follows_partition_leader() {
    let mock = common::Mock::start_two_node().await;
    let mut pcfg = ProducerConfig::bootstrap([mock.addr.clone()]);
    pcfg.linger = Duration::ZERO;
    let producer = Producer::new(pcfg).await.unwrap();
    let md = producer
        .send(ProduceRecord::to("t").value(&b"del-lead"[..]))
        .await
        .unwrap();
    producer.close().await.unwrap();

    let mut admin = Admin::connect(mock.addr.clone()).await.unwrap();
    let deleted = admin
        .delete_records(("t", md.partition), md.offset + 1, 10_000)
        .await
        .unwrap();
    assert_eq!(deleted, DeletedRecords::with_error_code(md.offset + 1, 0));
    assert_eq!(
        mock.last_delete_records_version(),
        Some(2),
        "Admin must prefer DeleteRecords v2 when the broker advertises it"
    );
    assert_eq!(
        mock.last_delete_records_node(),
        Some(2),
        "DeleteRecords must land on the partition leader, not a follower"
    );
    assert_eq!(mock.log_len("t", md.partition), 0);

    mock.set_partition_leader("t", md.partition, 1);
    let again = admin
        .delete_records(("t", md.partition), md.offset + 1, 10_000)
        .await
        .unwrap();
    assert_eq!(again.error_code(), 0);
    assert_eq!(again.low_watermark(), md.offset + 1);
    assert_eq!(
        mock.delete_records_not_leader(),
        1,
        "stale leader must return NOT_LEADER_OR_FOLLOWER (6) once"
    );
    assert_eq!(
        mock.last_delete_records_node(),
        Some(1),
        "DeleteRecords must follow Metadata after NOT_LEADER"
    );
}

#[tokio::test]
async fn delete_records_negotiates_v1_when_broker_caps() {
    let mock = common::Mock::start().await;
    mock.set_api_max(DELETE_RECORDS, 1);
    let mut pcfg = ProducerConfig::bootstrap([mock.addr.clone()]);
    pcfg.linger = Duration::ZERO;
    let producer = Producer::new(pcfg).await.unwrap();
    let md = producer
        .send(ProduceRecord::to("t").value(&b"x"[..]))
        .await
        .unwrap();
    producer.close().await.unwrap();
    let mut admin = Admin::connect(mock.addr.clone()).await.unwrap();
    let deleted = admin
        .delete_records(("t", md.partition), md.offset + 1, 10_000)
        .await
        .unwrap();
    assert_eq!(deleted.error_code(), 0);
    assert_eq!(deleted.low_watermark(), md.offset + 1);
    assert_eq!(
        mock.last_delete_records_version(),
        Some(1),
        "client must speak DeleteRecords v1 when the broker max is 1"
    );
}

#[tokio::test]
async fn delete_records_high_watermark_truncates_to_log_end() {
    let mock = common::Mock::start().await;
    let mut pcfg = ProducerConfig::bootstrap([mock.addr.clone()]);
    pcfg.linger = Duration::ZERO;
    let producer = Producer::new(pcfg).await.unwrap();
    let md0 = producer
        .send(ProduceRecord::to("t").value(&b"a"[..]))
        .await
        .unwrap();
    let md1 = producer
        .send(ProduceRecord::to("t").value(&b"b"[..]))
        .await
        .unwrap();
    producer.close().await.unwrap();
    let mut admin = Admin::connect(mock.addr.clone()).await.unwrap();
    let deleted = admin
        .delete_records(
            ("t", md0.partition),
            RecordsToDelete::before_offset(DeleteRecordsRequest::HIGH_WATERMARK),
            10_000,
        )
        .await
        .unwrap();
    assert_eq!(deleted.error_code(), 0);
    assert_eq!(deleted.low_watermark(), md1.offset + 1);
    assert_eq!(mock.log_len("t", md0.partition), 0);
}

#[tokio::test]
async fn admin_delete_records_for_batches_partitions() {
    let mock = common::Mock::start().await;
    let mut admin = Admin::connect(mock.addr.clone()).await.unwrap();
    assert_eq!(
        admin
            .create_topics(&[NewTopic::new("dr2", 2, 1)], 10_000, false)
            .await
            .unwrap()[0]
            .error_code,
        0
    );
    let mut pcfg = ProducerConfig::bootstrap([mock.addr.clone()]);
    pcfg.linger = Duration::ZERO;
    let producer = Producer::new(pcfg).await.unwrap();
    let md0 = producer
        .send(ProduceRecord::to("dr2").partition(0).value(&b"a"[..]))
        .await
        .unwrap();
    let md1 = producer
        .send(ProduceRecord::to("dr2").partition(1).value(&b"b"[..]))
        .await
        .unwrap();
    producer.close().await.unwrap();
    let before = mock.delete_records_calls();
    let listed = admin
        .delete_records_for([
            (TopicPartition::new("dr2", md0.partition), md0.offset + 1),
            (TopicPartition::new("dr2", md1.partition), md1.offset + 1),
        ])
        .await
        .unwrap();
    assert_eq!(listed.len(), 2);
    assert_eq!(listed[0].1.error_code(), 0);
    assert_eq!(listed[1].1.error_code(), 0);
    assert_eq!(listed[0].1.low_watermark(), md0.offset + 1);
    assert_eq!(listed[1].1.low_watermark(), md1.offset + 1);
    assert_eq!(
        mock.last_delete_records_partitions(),
        2,
        "deleteRecords(Map) must send Topics/Partitions of N on one leader"
    );
    assert_eq!(
        mock.delete_records_calls().saturating_sub(before),
        1,
        "partitions that share a leader must be one DeleteRecords"
    );
    assert_eq!(
        mock.last_delete_records_timeout(),
        Some(30_000),
        "delete_records_for TimeoutMs is AdminConfig::request_timeout"
    );
    let timed = admin
        .delete_records_for_timeout(
            [(TopicPartition::new("dr2", md0.partition), md0.offset + 1)],
            Duration::from_millis(2_500),
        )
        .await
        .unwrap();
    assert_eq!(timed.len(), 1);
    assert_eq!(timed[0].1.error_code(), 0);
    assert_eq!(mock.last_delete_records_timeout(), Some(2_500));
    let specced = admin
        .delete_records(
            ("dr2", md0.partition),
            RecordsToDelete::before_offset(md0.offset + 1),
            10_000,
        )
        .await
        .unwrap();
    assert_eq!(specced.error_code(), 0);
    assert_eq!(specced.low_watermark(), md0.offset + 1);
    let spec_listed = admin
        .delete_records_for([(
            TopicPartition::new("dr2", md1.partition),
            RecordsToDelete::before_offset(md1.offset + 1),
        )])
        .await
        .unwrap();
    assert_eq!(spec_listed.len(), 1);
    assert_eq!(spec_listed[0].1.error_code(), 0);
    assert_eq!(spec_listed[0].1.low_watermark(), md1.offset + 1);
    let after_timeout = mock.delete_records_calls();
    let empty = admin
        .delete_records_for(Vec::<(TopicPartition, i64)>::new())
        .await
        .unwrap();
    assert!(empty.is_empty());
    assert_eq!(
        mock.delete_records_calls(),
        after_timeout,
        "empty deleteRecords(Map) is a no-op"
    );
    admin.close().await.unwrap();
}

#[tokio::test]
async fn describe_cluster_negotiates_v0_when_broker_caps() {
    let mock = common::Mock::start().await;
    mock.set_api_max(DESCRIBE_CLUSTER, 0);
    let mut admin = Admin::connect(mock.addr.clone()).await.unwrap();
    let cluster = admin.describe_cluster().await.unwrap();
    assert_eq!(cluster.error_code, 0);
    assert!(!cluster.brokers.is_empty());
    assert_eq!(cluster.endpoint_type, 1);
    assert!(!cluster.brokers[0].is_fenced);
    assert_eq!(
        mock.last_describe_cluster_version(),
        Some(0),
        "client must speak DescribeCluster v0 when the broker max is 0"
    );
}

#[tokio::test]
async fn describe_cluster_negotiates_v1_when_broker_caps() {
    let mock = common::Mock::start().await;
    mock.set_api_max(DESCRIBE_CLUSTER, 1);
    let mut admin = Admin::connect(mock.addr.clone()).await.unwrap();
    let cluster = admin.describe_cluster().await.unwrap();
    assert_eq!(cluster.error_code, 0);
    assert_eq!(cluster.endpoint_type, 1);
    assert!(!cluster.brokers[0].is_fenced);
    assert_eq!(
        mock.last_describe_cluster_version(),
        Some(1),
        "client must speak DescribeCluster v1 when the broker max is 1"
    );
    assert_eq!(
        mock.last_describe_cluster_endpoint_type(),
        Some(1),
        "DescribeCluster v1 must send EndpointType brokers"
    );
    assert_eq!(
        mock.last_describe_cluster_include_fenced(),
        Some(false),
        "DescribeCluster v1 has no IncludeFencedBrokers"
    );
}

#[tokio::test]
async fn describe_cluster_with_sends_endpoint_type_and_fenced() {
    let mock = common::Mock::start().await;
    let mut admin = Admin::connect(mock.addr.clone()).await.unwrap();
    let cluster = admin
        .describe_cluster_with(true, EndpointType::Controllers, true)
        .await
        .unwrap();
    assert_eq!(cluster.error_code, 0);
    assert_eq!(cluster.endpoint_type, i8::from(EndpointType::Controllers));
    assert_eq!(
        mock.last_describe_cluster_version(),
        Some(2),
        "describe_cluster_with must keep DescribeCluster v2"
    );
    assert_eq!(
        mock.last_describe_cluster_endpoint_type(),
        Some(2),
        "describe_cluster_with must send EndpointType controllers"
    );
    assert_eq!(
        mock.last_describe_cluster_include_fenced(),
        Some(true),
        "describe_cluster_with must send IncludeFencedBrokers on v2"
    );
    let timed = admin
        .describe_cluster_timeout(Duration::from_secs(5))
        .await
        .unwrap();
    assert_eq!(timed.error_code, 0);
    let timed_with = admin
        .describe_cluster_with_timeout(
            true,
            EndpointType::Controllers,
            true,
            Duration::from_secs(5),
        )
        .await
        .unwrap();
    assert_eq!(
        timed_with.endpoint_type,
        i8::from(EndpointType::Controllers)
    );
    admin.close().await.unwrap();
    mock.hide_api(DESCRIBE_CLUSTER);
    let mut admin = Admin::connect(mock.addr.clone()).await.unwrap();
    let err = admin.describe_cluster().await.unwrap_err();
    assert!(
        err.to_string().contains("unsupported"),
        "DescribeCluster is optional at connect: {err}"
    );
    let classic = admin
        .describe_classic_groups(&["g-classic"], false)
        .await
        .unwrap();
    assert_eq!(classic[0].group_id, "g-classic");
    admin.close().await.unwrap();
}

#[tokio::test]
async fn describe_producers_follows_partition_leader() {
    let mock = common::Mock::start_two_node().await;
    let mut admin = Admin::connect(mock.addr.clone()).await.unwrap();
    let first = admin.describe_producers(("t", 0)).await.unwrap();
    assert_eq!(first.error_code, 0);
    assert_eq!(first.partition_index, 0);
    assert_eq!(first.active_producers.len(), 1);
    assert_eq!(first.active_producers[0].producer_id(), 1000);
    assert_eq!(first.active_producers()[0].coordinator_epoch(), Some(0));
    assert!(first.active_producers()[0]
        .current_txn_start_offset()
        .is_none());
    assert_eq!(
        first.active_producers[0].to_string(),
        "ProducerState(producerId=1000, producerEpoch=1, lastSequence=7, lastTimestamp=1700000000000, coordinatorEpoch=OptionalInt[0], currentTransactionStartOffset=OptionalLong.empty)"
    );
    assert_eq!(first.error_code(), 0);
    assert_eq!(first.partition_index(), 0);
    assert_eq!(
        mock.last_describe_producers_node(),
        Some(2),
        "DescribeProducers must land on the partition leader, not a follower"
    );

    mock.set_partition_leader("t", 0, 1);
    let again = admin.describe_producers(("t", 0)).await.unwrap();
    assert_eq!(again.error_code, 0);
    assert_eq!(again.active_producers.len(), 1);
    assert_eq!(
        mock.describe_producers_not_leader(),
        1,
        "stale leader must return NOT_LEADER_OR_FOLLOWER (6) once"
    );
    assert_eq!(
        mock.last_describe_producers_node(),
        Some(1),
        "DescribeProducers must follow Metadata after NOT_LEADER"
    );
    assert_eq!(
        mock.last_describe_producers_topics(),
        Some(1),
        "single-partition describe_producers sends Topics array of 1"
    );
    let timed = admin
        .describe_producers_timeout(("t", 0), Duration::from_secs(5))
        .await
        .unwrap();
    assert_eq!(timed.error_code, 0);
    assert_eq!(timed.partition_index, 0);

    let not_leader = mock.describe_producers_not_leader();
    let pinned_fail = admin
        .describe_producers_for_on_broker([("t", 0)], 2)
        .await
        .unwrap();
    assert_eq!(pinned_fail.len(), 1);
    assert_eq!(
        pinned_fail[0].partitions[0].error_code,
        error::NOT_LEADER_OR_FOLLOWER,
        "brokerId pin must not retry NOT_LEADER onto the Metadata leader"
    );
    assert_eq!(
        mock.last_describe_producers_node(),
        Some(2),
        "DescribeProducersOptions.brokerId must land on that broker"
    );
    assert_eq!(
        mock.describe_producers_not_leader(),
        not_leader + 1,
        "pinned follower must return NOT_LEADER_OR_FOLLOWER once"
    );
    let pinned_ok = admin
        .describe_producers_for_on_broker_timeout([("t", 0)], 1, Duration::from_secs(5))
        .await
        .unwrap();
    assert_eq!(pinned_ok[0].partitions[0].error_code, 0);
    assert_eq!(mock.last_describe_producers_node(), Some(1));
    admin.close().await.unwrap();
    mock.hide_api(DESCRIBE_PRODUCERS);
    let mut admin = Admin::connect(mock.addr.clone()).await.unwrap();
    let err = admin.describe_producers(("t", 0)).await.unwrap_err();
    assert!(
        err.to_string().contains("unsupported"),
        "DescribeProducers is optional at connect: {err}"
    );
    let classic = admin
        .describe_classic_groups(&["g-classic"], false)
        .await
        .unwrap();
    assert_eq!(classic[0].group_id, "g-classic");
    admin.close().await.unwrap();
}

/// Java `describeProducers(Collection<TopicPartition>)` sends DescribeProducers Topics of N
/// grouped by partition leader (same class as `deleteRecords`).
#[tokio::test]
async fn admin_describe_producers_for() {
    let mock = common::Mock::start().await;
    let mut admin = Admin::connect(mock.addr.clone()).await.unwrap();
    admin
        .create_topics(
            &[NewTopic::new("dp-a", 1, 1), NewTopic::new("dp-b", 1, 1)],
            10_000,
            false,
        )
        .await
        .unwrap();
    let empty = admin
        .describe_producers_for(Vec::<TopicPartition>::new())
        .await
        .unwrap();
    assert!(empty.is_empty());
    assert_eq!(
        mock.last_describe_producers_topics(),
        None,
        "empty describe_producers_for is a no-op"
    );
    let topics = admin
        .describe_producers_for([("dp-a", 0), ("dp-b", 0)])
        .await
        .unwrap();
    assert_eq!(topics.len(), 2);
    assert_eq!(topics[0].name, "dp-a");
    assert_eq!(topics[0].partitions.len(), 1);
    assert_eq!(topics[0].partitions[0].partition_index, 0);
    assert_eq!(topics[0].partitions[0].error_code, 0);
    assert_eq!(topics[1].name, "dp-b");
    assert_eq!(topics[1].partitions.len(), 1);
    assert_eq!(topics[1].partitions[0].error_code, 0);
    assert_eq!(
        mock.last_describe_producers_topics(),
        Some(2),
        "describe_producers_for sends Topics array of N when partitions share a leader"
    );
    let timed = admin
        .describe_producers_for_timeout([("dp-a", 0), ("dp-b", 0)], Duration::from_secs(5))
        .await
        .unwrap();
    assert_eq!(timed.len(), 2);
    assert_eq!(timed[0].name, "dp-a");
    assert_eq!(timed[1].name, "dp-b");
}

#[tokio::test]
async fn abort_transaction_follows_partition_leader() {
    let mock = common::Mock::start_two_node().await;
    let mut admin = Admin::connect(mock.addr.clone()).await.unwrap();
    let spec = AbortTransactionSpec::new(("t", 0), 1000, 0, 1);
    assert_eq!(
        spec.to_string(),
        "AbortTransactionSpec(topicPartition=t-0, producerId=1000, producerEpoch=0, coordinatorEpoch=1)"
    );
    admin.abort_transaction(spec).await.unwrap();
    let marker = mock.last_write_txn_markers().expect("WriteTxnMarkers sent");
    assert_eq!(marker.producer_id, 1000);
    assert!(!marker.transaction_result);
    assert_eq!(
        mock.last_write_txn_markers_version(),
        Some(1),
        "Admin must prefer WriteTxnMarkers v1 when the broker advertises it"
    );
    assert_eq!(
        mock.last_write_txn_markers_node(),
        Some(2),
        "WriteTxnMarkers must land on the partition leader, not a follower"
    );

    mock.set_partition_leader("t", 0, 1);
    admin
        .abort_transaction(AbortTransactionSpec::new(("t", 0), 1000, 0, 1))
        .await
        .unwrap();
    assert_eq!(
        mock.write_txn_markers_not_leader(),
        1,
        "stale leader must return NOT_LEADER_OR_FOLLOWER (6) once"
    );
    assert_eq!(
        mock.last_write_txn_markers_node(),
        Some(1),
        "WriteTxnMarkers must follow Metadata after NOT_LEADER"
    );
    admin
        .abort_transaction_timeout(
            AbortTransactionSpec::new(("t", 0), 1000, 0, 1),
            Duration::from_secs(5),
        )
        .await
        .unwrap();
    assert_eq!(mock.last_write_txn_markers_node(), Some(1));
}

#[tokio::test]
async fn admin_list_and_describe_topics_on_bootstrap() {
    let mock = common::Mock::start().await;
    let mut admin = Admin::connect(mock.addr.clone()).await.unwrap();
    let listed = admin.list_topics().await.unwrap();
    assert!(listed.iter().any(|t| t.name == "t" && !t.is_internal));
    let t = listed.iter().find(|x| x.name() == "t").unwrap();
    assert_eq!(t.name(), "t");
    assert!(!t.is_internal());
    assert_eq!(t.topic_id().to_bytes(), t.topic_id);
    assert_eq!(
        format!("{t}"),
        format!(
            "(name={}, topicId={}, internal={})",
            t.name(),
            t.topic_id(),
            t.is_internal()
        )
    );
    assert_eq!(
        mock.last_metadata_topics(),
        Some(None),
        "list_topics must send Metadata with a null topic array"
    );
    let created_internal = admin
        .create_topics(&[NewTopic::new("lt-internal", 1, 1)], 10_000, false)
        .await
        .unwrap();
    assert_eq!(created_internal[0].error_code, 0);
    mock.set_topic_internal("lt-internal", true);
    assert_eq!(mock.topic_is_internal("lt-internal"), Some(true));
    let listed = admin.list_topics().await.unwrap();
    assert!(listed
        .iter()
        .any(|t| t.name == "lt-internal" && t.is_internal));
    let listed = admin.list_topics_with(false).await.unwrap();
    assert!(
        listed.iter().all(|t| !t.is_internal),
        "list_topics_with(false) drops IsInternal rows"
    );
    assert!(!listed.iter().any(|t| t.name == "lt-internal"));
    assert!(listed.iter().any(|t| t.name == "t"));
    assert_eq!(
        mock.last_metadata_topics(),
        Some(None),
        "list_topics_with still sends Metadata with a null topic array"
    );
    let listed = admin
        .list_topics_timeout(Duration::from_secs(5))
        .await
        .unwrap();
    assert!(listed
        .iter()
        .any(|t| t.name == "lt-internal" && t.is_internal));
    let listed = admin
        .list_topics_with_timeout(false, Duration::from_secs(5))
        .await
        .unwrap();
    assert!(!listed.iter().any(|t| t.name == "lt-internal"));
    let described_internal = admin.describe_topics(["lt-internal"]).await.unwrap();
    assert_eq!(described_internal.len(), 1);
    assert!(described_internal[0].is_internal);
    assert!(described_internal[0].is_internal());
    assert_eq!(described_internal[0].name(), "lt-internal");
    let described = admin.describe_topics(["t"]).await.unwrap();
    assert_eq!(described.len(), 1);
    assert_eq!(described[0].name(), "t");
    assert!(!described[0].is_internal());
    assert_eq!(described[0].topic_id().to_bytes(), described[0].topic_id);
    assert_eq!(described[0].partitions.len(), 1);
    assert_eq!(described[0].partitions().len(), 1);
    assert_eq!(described[0].error_code(), 0);
    assert_eq!(described[0].partitions[0].leader, 1);
    assert_eq!(
        described[0].authorized_operations, AUTHORIZED_OPERATIONS_OMITTED,
        "describe_topics must leave TopicAuthorizedOperations unset"
    );
    assert_eq!(
        described[0].authorized_operations(),
        AUTHORIZED_OPERATIONS_OMITTED
    );
    assert_eq!(
        mock.last_describe_topic_partitions(),
        Some((vec!["t".into()], 2000, None)),
        "describe_topics must send DescribeTopicPartitions for the named topics"
    );
    assert_eq!(
        mock.last_metadata_topics(),
        Some(None),
        "name-based describeTopics uses DescribeTopicPartitions, not Metadata"
    );
    let with_ops = admin.describe_topics_with(["t"], true).await.unwrap();
    assert_eq!(with_ops.len(), 1);
    assert_eq!(with_ops[0].authorized_operations, 4);
    assert_eq!(with_ops[0].authorized_operations(), 4);
    assert_eq!(
        mock.last_describe_topic_partitions(),
        Some((vec!["t".into()], 2000, None)),
        "describe_topics_with(true) still uses DescribeTopicPartitions"
    );
    let timed = admin
        .describe_topics_timeout(["t"], Duration::from_secs(5))
        .await
        .unwrap();
    assert_eq!(timed.len(), 1);
    assert_eq!(timed[0].name, "t");
    assert_eq!(
        mock.last_describe_topic_partitions(),
        Some((vec!["t".into()], 2000, None)),
        "describe_topics_timeout still uses DescribeTopicPartitions"
    );
    let named = admin
        .describe_topics_for(&TopicCollection::of_topic_names(["t"]))
        .await
        .unwrap();
    assert_eq!(named[0].name(), "t");
    assert_eq!(
        mock.last_describe_topic_partitions(),
        Some((vec!["t".into()], 2000, None)),
        "describeTopics(TopicCollection.ofTopicNames) uses DescribeTopicPartitions"
    );
    let named_ops = admin
        .describe_topics_for_with(&TopicCollection::of_topic_names(["t"]), true)
        .await
        .unwrap();
    assert_eq!(named_ops[0].authorized_operations, 4);
    let named_timed = admin
        .describe_topics_for_timeout(
            &TopicCollection::of_topic_names(["t"]),
            Duration::from_secs(5),
        )
        .await
        .unwrap();
    assert_eq!(named_timed[0].name(), "t");
    let timed_ops = admin
        .describe_topics_with_timeout(["t"], true, Duration::from_secs(5))
        .await
        .unwrap();
    assert_eq!(timed_ops[0].authorized_operations, 4);
    let limited = admin
        .describe_topics_with_partition_limit(["t"], false, 1)
        .await
        .unwrap();
    assert_eq!(limited.len(), 1);
    assert_eq!(
        mock.last_describe_topic_partitions(),
        Some((vec!["t".into()], 1, None)),
        "describe_topics_with_partition_limit sends ResponsePartitionLimit"
    );
    let timed_limit = admin
        .describe_topics_with_partition_limit_timeout(["t"], true, 7, Duration::from_secs(5))
        .await
        .unwrap();
    assert_eq!(timed_limit[0].authorized_operations, 4);
    assert_eq!(
        mock.last_describe_topic_partitions(),
        Some((vec!["t".into()], 7, None)),
        "describe_topics_with_partition_limit_timeout sends ResponsePartitionLimit"
    );
    let created = admin
        .create_topics(
            &[NewTopic::new("dtn-a", 1, 1), NewTopic::new("dtn-b", 1, 1)],
            10_000,
            false,
        )
        .await
        .unwrap();
    assert_eq!(created[0].error_code, 0);
    assert_eq!(created[1].error_code, 0);
    let two = admin.describe_topics(["dtn-a", "dtn-b"]).await.unwrap();
    assert_eq!(two.len(), 2);
    assert_eq!(two[0].name, "dtn-a");
    assert_eq!(two[1].name, "dtn-b");
    assert_eq!(two[0].error_code, 0);
    assert_eq!(two[1].error_code, 0);
    assert_eq!(
        mock.last_describe_topic_partitions(),
        Some((vec!["dtn-a".into(), "dtn-b".into()], 2000, None)),
        "describe_topics sends Topics of N"
    );
    let missing = admin.describe_topics(["no-such-topic"]).await.unwrap();
    assert_eq!(missing.len(), 1);
    assert_eq!(missing[0].error_code, error::UNKNOWN_TOPIC_OR_PARTITION);
    let calls = mock.metadata_calls();
    let dtp = mock.last_describe_topic_partitions();
    let empty = admin.describe_topics(Vec::<&str>::new()).await.unwrap();
    assert!(empty.is_empty());
    assert_eq!(
        mock.metadata_calls(),
        calls,
        "empty describe_topics is a no-op"
    );
    assert_eq!(
        mock.last_describe_topic_partitions(),
        dtp,
        "empty describe_topics does not send DescribeTopicPartitions"
    );
}

/// Name-based describe_topics falls back to Metadata when the broker
/// does not advertise DescribeTopicPartitions (api 75).
#[tokio::test]
async fn admin_describe_topics_falls_back_to_metadata_without_dtp() {
    let mock = common::Mock::start().await;
    mock.hide_api(DESCRIBE_TOPIC_PARTITIONS);
    assert!(mock.api_hidden(DESCRIBE_TOPIC_PARTITIONS));
    let mut admin = Admin::connect(mock.addr.clone()).await.unwrap();
    let dtp = mock.last_describe_topic_partitions();
    let described = admin.describe_topics(["t"]).await.unwrap();
    assert_eq!(described.len(), 1);
    assert_eq!(described[0].name, "t");
    assert_eq!(described[0].error_code, 0);
    assert_eq!(described[0].partitions.len(), 1);
    assert_eq!(
        described[0].authorized_operations,
        AUTHORIZED_OPERATIONS_OMITTED
    );
    assert_eq!(
        mock.last_describe_topic_partitions(),
        dtp,
        "describe_topics must not send DescribeTopicPartitions when hidden"
    );
    assert_eq!(
        mock.last_metadata_topics(),
        Some(Some(vec!["t".into()])),
        "Metadata fallback sends named Topics, not a null array"
    );
    assert_eq!(mock.last_metadata_allow_auto(), Some(false));
    let missing = admin.describe_topics(["no-such-topic"]).await.unwrap();
    assert_eq!(missing.len(), 1);
    assert_eq!(missing[0].error_code, error::UNKNOWN_TOPIC_OR_PARTITION);
    let with_ops = admin.describe_topics_with(["t"], true).await.unwrap();
    assert_eq!(with_ops.len(), 1);
    assert_eq!(with_ops[0].authorized_operations, 4);
    assert_eq!(with_ops[0].authorized_operations(), 4);
    assert_eq!(
        mock.last_metadata_include_topic_authorized(),
        Some(true),
        "Metadata fallback sends IncludeTopicAuthorizedOperations"
    );
    let timed = admin
        .describe_topics_timeout(["t"], Duration::from_secs(5))
        .await
        .unwrap();
    assert_eq!(timed.len(), 1);
    assert_eq!(timed[0].name, "t");
    assert_eq!(
        mock.last_describe_topic_partitions(),
        dtp,
        "describe_topics_timeout must not send DescribeTopicPartitions when hidden"
    );
    let limited = admin
        .describe_topics_with_partition_limit(["t"], false, 1)
        .await
        .unwrap();
    assert_eq!(limited.len(), 1);
    assert_eq!(limited[0].name, "t");
    assert_eq!(
        mock.last_describe_topic_partitions(),
        dtp,
        "partitionSizeLimitPerResponse is ignored on Metadata fallback"
    );
    let err = admin
        .describe_topic_partitions(&["t"], 2000, None)
        .await
        .unwrap_err();
    assert!(
        err.to_string().contains("unsupported"),
        "raw DescribeTopicPartitions is unsupported when hidden: {err}"
    );
    admin.close().await.unwrap();
}

/// Java `describeTopics(TopicCollection.ofTopicIds)` sends Metadata v12+
/// Topics of null Name + TopicId.
#[tokio::test]
async fn admin_describe_topics_by_id() {
    let mock = common::Mock::start().await;
    let mut admin = Admin::connect(mock.addr.clone()).await.unwrap();
    let created = admin
        .create_topics(
            &[NewTopic::new("dtid-a", 1, 1), NewTopic::new("dtid-b", 1, 1)],
            10_000,
            false,
        )
        .await
        .unwrap();
    assert_eq!(created[0].error_code, 0);
    assert_eq!(created[1].error_code, 0);
    assert_ne!(created[0].topic_id, [0u8; 16]);
    assert_ne!(created[1].topic_id, [0u8; 16]);
    let calls = mock.metadata_calls();
    let empty = admin.describe_topics_by_id(&[]).await.unwrap();
    assert!(empty.is_empty());
    assert_eq!(
        mock.metadata_calls(),
        calls,
        "empty describe_topics_by_id is a no-op"
    );
    let described = admin
        .describe_topics_by_id(&[created[0].topic_id, created[1].topic_id])
        .await
        .unwrap();
    assert_eq!(described.len(), 2);
    assert_eq!(described[0].error_code, 0);
    assert_eq!(described[1].error_code, 0);
    assert_eq!(described[0].name, "dtid-a");
    assert_eq!(described[1].name, "dtid-b");
    assert_eq!(described[0].topic_id, created[0].topic_id);
    assert_eq!(described[1].topic_id, created[1].topic_id);
    assert_eq!(described[0].partitions.len(), 1);
    assert_eq!(
        described[0].authorized_operations, AUTHORIZED_OPERATIONS_OMITTED,
        "describe_topics_by_id must leave IncludeTopicAuthorizedOperations unset"
    );
    assert_eq!(
        mock.last_metadata_topic_ids(),
        Some(2),
        "describe_topics_by_id sends Topics of null Name + TopicId"
    );
    assert_eq!(
        mock.last_metadata_allow_auto(),
        Some(false),
        "describeTopics sets AllowAutoTopicCreation false"
    );
    let via = admin
        .describe_topics_for(&TopicCollection::of_topic_ids([
            Uuid::from(created[0].topic_id),
            Uuid::from(created[1].topic_id),
        ]))
        .await
        .unwrap();
    assert_eq!(via.len(), 2);
    assert_eq!(via[0].topic_id, created[0].topic_id);
    assert_eq!(via[1].topic_id, created[1].topic_id);
    assert_eq!(
        mock.last_metadata_topic_ids(),
        Some(2),
        "describeTopics(TopicCollection.ofTopicIds) sends Topics of null Name + TopicId"
    );
    let via_ops = admin
        .describe_topics_for_with(
            &TopicCollection::of_topic_ids([Uuid::from(created[0].topic_id)]),
            true,
        )
        .await
        .unwrap();
    assert_eq!(via_ops[0].authorized_operations, 4);
    let via_timed = admin
        .describe_topics_for_timeout(
            &TopicCollection::of_topic_ids([Uuid::from(created[0].topic_id)]),
            Duration::from_secs(5),
        )
        .await
        .unwrap();
    assert_eq!(via_timed[0].name, "dtid-a");
    let empty_ids = admin
        .describe_topics_for(&TopicCollection::of_topic_ids(Vec::<Uuid>::new()))
        .await
        .unwrap();
    assert!(empty_ids.is_empty());
    let missing = admin.describe_topics_by_id(&[[0xff; 16]]).await.unwrap();
    assert_eq!(missing.len(), 1);
    assert_eq!(missing[0].error_code, error::UNKNOWN_TOPIC_ID);
    assert!(missing[0].name.is_empty());
    assert_eq!(missing[0].topic_id, [0xff; 16]);
    let with_ops = admin
        .describe_topics_by_id_with(&[created[0].topic_id], true)
        .await
        .unwrap();
    assert_eq!(with_ops.len(), 1);
    assert_eq!(with_ops[0].authorized_operations, 4);
    assert_eq!(
        mock.last_metadata_include_topic_authorized(),
        Some(true),
        "describe_topics_by_id_with(true) must send IncludeTopicAuthorizedOperations"
    );
    let timed = admin
        .describe_topics_by_id_timeout(&[created[0].topic_id], Duration::from_secs(5))
        .await
        .unwrap();
    assert_eq!(timed.len(), 1);
    assert_eq!(timed[0].name, "dtid-a");
    let timed_ops = admin
        .describe_topics_by_id_with_timeout(&[created[0].topic_id], true, Duration::from_secs(5))
        .await
        .unwrap();
    assert_eq!(timed_ops[0].authorized_operations, 4);
    admin.close().await.unwrap();

    let mock = common::Mock::start().await;
    mock.set_api_max(METADATA, 9);
    let mut admin = Admin::connect(mock.addr.clone()).await.unwrap();
    let err = admin.describe_topics_by_id(&[[1u8; 16]]).await.unwrap_err();
    assert!(
        err.to_string().contains("unsupported"),
        "Metadata below v10 cannot describe by TopicId: {err}"
    );
    admin.close().await.unwrap();
}

#[tokio::test]
async fn create_topics_follows_controller() {
    let mock = common::Mock::start_two_node().await;
    mock.set_controller(2);
    let mut admin = Admin::connect(mock.addr.clone()).await.unwrap();
    let created = admin
        .create_topics(&[NewTopic::new("ctrl2", 1, 1)], 10_000, false)
        .await
        .unwrap();
    assert_eq!(created[0].error_code, 0);
    assert_eq!(
        mock.last_create_topics_node(),
        Some(2),
        "CreateTopics must land on the controller, not bootstrap"
    );
    assert_eq!(
        mock.last_create_topics_version(),
        Some(7),
        "Admin must prefer CreateTopics v7 when the broker advertises it"
    );
    assert_ne!(
        created[0].topic_id, [0u8; 16],
        "CreateTopics v7 must return TopicId"
    );
    assert_ne!(created[0].topic_id(), Uuid::ZERO);
    assert_eq!(created[0].name(), "ctrl2");
    assert_eq!(created[0].error_code(), 0);
    assert_eq!(created[0].num_partitions, 1);
    assert_eq!(created[0].num_partitions(), 1);
    assert_eq!(created[0].replication_factor, 1);
    assert_eq!(created[0].replication_factor(), 1);

    mock.set_controller(1);
    let again = admin
        .create_topics(&[NewTopic::new("ctrl1", 1, 1)], 10_000, false)
        .await
        .unwrap();
    assert_eq!(again[0].error_code, 0);
    assert_eq!(
        mock.create_topics_not_controller(),
        1,
        "stale controller must return NOT_CONTROLLER (41) once"
    );
    assert_eq!(
        mock.last_create_topics_node(),
        Some(1),
        "CreateTopics must follow Metadata after NOT_CONTROLLER"
    );
    assert_eq!(
        mock.last_create_topics_replica_assignments(),
        Some(Vec::new()),
        "NewTopic::new sends an empty Assignments array"
    );
    let assigned = admin
        .create_topics(
            &[NewTopic::with_assignments(
                "ctrl-as",
                [(0, [1, 2]), (1, [2, 1])],
            )],
            10_000,
            false,
        )
        .await
        .unwrap();
    assert_eq!(assigned[0].error_code, 0);
    assert_eq!(assigned[0].num_partitions, 2);
    assert_eq!(
        mock.last_create_topics_replica_assignments(),
        Some(vec![(0, vec![1, 2]), (1, vec![2, 1])])
    );
    let defaulted = admin
        .create_topics(&[NewTopic::broker_defaults("ctrl-def")], 10_000, false)
        .await
        .unwrap();
    assert_eq!(defaulted[0].error_code, 0);
    assert_eq!(defaulted[0].num_partitions, 1);
    assert_eq!(defaulted[0].replication_factor, 1);
    assert_eq!(
        mock.last_create_topics_num_partitions(),
        Some(-1),
        "broker_defaults sends NumPartitions -1"
    );
    assert_eq!(
        mock.last_create_topics_replication_factor(),
        Some(-1),
        "broker_defaults sends ReplicationFactor -1"
    );
    assert_eq!(
        mock.last_create_topics_replica_assignments(),
        Some(Vec::new()),
        "broker_defaults sends an empty Assignments array"
    );
    let configured = admin
        .create_topics(
            &[NewTopic::new("ctrl-cfg", 1, 1).config("cleanup.policy", "compact")],
            10_000,
            false,
        )
        .await
        .unwrap();
    assert_eq!(configured[0].error_code(), 0);
    let cfg_entry = configured[0]
        .config()
        .get("cleanup.policy")
        .cloned()
        .expect("CreateTopics v5+ echoes requested configs");
    assert_eq!(cfg_entry.value(), Some("compact"));
    assert_eq!(cfg_entry.source(), ConfigSource::DynamicTopic);
    let first_cfg = configured[0]
        .configs()
        .first()
        .expect("CreateTopics v5+ Configs is not empty");
    assert_eq!(first_cfg.name(), "cleanup.policy");
    assert!(!first_cfg.is_read_only());
    assert!(!first_cfg.is_sensitive());
}

#[tokio::test]
async fn controller_metadata_omits_topics() {
    let mock = common::Mock::start().await;
    mock.set_topic_partitions("t", 2);
    mock.set_topic_partitions("u", 3);
    let mut admin = Admin::connect(mock.addr.clone()).await.unwrap();
    let before = mock.metadata_calls();
    let created = admin
        .create_topics(&[NewTopic::new("v", 1, 1)], 10_000, false)
        .await
        .unwrap();
    assert_eq!(created[0].error_code, 0);
    assert_eq!(mock.metadata_calls(), before + 1);
    assert_eq!(
        mock.last_metadata_topics(),
        Some(Some(Vec::new())),
        "finding the controller must not download the topic list"
    );
}

/// A NOT_CONTROLLER retry reloads the broker directory while the controller reconnects.
#[tokio::test]
async fn create_topics_redials_controller_while_refreshing_metadata() {
    let mock = common::Mock::start_two_node().await;
    mock.set_controller(2);
    let mut admin = Admin::new(
        AdminConfig::bootstrap([mock.addr.clone()])
            .retry_backoff(Duration::from_millis(1))
            .retry_backoff_max(Duration::from_millis(1)),
    )
    .await
    .unwrap();
    let warm = admin
        .create_topics(&[NewTopic::new("warm", 1, 1)], 10_000, false)
        .await
        .unwrap();
    assert_eq!(warm[0].error_code, 0);
    mock.fail_create_topics_once(error::NOT_CONTROLLER);
    let delay = Duration::from_millis(250);
    mock.set_metadata_delay(delay);
    mock.set_api_versions_delay(delay);
    let started = Instant::now();
    let created = admin
        .create_topics(&[NewTopic::new("again", 1, 1)], 10_000, false)
        .await
        .unwrap();
    let elapsed = started.elapsed();
    assert_eq!(created[0].error_code, 0);
    assert_eq!(mock.last_create_topics_node(), Some(2));
    assert!(
        elapsed < Duration::from_millis(450),
        "create topics refreshed metadata before redialing the controller: {elapsed:?}"
    );
}

#[tokio::test]
async fn create_topics_negotiates_below_v7_when_broker_caps() {
    let mock = common::Mock::start().await;
    mock.set_api_max(CREATE_TOPICS, 5);
    let mut admin = Admin::connect(mock.addr.clone()).await.unwrap();
    let created = admin
        .create_topics(&[NewTopic::new("ct5", 1, 1)], 10_000, false)
        .await
        .unwrap();
    assert_eq!(created[0].error_code, 0);
    assert_eq!(
        mock.last_create_topics_version(),
        Some(5),
        "client must speak CreateTopics v5 when the broker max is 5"
    );
    assert_eq!(
        created[0].topic_id, [0u8; 16],
        "CreateTopics v5 has no TopicId"
    );
    assert_eq!(created[0].num_partitions, 1);

    let mock = common::Mock::start().await;
    mock.set_api_max(CREATE_TOPICS, 4);
    let mut admin = Admin::connect(mock.addr.clone()).await.unwrap();
    let created = admin
        .create_topics(&[NewTopic::new("ct4", 1, 1)], 10_000, false)
        .await
        .unwrap();
    assert_eq!(created[0].error_code, 0);
    assert_eq!(
        mock.last_create_topics_version(),
        Some(4),
        "client must speak CreateTopics v4 when the broker max is 4"
    );
    assert_eq!(
        created[0].num_partitions, -1,
        "CreateTopics v4 omits NumPartitions"
    );
}

#[tokio::test]
async fn delete_topics_follows_controller() {
    let mock = common::Mock::start_two_node().await;
    mock.set_controller(2);
    let mut admin = Admin::connect(mock.addr.clone()).await.unwrap();
    let created = admin
        .create_topics(
            &[NewTopic::new("del2", 1, 1), NewTopic::new("del1", 1, 1)],
            10_000,
            false,
        )
        .await
        .unwrap();
    assert_eq!(created[0].error_code, 0);
    assert_eq!(created[1].error_code, 0);

    let deleted = admin.delete_topics(&["del2"], 10_000).await.unwrap();
    assert_eq!(deleted[0].error_code, 0);
    assert_eq!(
        mock.last_delete_topics_version(),
        Some(6),
        "Admin must prefer DeleteTopics v6 when the broker advertises it"
    );
    assert_ne!(
        deleted[0].topic_id, [0u8; 16],
        "DeleteTopics v6 must return TopicId"
    );
    assert_eq!(
        mock.last_delete_topics_ids(),
        Some(0),
        "name-based deleteTopics sends TopicId zero, not ofTopicIds"
    );
    assert_eq!(
        mock.last_delete_topics_node(),
        Some(2),
        "DeleteTopics must land on the controller, not bootstrap"
    );

    mock.set_controller(1);
    let again = admin.delete_topics(&["del1"], 10_000).await.unwrap();
    assert_eq!(again[0].error_code, 0);
    assert_eq!(
        mock.delete_topics_not_controller(),
        1,
        "stale controller must return NOT_CONTROLLER (41) once"
    );
    assert_eq!(
        mock.last_delete_topics_node(),
        Some(1),
        "DeleteTopics must follow Metadata after NOT_CONTROLLER"
    );
}

#[tokio::test]
async fn delete_topics_negotiates_below_v6_when_broker_caps() {
    let mock = common::Mock::start().await;
    mock.set_api_max(DELETE_TOPICS, 5);
    let mut admin = Admin::connect(mock.addr.clone()).await.unwrap();
    let created = admin
        .create_topics(&[NewTopic::new("dt5", 1, 1)], 10_000, false)
        .await
        .unwrap();
    assert_eq!(created[0].error_code, 0);
    let deleted = admin.delete_topics(&["dt5"], 10_000).await.unwrap();
    assert_eq!(deleted[0].error_code, 0);
    assert_eq!(
        mock.last_delete_topics_version(),
        Some(5),
        "client must speak DeleteTopics v5 when the broker max is 5"
    );
    assert_eq!(
        deleted[0].topic_id, [0u8; 16],
        "DeleteTopics v5 has no TopicId"
    );
    let err = admin
        .delete_topics_by_id(&[[1u8; 16]], 10_000)
        .await
        .unwrap_err();
    assert!(
        err.to_string().contains("unsupported"),
        "DeleteTopics below v6 cannot delete by TopicId: {err}"
    );

    let mock = common::Mock::start().await;
    mock.set_api_max(DELETE_TOPICS, 4);
    let mut admin = Admin::connect(mock.addr.clone()).await.unwrap();
    let created = admin
        .create_topics(&[NewTopic::new("dt4", 1, 1)], 10_000, false)
        .await
        .unwrap();
    assert_eq!(created[0].error_code, 0);
    let deleted = admin.delete_topics(&["dt4"], 10_000).await.unwrap();
    assert_eq!(deleted[0].error_code, 0);
    assert_eq!(
        mock.last_delete_topics_version(),
        Some(4),
        "client must speak DeleteTopics v4 when the broker max is 4"
    );

    let mock = common::Mock::start().await;
    mock.set_api_max(DELETE_TOPICS, 3);
    let mut admin = Admin::connect(mock.addr.clone()).await.unwrap();
    let created = admin
        .create_topics(&[NewTopic::new("dt3", 1, 1)], 10_000, false)
        .await
        .unwrap();
    assert_eq!(created[0].error_code, 0);
    let deleted = admin.delete_topics(&["dt3"], 10_000).await.unwrap();
    assert_eq!(deleted[0].error_code, 0);
    assert_eq!(
        mock.last_delete_topics_version(),
        Some(3),
        "client must speak DeleteTopics v3 when the broker max is 3"
    );
}

#[tokio::test]
async fn describe_configs_negotiates_below_v4_when_broker_caps() {
    let mock = common::Mock::start().await;
    mock.set_api_max(DESCRIBE_CONFIGS, 3);
    let mut admin = Admin::connect(mock.addr.clone()).await.unwrap();
    let created = admin
        .create_topics(&[NewTopic::new("dc3", 1, 1)], 10_000, false)
        .await
        .unwrap();
    assert_eq!(created[0].error_code, 0);
    let described = admin
        .describe_configs_with_documentation(&[ConfigResource::topic("dc3")], false, true)
        .await
        .unwrap();
    assert_eq!(described[0].error_code, 0);
    assert_eq!(
        mock.last_describe_configs_version(),
        Some(3),
        "client must speak DescribeConfigs v3 when the broker max is 3"
    );
    assert_eq!(
        mock.last_describe_configs_documentation(),
        Some(true),
        "v3 must send IncludeDocumentation"
    );
    assert_eq!(
        described[0].entries[0].config_type,
        partitionline::CONFIG_TYPE_STRING
    );
    assert!(
        described[0].entries[0].documentation.is_some(),
        "DescribeConfigs v3 with documentation must fill Documentation"
    );
    let timed = admin
        .describe_configs_with_documentation_timeout(
            &[ConfigResource::topic("dc3")],
            false,
            true,
            Duration::from_secs(5),
        )
        .await
        .unwrap();
    assert_eq!(timed[0].error_code, 0);

    let mock = common::Mock::start().await;
    mock.set_api_max(DESCRIBE_CONFIGS, 1);
    let mut admin = Admin::connect(mock.addr.clone()).await.unwrap();
    let created = admin
        .create_topics(&[NewTopic::new("dc1", 1, 1)], 10_000, false)
        .await
        .unwrap();
    assert_eq!(created[0].error_code, 0);
    let described = admin
        .describe_configs_with_documentation(&[ConfigResource::topic("dc1")], false, true)
        .await
        .unwrap();
    assert_eq!(described[0].error_code, 0);
    assert_eq!(
        mock.last_describe_configs_version(),
        Some(1),
        "client must speak DescribeConfigs v1 when the broker max is 1"
    );
    assert_eq!(
        mock.last_describe_configs_documentation(),
        Some(false),
        "v1 omits IncludeDocumentation even when the caller asked for it"
    );
    assert_eq!(
        described[0].entries[0].config_type,
        partitionline::CONFIG_TYPE_UNKNOWN
    );
    assert_eq!(described[0].entries[0].documentation, None);
}

#[tokio::test]
async fn create_partitions_follows_controller() {
    let mock = common::Mock::start_two_node().await;
    mock.set_controller(2);
    let mut admin = Admin::connect(mock.addr.clone()).await.unwrap();
    let created = admin
        .create_topics(
            &[NewTopic::new("parts2", 1, 1), NewTopic::new("parts1", 1, 1)],
            10_000,
            false,
        )
        .await
        .unwrap();
    assert_eq!(created[0].error_code, 0);
    assert_eq!(created[1].error_code, 0);

    let parts = admin
        .create_partitions(&[NewPartitions::increase_to("parts2", 3)], 10_000, false)
        .await
        .unwrap();
    assert_eq!(parts[0].error_code, 0);
    assert_eq!(
        mock.last_create_partitions_version(),
        Some(3),
        "Admin must prefer CreatePartitions v3 when the broker advertises it"
    );
    assert_eq!(
        mock.last_create_partitions_node(),
        Some(2),
        "CreatePartitions must land on the controller, not bootstrap"
    );
    assert_eq!(
        mock.last_create_partitions_null_assignments(),
        Some(true),
        "increaseTo(int) sends a null Assignments array"
    );

    mock.set_controller(1);
    let again = admin
        .create_partitions(&[NewPartitions::increase_to("parts1", 2)], 10_000, false)
        .await
        .unwrap();
    assert_eq!(again[0].error_code, 0);
    assert_eq!(
        mock.create_partitions_not_controller(),
        1,
        "stale controller must return NOT_CONTROLLER (41) once"
    );
    assert_eq!(
        mock.last_create_partitions_node(),
        Some(1),
        "CreatePartitions must follow Metadata after NOT_CONTROLLER"
    );
    let assigned = admin
        .create_partitions(
            &[NewPartitions::increase_to("parts2", 4).with_assignments([[1, 2]])],
            10_000,
            false,
        )
        .await
        .unwrap();
    assert_eq!(assigned[0].error_code, 0);
    assert_eq!(
        mock.last_create_partitions_null_assignments(),
        Some(false),
        "increaseTo(int, List) sends Assignments"
    );
    assert_eq!(
        mock.last_create_partitions_replica_assignments(),
        Some(vec![vec![1, 2]])
    );
}

#[tokio::test]
async fn create_partitions_negotiates_below_v3_when_broker_caps() {
    let mock = common::Mock::start().await;
    mock.set_api_max(CREATE_PARTITIONS, 2);
    let mut admin = Admin::connect(mock.addr.clone()).await.unwrap();
    let created = admin
        .create_topics(&[NewTopic::new("cp2", 1, 1)], 10_000, false)
        .await
        .unwrap();
    assert_eq!(created[0].error_code, 0);
    let parts = admin
        .create_partitions(&[NewPartitions::increase_to("cp2", 3)], 10_000, false)
        .await
        .unwrap();
    assert_eq!(parts[0].error_code, 0);
    assert_eq!(
        mock.last_create_partitions_version(),
        Some(2),
        "client must speak CreatePartitions v2 when the broker max is 2"
    );

    let mock = common::Mock::start().await;
    mock.set_api_max(CREATE_PARTITIONS, 1);
    let mut admin = Admin::connect(mock.addr.clone()).await.unwrap();
    let created = admin
        .create_topics(&[NewTopic::new("cp1", 1, 1)], 10_000, false)
        .await
        .unwrap();
    assert_eq!(created[0].error_code, 0);
    let parts = admin
        .create_partitions(&[NewPartitions::increase_to("cp1", 2)], 10_000, false)
        .await
        .unwrap();
    assert_eq!(parts[0].error_code, 0);
    assert_eq!(
        mock.last_create_partitions_version(),
        Some(1),
        "client must speak CreatePartitions v1 when the broker max is 1"
    );
}

#[tokio::test]
async fn admin_create_delete_topics_partitions_timeout() {
    let mock = common::Mock::start().await;
    let mut admin = Admin::connect(mock.addr.clone()).await.unwrap();
    let created = admin
        .create_topics(&[NewTopic::new("cto", 1, 1)], 10_000, false)
        .await
        .unwrap();
    assert_eq!(created[0].error_code, 0);
    assert_eq!(mock.last_create_topics_timeout(), Some(10_000));
    let created = admin
        .create_topics_timeout(
            &[NewTopic::new("cto-d", 1, 1)],
            Duration::from_millis(1_500),
            false,
        )
        .await
        .unwrap();
    assert_eq!(created[0].error_code, 0);
    assert_eq!(mock.last_create_topics_timeout(), Some(1_500));

    let parts = admin
        .create_partitions(&[NewPartitions::increase_to("cto", 2)], 10_000, false)
        .await
        .unwrap();
    assert_eq!(parts[0].error_code, 0);
    assert_eq!(mock.last_create_partitions_timeout(), Some(10_000));
    let parts = admin
        .create_partitions_timeout(
            &[NewPartitions::increase_to("cto", 3)],
            Duration::from_millis(2_500),
            false,
        )
        .await
        .unwrap();
    assert_eq!(parts[0].error_code, 0);
    assert_eq!(mock.last_create_partitions_timeout(), Some(2_500));

    let deleted = admin.delete_topics(&["cto-d"], 10_000).await.unwrap();
    assert_eq!(deleted[0].error_code, 0);
    assert_eq!(mock.last_delete_topics_timeout(), Some(10_000));
    let deleted = admin
        .delete_topics_timeout(&["cto"], Duration::from_millis(1_500))
        .await
        .unwrap();
    assert_eq!(deleted[0].error_code, 0);
    assert_eq!(mock.last_delete_topics_timeout(), Some(1_500));

    mock.create_topics_quota_once("cto-q");
    let created = admin
        .create_topics(&[NewTopic::new("cto-q", 1, 1)], 10_000, false)
        .await
        .unwrap();
    assert_eq!(created[0].error_code, 0);
    assert_eq!(
        mock.create_topics_quota_hits(),
        1,
        "create_topics retries THROTTLING_QUOTA_EXCEEDED by default"
    );

    mock.create_topics_quota_once("cto-qn");
    let created = admin
        .create_topics_with_quota_retry(&[NewTopic::new("cto-qn", 1, 1)], 10_000, false, false)
        .await
        .unwrap();
    assert_eq!(created[0].error_code, error::THROTTLING_QUOTA_EXCEEDED);
    assert_eq!(mock.create_topics_quota_hits(), 2);
    let listed = admin.list_topics().await.unwrap();
    assert!(
        !listed.iter().any(|t| t.name == "cto-qn"),
        "quota retry disabled must not create the topic"
    );

    mock.create_topics_quota_once("cto-mix-q");
    let mix_ok = NewTopic::new("cto-mix-ok", 1, 1);
    let mix_q = NewTopic::new("cto-mix-q", 1, 1);
    let created = admin
        .create_topics_timeout_with_quota_retry(
            &[mix_ok, mix_q],
            Duration::from_secs(10),
            false,
            true,
        )
        .await
        .unwrap();
    assert_eq!(created[0].error_code, 0);
    assert_eq!(created[1].error_code, 0);
    assert_eq!(created[0].name, "cto-mix-ok");
    assert_eq!(created[1].name, "cto-mix-q");
    assert_eq!(
        mock.last_create_topics_names(),
        Some(vec!["cto-mix-q".to_string()]),
        "quota retry resends only THROTTLING_QUOTA_EXCEEDED topics"
    );
    assert_eq!(mock.create_topics_quota_hits(), 3);

    let created = admin
        .create_topics(&[NewTopic::new("dto-q", 1, 1)], 10_000, false)
        .await
        .unwrap();
    assert_eq!(created[0].error_code, 0);
    mock.delete_topics_quota_once("dto-q");
    let deleted = admin.delete_topics(&["dto-q"], 10_000).await.unwrap();
    assert_eq!(deleted[0].error_code, 0);
    assert_eq!(
        mock.delete_topics_quota_hits(),
        1,
        "delete_topics retries THROTTLING_QUOTA_EXCEEDED by default"
    );

    let created = admin
        .create_topics(&[NewTopic::new("dto-qn", 1, 1)], 10_000, false)
        .await
        .unwrap();
    assert_eq!(created[0].error_code, 0);
    mock.delete_topics_quota_once("dto-qn");
    let deleted = admin
        .delete_topics_with_quota_retry(&["dto-qn"], 10_000, false)
        .await
        .unwrap();
    assert_eq!(deleted[0].error_code, error::THROTTLING_QUOTA_EXCEEDED);
    assert_eq!(mock.delete_topics_quota_hits(), 2);
    let listed = admin.list_topics().await.unwrap();
    assert!(
        listed.iter().any(|t| t.name == "dto-qn"),
        "quota retry disabled must not delete the topic"
    );

    let created = admin
        .create_topics(
            &[
                NewTopic::new("dto-mix-ok", 1, 1),
                NewTopic::new("dto-mix-q", 1, 1),
            ],
            10_000,
            false,
        )
        .await
        .unwrap();
    assert_eq!(created[0].error_code, 0);
    assert_eq!(created[1].error_code, 0);
    mock.delete_topics_quota_once("dto-mix-q");
    let deleted = admin
        .delete_topics_timeout_with_quota_retry(
            &["dto-mix-ok", "dto-mix-q"],
            Duration::from_secs(10),
            true,
        )
        .await
        .unwrap();
    assert_eq!(deleted[0].error_code, 0);
    assert_eq!(deleted[1].error_code, 0);
    assert_eq!(deleted[0].name, "dto-mix-ok");
    assert_eq!(deleted[1].name, "dto-mix-q");
    assert_eq!(
        mock.last_delete_topics_names(),
        Some(vec!["dto-mix-q".to_string()]),
        "quota retry resends only THROTTLING_QUOTA_EXCEEDED topics"
    );
    assert_eq!(mock.delete_topics_quota_hits(), 3);

    let created = admin
        .create_topics(&[NewTopic::new("cpo-q", 1, 1)], 10_000, false)
        .await
        .unwrap();
    assert_eq!(created[0].error_code, 0);
    mock.create_partitions_quota_once("cpo-q");
    let parts = admin
        .create_partitions(&[NewPartitions::increase_to("cpo-q", 2)], 10_000, false)
        .await
        .unwrap();
    assert_eq!(parts[0].error_code, 0);
    assert_eq!(
        mock.create_partitions_quota_hits(),
        1,
        "create_partitions retries THROTTLING_QUOTA_EXCEEDED by default"
    );

    let created = admin
        .create_topics(&[NewTopic::new("cpo-qn", 1, 1)], 10_000, false)
        .await
        .unwrap();
    assert_eq!(created[0].error_code, 0);
    mock.create_partitions_quota_once("cpo-qn");
    let parts = admin
        .create_partitions_with_quota_retry(
            &[NewPartitions::increase_to("cpo-qn", 2)],
            10_000,
            false,
            false,
        )
        .await
        .unwrap();
    assert_eq!(parts[0].error_code, error::THROTTLING_QUOTA_EXCEEDED);
    assert_eq!(mock.create_partitions_quota_hits(), 2);
    let described = admin.describe_topics(&["cpo-qn"]).await.unwrap();
    assert_eq!(
        described[0].partitions.len(),
        1,
        "quota retry disabled must not create partitions"
    );

    let created = admin
        .create_topics(
            &[
                NewTopic::new("cpo-mix-ok", 1, 1),
                NewTopic::new("cpo-mix-q", 1, 1),
            ],
            10_000,
            false,
        )
        .await
        .unwrap();
    assert_eq!(created[0].error_code, 0);
    assert_eq!(created[1].error_code, 0);
    mock.create_partitions_quota_once("cpo-mix-q");
    let mix_ok = NewPartitions::increase_to("cpo-mix-ok", 2);
    let mix_q = NewPartitions::increase_to("cpo-mix-q", 2);
    let parts = admin
        .create_partitions_timeout_with_quota_retry(
            &[mix_ok, mix_q],
            Duration::from_secs(10),
            false,
            true,
        )
        .await
        .unwrap();
    assert_eq!(parts[0].error_code, 0);
    assert_eq!(parts[1].error_code, 0);
    assert_eq!(parts[0].name, "cpo-mix-ok");
    assert_eq!(parts[1].name, "cpo-mix-q");
    assert_eq!(
        mock.last_create_partitions_names(),
        Some(vec!["cpo-mix-q".to_string()]),
        "quota retry resends only THROTTLING_QUOTA_EXCEEDED topics"
    );
    assert_eq!(mock.create_partitions_quota_hits(), 3);
    admin.close().await.unwrap();
}

/// Java `deleteTopics(TopicCollection.ofTopicIds)` sends DeleteTopics v6
/// Topics of null Name + TopicId.
#[tokio::test]
async fn admin_delete_topics_by_id() {
    let mock = common::Mock::start().await;
    let mut admin = Admin::connect(mock.addr.clone()).await.unwrap();
    let created = admin
        .create_topics(
            &[NewTopic::new("dti-a", 1, 1), NewTopic::new("dti-b", 1, 1)],
            10_000,
            false,
        )
        .await
        .unwrap();
    assert_eq!(created[0].error_code, 0);
    assert_eq!(created[1].error_code, 0);
    assert_ne!(created[0].topic_id, [0u8; 16]);
    assert_ne!(created[1].topic_id, [0u8; 16]);
    let empty = admin.delete_topics_by_id(&[], 10_000).await.unwrap();
    assert!(empty.is_empty());
    assert_eq!(
        mock.last_delete_topics_ids(),
        None,
        "empty delete_topics_by_id is a no-op"
    );
    let deleted = admin
        .delete_topics_by_id(&[created[0].topic_id, created[1].topic_id], 10_000)
        .await
        .unwrap();
    assert_eq!(deleted.len(), 2);
    assert_eq!(deleted[0].error_code, 0);
    assert_eq!(deleted[1].error_code, 0);
    assert_eq!(deleted[0].topic_id, created[0].topic_id);
    assert_eq!(deleted[1].topic_id, created[1].topic_id);
    assert_eq!(deleted[0].name, "dti-a");
    assert_eq!(deleted[1].name, "dti-b");
    assert_eq!(
        mock.last_delete_topics_ids(),
        Some(2),
        "delete_topics_by_id sends Topics of null Name + TopicId"
    );
    assert_eq!(mock.last_delete_topics_version(), Some(6));
    let listed = admin.list_topics().await.unwrap();
    assert!(
        !listed
            .iter()
            .any(|t| t.name == "dti-a" || t.name == "dti-b"),
        "TopicId deletes must remove the topics"
    );
    let created_col = admin
        .create_topics(&[NewTopic::new("dti-col", 1, 1)], 10_000, false)
        .await
        .unwrap();
    assert_eq!(created_col[0].error_code, 0);
    let deleted_col = admin
        .delete_topics_for(
            &TopicCollection::of_topic_ids([Uuid::from(created_col[0].topic_id)]),
            10_000,
        )
        .await
        .unwrap();
    assert_eq!(deleted_col[0].error_code, 0);
    assert_eq!(
        mock.last_delete_topics_ids(),
        Some(1),
        "deleteTopics(TopicCollection.ofTopicIds) sends Topics of null Name + TopicId"
    );
    let created_name = admin
        .create_topics(&[NewTopic::new("dti-col-n", 1, 1)], 10_000, false)
        .await
        .unwrap();
    assert_eq!(created_name[0].error_code, 0);
    let deleted_name = admin
        .delete_topics_for(&TopicCollection::of_topic_names(["dti-col-n"]), 10_000)
        .await
        .unwrap();
    assert_eq!(deleted_name[0].error_code, 0);
    assert_eq!(deleted_name[0].name, "dti-col-n");
    let created_to = admin
        .create_topics(&[NewTopic::new("dti-col-t", 1, 1)], 10_000, false)
        .await
        .unwrap();
    assert_eq!(created_to[0].error_code, 0);
    let timed_col = admin
        .delete_topics_for_timeout(
            &TopicCollection::of_topic_ids([Uuid::from(created_to[0].topic_id)]),
            Duration::from_millis(1_500),
        )
        .await
        .unwrap();
    assert_eq!(timed_col[0].error_code, 0);
    assert_eq!(mock.last_delete_topics_timeout(), Some(1_500));
    let missing = admin
        .delete_topics_by_id(&[[0xff; 16]], 10_000)
        .await
        .unwrap();
    assert_eq!(missing[0].error_code, error::UNKNOWN_TOPIC_ID);
    assert_eq!(missing[0].topic_id, [0xff; 16]);
    let created = admin
        .create_topics(&[NewTopic::new("dti-c", 1, 1)], 10_000, false)
        .await
        .unwrap();
    assert_eq!(created[0].error_code, 0);
    let timed = admin
        .delete_topics_by_id_timeout(&[created[0].topic_id], Duration::from_millis(1_500))
        .await
        .unwrap();
    assert_eq!(timed[0].error_code, 0);
    assert_eq!(mock.last_delete_topics_timeout(), Some(1_500));

    let created = admin
        .create_topics(&[NewTopic::new("dti-q", 1, 1)], 10_000, false)
        .await
        .unwrap();
    assert_eq!(created[0].error_code, 0);
    let dti_q = created[0].topic_id;
    mock.delete_topics_quota_once("dti-q");
    let deleted = admin.delete_topics_by_id(&[dti_q], 10_000).await.unwrap();
    assert_eq!(deleted[0].error_code, 0);
    assert_eq!(deleted[0].topic_id, dti_q);
    assert_eq!(
        mock.delete_topics_quota_hits(),
        1,
        "delete_topics_by_id retries THROTTLING_QUOTA_EXCEEDED by default"
    );

    let created = admin
        .create_topics(&[NewTopic::new("dti-qn", 1, 1)], 10_000, false)
        .await
        .unwrap();
    assert_eq!(created[0].error_code, 0);
    let dti_qn = created[0].topic_id;
    mock.delete_topics_quota_once("dti-qn");
    let deleted = admin
        .delete_topics_by_id_with_quota_retry(&[dti_qn], 10_000, false)
        .await
        .unwrap();
    assert_eq!(deleted[0].error_code, error::THROTTLING_QUOTA_EXCEEDED);
    assert_eq!(deleted[0].topic_id, dti_qn);
    assert_eq!(mock.delete_topics_quota_hits(), 2);
    let listed = admin.list_topics().await.unwrap();
    assert!(
        listed.iter().any(|t| t.name == "dti-qn"),
        "quota retry disabled must not delete the topic"
    );

    let created = admin
        .create_topics(
            &[
                NewTopic::new("dti-mix-ok", 1, 1),
                NewTopic::new("dti-mix-q", 1, 1),
            ],
            10_000,
            false,
        )
        .await
        .unwrap();
    assert_eq!(created[0].error_code, 0);
    assert_eq!(created[1].error_code, 0);
    let dti_mix_ok = created[0].topic_id;
    let dti_mix_q = created[1].topic_id;
    mock.delete_topics_quota_once("dti-mix-q");
    let deleted = admin
        .delete_topics_by_id_timeout_with_quota_retry(
            &[dti_mix_ok, dti_mix_q],
            Duration::from_secs(10),
            true,
        )
        .await
        .unwrap();
    assert_eq!(deleted[0].error_code, 0);
    assert_eq!(deleted[1].error_code, 0);
    assert_eq!(deleted[0].topic_id, dti_mix_ok);
    assert_eq!(deleted[1].topic_id, dti_mix_q);
    assert_eq!(
        mock.last_delete_topics_ids(),
        Some(1),
        "quota retry resends only THROTTLING_QUOTA_EXCEEDED topic ids"
    );
    assert_eq!(mock.delete_topics_quota_hits(), 3);
    admin.close().await.unwrap();
}

#[tokio::test]
async fn incremental_alter_configs_follows_controller() {
    let mock = common::Mock::start_two_node().await;
    mock.set_controller(2);
    let mut admin = Admin::connect(mock.addr.clone()).await.unwrap();
    let created = admin
        .create_topics(
            &[NewTopic::new("iac2", 1, 1), NewTopic::new("iac1", 1, 1)],
            10_000,
            false,
        )
        .await
        .unwrap();
    assert_eq!(created[0].error_code, 0);
    assert_eq!(created[1].error_code, 0);

    let err = admin
        .incremental_alter_configs(
            &ConfigResource::topic("iac2"),
            &[AlterConfig::set("retention.ms", "1000")],
            false,
        )
        .await
        .unwrap();
    assert_eq!(err, 0);
    assert_eq!(
        mock.last_incremental_alter_configs_version(),
        Some(1),
        "Admin must prefer IncrementalAlterConfigs v1 when the broker advertises it"
    );
    assert_eq!(
        mock.last_incremental_alter_configs_node(),
        Some(2),
        "IncrementalAlterConfigs must land on the controller, not bootstrap"
    );

    mock.set_controller(1);
    let again = admin
        .incremental_alter_configs(
            &ConfigResource::topic("iac1"),
            &[AlterConfig::set("retention.ms", "2000")],
            false,
        )
        .await
        .unwrap();
    assert_eq!(again, 0);
    assert_eq!(
        mock.incremental_alter_configs_not_controller(),
        1,
        "stale controller must return NOT_CONTROLLER (41) once"
    );
    assert_eq!(
        mock.last_incremental_alter_configs_node(),
        Some(1),
        "IncrementalAlterConfigs must follow Metadata after NOT_CONTROLLER"
    );
    admin.close().await.unwrap();
    mock.hide_api(INCREMENTAL_ALTER_CONFIGS);
    let mut admin = Admin::connect(mock.addr.clone()).await.unwrap();
    let err = admin
        .incremental_alter_configs(
            &ConfigResource::topic("iac2"),
            &[AlterConfig::set("retention.ms", "1000")],
            false,
        )
        .await
        .unwrap_err();
    assert!(
        err.to_string().contains("unsupported"),
        "IncrementalAlterConfigs is optional at connect: {err}"
    );
    let classic = admin
        .describe_classic_groups(&["g-classic"], false)
        .await
        .unwrap();
    assert_eq!(classic[0].group_id, "g-classic");
    admin.close().await.unwrap();
}

#[tokio::test]
async fn incremental_alter_configs_negotiates_v0_when_broker_caps() {
    let mock = common::Mock::start().await;
    mock.set_api_max(INCREMENTAL_ALTER_CONFIGS, 0);
    let mut admin = Admin::connect(mock.addr.clone()).await.unwrap();
    let created = admin
        .create_topics(&[NewTopic::new("iac0", 1, 1)], 10_000, false)
        .await
        .unwrap();
    assert_eq!(created[0].error_code, 0);
    let err = admin
        .incremental_alter_configs(
            &ConfigResource::topic("iac0"),
            &[AlterConfig::set("retention.ms", "1000")],
            false,
        )
        .await
        .unwrap();
    assert_eq!(err, 0);
    assert_eq!(
        mock.last_incremental_alter_configs_version(),
        Some(0),
        "client must speak IncrementalAlterConfigs v0 when the broker max is 0"
    );
}

#[tokio::test]
async fn admin_incremental_alter_configs_for() {
    let mock = common::Mock::start().await;
    let mut admin = Admin::connect(mock.addr.clone()).await.unwrap();
    let created = admin
        .create_topics(
            &[NewTopic::new("iac-a", 1, 1), NewTopic::new("iac-b", 1, 1)],
            10_000,
            false,
        )
        .await
        .unwrap();
    assert_eq!(created[0].error_code, 0);
    assert_eq!(created[1].error_code, 0);

    let empty = admin
        .incremental_alter_configs_for(&[], false)
        .await
        .unwrap();
    assert!(empty.is_empty());

    let results = admin
        .incremental_alter_configs_for(
            &[
                ConfigResourceUpdate::new(
                    ConfigResource::topic("iac-a"),
                    [AlterConfig::set("retention.ms", "1000")],
                ),
                ConfigResourceUpdate::new(
                    ConfigResource::topic("iac-b"),
                    [AlterConfig::set("retention.ms", "2000")],
                ),
            ],
            false,
        )
        .await
        .unwrap();
    assert_eq!(results.len(), 2);
    assert_eq!(results[0].error_code, 0);
    assert_eq!(results[0].name, "iac-a");
    assert_eq!(results[1].error_code, 0);
    assert_eq!(results[1].name, "iac-b");
    assert_eq!(
        mock.last_incremental_alter_configs_n(),
        Some(2),
        "incrementalAlterConfigs(Map) must send Resources of 2 in one RPC"
    );
    let timed = admin
        .incremental_alter_configs_for_timeout(
            &[ConfigResourceUpdate::new(
                ConfigResource::topic("iac-a"),
                [AlterConfig::set("retention.ms", "1000")],
            )],
            Duration::from_secs(5),
            false,
        )
        .await
        .unwrap();
    assert_eq!(timed[0].error_code, 0);

    let described = admin
        .describe_configs(
            &[
                ConfigResource::topic("iac-a").keys(["retention.ms"]),
                ConfigResource::topic("iac-b").keys(["retention.ms"]),
            ],
            false,
        )
        .await
        .unwrap();
    assert_eq!(
        described[0]
            .entries
            .iter()
            .find(|e| e.name == "retention.ms")
            .and_then(|e| e.value.as_deref()),
        Some("1000")
    );
    assert_eq!(
        described[1]
            .entries
            .iter()
            .find(|e| e.name == "retention.ms")
            .and_then(|e| e.value.as_deref()),
        Some("2000")
    );

    let from_entry = AlterConfig::from_entry(
        &ConfigEntry::new("retention.ms", Some("5000".into())),
        AlterConfigOpType::Set,
    );
    assert_eq!(from_entry.op_type(), Some(AlterConfigOpType::Set));
    assert_eq!(from_entry.config_entry().value.as_deref(), Some("5000"));
    assert_eq!(
        from_entry.to_string(),
        "AlterConfigOp{opType=SET, configEntry=ConfigEntry(name=retention.ms, value=5000, source=UNKNOWN, isSensitive=false, isReadOnly=false, synonyms=[], type=UNKNOWN, documentation=null)}"
    );
    let via_entry = admin
        .incremental_alter_configs_for(
            &[ConfigResourceUpdate::new(
                ConfigResource::topic("iac-a"),
                [from_entry],
            )],
            false,
        )
        .await
        .unwrap();
    assert_eq!(via_entry[0].error_code, 0);
    let described = admin
        .describe_configs(
            &[ConfigResource::topic("iac-a").keys(["retention.ms"])],
            false,
        )
        .await
        .unwrap();
    assert_eq!(
        described[0]
            .config()
            .get("retention.ms")
            .and_then(|e| e.value.as_deref()),
        Some("5000")
    );
    admin.close().await.unwrap();
}

#[tokio::test]
async fn create_acls_follows_controller() {
    let mock = common::Mock::start_two_node().await;
    mock.set_controller(2);
    let mut admin = Admin::connect(mock.addr.clone()).await.unwrap();
    let created = admin
        .create_acls(&[AclBinding::allow_topic("acl2", "User:alice")])
        .await
        .unwrap();
    assert_eq!(created, vec![AclCreationResult::error(0)]);
    assert_eq!(
        mock.last_create_acls_version(),
        Some(3),
        "Admin must prefer CreateAcls v3 when the broker advertises it"
    );
    assert_eq!(
        mock.last_create_acls_node(),
        Some(2),
        "CreateAcls must land on the controller, not bootstrap"
    );

    mock.set_controller(1);
    let again = admin
        .create_acls(&[AclBinding::allow_topic("acl1", "User:bob")])
        .await
        .unwrap();
    assert_eq!(again, vec![AclCreationResult::error(0)]);
    assert_eq!(
        mock.create_acls_not_controller(),
        1,
        "stale controller must return NOT_CONTROLLER (41) once"
    );
    assert_eq!(
        mock.last_create_acls_node(),
        Some(1),
        "CreateAcls must follow Metadata after NOT_CONTROLLER"
    );
}

#[tokio::test]
async fn acl_apis_negotiate_v0_when_broker_caps() {
    let mock = common::Mock::start().await;
    mock.set_api_max(CREATE_ACLS, 0);
    mock.set_api_max(DESCRIBE_ACLS, 0);
    mock.set_api_max(DELETE_ACLS, 0);
    let mut admin = Admin::connect(mock.addr.clone()).await.unwrap();
    let created = admin
        .create_acls(&[AclBinding::allow_topic("acl0", "User:alice")])
        .await
        .unwrap();
    assert_eq!(created, vec![AclCreationResult::error(0)]);
    assert_eq!(
        mock.last_create_acls_version(),
        Some(0),
        "client must speak CreateAcls v0 when the broker max is 0"
    );
    let listed = admin.describe_acls(AclResourceType::Topic).await.unwrap();
    assert_eq!(listed.len(), 1);
    assert_eq!(
        mock.last_describe_acls_version(),
        Some(0),
        "client must speak DescribeAcls v0 when the broker max is 0"
    );
    assert_eq!(admin.delete_acls(AclResourceType::Topic).await.unwrap(), 0);
    assert_eq!(
        mock.last_delete_acls_version(),
        Some(0),
        "client must speak DeleteAcls v0 when the broker max is 0"
    );
}

#[tokio::test]
async fn alter_partition_reassignments_follows_controller() {
    let mock = common::Mock::start_two_node().await;
    mock.set_controller(2);
    let mut admin = Admin::connect(mock.addr.clone()).await.unwrap();
    let created = admin
        .create_topics(
            &[NewTopic::new("re2", 1, 1), NewTopic::new("re1", 1, 1)],
            10_000,
            false,
        )
        .await
        .unwrap();
    assert_eq!(created[0].error_code, 0);
    assert_eq!(created[1].error_code, 0);

    let results = admin
        .alter_partition_reassignments(
            &[PartitionReassignment::assign(
                TopicPartition::new("re2", 0),
                [2, 1],
            )],
            10_000,
        )
        .await
        .unwrap();
    assert_eq!(results.len(), 1);
    assert_eq!(results[0].error_code, 0);
    assert_eq!(
        mock.last_alter_reassignments_node(),
        Some(2),
        "AlterPartitionReassignments must land on the controller, not bootstrap"
    );
    assert_eq!(
        mock.last_reassignment(),
        Some(("re2".into(), 0, Some(vec![2, 1]))),
        "controller must store the replica list"
    );

    mock.set_controller(1);
    let again = admin
        .alter_partition_reassignments(
            &[PartitionReassignment::assign(
                TopicPartition::new("re1", 0),
                [1, 2],
            )],
            10_000,
        )
        .await
        .unwrap();
    assert_eq!(again.len(), 1);
    assert_eq!(again[0].error_code, 0);
    assert_eq!(
        mock.alter_reassignments_not_controller(),
        1,
        "stale controller must return NOT_CONTROLLER (41) once"
    );
    assert_eq!(
        mock.last_alter_reassignments_node(),
        Some(1),
        "AlterPartitionReassignments must follow Metadata after NOT_CONTROLLER"
    );
    assert_eq!(
        mock.last_reassignment(),
        Some(("re1".into(), 0, Some(vec![1, 2]))),
        "retry on the new controller must store the replica list"
    );
    let mapped = NewPartitionReassignment::new([1, 2]).unwrap();
    assert_eq!(mapped.target_replicas(), &[1, 2]);
    let from_map = admin
        .alter_partition_reassignments_for([(TopicPartition::new("re1", 0), Some(mapped))], 10_000)
        .await
        .unwrap();
    assert_eq!(from_map.len(), 1);
    assert_eq!(from_map[0].error_code(), 0);
    assert_eq!(from_map[0].topic(), "re1");
    assert_eq!(from_map[0].partition(), 0);
    assert_eq!(
        mock.last_reassignment(),
        Some(("re1".into(), 0, Some(vec![1, 2]))),
        "alterPartitionReassignments(Map) must send the target replicas"
    );
    let cancelled = admin
        .alter_partition_reassignments_for([(TopicPartition::new("re1", 0), None)], 10_000)
        .await
        .unwrap();
    assert_eq!(cancelled[0].error_code(), 0);
    assert_eq!(
        mock.last_reassignment(),
        Some(("re1".into(), 0, None)),
        "Optional.empty() cancels the reassignment"
    );
    admin.close().await.unwrap();
    mock.hide_api(ALTER_PARTITION_REASSIGNMENTS);
    let mut admin = Admin::connect(mock.addr.clone()).await.unwrap();
    let err = admin
        .alter_partition_reassignments(
            &[PartitionReassignment::assign(
                TopicPartition::new("re2", 0),
                [2, 1],
            )],
            10_000,
        )
        .await
        .unwrap_err();
    assert!(
        err.to_string().contains("unsupported"),
        "AlterPartitionReassignments is optional at connect: {err}"
    );
    let classic = admin
        .describe_classic_groups(&["g-classic"], false)
        .await
        .unwrap();
    assert_eq!(classic[0].group_id, "g-classic");
    admin.close().await.unwrap();
}

#[tokio::test]
async fn list_partition_reassignments_follows_controller() {
    let mock = common::Mock::start_two_node().await;
    mock.set_controller(2);
    let mut admin = Admin::connect(mock.addr.clone()).await.unwrap();
    let created = admin
        .create_topics(&[NewTopic::new("lr2", 1, 1)], 10_000, false)
        .await
        .unwrap();
    assert_eq!(created[0].error_code, 0);

    let assigned = admin
        .alter_partition_reassignments(
            &[PartitionReassignment::assign(
                TopicPartition::new("lr2", 0),
                [2, 1],
            )],
            10_000,
        )
        .await
        .unwrap();
    assert_eq!(assigned[0].error_code, 0);

    let listed = admin
        .list_partition_reassignments(Some(&[TopicPartition::new("lr2", 0)]), 10_000)
        .await
        .unwrap();
    assert_eq!(
        listed,
        vec![OngoingReassignment {
            topic: "lr2".into(),
            partition: 0,
            replicas: vec![2, 1],
            adding_replicas: vec![],
            removing_replicas: vec![],
        }]
    );
    assert_eq!(listed[0].topic(), "lr2");
    assert_eq!(listed[0].partition(), 0);
    assert_eq!(listed[0].replicas(), &[2, 1]);
    assert!(listed[0].adding_replicas().is_empty());
    assert!(listed[0].removing_replicas().is_empty());
    assert_eq!(
        listed[0].to_string(),
        "PartitionReassignment(replicas=[2, 1], addingReplicas=[], removingReplicas=[])"
    );
    assert_eq!(
        mock.last_list_reassignments_node(),
        Some(2),
        "ListPartitionReassignments must land on the controller, not bootstrap"
    );

    mock.set_controller(1);
    let again = admin
        .list_partition_reassignments(Some(&[TopicPartition::new("lr2", 0)]), 10_000)
        .await
        .unwrap();
    assert_eq!(
        again,
        vec![OngoingReassignment {
            topic: "lr2".into(),
            partition: 0,
            replicas: vec![2, 1],
            adding_replicas: vec![],
            removing_replicas: vec![],
        }]
    );
    assert_eq!(
        mock.list_reassignments_not_controller(),
        1,
        "stale controller must return NOT_CONTROLLER (41) once"
    );
    assert_eq!(
        mock.last_list_reassignments_node(),
        Some(1),
        "ListPartitionReassignments must follow Metadata after NOT_CONTROLLER"
    );
    let for_parts = admin
        .list_partition_reassignments_for(&[TopicPartition::new("lr2", 0)])
        .await
        .unwrap();
    assert_eq!(for_parts.len(), 1);
    assert_eq!(
        mock.last_list_reassignments_topics(),
        Some(Some(vec![("lr2".into(), vec![0])])),
        "listPartitionReassignments(Set) sends those Topics"
    );
    assert_eq!(
        mock.last_list_reassignments_timeout(),
        Some(30_000),
        "listPartitionReassignments(Set) uses request_timeout for TimeoutMs"
    );
    let all = admin.list_partition_reassignments_all().await.unwrap();
    assert_eq!(all.len(), 1);
    assert_eq!(
        mock.last_list_reassignments_topics(),
        Some(None),
        "listPartitionReassignments() sends Topics null"
    );
    assert_eq!(
        mock.last_list_reassignments_timeout(),
        Some(30_000),
        "listPartitionReassignments() uses request_timeout for TimeoutMs"
    );
    let timed_all = admin
        .list_partition_reassignments_all_timeout(Duration::from_secs(5))
        .await
        .unwrap();
    assert_eq!(timed_all.len(), 1);
    assert_eq!(mock.last_list_reassignments_timeout(), Some(5_000));
    admin.close().await.unwrap();
    mock.hide_api(LIST_PARTITION_REASSIGNMENTS);
    let mut admin = Admin::connect(mock.addr.clone()).await.unwrap();
    let err = admin.list_partition_reassignments_all().await.unwrap_err();
    assert!(
        err.to_string().contains("unsupported"),
        "ListPartitionReassignments is optional at connect: {err}"
    );
    let classic = admin
        .describe_classic_groups(&["g-classic"], false)
        .await
        .unwrap();
    assert_eq!(classic[0].group_id, "g-classic");
    admin.close().await.unwrap();
}

#[tokio::test]
async fn admin_alter_list_partition_reassignments_timeout() {
    let mock = common::Mock::start().await;
    let mut admin = Admin::connect(mock.addr.clone()).await.unwrap();
    let created = admin
        .create_topics(&[NewTopic::new("re-to", 1, 1)], 10_000, false)
        .await
        .unwrap();
    assert_eq!(created[0].error_code, 0);

    let assigned = admin
        .alter_partition_reassignments(
            &[PartitionReassignment::assign(
                TopicPartition::new("re-to", 0),
                [1],
            )],
            10_000,
        )
        .await
        .unwrap();
    assert_eq!(assigned[0].error_code, 0);
    assert_eq!(mock.last_alter_reassignments_timeout(), Some(10_000));
    let assigned = admin
        .alter_partition_reassignments_timeout(
            &[PartitionReassignment::assign(
                TopicPartition::new("re-to", 0),
                [1],
            )],
            Duration::from_millis(1_500),
        )
        .await
        .unwrap();
    assert_eq!(assigned[0].error_code, 0);
    // Discovery and negotiation consume the same deadline as the mutation.
    assert!(matches!(
        mock.last_alter_reassignments_timeout(),
        Some(1..=1_500)
    ));
    let assigned = admin
        .alter_partition_reassignments_for_timeout(
            [(
                TopicPartition::new("re-to", 0),
                Some(NewPartitionReassignment::new([1]).unwrap()),
            )],
            Duration::from_millis(1_750),
        )
        .await
        .unwrap();
    assert_eq!(assigned[0].error_code(), 0);
    assert!(matches!(
        mock.last_alter_reassignments_timeout(),
        Some(1..=1_750)
    ));

    let listed = admin
        .list_partition_reassignments(Some(&[TopicPartition::new("re-to", 0)]), 10_000)
        .await
        .unwrap();
    assert_eq!(listed.len(), 1);
    assert_eq!(mock.last_list_reassignments_timeout(), Some(10_000));
    let listed = admin
        .list_partition_reassignments_timeout(
            Some(&[TopicPartition::new("re-to", 0)]),
            Duration::from_millis(2_500),
        )
        .await
        .unwrap();
    assert_eq!(listed.len(), 1);
    assert_eq!(mock.last_list_reassignments_timeout(), Some(2_500));
    let all = admin
        .list_partition_reassignments_all_timeout(Duration::from_millis(3_500))
        .await
        .unwrap();
    assert_eq!(all.len(), 1);
    assert_eq!(mock.last_list_reassignments_timeout(), Some(3_500));
    assert_eq!(
        mock.last_list_reassignments_topics(),
        Some(None),
        "listPartitionReassignments() sends Topics null"
    );
    admin.close().await.unwrap();
}

#[tokio::test]
async fn update_features_follows_controller() {
    let mock = common::Mock::start_two_node().await;
    mock.set_controller(2);
    let mut admin = Admin::connect(mock.addr.clone()).await.unwrap();

    let update = FeatureUpdate::new("metadata.version", 17);
    assert_eq!(
        update.to_string(),
        "FeatureUpdate{maxVersionLevel:17, upgradeType:UPGRADE}"
    );
    let results = admin.update_features(&[update], 10_000).await.unwrap();
    assert_eq!(results.len(), 1);
    assert_eq!(results[0].error_code, 0);
    assert_eq!(
        mock.last_update_features_node(),
        Some(2),
        "UpdateFeatures must land on the controller, not bootstrap"
    );
    assert_eq!(
        mock.last_update_features_version(),
        Some(2),
        "Admin must prefer UpdateFeatures v2 when the broker advertises it"
    );
    assert_eq!(
        mock.last_feature_update(),
        Some(("metadata.version".into(), 17, false)),
        "controller must store the feature update"
    );
    assert_eq!(mock.feature_level("metadata.version"), Some(17));

    mock.set_controller(1);
    let again = admin
        .update_features(&[FeatureUpdate::new("group.version", 1)], 10_000)
        .await
        .unwrap();
    assert_eq!(again.len(), 1);
    assert_eq!(again[0].error_code, 0);
    assert_eq!(
        mock.update_features_not_controller(),
        1,
        "stale controller must return NOT_CONTROLLER (41) once"
    );
    assert_eq!(
        mock.last_update_features_node(),
        Some(1),
        "UpdateFeatures must follow Metadata after NOT_CONTROLLER"
    );
    assert_eq!(
        mock.last_feature_update(),
        Some(("group.version".into(), 1, false)),
        "retry on the new controller must store the feature update"
    );
    assert_eq!(
        mock.feature_level("metadata.version"),
        Some(17),
        "first hop mutation must stay"
    );
    assert_eq!(mock.feature_level("group.version"), Some(1));
    admin.close().await.unwrap();
    mock.hide_api(UPDATE_FEATURES);
    let mut admin = Admin::connect(mock.addr.clone()).await.unwrap();
    let err = admin
        .update_features(&[FeatureUpdate::new("metadata.version", 17)], 10_000)
        .await
        .unwrap_err();
    assert!(
        err.to_string().contains("unsupported"),
        "UpdateFeatures is optional at connect: {err}"
    );
    let classic = admin
        .describe_classic_groups(&["g-classic"], false)
        .await
        .unwrap();
    assert_eq!(classic[0].group_id, "g-classic");
    admin.close().await.unwrap();
}

#[tokio::test]
async fn update_features_negotiates_v0_when_broker_caps() {
    let mock = common::Mock::start().await;
    mock.set_api_max(UPDATE_FEATURES, 0);
    let mut admin = Admin::connect(mock.addr.clone()).await.unwrap();
    let results = admin
        .update_features(&[FeatureUpdate::new("metadata.version", 17)], 10_000)
        .await
        .unwrap();
    assert_eq!(results.len(), 1);
    assert_eq!(results[0].error_code, 0);
    assert_eq!(
        mock.last_update_features_version(),
        Some(0),
        "client must speak UpdateFeatures v0 when the broker max is 0"
    );
    assert_eq!(
        mock.last_update_features_validate_only(),
        Some(false),
        "UpdateFeatures v0 has no ValidateOnly"
    );
}

#[tokio::test]
async fn update_features_negotiates_v1_when_broker_caps() {
    let mock = common::Mock::start().await;
    mock.set_api_max(UPDATE_FEATURES, 1);
    let mut admin = Admin::connect(mock.addr.clone()).await.unwrap();
    let results = admin
        .update_features(&[FeatureUpdate::new("metadata.version", 17)], 10_000)
        .await
        .unwrap();
    assert_eq!(results.len(), 1);
    assert_eq!(results[0].error_code, 0);
    assert_eq!(
        mock.last_update_features_version(),
        Some(1),
        "client must speak UpdateFeatures v1 when the broker max is 1"
    );
    assert_eq!(
        mock.last_update_features_upgrade_type(),
        Some(1),
        "UpdateFeatures v1 must send UpgradeType upgrade"
    );
}

#[tokio::test]
async fn update_features_with_sends_validate_only_and_upgrade_type() {
    let mock = common::Mock::start().await;
    let mut admin = Admin::connect(mock.addr.clone()).await.unwrap();
    let safe = FeatureUpdate::new("metadata.version", 17).upgrade_type(UpgradeType::SafeDowngrade);
    assert_eq!(
        safe.to_string(),
        "FeatureUpdate{maxVersionLevel:17, upgradeType:SAFE_DOWNGRADE}"
    );
    let results = admin
        .update_features_with(&[safe], 10_000, true)
        .await
        .unwrap();
    assert_eq!(results.len(), 1);
    assert_eq!(results[0].error_code, 0);
    assert_eq!(
        mock.last_update_features_version(),
        Some(2),
        "update_features_with must keep UpdateFeatures v2"
    );
    assert_eq!(
        mock.last_update_features_validate_only(),
        Some(true),
        "update_features_with must send ValidateOnly on v1+"
    );
    assert_eq!(
        mock.last_update_features_upgrade_type(),
        Some(2),
        "update_features_with must send UpgradeType safe downgrade"
    );
    assert_eq!(
        mock.feature_level("metadata.version"),
        None,
        "validate_only must not apply the feature mutation"
    );
}

#[tokio::test]
async fn admin_update_features_timeout() {
    let mock = common::Mock::start().await;
    let mut admin = Admin::connect(mock.addr.clone()).await.unwrap();
    let results = admin
        .update_features(&[FeatureUpdate::new("metadata.version", 17)], 10_000)
        .await
        .unwrap();
    assert_eq!(results[0].error_code, 0);
    assert_eq!(mock.last_update_features_timeout(), Some(10_000));
    let results = admin
        .update_features_timeout(
            &[FeatureUpdate::new("group.version", 1)],
            Duration::from_millis(1_500),
        )
        .await
        .unwrap();
    assert_eq!(results[0].error_code, 0);
    assert!(matches!(
        mock.last_update_features_timeout(),
        Some(1..=1_500)
    ));
    let results = admin
        .update_features_with_timeout(
            &[FeatureUpdate::new("transaction.version", 2)],
            Duration::from_millis(2_500),
            true,
        )
        .await
        .unwrap();
    assert_eq!(results[0].error_code, 0);
    assert!(matches!(
        mock.last_update_features_timeout(),
        Some(1..=2_500)
    ));
    assert_eq!(mock.last_update_features_validate_only(), Some(true));
    assert_eq!(
        mock.feature_level("transaction.version"),
        None,
        "update_features_with_timeout validate_only must not apply the mutation"
    );
}

#[tokio::test]
async fn alter_user_scram_credentials_follows_controller() {
    let mock = common::Mock::start_two_node().await;
    mock.set_controller(2);
    let mut admin = Admin::connect(mock.addr.clone()).await.unwrap();

    let alice = UserScramCredentialUpsertion::new(
        "alice",
        ScramMechanism::Sha256,
        4096,
        b"dummy-salt".to_vec(),
        b"dummy-salted".to_vec(),
    );
    let results = admin
        .alter_user_scram_credentials(&[], &[alice])
        .await
        .unwrap();
    assert_eq!(results.len(), 1);
    assert_eq!(results[0].error_code, 0);
    assert_eq!(
        mock.last_alter_user_scram_node(),
        Some(2),
        "AlterUserScramCredentials must land on the controller, not bootstrap"
    );
    assert_eq!(
        mock.last_scram_upsert(),
        Some(("alice".into(), SCRAM_SHA_256, 4096)),
        "controller must store the SCRAM upsert"
    );
    assert!(mock.has_scram_credential("alice", SCRAM_SHA_256));
    assert_eq!(mock.scram_iterations("alice", SCRAM_SHA_256), Some(4096));

    mock.set_controller(1);
    let bob = UserScramCredentialUpsertion::new(
        "bob",
        SCRAM_SHA_512,
        4096,
        b"dummy-salt-b".to_vec(),
        b"dummy-salted-b".to_vec(),
    );
    let delete_carol = UserScramCredentialDeletion::new("carol", ScramMechanism::Sha256);
    let again = admin
        .alter_user_scram_credentials(&[delete_carol], &[bob])
        .await
        .unwrap();
    assert_eq!(again.len(), 2);
    assert_eq!(again[0].error_code, 0);
    assert_eq!(again[1].error_code, 0);
    assert_eq!(
        mock.alter_user_scram_not_controller(),
        1,
        "stale controller must return NOT_CONTROLLER (41) once"
    );
    assert_eq!(
        mock.last_alter_user_scram_node(),
        Some(1),
        "AlterUserScramCredentials must follow Metadata after NOT_CONTROLLER"
    );
    assert_eq!(
        mock.last_scram_upsert(),
        Some(("bob".into(), SCRAM_SHA_512, 4096)),
        "retry on the new controller must store the SCRAM upsert"
    );
    assert_eq!(
        mock.last_scram_delete(),
        Some(("carol".into(), SCRAM_SHA_256)),
        "retry on the new controller must apply the SCRAM delete"
    );
    assert!(
        mock.has_scram_credential("alice", SCRAM_SHA_256),
        "first hop mutation must stay"
    );
    assert!(mock.has_scram_credential("bob", SCRAM_SHA_512));
    assert!(!mock.has_scram_credential("carol", SCRAM_SHA_256));
    let dave = UserScramCredentialUpsertion::new(
        "dave",
        ScramMechanism::Sha256,
        4096,
        b"dummy-salt-d".to_vec(),
        b"dummy-salted-d".to_vec(),
    );
    let timed = admin
        .alter_user_scram_credentials_timeout(&[], &[dave], Duration::from_secs(5))
        .await
        .unwrap();
    assert_eq!(timed.len(), 1);
    assert_eq!(timed[0].error_code, 0);
    assert!(mock.has_scram_credential("dave", SCRAM_SHA_256));
    let frank = UserScramCredentialUpsertion::new(
        "frank",
        ScramMechanism::Sha256,
        4096,
        b"dummy-salt-f".to_vec(),
        b"dummy-salted-f".to_vec(),
    );
    let delete_gina = UserScramCredentialDeletion::new("gina", ScramMechanism::Sha256);
    let mixed = admin
        .alter_user_scram_credentials_with([
            UserScramCredentialAlteration::Deletion(delete_gina),
            UserScramCredentialAlteration::Upsertion(frank),
        ])
        .await
        .unwrap();
    assert_eq!(mixed.len(), 2);
    assert_eq!(mixed[0].error_code, 0);
    assert_eq!(mixed[1].error_code, 0);
    assert_eq!(
        mock.last_scram_upsert(),
        Some(("frank".into(), SCRAM_SHA_256, 4096)),
        "alterUserScramCredentials(List) must split Upsertions on the wire"
    );
    assert_eq!(
        mock.last_scram_delete(),
        Some(("gina".into(), SCRAM_SHA_256)),
        "alterUserScramCredentials(List) must split Deletions on the wire"
    );
    assert!(mock.has_scram_credential("frank", SCRAM_SHA_256));
    assert!(!mock.has_scram_credential("gina", SCRAM_SHA_256));
    let hank = UserScramCredentialUpsertion::new(
        "hank",
        ScramMechanism::Sha256,
        4096,
        b"dummy-salt-h".to_vec(),
        b"dummy-salted-h".to_vec(),
    );
    let timed_with = admin
        .alter_user_scram_credentials_with_timeout(
            [UserScramCredentialAlteration::from(hank)],
            Duration::from_secs(5),
        )
        .await
        .unwrap();
    assert_eq!(timed_with.len(), 1);
    assert_eq!(timed_with[0].error_code, 0);
    assert!(mock.has_scram_credential("hank", SCRAM_SHA_256));
    admin.close().await.unwrap();
    mock.hide_api(ALTER_USER_SCRAM_CREDENTIALS);
    let mut admin = Admin::connect(mock.addr.clone()).await.unwrap();
    let eve = UserScramCredentialUpsertion::new(
        "eve",
        ScramMechanism::Sha256,
        4096,
        b"dummy-salt-e".to_vec(),
        b"dummy-salted-e".to_vec(),
    );
    let err = admin
        .alter_user_scram_credentials(&[], &[eve])
        .await
        .unwrap_err();
    assert!(
        err.to_string().contains("unsupported"),
        "AlterUserScramCredentials is optional at connect: {err}"
    );
    let classic = admin
        .describe_classic_groups(&["g-classic"], false)
        .await
        .unwrap();
    assert_eq!(classic[0].group_id, "g-classic");
    admin.close().await.unwrap();
}

#[tokio::test]
async fn describe_user_scram_credentials_follows_controller() {
    let mock = common::Mock::start_two_node().await;
    mock.set_controller(2);
    mock.set_scram_fixture("alice", SCRAM_SHA_256, 4096);
    mock.set_scram_fixture("bob", SCRAM_SHA_512, 4096);
    let mut admin = Admin::connect(mock.addr.clone()).await.unwrap();

    let first = admin
        .describe_user_scram_credentials(&["alice"])
        .await
        .unwrap();
    assert_eq!(first.len(), 1);
    assert_eq!(first[0].user, "alice");
    assert_eq!(first[0].error_code, 0);
    assert_eq!(first[0].credential_infos.len(), 1);
    assert_eq!(first[0].credential_infos[0].mechanism, SCRAM_SHA_256);
    assert_eq!(first[0].credential_infos[0].iterations, 4096);
    assert_eq!(
        first[0].credential_infos[0].to_string(),
        "ScramCredentialInfo{mechanism=SCRAM_SHA_256, iterations=4096}"
    );
    assert_eq!(
        first[0].to_string(),
        "UserScramCredentialsDescription{name='alice', credentialInfos=[ScramCredentialInfo{mechanism=SCRAM_SHA_256, iterations=4096}]}"
    );
    assert_eq!(
        mock.last_describe_user_scram_node(),
        Some(2),
        "DescribeUserScramCredentials must land on the controller, not bootstrap"
    );
    assert_eq!(
        mock.last_describe_user_scram_users(),
        Some(Some(vec!["alice".into()])),
        "named describeUserScramCredentials sends Users of those names"
    );

    mock.set_controller(1);
    let again = admin
        .describe_user_scram_credentials(&["alice", "bob"])
        .await
        .unwrap();
    assert_eq!(again.len(), 2);
    assert_eq!(again[0].user, "alice");
    assert_eq!(again[0].error_code, 0);
    assert_eq!(again[0].credential_infos[0].iterations, 4096);
    assert_eq!(again[1].user, "bob");
    assert_eq!(again[1].credential_infos[0].mechanism, SCRAM_SHA_512);
    assert_eq!(
        mock.describe_user_scram_not_controller(),
        1,
        "stale controller must return NOT_CONTROLLER (41) once"
    );
    assert_eq!(
        mock.last_describe_user_scram_node(),
        Some(1),
        "DescribeUserScramCredentials must follow Metadata after NOT_CONTROLLER"
    );
    let timed = admin
        .describe_user_scram_credentials_timeout(&["alice"], Duration::from_secs(5))
        .await
        .unwrap();
    assert_eq!(timed.len(), 1);
    assert_eq!(timed[0].user, "alice");
    assert_eq!(timed[0].error_code, 0);
    let all = admin.describe_user_scram_credentials_all().await.unwrap();
    assert_eq!(all.len(), 2);
    assert_eq!(all[0].user, "alice");
    assert_eq!(all[1].user, "bob");
    assert_eq!(
        mock.last_describe_user_scram_users(),
        Some(None),
        "describeUserScramCredentials() sends Users null"
    );
    let timed_all = admin
        .describe_user_scram_credentials_all_timeout(Duration::from_secs(5))
        .await
        .unwrap();
    assert_eq!(timed_all.len(), 2);
    admin.close().await.unwrap();
    mock.hide_api(DESCRIBE_USER_SCRAM_CREDENTIALS);
    let mut admin = Admin::connect(mock.addr.clone()).await.unwrap();
    let err = admin
        .describe_user_scram_credentials(&["alice"])
        .await
        .unwrap_err();
    assert!(
        err.to_string().contains("unsupported"),
        "DescribeUserScramCredentials is optional at connect: {err}"
    );
    let classic = admin
        .describe_classic_groups(&["g-classic"], false)
        .await
        .unwrap();
    assert_eq!(classic[0].group_id, "g-classic");
    admin.close().await.unwrap();
}

#[tokio::test]
async fn unregister_broker_follows_controller() {
    let mock = common::Mock::start_two_node().await;
    mock.set_controller(2);
    let mut admin = Admin::connect(mock.addr.clone()).await.unwrap();

    admin.unregister_broker(3).await.unwrap();
    assert_eq!(
        mock.last_unregister_broker_node(),
        Some(2),
        "UnregisterBroker must land on the controller, not bootstrap"
    );
    assert_eq!(mock.last_unregistered_broker_id(), Some(3));
    assert!(
        mock.has_unregistered_broker(3),
        "controller must record the fixture unregistration"
    );

    mock.set_controller(1);
    admin.unregister_broker(4).await.unwrap();
    assert_eq!(
        mock.unregister_broker_not_controller(),
        1,
        "stale controller must return NOT_CONTROLLER (41) once"
    );
    assert_eq!(
        mock.last_unregister_broker_node(),
        Some(1),
        "UnregisterBroker must follow Metadata after NOT_CONTROLLER"
    );
    assert_eq!(mock.last_unregistered_broker_id(), Some(4));
    assert!(
        mock.has_unregistered_broker(3),
        "first hop unregistration must stay"
    );
    assert!(
        mock.has_unregistered_broker(4),
        "retry on the new controller must record the fixture unregistration"
    );
    admin
        .unregister_broker_timeout(5, Duration::from_secs(5))
        .await
        .unwrap();
    assert_eq!(mock.last_unregistered_broker_id(), Some(5));
    assert!(
        mock.has_unregistered_broker(5),
        "timeout overload must record the fixture unregistration"
    );
    admin.close().await.unwrap();
    mock.hide_api(UNREGISTER_BROKER);
    let mut admin = Admin::connect(mock.addr.clone()).await.unwrap();
    let err = admin.unregister_broker(6).await.unwrap_err();
    assert!(
        err.to_string().contains("unsupported"),
        "UnregisterBroker is optional at connect: {err}"
    );
    let classic = admin
        .describe_classic_groups(&["g-classic"], false)
        .await
        .unwrap();
    assert_eq!(classic[0].group_id, "g-classic");
    admin.close().await.unwrap();
}

#[tokio::test]
async fn describe_client_quotas_follows_broker() {
    let mock = common::Mock::start_two_node().await;
    mock.set_controller(2);
    let mut admin = Admin::connect(mock.addr.clone()).await.unwrap();

    let filter = ClientQuotaFilterComponent::of_entity(ClientQuotaEntity::USER, "alice");
    assert_eq!(
        filter.to_string(),
        "ClientQuotaFilterComponent(entityType=user, match=Optional[alice])"
    );
    let entries = admin
        .describe_client_quotas(std::slice::from_ref(&filter), false)
        .await
        .unwrap();
    assert_eq!(entries.len(), 1);
    assert_eq!(
        entries[0].entity(),
        [ClientQuotaEntity::new(
            ClientQuotaEntity::USER,
            Some("alice".into())
        )]
    );
    assert_eq!(
        entries[0].entity()[0].to_string(),
        "ClientQuotaEntity(entries={user=alice})"
    );
    assert_eq!(entries[0].values().len(), 1);
    assert_eq!(entries[0].values()[0].key(), "producer_byte_rate");
    assert_eq!(entries[0].values()[0].value(), 1024.0);
    assert_eq!(
        mock.last_describe_client_quotas_node(),
        Some(1),
        "DescribeClientQuotas must land on the connected broker, not the controller"
    );
    assert_eq!(
        mock.last_describe_client_quotas_version(),
        Some(1),
        "Admin must prefer DescribeClientQuotas v1 when the broker advertises it"
    );
    assert_eq!(
        mock.last_describe_client_quotas(),
        Some((vec![filter], false))
    );
    assert_eq!(
        mock.last_alter_client_quotas_node(),
        None,
        "DescribeClientQuotas must not hop via AlterClientQuotas or Metadata controller_id"
    );
    let timed_filter = ClientQuotaFilterComponent::of_entity(ClientQuotaEntity::USER, "alice");
    let timed = admin
        .describe_client_quotas_timeout(
            std::slice::from_ref(&timed_filter),
            false,
            Duration::from_secs(5),
        )
        .await
        .unwrap();
    assert_eq!(timed.len(), 1);
    assert_eq!(timed[0].values()[0].key(), "producer_byte_rate");
    let all = admin.describe_client_quotas_all().await.unwrap();
    assert_eq!(all.len(), 1);
    assert_eq!(
        ClientQuotaFilter::all().to_string(),
        "ClientQuotaFilter(components=[], strict=false)"
    );
    assert_eq!(
        mock.last_describe_client_quotas(),
        Some((vec![], false)),
        "ClientQuotaFilter.all() sends empty components and strict false"
    );
    let timed_all = admin
        .describe_client_quotas_all_timeout(Duration::from_secs(5))
        .await
        .unwrap();
    assert_eq!(timed_all.len(), 1);
    let contains_comp = ClientQuotaFilterComponent::of_entity(ClientQuotaEntity::USER, "alice");
    let contains = admin
        .describe_client_quotas_with(&ClientQuotaFilter::contains([contains_comp.clone()]))
        .await
        .unwrap();
    assert_eq!(contains.len(), 1);
    assert_eq!(
        mock.last_describe_client_quotas(),
        Some((vec![contains_comp.clone()], false)),
        "ClientQuotaFilter.contains sends components and strict false"
    );
    let only = admin
        .describe_client_quotas_with(&ClientQuotaFilter::contains_only([contains_comp.clone()]))
        .await
        .unwrap();
    assert_eq!(only.len(), 1);
    assert_eq!(
        mock.last_describe_client_quotas(),
        Some((vec![contains_comp.clone()], true)),
        "ClientQuotaFilter.containsOnly sends strict true"
    );
    let timed_with = admin
        .describe_client_quotas_with_timeout(
            &ClientQuotaFilter::contains([contains_comp]),
            Duration::from_secs(5),
        )
        .await
        .unwrap();
    assert_eq!(timed_with.len(), 1);
    let default = ClientQuotaFilterComponent::of_default_entity(ClientQuotaEntity::USER);
    let defaulted = admin
        .describe_client_quotas_with(&ClientQuotaFilter::contains([default.clone()]))
        .await
        .unwrap();
    assert_eq!(defaulted.len(), 1);
    assert_eq!(
        mock.last_describe_client_quotas(),
        Some((vec![default], false)),
        "ofDefaultEntity sends MatchType default and a null match"
    );
    let any = ClientQuotaFilterComponent::of_entity_type(ClientQuotaEntity::CLIENT_ID);
    let any_listed = admin
        .describe_client_quotas_with(&ClientQuotaFilter::contains([any.clone()]))
        .await
        .unwrap();
    assert_eq!(any_listed.len(), 1);
    assert_eq!(
        mock.last_describe_client_quotas(),
        Some((vec![any], false)),
        "ofEntityType sends MatchType any and a null match"
    );
    admin.close().await.unwrap();
    mock.hide_api(DESCRIBE_CLIENT_QUOTAS);
    let mut admin = Admin::connect(mock.addr.clone()).await.unwrap();
    let hidden = ClientQuotaFilterComponent::of_entity(ClientQuotaEntity::USER, "alice");
    let err = admin
        .describe_client_quotas(std::slice::from_ref(&hidden), false)
        .await
        .unwrap_err();
    assert!(
        err.to_string().contains("unsupported"),
        "DescribeClientQuotas is optional at connect: {err}"
    );
    let classic = admin
        .describe_classic_groups(&["g-classic"], false)
        .await
        .unwrap();
    assert_eq!(classic[0].group_id, "g-classic");
    admin.close().await.unwrap();
}

#[tokio::test]
async fn describe_client_quotas_negotiates_v0_when_broker_caps() {
    let mock = common::Mock::start().await;
    mock.set_api_max(DESCRIBE_CLIENT_QUOTAS, 0);
    let mut admin = Admin::connect(mock.addr.clone()).await.unwrap();
    let filter = ClientQuotaFilterComponent::of_entity(ClientQuotaEntity::USER, "alice");
    let entries = admin
        .describe_client_quotas(std::slice::from_ref(&filter), false)
        .await
        .unwrap();
    assert_eq!(entries.len(), 1);
    assert_eq!(entries[0].values()[0].key(), "producer_byte_rate");
    assert_eq!(
        mock.last_describe_client_quotas_version(),
        Some(0),
        "client must speak DescribeClientQuotas v0 when the broker max is 0"
    );
}

#[tokio::test]
async fn alter_client_quotas_follows_controller() {
    let mock = common::Mock::start_two_node().await;
    mock.set_controller(2);
    let mut admin = Admin::connect(mock.addr.clone()).await.unwrap();

    let alice = ClientQuotaAlteration::new(
        vec![ClientQuotaEntity::new(
            ClientQuotaEntity::USER,
            Some("alice".into()),
        )],
        vec![ClientQuotaOp::set("producer_byte_rate", 1024.0)],
    );
    assert_eq!(alice.entity()[0].entity_type(), ClientQuotaEntity::USER);
    assert_eq!(alice.ops()[0].key(), "producer_byte_rate");
    assert_eq!(alice.ops()[0].value(), Some(1024.0));
    let results = admin.alter_client_quotas(&[alice], false).await.unwrap();
    assert_eq!(results.len(), 1);
    assert_eq!(results[0].error_code(), 0);
    assert_eq!(
        mock.last_alter_client_quotas_node(),
        Some(2),
        "AlterClientQuotas must land on the controller, not bootstrap"
    );
    assert_eq!(
        mock.last_alter_client_quotas_version(),
        Some(1),
        "Admin must prefer AlterClientQuotas v1 when the broker advertises it"
    );
    assert_eq!(
        mock.last_quota_upsert(),
        Some((
            "user".into(),
            Some("alice".into()),
            "producer_byte_rate".into(),
            1024.0
        )),
        "controller must store the quota upsert"
    );
    assert!(mock.has_quota_fixture("user", Some("alice"), "producer_byte_rate"));

    mock.set_controller(1);
    let bob = ClientQuotaAlteration::new(
        vec![ClientQuotaEntity::new("user", Some("bob".into()))],
        vec![ClientQuotaOp::set("consumer_byte_rate", 2048.0)],
    );
    let delete_carol = ClientQuotaAlteration::new(
        vec![ClientQuotaEntity::new("user", Some("carol".into()))],
        vec![ClientQuotaOp::remove("producer_byte_rate")],
    );
    assert!(delete_carol.ops()[0].value().is_none());
    let again = admin
        .alter_client_quotas(&[bob, delete_carol], false)
        .await
        .unwrap();
    assert_eq!(again.len(), 2);
    assert_eq!(again[0].error_code(), 0);
    assert_eq!(again[1].error_code(), 0);
    assert_eq!(
        mock.alter_client_quotas_not_controller(),
        1,
        "stale controller must return NOT_CONTROLLER (41) once"
    );
    assert_eq!(
        mock.last_alter_client_quotas_node(),
        Some(1),
        "AlterClientQuotas must follow Metadata after NOT_CONTROLLER"
    );
    assert_eq!(
        mock.last_quota_upsert(),
        Some((
            "user".into(),
            Some("bob".into()),
            "consumer_byte_rate".into(),
            2048.0
        )),
        "retry on the new controller must store the quota upsert"
    );
    assert_eq!(
        mock.last_quota_delete(),
        Some((
            "user".into(),
            Some("carol".into()),
            "producer_byte_rate".into()
        )),
        "retry on the new controller must apply the quota delete"
    );
    assert!(
        mock.has_quota_fixture("user", Some("alice"), "producer_byte_rate"),
        "first hop mutation must stay"
    );
    assert!(mock.has_quota_fixture("user", Some("bob"), "consumer_byte_rate"));
    assert!(!mock.has_quota_fixture("user", Some("carol"), "producer_byte_rate"));
    let dave = ClientQuotaAlteration::new(
        vec![ClientQuotaEntity::new("user", Some("dave".into()))],
        vec![ClientQuotaOp::set("producer_byte_rate", 4096.0)],
    );
    let timed = admin
        .alter_client_quotas_timeout(&[dave], Duration::from_secs(5), false)
        .await
        .unwrap();
    assert_eq!(timed.len(), 1);
    assert_eq!(timed[0].error_code, 0);
    assert!(mock.has_quota_fixture("user", Some("dave"), "producer_byte_rate"));
    admin.close().await.unwrap();
    mock.hide_api(ALTER_CLIENT_QUOTAS);
    let mut admin = Admin::connect(mock.addr.clone()).await.unwrap();
    let eve = ClientQuotaAlteration::new(
        vec![ClientQuotaEntity::new("user", Some("eve".into()))],
        vec![ClientQuotaOp::set("producer_byte_rate", 1.0)],
    );
    let err = admin.alter_client_quotas(&[eve], false).await.unwrap_err();
    assert!(
        err.to_string().contains("unsupported"),
        "AlterClientQuotas is optional at connect: {err}"
    );
    let classic = admin
        .describe_classic_groups(&["g-classic"], false)
        .await
        .unwrap();
    assert_eq!(classic[0].group_id, "g-classic");
    admin.close().await.unwrap();
}

#[tokio::test]
async fn alter_client_quotas_negotiates_v0_when_broker_caps() {
    let mock = common::Mock::start().await;
    mock.set_api_max(ALTER_CLIENT_QUOTAS, 0);
    let mut admin = Admin::connect(mock.addr.clone()).await.unwrap();
    let alice = ClientQuotaAlteration::new(
        vec![ClientQuotaEntity::new("user", Some("alice".into()))],
        vec![ClientQuotaOp::set("producer_byte_rate", 1024.0)],
    );
    let results = admin.alter_client_quotas(&[alice], false).await.unwrap();
    assert_eq!(results.len(), 1);
    assert_eq!(results[0].error_code, 0);
    assert_eq!(
        mock.last_alter_client_quotas_version(),
        Some(0),
        "client must speak AlterClientQuotas v0 when the broker max is 0"
    );
}

#[tokio::test]
async fn allocate_producer_ids_follows_controller() {
    let mock = common::Mock::start_two_node().await;
    mock.set_controller(2);
    let mut admin = Admin::connect(mock.addr.clone()).await.unwrap();

    let first = admin.allocate_producer_ids(7, 42).await.unwrap();
    assert_eq!(first.producer_id_start, 1000);
    assert_eq!(first.producer_id_len, 1000);
    assert_eq!(first.producer_id_start(), 1000);
    assert_eq!(first.producer_id_len(), 1000);
    assert_eq!(
        mock.last_allocate_producer_ids_node(),
        Some(2),
        "AllocateProducerIds must land on the controller, not bootstrap"
    );
    assert_eq!(
        mock.last_allocate_producer_ids(),
        Some((7, 42, 1000, 1000)),
        "controller must store/hand the first fixture PID block"
    );

    mock.set_controller(1);
    let again = admin.allocate_producer_ids(7, 42).await.unwrap();
    assert_eq!(again.producer_id_start, 2000);
    assert_eq!(again.producer_id_len, 1000);
    assert_eq!(
        mock.allocate_producer_ids_not_controller(),
        1,
        "stale controller must return NOT_CONTROLLER (41) once"
    );
    assert_eq!(
        mock.last_allocate_producer_ids_node(),
        Some(1),
        "AllocateProducerIds must follow Metadata after NOT_CONTROLLER"
    );
    assert_eq!(
        mock.last_allocate_producer_ids(),
        Some((7, 42, 2000, 1000)),
        "retry on the new controller must hand the next PID block"
    );
    let timed = admin
        .allocate_producer_ids_timeout(7, 42, Duration::from_secs(5))
        .await
        .unwrap();
    assert_eq!(timed.producer_id_start, 3000);
    assert_eq!(timed.producer_id_len, 1000);
    assert_eq!(
        mock.last_allocate_producer_ids_node(),
        Some(1),
        "allocate_producer_ids_timeout must stay on the controller"
    );
    assert_eq!(mock.last_allocate_producer_ids(), Some((7, 42, 3000, 1000)));
}

#[tokio::test]
async fn describe_transactions_follows_coordinator() {
    let mock = common::Mock::start_two_node().await;
    mock.set_txn_coordinator(2);
    mock.set_txn_fixture(TransactionState {
        error_code: 0,
        transactional_id: "tx-desc".into(),
        transaction_state: "Ongoing".into(),
        transaction_timeout_ms: 60_000,
        transaction_start_time_ms: 1_700_000_000_000,
        producer_id: 1001,
        producer_epoch: 3,
        topics: vec![TransactionTopic {
            name: "orders".into(),
            partitions: vec![0, 1],
        }],
    });
    let mut admin = Admin::connect(mock.addr.clone()).await.unwrap();

    let first = admin.describe_transactions(&["tx-desc"]).await.unwrap();
    assert_eq!(first.len(), 1);
    assert_eq!(first[0].error_code(), 0);
    assert_eq!(first[0].transactional_id(), "tx-desc");
    assert_eq!(first[0].state(), "Ongoing");
    assert_eq!(first[0].producer_id(), 1001);
    assert_eq!(first[0].producer_epoch(), 3);
    assert_eq!(first[0].transaction_timeout_ms(), 60_000);
    assert_eq!(
        first[0].transaction_start_time_ms(),
        Some(1_700_000_000_000)
    );
    assert_eq!(first[0].topics()[0].name(), "orders");
    assert_eq!(first[0].topics()[0].partitions(), &[0, 1]);
    assert_eq!(
        mock.last_describe_transactions_node(),
        Some(2),
        "DescribeTransactions must land on the transaction coordinator, not bootstrap"
    );
    assert!(
        mock.find_coordinator_key_types()
            .contains(&COORDINATOR_TRANSACTION),
        "DescribeTransactions must FindCoordinator key_type=1"
    );

    mock.move_txn_coordinator();
    let again = admin.describe_transactions(&["tx-desc"]).await.unwrap();
    assert_eq!(again.len(), 1);
    assert_eq!(again[0].error_code, 0);
    assert_eq!(again[0].producer_id, 1001);
    assert_eq!(
        again[0].topics[0].name.as_str(),
        "orders",
        "retry on the new coordinator must still return fixture state, not the 16 empty body"
    );
    assert_eq!(
        mock.describe_transactions_not_coordinator(),
        1,
        "stale coordinator must return NOT_COORDINATOR (16) once"
    );
    assert_eq!(
        mock.last_describe_transactions_node(),
        Some(1),
        "DescribeTransactions must FindCoordinator after NOT_COORDINATOR"
    );
    let timed = admin
        .describe_transactions_timeout(&["tx-desc"], Duration::from_secs(5))
        .await
        .unwrap();
    assert_eq!(timed.len(), 1);
    assert_eq!(timed[0].transactional_id, "tx-desc");
    admin.close().await.unwrap();
    mock.hide_api(DESCRIBE_TRANSACTIONS);
    let mut admin = Admin::connect(mock.addr.clone()).await.unwrap();
    let err = admin.describe_transactions(&["tx-desc"]).await.unwrap_err();
    assert!(
        err.to_string().contains("unsupported"),
        "DescribeTransactions is optional at connect: {err}"
    );
    let classic = admin
        .describe_classic_groups(&["g-classic"], false)
        .await
        .unwrap();
    assert_eq!(classic[0].group_id, "g-classic");
    admin.close().await.unwrap();
}

#[tokio::test]
async fn describe_transactions_batches_find_coordinator() {
    let mock = common::Mock::start().await;
    mock.set_txn_fixture(TransactionState {
        error_code: 0,
        transactional_id: "tx-a".into(),
        transaction_state: "Ongoing".into(),
        transaction_timeout_ms: 60_000,
        transaction_start_time_ms: 1,
        producer_id: 1,
        producer_epoch: 0,
        topics: Vec::new(),
    });
    mock.set_txn_fixture(TransactionState {
        error_code: 0,
        transactional_id: "tx-b".into(),
        transaction_state: "Ongoing".into(),
        transaction_timeout_ms: 60_000,
        transaction_start_time_ms: 1,
        producer_id: 2,
        producer_epoch: 0,
        topics: Vec::new(),
    });
    let mut admin = Admin::connect(mock.addr.clone()).await.unwrap();
    let before_find = mock.find_coordinator_calls();
    let before_desc = mock.describe_transactions_calls();
    let described = admin
        .describe_transactions(&["tx-a", "tx-b"])
        .await
        .unwrap();
    assert_eq!(described.len(), 2);
    assert_eq!(described[0].transactional_id, "tx-a");
    assert_eq!(described[1].transactional_id, "tx-b");
    assert_eq!(described[0].error_code, 0);
    assert_eq!(described[1].error_code, 0);
    assert_eq!(
        mock.last_find_coordinator_key_count(),
        2,
        "describeTransactions must send CoordinatorKeys of N on v4+"
    );
    assert_eq!(
        mock.find_coordinator_calls().saturating_sub(before_find),
        1,
        "transactional ids that share a coordinator must be one FindCoordinator"
    );
    assert_eq!(
        mock.last_describe_transactions_n(),
        2,
        "describeTransactions must send TransactionalIds of N on one coordinator"
    );
    assert_eq!(
        mock.describe_transactions_calls()
            .saturating_sub(before_desc),
        1,
        "transactional ids that share a coordinator must be one DescribeTransactions"
    );
    admin.close().await.unwrap();
}

#[tokio::test]
async fn list_transactions_queries_all_brokers_without_coordinator_lookup() {
    let mock = common::Mock::start_two_node().await;
    mock.set_txn_coordinator(2);
    mock.set_txn_fixture(TransactionState {
        error_code: 0,
        transactional_id: "tx-list".into(),
        transaction_state: "Ongoing".into(),
        transaction_timeout_ms: 60_000,
        transaction_start_time_ms: 1_700_000_000_000,
        producer_id: 1001,
        producer_epoch: 3,
        topics: vec![TransactionTopic {
            name: "orders".into(),
            partitions: vec![0, 1],
        }],
    });
    let mut admin = Admin::connect(mock.addr.clone()).await.unwrap();

    let first = admin.list_transactions(&[], &[]).await.unwrap();
    assert_eq!(first.len(), 1);
    assert_eq!(first[0].transactional_id(), "tx-list");
    assert_eq!(first[0].state(), "Ongoing");
    assert_eq!(first[0].producer_id(), 1001);
    assert_eq!(
        first[0].to_string(),
        "TransactionListing(transactionalId='tx-list', producerId=1001, transactionState=Ongoing)"
    );
    assert_eq!(
        mock.last_list_transactions_node(),
        Some(2),
        "the broker which owns these fixtures must be queried"
    );
    assert_eq!(
        mock.last_list_transactions_version(),
        Some(1),
        "Admin must prefer ListTransactions v1 when the broker advertises it"
    );
    assert_eq!(
        mock.last_list_transactions_duration(),
        Some(-1),
        "list_transactions must send DurationFilter -1 (no filter)"
    );
    assert!(
        mock.find_coordinator_key_types().is_empty(),
        "ListTransactions must not look up an empty transactional ID"
    );

    mock.move_txn_coordinator();
    let again = admin.list_transactions(&[], &[]).await.unwrap();
    assert_eq!(again.len(), 1);
    assert_eq!(again[0].producer_id, 1001);
    assert_eq!(
        again[0].transactional_id.as_str(),
        "tx-list",
        "all-broker discovery must include fixtures after ownership moves"
    );
    assert_eq!(
        mock.list_transactions_not_coordinator(),
        0,
        "a broker with no matching transactions succeeds with an empty listing"
    );
    assert_eq!(
        mock.last_list_transactions_node(),
        Some(1),
        "the new fixture owner must be included in the next all-broker query"
    );
    assert!(mock.find_coordinator_key_types().is_empty());
    let timed = admin
        .list_transactions_timeout(&[], &[], Duration::from_secs(5))
        .await
        .unwrap();
    assert_eq!(timed.len(), 1);
    assert_eq!(timed[0].transactional_id, "tx-list");
    let all = admin.list_transactions_all().await.unwrap();
    assert_eq!(all.len(), 1);
    assert_eq!(all[0].transactional_id, "tx-list");
    assert_eq!(
        mock.last_list_transactions_duration(),
        Some(-1),
        "listTransactions() sends DurationFilter -1"
    );
    let timed_all = admin
        .list_transactions_all_timeout(Duration::from_secs(5))
        .await
        .unwrap();
    assert_eq!(timed_all.len(), 1);
    admin.close().await.unwrap();
    mock.hide_api(LIST_TRANSACTIONS);
    let mut admin = Admin::connect(mock.addr.clone()).await.unwrap();
    let err = admin.list_transactions_all().await.unwrap_err();
    assert!(
        err.to_string().contains("unsupported"),
        "ListTransactions is optional at connect: {err}"
    );
    let classic = admin
        .describe_classic_groups(&["g-classic"], false)
        .await
        .unwrap();
    assert_eq!(classic[0].group_id, "g-classic");
    admin.close().await.unwrap();
}

#[tokio::test]
async fn list_transactions_negotiates_v1_duration_filter() {
    let mock = common::Mock::start().await;
    let mut admin = Admin::connect(mock.addr.clone()).await.unwrap();
    let listed = admin.list_transactions(&[], &[]).await.unwrap();
    assert!(listed.is_empty());
    assert_eq!(
        mock.last_list_transactions_version(),
        Some(1),
        "Admin must prefer ListTransactions v1 when the broker advertises it"
    );
    assert_eq!(
        mock.last_list_transactions_duration(),
        Some(-1),
        "list_transactions must send DurationFilter -1 (no filter)"
    );

    let filtered = admin
        .list_transactions_with_duration(&[], &[], 5000)
        .await
        .unwrap();
    assert!(filtered.is_empty());
    assert_eq!(
        mock.last_list_transactions_version(),
        Some(1),
        "list_transactions_with_duration must keep ListTransactions v1"
    );
    assert_eq!(
        mock.last_list_transactions_duration(),
        Some(5000),
        "list_transactions_with_duration must send DurationFilter on v1"
    );
    let timed = admin
        .list_transactions_timeout(&[], &[], Duration::from_secs(5))
        .await
        .unwrap();
    assert!(timed.is_empty());
    assert_eq!(
        mock.last_list_transactions_duration(),
        Some(-1),
        "list_transactions_timeout must keep DurationFilter -1"
    );
    let timed_filter = admin
        .list_transactions_with_duration_timeout(&[], &[], 5000, Duration::from_secs(5))
        .await
        .unwrap();
    assert!(timed_filter.is_empty());
    assert_eq!(
        mock.last_list_transactions_duration(),
        Some(5000),
        "list_transactions_with_duration_timeout must send DurationFilter on v1"
    );

    let mock = common::Mock::start().await;
    mock.set_api_max(LIST_TRANSACTIONS, 0);
    let mut admin = Admin::connect(mock.addr.clone()).await.unwrap();
    let capped = admin.list_transactions(&[], &[]).await.unwrap();
    assert!(capped.is_empty());
    assert_eq!(
        mock.last_list_transactions_version(),
        Some(0),
        "client must speak ListTransactions v0 when the broker max is 0"
    );
    assert_eq!(
        mock.last_list_transactions_duration(),
        Some(-1),
        "list_transactions on v0 must send no DurationFilter"
    );
    let err = admin
        .list_transactions_with_duration(&[], &[], 5000)
        .await
        .unwrap_err();
    assert!(
        matches!(err, Error::Unsupported(_)),
        "DurationFilter on v0 is Java UnsupportedVersionException, got {err}"
    );
    assert!(
        err.to_string()
            .contains("Duration filter can be set only when using API version 1 or higher."),
        "got {err}"
    );
}

#[tokio::test]
async fn consumer_group_describe_follows_group_coordinator() {
    let mock = common::Mock::start_two_node().await;
    mock.move_coordinator();
    let mut admin = Admin::connect(mock.addr.clone()).await.unwrap();

    let first = admin
        .consumer_group_describe(&["cg-desc"], false)
        .await
        .unwrap();
    assert_eq!(first.len(), 1);
    assert_eq!(first[0].error_code, 0);
    assert_eq!(first[0].group_id, "cg-desc");
    assert_eq!(first[0].group_state, "Stable");
    assert_eq!(first[0].group_epoch, 1);
    assert_eq!(first[0].assignor_name, "uniform");
    assert_eq!(
        mock.last_consumer_group_describe_node(),
        Some(2),
        "ConsumerGroupDescribe must land on the group coordinator, not bootstrap"
    );
    assert_eq!(
        mock.last_consumer_group_describe_version(),
        Some(1),
        "Admin must prefer ConsumerGroupDescribe v1 when the broker advertises it"
    );
    assert!(
        mock.find_coordinator_key_types()
            .contains(&COORDINATOR_GROUP),
        "ConsumerGroupDescribe must FindCoordinator key_type=0"
    );

    mock.move_coordinator();
    let again = admin
        .consumer_group_describe(&["cg-desc"], false)
        .await
        .unwrap();
    assert_eq!(again.len(), 1);
    assert_eq!(again[0].error_code, 0);
    assert_eq!(
        again[0].group_state.as_str(),
        "Stable",
        "retry on the new coordinator must still return fixture state, not the 16 empty body"
    );
    assert_eq!(
        mock.consumer_group_describe_not_coordinator(),
        1,
        "stale coordinator must return NOT_COORDINATOR (16) once"
    );
    assert_eq!(
        mock.last_consumer_group_describe_node(),
        Some(1),
        "ConsumerGroupDescribe must FindCoordinator after NOT_COORDINATOR"
    );
    let timed = admin
        .consumer_group_describe_timeout(&["cg-desc"], false, Duration::from_secs(5))
        .await
        .unwrap();
    assert_eq!(timed.len(), 1);
    assert_eq!(timed[0].group_id, "cg-desc");
}

#[tokio::test]
async fn consumer_group_describe_batches_find_coordinator() {
    let mock = common::Mock::start().await;
    let mut admin = Admin::connect(mock.addr.clone()).await.unwrap();
    let before_find = mock.find_coordinator_calls();
    let before_desc = mock.consumer_group_describe_calls();
    let described = admin
        .consumer_group_describe(&["g-a", "g-b"], false)
        .await
        .unwrap();
    assert_eq!(described.len(), 2);
    assert_eq!(described[0].group_id, "g-a");
    assert_eq!(described[1].group_id, "g-b");
    assert_eq!(described[0].error_code, 0);
    assert_eq!(described[1].error_code, 0);
    assert_eq!(
        mock.last_find_coordinator_key_count(),
        2,
        "consumerGroupDescribe must send CoordinatorKeys of N on v4+"
    );
    assert_eq!(
        mock.find_coordinator_calls().saturating_sub(before_find),
        1,
        "groups that share a coordinator must be one FindCoordinator"
    );
    assert_eq!(
        mock.last_consumer_group_describe_n(),
        2,
        "consumerGroupDescribe must send GroupIds of N on one coordinator"
    );
    assert_eq!(
        mock.consumer_group_describe_calls()
            .saturating_sub(before_desc),
        1,
        "groups that share a coordinator must be one ConsumerGroupDescribe"
    );
    admin.close().await.unwrap();
}

#[tokio::test]
async fn consumer_group_describe_negotiates_v0_when_broker_caps() {
    let mock = common::Mock::start().await;
    mock.set_api_max(CONSUMER_GROUP_DESCRIBE, 0);
    let mut admin = Admin::connect(mock.addr.clone()).await.unwrap();
    let described = admin
        .consumer_group_describe(&["cg-v0"], false)
        .await
        .unwrap();
    assert_eq!(described.len(), 1);
    assert_eq!(described[0].error_code, 0);
    assert_eq!(described[0].group_id, "cg-v0");
    assert_eq!(
        mock.last_consumer_group_describe_version(),
        Some(0),
        "client must speak ConsumerGroupDescribe v0 when the broker max is 0"
    );
}

#[tokio::test]
async fn describe_groups_follows_group_coordinator() {
    let mock = common::Mock::start_two_node().await;
    mock.move_coordinator();
    let mut admin = Admin::connect(mock.addr.clone()).await.unwrap();

    let first = admin.describe_groups(&["g-desc"], false).await.unwrap();
    assert_eq!(first.len(), 1);
    assert_eq!(first[0].error_code, 0);
    assert_eq!(first[0].group_id, "g-desc");
    assert_eq!(first[0].group_state, "Stable");
    assert_eq!(first[0].protocol_type, "consumer");
    assert_eq!(
        mock.last_describe_groups_node(),
        Some(2),
        "DescribeGroups must land on the group coordinator, not bootstrap"
    );
    assert_eq!(
        mock.last_describe_groups_version(),
        Some(6),
        "Admin must prefer DescribeGroups v6 when the broker advertises it"
    );
    assert!(
        mock.find_coordinator_key_types()
            .contains(&COORDINATOR_GROUP),
        "DescribeGroups must FindCoordinator key_type=0"
    );

    mock.move_coordinator();
    let again = admin.describe_groups(&["g-desc"], false).await.unwrap();
    assert_eq!(again.len(), 1);
    assert_eq!(again[0].error_code, 0);
    assert_eq!(
        again[0].group_state.as_str(),
        "Stable",
        "retry on the new coordinator must still return fixture state, not the 16 empty body"
    );
    assert_eq!(
        mock.describe_groups_not_coordinator(),
        1,
        "stale coordinator must return NOT_COORDINATOR (16) once"
    );
    assert_eq!(
        mock.last_describe_groups_node(),
        Some(1),
        "DescribeGroups must FindCoordinator after NOT_COORDINATOR"
    );
}

#[tokio::test]
async fn describe_groups_batches_find_coordinator() {
    let mock = common::Mock::start().await;
    let mut admin = Admin::connect(mock.addr.clone()).await.unwrap();
    let before_find = mock.find_coordinator_calls();
    let before_desc = mock.describe_groups_calls();
    let described = admin.describe_groups(&["g-a", "g-b"], false).await.unwrap();
    assert_eq!(described.len(), 2);
    assert_eq!(described[0].group_id, "g-a");
    assert_eq!(described[1].group_id, "g-b");
    assert_eq!(described[0].error_code, 0);
    assert_eq!(described[1].error_code, 0);
    assert_eq!(
        mock.last_find_coordinator_key_count(),
        2,
        "describeGroups must send CoordinatorKeys of N on v4+"
    );
    assert_eq!(
        mock.find_coordinator_calls().saturating_sub(before_find),
        1,
        "groups that share a coordinator must be one FindCoordinator"
    );
    assert_eq!(
        mock.last_describe_groups_n(),
        2,
        "describeGroups must send Groups of N on one coordinator"
    );
    assert_eq!(
        mock.describe_groups_calls().saturating_sub(before_desc),
        1,
        "groups that share a coordinator must be one DescribeGroups"
    );
    admin.close().await.unwrap();
}

#[tokio::test]
async fn describe_groups_negotiates_v5_when_broker_caps() {
    let mock = common::Mock::start().await;
    mock.set_api_max(DESCRIBE_GROUPS, 5);
    let mut admin = Admin::connect(mock.addr.clone()).await.unwrap();
    let described = admin.describe_groups(&["g-v5"], true).await.unwrap();
    assert_eq!(described.len(), 1);
    assert_eq!(described[0].error_code, 0);
    assert!(
        described[0].error_message.is_none(),
        "v5 has no ErrorMessage"
    );
    assert_eq!(
        mock.last_describe_groups_version(),
        Some(5),
        "client must speak DescribeGroups v5 when the broker max is 5"
    );
    assert_eq!(
        mock.last_describe_groups_include(),
        Some(true),
        "v5 must send IncludeAuthorizedOperations"
    );
}

#[tokio::test]
async fn describe_groups_negotiates_v4_when_broker_caps() {
    let mock = common::Mock::start().await;
    mock.set_api_max(DESCRIBE_GROUPS, 4);
    let mut admin = Admin::connect(mock.addr.clone()).await.unwrap();
    let described = admin.describe_groups(&["g-v4"], true).await.unwrap();
    assert_eq!(described.len(), 1);
    assert_eq!(described[0].error_code, 0);
    assert_eq!(
        mock.last_describe_groups_version(),
        Some(4),
        "client must speak DescribeGroups v4 when the broker max is 4"
    );
    assert_eq!(
        mock.last_describe_groups_include(),
        Some(true),
        "v4 must send IncludeAuthorizedOperations"
    );
}

#[tokio::test]
async fn describe_groups_negotiates_v0_when_broker_caps() {
    let mock = common::Mock::start().await;
    mock.set_api_max(DESCRIBE_GROUPS, 0);
    let mut admin = Admin::connect(mock.addr.clone()).await.unwrap();
    let described = admin.describe_groups(&["g-v0"], true).await.unwrap();
    assert_eq!(described.len(), 1);
    assert_eq!(described[0].error_code, 0);
    assert_eq!(
        described[0].authorized_operations,
        i32::MIN,
        "v0 has no AuthorizedOperations; decode fills omitted"
    );
    assert_eq!(
        mock.last_describe_groups_version(),
        Some(0),
        "client must speak DescribeGroups v0 when the broker max is 0"
    );
    assert_eq!(
        mock.last_describe_groups_include(),
        Some(false),
        "v0 has no IncludeAuthorizedOperations; decode fills false"
    );
}

#[tokio::test]
async fn describe_groups_negotiates_v2_when_broker_caps() {
    let mock = common::Mock::start().await;
    mock.set_api_max(DESCRIBE_GROUPS, 2);
    let mut admin = Admin::connect(mock.addr.clone()).await.unwrap();
    let described = admin.describe_groups(&["g-v2"], true).await.unwrap();
    assert_eq!(described[0].error_code, 0);
    assert_eq!(
        mock.last_describe_groups_version(),
        Some(2),
        "client must speak DescribeGroups v2 when the broker max is 2"
    );
    assert_eq!(
        mock.last_describe_groups_include(),
        Some(false),
        "v2 must not send IncludeAuthorizedOperations"
    );
}

#[tokio::test]
async fn admin_remove_all_members_from_consumer_group() {
    let mock = common::Mock::start_two_node().await;
    mock.move_coordinator();
    let group = ConsumerGroup::join(
        ConsumerConfig::bootstrap([mock.addr.clone()])
            .max_wait_ms(10)
            .group_instance_id("i-all"),
        "g-rm-all",
        "t",
    )
    .await
    .unwrap();
    let mut admin = Admin::connect(mock.addr.clone()).await.unwrap();
    let removed = admin
        .remove_all_members_from_consumer_group("g-rm-all")
        .await
        .unwrap();
    assert_eq!(removed.len(), 1);
    assert_eq!(removed[0].error_code, 0);
    assert_eq!(removed[0].group_instance_id.as_deref(), Some("i-all"));
    assert!(!removed[0].member_id.is_empty());
    assert_eq!(
        mock.last_describe_groups_node(),
        Some(2),
        "removeAll DescribeGroups must land on the group coordinator"
    );
    assert_eq!(
        mock.last_leave_group_node(),
        Some(2),
        "removeAll LeaveGroup must land on the group coordinator"
    );
    let members = mock.last_leave_group_members().expect("LeaveGroup members");
    assert_eq!(members.len(), 1);
    assert_eq!(members[0].group_instance_id.as_deref(), Some("i-all"));
    assert!(!members[0].member_id.is_empty());
    assert_eq!(
        mock.last_leave_group_version(),
        Some(5),
        "removeAll LeaveGroup must prefer v5 when the broker advertises it"
    );
    assert_eq!(
        members[0].reason.as_deref(),
        Some(DEFAULT_LEAVE_GROUP_REASON)
    );
    let timed = admin
        .remove_all_members_from_consumer_group_timeout("g-rm-all", Duration::from_secs(5))
        .await
        .unwrap();
    assert!(
        timed.is_empty(),
        "timeout overload after removeAll is a no-op when the group is empty"
    );
    admin.close().await.unwrap();
    group.close().await.unwrap();
}

#[tokio::test]
async fn list_groups_follows_broker() {
    let mock = common::Mock::start_two_node().await;
    mock.move_coordinator();
    mock.set_controller(2);
    let mut admin = Admin::connect(mock.addr.clone()).await.unwrap();

    let first = admin.list_groups(&["Stable"], &["classic"]).await.unwrap();
    assert_eq!(first.len(), 1);
    assert_eq!(first[0].group_id, "g");
    assert_eq!(first[0].protocol_type, "consumer");
    assert_eq!(first[0].group_state, "Stable");
    assert_eq!(first[0].group_type, "classic");
    assert_eq!(
        first[0].to_string(),
        "(groupId='g', type=Classic, protocol='consumer', groupState=Stable)"
    );
    assert_eq!(
        mock.last_list_groups_node(),
        Some(1),
        "ListGroups must land on the connected broker, not the coordinator or controller"
    );
    assert_eq!(
        mock.last_list_groups_version(),
        Some(5),
        "Admin must prefer ListGroups v5 when the broker advertises it"
    );
    assert_eq!(
        mock.last_list_groups(),
        Some((vec!["Stable".into()], vec!["classic".into()]))
    );
    assert_eq!(
        mock.last_describe_groups_node(),
        None,
        "ListGroups must not hop via DescribeGroups or FindCoordinator"
    );
    assert_eq!(
        mock.last_alter_client_quotas_node(),
        None,
        "ListGroups must not hop via Metadata controller_id"
    );
    let timed = admin
        .list_groups_timeout(&["Stable"], &["classic"], Duration::from_secs(5))
        .await
        .unwrap();
    assert_eq!(timed.len(), 1);
    assert_eq!(timed[0].group_id, "g");
    let all = admin.list_groups_all().await.unwrap();
    assert_eq!(all.len(), 1);
    assert_eq!(
        mock.last_list_groups(),
        Some((vec![], vec![])),
        "listGroups() sends empty StatesFilter and TypesFilter"
    );
    let timed_all = admin
        .list_groups_all_timeout(Duration::from_secs(5))
        .await
        .unwrap();
    assert_eq!(timed_all.len(), 1);
}

#[tokio::test]
async fn list_groups_negotiates_v4_when_broker_caps() {
    let mock = common::Mock::start().await;
    mock.set_api_max(LIST_GROUPS, 4);
    let mut admin = Admin::connect(mock.addr.clone()).await.unwrap();
    let listed = admin.list_groups(&["Stable"], &["classic"]).await.unwrap();
    assert_eq!(listed.len(), 1);
    assert_eq!(listed[0].group_id, "g");
    assert_eq!(listed[0].group_state, "Stable");
    assert!(
        listed[0].group_type.is_empty(),
        "v4 has no GroupType; decode fills empty"
    );
    assert_eq!(
        listed[0].to_string(),
        "(groupId='g', type=none, protocol='consumer', groupState=Stable)"
    );
    assert_eq!(
        mock.last_list_groups_version(),
        Some(4),
        "client must speak ListGroups v4 when the broker max is 4"
    );
    assert_eq!(
        mock.last_list_groups(),
        Some((vec!["Stable".into()], vec![])),
        "v4 must send StatesFilter and omit TypesFilter"
    );
}

#[tokio::test]
async fn list_groups_negotiates_v3_when_broker_caps() {
    let mock = common::Mock::start().await;
    mock.set_api_max(LIST_GROUPS, 3);
    let mut admin = Admin::connect(mock.addr.clone()).await.unwrap();
    let listed = admin.list_groups(&["Stable"], &["classic"]).await.unwrap();
    assert_eq!(listed[0].group_id, "g");
    assert!(listed[0].group_state.is_empty(), "v3 has no GroupState");
    assert!(listed[0].group_type.is_empty(), "v3 has no GroupType");
    assert_eq!(
        mock.last_list_groups_version(),
        Some(3),
        "client must speak ListGroups v3 when the broker max is 3"
    );
    assert_eq!(
        mock.last_list_groups(),
        Some((vec![], vec![])),
        "v3 must omit StatesFilter and TypesFilter"
    );
}

#[tokio::test]
async fn list_groups_negotiates_v0_when_broker_caps() {
    let mock = common::Mock::start().await;
    mock.set_api_max(LIST_GROUPS, 0);
    let mut admin = Admin::connect(mock.addr.clone()).await.unwrap();
    let listed = admin.list_groups(&["Stable"], &["classic"]).await.unwrap();
    assert_eq!(listed[0].group_id, "g");
    assert_eq!(listed[0].protocol_type, "consumer");
    assert!(listed[0].group_state.is_empty());
    assert!(listed[0].group_type.is_empty());
    assert_eq!(
        mock.last_list_groups_version(),
        Some(0),
        "client must speak ListGroups v0 when the broker max is 0"
    );
    assert_eq!(mock.last_list_groups(), Some((vec![], vec![])));
}

#[tokio::test]
async fn list_consumer_groups_follows_broker() {
    let mock = common::Mock::start_two_node().await;
    mock.move_coordinator();
    mock.set_controller(2);
    let mut admin = Admin::connect(mock.addr.clone()).await.unwrap();

    let first = admin
        .list_consumer_groups(&["Stable"], &["classic"])
        .await
        .unwrap();
    assert_eq!(first.len(), 1);
    assert_eq!(first[0].group_id, "g");
    assert_eq!(first[0].group_id(), "g");
    assert_eq!(
        mock.last_list_groups_node(),
        Some(1),
        "listConsumerGroups must land on the connected broker"
    );
    assert_eq!(
        mock.last_list_groups(),
        Some((vec!["Stable".into()], vec!["classic".into()]))
    );
    assert_eq!(
        mock.last_describe_groups_node(),
        None,
        "listConsumerGroups must not hop via DescribeGroups or FindCoordinator"
    );
    let timed = admin
        .list_consumer_groups_timeout(&["Stable"], &["classic"], Duration::from_secs(5))
        .await
        .unwrap();
    assert_eq!(timed.len(), 1);
    assert_eq!(timed[0].group_id, "g");
    let all = admin.list_consumer_groups_all().await.unwrap();
    assert_eq!(all.len(), 1);
    assert_eq!(
        mock.last_list_groups(),
        Some((vec![], vec![])),
        "listConsumerGroups() sends empty StatesFilter and TypesFilter"
    );
    let timed_all = admin
        .list_consumer_groups_all_timeout(Duration::from_secs(5))
        .await
        .unwrap();
    assert_eq!(timed_all.len(), 1);

    assert_eq!(first[0].group_state(), GroupState::Stable);
    assert_eq!(first[0].group_type(), GroupType::Classic);
    let typed = admin
        .list_groups_with([GroupState::Stable], [GroupType::Classic])
        .await
        .unwrap();
    assert_eq!(typed.len(), 1);
    assert_eq!(
        mock.last_list_groups(),
        Some((vec!["Stable".into()], vec!["Classic".into()])),
        "listGroups(inGroupStates, withTypes) must send Java toString values"
    );
    let timed_typed = admin
        .list_groups_with_timeout(
            [GroupState::Stable],
            [GroupType::Classic],
            Duration::from_secs(5),
        )
        .await
        .unwrap();
    assert_eq!(timed_typed.len(), 1);
    let cg_typed = admin
        .list_consumer_groups_with([GroupState::Empty], [GroupType::Consumer])
        .await
        .unwrap();
    assert_eq!(cg_typed.len(), 1);
    assert_eq!(
        mock.last_list_groups(),
        Some((vec!["Empty".into()], vec!["Consumer".into()]))
    );
    let cg_timed = admin
        .list_consumer_groups_with_timeout(
            [GroupState::Empty],
            [GroupType::Share],
            Duration::from_secs(5),
        )
        .await
        .unwrap();
    assert_eq!(cg_timed.len(), 1);
}

#[tokio::test]
async fn describe_topic_partitions_follows_broker() {
    let mock = common::Mock::start_two_node().await;
    mock.move_coordinator();
    mock.set_controller(2);
    let mut admin = Admin::connect(mock.addr.clone()).await.unwrap();

    let first = admin
        .describe_topic_partitions(&["t"], 2000, None)
        .await
        .unwrap();
    assert_eq!(first.topics.len(), 1);
    assert_eq!(first.topics[0].name.as_deref(), Some("t"));
    assert_eq!(first.topics[0].error_code, 0);
    assert_eq!(first.topics[0].partitions.len(), 1);
    assert_eq!(first.topics[0].partitions[0].error_code, 0);
    assert_eq!(first.topics[0].partitions[0].partition_index, 0);
    assert_eq!(first.next_cursor, None);
    assert_eq!(
        mock.last_describe_topic_partitions_node(),
        Some(1),
        "DescribeTopicPartitions must land on the connected broker, not the coordinator or controller"
    );
    assert_eq!(
        mock.last_describe_topic_partitions(),
        Some((vec!["t".into()], 2000, None))
    );
    assert_eq!(
        mock.last_describe_groups_node(),
        None,
        "DescribeTopicPartitions must not hop via DescribeGroups or FindCoordinator"
    );
    assert_eq!(
        mock.last_alter_client_quotas_node(),
        None,
        "DescribeTopicPartitions must not hop via Metadata controller_id"
    );
    assert_eq!(
        mock.last_delete_share_group_offsets_node(),
        None,
        "DescribeTopicPartitions must not hop via DeleteShareGroupOffsets"
    );
    let timed = admin
        .describe_topic_partitions_timeout(&["t"], 2000, None, Duration::from_secs(5))
        .await
        .unwrap();
    assert_eq!(timed.topics.len(), 1);
    assert_eq!(timed.topics[0].name.as_deref(), Some("t"));
    assert_eq!(
        mock.last_describe_topic_partitions_node(),
        Some(1),
        "describe_topic_partitions_timeout must stay on the connected broker"
    );
    assert_eq!(
        mock.last_describe_topic_partitions(),
        Some((vec!["t".into()], 2000, None))
    );
}

#[tokio::test]
async fn list_config_resources_follows_broker() {
    let mock = common::Mock::start_two_node().await;
    mock.move_coordinator();
    mock.set_controller(2);
    let mut admin = Admin::connect(mock.addr.clone()).await.unwrap();

    let first = admin
        .list_config_resources([ConfigResourceType::ClientMetrics])
        .await
        .unwrap();
    assert_eq!(first.len(), 1);
    assert_eq!(first[0].resource_name, "r");
    assert_eq!(first[0].name(), "r");
    assert_eq!(first[0].resource_type, CONFIG_RESOURCE_CLIENT_METRICS);
    assert_eq!(
        first[0].resource_type(),
        Some(ConfigResourceType::ClientMetrics)
    );
    let listed_as_resource = first[0].to_config_resource();
    assert_eq!(listed_as_resource.name(), "r");
    assert_eq!(
        listed_as_resource.resource_type(),
        Some(ConfigResourceType::ClientMetrics)
    );
    assert_eq!(
        mock.last_list_config_resources_node(),
        Some(1),
        "ListConfigResources must land on the connected broker, not the coordinator or controller"
    );
    assert_eq!(
        mock.last_list_config_resources_version(),
        Some(1),
        "Admin must prefer ListConfigResources v1 when the broker advertises it"
    );
    assert_eq!(
        mock.last_list_config_resources(),
        Some(vec![CONFIG_RESOURCE_CLIENT_METRICS])
    );
    assert_eq!(
        mock.last_describe_groups_node(),
        None,
        "ListConfigResources must not hop via DescribeGroups or FindCoordinator"
    );
    assert_eq!(
        mock.last_alter_client_quotas_node(),
        None,
        "ListConfigResources must not hop via Metadata controller_id"
    );
    assert_eq!(
        mock.last_describe_topic_partitions_node(),
        None,
        "ListConfigResources must not hop via DescribeTopicPartitions"
    );
    let timed = admin
        .list_config_resources_timeout([ConfigResourceType::ClientMetrics], Duration::from_secs(5))
        .await
        .unwrap();
    assert_eq!(timed.len(), 1);
    assert_eq!(timed[0].resource_name, "r");
    let all = admin.list_config_resources_all().await.unwrap();
    assert_eq!(all.len(), 1);
    assert_eq!(
        mock.last_list_config_resources(),
        Some(vec![]),
        "listConfigResources() sends empty ResourceTypes"
    );
    let timed_all = admin
        .list_config_resources_all_timeout(Duration::from_secs(5))
        .await
        .unwrap();
    assert_eq!(timed_all.len(), 1);
}

#[tokio::test]
async fn list_config_resources_negotiates_v0_when_broker_caps() {
    let mock = common::Mock::start().await;
    mock.set_api_max(LIST_CONFIG_RESOURCES, 0);
    let mut admin = Admin::connect(mock.addr.clone()).await.unwrap();
    let listed = admin
        .list_config_resources([ConfigResourceType::Topic])
        .await
        .unwrap();
    assert_eq!(listed.len(), 1);
    assert_eq!(listed[0].resource_name, "r");
    assert_eq!(
        listed[0].resource_type, CONFIG_RESOURCE_CLIENT_METRICS,
        "v0 has no ResourceType; decode fills CLIENT_METRICS"
    );
    assert_eq!(
        mock.last_list_config_resources_version(),
        Some(0),
        "client must speak ListConfigResources v0 when the broker max is 0"
    );
    assert_eq!(
        mock.last_list_config_resources(),
        Some(vec![]),
        "v0 omits ResourceTypes even when the caller passed types"
    );
}

#[tokio::test]
async fn list_client_metrics_resources_follows_broker() {
    let mock = common::Mock::start_two_node().await;
    mock.move_coordinator();
    mock.set_controller(2);
    let mut admin = Admin::connect(mock.addr.clone()).await.unwrap();

    let first = admin.list_client_metrics_resources().await.unwrap();
    assert_eq!(first.len(), 1);
    assert_eq!(first[0].resource_name, "r");
    assert_eq!(first[0].resource_type, CONFIG_RESOURCE_CLIENT_METRICS);
    assert_eq!(
        mock.last_list_config_resources_node(),
        Some(1),
        "listClientMetricsResources must land on the connected broker"
    );
    assert_eq!(
        mock.last_list_config_resources(),
        Some(vec![CONFIG_RESOURCE_CLIENT_METRICS])
    );
    assert_eq!(
        mock.last_describe_groups_node(),
        None,
        "listClientMetricsResources must not hop via DescribeGroups or FindCoordinator"
    );
    let timed = admin
        .list_client_metrics_resources_timeout(Duration::from_secs(5))
        .await
        .unwrap();
    assert_eq!(timed.len(), 1);
    assert_eq!(timed[0].resource_name, "r");
}

#[tokio::test]
async fn get_telemetry_subscriptions_follows_broker() {
    let mock = common::Mock::start_two_node().await;
    mock.move_coordinator();
    mock.set_controller(2);
    let mut admin = Admin::connect(mock.addr.clone()).await.unwrap();

    let first = admin.get_telemetry_subscriptions([0; 16]).await.unwrap();
    assert_eq!(first.error_code, 0);
    assert_eq!(first.error_code(), 0);
    assert_eq!(first.client_instance_id, [0x11; 16]);
    assert_eq!(first.client_instance_id(), Uuid::from_bytes([0x11; 16]));
    assert_eq!(first.subscription_id, 1);
    assert_eq!(first.subscription_id(), 1);
    assert_eq!(first.accepted_compression_types, vec![1]);
    assert_eq!(first.accepted_compression_types(), &[1]);
    assert_eq!(first.push_interval_ms, 1000);
    assert_eq!(first.push_interval_ms(), 1000);
    assert_eq!(first.telemetry_max_bytes, 100);
    assert_eq!(first.telemetry_max_bytes(), 100);
    assert!(first.delta_temporality);
    assert!(first.delta_temporality());
    assert_eq!(first.requested_metrics, vec!["m".to_string()]);
    assert_eq!(first.requested_metrics(), &["m".to_string()]);
    assert_eq!(
        mock.last_get_telemetry_subscriptions_node(),
        Some(1),
        "GetTelemetrySubscriptions must land on the connected broker, not the coordinator or controller"
    );
    assert_eq!(mock.last_get_telemetry_subscriptions(), Some([0; 16]));
    let via_uuid = admin.get_telemetry_subscriptions(Uuid::ZERO).await.unwrap();
    assert_eq!(via_uuid.client_instance_id(), Uuid::from_bytes([0x11; 16]));
    assert_eq!(mock.last_get_telemetry_subscriptions(), Some([0; 16]));
    assert_eq!(
        mock.last_describe_groups_node(),
        None,
        "GetTelemetrySubscriptions must not hop via DescribeGroups or FindCoordinator"
    );
    assert_eq!(
        mock.last_alter_client_quotas_node(),
        None,
        "GetTelemetrySubscriptions must not hop via Metadata controller_id"
    );
    assert_eq!(
        mock.last_list_config_resources_node(),
        None,
        "GetTelemetrySubscriptions must not hop via ListConfigResources"
    );
}

#[tokio::test]
async fn push_telemetry_follows_broker() {
    let mock = common::Mock::start_two_node().await;
    mock.move_coordinator();
    mock.set_controller(2);
    let mut admin = Admin::connect(mock.addr.clone()).await.unwrap();

    let first = admin
        .push_telemetry([0x11; 16], 1, false, 0, b"m")
        .await
        .unwrap();
    assert_eq!(first.error_code, 0);
    assert_eq!(first.error_code(), 0);
    assert_eq!(
        mock.last_push_telemetry_node(),
        Some(1),
        "PushTelemetry must land on the connected broker, not the coordinator or controller"
    );
    assert_eq!(
        mock.last_push_telemetry(),
        Some(common::LastPushTelemetry {
            client_instance_id: [0x11; 16],
            subscription_id: 1,
            terminating: false,
            compression_type: 0,
            metrics: b"m".to_vec(),
        })
    );
    let via_uuid = admin
        .push_telemetry(Uuid::from_bytes([0x11; 16]), 1, false, 0, b"m")
        .await
        .unwrap();
    assert_eq!(via_uuid.error_code(), 0);
    assert_eq!(
        mock.last_push_telemetry(),
        Some(common::LastPushTelemetry {
            client_instance_id: [0x11; 16],
            subscription_id: 1,
            terminating: false,
            compression_type: 0,
            metrics: b"m".to_vec(),
        })
    );
    assert_eq!(
        mock.last_get_telemetry_subscriptions_node(),
        None,
        "PushTelemetry must not hop via GetTelemetrySubscriptions"
    );
    assert_eq!(
        mock.last_describe_groups_node(),
        None,
        "PushTelemetry must not hop via DescribeGroups or FindCoordinator"
    );
    assert_eq!(
        mock.last_alter_client_quotas_node(),
        None,
        "PushTelemetry must not hop via Metadata controller_id"
    );
    assert_eq!(
        mock.last_list_config_resources_node(),
        None,
        "PushTelemetry must not hop via ListConfigResources"
    );
}

#[tokio::test]
async fn assign_replicas_to_dirs_follows_controller() {
    let mock = common::Mock::start_two_node().await;
    mock.set_controller(2);
    let mut admin = Admin::connect(mock.addr.clone()).await.unwrap();

    let dir = AssignReplicasToDirsDirectory::new(
        [0x11; 16],
        vec![AssignReplicasToDirsTopic::new(
            [0x22; 16],
            vec![AssignReplicasToDirsPartition::new(0)],
        )],
    );
    let first = admin
        .assign_replicas_to_dirs(7, -1, vec![dir.clone()])
        .await
        .unwrap();
    assert_eq!(first.error_code, 0);
    assert_eq!(first.error_code(), 0);
    assert_eq!(first.directories.len(), 1);
    assert_eq!(first.directories[0].id, [0x11; 16]);
    assert_eq!(first.directories()[0].id(), Uuid::from_bytes([0x11; 16]));
    assert_eq!(first.directories[0].topics[0].topic_id, [0x22; 16]);
    assert_eq!(
        first.directories()[0].topics()[0].topic_id(),
        Uuid::from_bytes([0x22; 16])
    );
    assert_eq!(
        first.directories[0].topics[0].partitions[0].partition_index,
        0
    );
    assert_eq!(
        first.directories()[0].topics()[0].partitions()[0].partition_index(),
        0
    );
    assert_eq!(first.directories[0].topics[0].partitions[0].error_code, 0);
    assert_eq!(
        first.directories()[0].topics()[0].partitions()[0].error_code(),
        0
    );
    assert_eq!(
        mock.last_assign_replicas_to_dirs_node(),
        Some(2),
        "AssignReplicasToDirs must land on the controller, not bootstrap"
    );
    assert_eq!(
        mock.last_assign_replicas_to_dirs(),
        Some(AssignReplicasToDirsRequest::new(7, -1, vec![dir.clone()]))
    );
    assert_eq!(
        mock.last_push_telemetry_node(),
        None,
        "AssignReplicasToDirs must not hop via PushTelemetry"
    );
    assert_eq!(
        mock.last_describe_groups_node(),
        None,
        "AssignReplicasToDirs must not hop via DescribeGroups or FindCoordinator"
    );

    mock.set_controller(1);
    let again = admin
        .assign_replicas_to_dirs(7, -1, vec![dir.clone()])
        .await
        .unwrap();
    assert_eq!(again.error_code, 0);
    assert_eq!(
        mock.assign_replicas_to_dirs_not_controller(),
        1,
        "stale controller must return NOT_CONTROLLER (41) once"
    );
    assert_eq!(
        mock.last_assign_replicas_to_dirs_node(),
        Some(1),
        "AssignReplicasToDirs must follow Metadata after NOT_CONTROLLER"
    );
    let timed = admin
        .assign_replicas_to_dirs_timeout(7, -1, vec![dir.clone()], Duration::from_secs(5))
        .await
        .unwrap();
    assert_eq!(timed.error_code, 0);
}

#[tokio::test]
async fn alter_replica_log_dirs_follows_broker() {
    let mock = common::Mock::start_two_node().await;
    mock.move_coordinator();
    mock.set_controller(2);
    let mut admin = Admin::connect(mock.addr.clone()).await.unwrap();

    let empty = admin
        .alter_replica_log_dirs_for(Vec::<(TopicPartitionReplica, String)>::new())
        .await
        .unwrap();
    assert!(empty.is_empty());
    assert_eq!(
        mock.last_alter_replica_log_dirs_node(),
        None,
        "empty alter_replica_log_dirs_for is a no-op"
    );

    let dir =
        AlterReplicaLogDirsDirectory::new("/d", vec![AlterReplicaLogDirsTopic::new("t", vec![0])]);
    let first = admin
        .alter_replica_log_dirs(vec![dir.clone()])
        .await
        .unwrap();
    assert_eq!(first.results.len(), 1);
    assert_eq!(first.results[0].topic_name, "t");
    assert_eq!(first.results()[0].topic_name(), "t");
    assert_eq!(first.results[0].partitions[0].partition_index, 0);
    assert_eq!(first.results()[0].partitions()[0].partition_index(), 0);
    assert_eq!(first.results[0].partitions[0].error_code, 0);
    assert_eq!(first.results()[0].partitions()[0].error_code(), 0);
    assert_eq!(
        mock.last_alter_replica_log_dirs_node(),
        Some(1),
        "AlterReplicaLogDirs must land on the connected broker, not the coordinator or controller"
    );
    assert_eq!(
        mock.last_alter_replica_log_dirs_version(),
        Some(2),
        "Admin must prefer AlterReplicaLogDirs v2 when the broker advertises it"
    );
    assert_eq!(
        mock.last_alter_replica_log_dirs(),
        Some(AlterReplicaLogDirsRequest::new(vec![dir]))
    );
    assert_eq!(
        mock.last_assign_replicas_to_dirs_node(),
        None,
        "AlterReplicaLogDirs must not hop via AssignReplicasToDirs"
    );
    assert_eq!(
        mock.last_push_telemetry_node(),
        None,
        "AlterReplicaLogDirs must not hop via PushTelemetry"
    );
    assert_eq!(
        mock.last_describe_groups_node(),
        None,
        "AlterReplicaLogDirs must not hop via DescribeGroups or FindCoordinator"
    );
    assert_eq!(
        mock.last_alter_client_quotas_node(),
        None,
        "AlterReplicaLogDirs must not hop via Metadata controller_id"
    );
    let timed_dir =
        AlterReplicaLogDirsDirectory::new("/d", vec![AlterReplicaLogDirsTopic::new("t", vec![0])]);
    let timed = admin
        .alter_replica_log_dirs_timeout(vec![timed_dir], Duration::from_secs(5))
        .await
        .unwrap();
    assert_eq!(timed.results.len(), 1);
    assert_eq!(timed.results[0].partitions[0].error_code, 0);

    let mapped = admin
        .alter_replica_log_dirs_for([(TopicPartitionReplica::new("t", 0, 2), "/d")])
        .await
        .unwrap();
    assert_eq!(mapped.len(), 1);
    assert_eq!(mapped[0].0, TopicPartitionReplica::new("t", 0, 2));
    assert_eq!(mapped[0].1, 0);
    assert_eq!(
        mock.last_alter_replica_log_dirs_node(),
        Some(2),
        "alter_replica_log_dirs_for must send AlterReplicaLogDirs to the replica broker"
    );
    assert_eq!(
        mock.last_alter_replica_log_dirs(),
        Some(AlterReplicaLogDirsRequest::new(vec![
            AlterReplicaLogDirsDirectory::new(
                "/d",
                vec![AlterReplicaLogDirsTopic::new("t", vec![0])]
            )
        ]))
    );
    let timed_map = admin
        .alter_replica_log_dirs_for_timeout(
            [(TopicPartitionReplica::new("t", 0, 2), "/d")],
            Duration::from_secs(5),
        )
        .await
        .unwrap();
    assert_eq!(timed_map.len(), 1);
    assert_eq!(timed_map[0].1, 0);
    admin.close().await.unwrap();
    mock.hide_api(ALTER_REPLICA_LOG_DIRS);
    let mut admin = Admin::connect(mock.addr.clone()).await.unwrap();
    let hidden =
        AlterReplicaLogDirsDirectory::new("/d", vec![AlterReplicaLogDirsTopic::new("t", vec![0])]);
    let err = admin
        .alter_replica_log_dirs(vec![hidden])
        .await
        .unwrap_err();
    assert!(
        err.to_string().contains("unsupported"),
        "AlterReplicaLogDirs is optional at connect: {err}"
    );
    let classic = admin
        .describe_classic_groups(&["g-classic"], false)
        .await
        .unwrap();
    assert_eq!(classic[0].group_id, "g-classic");
    admin.close().await.unwrap();
}

#[tokio::test]
async fn alter_replica_log_dirs_overlaps_brokers() {
    let mock = common::Mock::start_two_node().await;
    let mut admin = Admin::connect(mock.addr.clone()).await.unwrap();
    mock.set_alter_replica_log_dirs_delay(Duration::from_millis(200));
    let started = std::time::Instant::now();
    let moved = admin
        .alter_replica_log_dirs_for([
            (TopicPartitionReplica::new("t", 0, 1), "/a"),
            (TopicPartitionReplica::new("u", 0, 2), "/b"),
        ])
        .await
        .unwrap();
    assert_eq!(moved.len(), 2);
    assert_eq!(moved[0].0.broker_id, 1);
    assert_eq!(moved[1].0.broker_id, 2);
    assert_eq!(moved[0].1, 0);
    assert_eq!(moved[1].1, 0);
    assert!(
        started.elapsed() < Duration::from_millis(450),
        "replica log directory moves waited for one broker at a time: {:?}",
        started.elapsed()
    );
    let mut nodes = mock.alter_replica_log_dirs_nodes();
    nodes.sort_unstable();
    assert_eq!(nodes, vec![1, 2]);
    admin.close().await.unwrap();
}

#[tokio::test]
async fn alter_replica_log_dirs_negotiates_v1_when_broker_caps() {
    let mock = common::Mock::start().await;
    mock.set_api_max(ALTER_REPLICA_LOG_DIRS, 1);
    let mut admin = Admin::connect(mock.addr.clone()).await.unwrap();
    let dir =
        AlterReplicaLogDirsDirectory::new("/d", vec![AlterReplicaLogDirsTopic::new("t", vec![0])]);
    let resp = admin
        .alter_replica_log_dirs(vec![dir.clone()])
        .await
        .unwrap();
    assert_eq!(resp.results.len(), 1);
    assert_eq!(resp.results[0].topic_name, "t");
    assert_eq!(resp.results[0].partitions[0].error_code, 0);
    assert_eq!(
        mock.last_alter_replica_log_dirs_version(),
        Some(1),
        "client must speak AlterReplicaLogDirs v1 when the broker max is 1"
    );
    assert_eq!(
        mock.last_alter_replica_log_dirs(),
        Some(AlterReplicaLogDirsRequest::new(vec![dir]))
    );
}

#[tokio::test]
async fn describe_log_dirs_follows_broker() {
    let mock = common::Mock::start_two_node().await;
    mock.move_coordinator();
    mock.set_controller(2);
    let mut admin = Admin::connect(mock.addr.clone()).await.unwrap();

    let topics = Some(vec![DescribableLogDirTopic::new("t", vec![0])]);
    let first = admin.describe_log_dirs(topics.clone()).await.unwrap();
    assert_eq!(first.error_code, 0);
    assert_eq!(first.results.len(), 1);
    assert_eq!(first.results[0].log_dir, "/d");
    assert_eq!(first.results[0].error_code, 0);
    assert_eq!(first.error_code(), 0);
    assert_eq!(first.results()[0].log_dir(), "/d");
    assert_eq!(first.results()[0].error_code(), 0);
    assert!(first.results()[0].total_bytes().is_none());
    assert!(first.results()[0].usable_bytes().is_none());
    assert_eq!(first.results()[0].topics()[0].name(), "t");
    assert_eq!(
        first.results()[0].topics()[0].partitions()[0].partition_index(),
        0
    );
    assert_eq!(first.results()[0].topics()[0].partitions()[0].size(), 0);
    assert_eq!(
        first.results()[0].topics()[0].partitions()[0].offset_lag(),
        0
    );
    assert!(!first.results()[0].topics()[0].partitions()[0].is_future());
    assert_eq!(
        first.results()[0].topics()[0].partitions()[0].to_string(),
        "ReplicaInfo(size=0, offsetLag=0, isFuture=false)"
    );
    assert_eq!(first.results[0].topics[0].name, "t");
    assert_eq!(first.results[0].topics[0].partitions[0].partition_index, 0);
    assert_eq!(
        mock.last_describe_log_dirs_node(),
        Some(1),
        "DescribeLogDirs must land on the connected broker, not the coordinator or controller"
    );
    assert_eq!(
        mock.last_describe_log_dirs_version(),
        Some(4),
        "Admin must prefer DescribeLogDirs v4 when the broker advertises it"
    );
    assert_eq!(
        mock.last_describe_log_dirs(),
        Some(DescribeLogDirsRequest::new(topics))
    );
    assert_eq!(
        mock.last_alter_replica_log_dirs_node(),
        None,
        "DescribeLogDirs must not hop via AlterReplicaLogDirs"
    );
    assert_eq!(
        mock.last_assign_replicas_to_dirs_node(),
        None,
        "DescribeLogDirs must not hop via AssignReplicasToDirs"
    );
    assert_eq!(
        mock.last_push_telemetry_node(),
        None,
        "DescribeLogDirs must not hop via PushTelemetry"
    );
    assert_eq!(
        mock.last_describe_groups_node(),
        None,
        "DescribeLogDirs must not hop via DescribeGroups or FindCoordinator"
    );
    assert_eq!(
        mock.last_alter_client_quotas_node(),
        None,
        "DescribeLogDirs must not hop via Metadata controller_id"
    );
    let timed = admin
        .describe_log_dirs_timeout(
            Some(vec![DescribableLogDirTopic::new("t", vec![0])]),
            Duration::from_secs(5),
        )
        .await
        .unwrap();
    assert_eq!(timed.error_code, 0);
    assert_eq!(timed.results[0].log_dir, "/d");
    admin.close().await.unwrap();
    mock.hide_api(DESCRIBE_LOG_DIRS);
    let mut admin = Admin::connect(mock.addr.clone()).await.unwrap();
    let err = admin
        .describe_log_dirs(Some(vec![DescribableLogDirTopic::new("t", vec![0])]))
        .await
        .unwrap_err();
    assert!(
        err.to_string().contains("unsupported"),
        "DescribeLogDirs is optional at connect: {err}"
    );
    let classic = admin
        .describe_classic_groups(&["g-classic"], false)
        .await
        .unwrap();
    assert_eq!(classic[0].group_id, "g-classic");
    admin.close().await.unwrap();
}

#[tokio::test]
async fn describe_features_prefers_api_versions_v4() {
    let mock = common::Mock::start().await;
    let mut admin = Admin::new(AdminConfig::bootstrap([mock.addr.clone()]))
        .await
        .unwrap();
    assert_eq!(
        mock.last_api_versions_version(),
        Some(4),
        "Admin must send ApiVersions v4 on connect"
    );
    let features = admin.describe_features().await.unwrap();
    assert_eq!(
        mock.last_api_versions_version(),
        Some(4),
        "Admin must prefer ApiVersions v4 when the broker advertises it"
    );
    let kraft = features
        .supported_features
        .iter()
        .find(|f| f.name == "kraft.version")
        .expect("kraft.version supported on v4");
    assert_eq!(kraft.min_version, 0);
    assert_eq!(kraft.max_version, 1);
    assert_eq!(
        kraft.to_string(),
        "SupportedVersionRange[min_version:0, max_version:1]"
    );
    let meta = features
        .supported_features
        .iter()
        .find(|f| f.name == "metadata.version")
        .expect("metadata.version supported");
    assert_eq!(meta.min_version, 1);
    assert_eq!(meta.max_version, 20);
    assert_eq!(
        meta.to_string(),
        "SupportedVersionRange[min_version:1, max_version:20]"
    );
    let timed = admin
        .describe_features_timeout(Duration::from_secs(5))
        .await
        .unwrap();
    assert!(timed
        .supported_features
        .iter()
        .any(|f| f.name == "kraft.version"));
}

#[tokio::test]
async fn describe_features_negotiates_v3_when_broker_caps() {
    let mock = common::Mock::start().await;
    mock.set_api_max(API_VERSIONS, 3);
    let mut admin = Admin::new(AdminConfig::bootstrap([mock.addr.clone()]))
        .await
        .unwrap();
    assert_eq!(
        mock.api_versions_versions(),
        vec![4, 3],
        "KIP-511 retries ApiVersions at the advertised max"
    );
    assert_eq!(
        mock.last_api_versions_version(),
        Some(3),
        "connect must land on v3 after UNSUPPORTED_VERSION"
    );
    let features = admin.describe_features().await.unwrap();
    assert_eq!(
        mock.last_api_versions_version(),
        Some(3),
        "client must speak ApiVersions v3 when the broker max is 3"
    );
    assert!(
        features
            .supported_features
            .iter()
            .all(|f| f.name != "kraft.version"),
        "v3 omits SupportedFeatures with MinVersion 0"
    );
    let meta = features
        .supported_features
        .iter()
        .find(|f| f.name == "metadata.version")
        .expect("metadata.version supported on v3");
    assert_eq!(meta.min_version, 1);
    assert_eq!(meta.max_version, 20);
}

#[tokio::test]
async fn describe_log_dirs_negotiates_v1_when_broker_caps() {
    let mock = common::Mock::start().await;
    mock.set_api_max(DESCRIBE_LOG_DIRS, 1);
    let mut admin = Admin::connect(mock.addr.clone()).await.unwrap();
    let topics = Some(vec![DescribableLogDirTopic::new("t", vec![0])]);
    let resp = admin.describe_log_dirs(topics.clone()).await.unwrap();
    assert_eq!(
        resp.error_code, 0,
        "v1 omits top-level ErrorCode; decode fills 0"
    );
    assert_eq!(resp.results.len(), 1);
    assert_eq!(resp.results[0].log_dir, "/d");
    assert_eq!(
        resp.results[0].total_bytes, -1,
        "v1 omits TotalBytes; decode fills -1"
    );
    assert_eq!(
        mock.last_describe_log_dirs_version(),
        Some(1),
        "client must speak DescribeLogDirs v1 when the broker max is 1"
    );
    assert_eq!(
        mock.last_describe_log_dirs(),
        Some(DescribeLogDirsRequest::new(topics))
    );
}

#[tokio::test]
async fn describe_log_dirs_negotiates_v3_when_broker_caps() {
    let mock = common::Mock::start().await;
    mock.set_api_max(DESCRIBE_LOG_DIRS, 3);
    let mut admin = Admin::connect(mock.addr.clone()).await.unwrap();
    let topics = Some(vec![DescribableLogDirTopic::new("t", vec![0])]);
    let resp = admin.describe_log_dirs(topics).await.unwrap();
    assert_eq!(resp.error_code, 0);
    assert_eq!(resp.results[0].log_dir, "/d");
    assert_eq!(
        resp.results[0].total_bytes, -1,
        "v3 omits TotalBytes; decode fills -1"
    );
    assert_eq!(
        mock.last_describe_log_dirs_version(),
        Some(3),
        "client must speak DescribeLogDirs v3 when the broker max is 3"
    );
}

#[tokio::test]
async fn describe_replica_log_dirs_follows_replica_broker() {
    let mock = common::Mock::start_two_node().await;
    mock.move_coordinator();
    mock.set_controller(2);
    let mut admin = Admin::connect(mock.addr.clone()).await.unwrap();

    let empty = admin
        .describe_replica_log_dirs(Vec::<TopicPartitionReplica>::new())
        .await
        .unwrap();
    assert!(empty.is_empty());
    assert_eq!(
        mock.last_describe_log_dirs_node(),
        None,
        "empty describe_replica_log_dirs is a no-op"
    );
    assert_eq!(
        mock.metadata_calls(),
        0,
        "empty input must not send Metadata"
    );

    let described = admin
        .describe_replica_log_dirs([TopicPartitionReplica::new("t", 0, 2)])
        .await
        .unwrap();
    assert_eq!(described.len(), 1);
    assert_eq!(described[0].0.broker_id, 2);
    assert_eq!(format!("{}", described[0].0), "t-0-2");
    assert_eq!(
        described[0].1,
        ReplicaLogDirInfo::new(Some("/d".into()), 0, None, -1)
    );
    assert_eq!(
        format!("{}", described[0].1),
        "ReplicaLogDirInfo(currentReplicaLogDir=/d)"
    );
    assert_eq!(
        mock.last_describe_log_dirs_node(),
        Some(2),
        "describe_replica_log_dirs must send DescribeLogDirs to the replica broker"
    );
    assert_eq!(
        mock.last_describe_log_dirs(),
        Some(DescribeLogDirsRequest::new(Some(vec![
            DescribableLogDirTopic::new("t", vec![0])
        ])))
    );
    assert_eq!(
        mock.last_alter_replica_log_dirs_node(),
        None,
        "describe_replica_log_dirs must not hop via AlterReplicaLogDirs"
    );
    assert_eq!(
        mock.last_assign_replicas_to_dirs_node(),
        None,
        "describe_replica_log_dirs must not hop via AssignReplicasToDirs"
    );
    assert_eq!(
        mock.last_describe_groups_node(),
        None,
        "describe_replica_log_dirs must not hop via DescribeGroups or FindCoordinator"
    );
    let timed = admin
        .describe_replica_log_dirs_timeout(
            [TopicPartitionReplica::new("t", 0, 2)],
            Duration::from_secs(5),
        )
        .await
        .unwrap();
    assert_eq!(timed.len(), 1);
    assert_eq!(timed[0].0.broker_id, 2);
}

#[tokio::test]
async fn describe_replica_log_dirs_overlaps_brokers() {
    let mock = common::Mock::start_two_node().await;
    let mut admin = Admin::connect(mock.addr.clone()).await.unwrap();
    mock.set_describe_log_dirs_delay(Duration::from_millis(200));
    let started = std::time::Instant::now();
    let described = admin
        .describe_replica_log_dirs([
            TopicPartitionReplica::new("t", 0, 1),
            TopicPartitionReplica::new("u", 0, 2),
        ])
        .await
        .unwrap();
    assert_eq!(described.len(), 2);
    assert_eq!(described[0].0.broker_id, 1);
    assert_eq!(described[1].0.broker_id, 2);
    assert_eq!(
        described[0].1,
        ReplicaLogDirInfo::new(Some("/d".into()), 0, None, -1)
    );
    assert_eq!(
        described[1].1,
        ReplicaLogDirInfo::new(Some("/d".into()), 0, None, -1)
    );
    assert!(
        started.elapsed() < Duration::from_millis(450),
        "replica log directories waited for one broker at a time: {:?}",
        started.elapsed()
    );
    let mut nodes = mock.describe_log_dirs_nodes();
    nodes.sort_unstable();
    assert_eq!(nodes, vec![1, 2]);
    admin.close().await.unwrap();
}

#[tokio::test]
async fn describe_broker_log_dirs_follows_each_broker() {
    let mock = common::Mock::start_two_node().await;
    mock.move_coordinator();
    mock.set_controller(2);
    let mut admin = Admin::connect(mock.addr.clone()).await.unwrap();

    let empty = admin
        .describe_broker_log_dirs(Vec::<i32>::new())
        .await
        .unwrap();
    assert!(empty.is_empty());
    assert_eq!(
        mock.last_describe_log_dirs_node(),
        None,
        "empty describe_broker_log_dirs is a no-op"
    );
    assert_eq!(
        mock.metadata_calls(),
        0,
        "empty input must not send Metadata"
    );

    let dirs = admin.describe_broker_log_dirs([1, 2, 1]).await.unwrap();
    assert_eq!(dirs.len(), 2, "duplicate broker ids are sent once");
    assert_eq!(dirs[0].0, 1);
    assert_eq!(dirs[1].0, 2);
    assert_eq!(dirs[0].1.error_code, 0);
    assert_eq!(dirs[1].1.error_code, 0);
    assert_eq!(dirs[0].1.results[0].log_dir, "/d");
    let mut nodes = mock.describe_log_dirs_nodes();
    nodes.sort_unstable();
    assert_eq!(
        nodes,
        vec![1, 2],
        "describeLogDirs must send one DescribeLogDirs to each broker"
    );
    assert_eq!(
        mock.last_describe_log_dirs(),
        Some(DescribeLogDirsRequest::new(None)),
        "Java describeLogDirs uses a null topic array (all dirs)"
    );
    assert_eq!(
        mock.last_alter_replica_log_dirs_node(),
        None,
        "describe_broker_log_dirs must not hop via AlterReplicaLogDirs"
    );
    assert_eq!(
        mock.last_describe_groups_node(),
        None,
        "describe_broker_log_dirs must not hop via DescribeGroups or FindCoordinator"
    );
    let m = admin.metrics();
    assert!(
        m.connections >= 2,
        "describe_broker_log_dirs([1, 2]) opens per-node sockets: {m:?}"
    );
    assert!(m.requests >= 2, "ApiVersions plus DescribeLogDirs: {m:?}");
    assert_eq!(m.errors, 0);
    let timed = admin
        .describe_broker_log_dirs_timeout([1], Duration::from_secs(5))
        .await
        .unwrap();
    assert_eq!(timed.len(), 1);
    assert_eq!(timed[0].0, 1);
    admin.close().await.unwrap();
}

#[tokio::test]
async fn describe_broker_log_dirs_overlaps_brokers() {
    let mock = common::Mock::start_two_node().await;
    let mut admin = Admin::connect(mock.addr.clone()).await.unwrap();
    mock.set_describe_log_dirs_delay(Duration::from_millis(200));
    let started = std::time::Instant::now();
    let dirs = admin.describe_broker_log_dirs([1, 2]).await.unwrap();
    assert_eq!(dirs.len(), 2);
    assert_eq!(dirs[0].0, 1);
    assert_eq!(dirs[1].0, 2);
    assert!(
        started.elapsed() < Duration::from_millis(450),
        "log directories waited for one broker at a time: {:?}",
        started.elapsed()
    );
    let mut nodes = mock.describe_log_dirs_nodes();
    nodes.sort_unstable();
    assert_eq!(nodes, vec![1, 2]);
    admin.close().await.unwrap();
}

#[tokio::test]
async fn create_delegation_token_follows_broker() {
    let mock = common::Mock::start_two_node().await;
    mock.move_coordinator();
    mock.set_controller(2);
    let mut admin = Admin::connect(mock.addr.clone()).await.unwrap();

    let req =
        CreateDelegationTokenRequest::new(None, None, vec![CreatableRenewer::new("User", "r")], -1);
    let first = admin.create_delegation_token(req.clone()).await.unwrap();
    assert_eq!(first.error_code, 0);
    assert_eq!(first.error_code(), 0);
    assert_eq!(first.principal_type, "");
    assert_eq!(first.principal_type(), "");
    assert_eq!(first.principal_name, "");
    assert_eq!(first.token_id, "");
    assert_eq!(first.token_id(), "");
    assert!(first.hmac.is_empty());
    assert!(first.hmac().is_empty());
    assert_eq!(first.hmac_as_base64_string(), "");
    assert_eq!(first.owner_as_string(), ":");
    assert_eq!(
        mock.last_create_delegation_token_node(),
        Some(1),
        "CreateDelegationToken must land on the connected broker, not the coordinator or controller"
    );
    assert_eq!(
        mock.last_create_delegation_token_version(),
        Some(3),
        "Admin must prefer CreateDelegationToken v3 when the broker advertises it"
    );
    assert_eq!(mock.last_create_delegation_token(), Some(req));
    assert_eq!(
        mock.last_describe_log_dirs_node(),
        None,
        "CreateDelegationToken must not hop via DescribeLogDirs"
    );
    assert_eq!(
        mock.last_assign_replicas_to_dirs_node(),
        None,
        "CreateDelegationToken must not hop via AssignReplicasToDirs"
    );
    assert_eq!(
        mock.last_alter_replica_log_dirs_node(),
        None,
        "CreateDelegationToken must not hop via AlterReplicaLogDirs"
    );
    assert_eq!(
        mock.last_describe_groups_node(),
        None,
        "CreateDelegationToken must not hop via DescribeGroups or FindCoordinator"
    );
    assert_eq!(
        mock.last_alter_client_quotas_node(),
        None,
        "CreateDelegationToken must not hop via Metadata controller_id"
    );
    let timed = admin
        .create_delegation_token_timeout(
            CreateDelegationTokenRequest::new(
                None,
                None,
                vec![CreatableRenewer::new("User", "r")],
                -1,
            ),
            Duration::from_secs(5),
        )
        .await
        .unwrap();
    assert_eq!(timed.error_code, 0);
    let defaulted = admin.create_delegation_token_default().await.unwrap();
    assert_eq!(defaulted.error_code, 0);
    assert_eq!(
        mock.last_create_delegation_token(),
        Some(CreateDelegationTokenRequest::default()),
        "createDelegationToken() sends default owner / renewers / maxLifetimeMs -1"
    );
    let timed_default = admin
        .create_delegation_token_default_timeout(Duration::from_secs(5))
        .await
        .unwrap();
    assert_eq!(timed_default.error_code, 0);
    admin.close().await.unwrap();
    mock.hide_api(CREATE_DELEGATION_TOKEN);
    let mut admin = Admin::connect(mock.addr.clone()).await.unwrap();
    let err = admin.create_delegation_token_default().await.unwrap_err();
    assert!(
        err.to_string().contains("unsupported"),
        "CreateDelegationToken is optional at connect: {err}"
    );
    let classic = admin
        .describe_classic_groups(&["g-classic"], false)
        .await
        .unwrap();
    assert_eq!(classic[0].group_id, "g-classic");
    admin.close().await.unwrap();
}

#[tokio::test]
async fn create_delegation_token_negotiates_v1_when_broker_caps() {
    let mock = common::Mock::start().await;
    mock.set_api_max(CREATE_DELEGATION_TOKEN, 1);
    let mut admin = Admin::connect(mock.addr.clone()).await.unwrap();
    let req =
        CreateDelegationTokenRequest::new(Some("User".into()), Some("alice".into()), vec![], -1);
    let resp = admin.create_delegation_token(req).await.unwrap();
    assert_eq!(resp.error_code, 0);
    assert_eq!(
        resp.token_requester_principal_type, "",
        "v1 omits TokenRequesterPrincipalType; decode fills empty"
    );
    assert_eq!(
        resp.token_requester_principal_name, "",
        "v1 omits TokenRequesterPrincipalName; decode fills empty"
    );
    assert_eq!(
        mock.last_create_delegation_token_version(),
        Some(1),
        "client must speak CreateDelegationToken v1 when the broker max is 1"
    );
    assert_eq!(
        mock.last_create_delegation_token(),
        Some(CreateDelegationTokenRequest::new(None, None, vec![], -1)),
        "v1 omits owner on the wire; decode fills None"
    );
}

#[tokio::test]
async fn renew_delegation_token_follows_broker() {
    let mock = common::Mock::start_two_node().await;
    mock.move_coordinator();
    mock.set_controller(2);
    let mut admin = Admin::connect(mock.addr.clone()).await.unwrap();

    let req = RenewDelegationTokenRequest::new(vec![0xaa], -1);
    let first = admin.renew_delegation_token(req.clone()).await.unwrap();
    assert_eq!(first.error_code, 0);
    assert_eq!(first.error_code(), 0);
    assert_eq!(first.expiry_timestamp_ms, 0);
    assert_eq!(first.expiry_timestamp(), 0);
    assert_eq!(
        mock.last_renew_delegation_token_node(),
        Some(1),
        "RenewDelegationToken must land on the connected broker, not the coordinator or controller"
    );
    assert_eq!(
        mock.last_renew_delegation_token_version(),
        Some(2),
        "Admin must prefer RenewDelegationToken v2 when the broker advertises it"
    );
    assert_eq!(mock.last_renew_delegation_token(), Some(req));
    assert_eq!(
        mock.last_create_delegation_token_node(),
        None,
        "RenewDelegationToken must not hop via CreateDelegationToken"
    );
    assert_eq!(
        mock.last_describe_log_dirs_node(),
        None,
        "RenewDelegationToken must not hop via DescribeLogDirs"
    );
    assert_eq!(
        mock.last_assign_replicas_to_dirs_node(),
        None,
        "RenewDelegationToken must not hop via AssignReplicasToDirs"
    );
    assert_eq!(
        mock.last_alter_replica_log_dirs_node(),
        None,
        "RenewDelegationToken must not hop via AlterReplicaLogDirs"
    );
    assert_eq!(
        mock.last_describe_groups_node(),
        None,
        "RenewDelegationToken must not hop via DescribeGroups or FindCoordinator"
    );
    assert_eq!(
        mock.last_alter_client_quotas_node(),
        None,
        "RenewDelegationToken must not hop via Metadata controller_id"
    );
    let timed = admin
        .renew_delegation_token_timeout(
            RenewDelegationTokenRequest::new(vec![0xaa], -1),
            Duration::from_secs(5),
        )
        .await
        .unwrap();
    assert_eq!(timed.error_code, 0);
    let hmac = admin.renew_delegation_token_hmac([0xbb]).await.unwrap();
    assert_eq!(hmac.error_code, 0);
    assert_eq!(
        mock.last_renew_delegation_token(),
        Some(RenewDelegationTokenRequest::new(vec![0xbb], -1)),
        "renewDelegationToken(byte[]) sends hmac and renew_period_ms -1"
    );
    let timed_hmac = admin
        .renew_delegation_token_hmac_timeout([0xcc], Duration::from_secs(5))
        .await
        .unwrap();
    assert_eq!(timed_hmac.error_code, 0);
    admin.close().await.unwrap();
    mock.hide_api(RENEW_DELEGATION_TOKEN);
    let mut admin = Admin::connect(mock.addr.clone()).await.unwrap();
    let err = admin.renew_delegation_token_hmac([0xdd]).await.unwrap_err();
    assert!(
        err.to_string().contains("unsupported"),
        "RenewDelegationToken is optional at connect: {err}"
    );
    let classic = admin
        .describe_classic_groups(&["g-classic"], false)
        .await
        .unwrap();
    assert_eq!(classic[0].group_id, "g-classic");
    admin.close().await.unwrap();
}

#[tokio::test]
async fn renew_delegation_token_negotiates_v1_when_broker_caps() {
    let mock = common::Mock::start().await;
    mock.set_api_max(RENEW_DELEGATION_TOKEN, 1);
    let mut admin = Admin::connect(mock.addr.clone()).await.unwrap();
    let req = RenewDelegationTokenRequest::new(vec![0xaa], -1);
    let resp = admin.renew_delegation_token(req.clone()).await.unwrap();
    assert_eq!(resp.error_code, 0);
    assert_eq!(resp.expiry_timestamp_ms, 0);
    assert_eq!(
        mock.last_renew_delegation_token_version(),
        Some(1),
        "client must speak RenewDelegationToken v1 when the broker max is 1"
    );
    assert_eq!(
        mock.last_renew_delegation_token(),
        Some(req),
        "v1 request fields match v2"
    );
}

#[tokio::test]
async fn expire_delegation_token_follows_broker() {
    let mock = common::Mock::start_two_node().await;
    mock.move_coordinator();
    mock.set_controller(2);
    let mut admin = Admin::connect(mock.addr.clone()).await.unwrap();

    let req = ExpireDelegationTokenRequest::new(vec![0xaa], -1);
    let first = admin.expire_delegation_token(req.clone()).await.unwrap();
    assert_eq!(first.error_code, 0);
    assert_eq!(first.error_code(), 0);
    assert_eq!(first.expiry_timestamp_ms, 0);
    assert_eq!(first.expiry_timestamp(), 0);
    assert_eq!(
        mock.last_expire_delegation_token_node(),
        Some(1),
        "ExpireDelegationToken must land on the connected broker, not the coordinator or controller"
    );
    assert_eq!(
        mock.last_expire_delegation_token_version(),
        Some(2),
        "Admin must prefer ExpireDelegationToken v2 when the broker advertises it"
    );
    assert_eq!(mock.last_expire_delegation_token(), Some(req));
    assert_eq!(
        mock.last_renew_delegation_token_node(),
        None,
        "ExpireDelegationToken must not hop via RenewDelegationToken"
    );
    assert_eq!(
        mock.last_create_delegation_token_node(),
        None,
        "ExpireDelegationToken must not hop via CreateDelegationToken"
    );
    assert_eq!(
        mock.last_describe_log_dirs_node(),
        None,
        "ExpireDelegationToken must not hop via DescribeLogDirs"
    );
    assert_eq!(
        mock.last_assign_replicas_to_dirs_node(),
        None,
        "ExpireDelegationToken must not hop via AssignReplicasToDirs"
    );
    assert_eq!(
        mock.last_alter_replica_log_dirs_node(),
        None,
        "ExpireDelegationToken must not hop via AlterReplicaLogDirs"
    );
    assert_eq!(
        mock.last_describe_groups_node(),
        None,
        "ExpireDelegationToken must not hop via DescribeGroups or FindCoordinator"
    );
    assert_eq!(
        mock.last_alter_client_quotas_node(),
        None,
        "ExpireDelegationToken must not hop via Metadata controller_id"
    );
    let timed = admin
        .expire_delegation_token_timeout(
            ExpireDelegationTokenRequest::new(vec![0xaa], -1),
            Duration::from_secs(5),
        )
        .await
        .unwrap();
    assert_eq!(timed.error_code, 0);
    let hmac = admin.expire_delegation_token_hmac([0xbb]).await.unwrap();
    assert_eq!(hmac.error_code, 0);
    assert_eq!(
        mock.last_expire_delegation_token(),
        Some(ExpireDelegationTokenRequest::new(vec![0xbb], -1)),
        "expireDelegationToken(byte[]) sends hmac and expiry_time_period_ms -1"
    );
    let timed_hmac = admin
        .expire_delegation_token_hmac_timeout([0xcc], Duration::from_secs(5))
        .await
        .unwrap();
    assert_eq!(timed_hmac.error_code, 0);
    admin.close().await.unwrap();
    mock.hide_api(EXPIRE_DELEGATION_TOKEN);
    let mut admin = Admin::connect(mock.addr.clone()).await.unwrap();
    let err = admin
        .expire_delegation_token_hmac([0xdd])
        .await
        .unwrap_err();
    assert!(
        err.to_string().contains("unsupported"),
        "ExpireDelegationToken is optional at connect: {err}"
    );
    let classic = admin
        .describe_classic_groups(&["g-classic"], false)
        .await
        .unwrap();
    assert_eq!(classic[0].group_id, "g-classic");
    admin.close().await.unwrap();
}

#[tokio::test]
async fn expire_delegation_token_negotiates_v1_when_broker_caps() {
    let mock = common::Mock::start().await;
    mock.set_api_max(EXPIRE_DELEGATION_TOKEN, 1);
    let mut admin = Admin::connect(mock.addr.clone()).await.unwrap();
    let req = ExpireDelegationTokenRequest::new(vec![0xaa], -1);
    let resp = admin.expire_delegation_token(req.clone()).await.unwrap();
    assert_eq!(resp.error_code, 0);
    assert_eq!(resp.expiry_timestamp_ms, 0);
    assert_eq!(
        mock.last_expire_delegation_token_version(),
        Some(1),
        "client must speak ExpireDelegationToken v1 when the broker max is 1"
    );
    assert_eq!(
        mock.last_expire_delegation_token(),
        Some(req),
        "v1 request fields match v2"
    );
}

#[tokio::test]
async fn describe_delegation_token_follows_broker() {
    let mock = common::Mock::start_two_node().await;
    mock.move_coordinator();
    mock.set_controller(2);
    let mut admin = Admin::connect(mock.addr.clone()).await.unwrap();

    let req = DescribeDelegationTokenRequest::new(Some(vec![DescribeDelegationTokenOwner::new(
        "User", "r",
    )]));
    let first = admin.describe_delegation_token(req.clone()).await.unwrap();
    assert_eq!(first.error_code, 0);
    assert_eq!(first.error_code(), 0);
    assert!(first.tokens.is_empty());
    assert!(first.tokens().is_empty());
    assert_eq!(
        mock.last_describe_delegation_token_node(),
        Some(1),
        "DescribeDelegationToken must land on the connected broker, not the coordinator or controller"
    );
    assert_eq!(
        mock.last_describe_delegation_token_version(),
        Some(3),
        "Admin must prefer DescribeDelegationToken v3 when the broker advertises it"
    );
    assert_eq!(mock.last_describe_delegation_token(), Some(req));
    assert_eq!(
        mock.last_expire_delegation_token_node(),
        None,
        "DescribeDelegationToken must not hop via ExpireDelegationToken"
    );
    assert_eq!(
        mock.last_renew_delegation_token_node(),
        None,
        "DescribeDelegationToken must not hop via RenewDelegationToken"
    );
    assert_eq!(
        mock.last_create_delegation_token_node(),
        None,
        "DescribeDelegationToken must not hop via CreateDelegationToken"
    );
    assert_eq!(
        mock.last_describe_log_dirs_node(),
        None,
        "DescribeDelegationToken must not hop via DescribeLogDirs"
    );
    assert_eq!(
        mock.last_assign_replicas_to_dirs_node(),
        None,
        "DescribeDelegationToken must not hop via AssignReplicasToDirs"
    );
    assert_eq!(
        mock.last_alter_replica_log_dirs_node(),
        None,
        "DescribeDelegationToken must not hop via AlterReplicaLogDirs"
    );
    assert_eq!(
        mock.last_describe_groups_node(),
        None,
        "DescribeDelegationToken must not hop via DescribeGroups or FindCoordinator"
    );
    assert_eq!(
        mock.last_alter_client_quotas_node(),
        None,
        "DescribeDelegationToken must not hop via Metadata controller_id"
    );
    let timed = admin
        .describe_delegation_token_timeout(
            DescribeDelegationTokenRequest::new(Some(vec![DescribeDelegationTokenOwner::new(
                "User", "r",
            )])),
            Duration::from_secs(5),
        )
        .await
        .unwrap();
    assert_eq!(timed.error_code, 0);
    let all = admin.describe_delegation_tokens().await.unwrap();
    assert_eq!(all.error_code, 0);
    assert_eq!(
        mock.last_describe_delegation_token(),
        Some(DescribeDelegationTokenRequest::default()),
        "describeDelegationToken() sends owners None"
    );
    let timed_all = admin
        .describe_delegation_tokens_timeout(Duration::from_secs(5))
        .await
        .unwrap();
    assert_eq!(timed_all.error_code, 0);
    admin.close().await.unwrap();
    mock.hide_api(DESCRIBE_DELEGATION_TOKEN);
    let mut admin = Admin::connect(mock.addr.clone()).await.unwrap();
    let err = admin.describe_delegation_tokens().await.unwrap_err();
    assert!(
        err.to_string().contains("unsupported"),
        "DescribeDelegationToken is optional at connect: {err}"
    );
    let classic = admin
        .describe_classic_groups(&["g-classic"], false)
        .await
        .unwrap();
    assert_eq!(classic[0].group_id, "g-classic");
    admin.close().await.unwrap();
}

#[tokio::test]
async fn describe_delegation_token_negotiates_v1_when_broker_caps() {
    let mock = common::Mock::start().await;
    mock.set_api_max(DESCRIBE_DELEGATION_TOKEN, 1);
    let mut admin = Admin::connect(mock.addr.clone()).await.unwrap();
    let req = DescribeDelegationTokenRequest::new(Some(vec![DescribeDelegationTokenOwner::new(
        "User", "r",
    )]));
    let resp = admin.describe_delegation_token(req.clone()).await.unwrap();
    assert_eq!(resp.error_code, 0);
    assert!(resp.tokens.is_empty());
    assert_eq!(
        mock.last_describe_delegation_token_version(),
        Some(1),
        "client must speak DescribeDelegationToken v1 when the broker max is 1"
    );
    assert_eq!(
        mock.last_describe_delegation_token(),
        Some(req),
        "v1 request owners match v3"
    );
}

#[tokio::test]
async fn delete_groups_follows_group_coordinator() {
    let mock = common::Mock::start_two_node().await;
    mock.move_coordinator();
    let mut admin = Admin::connect(mock.addr.clone()).await.unwrap();

    let first = admin.delete_groups(&["g-del"]).await.unwrap();
    assert_eq!(first.len(), 1);
    assert_eq!(first[0].error_code, 0);
    assert_eq!(first[0].group_id, "g-del");
    assert_eq!(
        mock.last_delete_groups_node(),
        Some(2),
        "DeleteGroups must land on the group coordinator, not bootstrap"
    );
    assert_eq!(
        mock.last_delete_groups_version(),
        Some(2),
        "Admin must prefer DeleteGroups v2 when the broker advertises it"
    );
    assert!(
        mock.find_coordinator_key_types()
            .contains(&COORDINATOR_GROUP),
        "DeleteGroups must FindCoordinator key_type=0"
    );

    mock.move_coordinator();
    let again = admin.delete_groups(&["g-del"]).await.unwrap();
    assert_eq!(again.len(), 1);
    assert_eq!(again[0].error_code, 0);
    assert_eq!(
        again[0].group_id.as_str(),
        "g-del",
        "retry on the new coordinator must still return fixture group, not the 16 empty body"
    );
    assert_eq!(
        mock.delete_groups_not_coordinator(),
        1,
        "stale coordinator must return NOT_COORDINATOR (16) once"
    );
    assert_eq!(
        mock.last_delete_groups_node(),
        Some(1),
        "DeleteGroups must FindCoordinator after NOT_COORDINATOR"
    );
    let timed = admin
        .delete_groups_timeout(&["g-del"], Duration::from_secs(5))
        .await
        .unwrap();
    assert_eq!(timed.len(), 1);
    assert_eq!(timed[0].group_id, "g-del");
}

#[tokio::test]
async fn delete_groups_batches_find_coordinator() {
    let mock = common::Mock::start().await;
    let mut admin = Admin::connect(mock.addr.clone()).await.unwrap();
    let before_find = mock.find_coordinator_calls();
    let before_del = mock.delete_groups_calls();
    let deleted = admin.delete_groups(&["g-a", "g-b"]).await.unwrap();
    assert_eq!(deleted.len(), 2);
    assert_eq!(deleted[0].group_id, "g-a");
    assert_eq!(deleted[1].group_id, "g-b");
    assert_eq!(deleted[0].error_code, 0);
    assert_eq!(deleted[1].error_code, 0);
    assert_eq!(
        mock.last_find_coordinator_key_count(),
        2,
        "deleteGroups must send CoordinatorKeys of N on v4+"
    );
    assert_eq!(
        mock.find_coordinator_calls().saturating_sub(before_find),
        1,
        "groups that share a coordinator must be one FindCoordinator"
    );
    assert_eq!(
        mock.last_delete_groups_n(),
        2,
        "deleteGroups must send GroupId array of N on one coordinator"
    );
    assert_eq!(
        mock.delete_groups_calls().saturating_sub(before_del),
        1,
        "groups that share a coordinator must be one DeleteGroups"
    );
    admin.close().await.unwrap();
}

#[tokio::test]
async fn delete_groups_negotiates_v1_when_broker_caps() {
    let mock = common::Mock::start().await;
    mock.set_api_max(DELETE_GROUPS, 1);
    let mut admin = Admin::connect(mock.addr.clone()).await.unwrap();
    let deleted = admin.delete_groups(&["g-v1"]).await.unwrap();
    assert_eq!(deleted.len(), 1);
    assert_eq!(deleted[0].error_code, 0);
    assert_eq!(deleted[0].group_id, "g-v1");
    assert_eq!(
        mock.last_delete_groups_version(),
        Some(1),
        "client must speak DeleteGroups v1 when the broker max is 1"
    );
}

#[tokio::test]
async fn delete_groups_negotiates_v0_when_broker_caps() {
    let mock = common::Mock::start().await;
    mock.set_api_max(DELETE_GROUPS, 0);
    let mut admin = Admin::connect(mock.addr.clone()).await.unwrap();
    let deleted = admin.delete_groups(&["g-v0"]).await.unwrap();
    assert_eq!(deleted.len(), 1);
    assert_eq!(deleted[0].error_code, 0);
    assert_eq!(deleted[0].group_id, "g-v0");
    assert_eq!(
        mock.last_delete_groups_version(),
        Some(0),
        "client must speak DeleteGroups v0 when the broker max is 0"
    );
}

#[tokio::test]
async fn delete_share_groups_follows_group_coordinator() {
    let mock = common::Mock::start_two_node().await;
    mock.move_coordinator();
    let mut admin = Admin::connect(mock.addr.clone()).await.unwrap();

    let empty = admin.delete_share_groups(Vec::<&str>::new()).await.unwrap();
    assert!(empty.is_empty());
    assert_eq!(
        mock.last_delete_groups_node(),
        None,
        "empty delete_share_groups is a no-op"
    );

    let first = admin.delete_share_groups(["g-share"]).await.unwrap();
    assert_eq!(first.len(), 1);
    assert_eq!(first[0].error_code, 0);
    assert_eq!(first[0].group_id, "g-share");
    assert_eq!(
        mock.last_delete_groups_node(),
        Some(2),
        "deleteShareGroups must land on the group coordinator"
    );
    assert!(
        mock.find_coordinator_key_types()
            .contains(&COORDINATOR_GROUP),
        "deleteShareGroups must FindCoordinator key_type=0"
    );
    let timed = admin
        .delete_share_groups_timeout(["g-share"], Duration::from_secs(5))
        .await
        .unwrap();
    assert_eq!(timed[0].group_id, "g-share");
    admin.close().await.unwrap();
}

#[tokio::test]
async fn delete_consumer_groups_follows_group_coordinator() {
    let mock = common::Mock::start_two_node().await;
    mock.move_coordinator();
    let mut admin = Admin::connect(mock.addr.clone()).await.unwrap();

    let empty = admin
        .delete_consumer_groups(Vec::<&str>::new())
        .await
        .unwrap();
    assert!(empty.is_empty());
    assert_eq!(
        mock.last_delete_groups_node(),
        None,
        "empty delete_consumer_groups is a no-op"
    );

    let first = admin.delete_consumer_groups(["g-cons"]).await.unwrap();
    assert_eq!(first.len(), 1);
    assert_eq!(first[0].error_code, 0);
    assert_eq!(first[0].group_id, "g-cons");
    assert_eq!(
        mock.last_delete_groups_node(),
        Some(2),
        "deleteConsumerGroups must land on the group coordinator"
    );
    assert!(
        mock.find_coordinator_key_types()
            .contains(&COORDINATOR_GROUP),
        "deleteConsumerGroups must FindCoordinator key_type=0"
    );
    let timed = admin
        .delete_consumer_groups_timeout(["g-cons"], Duration::from_secs(5))
        .await
        .unwrap();
    assert_eq!(timed[0].group_id, "g-cons");
    admin.close().await.unwrap();
}

#[tokio::test]
async fn describe_classic_groups_follows_group_coordinator() {
    let mock = common::Mock::start_two_node().await;
    mock.move_coordinator();
    let mut admin = Admin::connect(mock.addr.clone()).await.unwrap();
    let described = admin
        .describe_classic_groups(&["g-classic"], false)
        .await
        .unwrap();
    assert_eq!(described.len(), 1);
    assert_eq!(described[0].group_id, "g-classic");
    assert_eq!(described[0].error_code, 0);
    assert_eq!(
        mock.last_describe_groups_node(),
        Some(2),
        "describeClassicGroups must land on the group coordinator"
    );
    let timed = admin
        .describe_classic_groups_timeout(&["g-classic"], false, Duration::from_secs(5))
        .await
        .unwrap();
    assert_eq!(timed.len(), 1);
    assert_eq!(timed[0].group_id, "g-classic");
    admin.close().await.unwrap();
}

#[tokio::test]
async fn describe_consumer_groups_follows_group_coordinator() {
    let mock = common::Mock::start_two_node().await;
    mock.move_coordinator();
    let mut admin = Admin::connect(mock.addr.clone()).await.unwrap();
    let described = admin
        .describe_consumer_groups(&["g-cons"], false)
        .await
        .unwrap();
    assert_eq!(described.len(), 1);
    assert_eq!(described[0].group_id(), "g-cons");
    assert_eq!(described[0].error_code(), 0);
    assert!(described[0].is_consumer_protocol());
    assert_eq!(described[0].group_state(), "Stable");
    assert_eq!(described[0].partition_assignor(), "uniform");
    assert_eq!(described[0].group_type(), GroupType::Consumer);
    assert_eq!(described[0].group_epoch(), Some(1));
    assert_eq!(described[0].target_assignment_epoch(), Some(1));
    assert!(!described[0].is_simple_consumer_group());
    assert_eq!(
        mock.last_consumer_group_describe_node(),
        Some(2),
        "describeConsumerGroups must land ConsumerGroupDescribe on the group coordinator"
    );
    assert_eq!(
        mock.last_describe_groups_node(),
        None,
        "successful api 69 must not fall back to DescribeGroups"
    );
    let timed = admin
        .describe_consumer_groups_timeout(&["g-cons"], false, Duration::from_secs(5))
        .await
        .unwrap();
    assert_eq!(timed.len(), 1);
    assert_eq!(timed[0].group_id(), "g-cons");
    assert!(timed[0].is_consumer_protocol());

    mock.set_consumer_group_describe_error("g-classic-fb", error::GROUP_ID_NOT_FOUND);
    let classic = admin
        .describe_consumer_groups(&["g-classic-fb"], false)
        .await
        .unwrap();
    assert_eq!(classic.len(), 1);
    assert!(!classic[0].is_consumer_protocol());
    assert_eq!(classic[0].group_id(), "g-classic-fb");
    assert_eq!(classic[0].group_type(), GroupType::Classic);
    assert!(classic[0].group_epoch().is_none());
    assert!(classic[0].target_assignment_epoch().is_none());
    assert!(!classic[0].is_simple_consumer_group());
    assert_eq!(classic[0].partition_assignor(), "");
    assert_eq!(
        mock.last_describe_groups_node(),
        Some(2),
        "classic fallback must still land DescribeGroups on the group coordinator"
    );

    admin.close().await.unwrap();
    let cg_calls = mock.consumer_group_describe_calls();
    mock.hide_api(CONSUMER_GROUP_DESCRIBE);
    let mut admin = Admin::connect(mock.addr.clone()).await.unwrap();
    let hidden = admin
        .describe_consumer_groups(&["g-cons"], false)
        .await
        .unwrap();
    assert_eq!(hidden.len(), 1);
    assert!(!hidden[0].is_consumer_protocol());
    assert_eq!(
        mock.consumer_group_describe_calls(),
        cg_calls,
        "hidden ConsumerGroupDescribe must not be sent"
    );
    assert_eq!(
        mock.last_describe_groups_node(),
        Some(2),
        "when api 69 is hidden, describeConsumerGroups must DescribeGroups on the coordinator"
    );
    admin.close().await.unwrap();
}

#[tokio::test]
async fn force_terminate_transaction_inits_on_txn_coordinator() {
    let mock = common::Mock::start_two_node().await;
    mock.move_txn_coordinator();
    let mut admin = Admin::connect(mock.addr.clone()).await.unwrap();
    let terminated = admin.force_terminate_transaction("tid-term").await.unwrap();
    assert_eq!(terminated.transactional_id, "tid-term");
    assert_eq!(terminated.producer_id, 1000);
    assert_eq!(
        mock.last_init_producer_id_node(),
        Some(2),
        "forceTerminateTransaction must InitProducerId on the txn coordinator"
    );
    admin.close().await.unwrap();
}

#[tokio::test]
async fn share_group_describe_follows_group_coordinator() {
    let mock = common::Mock::start_two_node().await;
    mock.move_coordinator();
    let mut admin = Admin::connect(mock.addr.clone()).await.unwrap();

    let first = admin
        .share_group_describe(&["sg-desc"], false)
        .await
        .unwrap();
    assert_eq!(first.len(), 1);
    assert_eq!(first[0].error_code, 0);
    assert_eq!(first[0].group_id, "sg-desc");
    assert_eq!(first[0].group_state, "Stable");
    assert_eq!(first[0].group_epoch, 1);
    assert_eq!(first[0].assignor_name, "uniform");
    assert_eq!(
        mock.last_share_group_describe_node(),
        Some(2),
        "ShareGroupDescribe must land on the group coordinator, not bootstrap"
    );
    assert_eq!(
        mock.last_share_group_describe_version(),
        Some(1),
        "Admin must prefer ShareGroupDescribe v1 when the broker advertises it"
    );
    assert!(
        mock.find_coordinator_key_types()
            .contains(&COORDINATOR_GROUP),
        "ShareGroupDescribe must FindCoordinator key_type=0"
    );

    mock.move_coordinator();
    let again = admin
        .share_group_describe(&["sg-desc"], false)
        .await
        .unwrap();
    assert_eq!(again.len(), 1);
    assert_eq!(again[0].error_code, 0);
    assert_eq!(
        again[0].group_state.as_str(),
        "Stable",
        "retry on the new coordinator must still return fixture state, not the 16 empty body"
    );
    assert_eq!(
        mock.share_group_describe_not_coordinator(),
        1,
        "stale coordinator must return NOT_COORDINATOR (16) once"
    );
    assert_eq!(
        mock.last_share_group_describe_node(),
        Some(1),
        "ShareGroupDescribe must FindCoordinator after NOT_COORDINATOR"
    );
    let timed = admin
        .share_group_describe_timeout(&["sg-desc"], false, Duration::from_secs(5))
        .await
        .unwrap();
    assert_eq!(timed.len(), 1);
    assert_eq!(timed[0].group_id, "sg-desc");
}

#[tokio::test]
async fn share_group_describe_batches_find_coordinator() {
    let mock = common::Mock::start().await;
    let mut admin = Admin::connect(mock.addr.clone()).await.unwrap();
    let before_find = mock.find_coordinator_calls();
    let before_desc = mock.share_group_describe_calls();
    let described = admin
        .share_group_describe(&["g-a", "g-b"], false)
        .await
        .unwrap();
    assert_eq!(described.len(), 2);
    assert_eq!(described[0].group_id, "g-a");
    assert_eq!(described[1].group_id, "g-b");
    assert_eq!(described[0].error_code, 0);
    assert_eq!(described[1].error_code, 0);
    assert_eq!(
        mock.last_find_coordinator_key_count(),
        2,
        "shareGroupDescribe must send CoordinatorKeys of N on v4+"
    );
    assert_eq!(
        mock.find_coordinator_calls().saturating_sub(before_find),
        1,
        "groups that share a coordinator must be one FindCoordinator"
    );
    assert_eq!(
        mock.last_share_group_describe_n(),
        2,
        "shareGroupDescribe must send GroupIds of N on one coordinator"
    );
    assert_eq!(
        mock.share_group_describe_calls()
            .saturating_sub(before_desc),
        1,
        "groups that share a coordinator must be one ShareGroupDescribe"
    );
    admin.close().await.unwrap();
}

#[tokio::test]
async fn share_group_describe_negotiates_v0_when_broker_caps() {
    let mock = common::Mock::start().await;
    mock.set_api_max(SHARE_GROUP_DESCRIBE, 0);
    let mut admin = Admin::connect(mock.addr.clone()).await.unwrap();
    let described = admin.share_group_describe(&["sg-v0"], false).await.unwrap();
    assert_eq!(described.len(), 1);
    assert_eq!(described[0].error_code, 0);
    assert_eq!(described[0].group_id, "sg-v0");
    assert_eq!(
        mock.last_share_group_describe_version(),
        Some(0),
        "client must speak ShareGroupDescribe v0 when the broker max is 0"
    );
    admin.close().await.unwrap();
}

#[tokio::test]
async fn describe_share_groups_follows_group_coordinator() {
    let mock = common::Mock::start_two_node().await;
    mock.move_coordinator();
    let mut admin = Admin::connect(mock.addr.clone()).await.unwrap();
    let described = admin
        .describe_share_groups(&["sg-java"], false)
        .await
        .unwrap();
    assert_eq!(described.len(), 1);
    assert_eq!(described[0].group_id(), "sg-java");
    assert_eq!(described[0].error_code(), 0);
    assert_eq!(described[0].group_state(), "Stable");
    assert_eq!(described[0].group_epoch(), 1);
    assert_eq!(described[0].assignment_epoch(), 1);
    assert_eq!(described[0].assignor_name(), "uniform");
    assert!(described[0].members().is_empty());
    assert_eq!(
        mock.last_share_group_describe_node(),
        Some(2),
        "describeShareGroups must land on the group coordinator"
    );
    let timed = admin
        .describe_share_groups_timeout(&["sg-java"], false, Duration::from_secs(5))
        .await
        .unwrap();
    assert_eq!(timed.len(), 1);
    assert_eq!(timed[0].group_id, "sg-java");
    admin.close().await.unwrap();
}

#[tokio::test]
async fn describe_share_group_offsets_follows_group_coordinator() {
    let mock = common::Mock::start_two_node().await;
    mock.move_coordinator();
    let mut admin = Admin::connect(mock.addr.clone()).await.unwrap();

    let first = admin
        .describe_share_group_offsets(&[DescribeShareGroupOffsetsGroup::new("sg-off")])
        .await
        .unwrap();
    assert_eq!(first.len(), 1);
    assert_eq!(first[0].error_code(), 0);
    assert_eq!(first[0].group_id(), "sg-off");
    assert!(first[0].topics().is_empty());
    assert_eq!(
        mock.last_describe_share_group_offsets_node(),
        Some(2),
        "DescribeShareGroupOffsets must land on the group coordinator, not bootstrap"
    );
    assert!(
        mock.find_coordinator_key_types()
            .contains(&COORDINATOR_GROUP),
        "DescribeShareGroupOffsets must FindCoordinator key_type=0"
    );

    mock.move_coordinator();
    let again = admin
        .describe_share_group_offsets(&[DescribeShareGroupOffsetsGroup::new("sg-off")])
        .await
        .unwrap();
    assert_eq!(again.len(), 1);
    assert_eq!(again[0].error_code, 0);
    assert_eq!(
        again[0].group_id.as_str(),
        "sg-off",
        "retry on the new coordinator must still return fixture group, not the 16 empty body"
    );
    assert_eq!(
        mock.describe_share_group_offsets_not_coordinator(),
        1,
        "stale coordinator must return NOT_COORDINATOR (16) once"
    );
    assert_eq!(
        mock.last_describe_share_group_offsets_node(),
        Some(1),
        "DescribeShareGroupOffsets must FindCoordinator after NOT_COORDINATOR"
    );
    let timed_groups = [DescribeShareGroupOffsetsGroup::new("sg-off")];
    let timed = admin
        .describe_share_group_offsets_timeout(&timed_groups, Duration::from_secs(5))
        .await
        .unwrap();
    assert_eq!(timed.len(), 1);
    assert_eq!(timed[0].group_id, "sg-off");
}

#[tokio::test]
async fn describe_share_group_offsets_batches_find_coordinator() {
    let mock = common::Mock::start().await;
    let mut admin = Admin::connect(mock.addr.clone()).await.unwrap();
    let before_find = mock.find_coordinator_calls();
    let before_desc = mock.describe_share_group_offsets_calls();
    let described = admin
        .describe_share_group_offsets(&[
            DescribeShareGroupOffsetsGroup::new("g-a"),
            DescribeShareGroupOffsetsGroup::new("g-b"),
        ])
        .await
        .unwrap();
    assert_eq!(described.len(), 2);
    assert_eq!(described[0].group_id, "g-a");
    assert_eq!(described[1].group_id, "g-b");
    assert_eq!(described[0].error_code, 0);
    assert_eq!(described[1].error_code, 0);
    assert_eq!(
        mock.last_find_coordinator_key_count(),
        2,
        "describeShareGroupOffsets must send CoordinatorKeys of N on v4+"
    );
    assert_eq!(
        mock.find_coordinator_calls().saturating_sub(before_find),
        1,
        "groups that share a coordinator must be one FindCoordinator"
    );
    assert_eq!(
        mock.last_describe_share_group_offsets_n(),
        2,
        "describeShareGroupOffsets must send Groups of N on one coordinator"
    );
    assert_eq!(
        mock.describe_share_group_offsets_calls()
            .saturating_sub(before_desc),
        1,
        "groups that share a coordinator must be one DescribeShareGroupOffsets"
    );
    admin.close().await.unwrap();
}

#[tokio::test]
async fn list_share_group_offsets_follows_group_coordinator() {
    let mock = common::Mock::start_two_node().await;
    mock.move_coordinator();
    let mut admin = Admin::connect(mock.addr.clone()).await.unwrap();
    let listed = admin
        .list_share_group_offsets(&[DescribeShareGroupOffsetsGroup::new("sg-list")])
        .await
        .unwrap();
    assert_eq!(listed.len(), 1);
    assert_eq!(listed[0].group_id, "sg-list");
    assert_eq!(listed[0].error_code, 0);
    assert_eq!(
        mock.last_describe_share_group_offsets_node(),
        Some(2),
        "listShareGroupOffsets must land on the group coordinator"
    );
    let timed_groups = [DescribeShareGroupOffsetsGroup::new("sg-list")];
    let timed = admin
        .list_share_group_offsets_timeout(&timed_groups, Duration::from_secs(5))
        .await
        .unwrap();
    assert_eq!(timed.len(), 1);
    assert_eq!(timed[0].group_id, "sg-list");
    admin.close().await.unwrap();
}

#[tokio::test]
async fn alter_share_group_offsets_follows_group_coordinator() {
    let mock = common::Mock::start_two_node().await;
    mock.move_coordinator();
    let mut admin = Admin::connect(mock.addr.clone()).await.unwrap();

    let first = admin
        .alter_share_group_offsets("sg-alt", &[])
        .await
        .unwrap();
    assert_eq!(first.error_code(), 0);
    assert!(first.topics().is_empty());
    assert_eq!(
        mock.last_alter_share_group_offsets_node(),
        Some(2),
        "AlterShareGroupOffsets must land on the group coordinator, not bootstrap"
    );
    assert!(
        mock.find_coordinator_key_types()
            .contains(&COORDINATOR_GROUP),
        "AlterShareGroupOffsets must FindCoordinator key_type=0"
    );

    mock.move_coordinator();
    let again = admin
        .alter_share_group_offsets("sg-alt", &[AlterShareGroupOffsetsTopic::new("t", vec![])])
        .await
        .unwrap();
    assert_eq!(again.error_code, 0);
    assert!(
        again.topics.is_empty(),
        "retry on the new coordinator must still return fixture empty topics, not the 16 empty body"
    );
    assert_eq!(
        mock.alter_share_group_offsets_not_coordinator(),
        1,
        "stale coordinator must return NOT_COORDINATOR (16) once"
    );
    assert_eq!(
        mock.last_alter_share_group_offsets_node(),
        Some(1),
        "AlterShareGroupOffsets must FindCoordinator after NOT_COORDINATOR"
    );
    let timed_topics = [AlterShareGroupOffsetsTopic::new("t", vec![])];
    let timed = admin
        .alter_share_group_offsets_timeout("sg-alt", &timed_topics, Duration::from_secs(5))
        .await
        .unwrap();
    assert_eq!(timed.error_code, 0);
}

#[tokio::test]
async fn delete_share_group_offsets_follows_group_coordinator() {
    let mock = common::Mock::start_two_node().await;
    mock.move_coordinator();
    let mut admin = Admin::connect(mock.addr.clone()).await.unwrap();

    let first = admin
        .delete_share_group_offsets("sg-del", &[])
        .await
        .unwrap();
    assert_eq!(first.error_code(), 0);
    assert!(first.topics().is_empty());
    assert_eq!(
        mock.last_delete_share_group_offsets_node(),
        Some(2),
        "DeleteShareGroupOffsets must land on the group coordinator, not bootstrap"
    );
    assert!(
        mock.find_coordinator_key_types()
            .contains(&COORDINATOR_GROUP),
        "DeleteShareGroupOffsets must FindCoordinator key_type=0"
    );

    mock.move_coordinator();
    let again = admin
        .delete_share_group_offsets("sg-del", &[DeleteShareGroupOffsetsTopic::new("t")])
        .await
        .unwrap();
    assert_eq!(again.error_code, 0);
    assert!(
        again.topics.is_empty(),
        "retry on the new coordinator must still return fixture empty topics, not the 16 empty body"
    );
    assert_eq!(
        mock.delete_share_group_offsets_not_coordinator(),
        1,
        "stale coordinator must return NOT_COORDINATOR (16) once"
    );
    assert_eq!(
        mock.last_delete_share_group_offsets_node(),
        Some(1),
        "DeleteShareGroupOffsets must FindCoordinator after NOT_COORDINATOR"
    );
    let timed_topics = [DeleteShareGroupOffsetsTopic::new("t")];
    let timed = admin
        .delete_share_group_offsets_timeout("sg-del", &timed_topics, Duration::from_secs(5))
        .await
        .unwrap();
    assert_eq!(timed.error_code, 0);
}

#[tokio::test]
async fn offset_delete_removes_committed_offset() {
    let mock = common::Mock::start().await;
    let mut pcfg = ProducerConfig::bootstrap([mock.addr.clone()]);
    pcfg.linger = Duration::ZERO;
    let producer = Producer::new(pcfg).await.unwrap();
    producer
        .send(ProduceRecord::to("t").value(&b"od-keep"[..]))
        .await
        .unwrap();
    producer.close().await.unwrap();

    let mut ccfg = ConsumerConfig::bootstrap([mock.addr.clone()]);
    ccfg.max_wait_ms = 10;
    let mut g = ConsumerGroup::join(ccfg.clone(), "od-del", "t")
        .await
        .unwrap();
    let recs = g.poll().await.unwrap();
    assert_eq!(recs[0].value.as_deref(), Some(&b"od-keep"[..]));
    g.commit().await.unwrap();
    g.leave().await.unwrap();

    let mut admin = Admin::connect(mock.addr.clone()).await.unwrap();
    let deleted = admin
        .delete_offsets("od-del", [TopicPartition::new("t", 0)])
        .await
        .unwrap();
    assert_eq!(deleted.len(), 1);
    assert_eq!(deleted[0].error_code, 0);
    assert_eq!(
        mock.last_offset_delete_node(),
        Some(1),
        "OffsetDelete must land on the group coordinator"
    );

    let mut g2 = ConsumerGroup::join(ccfg, "od-del", "t").await.unwrap();
    let recs = g2.poll().await.unwrap();
    assert_eq!(
        recs[0].value.as_deref(),
        Some(&b"od-keep"[..]),
        "OffsetDelete must drop the committed offset so rejoin replays"
    );
    g2.leave().await.unwrap();
}

#[tokio::test]
async fn offset_delete_follows_group_coordinator() {
    let mock = common::Mock::start_two_node().await;
    mock.move_coordinator();
    let mut pcfg = ProducerConfig::bootstrap([mock.addr.clone()]);
    pcfg.linger = Duration::ZERO;
    let producer = Producer::new(pcfg).await.unwrap();
    producer
        .send(ProduceRecord::to("t").value(&b"od-coord"[..]))
        .await
        .unwrap();
    producer.close().await.unwrap();

    let mut ccfg = ConsumerConfig::bootstrap([mock.addr.clone()]);
    ccfg.max_wait_ms = 10;
    let mut g = ConsumerGroup::join(ccfg, "od-coord", "t").await.unwrap();
    let recs = g.poll().await.unwrap();
    assert_eq!(recs[0].value.as_deref(), Some(&b"od-coord"[..]));
    g.commit().await.unwrap();
    g.leave().await.unwrap();

    let mut admin = Admin::connect(mock.addr.clone()).await.unwrap();
    let deleted = admin
        .delete_offsets("od-coord", [TopicPartition::new("t", 0)])
        .await
        .unwrap();
    assert_eq!(deleted[0].error_code, 0);
    assert_eq!(
        mock.last_offset_delete_node(),
        Some(2),
        "OffsetDelete must land on the group coordinator, not bootstrap"
    );

    mock.move_coordinator();
    let again = admin
        .delete_offsets("od-coord", [TopicPartition::new("t", 0)])
        .await
        .unwrap();
    assert_eq!(again[0].error_code, 0);
    assert_eq!(
        mock.offset_delete_not_coordinator(),
        1,
        "stale coordinator must return NOT_COORDINATOR (16) once"
    );
    assert_eq!(
        mock.last_offset_delete_node(),
        Some(1),
        "OffsetDelete must FindCoordinator after NOT_COORDINATOR"
    );
    let timed_tp = TopicPartition::new("t", 0);
    let timed = admin
        .delete_offsets_timeout("od-coord", [timed_tp], Duration::from_secs(5))
        .await
        .unwrap();
    assert_eq!(timed[0].error_code, 0);
    admin.close().await.unwrap();
    mock.hide_api(OFFSET_DELETE);
    let mut admin = Admin::connect(mock.addr.clone()).await.unwrap();
    let err = admin
        .delete_offsets("od-coord", [TopicPartition::new("t", 0)])
        .await
        .unwrap_err();
    assert!(
        err.to_string().contains("unsupported"),
        "OffsetDelete is optional at connect: {err}"
    );
    let classic = admin
        .describe_classic_groups(&["g-classic"], false)
        .await
        .unwrap();
    assert_eq!(classic[0].group_id, "g-classic");
    admin.close().await.unwrap();
}

#[tokio::test]
async fn delete_consumer_group_offsets_follows_group_coordinator() {
    let mock = common::Mock::start_two_node().await;
    mock.move_coordinator();
    let mut admin = Admin::connect(mock.addr.clone()).await.unwrap();
    let deleted = admin
        .delete_consumer_group_offsets("g-off", [TopicPartition::new("t", 0)])
        .await
        .unwrap();
    assert_eq!(deleted.len(), 1);
    assert_eq!(deleted[0].error_code, 0);
    assert_eq!(
        mock.last_offset_delete_node(),
        Some(2),
        "deleteConsumerGroupOffsets must land on the group coordinator"
    );
    let timed_tp = TopicPartition::new("t", 0);
    let timed = admin
        .delete_consumer_group_offsets_timeout("g-off", [timed_tp], Duration::from_secs(5))
        .await
        .unwrap();
    assert_eq!(timed[0].error_code, 0);
    admin.close().await.unwrap();
}

#[tokio::test]
async fn admin_against_kafka_if_present() {
    if tokio::net::TcpStream::connect("127.0.0.1:9092")
        .await
        .is_err()
    {
        return;
    }
    let name = format!("pl-admin-{}", std::process::id());
    let mut admin = Admin::connect("127.0.0.1:9092").await.unwrap();
    let broker = admin
        .describe_configs(&[ConfigResource::broker(1)], false)
        .await
        .unwrap();
    assert_eq!(broker[0].error_code, 0, "broker describe: {broker:?}");
    assert!(
        !broker[0].entries.is_empty(),
        "broker describe returned no entries: {broker:?}"
    );
    let _ = admin.delete_topics(&[&name], 10_000).await;
    let created = admin
        .create_topics(
            &[NewTopic::new(&name, 3, 1).config("cleanup.policy", "delete")],
            10_000,
            false,
        )
        .await
        .unwrap();
    assert_eq!(created[0].error_code, 0, "{created:?}");
    let mut described = None;
    for _ in 0..20 {
        let got = admin
            .describe_configs(&[ConfigResource::topic(&name)], false)
            .await
            .unwrap();
        if got[0].error_code == 0 {
            described = Some(got);
            break;
        }
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    let described = described.expect("DescribeConfigs did not see created topic");
    assert!(
        described[0]
            .entries
            .iter()
            .any(|e| e.name == "cleanup.policy"),
        "{described:?}"
    );
    let deleted = admin.delete_topics(&[&name], 10_000).await.unwrap();
    assert_eq!(deleted[0].error_code, 0, "{deleted:?}");
}

#[tokio::test]
async fn produce_mixed_version_two_brokers_both_leader_orders() {
    let mock = common::Mock::start_two_node().await;
    mock.set_node_api_max(1, PRODUCE, 12);
    mock.set_node_api_max(2, PRODUCE, 7);

    // Leader order 1: Node 1 is newer bootstrap broker, Node 2 is older partition leader.
    mock.set_partition_leader("t", 0, 2);
    let mut pcfg1 = ProducerConfig::bootstrap([mock.addr.clone()]);
    pcfg1.linger = Duration::ZERO;
    let producer1 = Producer::new(pcfg1).await.unwrap();
    let md1 = producer1
        .send(
            ProduceRecord::to("t")
                .partition(0)
                .value(&b"msg-older-leader"[..]),
        )
        .await
        .expect("produce to older leader must succeed with negotiated version");
    assert_eq!(md1.offset, 0);
    assert_eq!(
        mock.last_produce_version_for_node(2),
        Some(7),
        "newer bootstrap broker 1 must not force unsupported Produce version on older leader 2"
    );
    producer1.close().await.unwrap();

    // Leader order 2: Node 2 is older bootstrap broker, Node 1 is newer partition leader.
    mock.set_partition_leader("t", 0, 1);
    let node2_addr = mock.broker_addr(2).expect("node 2 address");
    let mut pcfg2 = ProducerConfig::bootstrap([node2_addr]);
    pcfg2.linger = Duration::ZERO;
    let producer2 = Producer::new(pcfg2).await.unwrap();
    let md2 = producer2
        .send(
            ProduceRecord::to("t")
                .partition(0)
                .value(&b"msg-newer-leader"[..]),
        )
        .await
        .expect("produce to newer leader must succeed with negotiated version");
    assert_eq!(md2.offset, 1);
    assert_eq!(
        mock.last_produce_version_for_node(1),
        Some(12),
        "older bootstrap broker 2 must not constrain newer leader 1 below its supported Produce version"
    );
    producer2.close().await.unwrap();
}

#[tokio::test]
async fn produce_throttle_applies_to_second_connection_for_same_broker() {
    let mock = common::Mock::start().await;
    mock.set_topic_partitions("t", 2);
    mock.set_produce_throttles(1, [350]);
    let producer = Producer::new(
        ProducerConfig::bootstrap([mock.addr.clone()])
            .connections(2)
            .linger(Duration::ZERO)
            .batch_records(1),
    )
    .await
    .unwrap();
    let first = producer
        .send(ProduceRecord::to("t").partition(0).value("first"))
        .await
        .unwrap();
    assert_eq!((first.partition, first.offset), (0, 0));
    let start = std::time::Instant::now();
    let second = producer
        .send(ProduceRecord::to("t").partition(1).value("second"))
        .await
        .unwrap();
    assert_eq!((second.partition, second.offset), (1, 0));
    assert!(
        start.elapsed() >= Duration::from_millis(300),
        "broker throttle did not delay its other connection"
    );
    assert_eq!(mock.produce_request_nodes(), [1, 1]);
    producer.close().await.unwrap();
}

#[tokio::test]
async fn produce_throttle_does_not_delay_other_broker() {
    let mock = common::Mock::start_two_node().await;
    mock.set_topic_partitions("t", 2);
    mock.set_partition_leader("t", 0, 1);
    mock.set_partition_leader("t", 1, 2);
    let producer = Producer::new(
        ProducerConfig::bootstrap([mock.addr.clone()])
            .linger(Duration::ZERO)
            .batch_records(1),
    )
    .await
    .unwrap();
    producer
        .send(ProduceRecord::to("t").partition(1).value("warm"))
        .await
        .unwrap();
    mock.set_produce_throttles(1, [1000]);
    producer
        .send(ProduceRecord::to("t").partition(0).value("quota"))
        .await
        .unwrap();
    let start = std::time::Instant::now();
    let clone = producer.clone();
    let slow = tokio::spawn(async move {
        clone
            .send(ProduceRecord::to("t").partition(0).value("slow"))
            .await
    });
    tokio::time::timeout(Duration::from_millis(400), async {
        while producer.metrics().records_queued < 3 {
            tokio::task::yield_now().await;
        }
        let fast = producer
            .send(ProduceRecord::to("t").partition(1).value("fast"))
            .await
            .unwrap();
        assert_eq!((fast.partition, fast.offset), (1, 1));
    })
    .await
    .expect("an unrelated broker must make progress during the quota");
    assert!(!slow.is_finished());
    assert_eq!(slow.await.unwrap().unwrap().offset, 1);
    assert!(start.elapsed() >= Duration::from_millis(900));
    assert_eq!(mock.produce_request_nodes(), [2, 1, 2, 1]);
    assert_eq!(producer.metrics().throttle.responses, 1);
    assert_eq!(producer.metrics().throttle.requested_millis, 1000);
    producer.close().await.unwrap();
}

#[tokio::test]
async fn produce_throttle_version_boundary_and_invalid_values() {
    for version in [3, 5, 6, 8, 9, 12] {
        let mock = common::Mock::start().await;
        mock.set_node_api_max(1, PRODUCE, version);
        let millis = if version < 6 { 60_000 } else { 200 };
        mock.set_produce_throttles(1, [millis, 0, -1, i32::MIN]);
        let producer = Producer::new(
            ProducerConfig::bootstrap([mock.addr.clone()])
                .linger(Duration::ZERO)
                .batch_records(1),
        )
        .await
        .unwrap();
        let mut throttle_elapsed = Duration::ZERO;
        for index in 0..4 {
            let start = std::time::Instant::now();
            let md = tokio::time::timeout(
                Duration::from_secs(2),
                producer.send(ProduceRecord::to("t").value("x")),
            )
            .await
            .expect("legacy/zero/negative quotas must not block")
            .unwrap();
            assert_eq!(md.offset, index);
            if index == 1 {
                throttle_elapsed = start.elapsed();
            }
        }
        assert_eq!(mock.last_produce_version_for_node(1), Some(version));
        let stats = producer.metrics().throttle;
        if version >= 6 {
            assert!(throttle_elapsed >= Duration::from_millis(150));
            assert_eq!(
                (
                    stats.responses,
                    stats.requested_millis,
                    stats.max_millis,
                    stats.invalid_responses
                ),
                (1, 200, 200, 2)
            );
        } else {
            assert_eq!(stats, partitionline::metrics::ThrottleStats::default());
        }
        assert_eq!(producer.metrics().records_acked, 4);
        assert_eq!(producer.metrics().bytes_buffered, 0);
        producer.close().await.unwrap();
    }
}

#[tokio::test]
async fn produce_throttle_expiry_consumes_original_delivery_budget() {
    let mock = common::Mock::start().await;
    mock.set_produce_throttles(1, [1000]);
    let producer = Producer::new(
        ProducerConfig::bootstrap([mock.addr.clone()])
            .linger(Duration::ZERO)
            .batch_records(1)
            .request_timeout(Duration::from_millis(200))
            .delivery_timeout(Duration::from_millis(200)),
    )
    .await
    .unwrap();
    producer
        .send(ProduceRecord::to("t").value("quota"))
        .await
        .unwrap();
    let start = std::time::Instant::now();
    let expired = tokio::time::timeout(
        Duration::from_millis(700),
        producer.send(ProduceRecord::to("t").value("expired")),
    )
    .await
    .unwrap();
    assert!(matches!(expired, Err(Error::Timeout)), "{expired:?}");
    assert!(start.elapsed() >= Duration::from_millis(150));
    assert_eq!(mock.produce_request_nodes(), [1]);
    let metrics = producer.metrics();
    assert_eq!(
        (
            metrics.records_queued,
            metrics.records_acked,
            metrics.produce_errors,
            metrics.bytes_buffered
        ),
        (2, 1, 1, 0)
    );
    producer.close().await.unwrap();
}

#[tokio::test]
async fn produce_throttle_flush_cannot_bypass_quota() {
    let mock = common::Mock::start().await;
    mock.set_produce_throttles(1, [350]);
    let producer = Producer::new(
        ProducerConfig::bootstrap([mock.addr.clone()])
            .linger(Duration::ZERO)
            .batch_records(1),
    )
    .await
    .unwrap();
    producer
        .send(ProduceRecord::to("t").value("quota"))
        .await
        .unwrap();
    producer
        .try_send(ProduceRecord::to("t").value("flush"))
        .unwrap();
    let start = std::time::Instant::now();
    producer.flush().await.unwrap();
    assert!(start.elapsed() >= Duration::from_millis(300));
    assert_eq!(mock.produce_request_nodes(), [1, 1]);
    assert_eq!(producer.metrics().records_acked, 2);
    producer.close().await.unwrap();
}

#[tokio::test]
async fn produce_throttle_close_timeout_interrupts_long_wait() {
    let mock = common::Mock::start().await;
    mock.set_produce_throttles(1, [i32::MAX]);
    let producer = Producer::new(
        ProducerConfig::bootstrap([mock.addr.clone()])
            .linger(Duration::ZERO)
            .batch_records(1),
    )
    .await
    .unwrap();
    producer
        .send(ProduceRecord::to("t").value("quota"))
        .await
        .unwrap();
    let clone = producer.clone();
    let survivor = producer.clone();
    let pending =
        tokio::spawn(async move { clone.send(ProduceRecord::to("t").value("pending")).await });
    tokio::time::timeout(Duration::from_millis(500), async {
        while producer.metrics().records_queued < 2 {
            tokio::task::yield_now().await;
        }
    })
    .await
    .unwrap();
    let tasks = producer.test_worker_tasks();
    let close = tokio::time::timeout(
        Duration::from_millis(500),
        producer.close_timeout(Duration::from_millis(50)),
    )
    .await
    .unwrap();
    assert!(matches!(close, Err(Error::Timeout)), "{close:?}");
    let pending = tokio::time::timeout(Duration::from_millis(500), pending)
        .await
        .unwrap()
        .unwrap();
    assert!(
        matches!(pending, Err(Error::Closed | Error::Timeout)),
        "{pending:?}"
    );
    tokio::time::timeout(Duration::from_millis(500), async {
        while tasks.iter().any(|task| !task.is_finished()) {
            tokio::task::yield_now().await;
        }
    })
    .await
    .unwrap();
    assert_eq!(survivor.metrics().bytes_buffered, 0);
    assert_eq!(mock.produce_request_nodes(), [1]);
    assert!(matches!(
        survivor.send(ProduceRecord::to("t").value("closed")).await,
        Err(Error::Closed)
    ));
}

#[tokio::test]
async fn produce_throttle_reads_inflight_acks_without_unmuting_queued_work() {
    let mock = common::Mock::start().await;
    let producer = Producer::new(
        ProducerConfig::bootstrap([mock.addr.clone()])
            .linger(Duration::ZERO)
            .batch_records(1)
            .max_in_flight(5),
    )
    .await
    .unwrap();
    producer
        .send(ProduceRecord::to("t").value("warm"))
        .await
        .unwrap();
    mock.set_produce_throttles(1, [500, 0, -1]);
    mock.set_produce_delay_times(Duration::from_millis(120), 2);
    // Both calls enqueue before this current-thread executor yields, so the
    // second request can be in flight before the first quota is observed.
    producer
        .try_send(ProduceRecord::to("t").value("first"))
        .unwrap();
    producer
        .try_send(ProduceRecord::to("t").value("inflight"))
        .unwrap();
    tokio::time::timeout(Duration::from_secs(2), async {
        while producer.metrics().records_acked < 2 {
            tokio::task::yield_now().await;
        }
    })
    .await
    .unwrap();
    let start = std::time::Instant::now();
    producer
        .try_send(ProduceRecord::to("t").value("queued"))
        .unwrap();
    tokio::time::timeout(Duration::from_millis(350), async {
        while producer.metrics().records_acked < 3 {
            tokio::task::yield_now().await;
        }
    })
    .await
    .expect("an already transmitted response must remain readable while muted");
    assert_eq!(mock.produce_request_nodes(), [1, 1, 1]);
    producer.flush().await.unwrap();
    assert!(start.elapsed() >= Duration::from_millis(450));
    let metrics = producer.metrics();
    assert_eq!(
        (
            metrics.records_acked,
            metrics.produce_errors,
            metrics.bytes_buffered
        ),
        (4, 0, 0)
    );
    assert_eq!(
        (
            metrics.throttle.responses,
            metrics.throttle.invalid_responses
        ),
        (1, 1)
    );
    producer.close().await.unwrap();
}

#[tokio::test]
async fn produce_throttle_survives_idle_reconnection_and_version_change() {
    let mock = common::Mock::start().await;
    mock.set_produce_throttles(1, [350]);
    let producer = Producer::new(
        ProducerConfig::bootstrap([mock.addr.clone()])
            .linger(Duration::ZERO)
            .batch_records(1)
            .connections_max_idle(Duration::from_millis(30)),
    )
    .await
    .unwrap();
    producer
        .send(ProduceRecord::to("t").value("quota"))
        .await
        .unwrap();
    assert_eq!(mock.last_produce_version_for_node(1), Some(12));
    mock.set_node_api_max(1, PRODUCE, 7);
    let start = std::time::Instant::now();
    let md = producer
        .send(ProduceRecord::to("t").value("reconnect"))
        .await
        .unwrap();
    assert_eq!(md.offset, 1);
    assert!(start.elapsed() >= Duration::from_millis(300));
    assert_eq!(mock.last_produce_version_for_node(1), Some(7));
    assert_eq!(producer.metrics().throttle.responses, 1);
    producer.close().await.unwrap();
}

#[tokio::test]
async fn produce_mixed_version_leader_movement_and_reconnection() {
    let mock = common::Mock::start_two_node().await;
    mock.set_node_api_max(1, PRODUCE, 12);
    mock.set_node_api_max(2, PRODUCE, 7);

    // Initially partition 0 leader is Node 1 (newer).
    mock.set_partition_leader("t", 0, 1);
    let mut pcfg = ProducerConfig::bootstrap([mock.addr.clone()]);
    pcfg.linger = Duration::ZERO;
    let producer = Producer::new(pcfg).await.unwrap();
    let md1 = producer
        .send(
            ProduceRecord::to("t")
                .partition(0)
                .value(&b"msg1-node1"[..]),
        )
        .await
        .unwrap();
    assert_eq!(md1.offset, 0);
    assert_eq!(
        mock.last_produce_version_for_node(1),
        Some(12),
        "produce to node 1 must speak v12"
    );

    // Leader movement: partition 0 moves to Node 2 (older, supports max v7).
    mock.set_partition_leader("t", 0, 2);
    let md2 = producer
        .send(
            ProduceRecord::to("t")
                .partition(0)
                .value(&b"msg2-node2"[..]),
        )
        .await
        .expect("produce after leader movement to older node must succeed with negotiated v7");
    assert_eq!(md2.offset, 1);
    assert_eq!(
        mock.last_produce_version_for_node(2),
        Some(7),
        "leader movement to older node must refresh capabilities and use v7"
    );

    // Reconnection and capability refresh: Node 2 disconnects and upgrades to Produce v8.
    mock.drop_node_connections(2);
    mock.set_node_api_max(2, PRODUCE, 8);
    let md3 = producer
        .send(
            ProduceRecord::to("t")
                .partition(0)
                .value(&b"msg3-node2-v8"[..]),
        )
        .await
        .expect("produce after reconnect must succeed with refreshed capabilities");
    assert_eq!(md3.offset, 2);
    assert_eq!(
        mock.last_produce_version_for_node(2),
        Some(8),
        "reconnection must refresh peer capabilities to v8 and preserve framing"
    );

    producer.close().await.unwrap();
}

#[tokio::test]
async fn produce_mixed_version_multi_partition_distinct_leaders() {
    let mock = common::Mock::start_two_node().await;
    mock.set_topic_partitions("t", 2);
    mock.set_node_api_max(1, PRODUCE, 12);
    mock.set_node_api_max(2, PRODUCE, 7);

    // Partition 0 on Node 1 (v12), partition 1 on Node 2 (v7).
    mock.set_partition_leader("t", 0, 1);
    mock.set_partition_leader("t", 1, 2);

    let mut pcfg = ProducerConfig::bootstrap([mock.addr.clone()]);
    pcfg.linger = Duration::ZERO;
    let producer = Producer::new(pcfg).await.unwrap();

    let md0 = producer
        .send(ProduceRecord::to("t").partition(0).value(&b"part0"[..]))
        .await
        .expect("produce to partition 0 on node 1 must succeed");
    let md1 = producer
        .send(ProduceRecord::to("t").partition(1).value(&b"part1"[..]))
        .await
        .expect("produce to partition 1 on node 2 must succeed");

    assert_eq!(md0.partition, 0);
    assert_eq!(md1.partition, 1);
    assert_eq!(
        mock.last_produce_version_for_node(1),
        Some(12),
        "partition 0 on node 1 must use Produce v12"
    );
    assert_eq!(
        mock.last_produce_version_for_node(2),
        Some(7),
        "partition 1 on node 2 must use Produce v7"
    );

    producer.close().await.unwrap();
}

#[tokio::test]
async fn produce_v12_skip_does_not_suppress_add_partitions_after_move_to_v7() {
    let mock = common::Mock::start_two_node().await;
    mock.set_node_api_max(1, PRODUCE, 12);
    mock.set_node_api_max(2, PRODUCE, 7);
    mock.set_partition_leader("t", 0, 1);

    let mut pcfg = ProducerConfig::bootstrap([mock.addr.clone()]);
    pcfg.linger = Duration::ZERO;
    pcfg.transactional_id = Some("tx-move".into());
    let producer = Producer::new(pcfg).await.unwrap();
    producer.begin_transaction().await.unwrap();
    producer
        .send(ProduceRecord::to("t").partition(0).value(&b"on-v12"[..]))
        .await
        .unwrap();
    assert_eq!(mock.last_produce_version_for_node(1), Some(12));
    assert_eq!(
        mock.add_partitions_to_txn_calls(),
        0,
        "Produce v12 must skip AddPartitionsToTxn"
    );

    mock.set_partition_leader("t", 0, 2);
    producer
        .send(ProduceRecord::to("t").partition(0).value(&b"on-v7"[..]))
        .await
        .expect("produce after movement to a v7 leader must succeed");
    assert_eq!(mock.last_produce_version_for_node(2), Some(7));
    assert!(
        mock.add_partitions_to_txn_calls() >= 1,
        "a v12 skip must not suppress AddPartitionsToTxn after the partition moves to a v7 leader"
    );
    producer.abort_transaction().await.unwrap();
    producer.close().await.unwrap();
}

/// KL03-14: two-member cooperative-sticky transfer history.
///
/// Member A owns both partitions and delivers every record. When member B
/// joins, A's rejoin must revoke exactly one partition, commit that
/// partition's delivered position (auto-commit on), and keep the retained
/// partition's position. B must resume at the committed offset, so no
/// `(partition, offset)` is ever delivered by both owners.
#[tokio::test]
async fn cooperative_transfer_commits_revoked_without_double_delivery() {
    let mock = common::Mock::start().await;
    mock.set_topic_partitions("t", 2);
    let producer =
        Producer::new(ProducerConfig::bootstrap([mock.addr.clone()]).linger(Duration::ZERO))
            .await
            .unwrap();
    for p in [0, 1] {
        for i in 0..3 {
            producer
                .send(
                    ProduceRecord::to("t")
                        .partition(p)
                        .value(format!("p{p}-{i}").into_bytes()),
                )
                .await
                .unwrap();
        }
    }
    producer.close().await.unwrap();

    type RebalanceEvents =
        std::sync::Arc<parking_lot::Mutex<Vec<(Vec<TopicPartition>, Vec<TopicPartition>)>>>;
    let events: RebalanceEvents = std::sync::Arc::new(parking_lot::Mutex::new(Vec::new()));
    let mut a = ConsumerGroup::join_cooperative_sticky(
        ConsumerConfig::bootstrap([mock.addr.clone()])
            .max_wait_ms(10)
            .auto_commit(true)
            .auto_commit_interval(Duration::from_secs(3600))
            .heartbeat_interval(Duration::from_millis(25))
            .on_rebalance({
                let events = std::sync::Arc::clone(&events);
                move |revoked, assigned| {
                    events.lock().push((revoked.to_vec(), assigned.to_vec()));
                }
            }),
        "coop-xfer",
        "t",
    )
    .await
    .unwrap();
    assert_eq!(
        a.assignment().len(),
        2,
        "sole member must own both partitions"
    );

    let mut delivered_a: Vec<(i32, i64)> = Vec::new();
    for _ in 0..10 {
        let recs = a.poll().await.unwrap();
        if recs.is_empty() {
            break;
        }
        for r in recs.iter() {
            delivered_a.push((r.partition, r.offset));
        }
    }
    assert_eq!(delivered_a.len(), 6, "A must deliver every seeded record");
    assert_eq!(
        mock.offset_commit_calls(),
        0,
        "long-interval auto-commit must not fire before the rebalance"
    );
    assert_eq!(mock.committed_offset("coop-xfer", "t", 0), None);
    assert_eq!(mock.committed_offset("coop-xfer", "t", 1), None);
    let bumped = mock.bump_leader_epoch("t", 0);
    let _ = mock.bump_leader_epoch("t", 1);
    assert!(bumped > 0);
    let _ = a.list_offsets("t", 0, LATEST_TIMESTAMP).await.unwrap();
    let _ = a.list_offsets("t", 1, LATEST_TIMESTAMP).await.unwrap();

    let mut b = ConsumerGroup::join_cooperative_sticky(
        ConsumerConfig::bootstrap([mock.addr.clone()])
            .max_wait_ms(10)
            .heartbeat_interval(Duration::from_millis(25)),
        "coop-xfer",
        "t",
    )
    .await
    .unwrap();

    // Force A's rebalance deterministically instead of waiting on the
    // background heartbeat to observe the new generation.
    a.enforce_rebalance();
    let _ = a.poll().await.unwrap();
    let kept = a.assignment();
    assert_eq!(
        kept.len(),
        1,
        "cooperative round must revoke exactly one partition, kept {kept:?}"
    );
    let revoked_partition = if kept[0].partition == 0 { 1 } else { 0 };

    assert_eq!(
        mock.committed_offset("coop-xfer", "t", revoked_partition),
        Some(3),
        "revoke must commit the revoked partition's delivered position"
    );
    let mut admin = Admin::connect(mock.addr.clone()).await.unwrap();
    let listed = admin
        .list_consumer_group_offsets("coop-xfer", [TopicPartition::new("t", revoked_partition)])
        .await
        .unwrap();
    assert_eq!(
        listed[0].1.leader_epoch,
        Some(0),
        "revoke must commit the fetched epoch, not metadata epoch {bumped}"
    );
    assert_eq!(
        mock.committed_offset("coop-xfer", "t", kept[0].partition),
        None,
        "the retained partition must not commit at revoke time"
    );

    {
        let events = events.lock();
        assert_eq!(
            events.len(),
            2,
            "listener must see join then one revoke round, got {events:?}"
        );
        assert!(events[0].0.is_empty(), "first join revokes nothing");
        assert_eq!(events[0].1.len(), 2, "first join assigns both");
        assert_eq!(
            events[1].0,
            vec![TopicPartition::new("t", revoked_partition)],
            "revoke round must report the revoked partition"
        );
        assert!(events[1].1.is_empty(), "revoke round assigns nothing new");
    }

    // B must pick up the revoked partition and resume at the committed
    // offset. New records appended after the transfer pin the resume point:
    // anything below offset 3 would be a redelivery of A's history.
    let producer =
        Producer::new(ProducerConfig::bootstrap([mock.addr.clone()]).linger(Duration::ZERO))
            .await
            .unwrap();
    for i in 3..5 {
        producer
            .send(
                ProduceRecord::to("t")
                    .partition(revoked_partition)
                    .value(format!("new-{i}").into_bytes()),
            )
            .await
            .unwrap();
    }
    producer.close().await.unwrap();

    // Force B's rejoin deterministically: an empty-assignment poll loop can
    // spin faster than the background heartbeat observes the new generation.
    b.enforce_rebalance();
    let mut delivered_b: Vec<(i32, i64)> = Vec::new();
    for _ in 0..60 {
        let recs = b.poll().await.unwrap();
        for r in recs.iter() {
            delivered_b.push((r.partition, r.offset));
        }
        if delivered_b.len() >= 2 {
            break;
        }
    }
    assert_eq!(
        b.assignment(),
        vec![TopicPartition::new("t", revoked_partition)],
        "B must own exactly the revoked partition"
    );
    assert_eq!(
        delivered_b,
        vec![(revoked_partition, 3), (revoked_partition, 4)],
        "B must resume at the committed offset without redelivering A's history"
    );
    for dup in &delivered_b {
        assert!(
            !delivered_a.contains(dup),
            "no (partition, offset) may be delivered by both owners, dup {dup:?}"
        );
    }

    // The retained partition keeps its position: A still owns it and serves
    // newly appended records from offset 3.
    let producer =
        Producer::new(ProducerConfig::bootstrap([mock.addr.clone()]).linger(Duration::ZERO))
            .await
            .unwrap();
    producer
        .send(
            ProduceRecord::to("t")
                .partition(kept[0].partition)
                .value(&b"kept-new"[..]),
        )
        .await
        .unwrap();
    producer.close().await.unwrap();
    let mut kept_new: Vec<(i32, i64)> = Vec::new();
    for _ in 0..20 {
        let recs = a.poll().await.unwrap();
        for r in recs.iter() {
            kept_new.push((r.partition, r.offset));
        }
        if !kept_new.is_empty() {
            break;
        }
    }
    assert_eq!(
        kept_new,
        vec![(kept[0].partition, 3)],
        "retained partition must resume at its kept position"
    );

    b.leave().await.unwrap();
    a.leave().await.unwrap();
}

/// KL03-15: a fenced KIP-848 member must rejoin on the next poll instead of
/// fetching and committing with a fenced epoch.
#[tokio::test]
async fn kip848_rejoins_after_fencing_without_stale_commit() {
    let mock = common::Mock::start().await;
    let producer =
        Producer::new(ProducerConfig::bootstrap([mock.addr.clone()]).linger(Duration::ZERO))
            .await
            .unwrap();
    producer
        .send(ProduceRecord::to("t").value(&b"v"[..]))
        .await
        .unwrap();
    producer.close().await.unwrap();

    let mut ccfg = ConsumerConfig::bootstrap([mock.addr.clone()]);
    ccfg.max_wait_ms = 10;
    let mut g = ConsumerGroup::join_consumer(ccfg, "fence-848", "t")
        .await
        .unwrap();
    let recs = g.poll().await.unwrap();
    assert_eq!(recs.len(), 1);
    g.commit().await.unwrap();
    let member = mock.last_offset_commit_member().expect("commit member");
    let epoch = mock.last_offset_commit_generation().expect("commit epoch");
    assert_eq!(mock.committed_offset("fence-848", "t", 0), Some(1));

    let joins_before = mock
        .cg_heartbeat_acks()
        .iter()
        .filter(|(_, e, _)| *e == 0)
        .count();
    assert_eq!(joins_before, 1, "exactly the initial join so far");

    mock.set_cg_heartbeat_error_times(error::FENCED_MEMBER_EPOCH, 1);
    let deadline = tokio::time::Instant::now() + Duration::from_secs(5);
    loop {
        let _ = g.poll().await;
        let joins = mock
            .cg_heartbeat_acks()
            .iter()
            .filter(|(_, e, _)| *e == 0)
            .count();
        if joins > joins_before {
            break;
        }
        assert!(
            tokio::time::Instant::now() < deadline,
            "fenced KIP-848 member never rejoined"
        );
        tokio::time::sleep(Duration::from_millis(50)).await;
    }

    let recs = g.poll().await.unwrap();
    assert!(recs.is_empty());
    g.commit().await.unwrap();
    assert_eq!(
        mock.last_offset_commit_member().as_deref(),
        Some(member.as_str()),
        "post-rejoin commits must carry the current member id"
    );
    assert_eq!(
        mock.last_offset_commit_generation(),
        Some(epoch),
        "post-rejoin commits must carry the fresh epoch, never the fenced one"
    );
    assert_eq!(mock.committed_offset("fence-848", "t", 0), Some(1));
    g.leave().await.unwrap();
}

/// KL03-15: the client must adopt a broker-rotated member id for heartbeats,
/// commits and leave.
#[tokio::test]
async fn kip848_adopts_changed_member_id() {
    let mock = common::Mock::start().await;
    let mut ccfg = ConsumerConfig::bootstrap([mock.addr.clone()]);
    ccfg.max_wait_ms = 10;
    let mut g = ConsumerGroup::join_consumer(ccfg, "rot-848", "t")
        .await
        .unwrap();
    let _ = g.poll().await.unwrap();
    g.commit().await.unwrap();
    let old = mock.last_offset_commit_member().expect("commit member");

    mock.rotate_cg_heartbeat_member_id("k-rotated");
    common::wait_pred("heartbeat with rotated id", || {
        mock.cg_heartbeat_acks()
            .iter()
            .any(|(m, _, _)| m == "k-rotated")
    })
    .await;

    let _ = g.poll().await.unwrap();
    g.commit().await.unwrap();
    assert_ne!(old, "k-rotated");
    assert_eq!(
        mock.last_offset_commit_member().as_deref(),
        Some("k-rotated"),
        "commits must adopt the rotated member id"
    );
    g.leave().await.unwrap();
}

/// KL03-15: lost heartbeat responses must not disturb the membership: the
/// loop reconnects and resumes, and commits keep the current epoch.
#[tokio::test]
async fn kip848_recovers_after_lost_heartbeat_responses() {
    let mock = common::Mock::start().await;
    let producer =
        Producer::new(ProducerConfig::bootstrap([mock.addr.clone()]).linger(Duration::ZERO))
            .await
            .unwrap();
    producer
        .send(ProduceRecord::to("t").value(&b"v"[..]))
        .await
        .unwrap();
    producer.close().await.unwrap();

    let mut ccfg = ConsumerConfig::bootstrap([mock.addr.clone()]);
    ccfg.max_wait_ms = 10;
    let mut g = ConsumerGroup::join_consumer(ccfg, "lost-848", "t")
        .await
        .unwrap();
    let recs = g.poll().await.unwrap();
    assert_eq!(recs.len(), 1);
    g.commit().await.unwrap();
    let epoch = mock.last_offset_commit_generation().expect("commit epoch");

    let before = mock.cg_heartbeat_calls();
    mock.set_cg_heartbeat_drop_times(3);
    common::wait_pred("heartbeats resume after drops", || {
        mock.cg_heartbeat_calls() >= before + 4
    })
    .await;

    let recs = g.poll().await.unwrap();
    assert!(recs.is_empty());
    g.commit().await.unwrap();
    assert_eq!(
        mock.last_offset_commit_generation(),
        Some(epoch),
        "commits after lost responses must keep the current epoch"
    );
    assert_eq!(mock.committed_offset("lost-848", "t", 0), Some(1));
    g.leave().await.unwrap();
}

/// KL03-15: a new KIP-848 assignment must be echoed back only after the poll
/// path applies it locally.
#[tokio::test]
async fn kip848_acks_assignment_only_after_apply() {
    let mock = common::Mock::start().await;
    mock.set_topic_partitions("t", 2);
    let mut ccfg = ConsumerConfig::bootstrap([mock.addr.clone()]);
    ccfg.max_wait_ms = 10;
    let mut a = ConsumerGroup::join_consumer(ccfg.clone(), "ack-848", "t")
        .await
        .unwrap();
    assert_eq!(a.assignment().len(), 2);
    let _ = a.poll().await.unwrap();

    let b = ConsumerGroup::join_consumer(ccfg, "ack-848", "t")
        .await
        .unwrap();
    assert_eq!(
        b.assignment().len(),
        1,
        "second member takes one partition at join"
    );

    // B's join shrinks A to one partition at epoch 2. A's heartbeats must
    // carry no assignment echo until a poll applies the shrink.
    common::wait_pred("A heartbeats at new epoch without ack", || {
        mock.cg_heartbeat_acks()
            .iter()
            .any(|(_, e, ack)| *e == 2 && ack.is_none())
    })
    .await;
    let before_poll = mock.cg_heartbeat_acks();
    assert!(
        before_poll
            .iter()
            .filter(|(_, e, _)| *e == 2)
            .all(|(_, _, ack)| ack.is_none()),
        "no epoch-2 heartbeat may echo the assignment before poll applies it: {before_poll:?}"
    );

    let deadline = tokio::time::Instant::now() + Duration::from_secs(2);
    loop {
        let _ = a.poll().await.unwrap();
        if a.assignment().len() == 1 {
            break;
        }
        assert!(
            tokio::time::Instant::now() < deadline,
            "A never applied the shrink"
        );
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    let kept = a.assignment()[0].partition;
    common::wait_pred("A heartbeats the applied assignment", || {
        mock.cg_heartbeat_acks()
            .iter()
            .any(|(_, e, ack)| *e == 2 && ack.as_deref() == Some(&[kept][..]))
    })
    .await;

    let a_parts: std::collections::HashSet<i32> =
        a.assignment().iter().map(|tp| tp.partition).collect();
    let b_parts: std::collections::HashSet<i32> =
        b.assignment().iter().map(|tp| tp.partition).collect();
    assert!(
        a_parts.is_disjoint(&b_parts) && a_parts.len() + b_parts.len() == 2,
        "members must split without overlap, got a={a_parts:?} b={b_parts:?}"
    );
    a.leave().await.unwrap();
    b.leave().await.unwrap();
}

/// An assignment applied while a heartbeat is in flight must still be
/// acknowledged: that heartbeat's response answers a request without the ack.
#[tokio::test]
async fn kip848_ack_survives_a_heartbeat_already_in_flight() {
    let mock = common::Mock::start().await;
    mock.set_topic_partitions("t", 2);
    let mut ccfg = ConsumerConfig::bootstrap([mock.addr.clone()]);
    ccfg.max_wait_ms = 10;
    let mut a = ConsumerGroup::join_consumer(ccfg.clone(), "ack-flight-848", "t")
        .await
        .unwrap();
    let _ = a.poll().await.unwrap();
    let b = ConsumerGroup::join_consumer(ccfg, "ack-flight-848", "t")
        .await
        .unwrap();
    common::wait_pred("A heartbeats at the new epoch", || {
        mock.cg_heartbeat_acks()
            .iter()
            .any(|(_, epoch, ack)| *epoch == 2 && ack.is_none())
    })
    .await;

    // Heartbeats leave every 150 ms and now take 600 ms to answer, so one is
    // in flight when the poll applies the smaller assignment.
    mock.set_cg_heartbeat_delay(Duration::from_millis(600));
    tokio::time::sleep(Duration::from_millis(300)).await;
    let _ = a.poll().await.unwrap();
    assert_eq!(a.assignment().len(), 1, "poll applies the shrink");
    mock.set_cg_heartbeat_delay(Duration::ZERO);

    let kept = a.assignment()[0].partition;
    common::wait_pred("A acknowledges the applied assignment", || {
        mock.cg_heartbeat_acks()
            .iter()
            .any(|(_, epoch, ack)| *epoch == 2 && ack.as_deref() == Some(&[kept][..]))
    })
    .await;
    a.leave().await.unwrap();
    b.leave().await.unwrap();
}

/// KL03-15: malformed heartbeat responses must surface from poll as an
/// INVALID_REQUEST broker error instead of spinning silently in the loop.
/// A short burst keeps the test deterministic: no healthy heartbeat can
/// clear the sticky error before the asserting poll runs.
#[tokio::test]
async fn kip848_decode_failure_surfaces_in_poll() {
    let mock = common::Mock::start().await;
    mock.set_cg_heartbeat_interval_ms(300);
    let mut ccfg = ConsumerConfig::bootstrap([mock.addr.clone()]);
    ccfg.max_wait_ms = 10;
    let mut g = ConsumerGroup::join_consumer(ccfg, "dec-848", "t")
        .await
        .unwrap();
    let _ = g.poll().await.unwrap();

    mock.set_cg_heartbeat_corrupt_times(3);
    let calls_before = mock.cg_heartbeat_calls();
    common::wait_pred("corrupt heartbeat consumed", || {
        mock.cg_heartbeat_calls() > calls_before
    })
    .await;
    tokio::time::sleep(Duration::from_millis(100)).await;
    let err = g.poll().await.unwrap_err();
    assert_eq!(
        err.broker_code(),
        Some(error::INVALID_REQUEST),
        "decode failure must surface, got {err}"
    );

    let deadline = tokio::time::Instant::now() + Duration::from_secs(5);
    loop {
        match g.poll().await {
            Ok(_) => break,
            Err(e) => {
                assert!(
                    tokio::time::Instant::now() < deadline,
                    "polls never recovered after decode failure: {e}"
                );
                tokio::time::sleep(Duration::from_millis(50)).await;
            }
        }
    }
    g.leave().await.unwrap();
}

#[tokio::test]
async fn elect_leaders_versions_and_typed_policy_roundtrip() {
    for version in [0, 1, 2] {
        let mock = common::Mock::start().await;
        mock.set_api_max(partitionline::protocol::api_keys::ELECT_LEADERS, version);
        let mut admin = Admin::connect(&mock.addr).await.unwrap();
        let selection = vec![TopicPartition::new("t", 0)];
        let result = admin
            .elect_leaders(partitionline::ElectLeadersOptions {
                election_type: if version == 0 {
                    partitionline::ElectionType::Preferred
                } else {
                    partitionline::ElectionType::Unclean
                },
                partitions: Some(selection),
                timeout: Some(Duration::from_secs(2)),
            })
            .await
            .unwrap();
        assert_eq!(result.error_code, 0);
        assert_eq!(result.results[0].partitions[0].error_code, 0);
        let requests = mock.elect_leaders_requests();
        assert_eq!(requests.len(), 1);
        assert_eq!(requests[0].1, version);
        assert_eq!(
            requests[0].2.election_type,
            if version == 0 { 0 } else { 1 }
        );
        assert_eq!(requests[0].2.topics.as_ref().unwrap()[0].partitions, [0]);
        assert!((1..=2000).contains(&requests[0].2.timeout_ms));
        admin.close().await.unwrap();
    }
}

#[tokio::test]
async fn elect_leaders_unsupported_and_invalid_options_issue_no_election_rpc() {
    let mock = common::Mock::start().await;
    mock.set_api_max(partitionline::protocol::api_keys::ELECT_LEADERS, 0);
    let mut admin = Admin::connect(&mock.addr).await.unwrap();
    let err = admin
        .elect_leaders(partitionline::ElectLeadersOptions {
            election_type: partitionline::ElectionType::Unclean,
            ..Default::default()
        })
        .await
        .unwrap_err();
    assert!(matches!(err, Error::Unsupported(_)));
    assert!(mock.elect_leaders_requests().is_empty());
    assert!(matches!(
        admin
            .elect_leaders(partitionline::ElectLeadersOptions {
                partitions: Some(vec![TopicPartition::new("t", -1)]),
                ..Default::default()
            })
            .await
            .unwrap_err(),
        Error::Protocol(_)
    ));
    assert!(matches!(
        admin
            .elect_leaders(partitionline::ElectLeadersOptions {
                timeout: Some(Duration::ZERO),
                ..Default::default()
            })
            .await
            .unwrap_err(),
        Error::Timeout
    ));
    assert!(matches!(
        admin
            .elect_leaders(partitionline::ElectLeadersOptions {
                timeout: Some(Duration::MAX),
                ..Default::default()
            })
            .await
            .unwrap_err(),
        Error::Protocol(_)
    ));
    assert!(mock.elect_leaders_requests().is_empty());
    admin.close().await.unwrap();
    let absent = common::Mock::start().await;
    absent.hide_api(partitionline::protocol::api_keys::ELECT_LEADERS);
    let mut admin = Admin::connect(&absent.addr).await.unwrap();
    assert!(matches!(
        admin.elect_leaders(Default::default()).await.unwrap_err(),
        Error::Unsupported(_)
    ));
    assert!(absent.elect_leaders_requests().is_empty());
    admin.close().await.unwrap();
}

#[tokio::test]
async fn elect_leaders_null_and_empty_selections_are_distinct() {
    let mock = common::Mock::start().await;
    let mut admin = Admin::connect(&mock.addr).await.unwrap();
    let all = admin.elect_leaders(Default::default()).await.unwrap();
    assert!(!all.results.is_empty());
    let empty = admin
        .elect_leaders(partitionline::ElectLeadersOptions {
            partitions: Some(Vec::new()),
            ..Default::default()
        })
        .await
        .unwrap();
    assert!(empty.results.is_empty());
    let requests = mock.elect_leaders_requests();
    assert!(requests[0].2.topics.is_none());
    assert_eq!(requests[1].2.topics, Some(Vec::new()));
    admin.close().await.unwrap();
}

#[tokio::test]
async fn elect_leaders_renegotiates_on_controller_movement() {
    let mock = common::Mock::start_two_node().await;
    mock.set_node_api_max(2, partitionline::protocol::api_keys::ELECT_LEADERS, 0);
    let mut admin = Admin::connect(&mock.addr).await.unwrap();
    let options = partitionline::ElectLeadersOptions {
        partitions: Some(vec![TopicPartition::new("t", 0)]),
        ..Default::default()
    };
    admin.elect_leaders(options.clone()).await.unwrap();
    mock.set_controller(2);
    admin.elect_leaders(options).await.unwrap();
    let requests = mock.elect_leaders_requests();
    assert_eq!(
        requests
            .iter()
            .map(|(node, version, _)| (*node, *version))
            .collect::<Vec<_>>(),
        [(1, 2), (1, 2), (2, 0)]
    );
    admin.close().await.unwrap();
}

#[tokio::test]
async fn elect_leaders_mixed_results_retry_only_not_controller_partitions() {
    use partitionline::{
        ElectLeadersPartitionResult as Partition, ElectLeadersResponse, ElectLeadersResult,
    };
    let mock = common::Mock::start().await;
    mock.queue_elect_leaders_response(ElectLeadersResponse::new(
        17,
        0,
        vec![ElectLeadersResult {
            topic: "t".into(),
            partitions: vec![
                Partition {
                    partition_id: 0,
                    error_code: 0,
                    error_message: None,
                },
                Partition {
                    partition_id: 1,
                    error_code: error::TOPIC_AUTHORIZATION_FAILED,
                    error_message: Some("denied".into()),
                },
                Partition {
                    partition_id: 2,
                    error_code: error::NOT_CONTROLLER,
                    error_message: Some("moved".into()),
                },
            ],
        }],
    ));
    let mut admin = Admin::connect(&mock.addr).await.unwrap();
    let result = admin
        .elect_leaders(partitionline::ElectLeadersOptions {
            partitions: Some((0..3).map(|p| TopicPartition::new("t", p)).collect()),
            ..Default::default()
        })
        .await
        .unwrap();
    assert_eq!(result.throttle_time_ms, 17);
    let partitions = &result.results[0].partitions;
    assert_eq!(
        partitions
            .iter()
            .map(|p| (p.partition_id, p.error_code))
            .collect::<Vec<_>>(),
        [(0, 0), (1, error::TOPIC_AUTHORIZATION_FAILED), (2, 0)]
    );
    assert_eq!(partitions[1].error_message.as_deref(), Some("denied"));
    let requests = mock.elect_leaders_requests();
    assert_eq!(requests.len(), 2);
    assert_eq!(requests[1].2.topics.as_ref().unwrap()[0].partitions, [2]);
    admin.close().await.unwrap();
}

#[tokio::test]
async fn elect_leaders_transport_retry_and_deadline_are_bounded() {
    let mock = common::Mock::start().await;
    mock.drop_elect_leaders_responses(1);
    let mut admin = Admin::connect(&mock.addr).await.unwrap();
    admin
        .elect_leaders(partitionline::ElectLeadersOptions {
            partitions: Some(vec![TopicPartition::new("t", 0)]),
            timeout: Some(Duration::from_secs(2)),
            ..Default::default()
        })
        .await
        .unwrap();
    assert_eq!(mock.elect_leaders_requests().len(), 2);
    mock.set_elect_leaders_delay(Duration::from_secs(2));
    let started = Instant::now();
    assert!(matches!(
        admin
            .elect_leaders(partitionline::ElectLeadersOptions {
                timeout: Some(Duration::from_millis(100)),
                ..Default::default()
            })
            .await
            .unwrap_err(),
        Error::Timeout
    ));
    assert!(
        started.elapsed() < Duration::from_secs(1),
        "operation reset its deadline"
    );
    admin.close().await.unwrap();
}

#[tokio::test]
async fn elect_leaders_missing_partition_result_fails_closed() {
    let mock = common::Mock::start().await;
    mock.queue_elect_leaders_response(partitionline::ElectLeadersResponse::new(0, 0, Vec::new()));
    let mut admin = Admin::connect(&mock.addr).await.unwrap();
    assert!(matches!(
        admin
            .elect_leaders(partitionline::ElectLeadersOptions {
                partitions: Some(vec![TopicPartition::new("t", 0)]),
                ..Default::default()
            })
            .await
            .unwrap_err(),
        Error::Protocol(_)
    ));
    admin.close().await.unwrap();
}

#[tokio::test]
async fn elect_leaders_global_error_preserves_earlier_partition_success() {
    use partitionline::{
        ElectLeadersPartitionResult as Partition, ElectLeadersResponse, ElectLeadersResult,
    };
    let mock = common::Mock::start().await;
    mock.queue_elect_leaders_response(ElectLeadersResponse::new(
        0,
        0,
        vec![ElectLeadersResult {
            topic: "t".into(),
            partitions: vec![
                Partition {
                    partition_id: 0,
                    error_code: 0,
                    error_message: None,
                },
                Partition {
                    partition_id: 1,
                    error_code: error::NOT_CONTROLLER,
                    error_message: None,
                },
            ],
        }],
    ));
    mock.queue_elect_leaders_response(ElectLeadersResponse::new(
        0,
        error::CLUSTER_AUTHORIZATION_FAILED,
        Vec::new(),
    ));
    let mut admin = Admin::connect(&mock.addr).await.unwrap();
    let result = admin
        .elect_leaders(partitionline::ElectLeadersOptions {
            partitions: Some(vec![
                TopicPartition::new("t", 0),
                TopicPartition::new("t", 1),
            ]),
            ..Default::default()
        })
        .await
        .unwrap();
    assert_eq!(result.results[0].partitions[0].error_code, 0);
    assert_eq!(
        result.results[0].partitions[1].error_code,
        error::CLUSTER_AUTHORIZATION_FAILED
    );
    assert_eq!(
        mock.elect_leaders_requests()[1].2.topics.as_ref().unwrap()[0].partitions,
        [1]
    );
    mock.queue_elect_leaders_response(ElectLeadersResponse::new(
        0,
        error::CLUSTER_AUTHORIZATION_FAILED,
        Vec::new(),
    ));
    assert_eq!(
        admin
            .elect_leaders(Default::default())
            .await
            .unwrap_err()
            .broker_code(),
        Some(error::CLUSTER_AUTHORIZATION_FAILED)
    );
    admin.close().await.unwrap();
}

#[tokio::test]
async fn elect_leaders_duplicate_and_unrequested_results_fail_closed() {
    use partitionline::{
        ElectLeadersPartitionResult as Partition, ElectLeadersResponse, ElectLeadersResult,
    };
    for ids in [vec![0, 0], vec![0, 1]] {
        let mock = common::Mock::start().await;
        mock.queue_elect_leaders_response(ElectLeadersResponse::new(
            0,
            0,
            vec![ElectLeadersResult {
                topic: "t".into(),
                partitions: ids
                    .into_iter()
                    .map(|partition_id| Partition {
                        partition_id,
                        error_code: 0,
                        error_message: None,
                    })
                    .collect(),
            }],
        ));
        let mut admin = Admin::connect(&mock.addr).await.unwrap();
        assert!(matches!(
            admin
                .elect_leaders(partitionline::ElectLeadersOptions {
                    partitions: Some(vec![TopicPartition::new("t", 0)]),
                    ..Default::default()
                })
                .await
                .unwrap_err(),
            Error::Protocol(_)
        ));
        admin.close().await.unwrap();
    }
}

fn metadata_quorum_response(
    code: i16,
    message: Option<&str>,
) -> partitionline::protocol::admin::DescribeQuorumResponse {
    use partitionline::protocol::admin::{
        DescribeQuorumPartition, DescribeQuorumResponse, DescribeQuorumResult,
    };
    DescribeQuorumResponse::new(
        0,
        None,
        vec![DescribeQuorumResult {
            topic: "__cluster_metadata".into(),
            partitions: vec![DescribeQuorumPartition {
                partition_index: 0,
                error_code: code,
                error_message: message.map(str::to_owned),
                leader_id: 2,
                leader_epoch: 9,
                high_watermark: 100,
                current_voters: vec![],
                observers: vec![],
            }],
        }],
        vec![],
    )
}

#[tokio::test]
async fn describe_quorum_versions_preserve_available_state() {
    use partitionline::protocol::api_keys::DESCRIBE_QUORUM;
    for version in 0..=2 {
        let mock = common::Mock::start().await;
        mock.set_api_max(DESCRIBE_QUORUM, version);
        let mut admin = Admin::connect(&mock.addr).await.unwrap();
        let info: partitionline::QuorumInfo = admin.describe_quorum().await.unwrap();
        assert_eq!(
            (info.leader_id, info.leader_epoch, info.high_watermark),
            (1, 9, 123)
        );
        assert_eq!(info.voters.len(), 1);
        assert_eq!(info.observers[0].log_end_offset, 120);
        assert_eq!(
            info.voters[0].last_fetch_timestamp,
            if version >= 1 { 1000 } else { -1 }
        );
        assert_eq!(info.voters[0].last_caught_up_timestamp, -1);
        assert_eq!(
            info.voters[0].replica_directory_id,
            if version >= 2 { [7; 16] } else { [0; 16] }
        );
        assert_eq!(info.nodes.len(), if version >= 2 { 1 } else { 0 });
        if version == 2 {
            assert_eq!(info.nodes[0].listeners[0].port, 9093);
        }
        let requests = mock.describe_quorum_requests();
        assert_eq!(requests.len(), 1);
        assert_eq!(requests[0].1, version);
        assert_eq!(
            requests[0].2,
            partitionline::protocol::admin::DescribeQuorumRequest::singleton(
                "__cluster_metadata",
                0
            )
        );
        admin.close().await.unwrap();
    }
}

#[tokio::test]
async fn describe_quorum_broker_forwarding_survives_controller_movement() {
    let mock = common::Mock::start_two_node().await;
    let mut admin = Admin::connect(&mock.addr).await.unwrap();
    assert_eq!(admin.describe_quorum().await.unwrap().leader_id, 1);
    mock.set_controller(2);
    mock.queue_describe_quorum_response(
        partitionline::protocol::admin::DescribeQuorumResponse::new(
            error::NOT_CONTROLLER,
            Some("controller moved".into()),
            vec![],
            vec![],
        ),
    );
    let info = admin.describe_quorum().await.unwrap();
    assert_eq!(info.leader_id, 2);
    assert!(
        mock.describe_quorum_requests()
            .iter()
            .all(|request| request.0 == 1),
        "broker bootstrap must forward; controller listener addresses are distinct"
    );
    assert_eq!(mock.describe_quorum_requests().len(), 3);
    admin.close().await.unwrap();
}

#[tokio::test]
async fn describe_quorum_partition_controller_error_retries_but_authorization_does_not() {
    let mock = common::Mock::start().await;
    mock.queue_describe_quorum_response(metadata_quorum_response(
        error::NOT_CONTROLLER,
        Some("moved"),
    ));
    let mut admin = Admin::connect(&mock.addr).await.unwrap();
    admin.describe_quorum().await.unwrap();
    assert_eq!(mock.describe_quorum_requests().len(), 2);
    for top_level in [false, true] {
        let message = "quorum inspection denied";
        let response = if top_level {
            partitionline::protocol::admin::DescribeQuorumResponse::new(
                error::CLUSTER_AUTHORIZATION_FAILED,
                Some(message.into()),
                vec![],
                vec![],
            )
        } else {
            metadata_quorum_response(error::CLUSTER_AUTHORIZATION_FAILED, Some(message))
        };
        mock.queue_describe_quorum_response(response);
        let before = mock.describe_quorum_requests().len();
        assert!(
            matches!(admin.describe_quorum().await.unwrap_err(), Error::Broker {code, message: actual} if code == error::CLUSTER_AUTHORIZATION_FAILED && actual == message)
        );
        assert_eq!(mock.describe_quorum_requests().len(), before + 1);
    }
    admin.close().await.unwrap();
}

#[tokio::test]
async fn describe_quorum_absent_api_and_invalid_deadlines_are_explicit() {
    let mock = common::Mock::start().await;
    mock.hide_api(partitionline::protocol::api_keys::DESCRIBE_QUORUM);
    let mut admin = Admin::connect(&mock.addr).await.unwrap();
    assert!(matches!(
        admin.describe_quorum().await.unwrap_err(),
        Error::Unsupported(_)
    ));
    assert!(matches!(
        admin
            .describe_quorum_timeout(Duration::ZERO)
            .await
            .unwrap_err(),
        Error::Timeout
    ));
    assert!(matches!(
        admin
            .describe_quorum_timeout(Duration::MAX)
            .await
            .unwrap_err(),
        Error::Protocol(_)
    ));
    assert!(mock.describe_quorum_requests().is_empty());
    admin.close().await.unwrap();
}

#[tokio::test]
async fn describe_quorum_reconnect_renegotiates_and_deadline_is_total() {
    let mock = common::Mock::start().await;
    mock.drop_describe_quorum_responses(1);
    mock.capture_api_versions_responses();
    let mut admin = Admin::connect(&mock.addr).await.unwrap();
    let accepted_before = mock.accept_count();
    let handshakes_before = mock.api_versions_response_keys().len();
    // The first request uses the range already negotiated on the old socket.
    // The dropped response forces a fresh socket to negotiate the new range.
    mock.set_api_max(partitionline::protocol::api_keys::DESCRIBE_QUORUM, 0);
    admin
        .describe_quorum_timeout(Duration::from_secs(2))
        .await
        .unwrap();
    assert_eq!(mock.describe_quorum_requests().len(), 2);
    assert_eq!(mock.describe_quorum_requests()[0].1, 2);
    assert_eq!(mock.describe_quorum_requests()[1].1, 0);
    assert_eq!(mock.accept_count(), accepted_before + 1);
    let handshakes = mock.api_versions_response_keys();
    assert_eq!(handshakes.len(), handshakes_before + 1);
    assert!(handshakes.last().unwrap().iter().any(|api| {
        api.api_key == partitionline::protocol::api_keys::DESCRIBE_QUORUM && api.max_version == 0
    }));
    admin.describe_quorum().await.unwrap();
    assert_eq!(mock.describe_quorum_requests()[2].1, 0);
    mock.set_describe_quorum_delay(Duration::from_secs(2));
    let started = Instant::now();
    assert!(matches!(
        admin
            .describe_quorum_timeout(Duration::from_millis(100))
            .await
            .unwrap_err(),
        Error::Timeout
    ));
    assert!(started.elapsed() < Duration::from_secs(1));
    admin.close().await.unwrap();
}

#[tokio::test]
async fn describe_quorum_malformed_singleton_responses_fail_closed() {
    for case in 0..5 {
        let mock = common::Mock::start().await;
        let mut response = metadata_quorum_response(0, None);
        match case {
            0 => response.topics.clear(),
            1 => response.topics[0].topic = "unrelated".into(),
            2 => response.topics[0].partitions.clear(),
            3 => response.topics[0].partitions[0].partition_index = 1,
            _ => response.topics.push(response.topics[0].clone()),
        }
        mock.queue_describe_quorum_response(response);
        let mut admin = Admin::connect(&mock.addr).await.unwrap();
        assert!(matches!(
            admin.describe_quorum().await.unwrap_err(),
            Error::Protocol(_)
        ));
        assert_eq!(mock.describe_quorum_requests().len(), 1);
        admin.close().await.unwrap();
    }
}

fn raft_voter_endpoints() -> Vec<partitionline::RaftVoterEndpoint> {
    vec![partitionline::RaftVoterEndpoint {
        listener: "CONTROLLER".into(),
        host: "::1".into(),
        port: 65535,
    }]
}
fn raft_voter_options(timeout: Duration) -> partitionline::AddRaftVoterOptions {
    partitionline::AddRaftVoterOptions {
        cluster_id: Some("cluster-410".into()),
        timeout: Some(timeout),
        ..Default::default()
    }
}
fn raft_voter_reply(code: i16, message: Option<&str>) -> partitionline::AddRaftVoterResponse {
    partitionline::AddRaftVoterResponse {
        throttle_time_ms: 57,
        error_code: code,
        error_message: message.map(str::to_owned),
        acknowledgement: partitionline::RaftVoterAcknowledgement::Committed,
    }
}

#[tokio::test]
async fn add_raft_voter_preserves_identity_endpoints_cluster_and_success_throttle() {
    let mock = common::Mock::start_two_node().await;
    mock.set_controller(2);
    mock.queue_add_raft_voter_response(raft_voter_reply(0, None));
    let mut admin = Admin::connect(&mock.addr).await.unwrap();
    let directory = partitionline::Uuid::from_parts(7, 9);
    let result = admin
        .add_raft_voter(
            42,
            directory,
            raft_voter_endpoints(),
            raft_voter_options(Duration::from_secs(2)),
        )
        .await
        .unwrap();
    assert_eq!(result.throttle_time_ms, 57);
    let requests = mock.add_raft_voter_requests();
    assert_eq!(requests.len(), 1);
    assert_eq!(
        (requests[0].0, requests[0].1),
        (1, 0),
        "broker bootstrap forwards, without hopping to the controller broker"
    );
    assert_eq!(requests[0].2.voter_id, 42);
    assert_eq!(requests[0].2.voter_directory_id, directory.to_bytes());
    assert_eq!(requests[0].2.cluster_id.as_deref(), Some("cluster-410"));
    assert_eq!(requests[0].2.listeners, raft_voter_endpoints());
    assert!((1..=2000).contains(&requests[0].2.timeout_ms));
    admin
        .add_raft_voter(43, directory, raft_voter_endpoints(), Default::default())
        .await
        .unwrap();
    assert_eq!(mock.add_raft_voter_requests()[1].2.cluster_id, None);
    admin.close().await.unwrap();
}

#[tokio::test]
async fn add_raft_voter_controller_move_retries_with_remaining_deadline() {
    let mock = common::Mock::start_two_node().await;
    mock.queue_add_raft_voter_response(raft_voter_reply(error::NOT_CONTROLLER, Some("moved")));
    mock.set_controller(2);
    let mut admin = Admin::connect(&mock.addr).await.unwrap();
    admin
        .add_raft_voter(
            42,
            partitionline::Uuid::from_parts(7, 9),
            raft_voter_endpoints(),
            raft_voter_options(Duration::from_secs(2)),
        )
        .await
        .unwrap();
    let requests = mock.add_raft_voter_requests();
    assert_eq!(requests.len(), 2);
    assert!(requests.iter().all(|r| r.0 == 1 && r.1 == 0));
    assert!(requests[1].2.timeout_ms < requests[0].2.timeout_ms);
    assert_eq!(requests[1].2.listeners, requests[0].2.listeners);
    assert_eq!(
        requests[1].2.voter_directory_id,
        requests[0].2.voter_directory_id
    );
    admin.close().await.unwrap();
}

#[tokio::test]
async fn add_raft_voter_broker_errors_are_terminal_and_preserve_messages() {
    let mock = common::Mock::start().await;
    let mut admin = Admin::connect(&mock.addr).await.unwrap();
    for code in [
        error::CLUSTER_AUTHORIZATION_FAILED,
        error::INCONSISTENT_CLUSTER_ID,
        error::INVALID_VOTER_KEY,
        error::DUPLICATE_VOTER,
        error::VOTER_NOT_FOUND,
        error::REQUEST_TIMED_OUT,
        error::INVALID_REQUEST,
    ] {
        mock.queue_add_raft_voter_response(raft_voter_reply(code, Some("exact broker message")));
        let before = mock.add_raft_voter_requests().len();
        let result = admin
            .add_raft_voter(
                42,
                partitionline::Uuid::from_parts(7, 9),
                raft_voter_endpoints(),
                Default::default(),
            )
            .await
            .unwrap_err();
        assert!(
            matches!(result,Error::Broker { code:actual,message } if actual==code && message=="exact broker message")
        );
        assert_eq!(mock.add_raft_voter_requests().len(), before + 1);
    }
    admin.close().await.unwrap();
}

// Retire the only client socket before changing the capabilities advertised
// to a replacement. The single accepted connection and captured handshake make
// it clear which capability response the following Admin request uses.
async fn reconnect_admin_with_hidden_api(
    mock: &common::Mock,
    admin: Admin,
    api_key: i16,
) -> Result<Admin, Error> {
    admin.close().await?;
    common::wait_pred("old Admin connection closes", || mock.open_conns() == 0).await;
    mock.hide_api(api_key);
    mock.capture_api_versions_responses();
    let accepts = mock.accept_count();
    let admin = Admin::connect(&mock.addr).await?;
    assert_eq!(mock.accept_count(), accepts + 1);
    let responses = mock.api_versions_response_keys();
    assert_eq!(responses.len(), 1);
    assert!(responses
        .first()
        .is_some_and(|keys| keys.iter().all(|api| api.api_key != api_key)));
    Ok(admin)
}

#[tokio::test]
async fn add_raft_voter_lost_response_retries_without_masking_duplicate_outcome() {
    let mock = common::Mock::start().await;
    mock.drop_add_raft_voter_responses(1);
    mock.queue_add_raft_voter_response(raft_voter_reply(0, None));
    mock.queue_add_raft_voter_response(raft_voter_reply(
        error::DUPLICATE_VOTER,
        Some("membership may already have changed"),
    ));
    let mut admin = Admin::connect(&mock.addr).await.unwrap();
    let result = admin
        .add_raft_voter(
            42,
            partitionline::Uuid::from_parts(7, 9),
            raft_voter_endpoints(),
            raft_voter_options(Duration::from_secs(2)),
        )
        .await
        .unwrap_err();
    assert_eq!(result.broker_code(), Some(error::DUPLICATE_VOTER));
    let requests = mock.add_raft_voter_requests();
    assert_eq!(requests.len(), 2);
    assert_eq!(
        requests[0].2.voter_directory_id,
        requests[1].2.voter_directory_id
    );
    assert_eq!(requests[0].2.listeners, requests[1].2.listeners);
    admin = reconnect_admin_with_hidden_api(
        &mock,
        admin,
        partitionline::protocol::api_keys::ADD_RAFT_VOTER,
    )
    .await
    .unwrap();
    let accepts_after_reconnect = mock.accept_count();
    assert!(matches!(
        admin
            .add_raft_voter(
                42,
                partitionline::Uuid::from_parts(7, 9),
                raft_voter_endpoints(),
                Default::default()
            )
            .await
            .unwrap_err(),
        Error::Unsupported(_)
    ));
    assert_eq!(mock.add_raft_voter_requests().len(), 2);
    assert_eq!(mock.accept_count(), accepts_after_reconnect);
    admin.close().await.unwrap();
}

#[tokio::test]
async fn add_raft_voter_invalid_input_and_unavailable_versions_send_nothing() {
    let mock = common::Mock::start().await;
    let mut admin = Admin::connect(&mock.addr).await.unwrap();
    let valid_id = partitionline::Uuid::from_parts(7, 9);
    for case in 0..10 {
        let mut voter_id = 42;
        let mut directory = valid_id;
        let mut endpoints = raft_voter_endpoints();
        let mut options = raft_voter_options(Duration::from_secs(2));
        match case {
            0 => voter_id = -1,
            1 => directory = partitionline::Uuid::ZERO,
            2 => directory = partitionline::Uuid::ONE,
            3 => endpoints.clear(),
            4 => endpoints.push(endpoints[0].clone()),
            5 => endpoints[0].listener = "controller".into(),
            6 => endpoints[0].listener = " CONTROLLER".into(),
            7 => endpoints[0].host = " ".into(),
            8 => endpoints[0].port = 0,
            _ => options.cluster_id = Some(String::new()),
        }
        assert!(matches!(
            admin
                .add_raft_voter(voter_id, directory, endpoints, options)
                .await
                .unwrap_err(),
            Error::Protocol(_)
        ));
    }
    for timeout in [Duration::ZERO, Duration::MAX] {
        let error = admin
            .add_raft_voter(
                42,
                valid_id,
                raft_voter_endpoints(),
                raft_voter_options(timeout),
            )
            .await
            .unwrap_err();
        assert!(matches!(error, Error::Timeout | Error::Protocol(_)));
    }
    admin = reconnect_admin_with_hidden_api(
        &mock,
        admin,
        partitionline::protocol::api_keys::ADD_RAFT_VOTER,
    )
    .await
    .unwrap();
    let accepts_after_reconnect = mock.accept_count();
    assert!(matches!(
        admin
            .add_raft_voter(42, valid_id, raft_voter_endpoints(), Default::default())
            .await
            .unwrap_err(),
        Error::Unsupported(_)
    ));
    assert!(mock.add_raft_voter_requests().is_empty());
    assert_eq!(mock.accept_count(), accepts_after_reconnect);
    admin.close().await.unwrap();
}

#[tokio::test]
async fn add_raft_voter_total_deadline_bounds_stalled_peer() {
    let mock = common::Mock::start().await;
    mock.set_add_raft_voter_delay(Duration::from_secs(2));
    let mut admin = Admin::connect(&mock.addr).await.unwrap();
    let started = Instant::now();
    assert!(matches!(
        admin
            .add_raft_voter(
                42,
                partitionline::Uuid::from_parts(7, 9),
                raft_voter_endpoints(),
                raft_voter_options(Duration::from_millis(100))
            )
            .await
            .unwrap_err(),
        Error::Timeout
    ));
    assert!(started.elapsed() < Duration::from_secs(1));
    assert_eq!(mock.add_raft_voter_requests().len(), 1);
    admin.close().await.unwrap();
}

#[tokio::test]
async fn add_raft_voter_trailing_response_bytes_fail_closed() {
    let mock = common::Mock::start().await;
    mock.set_add_raft_voter_trailing();
    let mut admin = Admin::connect(&mock.addr).await.unwrap();
    assert!(matches!(
        admin
            .add_raft_voter(
                42,
                partitionline::Uuid::from_parts(7, 9),
                raft_voter_endpoints(),
                Default::default()
            )
            .await
            .unwrap_err(),
        Error::Protocol(_)
    ));
    assert_eq!(mock.add_raft_voter_requests().len(), 1);
    admin.close().await.unwrap();
}

#[tokio::test]
async fn add_raft_voter_controller_refresh_shares_outer_deadline() {
    let mock = common::Mock::start().await;
    let mut admin = Admin::connect(&mock.addr).await.unwrap();
    mock.queue_add_raft_voter_response(raft_voter_reply(error::NOT_CONTROLLER, Some("moved")));
    mock.set_metadata_delay(Duration::from_secs(2));
    let started = Instant::now();
    assert!(matches!(
        admin
            .add_raft_voter(
                42,
                partitionline::Uuid::from_parts(7, 9),
                raft_voter_endpoints(),
                raft_voter_options(Duration::from_millis(150))
            )
            .await
            .unwrap_err(),
        Error::Timeout
    ));
    assert!(started.elapsed() < Duration::from_secs(1));
    assert_eq!(mock.add_raft_voter_requests().len(), 1);
    admin.close().await.unwrap();
}

fn remove_voter_options(timeout: Duration) -> partitionline::RemoveRaftVoterOptions {
    partitionline::RemoveRaftVoterOptions {
        cluster_id: Some("cluster-410".into()),
        timeout: Some(timeout),
    }
}
fn remove_voter_reply(code: i16, message: Option<&str>) -> partitionline::RemoveRaftVoterResponse {
    partitionline::RemoveRaftVoterResponse {
        throttle_time_ms: 57,
        error_code: code,
        error_message: message.map(str::to_owned),
    }
}

#[tokio::test]
async fn remove_raft_voter_preserves_identity_cluster_and_success_throttle() {
    let mock = common::Mock::start_two_node().await;
    mock.set_controller(2);
    mock.queue_remove_raft_voter_response(remove_voter_reply(0, None));
    let mut admin = Admin::connect(&mock.addr).await.unwrap();
    let directory = partitionline::Uuid::from_parts(7, 9);
    let result = admin
        .remove_raft_voter(42, directory, remove_voter_options(Duration::from_secs(2)))
        .await
        .unwrap();
    assert_eq!(result.throttle_time_ms, 57);
    let requests = mock.remove_raft_voter_requests();
    assert_eq!(requests.len(), 1);
    assert_eq!(
        (requests[0].0, requests[0].1),
        (1, 0),
        "broker bootstrap forwards without a Metadata-controller broker hop"
    );
    assert_eq!(requests[0].2.voter_id, 42);
    assert_eq!(requests[0].2.voter_directory_id, directory.to_bytes());
    assert_eq!(requests[0].2.cluster_id.as_deref(), Some("cluster-410"));
    admin
        .remove_raft_voter(43, directory, Default::default())
        .await
        .unwrap();
    assert_eq!(mock.remove_raft_voter_requests()[1].2.cluster_id, None);
    admin.close().await.unwrap();
}

#[tokio::test]
async fn remove_raft_voter_controller_move_retries_same_identity() {
    let mock = common::Mock::start_two_node().await;
    mock.queue_remove_raft_voter_response(remove_voter_reply(error::NOT_CONTROLLER, Some("moved")));
    mock.set_controller(2);
    let mut admin = Admin::connect(&mock.addr).await.unwrap();
    admin
        .remove_raft_voter(
            42,
            partitionline::Uuid::from_parts(7, 9),
            remove_voter_options(Duration::from_secs(2)),
        )
        .await
        .unwrap();
    let requests = mock.remove_raft_voter_requests();
    assert_eq!(requests.len(), 2);
    assert!(requests.iter().all(|r| r.0 == 1 && r.1 == 0));
    assert_eq!(requests[1].2, requests[0].2);
    admin.close().await.unwrap();
}

#[tokio::test]
async fn remove_raft_voter_broker_errors_are_terminal_and_preserve_messages() {
    let mock = common::Mock::start().await;
    let mut admin = Admin::connect(&mock.addr).await.unwrap();
    for code in [
        error::CLUSTER_AUTHORIZATION_FAILED,
        error::INCONSISTENT_CLUSTER_ID,
        error::INVALID_VOTER_KEY,
        error::VOTER_NOT_FOUND,
        error::REQUEST_TIMED_OUT,
        error::INVALID_REQUEST,
    ] {
        mock.queue_remove_raft_voter_response(remove_voter_reply(
            code,
            Some("exact broker message"),
        ));
        let before = mock.remove_raft_voter_requests().len();
        let result = admin
            .remove_raft_voter(
                42,
                partitionline::Uuid::from_parts(7, 9),
                Default::default(),
            )
            .await
            .unwrap_err();
        assert!(
            matches!(result,Error::Broker { code:actual,message } if actual==code && message=="exact broker message")
        );
        assert_eq!(mock.remove_raft_voter_requests().len(), before + 1);
    }
    admin.close().await.unwrap();
}

#[tokio::test]
async fn remove_raft_voter_lost_response_preserves_not_found_as_ambiguous_error() {
    let mock = common::Mock::start().await;
    mock.drop_remove_raft_voter_responses(1);
    mock.queue_remove_raft_voter_response(remove_voter_reply(0, None));
    mock.queue_remove_raft_voter_response(remove_voter_reply(
        error::VOTER_NOT_FOUND,
        Some("membership may already have changed"),
    ));
    let mut admin = Admin::connect(&mock.addr).await.unwrap();
    let result = admin
        .remove_raft_voter(
            42,
            partitionline::Uuid::from_parts(7, 9),
            remove_voter_options(Duration::from_secs(2)),
        )
        .await
        .unwrap_err();
    assert_eq!(result.broker_code(), Some(error::VOTER_NOT_FOUND));
    let requests = mock.remove_raft_voter_requests();
    assert_eq!(requests.len(), 2);
    assert_eq!(requests[0].2, requests[1].2);
    admin = reconnect_admin_with_hidden_api(
        &mock,
        admin,
        partitionline::protocol::api_keys::REMOVE_RAFT_VOTER,
    )
    .await
    .unwrap();
    let accepts_after_reconnect = mock.accept_count();
    assert!(matches!(
        admin
            .remove_raft_voter(
                42,
                partitionline::Uuid::from_parts(7, 9),
                Default::default()
            )
            .await
            .unwrap_err(),
        Error::Unsupported(_)
    ));
    assert_eq!(mock.remove_raft_voter_requests().len(), 2);
    assert_eq!(mock.accept_count(), accepts_after_reconnect);
    admin.close().await.unwrap();
}

#[tokio::test]
async fn remove_raft_voter_invalid_input_and_unavailable_versions_send_nothing() {
    let mock = common::Mock::start().await;
    let mut admin = Admin::connect(&mock.addr).await.unwrap();
    let valid_id = partitionline::Uuid::from_parts(7, 9);
    for case in 0..4 {
        let mut voter_id = 42;
        let mut directory = valid_id;
        let mut options = remove_voter_options(Duration::from_secs(2));
        match case {
            0 => voter_id = -1,
            1 => directory = partitionline::Uuid::ZERO,
            2 => directory = partitionline::Uuid::ONE,
            _ => options.cluster_id = Some(String::new()),
        }
        assert!(matches!(
            admin
                .remove_raft_voter(voter_id, directory, options)
                .await
                .unwrap_err(),
            Error::Protocol(_)
        ));
    }
    for timeout in [Duration::ZERO, Duration::MAX] {
        let error = admin
            .remove_raft_voter(42, valid_id, remove_voter_options(timeout))
            .await
            .unwrap_err();
        assert!(matches!(error, Error::Timeout | Error::Protocol(_)));
    }
    admin = reconnect_admin_with_hidden_api(
        &mock,
        admin,
        partitionline::protocol::api_keys::REMOVE_RAFT_VOTER,
    )
    .await
    .unwrap();
    let accepts_after_reconnect = mock.accept_count();
    assert!(matches!(
        admin
            .remove_raft_voter(42, valid_id, Default::default())
            .await
            .unwrap_err(),
        Error::Unsupported(_)
    ));
    assert!(mock.remove_raft_voter_requests().is_empty());
    assert_eq!(mock.accept_count(), accepts_after_reconnect);
    admin.close().await.unwrap();
}

#[tokio::test]
async fn remove_raft_voter_total_deadline_bounds_stalled_peer() {
    let mock = common::Mock::start().await;
    mock.set_remove_raft_voter_delay(Duration::from_secs(2));
    let mut admin = Admin::connect(&mock.addr).await.unwrap();
    let started = Instant::now();
    assert!(matches!(
        admin
            .remove_raft_voter(
                42,
                partitionline::Uuid::from_parts(7, 9),
                remove_voter_options(Duration::from_millis(100))
            )
            .await
            .unwrap_err(),
        Error::Timeout
    ));
    assert!(started.elapsed() < Duration::from_secs(1));
    assert_eq!(mock.remove_raft_voter_requests().len(), 1);
    admin.close().await.unwrap();
}

#[tokio::test]
async fn remove_raft_voter_trailing_response_bytes_fail_closed() {
    let mock = common::Mock::start().await;
    mock.set_remove_raft_voter_trailing();
    let mut admin = Admin::connect(&mock.addr).await.unwrap();
    assert!(matches!(
        admin
            .remove_raft_voter(
                42,
                partitionline::Uuid::from_parts(7, 9),
                Default::default()
            )
            .await
            .unwrap_err(),
        Error::Protocol(_)
    ));
    assert_eq!(mock.remove_raft_voter_requests().len(), 1);
    admin.close().await.unwrap();
}

#[tokio::test]
async fn remove_raft_voter_controller_refresh_shares_outer_deadline() {
    let mock = common::Mock::start().await;
    let mut admin = Admin::connect(&mock.addr).await.unwrap();
    mock.queue_remove_raft_voter_response(remove_voter_reply(error::NOT_CONTROLLER, Some("moved")));
    mock.set_metadata_delay(Duration::from_secs(2));
    let started = Instant::now();
    assert!(matches!(
        admin
            .remove_raft_voter(
                42,
                partitionline::Uuid::from_parts(7, 9),
                remove_voter_options(Duration::from_millis(150))
            )
            .await
            .unwrap_err(),
        Error::Timeout
    ));
    assert!(started.elapsed() < Duration::from_secs(1));
    assert_eq!(mock.remove_raft_voter_requests().len(), 1);
    admin.close().await.unwrap();
}

#[tokio::test]
async fn describe_log_dirs_v5_falls_back_per_broker() {
    use partitionline::protocol::api_keys::DESCRIBE_LOG_DIRS;
    let mock = common::Mock::start_two_node().await;
    mock.set_api_max(DESCRIBE_LOG_DIRS, 5);
    mock.set_node_api_max(2, DESCRIBE_LOG_DIRS, 4);
    mock.set_controller(2);
    mock.move_coordinator();
    mock.set_describe_log_dirs_cordoned(1);
    mock.set_describe_log_dirs_cordoned(2);
    let mut admin = Admin::connect(mock.addr.clone()).await.unwrap();
    let replies = admin.describe_broker_log_dirs(vec![1, 2]).await.unwrap();
    assert_eq!(replies.len(), 2);
    assert_eq!(replies[0].0, 1);
    assert!(replies[0].1.results[0].is_cordoned());
    assert_eq!(replies[1].0, 2);
    assert!(!replies[1].1.results[0].is_cordoned());
    assert_eq!(mock.describe_log_dirs_nodes(), vec![1, 2]);
    assert_eq!(mock.last_describe_log_dirs_version(), Some(4));
    assert_eq!(mock.last_describe_groups_node(), None);
    assert_eq!(mock.last_alter_client_quotas_node(), None);
}

#[tokio::test]
async fn describe_log_dirs_v5_preserves_java_errors_throttle_and_broker_route() {
    use partitionline::protocol::api_keys::DESCRIBE_LOG_DIRS;
    let mock = common::Mock::start_two_node().await;
    mock.set_api_max(DESCRIBE_LOG_DIRS, 5);
    mock.set_controller(2);
    mock.move_coordinator();
    mock.queue_describe_log_dirs_raw_response(
        1,
        include_bytes!("fixtures/protocol_oracles/describe_log_dirs_v5_tagged_response.bin")
            .to_vec(),
    );
    let mut admin = Admin::connect(mock.addr.clone()).await.unwrap();
    let response = admin.describe_log_dirs(None).await.unwrap();
    assert_eq!(response.throttle_time_ms, 37);
    assert_eq!(response.error_code, 31);
    assert_eq!(response.results[0].error_code, 0);
    assert_eq!(response.results[1].error_code, 56);
    assert!(response.results[0].is_cordoned());
    assert!(!response.results[1].is_cordoned());
    assert_eq!(response.error_counts().get(&31), Some(&1));
    assert_eq!(response.error_counts().get(&56), Some(&1));
    assert_eq!(mock.last_describe_log_dirs_version(), Some(5));
    assert_eq!(mock.describe_log_dirs_nodes(), vec![1]);
    assert_eq!(mock.last_describe_groups_node(), None);
}

#[tokio::test]
async fn describe_log_dirs_v5_rejects_trailing_body_and_preserves_empty_queries() {
    use partitionline::protocol::api_keys::DESCRIBE_LOG_DIRS;
    let mock = common::Mock::start().await;
    mock.set_api_max(DESCRIBE_LOG_DIRS, 5);
    let mut body =
        include_bytes!("fixtures/protocol_oracles/describe_log_dirs_v5_populated_response.bin")
            .to_vec();
    body.push(99);
    mock.queue_describe_log_dirs_raw_response(1, body);
    let mut admin = Admin::connect(mock.addr.clone()).await.unwrap();
    let error = admin.describe_log_dirs(Some(vec![])).await.unwrap_err();
    assert!(error.to_string().contains("trailing DescribeLogDirs"));
    assert_eq!(mock.last_describe_log_dirs().unwrap().topics, Some(vec![]));
    let response = admin.describe_log_dirs(Some(vec![])).await.unwrap();
    assert!(!response.results[0].is_cordoned());
    assert!(response.results[0].topics.is_empty());
}

#[tokio::test]
async fn describe_log_dirs_v5_absence_and_deadline_never_send_directory_rpc() {
    use partitionline::protocol::api_keys::DESCRIBE_LOG_DIRS;
    let mock = common::Mock::start().await;
    mock.set_api_max(DESCRIBE_LOG_DIRS, 5);
    let mut admin = Admin::connect(mock.addr.clone()).await.unwrap();
    assert!(matches!(
        admin.describe_log_dirs_timeout(None, Duration::ZERO).await,
        Err(partitionline::Error::Timeout)
    ));
    assert!(admin
        .describe_log_dirs_timeout(None, Duration::MAX)
        .await
        .unwrap_err()
        .to_string()
        .contains("deadline overflow"));
    assert!(mock.describe_log_dirs_nodes().is_empty());
    mock.hide_api(DESCRIBE_LOG_DIRS);
    let mut hidden = Admin::connect(mock.addr.clone()).await.unwrap();
    assert!(matches!(
        hidden.describe_log_dirs(None).await,
        Err(partitionline::Error::Unsupported(_))
    ));
    assert!(mock.describe_log_dirs_nodes().is_empty());
}

#[tokio::test]
async fn describe_log_dirs_reuses_the_negotiated_handshake() {
    let mock = common::Mock::start().await;
    let mut admin = Admin::connect(mock.addr.clone()).await.unwrap();
    mock.set_api_versions_delay(Duration::from_secs(1));
    let started = std::time::Instant::now();
    admin
        .describe_log_dirs_timeout(None, Duration::from_millis(500))
        .await
        .unwrap();
    assert!(started.elapsed() < Duration::from_millis(500));
    assert!(!mock.describe_log_dirs_nodes().is_empty());
}

#[tokio::test]
async fn list_offsets_v11_pending_upload_typed_api_and_java_error_results() {
    use partitionline::protocol::api_keys::LIST_OFFSETS;
    use partitionline::{OffsetSpec, EARLIEST_PENDING_UPLOAD_TIMESTAMP};
    let mock = common::Mock::start().await;
    mock.set_api_max(LIST_OFFSETS, 11);
    mock.set_topic_partitions("béta", 8);
    let mut admin = Admin::connect(mock.addr.clone()).await.unwrap();
    mock.queue_list_offsets_raw_response(
        1,
        include_bytes!("fixtures/protocol_oracles/list_offsets_v11_committed_response.bin")
            .to_vec(),
    );
    let result = admin
        .list_offsets_with_isolation_timeout(
            [(("béta", 0), OffsetSpec::earliest_pending_upload())],
            IsolationLevel::ReadCommitted,
            Duration::from_secs(1),
        )
        .await
        .unwrap();
    assert_eq!(
        (
            result[0].1.offset,
            result[0].1.timestamp,
            result[0].1.leader_epoch
        ),
        (100, -6, Some(17))
    );
    assert_eq!(mock.last_list_offsets_isolation(), Some(1));
    assert_eq!(
        mock.list_offsets_queries()[0],
        (1, 11, "béta".into(), 0, -6)
    );
    let mut consumer = Consumer::new(ConsumerConfig::bootstrap([mock.addr.clone()]))
        .await
        .unwrap();
    let calls_before_consumer = mock.list_offsets_calls();
    let rejected = consumer
        .list_offsets("béta", 0, EARLIEST_PENDING_UPLOAD_TIMESTAMP)
        .await
        .unwrap_err();
    assert!(
        rejected.to_string().contains("Topic name is invalid"),
        "{rejected}"
    );
    assert_eq!(mock.list_offsets_calls(), calls_before_consumer);
    mock.queue_list_offsets_raw_response(
        1,
        include_bytes!("fixtures/protocol_oracles/list_offsets_v11_errors_response.bin").to_vec(),
    );
    let error = admin
        .list_offsets([(("béta", 0), OffsetSpec::earliest_pending_upload())])
        .await
        .unwrap_err();
    assert!(matches!(
        error,
        partitionline::Error::Broker { code: 31, .. }
    ));
    let calls_before_reject = mock.list_offsets_calls();
    let rejected = consumer
        .list_offsets("béta", 0, EARLIEST_PENDING_UPLOAD_TIMESTAMP)
        .await
        .unwrap_err();
    assert!(
        rejected.to_string().contains("Topic name is invalid"),
        "{rejected}"
    );
    assert_eq!(mock.list_offsets_calls(), calls_before_reject);
}

#[tokio::test]
async fn list_offsets_v11_older_selected_leader_rejects_pending_but_keeps_fallback() {
    use partitionline::protocol::api_keys::LIST_OFFSETS;
    use partitionline::{OffsetSpec, EARLIEST_PENDING_UPLOAD_TIMESTAMP};
    let mock = common::Mock::start_two_node().await;
    mock.set_api_max(LIST_OFFSETS, 11);
    mock.set_node_api_max(2, LIST_OFFSETS, 10);
    mock.set_partition_leader("t", 0, 2);
    let mut admin = Admin::connect(mock.addr.clone()).await.unwrap();
    let mut consumer = Consumer::new(ConsumerConfig::bootstrap([mock.addr.clone()]))
        .await
        .unwrap();
    assert!(matches!(
        admin
            .list_offsets([(("t", 0), OffsetSpec::earliest_pending_upload())])
            .await,
        Err(partitionline::Error::Unsupported(_))
    ));
    assert!(matches!(
        consumer
            .list_offsets("t", 0, EARLIEST_PENDING_UPLOAD_TIMESTAMP)
            .await,
        Err(partitionline::Error::Unsupported(_))
    ));
    assert_eq!(mock.list_offsets_calls(), 0);
    assert_eq!(
        admin
            .list_offsets([(("t", 0), OffsetSpec::latest())])
            .await
            .unwrap()[0]
            .1
            .offset,
        0
    );
    assert_eq!(
        consumer
            .list_offsets("t", 0, LATEST_TIMESTAMP)
            .await
            .unwrap(),
        0
    );
    assert_eq!(mock.last_list_offsets_version(), Some(10));
    assert!(mock
        .list_offsets_queries()
        .iter()
        .all(|query| query.0 == 2 && query.1 == 10 && query.4 == -1));
}

#[tokio::test]
async fn list_offsets_v11_stalled_capability_lookup_and_invalid_deadlines_are_bounded() {
    use partitionline::OffsetSpec;
    let mock = common::Mock::start().await;
    let mut admin = Admin::connect(mock.addr.clone()).await.unwrap();
    let mut consumer = Consumer::new(ConsumerConfig::bootstrap([mock.addr.clone()]))
        .await
        .unwrap();
    for timeout in [Duration::ZERO, Duration::MAX] {
        assert!(admin
            .list_offsets_timeout([(("t", 0), OffsetSpec::latest())], timeout)
            .await
            .is_err());
        assert!(consumer
            .list_offsets_timeout("t", 0, -1, timeout)
            .await
            .is_err());
    }
    mock.set_api_versions_delay(Duration::from_secs(1));
    let started = std::time::Instant::now();
    let listed = admin
        .list_offsets_timeout(
            [(("t", 0), OffsetSpec::latest())],
            Duration::from_millis(100),
        )
        .await
        .unwrap();
    assert_eq!(listed[0].1.offset, 0);
    assert!(started.elapsed() < Duration::from_millis(500));
    assert_eq!(mock.list_offsets_calls(), 1);
    // Both clients already negotiated the bootstrap socket and reuse it.
    // A later ApiVersions delay does not open a second connection or stall
    // the lookup.
    let started = std::time::Instant::now();
    let offset = consumer
        .list_offsets_timeout("t", 0, -1, Duration::from_millis(100))
        .await
        .unwrap();
    assert_eq!(offset, 0);
    assert!(started.elapsed() < Duration::from_millis(500));
    assert_eq!(mock.list_offsets_calls(), 2);
}

#[tokio::test]
async fn list_offsets_v11_wire_timeout_uses_remaining_budget_and_keeps_isolation() {
    use partitionline::protocol::api_keys::LIST_OFFSETS;
    use partitionline::OffsetSpec;
    let mock = common::Mock::start().await;
    mock.set_api_max(LIST_OFFSETS, 11);
    let mut admin = Admin::connect(mock.addr.clone()).await.unwrap();
    mock.set_api_versions_delay(Duration::from_millis(100));
    admin
        .list_offsets_with_isolation_timeout(
            [(("t", 0), OffsetSpec::earliest_pending_upload())],
            IsolationLevel::ReadCommitted,
            Duration::from_secs(1),
        )
        .await
        .unwrap();
    assert!(matches!(mock.last_list_offsets_timeout(), Some(1..=1_000)));
    assert_eq!(mock.last_list_offsets_isolation(), Some(1));
}

#[tokio::test]
async fn list_offsets_v11_unsupported_old_selectors_and_isolation_never_send_rpc() {
    use partitionline::protocol::api_keys::LIST_OFFSETS;
    for (maximum, timestamp, isolation) in [
        (6, -3, IsolationLevel::ReadUncommitted),
        (7, -4, IsolationLevel::ReadUncommitted),
        (8, -5, IsolationLevel::ReadUncommitted),
        (10, -6, IsolationLevel::ReadUncommitted),
        (1, -1, IsolationLevel::ReadCommitted),
    ] {
        let mock = common::Mock::start().await;
        mock.set_api_max(LIST_OFFSETS, maximum);
        let mut admin = Admin::connect(mock.addr.clone()).await.unwrap();
        let mut consumer =
            Consumer::new(ConsumerConfig::bootstrap([mock.addr.clone()]).isolation(isolation))
                .await
                .unwrap();
        assert!(matches!(
            admin
                .list_offsets_with_isolation([(("t", 0), timestamp)], isolation)
                .await,
            Err(partitionline::Error::Unsupported(_))
        ));
        assert!(matches!(
            consumer.list_offsets("t", 0, timestamp).await,
            Err(partitionline::Error::Unsupported(_))
        ));
        assert_eq!(mock.list_offsets_calls(), 0);
    }
}

#[tokio::test]
async fn list_offsets_v11_trailing_or_missing_results_fail_closed() {
    let mock = common::Mock::start().await;
    mock.set_api_max(partitionline::protocol::api_keys::LIST_OFFSETS, 11);
    mock.set_topic_partitions("béta", 8);
    let mut admin = Admin::connect(mock.addr.clone()).await.unwrap();
    let mut consumer = Consumer::new(ConsumerConfig::bootstrap([mock.addr.clone()]))
        .await
        .unwrap();
    let mut body =
        include_bytes!("fixtures/protocol_oracles/list_offsets_v11_uncommitted_response.bin")
            .to_vec();
    body.push(99);
    mock.queue_list_offsets_raw_response(1, body);
    let error = admin.list_offsets([(("béta", 0), -6)]).await.unwrap_err();
    assert!(error.to_string().contains("trailing ListOffsets"));
    let calls_before_reject = mock.list_offsets_calls();
    let rejected = consumer.list_offsets("béta", 0, -6).await.unwrap_err();
    assert!(
        rejected.to_string().contains("Topic name is invalid"),
        "{rejected}"
    );
    assert_eq!(mock.list_offsets_calls(), calls_before_reject);
    mock.queue_list_offsets_raw_response(
        1,
        include_bytes!("fixtures/protocol_oracles/list_offsets_v11_uncommitted_response.bin")
            .to_vec(),
    );
    let error = consumer.list_offsets("t", 0, -6).await.unwrap_err();
    assert!(error.to_string().contains("missing requested partition"));
}

#[tokio::test]
async fn produce_v13_uses_metadata_topic_ids_and_preserves_public_names() {
    let mock = common::Mock::start().await;
    mock.set_api_max(PRODUCE, 13);
    let producer =
        Producer::new(ProducerConfig::bootstrap([mock.addr.clone()]).linger(Duration::ZERO))
            .await
            .unwrap();
    let result = producer
        .send(ProduceRecord::to("t").partition(0).value(&b"topic-id"[..]))
        .await
        .unwrap();
    assert_eq!(result.topic.as_ref(), "t");
    assert_eq!(result.partition, 0);
    assert_eq!(result.offset, 0);
    assert_eq!(mock.last_produce_version(), Some(13));
    let sent = mock.produce_sent_topic_ids();
    assert_eq!(sent.len(), 1);
    assert_eq!(sent[0].0, "t");
    assert_ne!(sent[0].1, [0; 16]);
    producer.close().await.unwrap();
}

#[tokio::test]
async fn produce_v13_stale_id_refreshes_without_extending_delivery_budget() {
    let mock = common::Mock::start().await;
    mock.set_api_max(PRODUCE, 13);
    mock.recreate_topic_on_next_produce("t", [0x71; 16]);
    let producer = Producer::new(
        ProducerConfig::bootstrap([mock.addr.clone()])
            .linger(Duration::ZERO)
            .retry_backoff(Duration::from_millis(1)),
    )
    .await
    .unwrap();
    let result = producer
        .send(ProduceRecord::to("t").partition(0).value(&b"retry-id"[..]))
        .await
        .unwrap();
    assert_eq!(result.topic.as_ref(), "t");
    assert_eq!(result.offset, 0);
    let sent = mock.produce_sent_topic_ids();
    assert_eq!(sent.len(), 2);
    assert_ne!(sent[0].1, sent[1].1);
    assert_eq!(sent[1].1, [0x71; 16]);
    producer.close().await.unwrap();

    let mock = common::Mock::start().await;
    mock.set_api_max(PRODUCE, 13);
    mock.set_produce_error(error::UNKNOWN_TOPIC_ID);
    let mut config = ProducerConfig::bootstrap([mock.addr.clone()]);
    config.linger = Duration::ZERO;
    config.delivery_timeout = Duration::from_millis(100);
    config.retry_backoff = Duration::from_millis(10);
    config.retry_backoff_max = Duration::from_millis(10);
    let producer = Producer::new(config).await.unwrap();
    let start = Instant::now();
    assert!(matches!(
        producer
            .send(ProduceRecord::to("t").value(&b"deadline"[..]))
            .await,
        Err(Error::Timeout)
    ));
    assert!(start.elapsed() < Duration::from_millis(500));
    assert!(mock.produce_sent_topic_ids().len() > 1);
    let _ = producer.close().await;
}

#[tokio::test]
async fn produce_v13_response_identity_uses_sent_snapshot_after_metadata_change() {
    let mock = common::Mock::start().await;
    mock.set_api_max(PRODUCE, 13);
    mock.set_produce_response_delay(Duration::from_millis(120));
    let mut config = ProducerConfig::bootstrap([mock.addr.clone()]);
    config.linger = Duration::ZERO;
    config.metadata_max_age = Duration::ZERO;
    let producer = Producer::new(config).await.unwrap();
    let result = {
        let send = producer.send(ProduceRecord::to("t").value(&b"old-generation"[..]));
        tokio::pin!(send);
        tokio::select! { result=&mut send => panic!("response arrived before snapshot test: {result:?}"),
        _=async { while mock.produce_sent_topic_ids().is_empty(){tokio::task::yield_now().await;} } => {} }
        mock.set_topic_id("t", [0x72; 16]);
        producer.partitions_for("t").await.unwrap();
        send.await.unwrap()
    };
    assert_eq!(result.topic.as_ref(), "t");
    assert_eq!(result.offset, 0);
    assert_ne!(mock.produce_sent_topic_ids()[0].1, [0x72; 16]);
    producer.close().await.unwrap();
}

#[tokio::test]
async fn produce_v13_unsent_uuid_and_missing_metadata_id_fail_clearly() {
    let mock = common::Mock::start().await;
    mock.set_api_max(PRODUCE, 13);
    mock.set_produce_response_id([0xEE; 16]);
    let producer =
        Producer::new(ProducerConfig::bootstrap([mock.addr.clone()]).linger(Duration::ZERO))
            .await
            .unwrap();
    assert!(matches!(
        producer
            .send(ProduceRecord::to("t").value(&b"bad-response"[..]))
            .await,
        Err(Error::Protocol(_))
    ));
    let _ = producer.close().await;
    let mock = common::Mock::start().await;
    mock.set_api_max(PRODUCE, 13);
    mock.set_topic_id("t", [0; 16]);
    let producer =
        Producer::new(ProducerConfig::bootstrap([mock.addr.clone()]).linger(Duration::ZERO))
            .await
            .unwrap();
    assert!(matches!(
        producer
            .send(ProduceRecord::to("t").value(&b"no-id"[..]))
            .await,
        Err(Error::Unsupported(_))
    ));
    assert!(mock.produce_sent_topic_ids().is_empty());
    let _ = producer.close().await;
}

#[tokio::test]
async fn produce_v13_retains_older_name_versions_and_metadata_fallback() {
    for version in 3..=12 {
        let mock = common::Mock::start().await;
        mock.set_api_max(PRODUCE, version);
        let producer =
            Producer::new(ProducerConfig::bootstrap([mock.addr.clone()]).linger(Duration::ZERO))
                .await
                .unwrap();
        let result = producer
            .send(ProduceRecord::to("t").value(&b"name-fallback"[..]))
            .await
            .unwrap();
        assert_eq!(result.topic.as_ref(), "t");
        assert_eq!(mock.last_produce_version(), Some(version));
        assert!(mock.produce_sent_topic_ids().is_empty());
        producer.close().await.unwrap();
    }
    let mock = common::Mock::start().await;
    mock.set_api_max(PRODUCE, 13);
    mock.set_api_max(METADATA, 9);
    let producer =
        Producer::new(ProducerConfig::bootstrap([mock.addr.clone()]).linger(Duration::ZERO))
            .await
            .unwrap();
    producer
        .send(ProduceRecord::to("t").value(&b"old-metadata"[..]))
        .await
        .unwrap();
    assert_eq!(mock.last_produce_version(), Some(12));
    producer.close().await.unwrap();
}

#[tokio::test]
async fn produce_v13_transaction_v2_semantics_and_classic_ceiling() {
    for (feature, end_version, produce_version, explicit_add) in [
        (Some(2), 5, 13, false),
        (Some(1), 5, 11, true),
        (None, 5, 11, true),
        (Some(2), 4, 11, true),
    ] {
        let mock = common::Mock::start().await;
        mock.set_api_max(PRODUCE, 13);
        mock.set_api_max(END_TXN, end_version);
        mock.set_transaction_version(feature);
        let mut config = ProducerConfig::bootstrap([mock.addr.clone()]);
        config.linger = Duration::ZERO;
        config.transactional_id = Some("v13-txn".into());
        let producer = Producer::new(config).await.unwrap();
        producer.begin_transaction().await.unwrap();
        let result = producer
            .send(ProduceRecord::to("t").partition(0).value(&b"txn-v13"[..]))
            .await
            .unwrap();
        assert_eq!(result.topic.as_ref(), "t");
        assert_eq!(mock.last_produce_version(), Some(produce_version));
        assert_eq!(mock.add_partitions_to_txn_calls() > 0, explicit_add);
        producer.commit_transaction().await.unwrap();
        producer.close().await.unwrap();
    }
}
