use super::*;
use crate::admin::configs::{ConfigResource, ConfigResourceType};
use crate::admin::features::{
    FeatureMetadata, FeatureUpdate, FinalizedVersionRange, SupportedVersionRange,
};
use crate::admin::group_offsets::ListConsumerGroupOffsetsSpec;
use crate::admin::groups::{MemberToRemove, RemovedMember};
use crate::admin::producers::ProducerIdBlock;
use crate::admin::topics::{NewPartitions, NewTopic};
use crate::admin::transactions::{AbortTransactionSpec, FencedProducer};
use crate::admin::uuid::Uuid;
use crate::error::Error;
use crate::protocol::admin::{CreateTopicsRequest, CreatedTopicConfig, TopicResult};

#[test]
fn admin_java_spec_getters_match_fields() {
    let topic = NewTopic::new("orders", 3, 1);
    assert_eq!(topic.name(), "orders");
    assert_eq!(topic.num_partitions(), 3);
    assert_eq!(topic.replication_factor(), 1);
    assert!(topic.replicas_assignments().is_none());
    assert_eq!(
        topic.to_string(),
        "(name=orders, numPartitions=3, replicationFactor=1, replicasAssignments=null, configs=null)"
    );
    assert_eq!(
        NewTopic::broker_defaults("t").to_string(),
        "(name=t, numPartitions=default, replicationFactor=default, replicasAssignments=null, configs=null)"
    );
    let assigned = NewTopic::with_assignments("t", [(0, vec![1, 2])]);
    assert_eq!(
        assigned.num_partitions(),
        CreateTopicsRequest::NO_NUM_PARTITIONS
    );
    assert_eq!(
        assigned.replication_factor(),
        CreateTopicsRequest::NO_REPLICATION_FACTOR
    );
    assert_eq!(
        assigned.replicas_assignments(),
        Some(&[(0, vec![1, 2])][..])
    );
    assert_eq!(
        assigned.to_string(),
        "(name=t, numPartitions=default, replicationFactor=default, replicasAssignments={0=[1, 2]}, configs=null)"
    );
    assert_eq!(
        NewTopic::new("orders", 3, 1)
            .config("cleanup.policy", "compact")
            .to_string(),
        "(name=orders, numPartitions=3, replicationFactor=1, replicasAssignments=null, configs={cleanup.policy=compact})"
    );
    let parts = NewPartitions::increase_to("t", 5);
    assert_eq!(parts.name(), "t");
    assert_eq!(parts.total_count(), 5);
    assert!(parts.assignments().is_none());
    assert_eq!(parts.to_string(), "(totalCount=5, newAssignments=null)");
    let with = parts.with_assignments([vec![1, 2]]);
    assert_eq!(with.assignments().map(<[Vec<i32>]>::len), Some(1));
    assert_eq!(with.to_string(), "(totalCount=5, newAssignments=[[1, 2]])");
    assert_eq!(
        NewPartitions::increase_to("t", 5)
            .with_assignments(Vec::<Vec<i32>>::new())
            .to_string(),
        "(totalCount=5, newAssignments=[])"
    );
    let abort = AbortTransactionSpec::new(("events", 2), 9, 1, 3);
    assert_eq!(
        abort.topic_partition(),
        crate::TopicPartition::new("events", 2)
    );
    assert_eq!(abort.producer_id(), 9);
    assert_eq!(abort.producer_epoch(), 1);
    assert_eq!(abort.coordinator_epoch(), 3);
    assert_eq!(
        abort.to_string(),
        "AbortTransactionSpec(topicPartition=events-2, producerId=9, producerEpoch=1, coordinatorEpoch=3)"
    );
    let member = MemberToRemove::new("i-1");
    assert_eq!(member.group_instance_id(), "i-1");
    let removed = RemovedMember {
        member_id: "m".into(),
        group_instance_id: Some("i-1".into()),
        error_code: 0,
    };
    assert_eq!(removed.member_id(), "m");
    assert_eq!(removed.group_instance_id(), Some("i-1"));
    assert_eq!(removed.error_code(), 0);
    let spec = ListConsumerGroupOffsetsSpec::topic_partitions([("t", 0)]);
    assert_eq!(spec.partitions().map(<[_]>::len), Some(1));
    assert_eq!(
        spec.to_string(),
        "ListConsumerGroupOffsetsSpec(topicPartitions=[t-0])"
    );
    assert_eq!(
        ListConsumerGroupOffsetsSpec::topic_partitions([("t", 0), ("t", 1)]).to_string(),
        "ListConsumerGroupOffsetsSpec(topicPartitions=[t-0, t-1])"
    );
    assert_eq!(
        ListConsumerGroupOffsetsSpec {
            partitions: Some(Vec::new()),
        }
        .to_string(),
        "ListConsumerGroupOffsetsSpec(topicPartitions=[])"
    );
    assert!(ListConsumerGroupOffsetsSpec::all().partitions().is_none());
    assert_eq!(
        ListConsumerGroupOffsetsSpec::all().to_string(),
        "ListConsumerGroupOffsetsSpec(topicPartitions=null)"
    );
    let update = FeatureUpdate::new("metadata.version", 20);
    assert_eq!(update.name(), "metadata.version");
    assert_eq!(update.max_version_level(), 20);
    assert!(!update.is_delete_request());
    assert_eq!(
        update.to_string(),
        "FeatureUpdate{maxVersionLevel:20, upgradeType:UPGRADE}"
    );
    assert_eq!(
        FeatureUpdate::new("metadata.version", 20)
            .upgrade_type(UpgradeType::SafeDowngrade)
            .to_string(),
        "FeatureUpdate{maxVersionLevel:20, upgradeType:SAFE_DOWNGRADE}"
    );
    assert!(!FeatureUpdate::new("metadata.version", 20)
        .upgrade_type(UpgradeType::SafeDowngrade)
        .is_delete_request());
    assert_eq!(
        FeatureUpdate::new("metadata.version", 0)
            .upgrade_type(UpgradeType::UnsafeDowngrade)
            .to_string(),
        "FeatureUpdate{maxVersionLevel:0, upgradeType:UNSAFE_DOWNGRADE}"
    );
    assert!(FeatureUpdate::new("metadata.version", 0)
        .upgrade_type(UpgradeType::UnsafeDowngrade)
        .is_delete_request());
    assert!(FeatureUpdate::new("metadata.version", 0)
        .upgrade_type(UpgradeType::SafeDowngrade)
        .is_delete_request());
    assert!(!FeatureUpdate::new("metadata.version", 0).is_delete_request());
    assert_eq!(UpgradeType::Upgrade.to_string(), "UPGRADE");
    assert_eq!(UpgradeType::SafeDowngrade.to_string(), "SAFE_DOWNGRADE");
    assert_eq!(UpgradeType::UnsafeDowngrade.to_string(), "UNSAFE_DOWNGRADE");
    assert_eq!(UpgradeType::Upgrade.code(), UPGRADE_TYPE_UPGRADE);
    assert_eq!(
        UpgradeType::SafeDowngrade.code(),
        UPGRADE_TYPE_SAFE_DOWNGRADE
    );
    assert_eq!(
        UpgradeType::UnsafeDowngrade.code(),
        UPGRADE_TYPE_UNSAFE_DOWNGRADE
    );
    assert_eq!(UpgradeType::from_code(1), Some(UpgradeType::Upgrade));
    assert_eq!(UpgradeType::from_code(2), Some(UpgradeType::SafeDowngrade));
    assert_eq!(
        UpgradeType::from_code(3),
        Some(UpgradeType::UnsafeDowngrade)
    );
    assert!(UpgradeType::from_code(0).is_none());
    assert!(UpgradeType::from_code(99).is_none());
    assert_eq!(
        FeatureUpdate::new("metadata.version", 1)
            .upgrade_type(0_i8)
            .to_string(),
        "FeatureUpdate{maxVersionLevel:1, upgradeType:UNKNOWN}"
    );
    let range = SupportedVersionRange::new("metadata.version", 1, 20).unwrap();
    assert_eq!(range.min_version(), 1);
    assert_eq!(range.max_version(), 20);
    assert_eq!(
        range.to_string(),
        "SupportedVersionRange[min_version:1, max_version:20]"
    );
    let fin = FinalizedVersionRange::new("metadata.version", 1, 17).unwrap();
    assert_eq!(fin.min_version_level(), 1);
    assert_eq!(fin.max_version_level(), 17);
    assert_eq!(
        fin.to_string(),
        "FinalizedVersionRange[min_version_level:1, max_version_level:17]"
    );
    let kraft = SupportedVersionRange::new("kraft.version", 0, 1).unwrap();
    assert_eq!(
        kraft.to_string(),
        "SupportedVersionRange[min_version:0, max_version:1]"
    );
    let err = SupportedVersionRange::new("f", 0, -1).unwrap_err();
    assert!(
        matches!(err, Error::Protocol(_)),
        "negative maxVersion is Java IllegalArgumentException, got {err}"
    );
    assert!(
        err.to_string().contains(
            "Expected 0 <= minVersion <= maxVersion but received minVersion:0, maxVersion:-1."
        ),
        "got {err}"
    );
    let err = SupportedVersionRange::new("f", 2, 1).unwrap_err();
    assert!(
        err.to_string()
            .contains("but received minVersion:2, maxVersion:1."),
        "got {err}"
    );
    let err = FinalizedVersionRange::new("f", -1, 1).unwrap_err();
    assert!(
        matches!(err, Error::Protocol(_)),
        "negative minVersionLevel is Java IllegalArgumentException, got {err}"
    );
    assert!(
        err.to_string().contains(
            "Expected minVersionLevel >= 0, maxVersionLevel >= 0 and maxVersionLevel >= minVersionLevel, but received minVersionLevel: -1, maxVersionLevel: 1"
        ),
        "got {err}"
    );
    let err = FinalizedVersionRange::new("f", 2, 1).unwrap_err();
    assert!(
        err.to_string()
            .contains("minVersionLevel: 2, maxVersionLevel: 1"),
        "got {err}"
    );
    let zero = FinalizedVersionRange::new("f", 0, 0).unwrap();
    assert_eq!(zero.min_version_level(), 0);
    assert_eq!(zero.max_version_level(), 0);
    let md = FeatureMetadata {
        supported_features: vec![range],
        finalized_features: vec![fin],
        finalized_features_epoch: Some(8),
        zk_migration_ready: true,
    };
    assert_eq!(md.supported_features().len(), 1);
    assert_eq!(md.finalized_features().len(), 1);
    assert_eq!(md.finalized_features_epoch(), Some(8));
    assert!(md.zk_migration_ready());
    assert_eq!(
        md.to_string(),
        "FeatureMetadata{finalizedFeatures:{(metadata.version -> FinalizedVersionRange[min_version_level:1, max_version_level:17])}, finalizedFeaturesEpoch:8, supportedFeatures:{(metadata.version -> SupportedVersionRange[min_version:1, max_version:20])}}"
    );
    let empty_epoch = FeatureMetadata {
        finalized_features_epoch: None,
        supported_features: Vec::new(),
        finalized_features: Vec::new(),
        zk_migration_ready: false,
    };
    assert_eq!(
        empty_epoch.to_string(),
        "FeatureMetadata{finalizedFeatures:{}, finalizedFeaturesEpoch: , supportedFeatures:{}}"
    );
    let cluster = ClusterDescription::new(
        0,
        None,
        Some("mock".into()),
        1,
        1,
        AUTHORIZED_OPERATIONS_OMITTED,
        vec![DescribeClusterBroker::new(
            1,
            "127.0.0.1",
            9092,
            Some("r".into()),
            false,
        )],
    );
    assert_eq!(cluster.error_code(), 0);
    assert_eq!(cluster.cluster_id(), Some("mock"));
    assert_eq!(
        cluster.cluster_resource().to_string(),
        "ClusterResource(clusterId=mock)"
    );
    assert_eq!(cluster.cluster_resource().cluster_id(), Some("mock"));
    assert_eq!(
        ClusterResource::new(None::<String>).to_string(),
        "ClusterResource(clusterId=null)"
    );
    assert_eq!(cluster.controller_id(), 1);
    assert_eq!(cluster.brokers()[0].id(), 1);
    assert_eq!(cluster.brokers()[0].host(), "127.0.0.1");
    assert_eq!(cluster.brokers()[0].port(), 9092);
    assert_eq!(cluster.brokers()[0].rack(), Some("r"));
    assert!(cluster.brokers()[0].has_rack());
    assert!(!cluster.brokers()[0].is_fenced());
    assert_eq!(cluster.brokers()[0].id_string(), "1");
    assert!(!cluster.brokers()[0].is_empty());
    assert!(cluster.error_message().is_none());
    assert_eq!(
        cluster.brokers()[0].to_string(),
        "127.0.0.1:9092 (id: 1 rack: r isFenced: false)"
    );
    let empty = DescribeClusterBroker::no_node();
    assert_eq!(empty.id(), -1);
    assert!(empty.is_empty());
    assert_eq!(empty.id_string(), "-1");
    assert_eq!(empty.to_string(), ":-1 (id: -1 rack: null isFenced: false)");
    let from_broker: Node =
        crate::protocol::api::Broker::new(1, "127.0.0.1", 9092, Some("r".into())).into();
    assert_eq!(from_broker.id(), 1);
    assert_eq!(from_broker.host(), "127.0.0.1");
    assert!(!from_broker.is_fenced());
    let from_endpoint: Node = crate::protocol::api::NodeEndpoint::new(2, "h2", 9093, None).into();
    assert_eq!(from_endpoint.id_string(), "2");
    assert!(!from_endpoint.has_rack());
    assert_eq!(
        from_endpoint.to_string(),
        "h2:9093 (id: 2 rack: null isFenced: false)"
    );
}

#[test]
fn remaining_admin_result_getters_match_java() {
    let pid = ProducerIdBlock {
        producer_id_start: 1000,
        producer_id_len: 1000,
    };
    assert_eq!(pid.producer_id_start(), 1000);
    assert_eq!(pid.producer_id_len(), 1000);
    let fenced = FencedProducer {
        transactional_id: "tid".into(),
        producer_id: 9,
        epoch: 1,
    };
    assert_eq!(fenced.transactional_id(), "tid");
    assert_eq!(fenced.producer_id(), 9);
    assert_eq!(fenced.epoch(), 1);
    let deleted = DeletedAclsFilterResult {
        error_code: 0,
        error_message: None,
        matching: vec![crate::protocol::acl::DeleteAclsResponse::matching_acl(
            &AclBinding::allow_topic("t", "User:alice"),
            &crate::error::ApiError::NONE,
        )],
    };
    assert_eq!(deleted.error_code(), 0);
    assert!(deleted.error_message().is_none());
    assert_eq!(deleted.matching().len(), 1);
    let altered = AlterConfigsResourceResult {
        error_code: 0,
        error_message: None,
        resource_type: CONFIG_RESOURCE_TOPIC,
        name: "t".into(),
    };
    assert_eq!(altered.error_code(), 0);
    assert_eq!(altered.name(), "t");
    assert!(altered.error_message().is_none());
    let created = TopicResult {
        name: "orders".into(),
        error_code: 0,
        error_message: None,
        topic_id: Uuid::ONE.to_bytes(),
        num_partitions: 3,
        replication_factor: 1,
        configs: vec![CreatedTopicConfig {
            name: "cleanup.policy".into(),
            value: Some("compact".into()),
            read_only: false,
            config_source: CONFIG_SOURCE_DYNAMIC_TOPIC,
            is_sensitive: false,
        }],
    };
    assert_eq!(created.name(), "orders");
    assert_eq!(created.error_code(), 0);
    assert!(created.error_message().is_none());
    assert_eq!(created.topic_id(), Uuid::ONE);
    assert_eq!(created.num_partitions(), 3);
    assert_eq!(created.replication_factor(), 1);
    assert_eq!(
        created
            .config()
            .get("cleanup.policy")
            .and_then(ConfigEntry::value),
        Some("compact")
    );
    let listed = ListedConfigResource::new("r", CONFIG_RESOURCE_CLIENT_METRICS);
    assert_eq!(listed.name(), "r");
    assert_eq!(
        listed.resource_type(),
        Some(ConfigResourceType::ClientMetrics)
    );
    assert!(!listed.is_default());
    assert_eq!(
        listed.to_string(),
        "ConfigResource(type=CLIENT_METRICS, name='r')"
    );
    assert!(ListedConfigResource::new("", CONFIG_RESOURCE_BROKER).is_default());
    assert_eq!(
        ListedConfigResource::new("t", CONFIG_RESOURCE_TOPIC).to_string(),
        "ConfigResource(type=TOPIC, name='t')"
    );
    let resource = listed.to_config_resource();
    assert_eq!(resource.name(), "r");
    assert_eq!(
        resource.resource_type(),
        Some(ConfigResourceType::ClientMetrics)
    );
    let owned = ConfigResource::from(listed);
    assert_eq!(owned.name(), "r");
    let deleted = DeletableGroupResult::new("g", 0);
    assert_eq!(deleted.group_id(), "g");
    assert_eq!(deleted.error_code(), 0);
    let telemetry = GetTelemetrySubscriptionsResponse::new(
        0,
        Uuid::from_bytes([0x11; 16]),
        1,
        vec![1],
        1000,
        100,
        true,
        vec!["m".into()],
    );
    assert_eq!(telemetry.error_code(), 0);
    assert_eq!(telemetry.throttle_time_ms(), 0);
    assert_eq!(telemetry.client_instance_id(), Uuid::from_bytes([0x11; 16]));
    assert_eq!(telemetry.subscription_id(), 1);
    assert_eq!(telemetry.accepted_compression_types(), &[1]);
    assert_eq!(telemetry.push_interval_ms(), 1000);
    assert_eq!(telemetry.telemetry_max_bytes(), 100);
    assert!(telemetry.delta_temporality());
    assert_eq!(telemetry.requested_metrics(), &["m".to_string()]);
    assert_eq!(PushTelemetryResponse::new(0).error_code(), 0);
    assert_eq!(PushTelemetryResponse::new(0).throttle_time_ms(), 0);
    let push = PushTelemetryRequest::new(Uuid::from_bytes([0x11; 16]), 1, false, 0, b"m".to_vec());
    assert_eq!(push.client_instance_id(), Uuid::from_bytes([0x11; 16]));
    assert_eq!(push.subscription_id(), 1);
    assert!(!push.terminating());
    assert_eq!(push.compression_type(), 0);
    assert_eq!(push.metrics(), b"m");
    let cluster = ClusterDescription::new(
        0,
        None,
        Some("c".into()),
        2,
        1,
        AUTHORIZED_OPERATIONS_OMITTED,
        vec![
            DescribeClusterBroker::new(1, "h1", 9092, None, false),
            DescribeClusterBroker::new(2, "h2", 9092, Some("r".into()), false),
        ],
    );
    assert_eq!(cluster.nodes().len(), 2);
    assert_eq!(cluster.controller().map(DescribeClusterBroker::id), Some(2));
    assert_eq!(
        cluster.authorized_operations(),
        AUTHORIZED_OPERATIONS_OMITTED
    );
    assert!(cluster.error_message().is_none());
    let controller = cluster.controller().unwrap();
    assert_eq!(controller.id_string(), "2");
    assert!(!controller.is_empty());
    assert_eq!(
        controller.to_string(),
        "h2:9092 (id: 2 rack: r isFenced: false)"
    );
    let no_controller = ClusterDescription {
        controller_id: -1,
        ..cluster.clone()
    };
    assert!(no_controller.controller().is_none());
    let unreg = UnregisterBrokerResponse::new(0, None);
    assert_eq!(unreg.error_code(), 0);
    assert!(unreg.error_message().is_none());
}
