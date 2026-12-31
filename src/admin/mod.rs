//! Kafka admin client: topics, configs, ACLs, groups, and cluster operations.
//!
//! Every call waits up to [`AdminConfig::request_timeout`]; its `_timeout`
//! variant takes a deadline of its own. Within that time, calls that go to the
//! controller, a coordinator or a partition leader follow it when it moves.
//! A broker that lacks an API returns [`crate::Error::Unsupported`].

mod acls;
mod cluster;
mod config;
mod configs;
mod connection;
mod controller;
mod coordinators;
mod delegation_tokens;
mod delete_records;
mod elections;
mod features;
mod group_offsets;
mod groups;
mod helpers;
mod leaders;
mod list_offsets;
mod log_dirs;
mod metadata;
mod offsets;
mod producers;
mod quorum;
mod quotas;
mod reassignments;
mod scram;
mod share_groups;
mod streams;
mod telemetry;
#[cfg(test)]
mod tests;
mod topic_partitions;
mod topics;
mod transactions;
mod uuid;

use crate::cluster::Cluster;
use crate::error::Result;
use crate::net::BrokerConn;
use crate::protocol::api::{ApiVersion, MetadataResponse};
use coordinators::CoordinatorCache;
use offsets::AdminOffsetConn;
use std::collections::HashMap;
use std::sync::Arc;
use std::time::Duration;

pub use crate::protocol::acl::{
    AccessControlEntry, AccessControlEntryFilter, AclBinding, AclBindingFilter, AclCreationResult,
    AclOperation, AclPatternType, AclPermission, AclResourceType, DeleteAclsMatchingAcl,
    DeletedAclsFilterResult, ResourcePattern, ResourcePatternFilter,
};
pub use crate::protocol::admin::{
    ActiveProducer, AlterConfig, AlterConfigOp, AlterConfigOpType, AlterConfigsResourceResult,
    AlterReplicaLogDirsDirectory, AlterReplicaLogDirsRequest, AlterReplicaLogDirsResponse,
    AlterReplicaLogDirsResponsePartition, AlterReplicaLogDirsResponseTopic,
    AlterReplicaLogDirsTopic, AlterShareGroupOffsetsPartition, AlterShareGroupOffsetsTopic,
    AlteredShareGroupOffsets, AlteredShareGroupOffsetsPartition, AlteredShareGroupOffsetsTopic,
    AssignReplicasToDirsDirectory, AssignReplicasToDirsPartition, AssignReplicasToDirsRequest,
    AssignReplicasToDirsResponse, AssignReplicasToDirsResponseDirectory,
    AssignReplicasToDirsResponsePartition, AssignReplicasToDirsResponseTopic,
    AssignReplicasToDirsTopic, ClientQuotaAlteration, ClientQuotaAlterationResult,
    ClientQuotaEntity, ClientQuotaEntry, ClientQuotaFilter, ClientQuotaFilterComponent,
    ClientQuotaOp, ClientQuotaValue, ClusterDescription, ClusterResource, Config, ConfigEntry,
    ConfigSource, ConfigSynonym, ConfigType, ConsumerGroupAssignment, ConsumerGroupMember,
    ConsumerGroupTopicPartitions, CreatableRenewer, CreateDelegationTokenRequest,
    CreateDelegationTokenResponse, DeletableGroupResult, DeleteShareGroupOffsetsTopic,
    DeletedShareGroupOffsets, DeletedShareGroupOffsetsTopic, DescribableLogDirTopic,
    DescribeClusterBroker, DescribeDelegationTokenOwner, DescribeDelegationTokenRequest,
    DescribeDelegationTokenResponse, DescribeLogDirsPartition, DescribeLogDirsRequest,
    DescribeLogDirsResponse, DescribeLogDirsResult, DescribeLogDirsTopic,
    DescribeProducersPartition, DescribeProducersTopic, DescribeShareGroupOffsetsGroup,
    DescribeShareGroupOffsetsTopic, DescribeTopicPartitionsResponse,
    DescribeUserScramCredentialsResult, DescribedConsumerGroup, DescribedDelegationToken,
    DescribedDelegationTokenRenewer, DescribedGroup, DescribedGroupMember, DescribedShareGroup,
    DescribedShareGroupOffsets, DescribedShareGroupOffsetsPartition,
    DescribedShareGroupOffsetsPartitionWithLag, DescribedShareGroupOffsetsTopic,
    DescribedShareGroupOffsetsTopicWithLag, DescribedShareGroupOffsetsWithLag,
    DescribedTopicPartition, DescribedTopicPartitions, ElectLeadersPartitionResult,
    ElectLeadersResponse, ElectLeadersResult, ElectLeadersTopic, EndpointType,
    ExpireDelegationTokenRequest, ExpireDelegationTokenResponse, GetTelemetrySubscriptionsResponse,
    GroupState, GroupType, ListedConfigResource, ListedGroup, Node, PushTelemetryRequest,
    PushTelemetryResponse, RenewDelegationTokenRequest, RenewDelegationTokenResponse,
    ScramCredentialInfo, ScramMechanism, ShareGroupAssignment, ShareGroupMember,
    ShareGroupTopicPartitions, TopicPartitionCursor, TopicPartitionInfo, TransactionListing,
    TransactionState, TransactionTopic, UnregisterBrokerResponse, UpgradeType, ALTER_CONFIG_APPEND,
    ALTER_CONFIG_DELETE, ALTER_CONFIG_SET, ALTER_CONFIG_SUBTRACT, AUTHORIZED_OPERATIONS_OMITTED,
    CONFIG_SOURCE_DEFAULT, CONFIG_SOURCE_DYNAMIC_BROKER, CONFIG_SOURCE_DYNAMIC_BROKER_LOGGER,
    CONFIG_SOURCE_DYNAMIC_CLIENT_METRICS, CONFIG_SOURCE_DYNAMIC_DEFAULT_BROKER,
    CONFIG_SOURCE_DYNAMIC_GROUP, CONFIG_SOURCE_DYNAMIC_TOPIC, CONFIG_SOURCE_STATIC_BROKER,
    CONFIG_SOURCE_UNKNOWN, CONFIG_TYPE_BOOLEAN, CONFIG_TYPE_CLASS, CONFIG_TYPE_DOUBLE,
    CONFIG_TYPE_INT, CONFIG_TYPE_LIST, CONFIG_TYPE_LONG, CONFIG_TYPE_PASSWORD, CONFIG_TYPE_SHORT,
    CONFIG_TYPE_STRING, CONFIG_TYPE_UNKNOWN, ENDPOINT_TYPE_BROKERS, ENDPOINT_TYPE_CONTROLLERS,
    INVALID_OFFSET_LAG, QUOTA_MATCH_ANY, QUOTA_MATCH_DEFAULT, QUOTA_MATCH_EXACT,
    RESOURCE_BROKER as CONFIG_RESOURCE_BROKER,
    RESOURCE_BROKER_LOGGER as CONFIG_RESOURCE_BROKER_LOGGER,
    RESOURCE_CLIENT_METRICS as CONFIG_RESOURCE_CLIENT_METRICS,
    RESOURCE_GROUP as CONFIG_RESOURCE_GROUP, RESOURCE_TOPIC as CONFIG_RESOURCE_TOPIC,
    SCRAM_SHA_256, SCRAM_SHA_512, SCRAM_UNKNOWN, UNKNOWN_VOLUME_BYTES, UPGRADE_TYPE_SAFE_DOWNGRADE,
    UPGRADE_TYPE_UNSAFE_DOWNGRADE, UPGRADE_TYPE_UPGRADE,
};
pub use crate::protocol::admin::{
    AddRaftVoterResponse, RaftVoterAcknowledgement, RaftVoterEndpoint, RemoveRaftVoterResponse,
};
pub use crate::protocol::admin::{
    DescribeQuorumListener, DescribeQuorumNode, DescribeQuorumReplicaState,
};
pub use crate::protocol::group::OffsetDeleteResult;
pub use config::AdminConfig;
pub use configs::{ConfigReplacement, ConfigResource, ConfigResourceType, ConfigResourceUpdate};
pub use delete_records::{DeletedRecords, RecordsToDelete};
pub use elections::{ElectLeadersOptions, ElectionType};
pub use features::{
    FeatureMetadata, FeatureUpdate, FeatureUpdateResult, FinalizedVersionRange,
    SupportedVersionRange,
};
pub use group_offsets::ListConsumerGroupOffsetsSpec;
pub use groups::{
    ConsumerGroupDescription, MemberToRemove, RemovedMember, DEFAULT_LEAVE_GROUP_REASON,
};
pub(crate) use list_offsets::{index_listed_offsets, ListedOffset};
pub use log_dirs::{ReplicaLogDirInfo, TopicPartitionReplica};
pub use producers::ProducerIdBlock;
pub use quorum::{AddRaftVoterOptions, QuorumInfo, RemoveRaftVoterOptions};
pub use reassignments::{
    AlterPartitionReassignmentsOptions, NewPartitionReassignment, OngoingReassignment,
    PartitionReassignment, ReassignmentResult,
};
pub use scram::{
    UserScramCredentialAlteration, UserScramCredentialDeletion, UserScramCredentialResult,
    UserScramCredentialUpsertion,
};
pub use streams::{DescribeStreamsGroupsOptions, StreamsGroupDescription};
pub(crate) use telemetry::fetch_client_instance_id;
pub use topics::{NewPartitions, NewTopic, TopicCollection, TopicDescription, TopicListing};
pub use transactions::{
    AbortTransactionSpec, BrokerTransactionListings, FencedProducer, ListTransactionsOptions,
};
pub use uuid::Uuid;

/// Kafka admin client: topics, configs, ACLs, groups, and cluster operations.
pub struct Admin {
    cfg: AdminConfig,
    conn: BrokerConn,
    versions: HashMap<i16, ApiVersion>,
    create_version: i16,
    delete_version: i16,
    describe_version: Option<i16>,
    partitions_version: Option<i16>,
    alter_version: Option<i16>,
    legacy_alter_version: Option<i16>,
    delete_records_version: Option<i16>,
    describe_producers_version: Option<i16>,
    describe_cluster_version: Option<i16>,
    create_acls_version: Option<i16>,
    describe_acls_version: Option<i16>,
    delete_acls_version: Option<i16>,
    metadata_version: i16,
    /// Last Metadata body. Refilled in place and read only after a successful fetch.
    metadata_image: MetadataResponse,
    find_coord_version: Option<i16>,
    offset_delete_version: Option<i16>,
    list_reassign_version: Option<i16>,
    update_features_version: Option<i16>,
    alter_user_scram_version: Option<i16>,
    describe_user_scram_version: Option<i16>,
    unregister_broker_version: Option<i16>,
    describe_client_quotas_version: Option<i16>,
    alter_client_quotas_version: Option<i16>,
    allocate_producer_ids_version: Option<i16>,
    describe_transactions_version: Option<i16>,
    consumer_group_describe_version: Option<i16>,
    describe_groups_version: Option<i16>,
    list_groups_version: Option<i16>,
    delete_groups_version: Option<i16>,
    share_group_describe_version: Option<i16>,
    describe_share_group_offsets_version: Option<i16>,
    alter_share_group_offsets_version: Option<i16>,
    delete_share_group_offsets_version: Option<i16>,
    describe_topic_partitions_version: Option<i16>,
    list_config_resources_version: Option<i16>,
    get_telemetry_subscriptions_version: Option<i16>,
    /// Cached KIP-714 client instance UUID (`None` until first fetch).
    cached_client_instance_id: Option<[u8; 16]>,
    push_telemetry_version: Option<i16>,
    assign_replicas_to_dirs_version: Option<i16>,
    alter_replica_log_dirs_version: Option<i16>,
    create_delegation_token_version: Option<i16>,
    renew_delegation_token_version: Option<i16>,
    expire_delegation_token_version: Option<i16>,
    describe_delegation_token_version: Option<i16>,
    cluster: Cluster,
    conns: HashMap<i32, AdminOffsetConn>,
    /// The last remote coordinator used by named OffsetFetch v10. The next
    /// FindCoordinator must return its exact address before it can be reused.
    group_offset_reader: Option<BrokerConn>,
    /// ApiVersions learned for a broker address. A later dial skips the handshake.
    peer_versions: HashMap<String, Vec<ApiVersion>>,
    /// Controller broker dropped after `NOT_CONTROLLER`. Dialed again while
    /// the broker directory reloads.
    controller_redial: Option<i32>,
    reconnect_fails: HashMap<i32, u32>,
    group_coords: CoordinatorCache,
    txn_coords: CoordinatorCache,
    stats: Arc<crate::metrics::AdminTracker>,
}

impl Admin {
    /// Negotiated ApiVersions for this connection.
    #[must_use]
    pub fn versions(&self) -> &HashMap<i16, ApiVersion> {
        &self.versions
    }

    /// Admin RPC counters and round-trip latency since connect.
    ///
    /// Java `Admin.metrics()` is Kafka's live metric map. This snapshot
    /// counts every Admin [`BrokerConn::roundtrip`]. `errors` is I/O,
    /// timeout, and protocol failure — not a decoded broker `error_code`
    /// on a valid body. `connections` is the bootstrap socket plus
    /// per-node sockets and the retained remote OffsetFetch coordinator.
    #[must_use]
    pub fn metrics(&self) -> crate::AdminMetrics {
        self.stats
            .snapshot(1 + self.conns.len() as u64 + u64::from(self.group_offset_reader.is_some()))
    }

    /// Close all Admin sockets, including cached broker and offset connections.
    pub async fn close(mut self) -> Result<()> {
        // Wake every idle watch before waiting for any one stream lock.
        for conn in self.sockets_mut() {
            conn.close();
        }
        for conn in self.sockets_mut() {
            conn.shutdown_closed_transport().await;
        }
        // Keep the plaintext watchers alive to drain pending peer writes.
        // One scheduler wait covers the whole set of terminal shutdowns.
        crate::net::settle_closed_socket().await;
        Ok(())
    }

    /// [`Self::close`] with a timeout (Java `close(Duration)`).
    ///
    /// Admin has no LeaveGroup; the duration is unused, same as
    /// [`crate::Consumer::close_timeout`].
    pub async fn close_timeout(self, _timeout: Duration) -> Result<()> {
        self.close().await
    }
}
