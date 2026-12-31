//! Open, reuse and drop broker connections.

use super::config::AdminConfig;
use super::coordinators::CoordinatorCache;
use super::offsets::AdminOffsetConn;
use super::Admin;
use crate::cluster::Cluster;
use crate::error::{Error, Result};
use crate::net::BrokerConn;
use crate::protocol::api::{ApiVersion, ApiVersionsResponse, MetadataResponse};
use crate::protocol::api_keys::{
    pick_version, ALLOCATE_PRODUCER_IDS, ALTER_CLIENT_QUOTAS, ALTER_CONFIGS,
    ALTER_REPLICA_LOG_DIRS, ALTER_SHARE_GROUP_OFFSETS, ALTER_USER_SCRAM_CREDENTIALS,
    ASSIGN_REPLICAS_TO_DIRS, CONSUMER_GROUP_DESCRIBE, CREATE_ACLS, CREATE_DELEGATION_TOKEN,
    CREATE_PARTITIONS, CREATE_TOPICS, DELETE_ACLS, DELETE_GROUPS, DELETE_RECORDS,
    DELETE_SHARE_GROUP_OFFSETS, DELETE_TOPICS, DESCRIBE_ACLS, DESCRIBE_CLIENT_QUOTAS,
    DESCRIBE_CLUSTER, DESCRIBE_CONFIGS, DESCRIBE_DELEGATION_TOKEN, DESCRIBE_GROUPS,
    DESCRIBE_PRODUCERS, DESCRIBE_SHARE_GROUP_OFFSETS, DESCRIBE_TOPIC_PARTITIONS,
    DESCRIBE_TRANSACTIONS, DESCRIBE_USER_SCRAM_CREDENTIALS, EXPIRE_DELEGATION_TOKEN,
    FIND_COORDINATOR, GET_TELEMETRY_SUBSCRIPTIONS, INCREMENTAL_ALTER_CONFIGS,
    LIST_CONFIG_RESOURCES, LIST_GROUPS, LIST_PARTITION_REASSIGNMENTS, METADATA, OFFSET_DELETE,
    PUSH_TELEMETRY, RENEW_DELEGATION_TOKEN, SHARE_GROUP_DESCRIBE, UNREGISTER_BROKER,
    UPDATE_FEATURES,
};
use crate::protocol::sasl;
use bytes::{Bytes, BytesMut};
use std::collections::HashMap;
use std::sync::Arc;
use std::time::{Duration, Instant};

pub(super) fn startup_remaining(deadline: Instant) -> Result<Duration> {
    let remaining = deadline.saturating_duration_since(Instant::now());
    if remaining.is_zero() {
        Err(Error::Timeout)
    } else {
        Ok(remaining)
    }
}

async fn dial_admin_socket(
    addr: &str,
    cfg: &AdminConfig,
    stats: &Arc<crate::metrics::AdminTracker>,
    deadline: Instant,
) -> Result<AdminOffsetConn> {
    let opened = async {
        let rest = deadline.saturating_duration_since(Instant::now());
        if rest.is_zero() {
            return Err(Error::Timeout);
        }
        let mut conn = BrokerConn::connect_tls(
            addr,
            &cfg.client_id,
            cfg.connect_timeout.min(rest),
            cfg.tls.as_ref(),
        )
        .await?;
        conn.set_stats(Arc::clone(stats));
        let rest = deadline.saturating_duration_since(Instant::now());
        if rest.is_zero() {
            return Err(Error::Timeout);
        }
        let versions_resp = crate::protocol::api::negotiate_api_versions(&mut conn, rest).await?;
        sasl::apply_api_keys(&mut conn, &versions_resp.api_keys);
        let rest = deadline.saturating_duration_since(Instant::now());
        if rest.is_zero() {
            return Err(Error::Timeout);
        }
        sasl::authenticate(
            &mut conn,
            cfg.sasl_plain.as_ref(),
            cfg.sasl_scram.as_ref(),
            cfg.sasl_scram_sha512.as_ref(),
            cfg.sasl_oauthbearer.as_deref(),
            cfg.sasl_oauthbearer_oidc.as_ref(),
            rest,
        )
        .await?;
        Ok(AdminOffsetConn::new(conn, &versions_resp))
    }
    .await;
    // A failed handshake drops its socket in this call. Yield so the broker
    // observes that close before the error returns. A successful dial keeps
    // the socket and does not wait.
    if opened.is_err() {
        crate::net::settle_closed_socket().await;
    }
    opened
}

async fn dial_known_admin_socket(
    addr: &str,
    cfg: &AdminConfig,
    stats: &Arc<crate::metrics::AdminTracker>,
    keys: &[ApiVersion],
    deadline: Instant,
) -> Result<AdminOffsetConn> {
    let opened = async {
        let rest = deadline.saturating_duration_since(Instant::now());
        if rest.is_zero() {
            return Err(Error::Timeout);
        }
        let mut conn = BrokerConn::connect_tls(
            addr,
            &cfg.client_id,
            cfg.connect_timeout.min(rest),
            cfg.tls.as_ref(),
        )
        .await?;
        conn.set_stats(Arc::clone(stats));
        let versions_resp = ApiVersionsResponse {
            error_code: 0,
            api_keys: keys.to_vec(),
            throttle_time_ms: 0,
            supported_features: Vec::new(),
            finalized_features_epoch: None,
            finalized_features: Vec::new(),
            zk_migration_ready: false,
        };
        sasl::apply_api_keys(&mut conn, &versions_resp.api_keys);
        let rest = deadline.saturating_duration_since(Instant::now());
        if rest.is_zero() {
            return Err(Error::Timeout);
        }
        sasl::authenticate(
            &mut conn,
            cfg.sasl_plain.as_ref(),
            cfg.sasl_scram.as_ref(),
            cfg.sasl_scram_sha512.as_ref(),
            cfg.sasl_oauthbearer.as_deref(),
            cfg.sasl_oauthbearer_oidc.as_ref(),
            rest,
        )
        .await?;
        Ok(AdminOffsetConn::new(conn, &versions_resp))
    }
    .await;
    if opened.is_err() {
        crate::net::settle_closed_socket().await;
    }
    opened
}

pub(super) async fn dial_admin_peer(
    addr: &str,
    cfg: &AdminConfig,
    stats: &Arc<crate::metrics::AdminTracker>,
    keys: &[ApiVersion],
    deadline: Instant,
) -> Result<AdminOffsetConn> {
    if keys.is_empty() {
        dial_admin_socket(addr, cfg, stats, deadline).await
    } else {
        dial_known_admin_socket(addr, cfg, stats, keys, deadline).await
    }
}

impl Admin {
    /// Connect with default config to one bootstrap server.
    pub async fn connect(bootstrap: impl Into<String>) -> Result<Self> {
        Self::new(AdminConfig::bootstrap([bootstrap.into()])).await
    }

    /// Connect using `cfg`.
    ///
    /// Several bootstraps race that handshake. The first one to finish is kept, so
    /// a peer that accepts TCP and then stalls cannot hold a reachable broker for
    /// the whole connect timeout.
    ///
    /// CreateTopics, DeleteTopics, and Metadata are required at connect.
    /// Configuration, partition expansion, record deletion, ACL, coordinator, and
    /// group APIs are optional; missing APIs fail on the method with
    /// [`Error::Unsupported`] before discovery or dispatch.
    ///
    /// DescribeTopicPartitions, ConsumerGroupDescribe, ShareGroupDescribe, the
    /// share-offset RPCs, AllocateProducerIds, ListConfigResources,
    /// GetTelemetrySubscriptions, PushTelemetry, AssignReplicasToDirs,
    /// UnregisterBroker, DescribeProducers, DescribeCluster, UpdateFeatures,
    /// DescribeClientQuotas, AlterClientQuotas, AlterUserScramCredentials,
    /// DescribeUserScramCredentials, AlterReplicaLogDirs, DescribeLogDirs, the
    /// delegation-token APIs, DescribeTransactions, ListTransactions,
    /// AlterPartitionReassignments, ListPartitionReassignments, OffsetDelete, and
    /// IncrementalAlterConfigs are optional at connect. Missing APIs fail on the
    /// method with [`Error::Unsupported`].
    pub async fn new(cfg: AdminConfig) -> Result<Self> {
        let deadline = Instant::now()
            .checked_add(cfg.request_timeout)
            .ok_or(Error::Timeout)?;
        crate::net::Deadline::from_std(deadline)
            .run(Self::new_until(cfg, deadline))
            .await
    }

    /// TCP, ApiVersions, and SASL on one bootstrap, bounded by `deadline`.
    async fn open_one_bootstrap(
        cfg: &AdminConfig,
        addr: &str,
        stats: &Arc<crate::metrics::AdminTracker>,
        deadline: Instant,
    ) -> Result<(BrokerConn, crate::protocol::api::ApiVersionsResponse)> {
        let opened = async {
            let mut conn = BrokerConn::connect_tls(
                addr,
                &cfg.client_id,
                cfg.connect_timeout.min(startup_remaining(deadline)?),
                cfg.tls.as_ref(),
            )
            .await?;
            conn.set_stats(Arc::clone(stats));
            let resp = crate::protocol::api::negotiate_api_versions(
                &mut conn,
                startup_remaining(deadline)?,
            )
            .await?;
            sasl::apply_api_keys(&mut conn, &resp.api_keys);
            sasl::authenticate(
                &mut conn,
                cfg.sasl_plain.as_ref(),
                cfg.sasl_scram.as_ref(),
                cfg.sasl_scram_sha512.as_ref(),
                cfg.sasl_oauthbearer.as_deref(),
                cfg.sasl_oauthbearer_oidc.as_ref(),
                startup_remaining(deadline)?,
            )
            .await?;
            Ok((conn, resp))
        }
        .await;
        // A failed handshake drops its socket in this call. Yield so the broker
        // observes that close before the error returns. A successful dial keeps
        // the socket and does not wait.
        if opened.is_err() {
            crate::net::settle_closed_socket().await;
        }
        opened
    }

    /// Race bootstrap handshakes and return as soon as the losers have stopped.
    ///
    /// [`Self::new`] continues with cluster metadata after this race, and those
    /// later awaits hide a handshake that was only aborted.
    #[doc(hidden)]
    pub async fn test_race_bootstrap(cfg: AdminConfig) -> Result<()> {
        let deadline = Instant::now()
            .checked_add(cfg.request_timeout)
            .ok_or(Error::Timeout)?;
        let stats = Arc::new(crate::metrics::AdminTracker::default());
        let _opened = Self::open_bootstrap(&cfg, &stats, deadline).await?;
        Ok(())
    }

    /// Cancel handshakes that lost the bootstrap race and wait until they stop.
    ///
    /// Abort only schedules cancellation. On a current-thread runtime a read
    /// stays inside the broker until this caller yields.
    async fn finish_aborted_handshakes(
        mut set: tokio::task::JoinSet<
            Result<(BrokerConn, crate::protocol::api::ApiVersionsResponse)>,
        >,
    ) {
        set.abort_all();
        let mut extra = 0u32;
        while !set.is_empty() {
            tokio::select! {
                biased;
                joined = set.join_next() => {
                    let Some(joined) = joined else {
                        break;
                    };
                    if let Ok(Ok((mut conn, _))) = joined {
                        Self::retire_admin_socket(&mut conn).await;
                    }
                }
                () = tokio::task::yield_now() => {
                    extra = extra.saturating_add(1);
                    if extra >= 8 {
                        break;
                    }
                }
            }
        }
        // A cancelled admin handshake drops its socket when the task is polled.
        // The idle watch then has to run before that broker sees the close.
        crate::net::settle_closed_socket().await;
    }

    pub(crate) async fn finish_aborted_indexed_handshakes(
        mut set: tokio::task::JoinSet<(
            usize,
            Result<(BrokerConn, crate::protocol::api::ApiVersionsResponse)>,
        )>,
    ) {
        set.abort_all();
        let mut extra = 0u32;
        while !set.is_empty() {
            tokio::select! {
                biased;
                joined = set.join_next() => {
                    let Some(joined) = joined else {
                        break;
                    };
                    if let Ok((_, Ok((mut conn, _)))) = joined {
                        Self::retire_admin_socket(&mut conn).await;
                    }
                }
                () = tokio::task::yield_now() => {
                    extra = extra.saturating_add(1);
                    if extra >= 8 {
                        break;
                    }
                }
            }
        }
        // A cancelled indexed handshake drops its socket when the task is polled.
        // The idle watch then has to run before that broker sees the close.
        crate::net::settle_closed_socket().await;
    }

    /// Handshake every bootstrap together and keep the first full success.
    ///
    /// Handshakes that finish with the first one are returned as learned
    /// versions. A later dial to one of those brokers skips ApiVersions.
    async fn open_bootstrap(
        cfg: &AdminConfig,
        stats: &Arc<crate::metrics::AdminTracker>,
        deadline: Instant,
    ) -> Result<(
        BrokerConn,
        crate::protocol::api::ApiVersionsResponse,
        Vec<(String, Vec<ApiVersion>)>,
    )> {
        if cfg.bootstrap.len() <= 1 {
            let addr = cfg
                .bootstrap
                .first()
                .ok_or_else(|| Error::protocol("all bootstrap servers failed"))?;
            let (conn, resp) = Self::open_one_bootstrap(cfg, addr, stats, deadline).await?;
            return Ok((conn, resp, Vec::new()));
        }
        let mut inflight = tokio::task::JoinSet::new();
        for addr in &cfg.bootstrap {
            let cfg = cfg.clone();
            let addr = addr.clone();
            let stats = Arc::clone(stats);
            let _ = inflight.spawn(async move {
                Admin::open_one_bootstrap(&cfg, &addr, &stats, deadline).await
            });
        }
        let mut last = Error::protocol("all bootstrap servers failed");
        let mut finished = Vec::new();
        while !inflight.is_empty() {
            let Some(joined) = inflight.join_next().await else {
                break;
            };
            match joined {
                Ok(Ok(opened)) => {
                    finished.push(opened);
                    let gather = deadline
                        .saturating_duration_since(Instant::now())
                        .min(Duration::from_millis(5));
                    let gather_done = tokio::time::sleep(gather);
                    tokio::pin!(gather_done);
                    loop {
                        tokio::select! {
                            biased;
                            joined = inflight.join_next(), if !inflight.is_empty() => {
                                match joined {
                                    Some(Ok(Ok(opened))) => finished.push(opened),
                                    Some(Ok(Err(error))) => last = error,
                                    _ => {}
                                }
                            }
                            () = &mut gather_done => break,
                        }
                    }
                    break;
                }
                Ok(Err(error)) => last = error,
                Err(error) => last = Error::protocol(format!("bootstrap handshake: {error}")),
            }
        }
        Self::finish_aborted_handshakes(inflight).await;
        let mut rest = finished.into_iter();
        let Some((conn, resp)) = rest.next() else {
            return Err(last);
        };
        let mut learned = Vec::new();
        for (mut spare, versions) in rest {
            if !versions.api_keys.is_empty() {
                learned.push((spare.addr().to_string(), versions.api_keys));
            }
            Self::retire_admin_socket(&mut spare).await;
        }
        Ok((conn, resp, learned))
    }

    async fn new_until(cfg: AdminConfig, deadline: Instant) -> Result<Self> {
        if cfg.bootstrap.len() > 16 || cfg.client_id.len() > i16::MAX as usize {
            return Err(Error::protocol(
                "bootstrap/client ID exceeds discovery limit",
            ));
        }
        let mut cfg = cfg;
        cfg.bootstrap = crate::net::parse_and_validate_addresses(&cfg.bootstrap)?;
        let stats = Arc::new(crate::metrics::AdminTracker::default());
        let (conn, resp, siblings) = Self::open_bootstrap(&cfg, &stats, deadline).await?;
        let mut versions = HashMap::new();
        for api in resp.api_keys {
            let _prev = versions.insert(api.api_key, api);
        }
        let create_version = versions
            .get(&CREATE_TOPICS)
            .and_then(|v| pick_version(v.min_version, v.max_version, 0, 7))
            .ok_or_else(|| {
                Error::Unsupported("broker does not support CreateTopics v0-7".into())
            })?;
        let delete_version = versions
            .get(&DELETE_TOPICS)
            .and_then(|v| pick_version(v.min_version, v.max_version, 0, 6))
            .ok_or_else(|| {
                Error::Unsupported("broker does not support DeleteTopics v0-6".into())
            })?;
        let describe_version = versions
            .get(&DESCRIBE_CONFIGS)
            .and_then(|v| pick_version(v.min_version, v.max_version, 0, 4));
        let partitions_version = versions
            .get(&CREATE_PARTITIONS)
            .and_then(|v| pick_version(v.min_version, v.max_version, 0, 3));
        let alter_version = versions
            .get(&INCREMENTAL_ALTER_CONFIGS)
            .and_then(|v| pick_version(v.min_version, v.max_version, 0, 1));
        let legacy_alter_version = versions
            .get(&ALTER_CONFIGS)
            .and_then(|v| pick_version(v.min_version, v.max_version, 0, 2));
        let delete_records_version = versions
            .get(&DELETE_RECORDS)
            .and_then(|v| pick_version(v.min_version, v.max_version, 0, 2));
        let describe_producers_version = versions
            .get(&DESCRIBE_PRODUCERS)
            .and_then(|v| pick_version(v.min_version, v.max_version, 0, 0));
        let describe_cluster_version = versions
            .get(&DESCRIBE_CLUSTER)
            .and_then(|v| pick_version(v.min_version, v.max_version, 0, 2));
        let create_acls_version = versions
            .get(&CREATE_ACLS)
            .and_then(|v| pick_version(v.min_version, v.max_version, 0, 3));
        let describe_acls_version = versions
            .get(&DESCRIBE_ACLS)
            .and_then(|v| pick_version(v.min_version, v.max_version, 0, 3));
        let delete_acls_version = versions
            .get(&DELETE_ACLS)
            .and_then(|v| pick_version(v.min_version, v.max_version, 0, 3));
        let metadata_version = versions
            .get(&METADATA)
            .and_then(|v| pick_version(v.min_version, v.max_version, 0, 13))
            .ok_or_else(|| Error::Unsupported("broker does not support Metadata".into()))?;
        let find_coord_version = versions
            .get(&FIND_COORDINATOR)
            .and_then(|v| pick_version(v.min_version, v.max_version, 0, 6));
        let offset_delete_version = versions
            .get(&OFFSET_DELETE)
            .and_then(|v| pick_version(v.min_version, v.max_version, 0, 0));
        let list_reassign_version = versions
            .get(&LIST_PARTITION_REASSIGNMENTS)
            .and_then(|v| pick_version(v.min_version, v.max_version, 0, 0));
        let update_features_version = versions
            .get(&UPDATE_FEATURES)
            .and_then(|v| pick_version(v.min_version, v.max_version, 0, 2));
        let alter_user_scram_version = versions
            .get(&ALTER_USER_SCRAM_CREDENTIALS)
            .and_then(|v| pick_version(v.min_version, v.max_version, 0, 0));
        let describe_user_scram_version = versions
            .get(&DESCRIBE_USER_SCRAM_CREDENTIALS)
            .and_then(|v| pick_version(v.min_version, v.max_version, 0, 0));
        let unregister_broker_version = versions
            .get(&UNREGISTER_BROKER)
            .and_then(|v| pick_version(v.min_version, v.max_version, 0, 0));
        let describe_client_quotas_version = versions
            .get(&DESCRIBE_CLIENT_QUOTAS)
            .and_then(|v| pick_version(v.min_version, v.max_version, 0, 1));
        let alter_client_quotas_version = versions
            .get(&ALTER_CLIENT_QUOTAS)
            .and_then(|v| pick_version(v.min_version, v.max_version, 0, 1));
        let allocate_producer_ids_version = versions
            .get(&ALLOCATE_PRODUCER_IDS)
            .and_then(|v| pick_version(v.min_version, v.max_version, 0, 0));
        let describe_transactions_version = versions
            .get(&DESCRIBE_TRANSACTIONS)
            .and_then(|v| pick_version(v.min_version, v.max_version, 0, 0));
        let consumer_group_describe_version = versions
            .get(&CONSUMER_GROUP_DESCRIBE)
            .and_then(|v| pick_version(v.min_version, v.max_version, 0, 1));
        let describe_groups_version = versions
            .get(&DESCRIBE_GROUPS)
            .and_then(|v| pick_version(v.min_version, v.max_version, 0, 6));
        let list_groups_version = versions
            .get(&LIST_GROUPS)
            .and_then(|v| pick_version(v.min_version, v.max_version, 0, 5));
        let delete_groups_version = versions
            .get(&DELETE_GROUPS)
            .and_then(|v| pick_version(v.min_version, v.max_version, 0, 2));
        let share_group_describe_version = versions
            .get(&SHARE_GROUP_DESCRIBE)
            .and_then(|v| pick_version(v.min_version, v.max_version, 0, 1));
        let describe_share_group_offsets_version = versions
            .get(&DESCRIBE_SHARE_GROUP_OFFSETS)
            .and_then(|v| pick_version(v.min_version, v.max_version, 0, 1));
        let alter_share_group_offsets_version = versions
            .get(&ALTER_SHARE_GROUP_OFFSETS)
            .and_then(|v| pick_version(v.min_version, v.max_version, 0, 0));
        let delete_share_group_offsets_version = versions
            .get(&DELETE_SHARE_GROUP_OFFSETS)
            .and_then(|v| pick_version(v.min_version, v.max_version, 0, 0));
        let describe_topic_partitions_version = versions
            .get(&DESCRIBE_TOPIC_PARTITIONS)
            .and_then(|v| pick_version(v.min_version, v.max_version, 0, 0));
        let list_config_resources_version = versions
            .get(&LIST_CONFIG_RESOURCES)
            .and_then(|v| pick_version(v.min_version, v.max_version, 0, 1));
        let get_telemetry_subscriptions_version = versions
            .get(&GET_TELEMETRY_SUBSCRIPTIONS)
            .and_then(|v| pick_version(v.min_version, v.max_version, 0, 0));
        let push_telemetry_version = versions
            .get(&PUSH_TELEMETRY)
            .and_then(|v| pick_version(v.min_version, v.max_version, 0, 0));
        let assign_replicas_to_dirs_version = versions
            .get(&ASSIGN_REPLICAS_TO_DIRS)
            .and_then(|v| pick_version(v.min_version, v.max_version, 0, 0));
        let alter_replica_log_dirs_version = versions
            .get(&ALTER_REPLICA_LOG_DIRS)
            .and_then(|v| pick_version(v.min_version, v.max_version, 1, 2));
        let create_delegation_token_version = versions
            .get(&CREATE_DELEGATION_TOKEN)
            .and_then(|v| pick_version(v.min_version, v.max_version, 1, 3));
        let renew_delegation_token_version = versions
            .get(&RENEW_DELEGATION_TOKEN)
            .and_then(|v| pick_version(v.min_version, v.max_version, 1, 2));
        let expire_delegation_token_version = versions
            .get(&EXPIRE_DELEGATION_TOKEN)
            .and_then(|v| pick_version(v.min_version, v.max_version, 1, 2));
        let describe_delegation_token_version = versions
            .get(&DESCRIBE_DELEGATION_TOKEN)
            .and_then(|v| pick_version(v.min_version, v.max_version, 1, 3));
        let mut peer_versions = HashMap::new();
        for (addr, keys) in siblings {
            if !keys.is_empty() && addr != conn.addr() {
                let _stored = peer_versions.insert(addr, keys);
            }
        }
        Ok(Self {
            cfg,
            conn,
            versions,
            create_version,
            delete_version,
            describe_version,
            partitions_version,
            alter_version,
            legacy_alter_version,
            delete_records_version,
            describe_producers_version,
            describe_cluster_version,
            create_acls_version,
            describe_acls_version,
            delete_acls_version,
            metadata_version,
            metadata_image: MetadataResponse::blank(),
            find_coord_version,
            offset_delete_version,
            list_reassign_version,
            update_features_version,
            alter_user_scram_version,
            describe_user_scram_version,
            unregister_broker_version,
            describe_client_quotas_version,
            alter_client_quotas_version,
            allocate_producer_ids_version,
            describe_transactions_version,
            consumer_group_describe_version,
            describe_groups_version,
            list_groups_version,
            delete_groups_version,
            share_group_describe_version,
            describe_share_group_offsets_version,
            alter_share_group_offsets_version,
            delete_share_group_offsets_version,
            describe_topic_partitions_version,
            list_config_resources_version,
            get_telemetry_subscriptions_version,
            cached_client_instance_id: None,
            push_telemetry_version,
            assign_replicas_to_dirs_version,
            alter_replica_log_dirs_version,
            create_delegation_token_version,
            renew_delegation_token_version,
            expire_delegation_token_version,
            describe_delegation_token_version,
            cluster: Cluster::default(),
            conns: HashMap::new(),
            group_offset_reader: None,
            peer_versions,
            controller_redial: None,
            reconnect_fails: HashMap::new(),
            group_coords: CoordinatorCache::default(),
            txn_coords: CoordinatorCache::default(),
            stats,
        })
    }

    /// Pick a version from the bootstrap handshake.
    pub(super) fn negotiated(&self, api_key: i16, min: i16, max: i16) -> Option<i16> {
        self.versions
            .get(&api_key)
            .and_then(|api| pick_version(api.min_version, api.max_version, min, max))
    }

    /// Install a replacement bootstrap socket and the ApiVersions it learned.
    pub(super) async fn adopt_bootstrap(&mut self, opened: AdminOffsetConn) -> Result<()> {
        let metadata_version = opened
            .metadata
            .ok_or_else(|| Error::Unsupported("broker does not support Metadata".into()))?;
        // Cancellation during retirement leaves the old socket and its ranges
        // paired. Install the replacement and its capabilities together.
        Self::retire_admin_socket(&mut self.conn).await;
        self.metadata_version = metadata_version;
        self.find_coord_version = opened.find;
        self.versions.clear();
        for api in opened.apis {
            let _prev = self.versions.insert(api.api_key, api);
        }
        self.conn = opened.inner;
        Ok(())
    }

    /// Shut the admin bootstrap socket down before another connection replaces it.
    ///
    /// Assignment drops the previous connection. The idle watch is aborted with
    /// that drop, so the broker stays in its read until the watch is scheduled.
    pub(super) async fn retire_admin_socket(conn: &mut BrokerConn) {
        conn.close();
        conn.release_if_closed().await;
    }

    pub(super) fn sockets_mut(&mut self) -> impl Iterator<Item = &mut BrokerConn> {
        self.group_offset_reader
            .iter_mut()
            .chain(self.conns.values_mut().map(|peer| &mut peer.inner))
            .chain(std::iter::once(&mut self.conn))
    }

    /// Wait [`AdminConfig::retry_backoff`] (exponential) or [`Error::Timeout`].
    pub(super) async fn wait_retry(&mut self, attempt: &mut u32, deadline: Instant) -> Result<()> {
        if Instant::now() >= deadline {
            return Err(Error::Timeout);
        }
        // A retry that already retired the bootstrap socket must drop that
        // TCP connection before the backoff, not only flip the closed flag.
        self.conn.release_if_closed().await;
        let retired: Vec<i32> = self
            .conns
            .iter()
            .filter(|(_, conn)| conn.is_closed())
            .map(|(node, _)| *node)
            .collect();
        for node in retired {
            if let Some(mut conn) = self.conns.remove(&node) {
                conn.release_if_closed().await;
            }
        }
        let delay = crate::config::retry_backoff_delay(
            self.cfg.retry_backoff,
            self.cfg.retry_backoff_max,
            *attempt,
        );
        if !delay.is_zero() && Instant::now() < deadline {
            let rest = delay.min(deadline.saturating_duration_since(Instant::now()));
            let sleep = tokio::time::sleep(rest);
            tokio::pin!(sleep);
            loop {
                tokio::select! {
                    biased;
                    () = &mut sleep => break,
                    // A queued response must not complete this arm. Polling
                    // it again would spin and never yield, so a later close
                    // could not shut the socket down.
                    _ = self.conn.peer_left(), if !self.conn.is_closed() => {}
                }
            }
        }
        *attempt = attempt.saturating_add(1);
        if Instant::now() >= deadline {
            return Err(Error::Timeout);
        }
        Ok(())
    }

    pub(super) async fn ensure_bootstrap(&mut self, deadline: Instant) -> Result<()> {
        if !self.conn.is_closed() && !self.conn.idle_expired(self.cfg.connections_max_idle) {
            return Ok(());
        }
        let addr = self.conn.addr().to_string();
        let replacement = if self.conn.is_closed() {
            // A replacement connection may reach a restarted or upgraded
            // broker. Its API ranges must come from its own handshake.
            dial_admin_socket(&addr, &self.cfg, &self.stats, deadline).await?
        } else if self.versions.is_empty() {
            self.open_node_conn_until(&addr, deadline).await?
        } else {
            self.open_known_peer_until(&addr, deadline).await?
        };
        self.adopt_bootstrap(replacement).await
    }

    /// Reconnect the bootstrap socket if it has been idle, then round-trip.
    pub(super) async fn roundtrip_bootstrap(
        &mut self,
        api_key: i16,
        api_version: i16,
        encode_body: impl FnOnce(&mut BytesMut) -> Result<()>,
        timeout: Duration,
    ) -> Result<Bytes> {
        let deadline = Instant::now().checked_add(timeout).ok_or(Error::Timeout)?;
        self.ensure_bootstrap(deadline).await?;
        self.conn
            .roundtrip(
                api_key,
                api_version,
                encode_body,
                startup_remaining(deadline)?,
            )
            .await
    }

    /// The broker address is the bootstrap socket already negotiated.
    pub(super) fn targets_bootstrap(&self, node: i32) -> bool {
        self.cluster
            .brokers
            .get(&node)
            .is_some_and(|addr| addr == self.conn.addr())
    }

    /// Send on the bootstrap socket when `node` is that broker.
    ///
    /// A one-broker cluster would otherwise open a second connection and
    /// repeat ApiVersions before the controller RPC.
    pub(super) async fn roundtrip_known_node(
        &mut self,
        node: i32,
        deadline: Instant,
        api_key: i16,
        version: i16,
        encode: impl FnOnce(&mut bytes::BytesMut) -> Result<()>,
        timeout: Duration,
    ) -> Result<bytes::Bytes> {
        if self.targets_bootstrap(node) {
            self.ensure_bootstrap(deadline).await?;
            let remaining = timeout.min(startup_remaining(deadline)?);
            return self
                .conn
                .roundtrip(api_key, version, encode, remaining)
                .await;
        }
        self.connect_node_until(node, deadline).await?;
        let remaining = timeout.min(startup_remaining(deadline)?);
        let conn = self
            .conns
            .get_mut(&node)
            .ok_or_else(|| Error::protocol("missing broker connection"))?;
        conn.roundtrip(api_key, version, encode, remaining).await
    }

    /// An admin that already holds `conn`, for tests of socket closes.
    #[cfg(test)]
    pub(super) fn test_holding(conn: BrokerConn) -> Self {
        Self {
            cfg: AdminConfig::default(),
            conn,
            versions: HashMap::new(),
            create_version: 0,
            delete_version: 0,
            describe_version: None,
            partitions_version: None,
            alter_version: None,
            legacy_alter_version: None,
            delete_records_version: None,
            describe_producers_version: None,
            describe_cluster_version: None,
            create_acls_version: None,
            describe_acls_version: None,
            delete_acls_version: None,
            metadata_version: 0,
            metadata_image: MetadataResponse::blank(),
            find_coord_version: None,
            offset_delete_version: None,
            list_reassign_version: None,
            update_features_version: None,
            alter_user_scram_version: None,
            describe_user_scram_version: None,
            unregister_broker_version: None,
            describe_client_quotas_version: None,
            alter_client_quotas_version: None,
            allocate_producer_ids_version: None,
            describe_transactions_version: None,
            consumer_group_describe_version: None,
            describe_groups_version: None,
            list_groups_version: None,
            delete_groups_version: None,
            share_group_describe_version: None,
            describe_share_group_offsets_version: None,
            alter_share_group_offsets_version: None,
            delete_share_group_offsets_version: None,
            describe_topic_partitions_version: None,
            list_config_resources_version: None,
            get_telemetry_subscriptions_version: None,
            cached_client_instance_id: None,
            push_telemetry_version: None,
            assign_replicas_to_dirs_version: None,
            alter_replica_log_dirs_version: None,
            create_delegation_token_version: None,
            renew_delegation_token_version: None,
            expire_delegation_token_version: None,
            describe_delegation_token_version: None,
            cluster: Cluster::default(),
            conns: HashMap::new(),
            group_offset_reader: None,
            peer_versions: HashMap::new(),
            controller_redial: None,
            reconnect_fails: HashMap::new(),
            group_coords: CoordinatorCache::default(),
            txn_coords: CoordinatorCache::default(),
            stats: Arc::new(crate::metrics::AdminTracker::default()),
        }
    }

    /// Drop a dedicated broker socket that a retry will not reuse.
    ///
    /// Removing it from the map drops the connection. The idle watch is aborted
    /// with that drop, so the broker stays in its read until the watch is scheduled.
    pub(super) async fn discard_node_conn(&mut self, node: i32) {
        if let Some(mut conn) = self.conns.remove(&node) {
            let _ = self.peer_versions.remove(conn.addr());
            conn.inner.close();
            conn.inner.release_if_closed().await;
        }
    }

    pub(super) async fn drop_node_conn(&mut self, node: i32) {
        if self.targets_bootstrap(node) {
            self.conn.close();
            self.conn.release_if_closed().await;
        }
        self.discard_node_conn(node).await;
    }

    /// Open the dedicated socket, or the bootstrap socket when `node` is that broker.
    pub(super) async fn prepare_node_until(&mut self, node: i32, deadline: Instant) -> Result<()> {
        if self.targets_bootstrap(node) {
            self.ensure_bootstrap(deadline).await
        } else {
            self.connect_node_until(node, deadline).await
        }
    }

    /// ApiVersions for `node`: the bootstrap handshake when that broker is `node`.
    pub(super) fn negotiated_on(&self, node: i32, api_key: i16, min: i16, max: i16) -> Option<i16> {
        if self.targets_bootstrap(node) {
            self.negotiated(api_key, min, max)
        } else {
            self.conns
                .get(&node)
                .and_then(|conn| conn.negotiated(api_key, min, max))
        }
    }

    /// OffsetCommit or OffsetFetch version for `node`.
    pub(super) fn offset_version_on(&self, node: i32, api: i16, min: i16, max: i16) -> Result<i16> {
        if self.targets_bootstrap(node) {
            return self.negotiated(api, min, max).ok_or_else(|| {
                Error::Unsupported("actual coordinator cannot represent the offset request".into())
            });
        }
        self.conns
            .get(&node)
            .ok_or_else(|| Error::protocol("missing offset coordinator"))?
            .offset_version(api, min, max)
    }

    async fn connect_node_until(&mut self, node: i32, deadline: Instant) -> Result<()> {
        let connected = async {
            if self
                .conns
                .get(&node)
                .is_some_and(|c| c.idle_expired(self.cfg.connections_max_idle))
            {
                self.discard_node_conn(node).await;
            }
            if self.conns.contains_key(&node) {
                return Ok(());
            }
            let addr = self
                .cluster
                .brokers
                .get(&node)
                .cloned()
                .ok_or_else(|| Error::protocol(format!("unknown broker {node}")))?;
            loop {
                let fails = self.reconnect_fails.get(&node).copied().unwrap_or(0);
                let delay = crate::config::reconnect_backoff_delay(
                    self.cfg.reconnect_backoff,
                    self.cfg.reconnect_backoff_max,
                    fails,
                );
                if !delay.is_zero() {
                    let now = Instant::now();
                    if now >= deadline {
                        return Err(Error::Timeout);
                    }
                    tokio::time::sleep(delay.min(deadline.saturating_duration_since(now))).await;
                }
                if Instant::now() >= deadline {
                    return Err(Error::Timeout);
                }
                let opened = self.open_node_conn_until(&addr, deadline).await;
                match opened {
                    Ok(conn) => {
                        let _ = self.reconnect_fails.remove(&node);
                        let _prev = self.conns.insert(node, conn);
                        return Ok(());
                    }
                    Err(e) if e.is_retriable() => {
                        let _fails =
                            crate::config::bump_reconnect_fails(&mut self.reconnect_fails, node);
                        if Instant::now() >= deadline {
                            return Err(Error::Timeout);
                        }
                    }
                    Err(e) => {
                        let _fails =
                            crate::config::bump_reconnect_fails(&mut self.reconnect_fails, node);
                        return Err(e);
                    }
                }
            }
        }
        .await;
        if connected.is_err() {
            crate::net::settle_closed_socket().await;
        } else {
            for _ in 0..8 {
                tokio::task::yield_now().await;
            }
        }
        connected
    }

    /// Dial and authenticate inside `deadline`, skipping ApiVersions when this
    /// address was already learned.
    pub(super) async fn open_node_conn_until(
        &mut self,
        addr: &str,
        deadline: Instant,
    ) -> Result<AdminOffsetConn> {
        if addr == self.conn.addr() {
            if self.conn.is_closed() {
                return dial_admin_socket(addr, &self.cfg, &self.stats, deadline).await;
            }
            if !self.versions.is_empty() {
                return self.open_known_peer_until(addr, deadline).await;
            }
        }
        let known = self.peer_versions.get(addr).cloned().unwrap_or_default();
        let conn = dial_admin_peer(addr, &self.cfg, &self.stats, &known, deadline).await?;
        self.remember_peer(&conn);
        Ok(conn)
    }

    pub(super) fn remember_peer(&mut self, conn: &AdminOffsetConn) {
        if conn.apis.is_empty() || self.peer_versions.contains_key(conn.addr()) {
            return;
        }
        let _stored = self
            .peer_versions
            .insert(conn.addr().to_string(), conn.apis.clone());
    }

    /// Open a remembered bootstrap socket and return once SASL has stopped.
    ///
    /// The versions were already learned. A peer that accepts and then stalls
    /// in SASL must not stay open after this call returns.
    #[doc(hidden)]
    pub async fn test_open_known_sasl_peer(&mut self, addr: &str) -> Result<()> {
        use crate::protocol::api_keys::{SASL_AUTHENTICATE, SASL_HANDSHAKE};
        self.cfg.sasl_plain = Some(("user".into(), "pass".into()));
        self.cfg.connect_timeout = Duration::from_millis(200);
        let _ = self.versions.insert(
            SASL_HANDSHAKE,
            ApiVersion {
                api_key: SASL_HANDSHAKE,
                min_version: 0,
                max_version: 1,
            },
        );
        let _ = self.versions.insert(
            SASL_AUTHENTICATE,
            ApiVersion {
                api_key: SASL_AUTHENTICATE,
                min_version: 0,
                max_version: 2,
            },
        );
        let _peer = self
            .open_known_peer_until(addr, Instant::now() + Duration::from_millis(200))
            .await?;
        Ok(())
    }

    /// Open another socket to the bootstrap broker without repeating ApiVersions.
    ///
    /// The first socket already learned the broker's versions. A second
    /// handshake to that same address only repeats that round trip.
    async fn open_known_peer_until(
        &self,
        addr: &str,
        deadline: Instant,
    ) -> Result<AdminOffsetConn> {
        let keys: Vec<ApiVersion> = self.versions.values().cloned().collect();
        dial_known_admin_socket(addr, &self.cfg, &self.stats, &keys, deadline).await
    }

    pub(super) async fn ensure_broker(&mut self, node: i32, deadline: Instant) -> Result<()> {
        if !self.cluster.brokers.contains_key(&node) {
            self.refresh_broker_directory(deadline).await?;
        }
        if self.cluster.brokers.contains_key(&node) {
            Ok(())
        } else {
            Err(Error::protocol(format!("unknown broker {node}")))
        }
    }
}

#[cfg(test)]
mod tests;
