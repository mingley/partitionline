//! Joining the group.

use super::heartbeat::publish_member_id;
use super::versions::spoken_share_group_heartbeat;
use super::{reject_java_share_group_id, ShareAcquireMode, ShareGroup};
use crate::consumer::ConsumerConfig;
use crate::error::{Error, Result};
use crate::group::{collect_topics, coord_roundtrip_with_bootstrap, TopicMatch};
use crate::protocol::api_keys::SHARE_GROUP_HEARTBEAT;
use crate::protocol::group::COORDINATOR_GROUP;
use crate::protocol::share::{
    decode_share_group_heartbeat_response, encode_share_group_heartbeat_request,
    ShareGroupHeartbeatRequest,
};
use crate::{error, Uuid};
use parking_lot::Mutex;
use std::collections::{HashMap, HashSet};
use std::sync::atomic::{AtomicI16, AtomicI32, Ordering};
use std::sync::Arc;
use std::time::{Duration, Instant};
use tokio::sync::{watch, Notify};

impl ShareGroup {
    /// Join a share group. One topic.
    ///
    /// An empty `group_id` is Java `InvalidGroupIdException`
    /// (`You must provide a valid group.id in the consumer configuration.`).
    pub async fn join(
        cfg: ConsumerConfig,
        group_id: impl Into<String>,
        topic: impl Into<String>,
    ) -> Result<Self> {
        Self::join_topics(cfg, group_id, std::iter::once(topic)).await
    }

    /// Join a share group. Several topics.
    pub async fn join_topics(
        cfg: ConsumerConfig,
        group_id: impl Into<String>,
        topics: impl IntoIterator<Item = impl Into<String>>,
    ) -> Result<Self> {
        let group_id = group_id.into();
        reject_java_share_group_id(&group_id)?;
        let topics = collect_topics(topics)?;
        Self::join_list(cfg, group_id, topics, None).await
    }

    /// Join a share group with a topic predicate (Java `subscribe(Pattern)`).
    ///
    /// Cluster topics for which `matches` is true become the subscription.
    /// Names starting with `__` are skipped. [`Self::poll`] re-lists Metadata
    /// when [`ConsumerConfig::metadata_max_age`] has elapsed (every poll when
    /// that age is zero).
    pub async fn join_matching(
        cfg: ConsumerConfig,
        group_id: impl Into<String>,
        matches: impl Fn(&str) -> bool + Send + Sync + 'static,
    ) -> Result<Self> {
        Self::join_list(cfg, group_id.into(), Vec::new(), Some(Arc::new(matches))).await
    }

    async fn join_list(
        cfg: ConsumerConfig,
        group_id: String,
        topics: Vec<String>,
        topic_match: Option<TopicMatch>,
    ) -> Result<Self> {
        reject_java_share_group_id(&group_id)?;
        if cfg.max_poll_records == Some(0) {
            return Err(Error::protocol(
                "max_poll_records must be positive for share groups",
            ));
        }
        let mut cfg = cfg;
        cfg.bootstrap = crate::net::parse_and_validate_addresses(&cfg.bootstrap)?;
        let discovery_deadline = Instant::now() + cfg.request_timeout;
        let (consumer, first_coordinator) = crate::group::connect_member_and_coordinator(
            &cfg,
            &group_id,
            &topics,
            topic_match.is_some(),
            discovery_deadline,
        )
        .await?;
        // Membership uses the group coordinator (Java ShareConsumer / DescribeShareGroups).
        // CoordinatorType.SHARE is only for share-partition state keys
        // (`groupId:topicId:partition`), not the group id alone (KIP-932).
        let discovery_backoff = cfg
            .retry_backoff
            .min(cfg.retry_backoff_max)
            .max(Duration::from_millis(1));
        let (coord, coord_keys) = match first_coordinator {
            Ok(coord) => coord,
            Err(error)
                if error
                    .broker_code()
                    .is_some_and(error::coordinator_retriable) =>
            {
                loop {
                    if Instant::now() >= discovery_deadline {
                        return Err(Error::Timeout);
                    }
                    let result = crate::group::discover_coord_with_versions(
                        &cfg,
                        &group_id,
                        COORDINATOR_GROUP,
                        discovery_deadline,
                    )
                    .await
                    .map(|(conn, versions)| (conn, versions.api_keys));
                    match result {
                        Ok(coord) => break coord,
                        Err(error)
                            if error
                                .broker_code()
                                .is_some_and(error::coordinator_retriable) =>
                        {
                            let remaining =
                                discovery_deadline.saturating_duration_since(Instant::now());
                            if remaining.is_zero() {
                                return Err(Error::Timeout);
                            }
                            tokio::time::sleep(discovery_backoff.min(remaining)).await;
                        }
                        Err(error) => return Err(error),
                    }
                }
            }
            Err(error) => return Err(error),
        };

        // Kafka 4.1 ShareGroupHeartbeat requires a client-generated member id
        // for the process lifetime. ShareFetch parses it as a base64url Uuid.
        let member_id = Uuid::random_uuid().to_string();
        let fetch_group_id = Arc::<str>::from(group_id.as_str());
        let fetch_member_id = Arc::<str>::from(member_id.as_str());
        let hb_err = Arc::new(AtomicI16::new(0));
        let hb_epoch = Arc::new(AtomicI32::new(
            ShareGroupHeartbeatRequest::JOIN_GROUP_MEMBER_EPOCH,
        ));
        let hb_member_id = Arc::new(Mutex::new(member_id.clone()));
        let hb_topics = Arc::new(Mutex::new(crate::group::clone_names(&topics)));
        let hb_assignment = Arc::new(Mutex::new(None));
        let hb_interval_ms = Arc::new(AtomicI32::new(0));
        let hb_deadline = Arc::new(Mutex::new(None));
        let hb_wake = Arc::new(Notify::new());
        let (hb_stop, hb_rx) = watch::channel(false);
        let coord_addr = coord.addr().to_string();
        let mut g = Self {
            consumer,
            coord,
            cfg: cfg.clone(),
            group_id,
            member_id,
            member_epoch: ShareGroupHeartbeatRequest::JOIN_GROUP_MEMBER_EPOCH,
            topics,
            topic_match,
            last_match_refresh: Instant::now(),
            assigned: Vec::new(),
            leader_topic: None,
            leader_ids: Vec::new(),
            metadata_names: Vec::new(),
            stale_metadata_names: Vec::new(),
            leader_plan: HashMap::new(),
            leader_nodes: Vec::new(),
            spare_fetch_topics: Vec::new(),
            spare_fetch_ids: Vec::new(),
            ack_offsets: Vec::new(),
            ack_topic: None,
            spare_ack_types: Vec::new(),
            ack_partitions: Vec::new(),
            spare_ack_batches: Vec::new(),
            ack_pairs: Vec::new(),
            fetch_cursors: HashMap::new(),
            spare_incoming: Vec::new(),
            spare_prepared: Vec::new(),
            spare_ready: Vec::new(),
            spare_fetched: Vec::new(),
            topic_ids: HashMap::new(),
            share_epochs: HashMap::new(),
            share_conns: HashMap::new(),
            share_addresses: HashMap::new(),
            share_api_keys: HashMap::new(),
            leader_patches: Vec::new(),
            leader_patch_slots: HashMap::new(),
            share_redial_nodes: Vec::new(),
            share_redial_seen: HashSet::new(),
            prior_coords: HashMap::new(),
            coord_addr,
            coord_keys,
            acquisitions: HashMap::new(),
            pending_delivery: Vec::new(),
            acquire_mode: ShareAcquireMode::BatchOptimized,
            acquisition_lock_timeout_ms: None,
            hb_err,
            hb_epoch,
            hb_member_id,
            hb_topics,
            hb_assignment,
            hb_interval_ms,
            hb_deadline,
            hb_wake,
            hb_stop,
            hb_task: None,
            fetch_rounds: 0,
            records_fetched: 0,
            bytes_fetched: 0,
            fetch_errors: 0,
            records_acknowledged: 0,
            fetch_latency: crate::metrics::LatencyTracker::new(),
            topic_metrics: HashMap::new(),
            fetch_group_id,
            fetch_member_id,
            inflight_share_fetches: None,
            inflight_share_nodes: HashMap::new(),
            inflight_share_tasks: Vec::new(),
        };
        if g.topic_match.is_some() {
            g.topics = g.matching_topic_names_within(discovery_deadline).await?;
            g.last_match_refresh = Instant::now();
            g.publish_hb_topics().await;
        }

        g.heartbeat_join_within(discovery_deadline).await?;

        g.hb_task = Some(g.spawn_heartbeat(hb_rx));
        Ok(g)
    }

    /// Test hook: the background heartbeat task, if one has been started.
    #[doc(hidden)]
    pub fn test_heartbeat_task(&self) -> Option<Arc<tokio::task::JoinHandle<()>>> {
        self.hb_task.as_ref().map(Arc::clone)
    }

    pub(super) fn note_share_member_id(&mut self, id: &str) {
        publish_member_id(&mut self.member_id, &mut self.hb_member_id.lock(), id);
    }

    pub(super) fn adopt_share_member_id(&mut self) {
        let id = self.hb_member_id.lock();
        if !id.is_empty() {
            crate::group::copy_member_id(&mut self.member_id, &id);
        }
    }

    pub(super) async fn publish_hb_topics(&self) {
        let topics = crate::group::clone_names(&self.topics);
        *self.hb_topics.lock() = topics;
    }

    pub(super) async fn heartbeat_join(&mut self) -> Result<()> {
        let deadline = Instant::now()
            .checked_add(self.cfg.request_timeout)
            .ok_or(Error::Timeout)?;
        self.heartbeat_join_within(deadline).await
    }

    pub(super) async fn heartbeat_join_within(&mut self, deadline: Instant) -> Result<()> {
        let _supported = spoken_share_group_heartbeat(self.coord.share_group_heartbeat_version)?;

        let mut first = true;
        let mut req = ShareGroupHeartbeatRequest {
            group_id: self.group_id.clone(),
            member_id: self.member_id.clone(),
            member_epoch: ShareGroupHeartbeatRequest::JOIN_GROUP_MEMBER_EPOCH,
            rack_id: self.cfg.rack.clone(),
            // Re-send subscription until assignment arrives so the
            // coordinator can resolve topic ids (KIP-932).
            subscribed_topic_names: Some(crate::group::clone_names(&self.topics)),
        };
        loop {
            let timeout = deadline.saturating_duration_since(Instant::now());
            if timeout.is_zero() {
                return if first { Err(Error::Timeout) } else { Ok(()) };
            }
            crate::group::copy_member_id(&mut req.member_id, &self.member_id);
            req.member_epoch = if first {
                ShareGroupHeartbeatRequest::JOIN_GROUP_MEMBER_EPOCH
            } else {
                self.member_epoch
            };
            crate::group::reuse_topic_names_from(&mut req.subscribed_topic_names, &self.topics);
            // The heartbeat carries topic names. A stale image loads on the
            // member socket while the coordinator answers.
            let consumer = &self.consumer;
            let stale = first
                && !crate::consumer::topics_metadata_fresh(
                    self.topics.iter().map(String::as_str),
                    |topic| consumer.topic_metadata_fresh(topic),
                );
            let (version, body, metadata_refresh) = if stale {
                let bootstrap_keys = self.consumer.copy_api_keys();
                let address_keys = self.consumer.copy_learned_broker_keys();
                let coord = &mut self.coord;
                let consumer = &mut self.consumer;
                let topics = &self.topics;
                let cfg = &self.cfg;
                let group_id = self.group_id.as_str();
                let prior = &mut self.prior_coords;
                let prepared =
                    crate::group::negotiated_coord_version(coord, SHARE_GROUP_HEARTBEAT).ok();
                let mut encoded = bytes::BytesMut::new();
                if let Some(version) = prepared {
                    encode_share_group_heartbeat_request(&mut encoded, version, &req)?;
                }
                let refresh = Self::refresh_topic_names_within(consumer, topics, deadline);
                let rpc = coord_roundtrip_with_bootstrap(
                    coord,
                    cfg,
                    group_id,
                    COORDINATOR_GROUP,
                    SHARE_GROUP_HEARTBEAT,
                    |version, buf| {
                        if prepared == Some(version) {
                            buf.extend_from_slice(&encoded);
                            Ok(())
                        } else {
                            encode_share_group_heartbeat_request(buf, version, &req)
                        }
                    },
                    &bootstrap_keys,
                    &address_keys,
                    prior,
                    timeout,
                );
                let (refresh, rpc) = tokio::join!(refresh, rpc);
                let (version, body) = match rpc {
                    Ok(pair) => pair,
                    Err(Error::Timeout) if !first => return Ok(()),
                    Err(error) => return Err(error),
                };
                (version, body, Some(refresh))
            } else {
                let bootstrap_keys = self.consumer.copy_api_keys();
                let address_keys = self.consumer.copy_learned_broker_keys();
                let prepared =
                    crate::group::negotiated_coord_version(&self.coord, SHARE_GROUP_HEARTBEAT).ok();
                let mut encoded = bytes::BytesMut::new();
                if let Some(version) = prepared {
                    encode_share_group_heartbeat_request(&mut encoded, version, &req)?;
                }
                let (version, body) = match coord_roundtrip_with_bootstrap(
                    &mut self.coord,
                    &self.cfg,
                    &self.group_id,
                    COORDINATOR_GROUP,
                    SHARE_GROUP_HEARTBEAT,
                    |version, buf| {
                        if prepared == Some(version) {
                            buf.extend_from_slice(&encoded);
                            Ok(())
                        } else {
                            encode_share_group_heartbeat_request(buf, version, &req)
                        }
                    },
                    &bootstrap_keys,
                    &address_keys,
                    &mut self.prior_coords,
                    timeout,
                )
                .await
                {
                    Ok(pair) => pair,
                    Err(Error::Timeout) if !first => return Ok(()),
                    Err(error) => return Err(error),
                };
                (version, body, None)
            };

            let resp = decode_share_group_heartbeat_response(&mut body.clone(), version)?;

            if resp.error_code != 0 {
                return Err(Error::broker(resp.error_code, "ShareGroupHeartbeat"));
            }
            if resp.heartbeat_interval_ms <= 0 {
                return Err(Error::protocol(format!(
                    "invalid ShareGroupHeartbeat heartbeat_interval_ms: {}",
                    resp.heartbeat_interval_ms
                )));
            }
            self.hb_interval_ms
                .store(resp.heartbeat_interval_ms, Ordering::SeqCst);
            let interval =
                Duration::from_millis(u64::try_from(resp.heartbeat_interval_ms).unwrap_or(0));
            let hb_deadline = Instant::now() + interval;
            *self.hb_deadline.lock() = Some(hb_deadline);
            self.hb_wake.notify_one();
            if let Some(id) = resp.member_id {
                self.note_share_member_id(&id);
            }
            if resp.member_epoch > 0 {
                self.member_epoch = resp.member_epoch;
            }
            if let Some(Err(error)) = metadata_refresh {
                self.hb_epoch.store(self.member_epoch, Ordering::SeqCst);
                self.hb_err.store(0, Ordering::SeqCst);
                if matches!(error, Error::Timeout) && !first {
                    return Ok(());
                }
                return Err(error);
            }
            self.apply_share_assignment(resp.assignment.as_deref());
            self.hb_epoch.store(self.member_epoch, Ordering::SeqCst);
            self.hb_err.store(0, Ordering::SeqCst);
            if !self.assigned.is_empty() || self.topics.is_empty() {
                return Ok(());
            }
            // Join succeeded; poll waits for assignment (Java ShareConsumer).
            let nap =
                Duration::from_millis(50).min(deadline.saturating_duration_since(Instant::now()));
            if nap.is_zero() {
                return Ok(());
            }
            first = false;
            tokio::time::sleep(nap).await;
            if deadline.saturating_duration_since(Instant::now()).is_zero() {
                return Ok(());
            }
        }
    }
}
