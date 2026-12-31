//! Joining a group.

use super::coordinator::connect_member_and_coordinator;
use super::topics::collect_topics;
use super::{
    reject_java_empty_group_id, reject_java_no_assignors, truncate_group_reason, ConsumerGroup,
    TopicMatch, DEFAULT_ENFORCE_REBALANCE_REASON, MAX_COORDINATOR_STARTUP_ATTEMPTS,
};
use crate::consumer::{duration_millis_i32, ConsumerConfig};
use crate::error;
use crate::error::{Error, Result};
use crate::protocol::cgheartbeat::ConsumerGroupHeartbeatRequest;
use crate::protocol::group::{
    ConsumerProtocolSubscription, OffsetCommitRequestData, OffsetFetchRequestData,
};
use std::collections::HashMap;
use std::sync::atomic::{AtomicBool, AtomicI16, AtomicI32, AtomicU64};
use std::sync::Arc;
use std::time::{Duration, Instant};
use tokio::sync::watch;

impl ConsumerGroup {
    /// Join with the Java range assignor. One topic.
    ///
    /// An empty `group_id` is Java `InvalidGroupIdException`
    /// (`The configured group.id should not be an empty string or whitespace.`).
    pub async fn join(
        cfg: ConsumerConfig,
        group_id: impl Into<String>,
        topic: impl Into<String>,
    ) -> Result<Self> {
        Self::join_topics(cfg, group_id, std::iter::once(topic)).await
    }

    /// Join with the Java range assignor. Several topics, assigned independently.
    pub async fn join_topics(
        cfg: ConsumerConfig,
        group_id: impl Into<String>,
        topics: impl IntoIterator<Item = impl Into<String>>,
    ) -> Result<Self> {
        Self::join_with_protocol(cfg, group_id, topics, "range").await
    }

    /// Join with the sticky assignor. One topic.
    pub async fn join_sticky(
        cfg: ConsumerConfig,
        group_id: impl Into<String>,
        topic: impl Into<String>,
    ) -> Result<Self> {
        Self::join_sticky_topics(cfg, group_id, std::iter::once(topic)).await
    }

    /// Join with the sticky assignor, balancing total partition counts across subscribed topics.
    pub async fn join_sticky_topics(
        cfg: ConsumerConfig,
        group_id: impl Into<String>,
        topics: impl IntoIterator<Item = impl Into<String>>,
    ) -> Result<Self> {
        Self::join_with_protocol(cfg, group_id, topics, "sticky").await
    }

    /// Join with cooperative-sticky (KIP-429). One topic.
    ///
    /// Partitions move only after the previous owner has revoked them, so two
    /// members never fetch the same partition during a rebalance.
    pub async fn join_cooperative_sticky(
        cfg: ConsumerConfig,
        group_id: impl Into<String>,
        topic: impl Into<String>,
    ) -> Result<Self> {
        Self::join_cooperative_sticky_topics(cfg, group_id, std::iter::once(topic)).await
    }

    /// Join with cooperative-sticky (KIP-429). Several topics.
    pub async fn join_cooperative_sticky_topics(
        cfg: ConsumerConfig,
        group_id: impl Into<String>,
        topics: impl IntoIterator<Item = impl Into<String>>,
    ) -> Result<Self> {
        Self::join_with_protocol(cfg, group_id, topics, "cooperative-sticky").await
    }

    async fn join_with_protocol(
        cfg: ConsumerConfig,
        group_id: impl Into<String>,
        topics: impl IntoIterator<Item = impl Into<String>>,
        protocol: &str,
    ) -> Result<Self> {
        let group_id = group_id.into();
        reject_java_empty_group_id(&group_id)?;
        let topics = collect_topics(topics)?;
        Self::join_with_protocol_list(cfg, group_id, topics, vec![protocol.to_string()], None).await
    }

    /// Join with several assignors (Java `partition.assignment.strategy`).
    ///
    /// JoinGroup sends Protocols of N in this order. The broker picks the
    /// first protocol every member supports; this client then assigns with
    /// that name. Empty `assignors` is Java `IllegalStateException`
    /// (`Must configure at least one partition assigner class name`).
    pub async fn join_with_assignors(
        cfg: ConsumerConfig,
        group_id: impl Into<String>,
        topic: impl Into<String>,
        assignors: impl IntoIterator<Item = impl Into<String>>,
    ) -> Result<Self> {
        Self::join_with_assignors_topics(cfg, group_id, std::iter::once(topic), assignors).await
    }

    /// [`Self::join_with_assignors`] for several topics.
    pub async fn join_with_assignors_topics(
        cfg: ConsumerConfig,
        group_id: impl Into<String>,
        topics: impl IntoIterator<Item = impl Into<String>>,
        assignors: impl IntoIterator<Item = impl Into<String>>,
    ) -> Result<Self> {
        let group_id = group_id.into();
        reject_java_empty_group_id(&group_id)?;
        let names: Vec<String> = assignors.into_iter().map(Into::into).collect();
        if names.is_empty() {
            return Err(reject_java_no_assignors());
        }
        Self::join_with_protocol_list(cfg, group_id, collect_topics(topics)?, names, None).await
    }

    fn join_with_protocol_list(
        cfg: ConsumerConfig,
        group_id: String,
        topics: Vec<String>,
        assignors: Vec<String>,
        topic_match: Option<TopicMatch>,
    ) -> impl std::future::Future<Output = Result<Self>> + Send {
        Box::pin(async move {
            reject_java_empty_group_id(&group_id)?;
            let mut cfg = cfg;
            cfg.bootstrap = crate::net::parse_and_validate_addresses(&cfg.bootstrap)?;
            let protocol = assignors
                .first()
                .cloned()
                .ok_or_else(reject_java_no_assignors)?;
            let started = Instant::now()
                .checked_add(cfg.request_timeout)
                .ok_or(Error::Timeout)?;
            let (mut consumer, coord) = connect_member_and_coordinator(
                &cfg,
                &group_id,
                &topics,
                topic_match.is_some(),
                started,
            )
            .await?;
            let coord = match coord {
                Ok((conn, keys)) => {
                    consumer.remember_broker_versions(conn.addr(), keys);
                    conn
                }
                Err(error) => return Err(error),
            };

            let hb_err = Arc::new(AtomicI16::new(0));
            let hb_generation = Arc::new(AtomicI32::new(0));
            let hb_assignment = Arc::new(parking_lot::Mutex::new(None));
            let hb_ack = Arc::new(parking_lot::Mutex::new(None));
            let hb_member_id = Arc::new(parking_lot::Mutex::new(String::new()));
            let hb_topics = Arc::new(parking_lot::Mutex::new(topics.clone()));
            let hb_interval_ms =
                Arc::new(AtomicI32::new(duration_millis_i32(cfg.heartbeat_interval)));
            let hb_deadline = Arc::new(parking_lot::Mutex::new(None));
            let (hb_stop, hb_rx) = watch::channel(false);
            let mut g = Self {
                consumer,
                coord,
                cfg: cfg.clone(),
                group_id,
                member_id: String::new(),
                generation_id: ConsumerProtocolSubscription::DEFAULT_GENERATION,
                topics,
                topic_match,
                last_match_refresh: Instant::now(),
                protocol,
                assignors,
                server_assignor: None,
                kip848: false,
                prev_assignment: HashMap::new(),
                hb_err,
                hb_generation,
                hb_assignment,
                hb_ack,
                hb_member_id,
                hb_topics,
                hb_interval_ms,
                hb_deadline,
                hb_stop,
                hb_task: None,
                last_auto_commit: Instant::now(),
                last_delivered_positions: None,
                last_delivered_topic_ids: HashMap::new(),
                commit_v10: OffsetCommitRequestData::default(),
                fetch_v10: OffsetFetchRequestData::default(),
                classic_commit_topics: Vec::new(),
                classic_fetch_topics: Vec::new(),
                fetch_names: HashMap::new(),
                last_poll: Arc::new(parking_lot::Mutex::new(None)),
                left_max_poll: Arc::new(AtomicBool::new(false)),
                m_rebalances: AtomicU64::new(0),
                m_commits_ok: AtomicU64::new(0),
                m_commits_failed: AtomicU64::new(0),
                rebalance_needed: false,
                rebalance_reason: None,
                pending_async_commits: parking_lot::Mutex::new(Vec::new()),
                prior_coords: HashMap::new(),
            };
            if g.topic_match.is_some() {
                g.topics = g.matching_topic_names_within(started).await?;
                g.last_match_refresh = Instant::now();
            }
            g.rejoin_within(started).await?;
            g.hb_task = Some(g.spawn_heartbeat(hb_rx));
            Ok(g)
        })
    }

    /// Join with the range assignor and a topic predicate (Java `subscribe(Pattern)`).
    ///
    /// Cluster topics for which `matches` is true become the subscription.
    /// Names starting with `__` are skipped (Java `exclude.internal.topics`).
    /// [`Self::poll`] re-lists Metadata when [`ConsumerConfig::metadata_max_age`]
    /// has elapsed (every poll when that age is zero).
    pub async fn join_matching(
        cfg: ConsumerConfig,
        group_id: impl Into<String>,
        matches: impl Fn(&str) -> bool + Send + Sync + 'static,
    ) -> Result<Self> {
        Self::join_with_protocol_list(
            cfg,
            group_id.into(),
            Vec::new(),
            vec!["range".into()],
            Some(Arc::new(matches)),
        )
        .await
    }

    /// [`Self::join_sticky`] with a topic predicate (Java `subscribe(Pattern)`).
    pub async fn join_sticky_matching(
        cfg: ConsumerConfig,
        group_id: impl Into<String>,
        matches: impl Fn(&str) -> bool + Send + Sync + 'static,
    ) -> Result<Self> {
        Self::join_with_protocol_list(
            cfg,
            group_id.into(),
            Vec::new(),
            vec!["sticky".into()],
            Some(Arc::new(matches)),
        )
        .await
    }

    /// [`Self::join_cooperative_sticky`] with a topic predicate
    /// (Java `subscribe(Pattern)`).
    pub async fn join_cooperative_sticky_matching(
        cfg: ConsumerConfig,
        group_id: impl Into<String>,
        matches: impl Fn(&str) -> bool + Send + Sync + 'static,
    ) -> Result<Self> {
        Self::join_with_protocol_list(
            cfg,
            group_id.into(),
            Vec::new(),
            vec!["cooperative-sticky".into()],
            Some(Arc::new(matches)),
        )
        .await
    }

    /// KIP-848 `group.protocol=consumer`. One topic.
    ///
    /// An empty `group_id` uses the same Java `InvalidGroupIdException` as
    /// [`Self::join`].
    pub async fn join_consumer(
        cfg: ConsumerConfig,
        group_id: impl Into<String>,
        topic: impl Into<String>,
    ) -> Result<Self> {
        Self::join_consumer_topics(cfg, group_id, std::iter::once(topic)).await
    }

    /// KIP-848 `group.protocol=consumer`. Several topics.
    ///
    /// The coordinator selects its default assignor. To request a particular
    /// server-side assignor, use [`Self::join_consumer_with_assignor`].
    pub async fn join_consumer_topics(
        cfg: ConsumerConfig,
        group_id: impl Into<String>,
        topics: impl IntoIterator<Item = impl Into<String>>,
    ) -> Result<Self> {
        let group_id = group_id.into();
        reject_java_empty_group_id(&group_id)?;
        let topics = collect_topics(topics)?;
        Box::pin(Self::join_consumer_list(cfg, group_id, topics, None, None)).await
    }

    /// Join a KIP-848 consumer group with Kafka's `group.remote.assignor`.
    ///
    /// Pass one or more topic names and a server-side assignor name such as
    /// `"range"` or `"uniform"`. The coordinator validates the name against
    /// `group.consumer.assignors` and may return [`error::UNSUPPORTED_ASSIGNOR`].
    /// This preference persists across rejoins and subscription changes.
    /// [`Self::join_consumer_topics`] leaves the choice to the coordinator.
    ///
    /// ```no_run
    /// # use partitionline::{ConsumerConfig, ConsumerGroup, Error};
    /// # async fn run() -> Result<(), Error> {
    /// let cfg = ConsumerConfig::bootstrap(["localhost:9092"]);
    /// let group = ConsumerGroup::join_consumer_with_assignor(
    ///     cfg, "workers", ["orders", "payments"], "range",
    /// ).await?;
    /// group.leave().await?;
    /// # Ok(())
    /// # }
    /// ```
    pub async fn join_consumer_with_assignor(
        cfg: ConsumerConfig,
        group_id: impl Into<String>,
        topics: impl IntoIterator<Item = impl Into<String>>,
        server_assignor: impl Into<String>,
    ) -> Result<Self> {
        let group_id = group_id.into();
        reject_java_empty_group_id(&group_id)?;
        let topics = collect_topics(topics)?;
        Box::pin(Self::join_consumer_list(
            cfg,
            group_id,
            topics,
            None,
            Some(server_assignor.into()),
        ))
        .await
    }

    /// [`Self::join_consumer`] with a topic predicate (Java `subscribe(Pattern)`).
    pub async fn join_consumer_matching(
        cfg: ConsumerConfig,
        group_id: impl Into<String>,
        matches: impl Fn(&str) -> bool + Send + Sync + 'static,
    ) -> Result<Self> {
        Box::pin(Self::join_consumer_list(
            cfg,
            group_id.into(),
            Vec::new(),
            Some(Arc::new(matches)),
            None,
        ))
        .await
    }

    async fn join_consumer_list(
        cfg: ConsumerConfig,
        group_id: String,
        topics: Vec<String>,
        topic_match: Option<TopicMatch>,
        server_assignor: Option<String>,
    ) -> Result<Self> {
        reject_java_empty_group_id(&group_id)?;
        let mut cfg = cfg;
        cfg.bootstrap = crate::net::parse_and_validate_addresses(&cfg.bootstrap)?;
        let started = Instant::now()
            .checked_add(cfg.request_timeout)
            .ok_or(Error::Timeout)?;
        let (mut consumer, coord) = connect_member_and_coordinator(
            &cfg,
            &group_id,
            &topics,
            topic_match.is_some(),
            started,
        )
        .await?;
        let coord = match coord {
            Ok((conn, keys)) => {
                consumer.remember_broker_versions(conn.addr(), keys);
                conn
            }
            Err(error) => return Err(error),
        };
        let hb_err = Arc::new(AtomicI16::new(0));
        let hb_generation = Arc::new(AtomicI32::new(
            ConsumerGroupHeartbeatRequest::JOIN_GROUP_MEMBER_EPOCH,
        ));
        let hb_assignment = Arc::new(parking_lot::Mutex::new(None));
        let hb_ack = Arc::new(parking_lot::Mutex::new(None));
        let hb_member_id = Arc::new(parking_lot::Mutex::new(String::new()));
        let hb_topics = Arc::new(parking_lot::Mutex::new(topics.clone()));
        let hb_interval_ms = Arc::new(AtomicI32::new(0));
        let hb_deadline = Arc::new(parking_lot::Mutex::new(None));
        let (hb_stop, hb_rx) = watch::channel(false);
        let mut g = Self {
            consumer,
            coord,
            cfg: cfg.clone(),
            group_id,
            member_id: String::new(),
            generation_id: ConsumerGroupHeartbeatRequest::JOIN_GROUP_MEMBER_EPOCH,
            topics,
            topic_match,
            last_match_refresh: Instant::now(),
            protocol: "consumer".into(),
            assignors: Vec::new(),
            server_assignor,
            kip848: true,
            prev_assignment: HashMap::new(),
            hb_err,
            hb_generation,
            hb_assignment,
            hb_ack,
            hb_member_id,
            hb_topics,
            hb_interval_ms,
            hb_deadline,
            hb_stop,
            hb_task: None,
            last_auto_commit: Instant::now(),
            last_delivered_positions: None,
            last_delivered_topic_ids: HashMap::new(),
            commit_v10: OffsetCommitRequestData::default(),
            fetch_v10: OffsetFetchRequestData::default(),
            classic_commit_topics: Vec::new(),
            classic_fetch_topics: Vec::new(),
            fetch_names: HashMap::new(),
            last_poll: Arc::new(parking_lot::Mutex::new(None)),
            left_max_poll: Arc::new(AtomicBool::new(false)),
            m_rebalances: AtomicU64::new(0),
            m_commits_ok: AtomicU64::new(0),
            m_commits_failed: AtomicU64::new(0),
            rebalance_needed: false,
            rebalance_reason: None,
            pending_async_commits: parking_lot::Mutex::new(Vec::new()),
            prior_coords: HashMap::new(),
        };
        if g.topic_match.is_some() {
            g.topics = g.matching_topic_names_within(started).await?;
            g.last_match_refresh = Instant::now();
        }
        // A cold __consumer_offsets can outlast the coordinator RPC's one
        // immediate rediscovery. Retry only before membership is established,
        // keeping the original deadline, generated member ID and static identity.
        let mut attempt = 0;
        loop {
            match g.heartbeat_join_within(started).await {
                Err(err)
                    if g.generation_id
                        == ConsumerGroupHeartbeatRequest::JOIN_GROUP_MEMBER_EPOCH
                        && err.broker_code().is_some_and(error::coordinator_retriable)
                        && attempt + 1 < MAX_COORDINATOR_STARTUP_ATTEMPTS =>
                {
                    crate::config::sleep_retry_backoff(
                        cfg.retry_backoff.max(Duration::from_millis(1)),
                        cfg.retry_backoff_max.max(Duration::from_millis(1)),
                        attempt,
                        started,
                    )
                    .await;
                    attempt += 1;
                }
                result => {
                    result?;
                    break;
                }
            }
        }
        g.hb_task = Some(g.spawn_heartbeat_consumer(hb_rx));
        Ok(g)
    }

    /// Test hook: the background heartbeat task, if one has been started.
    #[doc(hidden)]
    pub fn test_heartbeat_task(&self) -> Option<Arc<tokio::task::JoinHandle<()>>> {
        self.hb_task.as_ref().map(Arc::clone)
    }

    /// Ask the coordinator to rebalance on the next [`Self::poll`] (Java `enforceRebalance`).
    ///
    /// Classic groups rejoin and send JoinGroup v8+ Reason
    /// [`DEFAULT_ENFORCE_REBALANCE_REASON`]. KIP-848 members send a join
    /// heartbeat (no Reason field). For a custom reason, use
    /// [`Self::enforce_rebalance_with`].
    pub fn enforce_rebalance(&mut self) {
        self.enforce_rebalance_with(DEFAULT_ENFORCE_REBALANCE_REASON);
    }

    /// [`Self::enforce_rebalance`] with a JoinGroup v8+ Reason (Java
    /// `enforceRebalance(String)`).
    ///
    /// Empty reason uses [`DEFAULT_ENFORCE_REBALANCE_REASON`]. The string is
    /// truncated to 255 characters (KIP-800).
    pub fn enforce_rebalance_with(&mut self, reason: impl Into<String>) {
        self.rebalance_needed = true;
        let reason = reason.into();
        self.rebalance_reason = Some(if reason.is_empty() {
            DEFAULT_ENFORCE_REBALANCE_REASON.to_string()
        } else {
            truncate_group_reason(&reason)
        });
    }
}
