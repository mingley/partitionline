//! Rejoining and taking over an assignment.

use super::assignment_index::{
    index_revoked, nested_i32, nested_i64, remember_current_partitions, remember_i32, remember_i64,
    remember_partition_leaders, remember_wanted_partitions, revoked_contains,
};
use super::assignors::{
    assign_cooperative_sticky_subscribed, assign_range_subscribed, assign_sticky_subscribed,
    resolve_sticky_owned_partitions, StickyOwnedClaim,
};
use super::commit::{
    apply_reset_offsets, flatten_reset_starts, position_is_committable, revoked_commits,
};
use super::committed::{check_fetched_offsets, expand_topic_partitions, index_fetched_offsets};
use super::coordinator::{
    coord_roundtrip_with_bootstrap, group_decode_context, negotiated_coord_version,
};
use super::kip848::{assignment_topic_ids_changed, clone_topic_ids};
use super::offset_topics::refill_offset_fetch_topics;
use super::topics::{clone_names, extend_unique_topics, remember_existing_topics};
use super::{ConsumerGroup, MAX_COORDINATOR_STARTUP_ATTEMPTS};
use crate::config::{AutoOffsetReset, IsolationLevel};
use crate::consumer::{duration_millis_i32, LeaderDialFlight, OffsetAndMetadata, TopicPartition};
use crate::error;
use crate::error::{Error, Result};
use crate::group::offsets;
use crate::protocol::api_keys::{JOIN_GROUP, SYNC_GROUP};
use crate::protocol::group::{
    decode_assignment, decode_join_group_response, decode_offset_fetch_response,
    decode_sync_group_response, encode_join_group_protocols_request, encode_sync_group_request,
    encode_tp_assignment, ConsumerProtocol, ConsumerProtocolSubscription, JoinGroupProtocol,
    JoinGroupProtocolsRequest, JoinGroupRequest, JoinGroupResponse, SyncGroupRequest,
    COORDINATOR_GROUP,
};
use bytes::BytesMut;
use std::collections::{HashMap, HashSet};
use std::sync::atomic::Ordering;
use std::time::{Duration, Instant};

impl ConsumerGroup {
    #[cfg_attr(feature = "tracing", tracing::instrument(skip(self), fields(protocol = %self.protocol)))]
    pub(super) async fn rejoin(&mut self) -> Result<()> {
        let deadline = Instant::now()
            .checked_add(self.cfg.request_timeout)
            .ok_or(Error::Timeout)?;
        self.rejoin_within(deadline).await
    }

    pub(super) async fn rejoin_within(&mut self, deadline: Instant) -> Result<()> {
        let rejoining = !self.member_id.is_empty();
        for _ in 0..8 {
            let revoked = self.rejoin_once(deadline).await?;
            if self.protocol != "cooperative-sticky" || revoked.is_empty() {
                if rejoining {
                    let _ = self.m_rebalances.fetch_add(1, Ordering::Relaxed);
                }
                return Ok(());
            }
        }
        Err(Error::protocol("cooperative-sticky did not settle"))
    }

    async fn join_subscription(&mut self) -> Result<Vec<u8>> {
        let owned = self.consumer.assignment_pairs();
        ConsumerProtocol::serialize_subscription(&ConsumerProtocolSubscription {
            topics: clone_names(&self.topics),
            owned_partitions: owned,
            generation_id: self.generation_id,
            rack_id: self.cfg.rack.clone(),
        })
    }

    fn rejoin_once(
        &mut self,
        deadline: Instant,
    ) -> impl std::future::Future<Output = Result<Vec<(String, i32)>>> + Send + '_ {
        Box::pin(async move {
            // Each assignor advertises the same subscription, including on a member-ID retry.
            let subscription = self.join_subscription().await?;
            let names = if self.assignors.is_empty() {
                std::slice::from_ref(&self.protocol)
            } else {
                self.assignors.as_slice()
            };
            let protocols: Vec<_> = names
                .iter()
                .map(|name| JoinGroupProtocol::new(name, &subscription))
                .collect();
            let reason = self.rebalance_reason.take();
            let session_timeout_ms = self.cfg.session_timeout_ms;
            let rebalance_timeout_ms = if self.cfg.max_poll_interval.is_zero() {
                i32::MAX
            } else {
                duration_millis_i32(self.cfg.max_poll_interval)
            };
            // Metadata for this member's topics overlaps the first JoinGroup.
            // Other members' topics are still loaded after the response.
            let mut metadata_prefetch: Option<Result<()>> = None;
            let mut startup_attempt = 0;
            let (error, generation, protocol, leader, assigned_id, skip_assignment, members, ..) = loop {
                let timeout = deadline.saturating_duration_since(Instant::now());
                if timeout.is_zero() {
                    return Err(Error::Timeout);
                }
                let consumer = &self.consumer;
                let prefetch = metadata_prefetch.is_none()
                    && !crate::consumer::topics_metadata_fresh(
                        self.topics.iter().map(String::as_str),
                        |topic| consumer.topic_metadata_fresh(topic),
                    );
                let (version, body) = if prefetch {
                    let bootstrap_keys = self.consumer.copy_api_keys();
                    let address_keys = self.consumer.copy_learned_broker_keys();
                    let group_id = self.group_id.as_str();
                    let member_id = self.member_id.as_str();
                    let instance = self.cfg.group_instance_id.as_deref();
                    let reason = reason.as_deref();
                    let coord = &mut self.coord;
                    let cfg = &self.cfg;
                    let consumer = &mut self.consumer;
                    let topics = &self.topics;
                    let prior = &mut self.prior_coords;
                    let refresh = consumer.refresh_metadata_timeout(Some(topics), timeout);
                    let rpc = coord_roundtrip_with_bootstrap(
                        coord,
                        cfg,
                        group_id,
                        COORDINATOR_GROUP,
                        JOIN_GROUP,
                        |version, buf| {
                            encode_join_group_protocols_request(
                                buf,
                                version,
                                &JoinGroupProtocolsRequest {
                                    group_id,
                                    session_timeout_ms,
                                    rebalance_timeout_ms,
                                    member_id,
                                    group_instance_id: instance,
                                    protocol_type: ConsumerProtocol::PROTOCOL_TYPE,
                                    protocols: &protocols,
                                    reason,
                                },
                            )
                        },
                        &bootstrap_keys,
                        &address_keys,
                        prior,
                        timeout,
                    );
                    let (refresh, rpc) = tokio::join!(refresh, rpc);
                    metadata_prefetch = Some(refresh);
                    rpc?
                } else {
                    let bootstrap_keys = self.consumer.copy_api_keys();
                    let address_keys = self.consumer.copy_learned_broker_keys();
                    coord_roundtrip_with_bootstrap(
                        &mut self.coord,
                        &self.cfg,
                        &self.group_id,
                        COORDINATOR_GROUP,
                        JOIN_GROUP,
                        |version, buf| {
                            encode_join_group_protocols_request(
                                buf,
                                version,
                                &JoinGroupProtocolsRequest {
                                    group_id: &self.group_id,
                                    session_timeout_ms,
                                    rebalance_timeout_ms,
                                    member_id: &self.member_id,
                                    group_instance_id: self.cfg.group_instance_id.as_deref(),
                                    protocol_type: ConsumerProtocol::PROTOCOL_TYPE,
                                    protocols: &protocols,
                                    reason: reason.as_deref(),
                                },
                            )
                        },
                        &bootstrap_keys,
                        &address_keys,
                        &mut self.prior_coords,
                        timeout,
                    )
                    .await?
                };
                let decoded = decode_join_group_response(&mut body.clone(), version)
                    .map_err(|e| group_decode_context(e, "JoinGroup", version, body.len()))?;
                if decoded.0 == error::MEMBER_ID_REQUIRED
                    && self.member_id == JoinGroupRequest::UNKNOWN_MEMBER_ID
                    && !decoded.4.is_empty()
                {
                    self.member_id = decoded.4;
                    continue;
                }
                // A cold __consumer_offsets can outlast the RPC's immediate
                // rediscovery. MEMBER_ID_REQUIRED may already have assigned an
                // ID, so use the generation to distinguish an initial join.
                if self.generation_id == ConsumerProtocolSubscription::DEFAULT_GENERATION
                    && error::coordinator_retriable(decoded.0)
                    && startup_attempt + 1 < MAX_COORDINATOR_STARTUP_ATTEMPTS
                {
                    crate::config::sleep_retry_backoff(
                        self.cfg.retry_backoff.max(Duration::from_millis(1)),
                        self.cfg.retry_backoff_max.max(Duration::from_millis(1)),
                        startup_attempt,
                        deadline,
                    )
                    .await;
                    startup_attempt += 1;
                    continue;
                }
                break decoded;
            };
            drop(protocols);
            drop(subscription);
            if error != 0 {
                return Err(Error::broker(error, "JoinGroup"));
            }
            if let Some(Err(error)) = metadata_prefetch {
                return Err(error);
            }
            self.member_id = assigned_id;
            self.generation_id = generation;
            if !protocol.is_empty() {
                self.protocol = protocol;
            }

            let mut member_subs: Vec<(String, Vec<String>)> = Vec::with_capacity(members.len());
            let mut owned_claims: Vec<StickyOwnedClaim> = Vec::with_capacity(members.len());
            let mut topic_set = clone_names(&self.topics);
            let mut seen_topics = HashSet::new();
            remember_existing_topics(&mut seen_topics, &topic_set);
            for m in &members {
                let sub = match ConsumerProtocol::deserialize_subscription(&m.metadata) {
                    Ok(s) if !s.topics.is_empty() => s,
                    Ok(s) => ConsumerProtocolSubscription {
                        topics: clone_names(&self.topics),
                        owned_partitions: s.owned_partitions,
                        generation_id: s.generation_id,
                        rack_id: s.rack_id,
                    },
                    Err(_) => ConsumerProtocolSubscription::new(clone_names(&self.topics)),
                };
                extend_unique_topics(&mut topic_set, &mut seen_topics, &sub.topics);
                member_subs.push((m.member_id.clone(), sub.topics));
                owned_claims.push((m.member_id.clone(), sub.owned_partitions, sub.generation_id));
            }
            let owned_prev = resolve_sticky_owned_partitions(&owned_claims);
            let timeout = deadline.saturating_duration_since(Instant::now());
            if timeout.is_zero() {
                return Err(Error::Timeout);
            }
            // A rejoin of topics already in the metadata image does not ask again.
            // Any missing or stale name refreshes the whole set: a subset response
            // would replace the image `partition_ids` reads.
            let mut by_topic = Vec::with_capacity(topic_set.len());
            let consumer = &self.consumer;
            let mut loaded = crate::consumer::topics_metadata_fresh(
                topic_set.iter().map(String::as_str),
                |topic| consumer.topic_metadata_fresh(topic),
            );
            if loaded {
                match self.consumer.partition_ids_all(&topic_set) {
                    Ok(lists) => {
                        for (topic, ids) in topic_set.iter().zip(lists) {
                            by_topic.push((topic.clone(), ids));
                        }
                    }
                    Err(_) => loaded = false,
                }
            }
            if !loaded {
                self.consumer
                    .refresh_metadata_timeout(Some(&topic_set), timeout)
                    .await?;
                by_topic.clear();
                let lists = self.consumer.partition_ids_all(&topic_set)?;
                for (topic, ids) in topic_set.iter().zip(lists) {
                    by_topic.push((topic.clone(), ids));
                }
            }
            let assigning =
                JoinGroupResponse::is_leader(&self.member_id, &leader) && !skip_assignment;
            let assignments = if assigning {
                let map = match self.protocol.as_str() {
                    "cooperative-sticky" => {
                        assign_cooperative_sticky_subscribed(&member_subs, &by_topic, &owned_prev)
                    }
                    "sticky" => assign_sticky_subscribed(&member_subs, &by_topic, &owned_prev),
                    _ => assign_range_subscribed(&member_subs, &by_topic),
                };
                self.prev_assignment = map.clone();
                let mut assignments = Vec::with_capacity(map.len());
                for (id, tps) in map {
                    assignments.push((id, encode_tp_assignment(&tps)?));
                }
                assignments
            } else {
                Vec::new()
            };
            // The assigning leader already chose its partitions. Dial those
            // brokers while SyncGroup runs so offset fetch and the next poll
            // do not pay the handshake after the coordinator answers.
            let mut leaders = Vec::new();
            let mut seen_leaders = HashSet::new();
            if assigning {
                if let Some(parts) = self.prev_assignment.get(&self.member_id) {
                    remember_partition_leaders(
                        self.consumer.cluster(),
                        parts,
                        &mut leaders,
                        &mut seen_leaders,
                    );
                }
            }
            let timeout = deadline.saturating_duration_since(Instant::now());
            if timeout.is_zero() {
                return Err(Error::Timeout);
            }
            let bootstrap_keys = self.consumer.copy_api_keys();
            let address_keys = self.consumer.copy_learned_broker_keys();
            let mut flight = if leaders.is_empty() {
                None
            } else {
                Some(self.consumer.start_leader_dials(&leaders, deadline).await)
            };
            let prepared_version = negotiated_coord_version(&self.coord, SYNC_GROUP).ok();
            let sync_request = SyncGroupRequest {
                group_id: &self.group_id,
                generation_id: self.generation_id,
                member_id: &self.member_id,
                group_instance_id: self.cfg.group_instance_id.as_deref(),
                protocol_type: ConsumerProtocol::PROTOCOL_TYPE,
                protocol_name: &self.protocol,
                assignments: &assignments,
            };
            let mut payload = BytesMut::new();
            if let Some(version) = prepared_version {
                encode_sync_group_request(&mut payload, version, &sync_request)?;
            }
            let sync_fut = coord_roundtrip_with_bootstrap(
                &mut self.coord,
                &self.cfg,
                &self.group_id,
                COORDINATOR_GROUP,
                SYNC_GROUP,
                |version, buf| {
                    if prepared_version == Some(version) {
                        buf.extend_from_slice(&payload);
                        Ok(())
                    } else {
                        encode_sync_group_request(buf, version, &sync_request)
                    }
                },
                &bootstrap_keys,
                &address_keys,
                &mut self.prior_coords,
                timeout,
            );
            let synced = if let Some(flight_ref) = flight.as_mut() {
                tokio::pin!(sync_fut);
                let mut dials_done = false;
                loop {
                    tokio::select! {
                        biased;
                        synced = &mut sync_fut => break synced,
                        () = &mut *flight_ref, if !dials_done => {
                            dials_done = true;
                        }
                    }
                }
            } else {
                sync_fut.await
            };
            let (version, body) = match synced {
                Ok(pair) => pair,
                Err(error) => {
                    if let Some(flight) = flight {
                        self.keep_leader_flight(flight, deadline).await;
                    }
                    return Err(error);
                }
            };
            let (err, assignment, ..) = match decode_sync_group_response(&mut body.clone(), version)
            {
                Ok(decoded) => decoded,
                Err(error) => {
                    if let Some(flight) = flight {
                        self.keep_leader_flight(flight, deadline).await;
                    }
                    return Err(group_decode_context(
                        error,
                        "SyncGroup",
                        version,
                        body.len(),
                    ));
                }
            };
            if err != 0 {
                if let Some(flight) = flight {
                    self.keep_leader_flight(flight, deadline).await;
                }
                return Err(Error::broker(err, "SyncGroup"));
            }
            let assigned = match decode_assignment(&assignment) {
                Ok(assigned) => assigned,
                Err(error) => {
                    if let Some(flight) = flight {
                        self.keep_leader_flight(flight, deadline).await;
                    }
                    return Err(group_decode_context(
                        error,
                        "ConsumerProtocol assignment",
                        version,
                        assignment.len(),
                    ));
                }
            };
            if flight.as_ref().is_some_and(LeaderDialFlight::is_ready) {
                if let Some(done) = flight.take() {
                    done.store(&mut self.consumer);
                }
            }
            let wanted = expand_topic_partitions(assigned);
            let revoked = self
                .assign_committed(&wanted, deadline, false, flight)
                .await?;
            self.hb_generation
                .store(self.generation_id, Ordering::SeqCst);
            self.hb_err.store(0, Ordering::SeqCst);
            Ok(revoked)
        })
    }

    async fn keep_leader_flight(&mut self, flight: LeaderDialFlight, deadline: Instant) {
        flight.finish(&mut self.consumer, deadline).await;
    }

    pub(super) fn assign_committed<'a>(
        &'a mut self,
        wanted: &'a [(String, i32)],
        deadline: Instant,
        overlap_metadata: bool,
        mut pre_flight: Option<LeaderDialFlight>,
    ) -> impl std::future::Future<Output = Result<Vec<(String, i32)>>> + Send + 'a {
        Box::pin(async move {
            let identities = clone_topic_ids(self.consumer.topic_name_ids());
            let all_current = self.consumer.assigned_offsets().to_vec();
            let mut current: HashMap<String, HashMap<i32, i64>> = HashMap::new();
            for (topic, partition, offset) in &all_current {
                if self.consumer.assigned_topic_id(topic.as_ref(), *partition)
                    == identities
                        .get(topic.as_ref())
                        .copied()
                        .filter(|id| *id != [0; 16])
                {
                    remember_i64(&mut current, topic.as_ref(), *partition, *offset);
                }
            }
            let mut prev: HashMap<String, HashSet<i32>> = HashMap::new();
            remember_current_partitions(&mut prev, &all_current);
            let mut next: HashMap<String, HashSet<i32>> = HashMap::new();
            remember_wanted_partitions(&mut next, wanted);
            let mut revoked = Vec::new();
            for (topic, parts) in &prev {
                for partition in parts {
                    let still_wanted = next.get(topic).is_some_and(|kept| kept.contains(partition));
                    let same_identity = nested_i64(&current, topic, *partition).is_some();
                    if !still_wanted || !same_identity {
                        revoked.push((topic.clone(), *partition));
                    }
                }
            }
            // KL03-14: with auto-commit on, commit the revoked partitions'
            // delivered positions before the new assignment drops their pending
            // records, so the next owner resumes after delivered work instead of
            // replaying it. Retained partitions keep their positions and pending
            // records untouched; the poll-interval commit covers them. A commit
            // failure propagates: the rebalance reports the error rather than
            // silently handing over uncommitted work.
            if !revoked.is_empty() && self.cfg.enable_auto_commit {
                // Membership uses the names `revoked` already owns. A
                // `(String, i32)` set would copy each name again on insert and
                // once more for every position that asks.
                let revoked_parts = index_revoked(&revoked);
                let positions = self.consumer.positions();
                let to_commit = revoked_commits(
                    positions,
                    |topic, partition| self.auto_commit_epoch(topic, partition),
                    |tp, offset| {
                        position_is_committable(offset)
                            && revoked_contains(&revoked_parts, &tp.topic, tp.partition)
                    },
                );
                if !to_commit.is_empty() {
                    let timeout = deadline.saturating_duration_since(Instant::now());
                    if timeout.is_zero() {
                        if let Some(flight) = pre_flight {
                            self.keep_leader_flight(flight, deadline).await;
                        }
                        return Err(Error::Timeout);
                    }
                    if let Err(error) = self.commit_metadata_offsets(to_commit, timeout).await {
                        if let Some(flight) = pre_flight {
                            self.keep_leader_flight(flight, deadline).await;
                        }
                        return Err(error);
                    }
                }
            }
            let mut kept_epochs: HashMap<String, HashMap<i32, i32>> = HashMap::new();
            for (topic, partition) in wanted {
                if nested_i64(&current, topic, *partition).is_some() {
                    remember_i32(
                        &mut kept_epochs,
                        topic,
                        *partition,
                        self.consumer.last_fetched_epoch(topic, *partition),
                    );
                }
            }
            let mut added = Vec::new();
            for (topic, partition) in wanted {
                if nested_i64(&current, topic, *partition).is_none() {
                    added.push((topic.clone(), *partition));
                }
            }
            let reset = self.cfg.auto_offset_reset;
            let mut warm_leaders = false;
            let fetched = if added.is_empty() {
                if let Some(mut flight) = pre_flight.take() {
                    if overlap_metadata {
                        let timeout = deadline.saturating_duration_since(Instant::now());
                        if timeout.is_zero() {
                            self.keep_leader_flight(flight, deadline).await;
                            return Err(Error::Timeout);
                        }
                        let (refreshed, ()) = tokio::join!(
                            self.consumer
                                .refresh_metadata_timeout(Some(&self.topics), timeout),
                            &mut flight,
                        );
                        flight.store(&mut self.consumer);
                        refreshed?;
                    } else {
                        (&mut flight).await;
                        flight.store(&mut self.consumer);
                    }
                } else if overlap_metadata {
                    let timeout = deadline.saturating_duration_since(Instant::now());
                    if timeout.is_zero() {
                        return Err(Error::Timeout);
                    }
                    self.consumer
                        .refresh_metadata_timeout(Some(&self.topics), timeout)
                        .await?;
                }
                Vec::new()
            } else {
                let mut topics = std::mem::take(&mut self.classic_fetch_topics);
                refill_offset_fetch_topics(&mut topics, &added);
                let timeout = deadline.saturating_duration_since(Instant::now());
                if timeout.is_zero() {
                    self.classic_fetch_topics = topics;
                    if let Some(flight) = pre_flight.take() {
                        self.keep_leader_flight(flight, deadline).await;
                    }
                    return Err(Error::Timeout);
                }
                let overlap_dials = self.coord.offset_fetch_version != 10
                    && !matches!(reset, AutoOffsetReset::None);
                if !overlap_dials {
                    if let Some(mut flight) = pre_flight.take() {
                        (&mut flight).await;
                        flight.store(&mut self.consumer);
                    }
                    if overlap_metadata {
                        self.consumer
                            .refresh_metadata_timeout(Some(&self.topics), timeout)
                            .await?;
                    }
                    let timeout = deadline.saturating_duration_since(Instant::now());
                    if timeout.is_zero() {
                        self.classic_fetch_topics = topics;
                        return Err(Error::Timeout);
                    }
                    let fetched = self.offset_fetch(&topics, timeout).await;
                    self.classic_fetch_topics = topics;
                    fetched?
                } else if overlap_metadata {
                    let mut dials = if let Some(flight) = pre_flight.take() {
                        flight
                    } else {
                        let mut leaders = Vec::new();
                        let mut seen_leaders = HashSet::new();
                        remember_partition_leaders(
                            self.consumer.cluster(),
                            &added,
                            &mut leaders,
                            &mut seen_leaders,
                        );
                        self.consumer.start_leader_dials(&leaders, deadline).await
                    };
                    let require_stable = self.cfg.isolation_level == IsolationLevel::ReadCommitted;
                    let member_epoch = if self.kip848 { self.generation_id } else { -1 };
                    let member_id = if self.kip848 {
                        Some(self.member_id.clone())
                    } else {
                        None
                    };
                    let group_id = self.group_id.clone();
                    let bootstrap_keys = self.consumer.copy_api_keys();
                    let address_keys = self.consumer.copy_learned_broker_keys();
                    let timeout = deadline.saturating_duration_since(Instant::now());
                    if timeout.is_zero() {
                        self.classic_fetch_topics = topics;
                        self.keep_leader_flight(dials, deadline).await;
                        return Err(Error::Timeout);
                    }
                    let fetched = {
                        let refresh_fut = self
                            .consumer
                            .refresh_metadata_timeout(Some(&self.topics), timeout);
                        let request = offsets::LegacyOffsetRequest::Fetch {
                            group_id: &group_id,
                            member_id: member_id.as_deref(),
                            member_epoch,
                            require_stable,
                            topics: Some(&topics),
                        };
                        let fetch_fut = offsets::coord_offsets_typed(
                            &mut self.coord,
                            &self.cfg,
                            &group_id,
                            COORDINATOR_GROUP,
                            &request,
                            &bootstrap_keys,
                            &address_keys,
                            &mut self.prior_coords,
                            timeout,
                        );
                        let (fetched_rpc, metadata_refresh) = {
                            tokio::pin!(refresh_fut);
                            tokio::pin!(fetch_fut);
                            let mut metadata_refresh = None;
                            let fetched_rpc = loop {
                                tokio::select! {
                                    biased;
                                    result = &mut fetch_fut => break result,
                                    result = &mut refresh_fut, if metadata_refresh.is_none() => {
                                        metadata_refresh = Some(result);
                                    }
                                    _ = &mut dials, if !warm_leaders => {
                                        warm_leaders = true;
                                    }
                                }
                            };
                            if metadata_refresh.is_none() {
                                metadata_refresh = Some((&mut refresh_fut).await);
                            }
                            (fetched_rpc, metadata_refresh)
                        };
                        let (version, body) = match fetched_rpc {
                            Ok(pair) => pair,
                            Err(error) => {
                                self.classic_fetch_topics = topics;
                                self.keep_leader_flight(dials, deadline).await;
                                return Err(error);
                            }
                        };
                        let fetched = match decode_offset_fetch_response(&mut body.clone(), version)
                        {
                            Ok(fetched) => fetched,
                            Err(error) => {
                                self.classic_fetch_topics = topics;
                                self.keep_leader_flight(dials, deadline).await;
                                return Err(group_decode_context(
                                    error,
                                    "OffsetFetch",
                                    version,
                                    body.len(),
                                ));
                            }
                        };
                        if let Some(Err(error)) = metadata_refresh {
                            self.classic_fetch_topics = topics;
                            self.keep_leader_flight(dials, deadline).await;
                            return Err(error);
                        }
                        let committed = index_fetched_offsets(&fetched);
                        let mut needs_reset = false;
                        for (topic, partition) in &added {
                            let offset = committed
                                .get(&(topic.as_str(), *partition))
                                .copied()
                                .map(|part| part.offset)
                                .unwrap_or(OffsetAndMetadata::INVALID_OFFSET);
                            if offset < 0 {
                                needs_reset = true;
                                break;
                            }
                        }
                        if needs_reset && !warm_leaders {
                            (&mut dials).await;
                        }
                        self.keep_leader_flight(dials, deadline).await;
                        fetched
                    };
                    self.classic_fetch_topics = topics;
                    fetched
                } else {
                    let mut dials = if let Some(flight) = pre_flight.take() {
                        flight
                    } else {
                        let mut leaders = Vec::new();
                        let mut seen_leaders = HashSet::new();
                        remember_partition_leaders(
                            self.consumer.cluster(),
                            &added,
                            &mut leaders,
                            &mut seen_leaders,
                        );
                        self.consumer.start_leader_dials(&leaders, deadline).await
                    };
                    let require_stable = self.cfg.isolation_level == IsolationLevel::ReadCommitted;
                    let member_epoch = if self.kip848 { self.generation_id } else { -1 };
                    let member_id = if self.kip848 {
                        Some(self.member_id.clone())
                    } else {
                        None
                    };
                    let group_id = self.group_id.clone();
                    let bootstrap_keys = self.consumer.copy_api_keys();
                    let address_keys = self.consumer.copy_learned_broker_keys();
                    let timeout = deadline.saturating_duration_since(Instant::now());
                    if timeout.is_zero() {
                        self.classic_fetch_topics = topics;
                        self.keep_leader_flight(dials, deadline).await;
                        return Err(Error::Timeout);
                    }
                    let fetched = {
                        let request = offsets::LegacyOffsetRequest::Fetch {
                            group_id: &group_id,
                            member_id: member_id.as_deref(),
                            member_epoch,
                            require_stable,
                            topics: Some(&topics),
                        };
                        let fetch_fut = offsets::coord_offsets_typed(
                            &mut self.coord,
                            &self.cfg,
                            &group_id,
                            COORDINATOR_GROUP,
                            &request,
                            &bootstrap_keys,
                            &address_keys,
                            &mut self.prior_coords,
                            timeout,
                        );
                        let fetched_rpc = {
                            tokio::pin!(fetch_fut);
                            tokio::select! {
                                biased;
                                result = &mut fetch_fut => result,
                                () = &mut dials, if !warm_leaders => {
                                    warm_leaders = true;
                                    (&mut fetch_fut).await
                                }
                            }
                        };
                        let (version, body) = match fetched_rpc {
                            Ok(pair) => pair,
                            Err(error) => {
                                self.classic_fetch_topics = topics;
                                self.keep_leader_flight(dials, deadline).await;
                                return Err(error);
                            }
                        };
                        let fetched = match decode_offset_fetch_response(&mut body.clone(), version)
                        {
                            Ok(fetched) => fetched,
                            Err(error) => {
                                self.classic_fetch_topics = topics;
                                self.keep_leader_flight(dials, deadline).await;
                                return Err(group_decode_context(
                                    error,
                                    "OffsetFetch",
                                    version,
                                    body.len(),
                                ));
                            }
                        };
                        let committed = index_fetched_offsets(&fetched);
                        let mut needs_reset = false;
                        for (topic, partition) in &added {
                            let offset = committed
                                .get(&(topic.as_str(), *partition))
                                .copied()
                                .map(|part| part.offset)
                                .unwrap_or(OffsetAndMetadata::INVALID_OFFSET);
                            if offset < 0 {
                                needs_reset = true;
                                break;
                            }
                        }
                        if needs_reset && !warm_leaders {
                            (&mut dials).await;
                        }
                        self.keep_leader_flight(dials, deadline).await;
                        fetched
                    };
                    self.classic_fetch_topics = topics;
                    fetched
                }
            };
            check_fetched_offsets(&fetched)?;
            let committed = index_fetched_offsets(&fetched);
            let mut starts: Vec<Option<(String, i32, i64)>> = Vec::with_capacity(wanted.len());
            let mut reset_slots = Vec::new();
            for (topic, part) in wanted {
                if let Some(offset) = nested_i64(&current, topic, *part) {
                    starts.push(Some((topic.clone(), *part, offset)));
                } else {
                    let offset = committed
                        .get(&(topic.as_str(), *part))
                        .copied()
                        .map(|part| part.offset)
                        .unwrap_or(OffsetAndMetadata::INVALID_OFFSET);
                    if offset >= 0 {
                        starts.push(Some((topic.clone(), *part, offset)));
                    } else if matches!(reset, AutoOffsetReset::None) {
                        return Err(Error::protocol(format!(
                            "no committed offset for {topic}-{part}"
                        )));
                    } else {
                        reset_slots.push(starts.len());
                        starts.push(None);
                    }
                }
            }
            if !reset_slots.is_empty() {
                let timeout = deadline.saturating_duration_since(Instant::now());
                if timeout.is_zero() {
                    return Err(Error::Timeout);
                }
                let mut partitions = Vec::with_capacity(reset_slots.len());
                for index in &reset_slots {
                    let Some((topic, part)) = wanted.get(*index) else {
                        return Err(Error::protocol("ListOffsets returned no reset offset"));
                    };
                    partitions.push(TopicPartition::new(topic.as_str(), *part));
                }
                let listed = match reset {
                    AutoOffsetReset::Earliest => {
                        self.consumer
                            .beginning_offsets_timeout(partitions, timeout)
                            .await?
                    }
                    AutoOffsetReset::Latest => {
                        self.consumer
                            .end_offsets_timeout(partitions, timeout)
                            .await?
                    }
                    AutoOffsetReset::None => {
                        return Err(Error::protocol("no committed offset"));
                    }
                };
                if listed.len() != reset_slots.len() {
                    return Err(Error::protocol("ListOffsets returned no reset offset"));
                }
                apply_reset_offsets(&mut starts, &reset_slots, listed)?;
            }
            let starts = flatten_reset_starts(starts);
            let verify_uuid =
                self.coord.offset_fetch_version == 10 || self.coord.offset_commit_version == 10;
            self.consumer
                .assign_all_opts(&starts, verify_uuid, true)
                .await?;
            if assignment_topic_ids_changed(
                wanted,
                |topic, partition| self.consumer.assigned_topic_id(topic, partition),
                &identities,
            ) {
                self.consumer.clear_assignment();
                return Err(Error::protocol(
                    "topic identity changed while assigning committed offsets",
                ));
            }
            for (topic, part) in wanted {
                if let Some(epoch) = nested_i32(&kept_epochs, topic, *part) {
                    self.consumer.set_last_fetched_epoch(topic, *part, epoch);
                } else if let Some(found) = committed.get(&(topic.as_str(), *part)).copied() {
                    self.consumer
                        .set_last_fetched_epoch(topic, *part, found.leader_epoch);
                }
            }
            let mut added_tps = Vec::new();
            for (topic, parts) in &next {
                for partition in parts {
                    if nested_i64(&current, topic, *partition).is_none() {
                        added_tps.push((topic.clone(), *partition));
                    }
                }
            }
            if !revoked.is_empty() || !added_tps.is_empty() {
                let revoked_parts = TopicPartition::list_from(&revoked);
                let added_parts = TopicPartition::list_from(&added_tps);
                self.cfg.rebalance.call(&revoked_parts, &added_parts);
            }
            Ok(revoked)
        })
    }
}
