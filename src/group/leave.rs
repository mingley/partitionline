//! Leaving the group and closing.

use super::coordinator::{
    connect_known_coord, coord_roundtrip_with_bootstrap, coordinator_address_of,
    discover_coord_within, negotiated_coord_version, open_coord_with_find_version,
    open_coord_with_keys, retire_lookup_conn, KnownCoord,
};
use super::heartbeat::finish_heartbeat_task;
use super::{truncate_group_reason, ConsumerGroup, LEAVE_GROUP_REASON_CLOSED};
use crate::consumer::ConsumerConfig;
use crate::error::{Error, Result};
use crate::net::BrokerConn;
use crate::protocol::api::ApiVersion;
use crate::protocol::api_keys::{CONSUMER_GROUP_HEARTBEAT, LEAVE_GROUP};
use crate::protocol::cgheartbeat::{
    decode_consumer_group_heartbeat_response, encode_consumer_group_heartbeat_request,
    ConsumerGroupHeartbeatRequest,
};
use crate::protocol::group::{
    decode_leave_group_response_version, encode_leave_group_request_members, LeaveGroupMember,
    COORDINATOR_GROUP,
};
use std::collections::HashMap;
use std::time::{Duration, Instant};

impl ConsumerGroup {
    /// Leave the group (`LeaveGroup` or KIP-848 heartbeat leave).
    ///
    /// Classic LeaveGroup v5 sends [`LEAVE_GROUP_REASON_CLOSED`]. KIP-848
    /// sends [`ConsumerGroupHeartbeatRequest::leave_group_epoch`] (static
    /// members send [`ConsumerGroupHeartbeatRequest::LEAVE_GROUP_STATIC_MEMBER_EPOCH`]).
    ///
    /// Flushes queued `commitAsync` work, then leaves. Does **not** auto-commit
    /// positions even when [`ConsumerConfig::enable_auto_commit`] is on (KL-02:
    /// close must not commit polled-but-unprocessed records). Use poll-interval
    /// auto-commit or an explicit `commit*` before leave if you want stored offsets.
    pub async fn leave(self) -> Result<()> {
        let deadline = Instant::now() + self.cfg.request_timeout;
        Box::pin(self.leave_within(deadline)).await
    }

    async fn leave_within(mut self, deadline: Instant) -> Result<()> {
        self.hb_stop.send(true).unwrap_or(());
        let heartbeat = self.hb_task.take();
        if self.member_id.is_empty() {
            *self.hb_deadline.lock() = None;
            self.consumer.close_interceptors();
            self.consumer
                .close_fetch_sessions(deadline.saturating_duration_since(Instant::now()))
                .await;
            if let Some(heartbeat) = heartbeat {
                finish_heartbeat_task(heartbeat, deadline).await;
            }
            self.coord.close();
            self.coord.release_if_closed().await;
            self.consumer.close_open_sockets().await;
            // The member socket drops with this group. Yield so the broker
            // observes that close before leave returns.
            drop(self);
            crate::net::settle_closed_socket().await;
            return Ok(());
        }
        self.flush_async_commits(deadline).await;
        // KL-02: never auto-commit positions on leave/close.
        *self.hb_deadline.lock() = None;
        if let Some(heartbeat) = heartbeat {
            // Stop the background heartbeat task before adopting a rotated member id
            // or sending the leave request, so an in-flight heartbeat cannot arrive
            // at the coordinator after leave.
            let remaining = deadline.saturating_duration_since(Instant::now());
            let hb_deadline = Instant::now() + (remaining / 4).min(Duration::from_millis(250));
            finish_heartbeat_task(heartbeat, hb_deadline).await;
        }
        if self.kip848 {
            self.adopt_kip848_member_id();
        }
        let timeout = deadline.saturating_duration_since(Instant::now());
        let kip848 = self.kip848;
        let group_id = self.group_id.clone();
        let member_id = self.member_id.clone();
        let bootstrap_keys = self.consumer.copy_api_keys();
        let address_keys = self.consumer.copy_learned_broker_keys();
        let coord = &mut self.coord;
        let cfg = &self.cfg;
        let consumer = &mut self.consumer;
        let prior = &mut self.prior_coords;
        let (out, _) = tokio::join!(
            Self::leave_joined_member(
                coord,
                cfg,
                &group_id,
                &member_id,
                kip848,
                LEAVE_GROUP_REASON_CLOSED,
                &bootstrap_keys,
                &address_keys,
                prior,
                deadline,
            ),
            consumer.close_fetch_sessions(timeout),
        );
        self.consumer.close_interceptors();
        self.coord.close();
        self.coord.release_if_closed().await;
        self.consumer.close_open_sockets().await;
        // Member and coordinator sockets drop with this group. Yield so the
        // broker observes that close before leave returns.
        drop(self);
        crate::net::settle_closed_socket().await;
        out
    }

    /// Leave the group. Same as [`Self::leave`] (no position auto-commit on close).
    pub async fn close(self) -> Result<()> {
        self.leave().await
    }

    /// Leave the group, waiting up to `timeout` (Java `close(Duration)`).
    ///
    /// [`Self::leave`] / [`Self::close`] wait up to
    /// [`ConsumerConfig::request_timeout`] for the coordinator. A shorter
    /// `timeout` returns [`Error::Timeout`] if leave does not finish in time.
    pub async fn close_timeout(self, timeout: Duration) -> Result<()> {
        let deadline = Instant::now()
            .checked_add(timeout)
            .ok_or_else(|| Error::protocol("close deadline overflow"))?;
        Box::pin(self.leave_within(deadline)).await
    }

    #[expect(
        clippy::too_many_arguments,
        reason = "leave carries the coordinator versions learned earlier"
    )]
    pub(super) async fn leave_joined_member(
        coord: &mut BrokerConn,
        cfg: &ConsumerConfig,
        group_id: &str,
        member_id: &str,
        kip848: bool,
        reason: &str,
        bootstrap_keys: &[ApiVersion],
        address_keys: &HashMap<String, Vec<ApiVersion>>,
        prior: &mut HashMap<String, KnownCoord>,
        deadline: Instant,
    ) -> Result<()> {
        let timeout = deadline.saturating_duration_since(Instant::now());
        if timeout.is_zero() {
            return Err(Error::Timeout);
        }
        if kip848 {
            let req = ConsumerGroupHeartbeatRequest {
                group_id: group_id.to_string(),
                member_id: member_id.to_string(),
                member_epoch: ConsumerGroupHeartbeatRequest::leave_group_epoch(
                    cfg.group_instance_id.as_deref(),
                ),
                instance_id: cfg.group_instance_id.clone(),
                rack_id: cfg.rack.clone(),
                rebalance_timeout_ms: ConsumerGroupHeartbeatRequest::UNCHANGED_REBALANCE_TIMEOUT_MS,
                subscribed_topic_names: None,
                subscribed_topic_regex: None,
                server_assignor: None,
                topic_partitions: None,
            };
            let prepared = negotiated_coord_version(coord, CONSUMER_GROUP_HEARTBEAT).ok();
            let mut encoded = bytes::BytesMut::new();
            if let Some(version) = prepared {
                encode_consumer_group_heartbeat_request(&mut encoded, version, &req)?;
            }
            let (version, body) = coord_roundtrip_with_bootstrap(
                coord,
                cfg,
                group_id,
                COORDINATOR_GROUP,
                CONSUMER_GROUP_HEARTBEAT,
                |version, buf| {
                    if prepared == Some(version) {
                        buf.extend_from_slice(&encoded);
                        Ok(())
                    } else {
                        encode_consumer_group_heartbeat_request(buf, version, &req)
                    }
                },
                bootstrap_keys,
                address_keys,
                prior,
                timeout,
            )
            .await?;
            let resp = decode_consumer_group_heartbeat_response(&mut body.clone(), version)?;
            if resp.error_code != 0 {
                return Err(Error::broker(
                    resp.error_code,
                    "ConsumerGroupHeartbeat leave",
                ));
            }
            return Ok(());
        }
        let members = [LeaveGroupMember {
            member_id: member_id.to_string(),
            group_instance_id: cfg.group_instance_id.clone(),
            reason: Some(truncate_group_reason(reason)),
        }];
        let (version, body) = coord_roundtrip_with_bootstrap(
            coord,
            cfg,
            group_id,
            COORDINATOR_GROUP,
            LEAVE_GROUP,
            |version, buf| encode_leave_group_request_members(buf, version, group_id, &members),
            bootstrap_keys,
            address_keys,
            prior,
            timeout,
        )
        .await?;
        let (err, results, ..) = decode_leave_group_response_version(&mut body.clone(), version)?;
        if err != 0 {
            return Err(Error::broker(err, "LeaveGroup"));
        }
        if let Some(m) = results.first() {
            if m.error_code != 0 {
                return Err(Error::broker(m.error_code, "LeaveGroup"));
            }
        }
        Ok(())
    }
}

pub(super) async fn leave_coordinator(
    cfg: &ConsumerConfig,
    group_id: &str,
    deadline: Instant,
    bootstrap_keys: &[ApiVersion],
    prior: &HashMap<String, KnownCoord>,
) -> Option<BrokerConn> {
    let addr = cfg.bootstrap.first()?;
    if bootstrap_keys.is_empty() {
        return discover_coord_within(cfg, group_id, COORDINATOR_GROUP, deadline)
            .await
            .ok();
    }
    let bound = crate::net::Deadline::from_std(deadline);
    let (mut hop, version, _) = open_coord_with_keys(cfg, addr, bootstrap_keys).await.ok()?;
    let Some(coord_addr) =
        coordinator_address_of(&mut hop, version, group_id, COORDINATOR_GROUP, bound)
            .await
            .ok()
    else {
        retire_lookup_conn(hop).await;
        return None;
    };
    if coord_addr == hop.addr() {
        return Some(hop);
    }
    let opened = if let Some(known) = prior.get(&coord_addr) {
        connect_known_coord(cfg, known).await.ok()
    } else {
        open_coord_with_find_version(cfg, &coord_addr)
            .await
            .ok()
            .map(|(conn, _, _)| conn)
    };
    retire_lookup_conn(hop).await;
    opened
}
