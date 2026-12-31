//! Leaving the group and closing sessions.

use super::connection::{discard_share_sockets, finish_share_peer};
use super::heartbeat::finish_share_heartbeat;
use super::leader_plan::share_node_addresses;
use super::types::ShareRequestMetadata;
use super::versions::spoken_share_acknowledge;
use super::ShareGroup;
use crate::error;
use crate::error::{Error, Result};
use crate::group::coord_roundtrip_with_bootstrap;
use crate::protocol::api_keys::{SHARE_ACKNOWLEDGE, SHARE_GROUP_HEARTBEAT};
use crate::protocol::group::COORDINATOR_GROUP;
use crate::protocol::share::{
    decode_share_acknowledge_topics_response_with_lock_timeout,
    decode_share_group_heartbeat_response, encode_share_acknowledge_request,
    encode_share_group_heartbeat_request, ShareGroupHeartbeatRequest,
};
use bytes::{Bytes, BytesMut};
use std::time::{Duration, Instant};

impl ShareGroup {
    /// Map a ShareAcknowledge close roundtrip to the error the caller keeps.
    ///
    /// A transport failure, including a timeout, is share-session-not-found:
    /// the broker already dropped the session, so close does not fail the leave.
    fn share_close_error(sent: Result<Bytes>, version: i16) -> Option<Error> {
        let code = match sent {
            Ok(mut body) => {
                match decode_share_acknowledge_topics_response_with_lock_timeout(&mut body, version)
                {
                    Ok((code, ..)) if body.is_empty() => code,
                    Ok(_) => {
                        return Some(Error::protocol("trailing ShareAcknowledge close bytes"));
                    }
                    Err(error) => return Some(error),
                }
            }
            Err(_) => error::SHARE_SESSION_NOT_FOUND,
        };
        if code != 0 && code != error::SHARE_SESSION_NOT_FOUND {
            Some(Error::broker(code, "ShareAcknowledge close"))
        } else {
            None
        }
    }

    /// True when every open share session still has a live leader socket.
    ///
    /// A closed or idle socket has to be dialed again. That dial needs the
    /// share connection map, so it stays on the sequential close path.
    pub(super) fn share_close_sockets_are_open(&self) -> bool {
        let idle = self.cfg.connections_max_idle;
        self.share_epochs.iter().all(|(node, epoch)| {
            *epoch <= 0
                || self
                    .share_conns
                    .get(node)
                    .is_some_and(|peer| !peer.conn.is_closed() && !peer.conn.idle_expired(idle))
        })
    }

    /// Final share acknowledgements for the open sessions.
    ///
    /// The sockets are taken first so the coordinator leave can run while
    /// those acknowledgements are in flight.
    pub(super) async fn spawn_final_share_acks(
        &mut self,
        deadline: Instant,
    ) -> (tokio::task::JoinSet<(Result<Bytes>, i16)>, Option<Error>) {
        let open: Vec<i32> = self
            .share_epochs
            .iter()
            .filter(|(_, epoch)| **epoch > 0)
            .map(|(node, _)| *node)
            .collect();
        self.share_epochs.clear();
        let mut conns = std::mem::take(&mut self.share_conns);
        self.acquisitions.clear();
        self.pending_delivery.clear();
        let mut set = tokio::task::JoinSet::new();
        let mut prepare_error = None;
        let timeout = deadline.saturating_duration_since(Instant::now());
        if timeout.is_zero() {
            discard_share_sockets(&mut conns).await;
            return (set, Some(Error::Timeout));
        }
        for node in open {
            let Some(peer) = conns.remove(&node) else {
                prepare_error = Some(Error::protocol("missing share connection"));
                continue;
            };
            let version = match spoken_share_acknowledge(peer.acknowledge_version) {
                Ok(version) => version,
                Err(error) => {
                    prepare_error = Some(error);
                    finish_share_peer(peer).await;
                    continue;
                }
            };
            let mut body = BytesMut::new();
            if let Err(error) = encode_share_acknowledge_request(
                &mut body,
                version,
                &self.group_id,
                &self.member_id,
                ShareRequestMetadata::FINAL_EPOCH,
                [0; 16],
                &[],
            ) {
                prepare_error = Some(error);
                finish_share_peer(peer).await;
                continue;
            }
            let payload = body.freeze();
            let _ = set.spawn(async move {
                let mut peer = peer;
                let sent = peer
                    .conn
                    .roundtrip(
                        SHARE_ACKNOWLEDGE,
                        version,
                        |buf| {
                            buf.extend_from_slice(&payload);
                            Ok(())
                        },
                        timeout,
                    )
                    .await;
                finish_share_peer(peer).await;
                (sent, version)
            });
        }
        discard_share_sockets(&mut conns).await;
        (set, prepare_error)
    }

    pub(super) async fn finish_final_share_acks(
        mut set: tokio::task::JoinSet<(Result<Bytes>, i16)>,
        prepare_error: Option<Error>,
    ) -> Result<()> {
        let mut last = match prepare_error {
            Some(error) => Err(error),
            None => Ok(()),
        };
        while let Some(joined) = set.join_next().await {
            match joined {
                Ok((sent, version)) => {
                    if let Some(error) = Self::share_close_error(sent, version) {
                        last = Err(error);
                    }
                }
                Err(_) => last = Err(Error::protocol("share acknowledge close task")),
            }
        }
        last
    }

    pub(super) async fn close_share_session(&mut self, deadline: Instant) -> Result<()> {
        self.finish_inflight_share_fetches(deadline).await;
        let open: Vec<_> = self
            .share_epochs
            .iter()
            .filter(|(_, epoch)| **epoch > 0)
            .map(|(node, _)| *node)
            .collect();
        let last = if open.len() > 1 {
            self.close_share_sessions_together(&open, deadline).await
        } else {
            self.close_share_sessions_in_order(&open, deadline).await
        };
        self.share_epochs.clear();
        discard_share_sockets(&mut self.share_conns).await;
        self.acquisitions.clear();
        self.pending_delivery.clear();
        last
    }

    /// Close one open share session at a time.
    ///
    /// A single leader stays on this path so a transport failure is still
    /// reported as share-session-not-found and the socket is put back before
    /// the caller drops every share connection.
    async fn close_share_sessions_in_order(
        &mut self,
        open: &[i32],
        deadline: Instant,
    ) -> Result<()> {
        let leaders = share_node_addresses(open, &self.assigned, |topic, part| {
            self.consumer.leader_of(topic, part).ok()
        });
        let mut last = Ok(());
        for node in open {
            let node = *node;
            if deadline.saturating_duration_since(Instant::now()).is_zero() {
                last = Err(Error::Timeout);
                break;
            }
            let version = match self
                .node_share_version_until(node, SHARE_ACKNOWLEDGE, deadline, Some(&leaders))
                .await
            {
                Ok(version) => version,
                Err(error) => {
                    last = Err(error);
                    continue;
                }
            };
            let timeout = deadline.saturating_duration_since(Instant::now());
            if timeout.is_zero() {
                last = Err(Error::Timeout);
                break;
            }
            let Some(mut peer) = self.share_conns.remove(&node) else {
                last = Err(Error::protocol("missing share connection"));
                continue;
            };
            let mut encode_failed = false;
            let sent = peer
                .conn
                .roundtrip(
                    SHARE_ACKNOWLEDGE,
                    version,
                    |buf| {
                        encode_share_acknowledge_request(
                            buf,
                            version,
                            &self.group_id,
                            &self.member_id,
                            ShareRequestMetadata::FINAL_EPOCH,
                            [0; 16],
                            &[],
                        )
                        .inspect_err(|_| encode_failed = true)
                    },
                    timeout,
                )
                .await;
            let _ = self.share_conns.insert(node, peer);
            if encode_failed {
                last = match sent {
                    Err(error) => Err(error),
                    Ok(_) => Err(Error::protocol("share acknowledge encode")),
                };
                continue;
            }
            if let Some(error) = Self::share_close_error(sent, version) {
                last = Err(error);
            }
        }
        last
    }

    /// Close every open share session within one remaining budget.
    ///
    /// Version lookup stays in order. The final-epoch acknowledgements then
    /// leave together, so one slow leader cannot hold the other sessions
    /// open until this deadline expires.
    async fn close_share_sessions_together(
        &mut self,
        open: &[i32],
        deadline: Instant,
    ) -> Result<()> {
        let leaders = share_node_addresses(open, &self.assigned, |topic, part| {
            self.consumer.leader_of(topic, part).ok()
        });
        let mut decided = vec![None; open.len()];
        let mut set = tokio::task::JoinSet::new();
        let mut rpc_timeout = None;
        let mut timed_out = false;
        for (index, node) in open.iter().copied().enumerate() {
            if deadline.saturating_duration_since(Instant::now()).is_zero() {
                timed_out = true;
                break;
            }
            let version = match self
                .node_share_version_until(node, SHARE_ACKNOWLEDGE, deadline, Some(&leaders))
                .await
            {
                Ok(version) => version,
                Err(error) => {
                    if let Some(slot) = decided.get_mut(index) {
                        *slot = Some(error);
                    }
                    continue;
                }
            };
            let timeout = deadline.saturating_duration_since(Instant::now());
            if timeout.is_zero() {
                timed_out = true;
                break;
            }
            let Some(peer) = self.share_conns.remove(&node) else {
                if let Some(slot) = decided.get_mut(index) {
                    *slot = Some(Error::protocol("missing share connection"));
                }
                continue;
            };
            let mut body = BytesMut::new();
            if let Err(error) = encode_share_acknowledge_request(
                &mut body,
                version,
                &self.group_id,
                &self.member_id,
                ShareRequestMetadata::FINAL_EPOCH,
                [0; 16],
                &[],
            ) {
                if let Some(slot) = decided.get_mut(index) {
                    *slot = Some(error);
                }
                finish_share_peer(peer).await;
                continue;
            }
            let payload = body.freeze();
            let timeout = *rpc_timeout.get_or_insert(timeout);
            let _ = set.spawn(async move {
                let mut peer = peer;
                let sent = peer
                    .conn
                    .roundtrip(
                        SHARE_ACKNOWLEDGE,
                        version,
                        |buf| {
                            buf.extend_from_slice(&payload);
                            Ok(())
                        },
                        timeout,
                    )
                    .await;
                finish_share_peer(peer).await;
                (index, sent, version)
            });
        }
        let mut join_error = None;
        while let Some(joined) = set.join_next().await {
            match joined {
                Ok((index, sent, version)) => {
                    if let Some(error) = Self::share_close_error(sent, version) {
                        if let Some(slot) = decided.get_mut(index) {
                            *slot = Some(error);
                        }
                    }
                }
                Err(_) => {
                    join_error = Some(Error::protocol("share acknowledge close task"));
                }
            }
        }
        if timed_out {
            return Err(Error::Timeout);
        }
        let mut last = Ok(());
        for slot in &mut decided {
            if let Some(error) = slot.take() {
                last = Err(error);
            }
        }
        if let Some(error) = join_error {
            last = Err(error);
        }
        last
    }

    /// Leave the share group ([`ShareGroupHeartbeatRequest::LEAVE_GROUP_MEMBER_EPOCH`]).
    pub async fn leave(self) -> Result<()> {
        let deadline = Instant::now() + self.cfg.request_timeout;
        self.leave_within(deadline).await
    }

    async fn leave_within(mut self, deadline: Instant) -> Result<()> {
        self.hb_stop.send(true).unwrap_or(());
        let heartbeat = self.hb_task.take();
        if self.member_id.is_empty() {
            *self.hb_deadline.lock() = None;
            self.consumer.close_interceptors();
            if let Some(heartbeat) = heartbeat {
                finish_share_heartbeat(heartbeat, deadline).await;
            }
            for (_, mut entry) in self.share_conns.drain() {
                entry.conn.close();
                entry.conn.release_if_closed().await;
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
        *self.hb_deadline.lock() = None;
        self.finish_inflight_share_fetches(deadline).await;
        let (set, prepare_error) = self.spawn_final_share_acks(deadline).await;
        let close = Self::finish_final_share_acks(set, prepare_error);
        let out = self.leave_coordinator(deadline);
        let (close, out) = tokio::join!(close, out);
        self.consumer.close_interceptors();
        if let Some(heartbeat) = heartbeat {
            finish_share_heartbeat(heartbeat, deadline).await;
        }
        let result = close.and(out);
        for (_, mut entry) in self.share_conns.drain() {
            entry.conn.close();
            entry.conn.release_if_closed().await;
        }
        self.coord.close();
        self.coord.release_if_closed().await;
        self.consumer.close_open_sockets().await;
        // Member and coordinator sockets drop with this group. Yield so the
        // broker observes that close before leave returns.
        drop(self);
        crate::net::settle_closed_socket().await;
        result
    }

    pub(super) async fn leave_coordinator(&mut self, deadline: Instant) -> Result<()> {
        self.adopt_share_member_id();
        let timeout = deadline.saturating_duration_since(Instant::now());
        if timeout.is_zero() {
            return Err(Error::Timeout);
        }
        let req = ShareGroupHeartbeatRequest {
            group_id: self.group_id.clone(),
            member_id: self.member_id.clone(),
            member_epoch: ShareGroupHeartbeatRequest::LEAVE_GROUP_MEMBER_EPOCH,
            rack_id: self.cfg.rack.clone(),
            subscribed_topic_names: None,
        };
        let bootstrap_keys = self.consumer.copy_api_keys();
        let address_keys = self.consumer.copy_learned_broker_keys();
        let prepared =
            crate::group::negotiated_coord_version(&self.coord, SHARE_GROUP_HEARTBEAT).ok();
        let mut encoded = bytes::BytesMut::new();
        if let Some(version) = prepared {
            encode_share_group_heartbeat_request(&mut encoded, version, &req)?;
        }
        let (version, body) = coord_roundtrip_with_bootstrap(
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
        .await?;

        let resp = decode_share_group_heartbeat_response(&mut body.clone(), version)?;
        if resp.error_code != 0 {
            return Err(Error::broker(resp.error_code, "ShareGroupHeartbeat leave"));
        }
        Ok(())
    }

    /// Leave the share group. Same as [`Self::leave`].
    pub async fn close(self) -> Result<()> {
        self.leave().await
    }

    /// Leave the share group, waiting up to `timeout` (Java `close(Duration)`).
    ///
    /// [`Self::leave`] / [`Self::close`] wait up to
    /// [`crate::ConsumerConfig::request_timeout`] for the coordinator. A
    /// shorter `timeout` returns [`Error::Timeout`] if leave does not finish
    /// in time.
    pub async fn close_timeout(self, timeout: Duration) -> Result<()> {
        let deadline = Instant::now()
            .checked_add(timeout)
            .ok_or_else(|| Error::protocol("close deadline overflow"))?;
        self.leave_within(deadline).await
    }
}
