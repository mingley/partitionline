//! Send requests to many partition leaders at once.

use super::config::AdminConfig;
use super::connection::dial_admin_peer;
use super::offsets::AdminOffsetConn;
use super::Admin;
use crate::cluster::{Cluster, LeaderList};
use crate::error::{Error, Result};
use crate::protocol::api::ApiVersion;
use bytes::Bytes;
use std::collections::{HashMap, HashSet, VecDeque};
use std::sync::Arc;
use std::time::{Duration, Instant};

/// Leaders in first-seen order, and the pending indexes each one owns.
type PendingByLeader = (Vec<i32>, HashMap<i32, Vec<usize>>);

/// Group each pending partition under its cached leader.
///
/// The first time a leader is seen, it stays first. A missing leader stops
/// the walk and returns an error.
pub(super) fn group_pending_by_leader<'a>(
    cluster: &Cluster,
    parts: impl IntoIterator<Item = (usize, &'a str, i32)>,
) -> Result<PendingByLeader> {
    let mut by_node: HashMap<i32, Vec<usize>> = HashMap::new();
    let mut nodes = Vec::new();
    let mut leaders = LeaderList::new();
    for (index, topic, partition) in parts {
        let node = leaders.node(cluster, topic, partition)?;
        match by_node.entry(node) {
            std::collections::hash_map::Entry::Vacant(slot) => {
                nodes.push(node);
                let _stored = slot.insert(vec![index]);
            }
            std::collections::hash_map::Entry::Occupied(mut slot) => {
                slot.get_mut().push(index);
            }
        }
    }
    Ok((nodes, by_node))
}

/// List topics that do not have a cached leader.
///
/// A topic is kept once, the first time it is missing. A topic that already
/// has a leader is skipped.
pub(super) fn topics_missing_leaders<'a>(
    cluster: &Cluster,
    parts: impl IntoIterator<Item = (&'a str, i32)>,
) -> Vec<&'a str> {
    let mut need = Vec::new();
    let mut seen = HashSet::new();
    let mut leaders = LeaderList::new();
    for (topic, partition) in parts {
        if leaders.node(cluster, topic, partition).is_err() && seen.insert(topic) {
            need.push(topic);
        }
    }
    need
}

pub(super) struct LeaderFrame {
    pub(super) api_key: i16,
    pub(super) version: i16,
    pub(super) body: Bytes,
}

impl LeaderFrame {
    pub(super) fn ready(api_key: i16, version: i16, body: Bytes) -> Self {
        Self {
            api_key,
            version,
            body,
        }
    }
}

type LeaderExchange = HashMap<i32, (i16, Result<Bytes>)>;

impl Admin {
    /// Return each cached leader once.
    ///
    /// A leader that is already in the result is not added again. A partition
    /// with no cached leader is skipped.
    pub(super) fn known_leader_nodes<'a>(
        &self,
        parts: impl IntoIterator<Item = (&'a str, i32)>,
    ) -> Vec<i32> {
        let mut known_nodes = Vec::new();
        let mut seen = HashSet::new();
        let mut known = LeaderList::new();
        for (topic, partition) in parts {
            if let Ok(node) = known.node(&self.cluster, topic, partition) {
                if seen.insert(node) {
                    known_nodes.push(node);
                }
            }
        }
        known_nodes
    }

    /// Load `need` and redial `known_nodes` together.
    ///
    /// Metadata uses the bootstrap socket. Leader handshakes use the cached
    /// broker addresses, so a topic that still needs a lookup does not hold
    /// the leaders this caller already has.
    pub(super) async fn refresh_topics_while_dialing(
        &mut self,
        need: &[&str],
        known_nodes: &[i32],
        deadline: Instant,
    ) -> Result<()> {
        let dials = self.take_broker_dials(known_nodes).await;
        if dials.is_empty() {
            return self.refresh_metadata_ref(Some(need), deadline).await;
        }
        let cfg = self.cfg.clone();
        let stats = Arc::clone(&self.stats);
        let dialed = Self::dial_admin_nodes(cfg, stats, dials, deadline);
        let refreshed = self.refresh_metadata_ref(Some(need), deadline);
        let (dialed, refreshed) = tokio::join!(dialed, refreshed);
        self.store_admin_dials(dialed);
        refreshed
    }

    /// Dial every leader together, then run one prepared RPC on each socket.
    /// A slow handshake does not hold the other leaders. Missing entries
    /// did not finish before `deadline`.
    pub(super) async fn take_broker_dials(
        &mut self,
        nodes: &[i32],
    ) -> Vec<(i32, String, Vec<ApiVersion>)> {
        let mut dials = Vec::new();
        for &node in nodes {
            if self
                .conns
                .get(&node)
                .is_some_and(|conn| conn.idle_expired(self.cfg.connections_max_idle))
            {
                self.discard_node_conn(node).await;
            }
            if self.conns.contains_key(&node) {
                continue;
            }
            let Some(addr) = self.cluster.brokers.get(&node).cloned() else {
                continue;
            };
            let keys = self.peer_versions.get(&addr).cloned().unwrap_or_default();
            dials.push((node, addr, keys));
        }
        dials
    }

    pub(super) async fn dial_admin_nodes(
        cfg: AdminConfig,
        stats: Arc<crate::metrics::AdminTracker>,
        dials: Vec<(i32, String, Vec<ApiVersion>)>,
        deadline: Instant,
    ) -> Vec<(i32, Result<AdminOffsetConn>)> {
        if dials.is_empty() {
            return Vec::new();
        }
        let mut waiting = dials.into_iter();
        let mut inflight = tokio::task::JoinSet::new();
        while inflight.len() < 8 {
            let Some((node, addr, keys)) = waiting.next() else {
                break;
            };
            let cfg = cfg.clone();
            let stats = Arc::clone(&stats);
            let _ = inflight.spawn(async move {
                let result = dial_admin_peer(&addr, &cfg, &stats, &keys, deadline).await;
                (node, result)
            });
        }
        let mut opened = Vec::new();
        while let Some(joined) = inflight.join_next().await {
            if let Ok((node, result)) = joined {
                opened.push((node, result));
            }
            while inflight.len() < 8 {
                let Some((node, addr, keys)) = waiting.next() else {
                    break;
                };
                let cfg = cfg.clone();
                let stats = Arc::clone(&stats);
                let _ = inflight.spawn(async move {
                    let result = dial_admin_peer(&addr, &cfg, &stats, &keys, deadline).await;
                    (node, result)
                });
            }
        }
        // A finished dial drops its socket while this call is still in the
        // same poll. Yield so the broker observes that close before the
        // caller continues.
        if opened.iter().any(|(_, r)| r.is_err()) {
            crate::net::settle_closed_socket().await;
        } else {
            for _ in 0..8 {
                tokio::task::yield_now().await;
            }
        }
        opened
    }

    pub(super) fn store_admin_dials(&mut self, dialed: Vec<(i32, Result<AdminOffsetConn>)>) {
        for (node, result) in dialed {
            match result {
                Ok(conn) => {
                    self.remember_peer(&conn);
                    let _ = self.reconnect_fails.remove(&node);
                    let _prev = self.conns.insert(node, conn);
                }
                Err(_) => {
                    let _fails =
                        crate::config::bump_reconnect_fails(&mut self.reconnect_fails, node);
                }
            }
        }
    }

    /// Keep leader dials and RPCs that already finished before the rest are aborted.
    fn reap_leader_exchange(
        dialing: &mut tokio::task::JoinSet<(i32, Result<AdminOffsetConn>)>,
        rpcing: &mut tokio::task::JoinSet<(i32, i16, AdminOffsetConn, Result<Bytes>)>,
        held: &mut HashMap<i32, AdminOffsetConn>,
        finished: &mut LeaderExchange,
        waiting_rpc: &mut VecDeque<i32>,
        reconnect_fails: &mut HashMap<i32, u32>,
    ) {
        while let Some(joined) = dialing.try_join_next() {
            let Ok((node, result)) = joined else {
                continue;
            };
            match result {
                Ok(conn) => {
                    let _ = reconnect_fails.remove(&node);
                    let _prev = held.insert(node, conn);
                    waiting_rpc.push_back(node);
                }
                Err(error) => {
                    let _fails = crate::config::bump_reconnect_fails(reconnect_fails, node);
                    let _prev = finished.insert(node, (0, Err(error)));
                }
            }
        }
        while let Some(joined) = rpcing.try_join_next() {
            let Ok((node, version, conn, body)) = joined else {
                continue;
            };
            waiting_rpc.retain(|id| *id != node);
            let _prev = held.insert(node, conn);
            let _prev = finished.insert(node, (version, body));
        }
    }

    async fn retire_admin_conn(mut conn: AdminOffsetConn) {
        conn.inner.close();
        conn.inner.release_if_closed().await;
    }

    /// Cancel leader dials and RPCs that did not finish and wait until they stop.
    ///
    /// Abort only schedules cancellation. A dial or RPC that already finished
    /// still owns its socket, so that socket is shut down before this returns.
    pub(super) async fn stop_leader_exchange(
        mut dialing: tokio::task::JoinSet<(i32, Result<AdminOffsetConn>)>,
        mut rpcing: tokio::task::JoinSet<(i32, i16, AdminOffsetConn, Result<Bytes>)>,
    ) {
        dialing.abort_all();
        rpcing.abort_all();
        let mut extra = 0u32;
        while !dialing.is_empty() || !rpcing.is_empty() {
            tokio::select! {
                biased;
                joined = dialing.join_next(), if !dialing.is_empty() => {
                    if let Some(Ok((_, Ok(conn)))) = joined {
                        Self::retire_admin_conn(conn).await;
                    }
                }
                joined = rpcing.join_next(), if !rpcing.is_empty() => {
                    if let Some(Ok((_, _, conn, _))) = joined {
                        Self::retire_admin_conn(conn).await;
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
        // A cancelled dial or RPC drops its socket when the task is polled.
        // The idle watch then has to run before that broker sees the close.
        crate::net::settle_closed_socket().await;
    }

    /// Dial one stalled leader and return once that handshake has stopped.
    ///
    /// The caller's deadline aborts the dial. Later work must not run while
    /// the broker read is still in flight.
    #[doc(hidden)]
    pub async fn test_exchange_stall(&mut self, addr: String) {
        let _prev = self.cluster.brokers.insert(9, addr);
        let deadline = Instant::now() + Duration::from_millis(200);
        let _finished = self
            .exchange_leaders(&[9], deadline, |_admin, _node, _conn, _timeout| {
                Err(Error::protocol("stall dial should not reach an RPC"))
            })
            .await;
    }

    pub(super) async fn exchange_leaders<F>(
        &mut self,
        nodes: &[i32],
        deadline: Instant,
        mut prepare: F,
    ) -> LeaderExchange
    where
        F: FnMut(&mut Self, i32, &AdminOffsetConn, Duration) -> Result<LeaderFrame>,
    {
        const PARALLELISM: usize = 8;
        type Dial = (i32, Result<AdminOffsetConn>);
        type Rpc = (i32, i16, AdminOffsetConn, Result<Bytes>);
        let mut waiting_dial = VecDeque::new();
        let mut waiting_rpc = VecDeque::new();
        for &node in nodes {
            if self
                .conns
                .get(&node)
                .is_some_and(|conn| conn.idle_expired(self.cfg.connections_max_idle))
            {
                self.discard_node_conn(node).await;
            }
            if self.conns.contains_key(&node) {
                waiting_rpc.push_back(node);
            } else {
                waiting_dial.push_back(node);
            }
        }
        let mut dialing: tokio::task::JoinSet<Dial> = tokio::task::JoinSet::new();
        let mut rpcing: tokio::task::JoinSet<Rpc> = tokio::task::JoinSet::new();
        let mut held: HashMap<i32, AdminOffsetConn> = HashMap::new();
        let mut finished = LeaderExchange::new();
        loop {
            if Instant::now() >= deadline {
                Self::reap_leader_exchange(
                    &mut dialing,
                    &mut rpcing,
                    &mut held,
                    &mut finished,
                    &mut waiting_rpc,
                    &mut self.reconnect_fails,
                );
                Self::stop_leader_exchange(dialing, rpcing).await;
                break;
            }
            while dialing.len() < PARALLELISM {
                let Some(node) = waiting_dial.pop_front() else {
                    break;
                };
                let Some(addr) = self.cluster.brokers.get(&node).cloned() else {
                    let _prev = finished.insert(
                        node,
                        (0, Err(Error::protocol(format!("unknown broker {node}")))),
                    );
                    continue;
                };
                let cfg = self.cfg.clone();
                let stats = Arc::clone(&self.stats);
                let keys = self.peer_versions.get(&addr).cloned().unwrap_or_default();
                let _ = dialing.spawn(async move {
                    let result = dial_admin_peer(&addr, &cfg, &stats, &keys, deadline).await;
                    (node, result)
                });
            }
            while rpcing.len() < PARALLELISM {
                let Some(node) = waiting_rpc.pop_front() else {
                    break;
                };
                let Some(conn) = held.remove(&node).or_else(|| self.conns.remove(&node)) else {
                    let _prev = finished
                        .insert(node, (0, Err(Error::protocol("missing leader connection"))));
                    continue;
                };
                let timeout = deadline.saturating_duration_since(Instant::now());
                if timeout.is_zero() {
                    let _prev = held.insert(node, conn);
                    let _prev = finished.insert(node, (0, Err(Error::Timeout)));
                    continue;
                }
                let frame = match prepare(self, node, &conn, timeout) {
                    Ok(frame) => frame,
                    Err(error) => {
                        let _prev = held.insert(node, conn);
                        let _prev = finished.insert(node, (0, Err(error)));
                        continue;
                    }
                };
                let LeaderFrame {
                    api_key,
                    version,
                    body: payload,
                } = frame;
                let _ = rpcing.spawn(async move {
                    let mut conn = conn;
                    let body = conn
                        .roundtrip(
                            api_key,
                            version,
                            |buf| {
                                buf.extend_from_slice(&payload);
                                Ok(())
                            },
                            timeout,
                        )
                        .await;
                    (node, version, conn, body)
                });
            }
            if dialing.is_empty() && rpcing.is_empty() {
                break;
            }
            let rest = deadline.saturating_duration_since(Instant::now());
            if rest.is_zero() {
                Self::reap_leader_exchange(
                    &mut dialing,
                    &mut rpcing,
                    &mut held,
                    &mut finished,
                    &mut waiting_rpc,
                    &mut self.reconnect_fails,
                );
                Self::stop_leader_exchange(dialing, rpcing).await;
                break;
            }
            tokio::select! {
                joined = dialing.join_next(), if !dialing.is_empty() => {
                    match joined {
                        Some(Ok((node, Ok(conn)))) => {
                            let _ = self.reconnect_fails.remove(&node);
                            let _prev = held.insert(node, conn);
                            waiting_rpc.push_back(node);
                        }
                        Some(Ok((node, Err(error)))) => {
                            let _fails = crate::config::bump_reconnect_fails(
                                &mut self.reconnect_fails,
                                node,
                            );
                            let _prev = finished.insert(node, (0, Err(error)));
                        }
                        Some(Err(_)) | None => {}
                    }
                }
                joined = rpcing.join_next(), if !rpcing.is_empty() => {
                    if let Some(Ok((node, version, conn, body))) = joined {
                        let _prev = held.insert(node, conn);
                        let _prev = finished.insert(node, (version, body));
                    }
                }
                () = tokio::time::sleep(rest) => {
                    Self::reap_leader_exchange(
                        &mut dialing,
                        &mut rpcing,
                        &mut held,
                        &mut finished,
                        &mut waiting_rpc,
                        &mut self.reconnect_fails,
                    );
                    Self::stop_leader_exchange(dialing, rpcing).await;
                    break;
                }
            }
        }
        for (node, conn) in held {
            self.remember_peer(&conn);
            let _prev = self.conns.insert(node, conn);
        }
        finished
    }
}

#[cfg(test)]
mod tests;
