//! Opening several leader connections at once, without blocking a poll.

use super::fetch::{fetch_nodes_for, parallel_fetch_target_seen};
use super::list_offsets::remaining_offset_timeout;
use super::partition_map::PartitionMap;
use super::preferred::{is_preferred_only_target, reroute_unreachable_preferred};
use super::Consumer;
use crate::error::{Error, Result};
use crate::net::BrokerConn;
use crate::protocol::api::ApiVersionsResponse;
use crate::protocol::fetch::FetchPartition;
use std::collections::{HashMap, HashSet, VecDeque};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::Arc;
use std::time::{Duration, Instant};
use tokio::sync::watch;

/// Shared connection settings for one wave of leader handshakes.
pub(super) struct LeaderDialConfig {
    client_id: String,
    connect_timeout: Duration,
    tls: Option<crate::net::TlsConfig>,
    sasl_plain: Option<(String, String)>,
    sasl_scram: Option<(String, String)>,
    sasl_scram_sha512: Option<(String, String)>,
    sasl_oauthbearer: Option<String>,
    sasl_oauthbearer_oidc: Option<crate::OidcConfig>,
}

impl LeaderDialConfig {
    pub(super) fn spawn(
        self: &Arc<Self>,
        inflight: &mut tokio::task::JoinSet<LeaderDialAttempt>,
        node: i32,
        addr: String,
        deadline: Instant,
    ) {
        // Every socket negotiates its own ApiVersions. It does not need a
        // copy of the previous handshakes for this node or its siblings.
        let cfg = Arc::clone(self);
        let _ = inflight.spawn(async move { (node, cfg.open(&addr, deadline).await) });
    }

    pub(super) async fn open(
        &self,
        addr: &str,
        deadline: Instant,
    ) -> Result<(BrokerConn, ApiVersionsResponse)> {
        Consumer::open_fetch_conn(
            addr,
            &self.client_id,
            self.connect_timeout,
            self.tls.as_ref(),
            self.sasl_plain.as_ref(),
            self.sasl_scram.as_ref(),
            self.sasl_scram_sha512.as_ref(),
            self.sasl_oauthbearer.as_deref(),
            self.sasl_oauthbearer_oidc.as_ref(),
            deadline,
        )
        .await
    }
}

type LeaderDialAttempt = (i32, Result<(BrokerConn, ApiVersionsResponse)>);

enum LeaderDialEvent {
    Joined(Box<Option<std::result::Result<LeaderDialAttempt, tokio::task::JoinError>>>),
    Wake,
    Timeout,
    WatchClosed,
}

/// Leader handshakes started by [`Consumer::start_leader_dials`].
pub(crate) struct LeaderDialFlight {
    pub(super) task: tokio::task::JoinHandle<Vec<OpenedLeaderDial>>,
    pub(super) ready: Option<Vec<OpenedLeaderDial>>,
}

impl LeaderDialFlight {
    /// Whether the spawned dial wave already completed.
    pub(crate) fn is_ready(&self) -> bool {
        self.ready.is_some()
    }

    /// Keep finished sockets. A flight that is still dialing is aborted.
    pub(crate) fn store(mut self, consumer: &mut Consumer) {
        if let Some(opened) = self.ready.take() {
            consumer.store_opened_leaders(opened);
        }
    }

    /// Stop a dial that is still running, then keep any socket that finished.
    ///
    /// Abort only schedules cancellation. On a current-thread runtime the
    /// handshake stays inside its broker read until this caller yields. The
    /// wait stops at `deadline`, then a few extra turns let the task notice
    /// the abort. A handshake that already finished is stored whole.
    pub(crate) async fn finish(self, consumer: &mut Consumer, deadline: Instant) {
        let opened = self.take(deadline).await;
        consumer.store_opened_leaders(opened);
    }

    pub(super) async fn take(mut self, deadline: Instant) -> Vec<OpenedLeaderDial> {
        if let Some(opened) = self.ready.take() {
            self.ready = Some(Vec::new());
            return opened;
        }
        if !self.task.is_finished() {
            self.task.abort();
            let mut extra = 0u32;
            while !self.task.is_finished() {
                let open = Instant::now() < deadline;
                if !open {
                    if extra >= 8 {
                        break;
                    }
                    extra = extra.saturating_add(1);
                }
                tokio::task::yield_now().await;
            }
        }
        let opened = if self.task.is_finished() {
            (&mut self.task).await.unwrap_or_default()
        } else {
            Vec::new()
        };
        self.ready = Some(Vec::new());
        opened
    }
}

impl Drop for LeaderDialFlight {
    fn drop(&mut self) {
        if self.ready.is_none() {
            self.task.abort();
        }
    }
}

impl std::future::Future for LeaderDialFlight {
    type Output = ();

    fn poll(
        self: std::pin::Pin<&mut Self>,
        cx: &mut std::task::Context<'_>,
    ) -> std::task::Poll<()> {
        let this = self.get_mut();
        if this.ready.is_some() {
            return std::task::Poll::Ready(());
        }
        match std::pin::Pin::new(&mut this.task).poll(cx) {
            std::task::Poll::Ready(Ok(opened)) => {
                this.ready = Some(opened);
                std::task::Poll::Ready(())
            }
            std::task::Poll::Ready(Err(_)) => {
                this.ready = Some(Vec::new());
                std::task::Poll::Ready(())
            }
            std::task::Poll::Pending => std::task::Poll::Pending,
        }
    }
}

pub(super) struct OpenedLeaderDial {
    node: i32,
    conn: BrokerConn,
    versions: ApiVersionsResponse,
}

impl Consumer {
    pub(super) async fn connect_parallel_fetch_nodes(
        &mut self,
        mut queue: Vec<i32>,
        connected: &mut Vec<i32>,
        by_leader: &mut HashMap<i32, HashMap<Arc<str>, Vec<FetchPartition>>>,
        deadline: Instant,
    ) -> Result<()> {
        let mut dials = Vec::new();
        let mut dial_ids = HashSet::new();
        let mut connected_seen: HashSet<i32> = connected.iter().copied().collect();
        let mut preferred_dials = HashSet::new();
        while let Some(node) = queue.pop() {
            if parallel_fetch_target_seen(&connected_seen, &dial_ids, node) {
                continue;
            }
            if Instant::now() >= deadline {
                break;
            }
            // A rack replica dials with the other leaders. One slow handshake
            // must not hold the rest of the fetch.
            let preferred_only =
                is_preferred_only_target(&self.preferred, &self.cluster, node, by_leader);
            if self
                .conns
                .get(&node)
                .is_some_and(|conn| conn.idle_expired(self.cfg.connections_max_idle))
            {
                self.drop_node(node).await;
                let _ = self.list_offsets_ranges.remove(&node);
                let _ = self.leader_epoch_ranges.remove(&node);
                if let Some(session) = self.fetch_sessions.get_mut(&node) {
                    session.reset();
                }
            }
            if self.conns.contains_key(&node) {
                connected.push(node);
                let _ = connected_seen.insert(node);
                continue;
            }
            let Some(addr) = self.cluster.brokers.get(&node).cloned() else {
                self.park_leaders(queue);
                return Err(Error::protocol(format!("unknown broker {node}")));
            };
            if let Some(session) = self.fetch_sessions.get_mut(&node) {
                session.reset();
            }
            if preferred_only {
                let _ = preferred_dials.insert(node);
            }
            let _ = dial_ids.insert(node);
            dials.push((node, addr));
        }
        self.park_leaders(queue);
        if dials.is_empty() {
            if connected.is_empty() {
                return Err(Error::Timeout);
            }
            return Ok(());
        }
        let cfg = Arc::new(self.leader_dial_config());
        let mut waiting: VecDeque<(i32, String)> = dials.into();
        let mut waiting_ids: HashSet<i32> = waiting.iter().map(|(id, _)| *id).collect();
        let mut inflight = tokio::task::JoinSet::new();
        let mut inflight_ids = HashSet::new();
        let mut stop_scheduling = false;
        while inflight.len() < Self::FETCH_DIAL_PARALLELISM {
            let Some((node, addr)) = waiting.pop_front() else {
                break;
            };
            let _ = waiting_ids.remove(&node);
            let _ = inflight_ids.insert(node);
            cfg.spawn(&mut inflight, node, addr, deadline);
        }
        let mut retry = Vec::new();
        let mut wake = self.wakeup_tx.subscribe();
        while !inflight.is_empty() {
            if self.woken() {
                self.cancel_fetch_dials(&mut inflight, &mut inflight_ids, connected)
                    .await;
                return Err(Error::Wakeup);
            }
            if Instant::now() >= deadline {
                self.cancel_fetch_dials(&mut inflight, &mut inflight_ids, connected)
                    .await;
                break;
            }
            let rest = deadline.saturating_duration_since(Instant::now());
            let joined = tokio::select! {
                biased;
                joined = inflight.join_next() => Some(joined),
                result = wake.wait_for(|on| *on) => {
                    drop(result);
                    None
                }
                _ = tokio::time::sleep(rest) => None,
            };
            let Some(joined) = joined else {
                let woken = self.woken();
                self.cancel_fetch_dials(&mut inflight, &mut inflight_ids, connected)
                    .await;
                if woken {
                    return Err(Error::Wakeup);
                }
                break;
            };
            let Some(joined) = joined else {
                break;
            };
            let (node, result) =
                joined.map_err(|error| Error::protocol(format!("fetch dial task: {error}")))?;
            let _ = inflight_ids.remove(&node);
            match result {
                Ok((conn, versions)) => {
                    let _ = self.reconnect_fails.remove(&node);
                    self.remember_opened_conn(node, conn, &versions);
                    connected.push(node);
                    let _ = connected_seen.insert(node);
                }
                Err(error) if preferred_dials.contains(&node) => {
                    self.note_reconnect_failure(node);
                    if reroute_unreachable_preferred(
                        &mut self.preferred,
                        &self.cluster,
                        node,
                        by_leader,
                    ) {
                        let leaders: Vec<i32> = by_leader.keys().copied().collect();
                        for leader in leaders {
                            if parallel_fetch_target_seen(&connected_seen, &inflight_ids, leader)
                                || waiting_ids.contains(&leader)
                            {
                                continue;
                            }
                            if self.conns.contains_key(&leader) {
                                connected.push(leader);
                                let _ = connected_seen.insert(leader);
                                continue;
                            }
                            let Some(addr) = self.cluster.brokers.get(&leader).cloned() else {
                                self.cancel_fetch_dials(
                                    &mut inflight,
                                    &mut inflight_ids,
                                    connected,
                                )
                                .await;
                                return Err(Error::protocol(format!("unknown broker {leader}")));
                            };
                            if let Some(session) = self.fetch_sessions.get_mut(&leader) {
                                session.reset();
                            }
                            waiting.push_back((leader, addr));
                            let _ = waiting_ids.insert(leader);
                        }
                    } else if matches!(error, Error::Timeout) {
                        stop_scheduling = true;
                    } else {
                        self.cancel_fetch_dials(&mut inflight, &mut inflight_ids, connected)
                            .await;
                        return Err(Error::Timeout);
                    }
                }
                Err(error) if error.is_retriable() || matches!(error, Error::Timeout) => {
                    self.note_reconnect_failure(node);
                    retry.push(node);
                }
                Err(error) => {
                    self.cancel_fetch_dials(&mut inflight, &mut inflight_ids, connected)
                        .await;
                    return Err(error);
                }
            }
            if stop_scheduling {
                continue;
            }
            while inflight.len() < Self::FETCH_DIAL_PARALLELISM {
                let Some((node, addr)) = waiting.pop_front() else {
                    break;
                };
                let _ = waiting_ids.remove(&node);
                let _ = inflight_ids.insert(node);
                cfg.spawn(&mut inflight, node, addr, deadline);
            }
        }
        for node in retry {
            if Instant::now() >= deadline {
                break;
            }
            match self.connect_node_inner(node, false, deadline).await {
                Ok(()) => {
                    connected.push(node);
                    let _ = connected_seen.insert(node);
                }
                Err(Error::Timeout) => break,
                Err(error) if error.is_retriable() => {}
                Err(error) => return Err(error),
            }
        }
        if connected.is_empty() {
            return Err(Error::Timeout);
        }
        Ok(())
    }

    /// Keep leader sockets that already finished before the rest of the wave is aborted.
    ///
    /// `abort_all` drops a `JoinHandle` output that was never joined. A dial that
    /// has already returned stays usable for the next fetch.
    fn keep_completed_fetch_dials(
        &mut self,
        inflight: &mut tokio::task::JoinSet<(i32, Result<(BrokerConn, ApiVersionsResponse)>)>,
        inflight_ids: &mut HashSet<i32>,
        connected: &mut Vec<i32>,
    ) {
        while let Some(joined) = inflight.try_join_next() {
            let Ok((node, result)) = joined else {
                continue;
            };
            let _ = inflight_ids.remove(&node);
            match result {
                Ok((conn, versions)) => {
                    let _ = self.reconnect_fails.remove(&node);
                    self.remember_opened_conn(node, conn, &versions);
                    connected.push(node);
                }
                Err(error) if error.is_retriable() => {
                    self.note_reconnect_failure(node);
                }
                Err(_) => {}
            }
        }
    }

    /// Keep finished fetch dials, then wait until the rest leave the runtime.
    async fn cancel_fetch_dials(
        &mut self,
        inflight: &mut tokio::task::JoinSet<(i32, Result<(BrokerConn, ApiVersionsResponse)>)>,
        inflight_ids: &mut HashSet<i32>,
        connected: &mut Vec<i32>,
    ) {
        self.keep_completed_fetch_dials(inflight, inflight_ids, connected);
        for _ in 0..2 {
            if inflight.is_empty() {
                break;
            }
            tokio::task::yield_now().await;
            self.keep_completed_fetch_dials(inflight, inflight_ids, connected);
        }
        Self::finish_aborted_dial_set(inflight).await;
    }

    pub(super) fn note_fetch_redial(&mut self, node: i32) {
        if node < 0 || !self.redial_seen.insert(node) {
            return;
        }
        self.redial_nodes.push(node);
    }

    /// Pending redial ids plus `nodes`, without repeating an id.
    pub(super) fn fetch_redial_nodes(&mut self, mut nodes: Vec<i32>) -> Vec<i32> {
        let mut seen: HashSet<i32> = nodes.iter().copied().collect();
        for node in self.redial_nodes.drain(..) {
            if seen.insert(node) {
                nodes.push(node);
            }
        }
        self.redial_seen.clear();
        nodes
    }

    /// Reload metadata while known leaders reconnect under `deadline`.
    pub(super) async fn refresh_metadata_while_dialing<T: AsRef<str> + Sync>(
        &mut self,
        topics: &[T],
        nodes: &[i32],
        deadline: Instant,
    ) -> Result<()> {
        let dials = self.leader_dials_for(nodes).await;
        if dials.is_empty() {
            return self
                .refresh_metadata_timeout_ref(
                    Some(topics),
                    remaining_offset_timeout(deadline, Instant::now()),
                )
                .await;
        }
        let opened = Self::open_leader_dials(
            self.leader_dial_config(),
            dials,
            Arc::clone(&self.wakeup),
            self.wakeup_tx.subscribe(),
            deadline,
        );
        let refreshed = self.refresh_metadata_timeout_ref(
            Some(topics),
            remaining_offset_timeout(deadline, Instant::now()),
        );
        let (opened, refreshed) = tokio::join!(opened, refreshed);
        self.store_opened_leaders(opened);
        refreshed
    }

    pub(super) fn cached_fetch_nodes(&self, completed: &PartitionMap<()>) -> Vec<i32> {
        fetch_nodes_for(&self.assigned, completed, &self.paused, &self.cluster)
    }

    pub(crate) fn remember_node(nodes: &mut Vec<i32>, seen: &mut HashSet<i32>, node: i32) {
        if seen.insert(node) {
            nodes.push(node);
        }
    }

    pub(super) async fn leader_dials_for(&mut self, nodes: &[i32]) -> Vec<(i32, String)> {
        let mut dials = Vec::new();
        for &node in nodes {
            if self.woken() {
                break;
            }
            if self
                .conns
                .get(&node)
                .is_some_and(|conn| conn.idle_expired(self.cfg.connections_max_idle))
            {
                self.drop_node(node).await;
                let _ = self.list_offsets_ranges.remove(&node);
                let _ = self.leader_epoch_ranges.remove(&node);
                if let Some(session) = self.fetch_sessions.get_mut(&node) {
                    session.reset();
                }
            }
            if self.conns.contains_key(&node) {
                continue;
            }
            let Some(addr) = self.cluster.brokers.get(&node).cloned() else {
                continue;
            };
            if self.conn.fetch_version() >= 0 && addr == self.conn.addr() {
                continue;
            }
            if let Some(session) = self.fetch_sessions.get_mut(&node) {
                session.reset();
            }
            dials.push((node, addr));
        }
        dials
    }

    pub(super) fn leader_dial_config(&self) -> LeaderDialConfig {
        LeaderDialConfig {
            client_id: self.cfg.client_id.clone(),
            connect_timeout: self.cfg.connect_timeout,
            tls: self.cfg.tls.clone(),
            sasl_plain: self.cfg.sasl_plain.clone(),
            sasl_scram: self.cfg.sasl_scram.clone(),
            sasl_scram_sha512: self.cfg.sasl_scram_sha512.clone(),
            sasl_oauthbearer: self.cfg.sasl_oauthbearer.clone(),
            sasl_oauthbearer_oidc: self.cfg.sasl_oauthbearer_oidc.clone(),
        }
    }

    /// Start leader handshakes without holding this consumer across the dials.
    ///
    /// [`LeaderDialFlight::store`] keeps sockets from a dial that finished.
    /// [`LeaderDialFlight::finish`] stops a dial that is still running and
    /// waits until that task leaves the runtime. Dropping the flight only
    /// schedules the abort.
    pub(crate) async fn start_leader_dials(
        &mut self,
        nodes: &[i32],
        deadline: Instant,
    ) -> LeaderDialFlight {
        let dials = self.leader_dials_for(nodes).await;
        let cfg = self.leader_dial_config();
        let wakeup = Arc::clone(&self.wakeup);
        let wakeup_rx = self.wakeup_tx.subscribe();
        let task = tokio::spawn(async move {
            Consumer::open_leader_dials(cfg, dials, wakeup, wakeup_rx, deadline).await
        });
        LeaderDialFlight { task, ready: None }
    }

    /// Cancel dials that are still reading and wait until those tasks leave the runtime.
    ///
    /// Abort only schedules cancellation. On a current-thread runtime a handshake
    /// blocked in a broker read stays alive until this caller yields.
    pub(super) async fn finish_aborted_dial_set<T: 'static>(set: &mut tokio::task::JoinSet<T>) {
        set.abort_all();
        let mut extra = 0u32;
        while !set.is_empty() {
            tokio::select! {
                biased;
                joined = set.join_next() => {
                    if joined.is_none() {
                        break;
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
        // The finished dial drops its socket while this call is still in the
        // same poll. Yield so the broker observes that close before the caller
        // continues.
        crate::net::settle_closed_socket().await;
    }

    /// Keep leader sockets that already finished before the rest of the wave is aborted.
    async fn drain_completed_leader_dials(
        inflight: &mut tokio::task::JoinSet<LeaderDialAttempt>,
        opened: &mut Vec<OpenedLeaderDial>,
    ) {
        Self::keep_completed_leader_dials(inflight, opened);
        if !inflight.is_empty() {
            tokio::task::yield_now().await;
            Self::keep_completed_leader_dials(inflight, opened);
        }
        if !inflight.is_empty() {
            tokio::time::sleep(Duration::from_millis(2)).await;
            Self::keep_completed_leader_dials(inflight, opened);
        }
    }

    fn keep_completed_leader_dials(
        inflight: &mut tokio::task::JoinSet<LeaderDialAttempt>,
        opened: &mut Vec<OpenedLeaderDial>,
    ) {
        while let Some(joined) = inflight.try_join_next() {
            let Ok((node, Ok((conn, versions)))) = joined else {
                continue;
            };
            opened.push(OpenedLeaderDial {
                node,
                conn,
                versions,
            });
        }
    }

    pub(super) async fn open_leader_dials(
        cfg: LeaderDialConfig,
        dials: Vec<(i32, String)>,
        wakeup: Arc<AtomicBool>,
        mut wakeup_rx: watch::Receiver<bool>,
        deadline: Instant,
    ) -> Vec<OpenedLeaderDial> {
        if dials.is_empty() {
            return Vec::new();
        }
        let mut waiting: VecDeque<(i32, String)> = dials.into();
        let mut inflight = tokio::task::JoinSet::<LeaderDialAttempt>::new();
        let cfg = Arc::new(cfg);
        while inflight.len() < Self::FETCH_DIAL_PARALLELISM {
            let Some((node, addr)) = waiting.pop_front() else {
                break;
            };
            cfg.spawn(&mut inflight, node, addr, deadline);
        }
        let mut opened = Vec::new();
        let mut watch_live = true;
        while !inflight.is_empty() {
            if wakeup.load(Ordering::SeqCst) || Instant::now() >= deadline {
                Self::drain_completed_leader_dials(&mut inflight, &mut opened).await;
                Self::finish_aborted_dial_set(&mut inflight).await;
                break;
            }
            let rest = deadline.saturating_duration_since(Instant::now());
            let event = tokio::select! {
                biased;
                joined = inflight.join_next() => LeaderDialEvent::Joined(Box::new(joined)),
                result = wakeup_rx.wait_for(|on| *on), if watch_live => {
                    match result {
                        Ok(flag) => {
                            drop(flag);
                            LeaderDialEvent::Wake
                        }
                        Err(_) => LeaderDialEvent::WatchClosed,
                    }
                }
                () = tokio::time::sleep(rest) => LeaderDialEvent::Timeout,
            };
            let joined = match event {
                LeaderDialEvent::Joined(joined) => *joined,
                LeaderDialEvent::WatchClosed => {
                    watch_live = false;
                    continue;
                }
                LeaderDialEvent::Wake | LeaderDialEvent::Timeout => {
                    Self::drain_completed_leader_dials(&mut inflight, &mut opened).await;
                    Self::finish_aborted_dial_set(&mut inflight).await;
                    break;
                }
            };
            let Some(Ok((node, result))) = joined else {
                break;
            };
            if let Ok((conn, versions)) = result {
                opened.push(OpenedLeaderDial {
                    node,
                    conn,
                    versions,
                });
            }
            while inflight.len() < Self::FETCH_DIAL_PARALLELISM {
                let Some((node, addr)) = waiting.pop_front() else {
                    break;
                };
                cfg.spawn(&mut inflight, node, addr, deadline);
            }
        }
        opened
    }

    pub(super) fn store_opened_leaders(&mut self, opened: Vec<OpenedLeaderDial>) {
        for dial in opened {
            let _ = self.reconnect_fails.remove(&dial.node);
            self.remember_opened_conn(dial.node, dial.conn, &dial.versions);
        }
    }

    /// Open dedicated leader sockets together.
    ///
    /// The bootstrap socket stays on its own connection. A dial that fails is
    /// left for [`Self::connect_node`], which reports that error and retries.
    pub(crate) async fn warm_leader_conns(&mut self, nodes: &[i32], deadline: Instant) {
        let dials = self.leader_dials_for(nodes).await;
        if dials.is_empty() {
            return;
        }
        let opened = Self::open_leader_dials(
            self.leader_dial_config(),
            dials,
            Arc::clone(&self.wakeup),
            self.wakeup_tx.subscribe(),
            deadline,
        )
        .await;
        self.store_opened_leaders(opened);
    }
}

#[cfg(test)]
mod tests;
