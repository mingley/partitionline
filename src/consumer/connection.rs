//! Bootstrap, broker connections and their versions.

use super::ahead;
use super::config::ConsumerConfig;
use super::fetch_session::{BrokerFetchSession, SessionFetchTopic, SessionForgottenTopic};
use super::partition_map::PartitionMap;
use super::pending::PendingRecords;
use super::Consumer;
use crate::cluster::Cluster;
use crate::error::{Error, Result};
use crate::net::BrokerConn;
use crate::protocol::api::{ApiVersion, ApiVersionsResponse};
use crate::protocol::api_keys::{
    pick_version, FETCH, GET_TELEMETRY_SUBSCRIPTIONS, LIST_OFFSETS, METADATA,
    OFFSET_FOR_LEADER_EPOCH,
};
use crate::protocol::fetch::{encode_fetch_request_topics, FETCH_CRATE_MAX_VERSION};
use crate::protocol::sasl;
use std::collections::{HashMap, HashSet};
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::Arc;
use std::time::{Duration, Instant};
use tokio::sync::watch;

/// Shut a dedicated fetch socket down after its session close.
///
/// The socket is not reused. Dropping it aborts the idle watch, so the broker
/// stays in its read until that watch is scheduled.
pub(super) async fn retire_fetch_conn(mut conn: BrokerConn) {
    conn.close();
    conn.release_if_closed().await;
}

/// Send Fetch epoch `-1` on `conn` and leave the socket with that response read.
pub(super) async fn send_fetch_session_close(
    conn: &mut crate::net::BrokerConn,
    session: &BrokerFetchSession,
    throttle_until: Option<Instant>,
    wakeup_tx: &watch::Sender<bool>,
    cfg: &ConsumerConfig,
    deadline: Instant,
) -> Result<()> {
    if Instant::now() >= deadline || conn.fetch_version() < 7 {
        return Ok(());
    }
    let version = conn.fetch_version();
    let mut wakeup = wakeup_tx.subscribe();
    if let Some(until) = throttle_until {
        // Terminal requests still obey the broker's quota. Drop the close
        // when the mute outlives the remaining retirement budget.
        if until >= deadline {
            return Ok(());
        }
        tokio::select! {
            biased;
            result = wakeup.wait_for(|on| *on) => {
                drop(result);
                return Err(Error::Wakeup);
            }
            // The quota wait is off the socket read. A broker that leaves
            // during it must not keep this connection until the quota ends.
            // A queued response must not finish the wait: that skips the
            // quota and sends the close immediately.
            _ = conn.peer_left() => {
                return Err(Error::Closed);
            }
            _ = tokio::time::sleep(until.saturating_duration_since(Instant::now())) => {}
        }
    }
    let remaining = deadline.saturating_duration_since(Instant::now());
    if remaining.is_zero() {
        return Ok(());
    }
    let metadata = session.metadata.next_close_existing();
    let rack = cfg.rack.clone();
    let isolation = cfg.isolation_level.as_i8();
    let max_bytes = cfg.max_bytes;
    tokio::select! {
        biased;
        result = wakeup.wait_for(|on| *on) => {
            drop(result);
            Err(Error::Wakeup)
        }
        result = conn.roundtrip(FETCH, version, |buf| {
            encode_fetch_request_topics(
                buf,
                version,
                0,
                1,
                max_bytes,
                isolation,
                &[] as &[SessionFetchTopic],
                rack.as_deref(),
                metadata,
                &[] as &[SessionForgottenTopic],
            )
        }, remaining) => {
            drop(result);
            Ok(())
        }
    }
}

fn configure_fetch_conn(conn: &mut BrokerConn, versions_resp: &ApiVersionsResponse) {
    if let Some(fv) = versions_resp
        .api_version(FETCH)
        .and_then(|v| pick_version(v.min_version, v.max_version, 4, FETCH_CRATE_MAX_VERSION))
    {
        conn.set_fetch_version(fv);
    }
    sasl::apply_api_keys(conn, &versions_resp.api_keys);
}

pub(super) fn startup_remaining(deadline: Instant) -> Result<Duration> {
    let remaining = deadline.saturating_duration_since(Instant::now());
    if remaining.is_zero() {
        Err(Error::Timeout)
    } else {
        Ok(remaining)
    }
}

/// An aborted idle watcher may keep the socket until the runtime polls it
/// again. Retire an unfinished handshake even when its caller is cancelled.
struct PendingConsumerHandshake<'a> {
    conn: &'a mut BrokerConn,
    ready: bool,
}

impl<'a> PendingConsumerHandshake<'a> {
    pub(super) fn new(conn: &'a mut BrokerConn) -> Self {
        Self { conn, ready: false }
    }

    fn complete(mut self) {
        self.ready = true;
    }
}

impl Drop for PendingConsumerHandshake<'_> {
    fn drop(&mut self) {
        if !self.ready {
            let _retired = self.conn.try_retire_physical();
        }
    }
}

impl Consumer {
    pub(crate) fn bootstrap_addr(&self) -> &str {
        self.conn.addr()
    }

    pub(crate) fn has_api_keys(&self) -> bool {
        !self.versions.is_empty()
    }

    pub(crate) fn copy_api_keys(&self) -> Vec<ApiVersion> {
        self.versions.values().cloned().collect()
    }

    /// Remember ApiVersions for the broker at `addr`.
    ///
    /// The node id is also recorded once metadata names that address. A new
    /// connection negotiates its own versions before using it.
    pub(crate) fn remember_broker_versions(&mut self, addr: &str, keys: Vec<ApiVersion>) {
        if keys.is_empty() || addr.is_empty() {
            return;
        }
        if !self.learned_broker_keys.contains_key(addr) {
            let _stored = self
                .learned_broker_keys
                .insert(addr.to_string(), keys.clone());
        }
        let Some(node) = self
            .cluster
            .brokers
            .iter()
            .find_map(|(id, broker)| (broker == addr).then_some(*id))
        else {
            return;
        };
        if self.node_api_keys.contains_key(&node) {
            return;
        }
        let _stored = self.node_api_keys.insert(node, keys);
    }

    pub(crate) fn learned_keys_for(&self, addr: &str) -> Option<Vec<ApiVersion>> {
        self.learned_broker_keys.get(addr).cloned()
    }

    /// ApiVersions learned by broker address, including sibling bootstraps.
    pub(crate) fn copy_learned_broker_keys(&self) -> HashMap<String, Vec<ApiVersion>> {
        self.learned_broker_keys.clone()
    }

    /// Connect with default config to one bootstrap server.
    pub async fn connect(bootstrap: impl Into<String>) -> Result<Self> {
        Self::new(ConsumerConfig::bootstrap([bootstrap.into()])).await
    }

    /// Connect using `cfg`.
    pub async fn new(cfg: ConsumerConfig) -> Result<Self> {
        let deadline = Instant::now()
            .checked_add(cfg.request_timeout)
            .ok_or(Error::Timeout)?;
        Self::connect_within(cfg, deadline).await
    }

    /// Race bootstrap handshakes and return as soon as the losers have stopped.
    ///
    /// [`Self::new`] continues with metadata after this race, and those later
    /// awaits hide a handshake that was only aborted.
    #[doc(hidden)]
    pub async fn test_race_bootstrap(cfg: ConsumerConfig) -> Result<()> {
        let deadline = Instant::now()
            .checked_add(cfg.request_timeout)
            .ok_or(Error::Timeout)?;
        let _opened = Self::open_bootstrap(&cfg, deadline).await?;
        Ok(())
    }

    /// Connect using only the time still left on `deadline`.
    async fn open_one_bootstrap(
        cfg: &ConsumerConfig,
        addr: &str,
        deadline: Instant,
    ) -> Result<(BrokerConn, crate::protocol::api::ApiVersionsResponse)> {
        let opened = async {
            let remaining = startup_remaining(deadline)?;
            let mut conn = tokio::time::timeout(
                remaining,
                BrokerConn::connect_tls(
                    addr,
                    &cfg.client_id,
                    cfg.connect_timeout.min(remaining),
                    cfg.tls.as_ref(),
                ),
            )
            .await
            .map_err(|_| Error::Timeout)??;
            let handshake = PendingConsumerHandshake::new(&mut conn);
            let remaining = startup_remaining(deadline)?;
            let resp = tokio::time::timeout(
                remaining,
                crate::protocol::api::negotiate_api_versions(handshake.conn, remaining),
            )
            .await
            .map_err(|_| Error::Timeout)??;
            sasl::apply_api_keys(handshake.conn, &resp.api_keys);
            let remaining = startup_remaining(deadline)?;
            tokio::time::timeout(
                remaining,
                sasl::authenticate(
                    handshake.conn,
                    cfg.sasl_plain.as_ref(),
                    cfg.sasl_scram.as_ref(),
                    cfg.sasl_scram_sha512.as_ref(),
                    cfg.sasl_oauthbearer.as_deref(),
                    cfg.sasl_oauthbearer_oidc.as_ref(),
                    remaining,
                ),
            )
            .await
            .map_err(|_| Error::Timeout)??;
            handshake.complete();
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

    async fn open_bootstrap(
        cfg: &ConsumerConfig,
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
            let (conn, resp) = Self::open_one_bootstrap(cfg, addr, deadline).await?;
            return Ok((conn, resp, Vec::new()));
        }
        let mut inflight = tokio::task::JoinSet::new();
        for addr in &cfg.bootstrap {
            let cfg = cfg.clone();
            let addr = addr.clone();
            let _ = inflight
                .spawn(async move { Consumer::open_one_bootstrap(&cfg, &addr, deadline).await });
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
        Self::finish_aborted_dial_set(&mut inflight).await;
        // The aborted task drops its socket when it is polled. One more turn
        // lets the peer observe that close before this race returns.
        tokio::task::yield_now().await;
        let mut rest = finished.into_iter();
        let Some((conn, resp)) = rest.next() else {
            return Err(last);
        };
        let mut learned = Vec::new();
        for (mut spare, versions) in rest {
            if !versions.api_keys.is_empty() {
                learned.push((spare.addr().to_string(), versions.api_keys));
            }
            Self::retire_consumer_socket(&mut spare).await;
        }
        Ok((conn, resp, learned))
    }

    pub(crate) async fn connect_within(cfg: ConsumerConfig, deadline: Instant) -> Result<Self> {
        crate::net::Deadline::from_std(deadline)
            .run(Self::new_until(cfg, deadline))
            .await
    }

    async fn new_until(cfg: ConsumerConfig, deadline: Instant) -> Result<Self> {
        if cfg.bootstrap.len() > 16 || cfg.client_id.len() > i16::MAX as usize {
            return Err(Error::protocol(
                "bootstrap/client ID exceeds discovery limit",
            ));
        }
        if !(64 * 1024..=1024 * 1024 * 1024).contains(&cfg.fetch_metadata_max_bytes) {
            return Err(Error::protocol(
                "fetch metadata limit must be between 64 KiB and 1 GiB",
            ));
        }
        if cfg.max_poll_records == Some(0) {
            return Err(Error::protocol("max.poll.records must be at least 1"));
        }
        let Ok(session_ms) = u128::try_from(cfg.session_timeout_ms) else {
            return Err(Error::protocol("session.timeout.ms must be at least 1"));
        };
        if session_ms == 0 {
            return Err(Error::protocol("session.timeout.ms must be at least 1"));
        }
        if cfg.heartbeat_interval.as_millis() >= session_ms {
            return Err(Error::protocol(
                "heartbeat.interval.ms must be lower than session.timeout.ms",
            ));
        }
        let mut cfg = cfg;
        for (field, value) in [
            ("max_wait_ms", cfg.max_wait_ms),
            ("min_bytes", cfg.min_bytes),
            ("max_bytes", cfg.max_bytes),
            ("max_partition_fetch_bytes", cfg.max_partition_fetch_bytes),
        ] {
            if value < 0 {
                return Err(Error::protocol(format!("{field} must be nonnegative")));
            }
        }
        let Ok(wait_ms) = u32::try_from(cfg.max_wait_ms) else {
            return Err(Error::protocol("max_wait_ms must be nonnegative"));
        };
        if u128::from(wait_ms) >= cfg.request_timeout.as_millis() {
            return Err(Error::protocol(
                "request.timeout.ms must be greater than fetch.max.wait.ms",
            ));
        }
        cfg.bootstrap = crate::net::parse_and_validate_addresses(&cfg.bootstrap)?;
        let rack_id = cfg.rack.as_deref().map(Arc::<str>::from);
        let (mut conn, resp, siblings) = Self::open_bootstrap(&cfg, deadline).await?;
        let mut versions = HashMap::new();
        for api in resp.api_keys {
            let _prev = versions.insert(api.api_key, api);
        }
        // Best-effort: each leader connection negotiates its own Fetch
        // version in `open_node_conn`; the fetch path fails per-peer when a
        // leader cannot speak Fetch v4-18 (KL03-22, mirrors KL03-11).
        if let Some(fv) = versions
            .get(&FETCH)
            .and_then(|v| pick_version(v.min_version, v.max_version, 4, FETCH_CRATE_MAX_VERSION))
        {
            conn.set_fetch_version(fv);
        }
        let metadata_version = versions
            .get(&METADATA)
            .and_then(|v| pick_version(v.min_version, v.max_version, 0, 13))
            .ok_or_else(|| Error::Unsupported("broker does not support Metadata".into()))?;
        let telemetry_version = versions
            .get(&GET_TELEMETRY_SUBSCRIPTIONS)
            .and_then(|v| pick_version(v.min_version, v.max_version, 0, 0));
        Ok(Self {
            cfg,
            conn,
            versions,
            metadata_version,
            metadata: None,
            full_metadata_at: None,
            name_to_id: HashMap::new(),
            id_to_name: HashMap::new(),
            cluster: Cluster::default(),
            conns: HashMap::new(),
            redial_nodes: Vec::new(),
            redial_seen: HashSet::new(),
            list_offsets_ranges: HashMap::new(),
            leader_epoch_ranges: HashMap::new(),
            node_api_keys: HashMap::new(),
            learned_broker_keys: siblings.into_iter().collect(),
            fetch_throttles: HashMap::new(),
            fetch_sessions: HashMap::new(),
            fetch_plan: HashMap::new(),
            throttle_metrics: crate::metrics::ThrottleTracker::default(),
            assigned: Vec::new(),
            cursor_index: None,
            cursor_slots: None,
            assigned_topic_ids: HashMap::new(),
            fetched_epochs: Vec::new(),
            fetch_rollback: Vec::new(),
            preferred: PartitionMap::new(),
            paused: PartitionMap::new(),
            pending: PendingRecords::new(),
            retained: PartitionMap::new(),
            retained_bytes: 0,
            buffered_bytes: 0,
            aborted: PartitionMap::new(),
            m_fetch_rounds: AtomicU64::new(0),
            m_records: AtomicU64::new(0),
            m_bytes: AtomicU64::new(0),
            m_errors: AtomicU64::new(0),
            m_reconnects: AtomicU64::new(0),
            wakeup: Arc::new(AtomicBool::new(false)),
            wakeup_tx: watch::channel(false).0,
            telemetry_version,
            client_instance_id: None,
            m_fetch_latency: crate::metrics::LatencyTracker::new(),
            topic_metrics: HashMap::new(),
            fetch_return_totals: HashMap::new(),
            fetch_completed: PartitionMap::new(),
            last_fetch_records: 0,
            spare_fetch_records: Vec::new(),
            spare_replies: Vec::new(),
            spare_decoded: Vec::new(),
            spare_leaders: Vec::new(),
            spare_connected: Vec::new(),
            rack_id,
            spare_fetch_topics: Vec::new(),
            metadata_topics: Vec::new(),
            epoch_topics: Vec::new(),
            epoch_fetched: Vec::new(),
            reconnect_fails: HashMap::new(),
            inflight_fetches: None,
            inflight_nodes: HashSet::new(),
            inflight_fetch_tasks: Vec::new(),
            ahead: ahead::FetchAhead::default(),
        })
    }

    /// A consumer that already holds `conn`, for tests of socket waits.
    #[cfg(test)]
    pub(crate) fn test_holding(cfg: ConsumerConfig, conn: BrokerConn) -> Self {
        let rack_id = cfg.rack.as_deref().map(Arc::<str>::from);
        Self {
            cfg,
            conn,
            versions: HashMap::new(),
            metadata_version: 0,
            metadata: None,
            full_metadata_at: None,
            name_to_id: HashMap::new(),
            id_to_name: HashMap::new(),
            cluster: Cluster::default(),
            conns: HashMap::new(),
            redial_nodes: Vec::new(),
            redial_seen: HashSet::new(),
            list_offsets_ranges: HashMap::new(),
            leader_epoch_ranges: HashMap::new(),
            node_api_keys: HashMap::new(),
            learned_broker_keys: HashMap::new(),
            fetch_throttles: HashMap::new(),
            fetch_sessions: HashMap::new(),
            fetch_plan: HashMap::new(),
            throttle_metrics: crate::metrics::ThrottleTracker::default(),
            assigned: Vec::new(),
            cursor_index: None,
            cursor_slots: None,
            assigned_topic_ids: HashMap::new(),
            fetched_epochs: Vec::new(),
            fetch_rollback: Vec::new(),
            preferred: PartitionMap::new(),
            paused: PartitionMap::new(),
            pending: PendingRecords::new(),
            retained: PartitionMap::new(),
            retained_bytes: 0,
            buffered_bytes: 0,
            aborted: PartitionMap::new(),
            m_fetch_rounds: AtomicU64::new(0),
            m_records: AtomicU64::new(0),
            m_bytes: AtomicU64::new(0),
            m_errors: AtomicU64::new(0),
            m_reconnects: AtomicU64::new(0),
            wakeup: Arc::new(AtomicBool::new(false)),
            wakeup_tx: watch::channel(false).0,
            telemetry_version: None,
            client_instance_id: None,
            m_fetch_latency: crate::metrics::LatencyTracker::new(),
            topic_metrics: HashMap::new(),
            fetch_return_totals: HashMap::new(),
            fetch_completed: PartitionMap::new(),
            last_fetch_records: 0,
            spare_fetch_records: Vec::new(),
            spare_replies: Vec::new(),
            spare_decoded: Vec::new(),
            spare_leaders: Vec::new(),
            spare_connected: Vec::new(),
            rack_id,
            spare_fetch_topics: Vec::new(),
            metadata_topics: Vec::new(),
            epoch_topics: Vec::new(),
            epoch_fetched: Vec::new(),
            reconnect_fails: HashMap::new(),
            inflight_fetches: None,
            inflight_nodes: HashSet::new(),
            inflight_fetch_tasks: Vec::new(),
            ahead: ahead::FetchAhead::default(),
        }
    }

    pub(super) fn apply_bootstrap_versions(&mut self, resp: ApiVersionsResponse) -> Result<()> {
        let metadata_version = resp
            .api_version(METADATA)
            .and_then(|v| pick_version(v.min_version, v.max_version, 0, 13))
            .ok_or_else(|| Error::Unsupported("broker does not support Metadata".into()))?;
        let telemetry_version = resp
            .api_version(GET_TELEMETRY_SUBSCRIPTIONS)
            .and_then(|v| pick_version(v.min_version, v.max_version, 0, 0));
        self.metadata_version = metadata_version;
        self.telemetry_version = telemetry_version;
        self.versions = resp.api_keys.into_iter().map(|v| (v.api_key, v)).collect();
        Ok(())
    }

    pub(super) async fn reconnect_bootstrap(&mut self, deadline: Instant) -> Result<()> {
        let nodes: Vec<i32> = self.conns.keys().copied().collect();
        for node in nodes {
            self.drop_node(node).await;
        }
        let addr = self.conn.addr().to_string();
        let (conn, resp) = self.open_leader_socket(&addr, deadline).await?;
        self.apply_bootstrap_versions(resp)?;
        Self::retire_consumer_socket(&mut self.conn).await;
        self.conn = conn;
        self.list_offsets_ranges.clear();
        self.leader_epoch_ranges.clear();
        // Dedicated sockets were dropped above, and this bootstrap socket is new.
        // An incremental fetch session belongs to the previous connection.
        for session in self.fetch_sessions.values_mut() {
            session.reset();
        }
        Ok(())
    }

    pub(crate) async fn drop_node(&mut self, node: i32) {
        if let Some(mut conn) = self.conns.remove(&node) {
            conn.close();
            conn.release_if_closed().await;
        }
    }

    /// Shut a consumer socket down before another connection replaces it.
    ///
    /// Assignment drops the previous connection. The idle watch is aborted with
    /// that drop, so the broker stays in its read until the watch is scheduled.
    pub(super) async fn retire_consumer_socket(conn: &mut BrokerConn) {
        conn.close();
        conn.release_if_closed().await;
    }

    pub(super) async fn connect_node(&mut self, node: i32, deadline: Instant) -> Result<()> {
        self.connect_node_inner(node, true, deadline).await
    }

    /// Connection that speaks to `node`: the dedicated socket, or the bootstrap
    /// socket when one-node fetch is already using it.
    pub(super) fn broker_conn_mut(&mut self, node: i32) -> Result<&mut crate::net::BrokerConn> {
        if self.conns.contains_key(&node) {
            return self
                .conns
                .get_mut(&node)
                .ok_or_else(|| Error::protocol("missing broker conn"));
        }
        let same_broker = self
            .cluster
            .brokers
            .get(&node)
            .is_some_and(|addr| addr == self.conn.addr());
        if same_broker && !self.conn.is_closed() {
            return Ok(&mut self.conn);
        }
        Err(Error::protocol("missing broker conn"))
    }

    pub(super) fn reset_fetch_sessions_using_bootstrap(&mut self) {
        let bootstrap = self.conn.addr().to_string();
        let nodes: Vec<i32> = self
            .cluster
            .brokers
            .iter()
            .filter(|(_, addr)| *addr == &bootstrap)
            .map(|(node, _)| *node)
            .collect();
        for node in nodes {
            if self.conns.contains_key(&node) {
                continue;
            }
            if let Some(session) = self.fetch_sessions.get_mut(&node) {
                session.reset();
            }
        }
    }

    pub(super) async fn drop_broker_conn(&mut self, node: i32) {
        let used_bootstrap = !self.conns.contains_key(&node)
            && self
                .cluster
                .brokers
                .get(&node)
                .is_some_and(|addr| addr == self.conn.addr());
        if let Some(mut conn) = self.conns.remove(&node) {
            conn.close();
            conn.release_if_closed().await;
        }
        let _ = self.list_offsets_ranges.remove(&node);
        let _ = self.leader_epoch_ranges.remove(&node);
        if used_bootstrap {
            self.conn.close();
            self.conn.release_if_closed().await;
        }
    }

    pub(super) async fn connect_node_inner(
        &mut self,
        node: i32,
        reuse_bootstrap: bool,
        deadline: Instant,
    ) -> Result<()> {
        let connected = async {
            if self
                .conns
                .get(&node)
                .is_some_and(|c| c.idle_expired(self.cfg.connections_max_idle))
            {
                self.drop_node(node).await;
                let _ = self.list_offsets_ranges.remove(&node);
                let _ = self.leader_epoch_ranges.remove(&node);
                if let Some(session) = self.fetch_sessions.get_mut(&node) {
                    session.reset();
                }
            }
            if self.conns.contains_key(&node) {
                return Ok(());
            }
            // The one-node leader is the bootstrap socket, which is not stored in
            // `conns`. Match that address without copying it. A dial still copies
            // the address it has to keep across the handshake.
            enum CachedBroker {
                Missing,
                Bootstrap,
                Other,
            }
            let known = match self.cluster.brokers.get(&node) {
                None => CachedBroker::Missing,
                Some(addr)
                    if reuse_bootstrap
                        && self.conn.fetch_version() >= 0
                        && addr == self.conn.addr() =>
                {
                    CachedBroker::Bootstrap
                }
                Some(_) => CachedBroker::Other,
            };
            if matches!(known, CachedBroker::Missing) {
                return Err(Error::protocol(format!("unknown broker {node}")));
            }
            if matches!(known, CachedBroker::Bootstrap) {
                if self.conn.idle_expired(self.cfg.connections_max_idle) {
                    if let Some(session) = self.fetch_sessions.get_mut(&node) {
                        session.reset();
                    }
                    let addr = self
                        .cluster
                        .brokers
                        .get(&node)
                        .cloned()
                        .ok_or_else(|| Error::protocol(format!("unknown broker {node}")))?;
                    let (conn, versions) = if self.versions.is_empty() {
                        self.open_node_conn_until(&addr, deadline).await?
                    } else {
                        self.open_leader_socket(&addr, deadline).await?
                    };
                    self.apply_bootstrap_versions(versions)?;
                    Self::retire_consumer_socket(&mut self.conn).await;
                    self.conn = conn;
                }
                return Ok(());
            }
            let addr = self
                .cluster
                .brokers
                .get(&node)
                .cloned()
                .ok_or_else(|| Error::protocol(format!("unknown broker {node}")))?;
            if let Some(session) = self.fetch_sessions.get_mut(&node) {
                session.reset();
            }
            loop {
                if self.woken() {
                    return Err(Error::Wakeup);
                }
                let fails = self.reconnect_fails.get(&node).copied().unwrap_or(0);
                self.sleep_reconnect_backoff(fails, deadline).await?;
                if Instant::now() >= deadline {
                    return Err(Error::Timeout);
                }
                let opened = self.open_node_or_remembered(node, &addr, deadline).await;
                match opened {
                    Ok((conn, versions)) => {
                        let _ = self.reconnect_fails.remove(&node);
                        self.remember_opened_conn(node, conn, &versions);
                        return Ok(());
                    }
                    Err(e) if e.is_retriable() => {
                        self.note_reconnect_failure(node);
                        if Instant::now() >= deadline {
                            return Err(Error::Timeout);
                        }
                    }
                    Err(e) => {
                        self.note_reconnect_failure(node);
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

    /// Dial, negotiate, and authenticate inside `deadline`.
    async fn open_node_conn_until(
        &self,
        addr: &str,
        deadline: Instant,
    ) -> Result<(BrokerConn, ApiVersionsResponse)> {
        Self::open_fetch_conn(
            addr,
            &self.cfg.client_id,
            self.cfg.connect_timeout,
            self.cfg.tls.as_ref(),
            self.cfg.sasl_plain.as_ref(),
            self.cfg.sasl_scram.as_ref(),
            self.cfg.sasl_scram_sha512.as_ref(),
            self.cfg.sasl_oauthbearer.as_deref(),
            self.cfg.sasl_oauthbearer_oidc.as_ref(),
            deadline,
        )
        .await
    }

    /// How many leader handshakes a multi-broker fetch may open at once.
    pub(super) const FETCH_DIAL_PARALLELISM: usize = 8;

    #[expect(
        clippy::too_many_arguments,
        reason = "a leader dial carries the shared SASL and TLS settings"
    )]
    pub(crate) async fn open_fetch_conn(
        addr: &str,
        client_id: &str,
        connect_timeout: Duration,
        tls: Option<&crate::net::TlsConfig>,
        sasl_plain: Option<&(String, String)>,
        sasl_scram: Option<&(String, String)>,
        sasl_scram_sha512: Option<&(String, String)>,
        sasl_oauthbearer: Option<&str>,
        sasl_oauthbearer_oidc: Option<&crate::OidcConfig>,
        deadline: Instant,
    ) -> Result<(BrokerConn, ApiVersionsResponse)> {
        let opened = async {
            let remaining = startup_remaining(deadline)?;
            let mut conn = tokio::time::timeout(
                remaining,
                BrokerConn::connect_tls(addr, client_id, connect_timeout.min(remaining), tls),
            )
            .await
            .map_err(|_| Error::Timeout)??;
            let handshake = PendingConsumerHandshake::new(&mut conn);
            let remaining = startup_remaining(deadline)?;
            let versions_resp = tokio::time::timeout(
                remaining,
                crate::protocol::api::negotiate_api_versions(handshake.conn, remaining),
            )
            .await
            .map_err(|_| Error::Timeout)??;
            configure_fetch_conn(handshake.conn, &versions_resp);
            let remaining = startup_remaining(deadline)?;
            tokio::time::timeout(
                remaining,
                sasl::authenticate(
                    handshake.conn,
                    sasl_plain,
                    sasl_scram,
                    sasl_scram_sha512,
                    sasl_oauthbearer,
                    sasl_oauthbearer_oidc,
                    remaining,
                ),
            )
            .await
            .map_err(|_| Error::Timeout)??;
            handshake.complete();
            Ok((conn, versions_resp))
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

    /// Open a leader socket and negotiate the versions it supports.
    pub(crate) async fn open_leader_socket(
        &self,
        addr: &str,
        deadline: Instant,
    ) -> Result<(BrokerConn, ApiVersionsResponse)> {
        if let Some(keys) = self.learned_keys_for(addr) {
            return Self::open_fetch_conn_known(
                addr,
                &self.cfg.client_id,
                self.cfg.connect_timeout,
                self.cfg.tls.as_ref(),
                self.cfg.sasl_plain.as_ref(),
                self.cfg.sasl_scram.as_ref(),
                self.cfg.sasl_scram_sha512.as_ref(),
                self.cfg.sasl_oauthbearer.as_deref(),
                self.cfg.sasl_oauthbearer_oidc.as_ref(),
                &keys,
                deadline,
            )
            .await;
        }
        if addr == self.conn.addr() && !self.versions.is_empty() {
            let keys: Vec<ApiVersion> = self.versions.values().cloned().collect();
            return Self::open_fetch_conn_known(
                addr,
                &self.cfg.client_id,
                self.cfg.connect_timeout,
                self.cfg.tls.as_ref(),
                self.cfg.sasl_plain.as_ref(),
                self.cfg.sasl_scram.as_ref(),
                self.cfg.sasl_scram_sha512.as_ref(),
                self.cfg.sasl_oauthbearer.as_deref(),
                self.cfg.sasl_oauthbearer_oidc.as_ref(),
                &keys,
                deadline,
            )
            .await;
        }
        Self::open_fetch_conn(
            addr,
            &self.cfg.client_id,
            self.cfg.connect_timeout,
            self.cfg.tls.as_ref(),
            self.cfg.sasl_plain.as_ref(),
            self.cfg.sasl_scram.as_ref(),
            self.cfg.sasl_scram_sha512.as_ref(),
            self.cfg.sasl_oauthbearer.as_deref(),
            self.cfg.sasl_oauthbearer_oidc.as_ref(),
            deadline,
        )
        .await
    }

    /// Negotiate versions for the newly opened socket, even for a known address.
    #[expect(
        clippy::too_many_arguments,
        reason = "a leader dial carries the shared SASL and TLS settings"
    )]
    pub(crate) async fn open_fetch_conn_known(
        addr: &str,
        client_id: &str,
        connect_timeout: Duration,
        tls: Option<&crate::net::TlsConfig>,
        sasl_plain: Option<&(String, String)>,
        sasl_scram: Option<&(String, String)>,
        sasl_scram_sha512: Option<&(String, String)>,
        sasl_oauthbearer: Option<&str>,
        sasl_oauthbearer_oidc: Option<&crate::OidcConfig>,
        _keys: &[ApiVersion],
        deadline: Instant,
    ) -> Result<(BrokerConn, ApiVersionsResponse)> {
        Self::open_fetch_conn(
            addr,
            client_id,
            connect_timeout,
            tls,
            sasl_plain,
            sasl_scram,
            sasl_scram_sha512,
            sasl_oauthbearer,
            sasl_oauthbearer_oidc,
            deadline,
        )
        .await
    }

    /// One dial for a rack replica. A refusal must leave time to fetch from the leader.
    pub(super) async fn connect_preferred_once(
        &mut self,
        node: i32,
        deadline: Instant,
    ) -> Result<()> {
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
            return Ok(());
        }
        let addr = self
            .cluster
            .brokers
            .get(&node)
            .cloned()
            .ok_or_else(|| Error::protocol(format!("unknown broker {node}")))?;
        if self.conn.fetch_version() >= 0 && addr == self.conn.addr() {
            return self.connect_node(node, deadline).await;
        }
        if let Some(session) = self.fetch_sessions.get_mut(&node) {
            session.reset();
        }
        if Instant::now() >= deadline {
            return Err(Error::Timeout);
        }
        match self.open_node_or_remembered(node, &addr, deadline).await {
            Ok((conn, versions)) => {
                let _ = self.reconnect_fails.remove(&node);
                self.remember_opened_conn(node, conn, &versions);
                Ok(())
            }
            Err(error) => {
                self.note_reconnect_failure(node);
                Err(error)
            }
        }
    }

    pub(super) fn remember_opened_conn(
        &mut self,
        node: i32,
        conn: BrokerConn,
        versions: &ApiVersionsResponse,
    ) {
        Self::store_api_range(
            &mut self.list_offsets_ranges,
            node,
            versions.api_version(LIST_OFFSETS),
        );
        Self::store_api_range(
            &mut self.leader_epoch_ranges,
            node,
            versions.api_version(OFFSET_FOR_LEADER_EPOCH),
        );
        let _previous = self.conns.insert(node, conn);
        let _previous_keys = self.node_api_keys.insert(node, versions.api_keys.clone());
    }

    /// Open a leader socket and negotiate its current versions.
    async fn open_node_or_remembered(
        &self,
        node: i32,
        addr: &str,
        deadline: Instant,
    ) -> Result<(BrokerConn, ApiVersionsResponse)> {
        if addr == self.conn.addr() && !self.versions.is_empty() {
            return self.open_leader_socket(addr, deadline).await;
        }
        if let Some(keys) = self.learned_keys_for(addr) {
            return Self::open_fetch_conn_known(
                addr,
                &self.cfg.client_id,
                self.cfg.connect_timeout,
                self.cfg.tls.as_ref(),
                self.cfg.sasl_plain.as_ref(),
                self.cfg.sasl_scram.as_ref(),
                self.cfg.sasl_scram_sha512.as_ref(),
                self.cfg.sasl_oauthbearer.as_deref(),
                self.cfg.sasl_oauthbearer_oidc.as_ref(),
                &keys,
                deadline,
            )
            .await;
        }
        if let Some(keys) = self.node_api_keys.get(&node) {
            return Self::open_fetch_conn_known(
                addr,
                &self.cfg.client_id,
                self.cfg.connect_timeout,
                self.cfg.tls.as_ref(),
                self.cfg.sasl_plain.as_ref(),
                self.cfg.sasl_scram.as_ref(),
                self.cfg.sasl_scram_sha512.as_ref(),
                self.cfg.sasl_oauthbearer.as_deref(),
                self.cfg.sasl_oauthbearer_oidc.as_ref(),
                keys,
                deadline,
            )
            .await;
        }
        self.open_node_conn_until(addr, deadline).await
    }

    fn store_api_range(
        ranges: &mut HashMap<i32, (i16, i16)>,
        node: i32,
        version: Option<&ApiVersion>,
    ) {
        match version {
            Some(range) => {
                let _previous = ranges.insert(node, (range.min_version, range.max_version));
            }
            None => {
                let _previous = ranges.remove(&node);
            }
        }
    }

    pub(super) fn note_reconnect_failure(&mut self, node: i32) {
        let _fails = crate::config::bump_reconnect_fails(&mut self.reconnect_fails, node);
        let _ = self.m_reconnects.fetch_add(1, Ordering::Relaxed);
    }

    /// Wait [`ConsumerConfig::reconnect_backoff`] unless a wakeup arrives.
    async fn sleep_reconnect_backoff(&self, fails: u32, deadline: Instant) -> Result<()> {
        if self.woken() {
            return Err(Error::Wakeup);
        }
        let delay = crate::config::reconnect_backoff_delay(
            self.cfg.reconnect_backoff,
            self.cfg.reconnect_backoff_max,
            fails,
        );
        if delay.is_zero() {
            return Ok(());
        }
        let now = Instant::now();
        if now >= deadline {
            return Ok(());
        }
        let rest = delay.min(deadline.saturating_duration_since(now));
        let mut rx = self.wakeup_tx.subscribe();
        tokio::select! {
            biased;
            result = rx.wait_for(|on| *on) => {
                drop(result);
                Err(Error::Wakeup)
            }
            _ = tokio::time::sleep(rest) => Ok(())
        }
    }

    /// Read muted leader sockets until one closes.
    ///
    /// The sockets stay in the consumer map. Cancelling this wait, which is
    /// how a quota sleep ends, must not drop a leader that is still up.
    /// A queued response does not count as a close.
    pub(super) async fn watch_muted_fetch_sockets(&mut self, nodes: &[i32]) -> bool {
        if nodes.is_empty() {
            std::future::pending::<()>().await;
            return false;
        }
        loop {
            let mut watched = false;
            for &node in nodes {
                if self.conns.contains_key(&node) {
                    watched = true;
                    let closed = {
                        let Some(conn) = self.conns.get_mut(&node) else {
                            continue;
                        };
                        tokio::select! {
                            biased;
                            _ = conn.peer_left() => true,
                            _ = tokio::time::sleep(Duration::from_millis(50)) => false,
                        }
                    };
                    if closed {
                        let _ = self.conns.remove(&node);
                        return true;
                    }
                    continue;
                }
                let bootstrap = self
                    .cluster
                    .brokers
                    .get(&node)
                    .is_some_and(|addr| addr == self.conn.addr());
                if !bootstrap {
                    continue;
                }
                watched = true;
                let closed = if self.conn.is_closed() {
                    self.conn.release_if_closed().await;
                    true
                } else {
                    tokio::select! {
                        biased;
                        _ = self.conn.peer_left() => true,
                        _ = tokio::time::sleep(Duration::from_millis(50)) => false,
                    }
                };
                if !closed {
                    continue;
                }
                let addr = self.conn.addr().to_string();
                let fails = self.reconnect_fails.get(&node).copied().unwrap_or(0);
                let backoff = crate::config::reconnect_backoff_delay(
                    self.cfg.reconnect_backoff,
                    self.cfg.reconnect_backoff_max,
                    fails,
                );
                if !backoff.is_zero() {
                    tokio::time::sleep(backoff).await;
                }
                let dial_deadline = Instant::now() + self.cfg.connect_timeout;
                if let Ok((conn, versions)) = self.open_leader_socket(&addr, dial_deadline).await {
                    if self.apply_bootstrap_versions(versions).is_err() {
                        self.conn.close();
                        self.note_reconnect_failure(node);
                        return true;
                    }
                    self.conn = conn;
                    let _previous = self.reconnect_fails.remove(&node);
                    self.reset_fetch_sessions_using_bootstrap();
                } else {
                    self.conn.close();
                    self.note_reconnect_failure(node);
                }
                return true;
            }
            if !watched {
                std::future::pending::<()>().await;
                return false;
            }
        }
    }

    /// Negotiated ApiVersions for this connection.
    pub fn versions(&self) -> &HashMap<i16, ApiVersion> {
        &self.versions
    }

    #[expect(
        dead_code,
        reason = "callers that already hold a Consumer use this to hop FindCoordinator"
    )]
    pub(crate) fn conn_mut(&mut self) -> &mut BrokerConn {
        &mut self.conn
    }
}

#[cfg(test)]
mod tests;
