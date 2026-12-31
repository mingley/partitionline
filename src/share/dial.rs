//! Opening several leader connections at once, without blocking a poll.

use super::connection::{retire_share_socket, ShareNodeConnection};
use super::fetch::finish_aborted_join_set;
use super::leader_plan::{share_node_addresses, share_nodes_for};
use super::versions::{
    spoken_share_acknowledge, spoken_share_fetch, SHARE_ACKNOWLEDGE_RUNTIME_MAX_VERSION,
    SHARE_FETCH_RUNTIME_MAX_VERSION,
};
use super::ShareGroup;
use crate::consumer::Consumer;
use crate::error::{Error, Result};
use crate::net::BrokerConn;
use crate::protocol::api_keys::{pick_version, SHARE_ACKNOWLEDGE, SHARE_FETCH};
use std::collections::HashMap;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::Arc;
use std::time::{Duration, Instant};
use tokio::sync::watch;

pub(super) struct ShareDialConfig {
    client_id: String,
    connect_timeout: Duration,
    tls: Option<crate::net::TlsConfig>,
    sasl_plain: Option<(String, String)>,
    sasl_scram: Option<(String, String)>,
    sasl_scram_sha512: Option<(String, String)>,
    sasl_oauthbearer: Option<String>,
    sasl_oauthbearer_oidc: Option<crate::OidcConfig>,
    bootstrap_addr: String,
    known_keys: Vec<crate::protocol::api::ApiVersion>,
    /// Versions already learned for each share leader.
    node_keys: HashMap<i32, Vec<crate::protocol::api::ApiVersion>>,
    /// Versions learned for a broker address, including sibling bootstraps.
    addr_keys: HashMap<String, Vec<crate::protocol::api::ApiVersion>>,
    coord_addr: String,
    coord_keys: Vec<crate::protocol::api::ApiVersion>,
}

type ShareDialAttempt = (
    i32,
    String,
    Result<(BrokerConn, crate::protocol::api::ApiVersionsResponse)>,
);

enum ShareDialEvent {
    Joined(Box<Option<std::result::Result<ShareDialAttempt, tokio::task::JoinError>>>),
    Wake,
    Timeout,
    WatchClosed,
}

fn push_opened_share_dial(
    opened: &mut Vec<OpenedShareDial>,
    node: i32,
    addr: String,
    conn: BrokerConn,
    versions: crate::protocol::api::ApiVersionsResponse,
) {
    let fetch_version = versions
        .api_version(SHARE_FETCH)
        .and_then(|version| {
            pick_version(
                version.min_version,
                version.max_version,
                0,
                SHARE_FETCH_RUNTIME_MAX_VERSION,
            )
        })
        .unwrap_or(-1);
    let acknowledge_version = versions
        .api_version(SHARE_ACKNOWLEDGE)
        .and_then(|version| {
            pick_version(
                version.min_version,
                version.max_version,
                0,
                SHARE_ACKNOWLEDGE_RUNTIME_MAX_VERSION,
            )
        })
        .unwrap_or(-1);
    opened.push(OpenedShareDial {
        node,
        addr,
        conn,
        fetch_version,
        acknowledge_version,
        keys: versions.api_keys,
    });
}

pub(super) struct OpenedShareDial {
    node: i32,
    addr: String,
    conn: BrokerConn,
    fetch_version: i16,
    acknowledge_version: i16,
    keys: Vec<crate::protocol::api::ApiVersion>,
}

impl ShareGroup {
    /// Open missing share-leader sockets together. Failures stay for the
    /// per-node lookup, which reports them on the same deadline.
    pub(super) fn cached_share_nodes(&self) -> Vec<i32> {
        share_nodes_for(&self.assigned, &self.consumer.cluster().leaders)
    }

    pub(super) async fn share_dial_targets(&mut self, nodes: &[i32]) -> Vec<(i32, String)> {
        let leaders = share_node_addresses(nodes, &self.assigned, |topic, part| {
            self.consumer.leader_of(topic, part).ok()
        });
        let mut dials = Vec::new();
        for &node in nodes {
            if self
                .share_conns
                .get(&node)
                .is_some_and(|peer| peer.conn.is_closed())
            {
                self.reset_node_session(node).await;
            } else if self
                .share_conns
                .get(&node)
                .is_some_and(|peer| peer.conn.idle_expired(self.cfg.connections_max_idle))
            {
                if let Some(peer) = self.share_conns.remove(&node) {
                    retire_share_socket(peer).await;
                }
            }
            if self.share_conns.contains_key(&node) {
                continue;
            }
            let Some(addr) = leaders
                .get(&node)
                .cloned()
                .or_else(|| self.share_addresses.get(&node).cloned())
            else {
                continue;
            };
            dials.push((node, addr));
        }
        dials
    }

    pub(super) fn share_dial_config(&self) -> ShareDialConfig {
        ShareDialConfig {
            client_id: self.cfg.client_id.clone(),
            connect_timeout: self.cfg.connect_timeout,
            tls: self.cfg.tls.clone(),
            sasl_plain: self.cfg.sasl_plain.clone(),
            sasl_scram: self.cfg.sasl_scram.clone(),
            sasl_scram_sha512: self.cfg.sasl_scram_sha512.clone(),
            sasl_oauthbearer: self.cfg.sasl_oauthbearer.clone(),
            sasl_oauthbearer_oidc: self.cfg.sasl_oauthbearer_oidc.clone(),
            bootstrap_addr: self.consumer.bootstrap_addr().to_string(),
            known_keys: self.consumer.copy_api_keys(),
            node_keys: self.share_api_keys.clone(),
            addr_keys: self.consumer.copy_learned_broker_keys(),
            coord_addr: self.coord_addr.clone(),
            coord_keys: self.coord_keys.clone(),
        }
    }

    pub(super) async fn open_share_dials(
        cfg: ShareDialConfig,
        dials: Vec<(i32, String)>,
        deadline: Instant,
        wakeup: Arc<AtomicBool>,
        mut wakeup_rx: watch::Receiver<bool>,
    ) -> Vec<OpenedShareDial> {
        if dials.is_empty() || Instant::now() >= deadline {
            return Vec::new();
        }
        let mut waiting = dials.into_iter();
        let mut inflight = tokio::task::JoinSet::<ShareDialAttempt>::new();
        let spawn =
            |inflight: &mut tokio::task::JoinSet<ShareDialAttempt>, node: i32, addr: String| {
                let cfg = ShareDialConfig {
                    client_id: cfg.client_id.clone(),
                    connect_timeout: cfg.connect_timeout,
                    tls: cfg.tls.clone(),
                    sasl_plain: cfg.sasl_plain.clone(),
                    sasl_scram: cfg.sasl_scram.clone(),
                    sasl_scram_sha512: cfg.sasl_scram_sha512.clone(),
                    sasl_oauthbearer: cfg.sasl_oauthbearer.clone(),
                    sasl_oauthbearer_oidc: cfg.sasl_oauthbearer_oidc.clone(),
                    bootstrap_addr: cfg.bootstrap_addr.clone(),
                    known_keys: cfg.known_keys.clone(),
                    node_keys: cfg.node_keys.clone(),
                    addr_keys: cfg.addr_keys.clone(),
                    coord_addr: cfg.coord_addr.clone(),
                    coord_keys: cfg.coord_keys.clone(),
                };
                let addr_for_task = addr.clone();
                let reused = if addr_for_task == cfg.bootstrap_addr && !cfg.known_keys.is_empty() {
                    Some(cfg.known_keys.clone())
                } else if addr_for_task == cfg.coord_addr && !cfg.coord_keys.is_empty() {
                    Some(cfg.coord_keys.clone())
                } else if let Some(keys) = cfg.addr_keys.get(&addr_for_task).cloned() {
                    Some(keys)
                } else {
                    cfg.node_keys.get(&node).cloned()
                };
                let _ = inflight.spawn(async move {
                    let result = if let Some(keys) = reused {
                        Consumer::open_fetch_conn_known(
                            &addr_for_task,
                            &cfg.client_id,
                            cfg.connect_timeout,
                            cfg.tls.as_ref(),
                            cfg.sasl_plain.as_ref(),
                            cfg.sasl_scram.as_ref(),
                            cfg.sasl_scram_sha512.as_ref(),
                            cfg.sasl_oauthbearer.as_deref(),
                            cfg.sasl_oauthbearer_oidc.as_ref(),
                            &keys,
                            deadline,
                        )
                        .await
                    } else {
                        Consumer::open_fetch_conn(
                            &addr_for_task,
                            &cfg.client_id,
                            cfg.connect_timeout,
                            cfg.tls.as_ref(),
                            cfg.sasl_plain.as_ref(),
                            cfg.sasl_scram.as_ref(),
                            cfg.sasl_scram_sha512.as_ref(),
                            cfg.sasl_oauthbearer.as_deref(),
                            cfg.sasl_oauthbearer_oidc.as_ref(),
                            deadline,
                        )
                        .await
                    };
                    (node, addr, result)
                });
            };
        while inflight.len() < 8 {
            let Some((node, addr)) = waiting.next() else {
                break;
            };
            spawn(&mut inflight, node, addr);
        }
        let mut opened = Vec::new();
        let mut watch_live = true;
        while !inflight.is_empty() {
            if wakeup.load(Ordering::SeqCst) || Instant::now() >= deadline {
                Self::drain_completed_share_dials(&mut inflight, &mut opened).await;
                finish_aborted_join_set(std::mem::take(&mut inflight), Instant::now()).await;
                break;
            }
            let rest = deadline.saturating_duration_since(Instant::now());
            let event = tokio::select! {
                biased;
                joined = inflight.join_next() => ShareDialEvent::Joined(Box::new(joined)),
                result = wakeup_rx.wait_for(|on| *on), if watch_live => {
                    match result {
                        Ok(flag) => {
                            drop(flag);
                            ShareDialEvent::Wake
                        }
                        Err(_) => ShareDialEvent::WatchClosed,
                    }
                }
                () = tokio::time::sleep(rest) => ShareDialEvent::Timeout,
            };
            let joined = match event {
                ShareDialEvent::Joined(joined) => *joined,
                ShareDialEvent::WatchClosed => {
                    watch_live = false;
                    continue;
                }
                ShareDialEvent::Wake | ShareDialEvent::Timeout => {
                    Self::drain_completed_share_dials(&mut inflight, &mut opened).await;
                    finish_aborted_join_set(std::mem::take(&mut inflight), Instant::now()).await;
                    break;
                }
            };
            let Some(Ok((node, addr, result))) = joined else {
                break;
            };
            if let Ok((conn, versions)) = result {
                push_opened_share_dial(&mut opened, node, addr, conn, versions);
            }
            while inflight.len() < 8 {
                let Some((node, addr)) = waiting.next() else {
                    break;
                };
                spawn(&mut inflight, node, addr);
            }
        }
        opened
    }

    /// Keep share-leader sockets that already finished before the rest of the wave is aborted.
    async fn drain_completed_share_dials(
        inflight: &mut tokio::task::JoinSet<ShareDialAttempt>,
        opened: &mut Vec<OpenedShareDial>,
    ) {
        Self::keep_completed_share_dials(inflight, opened);
        if !inflight.is_empty() {
            tokio::task::yield_now().await;
            Self::keep_completed_share_dials(inflight, opened);
        }
        if !inflight.is_empty() {
            tokio::time::sleep(Duration::from_millis(2)).await;
            Self::keep_completed_share_dials(inflight, opened);
        }
    }

    fn keep_completed_share_dials(
        inflight: &mut tokio::task::JoinSet<ShareDialAttempt>,
        opened: &mut Vec<OpenedShareDial>,
    ) {
        while let Some(joined) = inflight.try_join_next() {
            let Ok((node, addr, Ok((conn, versions)))) = joined else {
                continue;
            };
            push_opened_share_dial(opened, node, addr, conn, versions);
        }
    }

    pub(super) fn store_opened_share_dials(&mut self, opened: Vec<OpenedShareDial>) {
        for dial in opened {
            let _ = self.share_addresses.insert(dial.node, dial.addr);
            let _stored = self.share_api_keys.insert(dial.node, dial.keys);
            let _ = self.share_conns.insert(
                dial.node,
                ShareNodeConnection {
                    conn: dial.conn,
                    fetch_version: dial.fetch_version,
                    acknowledge_version: dial.acknowledge_version,
                },
            );
        }
    }

    pub(super) async fn warm_share_leaders(&mut self, nodes: &[i32], deadline: Instant) {
        let dials = self.share_dial_targets(nodes).await;
        let wakeup = self.consumer.wakeup_flag();
        let wakeup_rx = self.consumer.subscribe_wakeup();
        let opened =
            Self::open_share_dials(self.share_dial_config(), dials, deadline, wakeup, wakeup_rx)
                .await;
        self.store_opened_share_dials(opened);
    }

    pub(super) async fn node_share_version_until(
        &mut self,
        node: i32,
        api: i16,
        deadline: Instant,
        leaders: Option<&HashMap<i32, String>>,
    ) -> Result<i16> {
        // A failed handshake drops its socket in this call. Yield so the
        // broker observes that close before the error returns.
        let resolved = async {
            if self
                .share_conns
                .get(&node)
                .is_some_and(|peer| peer.conn.is_closed())
            {
                self.reset_node_session(node).await;
            } else if self
                .share_conns
                .get(&node)
                .is_some_and(|peer| peer.conn.idle_expired(self.cfg.connections_max_idle))
            {
                // A clean idle reconnect preserves broker-side member/session state.
                // Cancelled or failed roundtrips instead invalidate ambiguous locks.
                if let Some(peer) = self.share_conns.remove(&node) {
                    retire_share_socket(peer).await;
                }
            }
            if let std::collections::hash_map::Entry::Vacant(entry) = self.share_conns.entry(node) {
                let scanned = if leaders.is_none() {
                    self.assigned.iter().find_map(|(topic, part)| {
                        self.consumer
                            .leader_of(topic, *part)
                            .ok()
                            .filter(|(id, _)| *id == node)
                            .map(|(_, addr)| addr)
                    })
                } else {
                    None
                };
                let addr = leaders
                    .and_then(|leaders| leaders.get(&node).cloned())
                    .or(scanned)
                    .or_else(|| self.share_addresses.get(&node).cloned())
                    .ok_or_else(|| Error::protocol(format!("unknown share broker {node}")))?;
                let rest = deadline.saturating_duration_since(Instant::now());
                if rest.is_zero() {
                    return Err(Error::Timeout);
                }
                let reuse = addr == self.consumer.bootstrap_addr() && self.consumer.has_api_keys();
                let remembered = if reuse {
                    None
                } else if addr == self.coord_addr && !self.coord_keys.is_empty() {
                    Some(self.coord_keys.clone())
                } else if let Some(keys) = self.consumer.learned_keys_for(&addr) {
                    Some(keys)
                } else {
                    self.share_api_keys.get(&node).cloned()
                };
                let (conn, versions) = if reuse {
                    self.consumer.open_leader_socket(&addr, deadline).await?
                } else if let Some(keys) = remembered {
                    Consumer::open_fetch_conn_known(
                        &addr,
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
                    .await?
                } else {
                    Consumer::open_fetch_conn(
                        &addr,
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
                    .await?
                };
                let fetch_version = versions
                    .api_version(SHARE_FETCH)
                    .and_then(|v| {
                        pick_version(
                            v.min_version,
                            v.max_version,
                            0,
                            SHARE_FETCH_RUNTIME_MAX_VERSION,
                        )
                    })
                    .unwrap_or(-1);
                let acknowledge_version = versions
                    .api_version(SHARE_ACKNOWLEDGE)
                    .and_then(|v| {
                        pick_version(
                            v.min_version,
                            v.max_version,
                            0,
                            SHARE_ACKNOWLEDGE_RUNTIME_MAX_VERSION,
                        )
                    })
                    .unwrap_or(-1);
                let _stored = self.share_api_keys.insert(node, versions.api_keys);
                let _ = self.share_addresses.insert(node, addr);
                let _ = entry.insert(ShareNodeConnection {
                    conn,
                    fetch_version,
                    acknowledge_version,
                });
            }
            let peer = self
                .share_conns
                .get(&node)
                .ok_or_else(|| Error::protocol("missing share peer"))?;
            if api == SHARE_FETCH {
                // Do not acquire records on a peer whose locks cannot be acknowledged.
                let _ = spoken_share_acknowledge(peer.acknowledge_version)?;
                spoken_share_fetch(peer.fetch_version)
            } else {
                spoken_share_acknowledge(peer.acknowledge_version)
            }
        }
        .await;
        if resolved.is_err() {
            crate::net::settle_closed_socket().await;
        } else {
            for _ in 0..8 {
                tokio::task::yield_now().await;
            }
        }
        resolved
    }

    pub(super) fn note_share_redial(&mut self, node: i32) {
        if node < 0 || !self.share_redial_seen.insert(node) {
            return;
        }
        self.share_redial_nodes.push(node);
    }
}

#[cfg(test)]
mod stop_tests;
