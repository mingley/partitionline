//! Leader connections and share sessions.

use super::acquisition::{acquisition_at, retain_pending_share, retain_topic_runs};
use super::types::ShareRequestMetadata;
use super::ShareGroup;
use crate::error::{Error, Result};
use crate::net::BrokerConn;
use std::collections::HashMap;
use std::time::{Duration, Instant};

pub(super) struct ShareNodeConnection {
    pub(super) conn: BrokerConn,
    pub(super) fetch_version: i16,
    pub(super) acknowledge_version: i16,
}

pub(super) async fn retire_share_socket(mut peer: ShareNodeConnection) {
    peer.conn.close();
    peer.conn.release_if_closed().await;
}

/// Drop a share leader after its final acknowledgement.
///
/// The task that sent the acknowledgement owns the socket. Dropping that
/// task aborts the idle watch, so the broker stays in its read until the
/// watch is scheduled.
pub(super) async fn finish_share_peer(peer: ShareNodeConnection) {
    retire_share_socket(peer).await;
}

/// Drop every share leader socket.
///
/// Clearing the map drops each connection. The idle watch is aborted with
/// that drop, so the broker stays in its read until the watch is scheduled.
pub(super) async fn discard_share_sockets(conns: &mut HashMap<i32, ShareNodeConnection>) {
    let nodes: Vec<i32> = conns.keys().copied().collect();
    for node in nodes {
        if let Some(peer) = conns.remove(&node) {
            retire_share_socket(peer).await;
        }
    }
}

/// Read share leader sockets until one closes. Closed sockets are dropped.
///
/// The sockets stay in `conns`. Cancelling this wait, which is how a retry
/// backoff ends, must not drop a leader that is still up. A queued response
/// does not count as a close.
pub(super) async fn drop_closed_share_conns(conns: &mut HashMap<i32, ShareNodeConnection>) {
    if conns.is_empty() {
        std::future::pending::<()>().await;
        return;
    }
    let nodes: Vec<i32> = conns.keys().copied().collect();
    loop {
        for &node in &nodes {
            let Some(peer) = conns.get_mut(&node) else {
                continue;
            };
            let closed = tokio::select! {
                biased;
                _ = peer.conn.peer_left() => true,
                _ = tokio::time::sleep(Duration::from_millis(50)) => false,
            };
            if closed {
                let _ = conns.remove(&node);
                return;
            }
        }
    }
}

impl ShareGroup {
    pub(super) fn session_epoch(&self, node: i32) -> i32 {
        self.share_epochs
            .get(&node)
            .copied()
            .unwrap_or(ShareRequestMetadata::INITIAL_EPOCH)
    }

    pub(super) fn advance_node_epoch(&mut self, node: i32) {
        let next = ShareRequestMetadata::next_epoch(self.session_epoch(node));
        let _ = self.share_epochs.insert(node, next);
    }

    pub(super) async fn reset_node_session(&mut self, node: i32) {
        let _ = self.share_epochs.remove(&node);
        if let Some(peer) = self.share_conns.remove(&node) {
            retire_share_socket(peer).await;
        }
        retain_topic_runs(&mut self.acquisitions, |_, run| {
            run.acquisition.node != node
        });
        let acquisitions = &self.acquisitions;
        retain_pending_share(&mut self.pending_delivery, |record| {
            acquisition_at(acquisitions, &record.topic, record.partition, record.offset).is_some()
        });
        self.consumer.drop_node(node).await;
    }

    /// Wait out a retry, and drop a leader socket that closes during it.
    pub(super) async fn sleep_share_retry(
        &mut self,
        attempt: u32,
        deadline: Instant,
    ) -> Result<()> {
        if self.consumer.take_wakeup() {
            return Err(Error::Wakeup);
        }
        let delay = crate::config::retry_backoff_delay(
            self.cfg.retry_backoff,
            self.cfg.retry_backoff_max,
            attempt,
        );
        if delay.is_zero() || Instant::now() >= deadline {
            return Ok(());
        }
        let rest = delay.min(deadline.saturating_duration_since(Instant::now()));
        let sleep = tokio::time::sleep(rest);
        tokio::pin!(sleep);
        let mut wakeup = self.consumer.subscribe_wakeup();
        loop {
            tokio::select! {
                biased;
                result = wakeup.wait_for(|on| *on) => {
                    drop(result);
                    return Err(Error::Wakeup);
                }
                () = &mut sleep => return Ok(()),
                () = self.drop_closed_share_sockets() => {}
            }
        }
    }

    /// Read share leader sockets until one closes. Closed sockets are dropped.
    async fn drop_closed_share_sockets(&mut self) {
        drop_closed_share_conns(&mut self.share_conns).await;
    }
}

pub(super) async fn retire_share_conn(conn: &mut Option<BrokerConn>) {
    if let Some(mut current) = conn.take() {
        current.close();
        current.release_if_closed().await;
    }
}
