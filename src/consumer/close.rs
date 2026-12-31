//! Closing the consumer and its fetch sessions.

use super::connection::{retire_fetch_conn, send_fetch_session_close};
use super::fetch::InflightFetches;
use super::fetch_session::BrokerFetchSession;
use super::Consumer;
use crate::error::Result;
use crate::protocol::fetch::FetchMetadata;
use std::time::{Duration, Instant};

impl Consumer {
    /// Close known Fetch sessions within the request timeout, then drop connections.
    /// Session retirement is best effort and does not commit offsets.
    pub async fn close(self) -> Result<()> {
        let timeout = self.cfg.request_timeout;
        self.close_timeout(timeout).await
    }

    /// Best-effort terminal Fetch requests, bounded by one total caller budget.
    ///
    /// A zero budget drops connections immediately. Fetches already in flight
    /// are cancelled and polled until they exit, including a few turns after
    /// the budget so a current-thread task notices the abort. A manual
    /// consumer has no LeaveGroup RPC; group and share members use
    /// [`crate::ConsumerGroup::close_timeout`] /
    /// [`crate::ShareGroup::close_timeout`].
    pub async fn close_timeout(mut self, timeout: Duration) -> Result<()> {
        self.cfg.interceptors.close();
        self.close_fetch_sessions(timeout).await;
        self.close_open_sockets().await;
        // Dropping the remaining sockets only schedules their close. Yield so
        // the broker observes it before close returns.
        drop(self);
        crate::net::settle_closed_socket().await;
        Ok(())
    }

    pub(crate) async fn close_open_sockets(&mut self) {
        self.ahead.close().await;
        for (_, mut conn) in self.conns.drain() {
            conn.close();
            conn.release_if_closed().await;
        }
        self.conn.close();
        self.conn.release_if_closed().await;
    }

    /// Test hook: fetches whose replies have not been applied yet.
    #[doc(hidden)]
    #[must_use]
    pub fn test_inflight_fetches(&self) -> Vec<tokio::task::AbortHandle> {
        self.inflight_fetch_tasks.clone()
    }

    /// Test hook: force the negotiated Fetch version on an open leader socket.
    #[doc(hidden)]
    pub fn test_set_node_fetch_version(&mut self, node: i32, version: i16) -> bool {
        let Some(conn) = self.conns.get_mut(&node) else {
            return false;
        };
        conn.set_fetch_version(version);
        true
    }

    pub(super) fn abort_inflight_fetches(&mut self) {
        if let Some(mut set) = self.inflight_fetches.take() {
            set.abort_all();
        }
        self.inflight_nodes.clear();
        self.inflight_fetch_tasks.clear();
    }

    pub(super) fn park_inflight(&mut self, inflight: InflightFetches) {
        inflight.park(self);
        self.inflight_fetch_tasks
            .retain(|handle| !handle.is_finished());
    }

    /// Stop leader reads cancelled by wakeup.
    ///
    /// The fetch future's drop only schedules those aborts. On a current-thread
    /// runtime the broker read stays alive until this caller yields.
    pub(super) async fn finish_cancelled_fetches(&mut self) {
        if let Some(mut set) = self.inflight_fetches.take() {
            set.abort_all();
            let mut extra = 0u32;
            while !set.is_empty() {
                tokio::select! {
                    biased;
                    joined = set.join_next() => {
                        let Some(joined) = joined else {
                            break;
                        };
                        if let Ok((_, mut conn, _)) = joined {
                            conn.close();
                            conn.release_if_closed().await;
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
        }
        for handle in &self.inflight_fetch_tasks {
            handle.abort();
        }
        let mut extra = 0u32;
        while self
            .inflight_fetch_tasks
            .iter()
            .any(|task| !task.is_finished())
        {
            if extra >= 8 {
                break;
            }
            extra = extra.saturating_add(1);
            tokio::task::yield_now().await;
        }
        // A cancelled fetch drops its socket when the task is polled. The idle
        // watch then has to run before that broker sees the close.
        crate::net::settle_closed_socket().await;
    }

    /// Stop leader fetches that this round will not park.
    ///
    /// A later leader can fail after an earlier fetch is already in a broker
    /// read. Dropping that set only schedules the abort. The abort handles stay
    /// so the caller can see that those reads have finished.
    pub(super) async fn abandon_fetch_flight(&mut self, mut inflight: InflightFetches) {
        let Some(mut set) = inflight.set.take() else {
            self.inflight_nodes.clear();
            return;
        };
        set.abort_all();
        self.inflight_nodes.clear();
        let mut extra = 0u32;
        while !set.is_empty() {
            tokio::select! {
                biased;
                joined = set.join_next() => {
                    let Some(joined) = joined else {
                        break;
                    };
                    if let Ok((_, mut conn, _)) = joined {
                        conn.close();
                        conn.release_if_closed().await;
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
        // A cancelled fetch drops its socket when the task is polled. The idle
        // watch then has to run before that broker sees the close.
        crate::net::settle_closed_socket().await;
    }

    /// Cancel leader fetches and poll until they leave the runtime.
    ///
    /// Abort only schedules cancellation. On a current-thread runtime the task
    /// stays inside its broker read until this caller yields. Broker waits
    /// stop at `timeout`. A few extra turns let a task already at an await
    /// notice the abort.
    pub(super) async fn finish_inflight_fetches(&mut self, timeout: Duration) {
        self.ahead.stop().await;
        let Some(mut set) = self.inflight_fetches.take() else {
            self.inflight_nodes.clear();
            self.inflight_fetch_tasks.clear();
            return;
        };
        set.abort_all();
        self.inflight_nodes.clear();
        self.inflight_fetch_tasks.clear();
        let deadline = Instant::now().checked_add(timeout);
        let mut extra = 0u32;
        while !set.is_empty() {
            let open = deadline.is_some_and(|deadline| Instant::now() < deadline);
            if !open {
                if extra >= 8 {
                    break;
                }
                extra = extra.saturating_add(1);
            }
            tokio::select! {
                biased;
                joined = set.join_next() => {
                    let Some(joined) = joined else {
                        break;
                    };
                    if let Ok((_, mut conn, _)) = joined {
                        conn.close();
                        conn.release_if_closed().await;
                    }
                }
                () = tokio::task::yield_now() => {}
            }
        }
        // A cancelled fetch drops its socket when the task is polled. The idle
        // watch then has to run before that broker sees the close.
        crate::net::settle_closed_socket().await;
    }

    pub(crate) async fn close_fetch_sessions(&mut self, timeout: Duration) {
        self.finish_inflight_fetches(timeout).await;
        if !timeout.is_zero() {
            if let Some(deadline) = Instant::now().checked_add(timeout) {
                let nodes = self.fetch_sessions.keys().copied().collect();
                let _closed = self.retire_fetch_sessions(nodes, deadline).await;
            }
        }
        self.fetch_sessions.clear();
    }

    pub(super) async fn retire_fetch_sessions(
        &mut self,
        mut nodes: Vec<i32>,
        deadline: Instant,
    ) -> Result<()> {
        nodes.sort_unstable();
        let mut jobs = Vec::new();
        for node in nodes {
            let Some(session) = self.fetch_sessions.remove(&node) else {
                continue;
            };
            if session.metadata.session_id() == FetchMetadata::INVALID_SESSION_ID {
                continue;
            }
            let throttle_until = self.fetch_throttles.get(&node).copied();
            let uses_bootstrap = !self.conns.contains_key(&node)
                && self
                    .cluster
                    .brokers
                    .get(&node)
                    .is_some_and(|addr| addr == self.conn.addr());
            jobs.push((node, session, throttle_until, uses_bootstrap));
        }
        if jobs.len() <= 1 {
            for (node, session, throttle_until, uses_bootstrap) in jobs {
                self.retire_one_fetch_session(
                    node,
                    session,
                    throttle_until,
                    uses_bootstrap,
                    deadline,
                )
                .await?;
            }
            return Ok(());
        }
        let mut set = tokio::task::JoinSet::new();
        let mut bootstrap = None;
        for (node, session, throttle_until, uses_bootstrap) in jobs {
            if uses_bootstrap {
                bootstrap = Some((session, throttle_until));
                continue;
            }
            let Some(mut conn) = self.conns.remove(&node) else {
                continue;
            };
            let cfg = self.cfg.clone();
            let wakeup_tx = self.wakeup_tx.clone();
            let _ = set.spawn(async move {
                let closed = send_fetch_session_close(
                    &mut conn,
                    &session,
                    throttle_until,
                    &wakeup_tx,
                    &cfg,
                    deadline,
                )
                .await;
                retire_fetch_conn(conn).await;
                closed
            });
        }
        let bootstrap_close = async {
            let Some((session, throttle_until)) = bootstrap else {
                return Ok(());
            };
            send_fetch_session_close(
                &mut self.conn,
                &session,
                throttle_until,
                &self.wakeup_tx,
                &self.cfg,
                deadline,
            )
            .await
        };
        let first_error = {
            let mut bootstrap_fut = std::pin::pin!(bootstrap_close);
            let mut bootstrap_done = None;
            let mut first_error = None;
            loop {
                tokio::select! {
                    biased;
                    done = &mut bootstrap_fut, if bootstrap_done.is_none() => {
                        bootstrap_done = Some(done);
                    }
                    joined = set.join_next(), if !set.is_empty() => {
                        if let Some(Ok(Err(error))) = joined {
                            if first_error.is_none() {
                                first_error = Some(error);
                            }
                        }
                    }
                }
                if bootstrap_done.is_some() && set.is_empty() {
                    break;
                }
            }
            if let Some(Err(error)) = bootstrap_done {
                if first_error.is_none() {
                    first_error = Some(error);
                }
            }
            first_error
        };
        match first_error {
            Some(error) => Err(error),
            None => Ok(()),
        }
    }

    async fn retire_one_fetch_session(
        &mut self,
        node: i32,
        session: BrokerFetchSession,
        throttle_until: Option<Instant>,
        uses_bootstrap: bool,
        deadline: Instant,
    ) -> Result<()> {
        if uses_bootstrap {
            // One-node fetch keeps this leader on the bootstrap socket.
            return send_fetch_session_close(
                &mut self.conn,
                &session,
                throttle_until,
                &self.wakeup_tx,
                &self.cfg,
                deadline,
            )
            .await;
        }
        let Some(mut conn) = self.conns.remove(&node) else {
            return Ok(());
        };
        let closed = send_fetch_session_close(
            &mut conn,
            &session,
            throttle_until,
            &self.wakeup_tx,
            &self.cfg,
            deadline,
        )
        .await;
        // The dedicated socket is not reused. An interrupted roundtrip must
        // not be put back with an unread frame.
        retire_fetch_conn(conn).await;
        closed
    }
}
