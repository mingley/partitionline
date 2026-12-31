//! Fetch-ahead for a consumer that reads from one leader.
//!
//! When a reply shows that the log holds more records, the next Fetch leaves
//! before this reply is decoded. It uses its own connection, so metadata,
//! offset lookups and an ordinary Fetch never wait behind it. The broker is
//! asked not to wait for data: the request exists only because data is there.
//!
//! The next offset comes from the batch headers, ahead of the cursor. A reply
//! is therefore applied to a partition only while the cursor still sits on the
//! offset that was requested. Anything else is dropped and fetched again.

use super::connection::retire_fetch_conn;
use super::fetch::{fetch_topics, FetchBody, FetchReply};
use super::fetch_apply::{
    cap_fetch_cursor, position_before_log_start, position_past_high_watermark,
};
use super::fetch_session::{
    BrokerFetchSession, PlannedFetch, SessionFetchRequest, SessionPartition,
};
use super::partition_map::PartitionMap;
use super::Consumer;
use crate::error::{Error, Result};
use crate::net::BrokerConn;
use crate::protocol::api::ApiVersionsResponse;
use crate::protocol::api_keys::FETCH;
use crate::protocol::fetch::{encode_fetch_request_topics, FetchPartition, FetchedPartition};
use std::collections::HashMap;
use std::sync::Arc;
use std::time::Instant;

type AheadReply = (FetchReply, BrokerConn, SessionFetchRequest);

struct AheadFlight {
    node: i32,
    task: tokio::task::JoinHandle<AheadReply>,
}

impl Drop for AheadFlight {
    fn drop(&mut self) {
        self.task.abort();
    }
}

struct AheadDial {
    node: i32,
    addr: String,
    task: tokio::task::JoinHandle<Result<(BrokerConn, ApiVersionsResponse)>>,
}

impl Drop for AheadDial {
    fn drop(&mut self) {
        self.task.abort();
    }
}

/// The one Fetch a consumer may have in flight past its current reply.
#[derive(Default)]
pub(super) struct FetchAhead {
    conn: Option<(i32, BrokerConn)>,
    dial: Option<AheadDial>,
    flight: Option<AheadFlight>,
    /// No new dial before this time. Set when a dial or a fetch fails.
    retry_at: Option<Instant>,
    /// Failures since the last good reply. Each one doubles the pause, so a
    /// broker that refuses a second connection is not asked every second.
    failures: u32,
    /// The last reply did not fit in the buffer budget once it was decoded.
    /// Another one would be thrown away, so wait for a reply that fits.
    pub(super) over_budget: bool,
}

impl FetchAhead {
    /// The broker whose Fetch session a running request is using.
    pub(super) fn busy_node(&self) -> Option<i32> {
        self.flight.as_ref().map(|flight| flight.node)
    }

    /// Drop a running request. The abort is only scheduled.
    pub(super) fn abort(&mut self) {
        self.flight = None;
    }

    /// Stop a running request and dial, and close the idle connection.
    pub(super) async fn close(&mut self) {
        self.stop().await;
        if let Some(dial) = self.dial.take() {
            dial.task.abort();
            wait_for_exit(&dial.task).await;
        }
        if let Some((_, conn)) = self.conn.take() {
            retire_fetch_conn(conn).await;
        }
    }

    /// Stop a running request and give its task a few turns to leave.
    pub(super) async fn stop(&mut self) {
        if let Some(flight) = self.flight.take() {
            flight.task.abort();
            wait_for_exit(&flight.task).await;
            crate::net::settle_closed_socket().await;
        }
    }
}

async fn wait_for_exit<T>(task: &tokio::task::JoinHandle<T>) {
    for _ in 0..8 {
        if task.is_finished() {
            break;
        }
        tokio::task::yield_now().await;
    }
}

/// End offset of the records a reader may see in this partition.
fn visible_end(isolation: crate::IsolationLevel, part: &FetchedPartition) -> i64 {
    if isolation == crate::IsolationLevel::ReadCommitted && part.last_stable_offset >= 0 {
        cap_fetch_cursor(part.last_stable_offset, part.high_watermark)
    } else {
        part.high_watermark
    }
}

/// Move the planned offsets past the batches in `body`.
///
/// Returns the framed size of the reply when more records are waiting.
/// `None` means the next Fetch should not leave yet: the reader has caught up,
/// or a partition needs handling that can move its cursor somewhere else.
fn advance_plan(
    topics: &mut HashMap<Arc<str>, Vec<FetchPartition>>,
    body: &FetchBody,
    names: &[Option<Arc<str>>],
    isolation: crate::IsolationLevel,
    min_bytes: i32,
) -> Option<usize> {
    let mut framed = 0usize;
    let mut received = 0i64;
    let mut waiting = 0i64;
    let mut batches = body.batches.iter();
    for (topic, name) in body.topics.iter().zip(names) {
        let mut topic_batches = batches.next()?.iter();
        let planned = topics.get_mut(name.as_ref()?.as_ref())?;
        // A reply normally lists partitions in the order they were requested.
        let mut slots: Option<HashMap<i32, usize>> = None;
        for (index, part) in topic.partitions.iter().enumerate() {
            let part_batches = topic_batches.next()?;
            if part.error_code != 0
                || part.is_diverging_epoch()
                || part.preferred_read_replica().is_some()
            {
                return None;
            }
            let slot = if planned
                .get(index)
                .is_some_and(|plan| plan.partition == part.partition)
            {
                index
            } else {
                *slots
                    .get_or_insert_with(|| {
                        planned
                            .iter()
                            .enumerate()
                            .map(|(slot, plan)| (plan.partition, slot))
                            .collect()
                    })
                    .get(&part.partition)?
            };
            let plan = planned.get_mut(slot)?;
            let end = visible_end(isolation, part);
            let from = plan.fetch_offset;
            if position_past_high_watermark(from, part.high_watermark)
                || position_before_log_start(from, part.log_start_offset)
            {
                return None;
            }
            if let Some(last) = part_batches.last() {
                let next = last.header_exclusive_end()?;
                if next < from || next > end {
                    return None;
                }
                plan.fetch_offset = next;
                plan.last_fetched_epoch = last.leader_epoch()?;
                received = received.saturating_add(next.saturating_sub(from));
            }
            waiting = waiting.saturating_add(end.saturating_sub(plan.fetch_offset).max(0));
            for batch in part_batches {
                framed = framed.saturating_add(batch.framed_len());
            }
        }
    }
    // The broker answers at once, so a reader that asked for a minimum size
    // fetches ahead only while about as much again is still in the log.
    let min_bytes = usize::try_from(min_bytes).unwrap_or(0);
    let enough = min_bytes <= 1 || (framed >= min_bytes && waiting >= received);
    (waiting > 0 && enough).then_some(framed)
}

impl BrokerFetchSession {
    /// Keep the requested offsets for a version that has no Fetch session.
    ///
    /// [`Self::prepare`] forgets them, and the next one clears this copy.
    fn remember(&mut self, topics: &[PlannedFetch<'_>]) {
        for topic in topics {
            let parts = topic
                .partitions
                .iter()
                .map(|data| {
                    let stored = SessionPartition {
                        id: topic.topic_id,
                        data: data.clone(),
                        stamp: 0,
                    };
                    (data.partition, stored)
                })
                .collect();
            let _ = self.partitions.insert(Arc::clone(topic.topic), parts);
        }
    }
}

impl Consumer {
    /// Discard a seek target from the running request.
    ///
    /// The other partitions in that reply stay usable.
    pub(super) fn void_ahead(&mut self, topic: &str, partition: i32) {
        let Some(node) = self.ahead.busy_node() else {
            return;
        };
        if let Some(stored) = self
            .fetch_sessions
            .get_mut(&node)
            .and_then(|session| session.partitions.get_mut(topic))
            .and_then(|parts| parts.get_mut(&partition))
        {
            // No cursor is negative, so the reply cannot match. The next
            // request also sees a changed partition and sends it in full.
            stored.data.fetch_offset = -1;
        }
    }

    /// Wait for the Fetch that left during an earlier poll.
    ///
    /// `None` means there is none to use, and this poll sends its own.
    /// The request stays in flight when this future is cancelled.
    pub(super) async fn take_ahead(
        &mut self,
        by_leader: &HashMap<i32, HashMap<Arc<str>, Vec<FetchPartition>>>,
        deadline: Instant,
    ) -> Result<Option<FetchReply>> {
        let Some(node) = self.ahead.busy_node() else {
            return Ok(None);
        };
        if !by_leader.contains_key(&node) {
            // A muted leader is left out of this round and comes back.
            if !self.fetch_throttles.contains_key(&node) {
                self.ahead.stop().await;
            }
            return Ok(None);
        }
        let mut wakeup = self.wakeup_tx.subscribe();
        let joined = {
            let Some(flight) = self.ahead.flight.as_mut() else {
                return Ok(None);
            };
            tokio::select! {
                biased;
                result = wakeup.wait_for(|on| *on) => {
                    drop(result);
                    return Err(Error::Wakeup);
                }
                joined = &mut flight.task => joined.ok(),
                () = tokio::time::sleep(deadline.saturating_duration_since(Instant::now())) => None,
            }
        };
        if let Some((reply, conn, request)) = joined {
            self.ahead.flight = None;
            if let Some(session) = self.fetch_sessions.get_mut(&node) {
                session.reclaim_request_partitions(request);
            }
            if reply.body.is_ok() {
                self.ahead.failures = 0;
                self.ahead.conn = Some((node, conn));
                return Ok(Some(reply));
            }
            retire_fetch_conn(conn).await;
        }
        self.ahead.stop().await;
        // The ordinary Fetch decides whether the broker is really gone.
        self.pause_ahead();
        if let Some(session) = self.fetch_sessions.get_mut(&node) {
            session.reset();
        }
        Ok(None)
    }

    /// Partitions in `body` whose cursor moved after the request left.
    ///
    /// `None` means a topic in the reply is no longer known.
    pub(super) fn stale_ahead(&mut self, node: i32, body: &FetchBody) -> Option<PartitionMap<()>> {
        self.ensure_cursor_index();
        let mut stale = PartitionMap::new();
        for topic in &body.topics {
            let name = self
                .fetch_topic_arc(&topic.topic, topic.topic_id)
                .ok()
                .flatten()?;
            for part in &topic.partitions {
                let requested = self
                    .fetch_sessions
                    .get(&node)
                    .and_then(|session| session.partitions.get(name.as_ref()))
                    .and_then(|parts| parts.get(&part.partition))
                    .map(|stored| stored.data.fetch_offset);
                if requested != self.cursor_at(&name, part.partition) {
                    let _ = stale.insert_shared(&name, part.partition, ());
                }
            }
        }
        Some(stale)
    }

    /// Send the next Fetch when `body` shows that more records are waiting.
    ///
    /// The plan of the current round still holds the offsets that were asked
    /// for. It is moved forward in place and rebuilt by the next poll.
    pub(super) async fn launch_ahead(&mut self, node: i32, body: &FetchBody) {
        if self.ahead.flight.is_some()
            || self.ahead.over_budget
            || self.inflight_fetches.is_some()
            || self.fetch_plan.len() != 1
            || self
                .fetch_throttles
                .get(&node)
                .is_some_and(|until| *until > Instant::now())
        {
            return;
        }
        self.ensure_cursor_index();
        let names: Vec<Option<Arc<str>>> = body
            .topics
            .iter()
            .map(|topic| {
                self.fetch_topic_arc(&topic.topic, topic.topic_id)
                    .ok()
                    .flatten()
            })
            .collect();
        let isolation = self.cfg.isolation_level;
        let Some(framed) = self
            .fetch_plan
            .get_mut(&node)
            .and_then(|topics| advance_plan(topics, body, &names, isolation, self.cfg.min_bytes))
        else {
            return;
        };
        let Some(max_bytes) = self.ahead_max_bytes(framed) else {
            return;
        };
        let Some(conn) = self.ahead_conn(node).await else {
            return;
        };
        if let Some(conn) = self.send_ahead(node, conn, max_bytes).await {
            self.ahead.conn = Some((node, conn));
        }
    }

    /// Room left for one more reply, or `None` when it would be too small.
    fn ahead_max_bytes(&self, framed: usize) -> Option<i32> {
        if self.cfg.buffer_memory == 0 {
            return Some(self.cfg.max_bytes);
        }
        let room = self
            .cfg
            .buffer_memory
            .saturating_sub(self.buffered_bytes)
            .saturating_sub(self.retained_bytes)
            .saturating_sub(framed);
        // A reply much smaller than the last one costs more round trips than
        // the overlap saves.
        (room > 0 && room.saturating_mul(2) >= framed).then(|| {
            self.cfg
                .max_bytes
                .min(i32::try_from(room).unwrap_or(i32::MAX))
        })
    }

    fn pause_ahead(&mut self) {
        let base = self
            .cfg
            .reconnect_backoff_max
            .max(self.cfg.reconnect_backoff);
        let pause = base.saturating_mul(1 << self.ahead.failures.min(6));
        self.ahead.failures = self.ahead.failures.saturating_add(1);
        self.ahead.retry_at = Instant::now().checked_add(pause);
    }

    /// The connection for the next request. Starts a dial when there is none.
    ///
    /// A poll never waits for that dial.
    async fn ahead_conn(&mut self, node: i32) -> Option<BrokerConn> {
        let addr = self.cluster.brokers.get(&node)?.clone();
        if let Some((id, conn)) = self.ahead.conn.take() {
            if id == node
                && conn.addr() == addr
                && !conn.is_closed()
                && !conn.is_session_expired()
                && !conn.needs_reauth()
                && !conn.idle_expired(self.cfg.connections_max_idle)
            {
                return Some(conn);
            }
            retire_fetch_conn(conn).await;
        }
        if let Some(mut dial) = self.ahead.dial.take() {
            if dial.node == node && dial.addr == addr {
                if !dial.task.is_finished() {
                    self.ahead.dial = Some(dial);
                    return None;
                }
                match (&mut dial.task).await {
                    Ok(Ok((conn, _))) if conn.fetch_version() >= 0 => return Some(conn),
                    _ => {
                        self.pause_ahead();
                        return None;
                    }
                }
            }
        }
        let now = Instant::now();
        if self.ahead.retry_at.is_some_and(|at| now < at) {
            return None;
        }
        let deadline = now.checked_add(self.cfg.connect_timeout)?;
        let cfg = self.leader_dial_config();
        let target = addr.clone();
        let task = tokio::spawn(async move { cfg.open(&target, deadline).await });
        self.ahead.dial = Some(AheadDial { node, addr, task });
        None
    }

    /// Send the moved plan. Hands the connection back when nothing was sent.
    async fn send_ahead(
        &mut self,
        node: i32,
        mut conn: BrokerConn,
        max_bytes: i32,
    ) -> Option<BrokerConn> {
        let version = conn.fetch_version();
        let Some(by_topic) = self.fetch_plan.get(&node) else {
            return Some(conn);
        };
        if version >= 13
            && by_topic
                .keys()
                .any(|topic| !self.name_to_id.contains_key(topic.as_ref()))
        {
            return Some(conn);
        }
        let topics = fetch_topics(by_topic, &HashMap::new(), &self.name_to_id);
        let session = self.fetch_sessions.entry(node).or_default();
        let request = session.prepare(topics.as_slice(), version).await;
        if version < 7 {
            session.remember(topics.as_slice());
        }
        let mut encoded = bytes::BytesMut::new();
        let written = encode_fetch_request_topics(
            &mut encoded,
            version,
            0,
            self.cfg.min_bytes,
            max_bytes,
            self.cfg.isolation_level.as_i8(),
            &request.topics,
            self.rack_id.as_deref(),
            request.metadata,
            &request.forgotten,
        );
        if written.is_err() {
            if let Some(session) = self.fetch_sessions.get_mut(&node) {
                session.reclaim_request_partitions(request);
            }
            return Some(conn);
        }
        let timeout = self.cfg.request_timeout;
        let task = tokio::spawn(async move {
            let body = conn
                .roundtrip(
                    FETCH,
                    version,
                    |buf| {
                        buf.extend_from_slice(&encoded);
                        Ok(())
                    },
                    timeout,
                )
                .await;
            let reply = FetchReply {
                node,
                version,
                received_at: Instant::now(),
                body,
            };
            (reply, conn, request)
        });
        self.ahead.flight = Some(AheadFlight { node, task });
        // Decoding can hold this thread. Let the request reach the socket.
        tokio::task::yield_now().await;
        None
    }
}
