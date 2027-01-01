//! Fetch-ahead: request the next records while the current ones are decoded.
//!
//! When a reply shows that the log holds more records, the next Fetch leaves
//! before this reply is decoded. Each leader has its own lane, with a
//! connection that carries nothing else, so metadata, offset lookups and an
//! ordinary Fetch never wait behind it. The broker is asked not to wait for
//! data: the request exists only because data is there.
//!
//! The next offset comes from the batch headers, ahead of the cursor. A reply
//! is therefore applied to a partition only while the cursor still sits on the
//! offset that was requested. Anything else is dropped and fetched again. Two
//! leaders can answer for a partition that moved; applying a reply skips the
//! records below the cursor, so the second one delivers only what is new.

use super::connection::retire_fetch_conn;
use super::fetch::{fetch_topics, DecodedFetchReply, FetchBody, FetchReply};
use super::fetch_apply::{
    cap_fetch_cursor, position_before_log_start, position_past_high_watermark,
};
use super::fetch_session::{
    BrokerFetchSession, PlannedFetch, SessionFetchRequest, SessionPartition,
};
use super::partition_map::PartitionMap;
use super::Consumer;
use crate::error::Result;
use crate::net::BrokerConn;
use crate::protocol::api::ApiVersionsResponse;
use crate::protocol::api_keys::FETCH;
use crate::protocol::fetch::{encode_fetch_request_topics, FetchPartition, FetchedPartition};
use std::collections::HashMap;
use std::future::Future;
use std::pin::Pin;
use std::sync::Arc;
use std::task::{Context, Poll};
use std::time::Instant;

type FetchPlan = HashMap<i32, HashMap<Arc<str>, Vec<FetchPartition>>>;
type AheadReply = (FetchReply, BrokerConn, SessionFetchRequest);

struct AheadFlight {
    task: tokio::task::JoinHandle<AheadReply>,
    /// Most bytes the broker was asked for.
    max_bytes: usize,
    /// A poll has already given this request the collection window.
    waited: bool,
}

impl Drop for AheadFlight {
    fn drop(&mut self) {
        self.task.abort();
    }
}

struct AheadDial {
    addr: String,
    task: tokio::task::JoinHandle<Result<(BrokerConn, ApiVersionsResponse)>>,
}

impl Drop for AheadDial {
    fn drop(&mut self) {
        self.task.abort();
    }
}

/// The early requests of one leader. At most one is in flight.
#[derive(Default)]
struct Lane {
    conn: Option<BrokerConn>,
    dial: Option<AheadDial>,
    flight: Option<AheadFlight>,
    /// No new dial before this time. Set when a dial or a fetch fails.
    retry_at: Option<Instant>,
    /// Failures since the last good reply. Each one doubles the pause, so a
    /// broker that refuses a second connection is not asked every second.
    failures: u32,
}

/// Requests a consumer has in flight past its current replies.
#[derive(Default)]
pub(super) struct FetchAhead {
    lanes: HashMap<i32, Lane>,
    /// The last reply did not fit in the buffer budget once it was decoded.
    /// Another one would be thrown away, so wait for a reply that fits.
    pub(super) over_budget: bool,
    /// A request failed since the last round, which reports no reply for it.
    pub(super) lost: bool,
}

impl FetchAhead {
    /// Whether a running request is using this broker's Fetch session.
    pub(super) fn is_busy(&self, node: i32) -> bool {
        self.lanes
            .get(&node)
            .is_some_and(|lane| lane.flight.is_some())
    }

    fn busy_nodes(&self) -> Vec<i32> {
        self.lanes
            .iter()
            .filter(|(_, lane)| lane.flight.is_some())
            .map(|(node, _)| *node)
            .collect()
    }

    /// Running requests that no poll has waited for yet.
    pub(super) fn fresh_nodes(&self) -> impl Iterator<Item = i32> + '_ {
        self.lanes
            .iter()
            .filter(|(_, lane)| lane.flight.as_ref().is_some_and(|flight| !flight.waited))
            .map(|(node, _)| *node)
    }

    /// Later polls take these replies when they arrive, without a window.
    pub(super) fn mark_waited(&mut self) {
        for flight in self
            .lanes
            .values_mut()
            .filter_map(|lane| lane.flight.as_mut())
        {
            flight.waited = true;
        }
    }

    /// Drop the running requests. The aborts are only scheduled.
    pub(super) fn abort(&mut self) {
        for lane in self.lanes.values_mut() {
            lane.flight = None;
        }
    }

    /// Stop running requests and dials, and close the idle connections.
    pub(super) async fn close(&mut self) {
        let nodes: Vec<i32> = self.lanes.keys().copied().collect();
        self.close_lanes(&nodes).await;
    }

    async fn close_lanes(&mut self, nodes: &[i32]) {
        self.stop_nodes(nodes).await;
        for node in nodes {
            let Some(mut lane) = self.lanes.remove(node) else {
                continue;
            };
            if let Some(dial) = lane.dial.take() {
                dial.task.abort();
                wait_for_exit(&dial.task).await;
            }
            if let Some(conn) = lane.conn.take() {
                retire_fetch_conn(conn).await;
            }
        }
    }

    /// Stop the running requests and give their tasks a few turns to leave.
    pub(super) async fn stop(&mut self) {
        let nodes = self.busy_nodes();
        self.stop_nodes(&nodes).await;
    }

    async fn stop_nodes(&mut self, nodes: &[i32]) {
        let flights: Vec<AheadFlight> = nodes
            .iter()
            .filter_map(|node| self.lanes.get_mut(node)?.flight.take())
            .collect();
        if flights.is_empty() {
            return;
        }
        for flight in &flights {
            flight.task.abort();
        }
        for flight in &flights {
            wait_for_exit(&flight.task).await;
        }
        crate::net::settle_closed_socket().await;
    }

    /// The next of these brokers' requests to finish. Never returns when none
    /// of them is running. `None` in place of a reply means its task was lost.
    fn poll_joined(
        &mut self,
        by_leader: &FetchPlan,
        cx: &mut Context<'_>,
    ) -> Poll<(i32, Option<AheadReply>)> {
        for (node, lane) in &mut self.lanes {
            if !by_leader.contains_key(node) {
                continue;
            }
            let Some(flight) = lane.flight.as_mut() else {
                continue;
            };
            if let Poll::Ready(joined) = Pin::new(&mut flight.task).poll(cx) {
                lane.flight = None;
                return Poll::Ready((*node, joined.ok()));
            }
        }
        Poll::Pending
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
/// Returns whether the next Fetch should leave now. It waits when the reader
/// has caught up, or when a partition needs handling first. `framed` is the
/// size of the reply.
fn advance_plan(
    topics: &mut HashMap<Arc<str>, Vec<FetchPartition>>,
    body: &FetchBody,
    names: &[Option<Arc<str>>],
    isolation: crate::IsolationLevel,
    min_bytes: i32,
    framed: usize,
) -> bool {
    let min_bytes = usize::try_from(min_bytes).unwrap_or(0);
    // The broker answers at once, so a reader that asked for a minimum size
    // fetches ahead only while about as much again is still in the log.
    move_plan(topics, body, names, isolation).is_some_and(|(received, waiting)| {
        waiting > 0 && (min_bytes <= 1 || (framed >= min_bytes && waiting >= received))
    })
}

/// Returns the offsets received and still waiting. `None` when a partition
/// needs handling that can move its cursor somewhere else.
fn move_plan(
    topics: &mut HashMap<Arc<str>, Vec<FetchPartition>>,
    body: &FetchBody,
    names: &[Option<Arc<str>>],
    isolation: crate::IsolationLevel,
) -> Option<(i64, i64)> {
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
        }
    }
    Some((received, waiting))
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
        for node in self.ahead.busy_nodes() {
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
    }

    /// Close the lanes of brokers this round has nothing to ask.
    ///
    /// A muted broker comes back when its quota ends, and a paused or held
    /// partition comes back with the same cursor. Those lanes are kept.
    pub(super) async fn drop_unplanned_ahead(&mut self, by_leader: &FetchPlan) {
        if !self.paused.is_empty() || !self.retained.is_empty() {
            return;
        }
        let unplanned: Vec<i32> = self
            .ahead
            .lanes
            .keys()
            .filter(|node| {
                !by_leader.contains_key(node) && !self.fetch_throttles.contains_key(node)
            })
            .copied()
            .collect();
        self.ahead.close_lanes(&unplanned).await;
    }

    /// Wait for the next early reply from a broker in this round.
    ///
    /// A request that is still running stays so when this future is dropped.
    /// `None` means the request was lost and the broker needs an ordinary one.
    pub(super) async fn next_ahead(&mut self, by_leader: &FetchPlan) -> (i32, Option<FetchReply>) {
        let (node, joined) = std::future::poll_fn(|cx| self.ahead.poll_joined(by_leader, cx)).await;
        (node, self.finish_ahead(node, joined))
    }

    /// Early replies that have already arrived. Does not wait.
    pub(super) async fn ready_ahead(&mut self, by_leader: &FetchPlan, out: &mut Vec<FetchReply>) {
        while let Some((node, joined)) = std::future::poll_fn(|cx| {
            Poll::Ready(match self.ahead.poll_joined(by_leader, cx) {
                Poll::Ready(joined) => Some(joined),
                Poll::Pending => None,
            })
        })
        .await
        {
            out.extend(self.finish_ahead(node, joined));
        }
    }

    fn finish_ahead(&mut self, node: i32, joined: Option<AheadReply>) -> Option<FetchReply> {
        let session = self.fetch_sessions.get_mut(&node);
        if let Some((reply, conn, request)) = joined {
            if reply.body.is_ok() {
                if let Some(session) = session {
                    session.reclaim_request_partitions(request);
                }
                let lane = self.ahead.lanes.entry(node).or_default();
                lane.failures = 0;
                lane.conn = Some(conn);
                return Some(reply);
            }
        }
        // The ordinary Fetch decides whether the broker is really gone.
        if let Some(session) = session {
            session.reset();
        }
        self.pause_ahead(node);
        self.ahead.lost = true;
        None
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

    /// Send the next Fetch to each broker whose reply shows more records waiting.
    ///
    /// The plan of the current round still holds the offsets that were asked
    /// for. It is moved forward in place and rebuilt by the next poll.
    pub(super) async fn launch_ahead(&mut self, replies: &[DecodedFetchReply]) {
        if self.ahead.over_budget {
            return;
        }
        self.ensure_cursor_index();
        let now = Instant::now();
        let mut framed = 0usize;
        let mut behind = Vec::new();
        for reply in replies {
            let Ok(body) = &reply.body else { continue };
            let size = body
                .batches
                .iter()
                .flatten()
                .flatten()
                .fold(0usize, |sum, batch| sum.saturating_add(batch.framed_len()));
            framed = framed.saturating_add(size);
            let node = reply.node;
            let muted = self
                .fetch_throttles
                .get(&node)
                .is_some_and(|until| *until > now);
            if muted
                || !body.stale.is_empty()
                || self.ahead.is_busy(node)
                || self.inflight_nodes.contains(&node)
            {
                continue;
            }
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
            let min_bytes = self.cfg.min_bytes;
            if self.fetch_plan.get_mut(&node).is_some_and(|topics| {
                advance_plan(topics, body, &names, isolation, min_bytes, size)
            }) {
                behind.push((node, size));
            }
        }
        let share = self.ahead_share(framed, behind.len());
        let mut sent = false;
        for (node, size) in behind {
            // A reply much smaller than the last one costs more round trips
            // than the overlap saves.
            if share == 0 || share.saturating_mul(2) < size {
                continue;
            }
            let max_bytes = self
                .cfg
                .max_bytes
                .min(i32::try_from(share).unwrap_or(i32::MAX));
            if let Some(conn) = self.ahead_conn(node).await {
                sent |= self.send_ahead(node, conn, max_bytes).await;
            }
        }
        if sent {
            // Decoding can hold this thread. Let the requests reach the socket.
            tokio::task::yield_now().await;
        }
    }

    /// Buffer room for each of `count` early replies.
    fn ahead_share(&self, framed: usize, count: usize) -> usize {
        if self.cfg.buffer_memory == 0 {
            return usize::MAX;
        }
        let in_flight = self
            .ahead
            .lanes
            .values()
            .filter_map(|lane| lane.flight.as_ref())
            .fold(0usize, |sum, flight| sum.saturating_add(flight.max_bytes));
        self.cfg
            .buffer_memory
            .saturating_sub(self.buffered_bytes)
            .saturating_sub(self.retained_bytes)
            .saturating_sub(framed)
            .saturating_sub(in_flight)
            .checked_div(count)
            .unwrap_or(0)
    }

    fn pause_ahead(&mut self, node: i32) {
        let base = self
            .cfg
            .reconnect_backoff_max
            .max(self.cfg.reconnect_backoff);
        let lane = self.ahead.lanes.entry(node).or_default();
        let pause = base.saturating_mul(1 << lane.failures.min(6));
        lane.failures = lane.failures.saturating_add(1);
        lane.retry_at = Instant::now().checked_add(pause);
    }

    /// The connection for the next request. Starts a dial when there is none.
    ///
    /// A poll never waits for that dial.
    async fn ahead_conn(&mut self, node: i32) -> Option<BrokerConn> {
        let addr = self.cluster.brokers.get(&node)?.clone();
        let lane = self.ahead.lanes.entry(node).or_default();
        if let Some(conn) = lane.conn.take() {
            if conn.addr() == addr
                && !conn.is_closed()
                && !conn.is_session_expired()
                && !conn.needs_reauth()
                && !conn.idle_expired(self.cfg.connections_max_idle)
            {
                return Some(conn);
            }
            retire_fetch_conn(conn).await;
        }
        let lane = self.ahead.lanes.entry(node).or_default();
        if let Some(mut dial) = lane.dial.take() {
            if dial.addr == addr {
                if !dial.task.is_finished() {
                    lane.dial = Some(dial);
                    return None;
                }
                match (&mut dial.task).await {
                    Ok(Ok((conn, _))) if conn.fetch_version() >= 0 => return Some(conn),
                    _ => {
                        self.pause_ahead(node);
                        return None;
                    }
                }
            }
        }
        let now = Instant::now();
        let retry_at = self.ahead.lanes.get(&node).and_then(|lane| lane.retry_at);
        if retry_at.is_some_and(|at| now < at) {
            return None;
        }
        let deadline = now.checked_add(self.cfg.connect_timeout)?;
        let cfg = self.leader_dial_config();
        let target = addr.clone();
        let task = tokio::spawn(async move { cfg.open(&target, deadline).await });
        self.ahead.lanes.entry(node).or_default().dial = Some(AheadDial { addr, task });
        None
    }

    /// Send the moved plan. Returns whether a request left.
    async fn send_ahead(&mut self, node: i32, mut conn: BrokerConn, max_bytes: i32) -> bool {
        let version = conn.fetch_version();
        let Some(by_topic) = self.fetch_plan.get(&node) else {
            return self.keep_ahead_conn(node, conn);
        };
        if version >= 13
            && by_topic
                .keys()
                .any(|topic| !self.name_to_id.contains_key(topic.as_ref()))
        {
            return self.keep_ahead_conn(node, conn);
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
            return self.keep_ahead_conn(node, conn);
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
                early: true,
            };
            (reply, conn, request)
        });
        self.ahead.lanes.entry(node).or_default().flight = Some(AheadFlight {
            task,
            max_bytes: usize::try_from(max_bytes).unwrap_or(0),
            waited: false,
        });
        true
    }

    /// Put an unused connection back. Nothing was sent.
    fn keep_ahead_conn(&mut self, node: i32, conn: BrokerConn) -> bool {
        self.ahead.lanes.entry(node).or_default().conn = Some(conn);
        false
    }
}
