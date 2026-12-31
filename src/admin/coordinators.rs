//! Find group and transaction coordinators and send requests to them.

use super::connection::startup_remaining;
use super::helpers::{open_result_slots, pending_indexes, unique_in_order};
use super::leaders::LeaderFrame;
use super::Admin;
use crate::error::{self, Error, Result};
use crate::protocol::admin::{
    DeletableGroupResult, DescribedConsumerGroup, DescribedGroup, DescribedShareGroup,
    DescribedShareGroupOffsetsWithLag, TransactionState,
};
use crate::protocol::api_keys::FIND_COORDINATOR;
use crate::protocol::group::{
    decode_find_coordinator_response, decode_find_coordinator_response_coordinators,
    encode_find_coordinator_request_keys, encode_find_coordinator_request_typed, COORDINATOR_GROUP,
    COORDINATOR_TRANSACTION,
};
use bytes::{Bytes, BytesMut};
use std::collections::{BTreeMap, HashMap, HashSet, VecDeque};
use std::sync::Arc;
use std::time::Instant;

pub(super) fn borrowed_ids<'a, T: AsRef<str>>(ids: &'a [T], idxs: &[usize]) -> Vec<&'a str> {
    idxs.iter()
        .filter_map(|&i| ids.get(i).map(AsRef::as_ref))
        .collect()
}

/// The coordinators the client knows for one kind of key.
#[derive(Debug, Default)]
pub(super) struct CoordinatorCache {
    /// Last single-key lookup.
    pub(super) last: Option<(String, i32)>,
    /// Coordinators found by the multi-key calls.
    pub(super) nodes: HashMap<String, i32>,
    /// Coordinators whose connection was dropped, to dial again while
    /// looking up the new ones.
    pub(super) redial: Vec<i32>,
}

/// One ID's answer from a coordinator.
pub(super) trait CoordinatorReply {
    /// API name for error messages.
    const API: &'static str;
    const KEY_TYPE: i8 = COORDINATOR_GROUP;
    fn id(&self) -> &str;
    fn error_code(&self) -> i16;
}

macro_rules! coordinator_reply {
    ($($reply:ty, $api:literal, $id:ident $(, $key_type:expr)?;)*) => {$(
        impl CoordinatorReply for $reply {
            const API: &'static str = $api;
            $(const KEY_TYPE: i8 = $key_type;)?
            fn id(&self) -> &str {
                &self.$id
            }
            fn error_code(&self) -> i16 {
                self.error_code
            }
        }
    )*};
}

coordinator_reply! {
    DescribedGroup, "DescribeGroups", group_id;
    DeletableGroupResult, "DeleteGroups", group_id;
    DescribedConsumerGroup, "ConsumerGroupDescribe", group_id;
    DescribedShareGroup, "ShareGroupDescribe", group_id;
    DescribedShareGroupOffsetsWithLag, "DescribeShareGroupOffsets", group_id;
    TransactionState, "DescribeTransactions", transactional_id, COORDINATOR_TRANSACTION;
}

type CoordinatorSlot = (i16, i32, String, i32);

fn take_coordinator_slots(
    by_key: &mut HashMap<String, CoordinatorSlot>,
    keys: &[&str],
) -> Result<Vec<CoordinatorSlot>> {
    let mut out = Vec::with_capacity(keys.len());
    for key in keys {
        out.push(
            by_key
                .remove(*key)
                .ok_or_else(|| Error::protocol(format!("FindCoordinator missing {key}")))?,
        );
    }
    Ok(out)
}

fn index_coordinators(
    coords: Vec<crate::protocol::group::CoordinatorResult>,
) -> HashMap<String, CoordinatorSlot> {
    let mut by_key = HashMap::with_capacity(coords.len().min(65_536));
    for coordinator in coords {
        if by_key.len() == by_key.capacity() {
            by_key.reserve(65_536);
        }
        let _previous = by_key.insert(
            coordinator.key,
            (
                coordinator.error_code,
                coordinator.node_id,
                coordinator.host,
                coordinator.port,
            ),
        );
    }
    by_key
}

fn group_named<T>(
    items: impl IntoIterator<Item = T>,
    name: impl Fn(&T) -> &str,
) -> HashMap<String, VecDeque<T>> {
    let iter = items.into_iter();
    let mut grouped: HashMap<String, VecDeque<T>> =
        HashMap::with_capacity(iter.size_hint().0.min(65_536));
    for item in iter {
        let key = name(&item);
        if let Some(queue) = grouped.get_mut(key) {
            queue.push_back(item);
        } else {
            if grouped.len() == grouped.capacity() {
                grouped.reserve(65_536);
            }
            let owned = key.to_owned();
            let mut queue = VecDeque::new();
            queue.push_back(item);
            let _ = grouped.insert(owned, queue);
        }
    }
    grouped
}

impl Admin {
    /// Store a FindCoordinator host when it can be dialed.
    ///
    /// A missing or unusable host leaves the broker map unchanged so the
    /// caller can load the directory.
    async fn remember_coordinator(&mut self, node: i32, host: &str, port: i32) -> Result<bool> {
        let Some(address) = crate::cluster::dial_address(host, port) else {
            return Ok(false);
        };
        if node < 0 {
            return Ok(false);
        }
        if !self.cluster.brokers.contains_key(&node) && self.cluster.brokers.len() >= 256 {
            return Err(Error::protocol("coordinator broker limit"));
        }
        if self.cluster.brokers.get(&node) != Some(&address) {
            if let Some(mut conn) = self.conns.remove(&node) {
                conn.inner.close();
                conn.inner.release_if_closed().await;
            }
            let _old = self.cluster.brokers.insert(node, address);
        }
        Ok(true)
    }

    async fn ensure_coordinator_node(
        &mut self,
        node: i32,
        host: &str,
        port: i32,
        deadline: Instant,
    ) -> Result<()> {
        if self.remember_coordinator(node, host, port).await? {
            return Ok(());
        }
        if !self.cluster.brokers.contains_key(&node) {
            self.refresh_broker_directory(deadline).await?;
        }
        if !self.cluster.brokers.contains_key(&node) {
            return Err(Error::protocol("invalid coordinator address"));
        }
        Ok(())
    }

    pub(super) async fn discover_coords(
        &mut self,
        keys: &[&str],
        key_type: i8,
        deadline: Instant,
    ) -> Result<HashMap<String, i32>> {
        let uniq = unique_in_order(keys);
        if uniq.is_empty() {
            return Ok(HashMap::new());
        }
        let version = self.find_coord_version.ok_or_else(|| {
            Error::Unsupported("broker does not support FindCoordinator v1-6".into())
        })?;
        if version < 4 {
            let mut out = HashMap::new();
            for k in &uniq {
                let node = self.discover_coord(key_type, k, deadline).await?;
                let _prev = out.insert((*k).to_owned(), node);
            }
            return Ok(out);
        }
        let mut attempt = 0u32;
        let mut encoded = BytesMut::new();
        encode_find_coordinator_request_keys(&mut encoded, version, &uniq, key_type)?;
        loop {
            if Instant::now() >= deadline {
                return Err(Error::Timeout);
            }
            let body = self
                .roundtrip_bootstrap(
                    FIND_COORDINATOR,
                    version,
                    |buf| {
                        buf.extend_from_slice(&encoded);
                        Ok(())
                    },
                    deadline.saturating_duration_since(Instant::now()),
                )
                .await;
            let body = match body {
                Ok(b) => b,
                Err(e) if e.is_retriable() => {
                    self.wait_retry(&mut attempt, deadline).await?;
                    continue;
                }
                Err(e) => return Err(e),
            };
            let (coords, ..) =
                decode_find_coordinator_response_coordinators(&mut body.clone(), version)?;
            let mut by_key = index_coordinators(coords);
            let slots = take_coordinator_slots(&mut by_key, &uniq)?;
            let mut retry = false;
            let mut out = HashMap::new();
            for (k, (err, node, host, port)) in uniq.iter().zip(slots) {
                if err == 0 {
                    self.ensure_coordinator_node(node, &host, port, deadline)
                        .await?;
                    let _prev = out.insert((*k).to_owned(), node);
                } else if error::coordinator_retriable(err) {
                    retry = true;
                } else {
                    return Err(Error::broker(err, (*k).to_owned()));
                }
            }
            if retry {
                self.wait_retry(&mut attempt, deadline).await?;
                continue;
            }
            return Ok(out);
        }
    }

    /// Find the coordinator of `key`, asking again while it is loading or moving.
    async fn discover_coord(&mut self, key_type: i8, key: &str, deadline: Instant) -> Result<i32> {
        const MAX_GROUP_ATTEMPTS: u32 = 8;
        if key.len() > i16::MAX as usize {
            return Err(Error::protocol("coordinator key exceeds discovery limit"));
        }
        let unsupported =
            || Error::Unsupported("broker does not support FindCoordinator v0-6".into());
        if self.find_coord_version.is_none() {
            return Err(unsupported());
        }
        let mut attempt = 0u32;
        loop {
            if Instant::now() >= deadline {
                return Err(Error::Timeout);
            }
            if key_type == COORDINATOR_GROUP && attempt >= MAX_GROUP_ATTEMPTS {
                return Err(Error::protocol("FindCoordinator retry limit"));
            }
            self.ensure_bootstrap(deadline).await?;
            let version = self.find_coord_version.ok_or_else(unsupported)?;
            if key_type == COORDINATOR_TRANSACTION && version == 0 {
                return Err(Error::Unsupported(
                    "transaction discovery requires FindCoordinator v1-6".into(),
                ));
            }
            let body = self
                .roundtrip_bootstrap(
                    FIND_COORDINATOR,
                    version,
                    |buf| encode_find_coordinator_request_typed(buf, version, key, key_type),
                    deadline.saturating_duration_since(Instant::now()),
                )
                .await;
            match body {
                Ok(mut body) => {
                    let (err, node, host, port) =
                        decode_find_coordinator_response(&mut body, version)?;
                    if err == 0 {
                        self.ensure_coordinator_node(node, &host, port, deadline)
                            .await?;
                        return Ok(node);
                    }
                    if !error::coordinator_retriable(err) {
                        return Err(Error::broker(err, "FindCoordinator"));
                    }
                }
                Err(error) if error.is_retriable() => {}
                Err(error) => return Err(error),
            }
            self.wait_retry(&mut attempt, deadline).await?;
        }
    }

    pub(super) fn coordinators(&mut self, key_type: i8) -> &mut CoordinatorCache {
        if key_type == COORDINATOR_TRANSACTION {
            &mut self.txn_coords
        } else {
            &mut self.group_coords
        }
    }

    /// The coordinator of one key, from the last lookup when it was for the same key.
    pub(super) async fn coordinator_node(
        &mut self,
        key_type: i8,
        key: &str,
        deadline: Instant,
    ) -> Result<i32> {
        if let Some((last, node)) = &self.coordinators(key_type).last {
            if last == key {
                return Ok(*node);
            }
        }
        let node = self.discover_coord(key_type, key, deadline).await?;
        self.coordinators(key_type).last = Some((key.to_owned(), node));
        Ok(node)
    }

    /// Send one request to the coordinator of `key`, following it when it moves.
    ///
    /// `decode` returns the reply's error code beside the reply. A lost
    /// connection or a "not my group" code drops the socket, finds the
    /// coordinator again and retries until `deadline`. Any other code is the
    /// caller's to handle.
    pub(super) async fn call_coordinator<T>(
        &mut self,
        (key_type, key): (i8, &str),
        (api_key, version): (i16, i16),
        deadline: Instant,
        encode: impl Fn(&mut BytesMut) -> Result<()>,
        decode: impl Fn(&mut Bytes) -> Result<(i16, T)>,
    ) -> Result<(i16, T)> {
        let mut attempt = 0u32;
        loop {
            let node = self.coordinator_node(key_type, key, deadline).await?;
            let mut payload = BytesMut::new();
            encode(&mut payload)?;
            match self
                .send_to_node(node, (api_key, version), &payload, deadline)
                .await
            {
                Ok(mut body) => {
                    let (code, reply) = decode(&mut body)?;
                    if !error::coordinator_retriable(code) {
                        return Ok((code, reply));
                    }
                }
                Err(error) if error.is_retriable() => {}
                Err(error) => return Err(error),
            }
            self.coordinators(key_type).last = None;
            self.drop_node_conn(node).await;
            self.wait_retry(&mut attempt, deadline).await?;
        }
    }

    pub(super) async fn send_to_node(
        &mut self,
        node: i32,
        (api_key, version): (i16, i16),
        payload: &[u8],
        deadline: Instant,
    ) -> Result<Bytes> {
        self.roundtrip_known_node(
            node,
            deadline,
            api_key,
            version,
            |buf| {
                buf.extend_from_slice(payload);
                Ok(())
            },
            startup_remaining(deadline)?,
        )
        .await
    }

    /// Ask the coordinators of `ids` and return one reply per ID, in order.
    ///
    /// IDs that share a coordinator go in one request, and different
    /// coordinators are asked at the same time. `encode` gets the indexes to
    /// send. IDs whose coordinator moved or dropped the connection are asked
    /// again until `deadline`.
    pub(super) async fn call_coordinators<R: CoordinatorReply, T: AsRef<str>>(
        &mut self,
        ids: &[T],
        (api_key, version): (i16, i16),
        deadline: Instant,
        encode: impl Fn(&mut BytesMut, &[usize]) -> Result<()>,
        decode: impl Fn(&mut Bytes) -> Result<Vec<R>>,
    ) -> Result<Vec<R>> {
        let missing = |id: &str| Error::protocol(format!("{} missing {id}", R::API));
        let mut replies: Vec<Option<R>> = open_result_slots(ids.len());
        let mut pending = pending_indexes(ids.len());
        let mut attempt = 0u32;
        loop {
            let by_node = self
                .coordinator_nodes(R::KEY_TYPE, ids, &pending, deadline)
                .await?;
            let mut requests = Vec::with_capacity(by_node.len());
            for (node, indexes) in &by_node {
                let mut payload = BytesMut::new();
                encode(&mut payload, indexes)?;
                requests.push((*node, payload.freeze()));
            }
            let mut answers = self
                .send_to_nodes(&requests, (api_key, version), deadline)
                .await;
            pending.clear();
            for (node, indexes) in by_node {
                let mut retry = Vec::new();
                match answers.remove(&node) {
                    Some(Ok(mut body)) => {
                        let mut by_id = group_named(decode(&mut body)?, R::id);
                        for index in indexes {
                            let id = ids.get(index).map_or("", AsRef::as_ref);
                            let reply = by_id
                                .get_mut(id)
                                .and_then(VecDeque::pop_front)
                                .ok_or_else(|| missing(id))?;
                            if error::coordinator_retriable(reply.error_code()) {
                                retry.push(index);
                            } else if let Some(slot) = replies.get_mut(index) {
                                *slot = Some(reply);
                            }
                        }
                    }
                    Some(Err(error)) if !error.is_retriable() => return Err(error),
                    Some(Err(_)) | None => retry = indexes,
                }
                if !retry.is_empty() {
                    self.forget_coordinator(R::KEY_TYPE, ids, &retry, node)
                        .await;
                    pending.extend(retry);
                }
            }
            if pending.is_empty() {
                return replies
                    .into_iter()
                    .zip(ids)
                    .map(|(reply, id)| reply.ok_or_else(|| missing(id.as_ref())))
                    .collect();
            }
            self.wait_retry(&mut attempt, deadline).await?;
        }
    }

    /// Send one prepared request to each node. A single node reuses the
    /// bootstrap connection when it can. A node without an answer is left out.
    async fn send_to_nodes(
        &mut self,
        requests: &[(i32, Bytes)],
        (api_key, version): (i16, i16),
        deadline: Instant,
    ) -> HashMap<i32, Result<Bytes>> {
        if let [(node, payload)] = requests {
            let answer = self
                .send_to_node(*node, (api_key, version), payload, deadline)
                .await;
            return HashMap::from([(*node, answer)]);
        }
        let nodes: Vec<i32> = requests.iter().map(|(node, _)| *node).collect();
        self.exchange_leaders(&nodes, deadline, |_admin, node, _conn, _timeout| {
            let payload = requests
                .iter()
                .find(|(to, _)| *to == node)
                .map(|(_, payload)| payload.clone())
                .ok_or_else(|| Error::protocol("missing coordinator request"))?;
            Ok(LeaderFrame::ready(api_key, version, payload))
        })
        .await
        .into_iter()
        .map(|(node, (_, answer))| (node, answer))
        .collect()
    }

    /// Group `pending` by coordinator, looking up the ones not cached yet.
    pub(super) async fn coordinator_nodes<T: AsRef<str>>(
        &mut self,
        key_type: i8,
        ids: &[T],
        pending: &[usize],
        deadline: Instant,
    ) -> Result<BTreeMap<i32, Vec<usize>>> {
        let cache = self.coordinators(key_type);
        let need = first_seen_missing_ids(ids, pending, &cache.nodes);
        if !need.is_empty() {
            let (mut known_nodes, mut seen_nodes) =
                cached_coordinator_nodes(ids, pending, &cache.nodes);
            for node in cache.redial.drain(..) {
                if seen_nodes.insert(node) {
                    known_nodes.push(node);
                }
            }
            let dials = self.take_broker_dials(&known_nodes).await;
            let found = if dials.is_empty() {
                self.discover_coords(&need, key_type, deadline).await?
            } else {
                let dialed = Self::dial_admin_nodes(
                    self.cfg.clone(),
                    Arc::clone(&self.stats),
                    dials,
                    deadline,
                );
                let found = self.discover_coords(&need, key_type, deadline);
                let (dialed, found) = tokio::join!(dialed, found);
                self.store_admin_dials(dialed);
                found?
            };
            self.coordinators(key_type).nodes.extend(found);
        }
        group_ids_by_coordinator(ids, pending, &self.coordinators(key_type).nodes)
    }

    /// Drop `node`'s connection and its claim on the given IDs.
    pub(super) async fn forget_coordinator<T: AsRef<str>>(
        &mut self,
        key_type: i8,
        ids: &[T],
        indexes: &[usize],
        node: i32,
    ) {
        let cache = self.coordinators(key_type);
        if node >= 0 && !cache.redial.contains(&node) {
            cache.redial.push(node);
        }
        for id in indexes.iter().filter_map(|&index| ids.get(index)) {
            let _ = cache.nodes.remove(id.as_ref());
        }
        if let Some(mut conn) = self.conns.remove(&node) {
            conn.inner.close();
            conn.inner.release_if_closed().await;
        }
    }
}

/// Collect coordinators that are already cached.
///
/// A coordinator is kept once, the first time it is seen. An id without a
/// coordinator is skipped.
fn cached_coordinator_nodes<T: AsRef<str>>(
    ids: &[T],
    pending: &[usize],
    coords: &HashMap<String, i32>,
) -> (Vec<i32>, HashSet<i32>) {
    let mut known_nodes = Vec::new();
    let mut seen = HashSet::new();
    for &index in pending {
        if let Some(id) = ids.get(index) {
            if let Some(&node) = coords.get(id.as_ref()) {
                if seen.insert(node) {
                    known_nodes.push(node);
                }
            }
        }
    }
    (known_nodes, seen)
}

/// File each id under its cached coordinator.
///
/// A missing id or a missing coordinator stops the walk and returns an error.
fn group_ids_by_coordinator<T: AsRef<str>>(
    ids: &[T],
    pending: &[usize],
    coords: &HashMap<String, i32>,
) -> Result<BTreeMap<i32, Vec<usize>>> {
    let mut by_node: BTreeMap<i32, Vec<usize>> = BTreeMap::new();
    for &index in pending {
        let id = ids
            .get(index)
            .map(AsRef::as_ref)
            .ok_or_else(|| Error::protocol("missing coordinator key"))?;
        let node = *coords
            .get(id)
            .ok_or_else(|| Error::protocol(format!("missing coordinator for {id}")))?;
        by_node.entry(node).or_default().push(index);
    }
    Ok(by_node)
}

/// List ids that do not have a cached coordinator.
///
/// The first copy of an id is kept. A later copy, and an id that already has
/// a coordinator, are skipped.
fn first_seen_missing_ids<'a, T: AsRef<str>>(
    ids: &'a [T],
    pending: &[usize],
    known: &HashMap<String, i32>,
) -> Vec<&'a str> {
    let mut need = Vec::new();
    let mut seen = HashSet::new();
    for &index in pending {
        if let Some(id) = ids.get(index) {
            let id = id.as_ref();
            if !known.contains_key(id) && seen.insert(id) {
                need.push(id);
            }
        }
    }
    need
}

#[cfg(test)]
mod tests;
