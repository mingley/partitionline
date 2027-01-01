//! Cluster metadata: refreshing and reading it.

use super::complete::clone_err;
use super::connection::{idle_socket_quiet, open_conn, pick, retire_produce_conn};
use super::coordinator::requests::timeout_remaining;
use super::record::ProduceRecord;
use super::retry::leader_may_appear;
use super::shared::Shared;
use super::Producer;
use crate::cluster::Cluster;
use crate::error::{Error, Result};
use crate::net::BrokerConn;
use crate::protocol::api::{
    decode_metadata_response_into, encode_metadata_request, encode_metadata_request_ref,
    ApiVersionsResponse, MetadataResponse,
};
use crate::protocol::api_keys::{GET_TELEMETRY_SUBSCRIPTIONS, METADATA};
use std::collections::{HashMap, HashSet};
use std::sync::atomic::Ordering;
use std::sync::{Arc, Weak};
use std::time::{Duration, Instant};
use tokio::sync::mpsc;

impl Producer {
    pub(crate) async fn ensure_ready(
        &self,
        rec: &mut ProduceRecord,
        deadline: Instant,
    ) -> Result<()> {
        loop {
            if self.inner.shared.closed.load(Ordering::SeqCst) {
                return Err(Error::Closed);
            }
            if let Some(e) = report_meta_err(&self.inner.shared) {
                return Err(e);
            }
            let fresh = self
                .inner
                .shared
                .cluster
                .lock()
                .topic_fresh(rec.topic.as_ref(), self.inner.shared.cfg.metadata_max_age);
            if !fresh {
                let rest = deadline.saturating_duration_since(Instant::now());
                if rest.is_zero() {
                    return Err(Error::Timeout);
                }
                self.reconnect_cached_leaders(std::iter::once(&*rec)).await;
                let timeout = self.inner.shared.cfg.request_timeout.min(rest);
                let _ = partitions_for_timeout(&self.inner.shared, &rec.topic, timeout).await?;
            }
            let _ = self.apply_cached_partition(rec);
            if self.worker_for(rec).is_some() {
                return Ok(());
            }
            self.nudge_topic(rec);
            if Instant::now() >= deadline {
                return Err(Error::Timeout);
            }
            let rest = deadline.saturating_duration_since(Instant::now());
            let notified = self.inner.shared.cache_nudge.notified();
            tokio::pin!(notified);
            tokio::select! {
                _ = notified => {}
                _ = tokio::time::sleep(rest.min(Duration::from_millis(5))) => {}
            }
        }
    }

    /// Partition metadata for `topic` (Java `partitionsFor`: leader, replicas, ISR, offline replicas, leader epoch).
    ///
    /// Waits up to [`ProducerConfig::request_timeout`](crate::producer::ProducerConfig::request_timeout). For a one-shot
    /// timeout, use [`Self::partitions_for_timeout`].
    pub async fn partitions_for(
        &self,
        topic: impl Into<String>,
    ) -> Result<Vec<crate::PartitionInfo>> {
        let timeout = self.inner.shared.cfg.request_timeout;
        self.partitions_for_timeout(topic, timeout).await
    }

    /// [`Self::partitions_for`] with a one-shot timeout (Java `partitionsFor(String, Duration)`).
    pub async fn partitions_for_timeout(
        &self,
        topic: impl Into<String>,
        timeout: Duration,
    ) -> Result<Vec<crate::PartitionInfo>> {
        let topic = topic.into();
        let deadline = Instant::now().checked_add(timeout).ok_or(Error::Timeout)?;
        let mut conn = self.inner.shared.meta.lock().await;
        reopen_meta_if_idle(&self.inner.shared, &mut conn, deadline).await?;
        let version = self.inner.shared.metadata_version.load(Ordering::Relaxed);
        let allow = self.inner.shared.cfg.allow_auto_topic_creation;
        let body = conn
            .roundtrip(
                METADATA,
                version,
                |buf| {
                    encode_metadata_request(buf, version, Some(std::slice::from_ref(&topic)), allow)
                },
                timeout_remaining(deadline)?,
            )
            .await?;
        drop(conn);
        let mut body = body;
        decode_shared_metadata(&self.inner.shared, &mut body, version)?;
        let mut snap = MetadataResponse::blank();
        snap.topics = crate::consumer::snapshot_named_topics(
            &self.inner.shared.metadata_image,
            topic.as_str(),
        );
        let infos = crate::consumer::partition_infos_from(&snap, Some(topic.as_str()))?;
        if infos.is_empty() {
            return Err(Error::UnknownTopic(topic));
        }
        Ok(infos)
    }
}

impl Shared {
    /// Use the versions that the broker behind the metadata socket offers.
    pub(crate) fn note_metadata_versions(&self, versions: &ApiVersionsResponse) -> Result<()> {
        let metadata = pick(versions, METADATA, 0, 13)
            .ok_or_else(|| Error::Unsupported("broker does not support Metadata".into()))?;
        let telemetry = pick(versions, GET_TELEMETRY_SUBSCRIPTIONS, 0, 0).unwrap_or(-1);
        self.metadata_version.store(metadata, Ordering::Relaxed);
        self.telemetry_version.store(telemetry, Ordering::Relaxed);
        Ok(())
    }
}

/// Refresh topics as sends ask for them and watch the idle sockets.
pub(crate) async fn metadata_loop(weak: Weak<Shared>, mut topics: mpsc::Receiver<Arc<str>>) {
    let mut queued = Vec::new();
    while let Some(shared) = weak.upgrade() {
        if shared.closed.load(Ordering::SeqCst) {
            break;
        }
        tokio::select! {
            biased;
            topic = topics.recv() => {
                let Some(topic) = topic else {
                    break;
                };
                queued.clear();
                queued.push(topic);
                while let Ok(topic) = topics.try_recv() {
                    queued.push(topic);
                }
                let timeout = shared.cfg.request_timeout;
                if let Some(result) = refresh_queued_topics(&shared, &queued, timeout).await {
                    publish_meta_err(&shared, result.err());
                }
                shared.cache_nudge.notify_waiters();
            }
            () = watch_idle_metadata_socket(&shared) => {}
            () = watch_idle_txn_socket(&shared) => {}
        }
    }
}

/// Replace a closed or idle metadata socket before the next RPC.
///
/// Each replacement negotiates its own API ranges. `deadline` bounds the
/// connect, negotiation and SASL steps.
pub(crate) async fn reopen_meta_if_idle(
    shared: &Shared,
    conn: &mut BrokerConn,
    deadline: Instant,
) -> Result<()> {
    if !conn.idle_expired(shared.cfg.connections_max_idle) {
        return Ok(());
    }
    let addr = conn.addr().to_string();
    retire_produce_conn(conn).await;
    let (mut replacement, versions) =
        open_conn(&addr, &shared.cfg, shared.versions.transaction_v2, deadline).await?;
    if let Err(error) = shared.note_metadata_versions(&versions) {
        retire_produce_conn(&mut replacement).await;
        return Err(error);
    }
    *conn = replacement;
    Ok(())
}

fn decode_shared_metadata(shared: &Shared, body: &mut bytes::Bytes, version: i16) -> Result<()> {
    let mut image = MetadataResponse::blank();
    decode_metadata_response_into(body, version, &mut image)?;
    image.check()?;
    let mut cluster = shared.cluster.lock().clone();
    cluster.apply_image(&image, version);
    *shared.cluster.lock() = cluster;
    let mut stored = shared.metadata_image.lock();
    *stored = image;
    Ok(())
}

/// Record `topic` once, in the order it first appears.
pub(crate) fn remember_unready_topic(
    topics: &mut Vec<Arc<str>>,
    seen: &mut HashSet<Arc<str>>,
    topic: &Arc<str>,
) {
    if seen.contains(topic) {
        return;
    }
    let owned = Arc::clone(topic);
    let _ = seen.insert(Arc::clone(&owned));
    topics.push(owned);
}

pub(crate) fn topic_needs_metadata(shared: &Shared, topic: &Arc<str>) -> bool {
    if shared.cfg.metadata_max_age.is_zero() || peek_meta_err(shared).is_some() {
        return false;
    }
    let cluster = shared.cluster.lock();
    !(cluster.partition_count(topic.as_ref()).is_some()
        && cluster.topic_fresh(topic.as_ref(), shared.cfg.metadata_max_age))
}

fn metadata_topic<'a>(
    topics: &'a [crate::protocol::api::TopicMetadata],
    name: &str,
) -> Option<&'a crate::protocol::api::TopicMetadata> {
    topics
        .iter()
        .find(|item| item.name.as_deref() == Some(name))
}

/// First topic slot for each name. A later copy of the same name is ignored.
///
/// A topic name is still stored.
async fn index_metadata_image_cooperative(
    image: &parking_lot::Mutex<MetadataResponse>,
) -> HashMap<String, (i16, bool)> {
    let mut slots = HashMap::new();
    let mut start = 0usize;
    loop {
        let more = {
            let stored = image.lock();
            let topics = &stored.topics;
            if start >= topics.len() {
                false
            } else {
                let end = start.saturating_add(8 * 1024).min(topics.len());
                if let Some(slice) = topics.get(start..end) {
                    for topic in slice {
                        let Some(name) = topic.name.as_deref() else {
                            continue;
                        };
                        if !slots.contains_key(name) {
                            let _ = slots.insert(
                                name.to_string(),
                                (topic.error_code, !topic.partitions.is_empty()),
                            );
                        }
                    }
                }
                start = end;
                start < topics.len()
            }
        };
        if !more {
            break;
        }
        tokio::task::yield_now().await;
    }
    slots
}

pub(crate) fn prepared_topic_error(
    failed: &HashMap<Arc<str>, Error>,
    topic: &Arc<str>,
) -> Option<Error> {
    failed.get(topic.as_ref()).map(clone_err)
}

/// Broker errors for topics that a shared metadata response did not make fresh.
///
/// The image is indexed once. A topic that already has an error keeps it.
pub(crate) async fn record_unfresh_topics(
    shared: &Shared,
    requested: &[Arc<str>],
    failed: &mut HashMap<Arc<str>, Error>,
) {
    let mut pending = Vec::new();
    for topic in requested {
        if !failed.contains_key(topic.as_ref()) {
            let ready = {
                let cluster = shared.cluster.lock();
                cluster.partition_count(topic.as_ref()).is_some()
                    && cluster.topic_fresh(topic.as_ref(), shared.cfg.metadata_max_age)
            };
            if !ready {
                pending.push(topic);
            }
        }
    }
    if pending.is_empty() {
        return;
    }
    let slots = index_metadata_image_cooperative(&shared.metadata_image).await;
    for topic in pending {
        let error = match slots.get(topic.as_ref()) {
            Some((code, _)) if *code != 0 => Error::broker(*code, topic.to_string()),
            Some((_, true)) => {
                continue;
            }
            _ => Error::UnknownTopic(topic.to_string()),
        };
        let _ = failed.insert(Arc::clone(topic), error);
    }
}

/// Refresh every stale topic that was already waiting.
///
/// `None` means each topic was still fresh, so a previous metadata error
/// stays published. A later topic's broker error replaces an earlier one,
/// matching a queue that refreshed those topics one after another.
pub(crate) async fn refresh_queued_topics(
    shared: &Shared,
    topics: &[Arc<str>],
    timeout: Duration,
) -> Option<Result<()>> {
    let requested = match refresh_topics_within(shared, topics, timeout).await {
        Ok(names) if names.is_empty() => return None,
        Ok(names) => names,
        Err(error) => return Some(Err(error)),
    };
    let slots = index_metadata_image_cooperative(&shared.metadata_image).await;
    Some(last_metadata_topic_result(&slots, &requested))
}

/// Notice a broker that stops writing on the idle metadata socket.
///
/// The lock is held only for one poll. A quiet socket waits outside the
/// lock so a metadata refresh can still take it. A closed socket is shut
/// down, then this wait yields so the task does not spin.
pub(crate) async fn watch_idle_metadata_socket(shared: &Shared) {
    let mut conn = shared.meta.lock().await;
    let _quiet = idle_socket_quiet(&mut conn).await;
    drop(conn);
    tokio::time::sleep(Duration::from_millis(20)).await;
}

/// Notice a broker that stops writing on the idle transaction coordinator.
///
/// No coordinator waits outside the lock. A closed coordinator is shut
/// down, then this wait yields so the task does not spin.
pub(crate) async fn watch_idle_txn_socket(shared: &Shared) {
    let mut guard = shared.txn.lock().await;
    let Some(coord) = guard.as_mut() else {
        drop(guard);
        tokio::time::sleep(Duration::from_millis(20)).await;
        return;
    };
    let _quiet = idle_socket_quiet(&mut coord.conn).await;
    drop(guard);
    tokio::time::sleep(Duration::from_millis(20)).await;
}

/// Stale names in first-seen order.
///
/// A topic name is still stored.
fn collect_stale_metadata_topics(
    cluster: &parking_lot::Mutex<Cluster>,
    topics: &[Arc<str>],
    max_age: Duration,
) -> Vec<Arc<str>> {
    let mut requested = Vec::new();
    let mut seen = HashSet::new();
    for topic in topics {
        let fresh = {
            let stored = cluster.lock();
            stored.partition_count(topic.as_ref()).is_some()
                && stored.topic_fresh(topic.as_ref(), max_age)
        };
        if !fresh {
            let _ = remember_unique_arc(&mut requested, &mut seen, topic);
        }
    }
    requested
}

/// The last requested topic decides the result. An earlier error is replaced.
///
/// A topic name is still stored.
fn last_metadata_topic_result(
    slots: &HashMap<String, (i16, bool)>,
    requested: &[Arc<str>],
) -> Result<()> {
    let mut last = Ok(());
    for topic in requested {
        last = match slots.get(topic.as_ref()) {
            None => Err(Error::UnknownTopic(topic.to_string())),
            Some((code, _)) if *code != 0 => Err(Error::broker(*code, topic.to_string())),
            Some((_, false)) => Err(Error::UnknownTopic(topic.to_string())),
            Some((_, true)) => Ok(()),
        };
    }
    last
}

pub(crate) fn remember_unique_arc(
    out: &mut Vec<Arc<str>>,
    seen: &mut HashSet<Arc<str>>,
    topic: &Arc<str>,
) -> bool {
    if seen.contains(topic.as_ref()) {
        return false;
    }
    let _ = seen.insert(Arc::clone(topic));
    out.push(Arc::clone(topic));
    true
}

/// Fetch every stale name in `topics` with one Metadata request.
///
/// The returned names are the topics that were requested. An empty vector
/// means each topic was already fresh. Per-topic broker errors stay in the
/// metadata image; only timeout, transport, and decode failures return `Err`.
pub(crate) async fn refresh_topics_within(
    shared: &Shared,
    topics: &[Arc<str>],
    timeout: Duration,
) -> Result<Vec<Arc<str>>> {
    let requested =
        collect_stale_metadata_topics(&shared.cluster, topics, shared.cfg.metadata_max_age);
    if requested.is_empty() {
        return Ok(requested);
    }
    if timeout.is_zero() {
        return Err(Error::Timeout);
    }
    let deadline = crate::net::Deadline::from_timeout(timeout);
    let mut conn = match tokio::time::timeout(timeout, shared.meta.lock()).await {
        Ok(guard) => guard,
        Err(_) => return Err(Error::Timeout),
    };
    reopen_meta_if_idle(shared, &mut conn, deadline.target().into_std()).await?;
    let version = shared.metadata_version.load(Ordering::Relaxed);
    let allow = shared.cfg.allow_auto_topic_creation;
    let names: Vec<&str> = requested.iter().map(|topic| topic.as_ref()).collect();
    let mut encoded = bytes::BytesMut::new();
    encode_metadata_request_ref(&mut encoded, version, Some(&names), allow)?;
    let body = conn
        .roundtrip_deadline(
            METADATA,
            version,
            |buf| {
                buf.extend_from_slice(&encoded);
                Ok(())
            },
            deadline,
        )
        .await?;
    drop(conn);
    let mut body = body;
    decode_shared_metadata(shared, &mut body, version)?;
    let slots = index_metadata_image_cooperative(&shared.metadata_image).await;
    let mut succeeded = Vec::new();
    for topic in &requested {
        let Some((code, has_partitions)) = slots.get(topic.as_ref()) else {
            continue;
        };
        if *code != 0 || !*has_partitions {
            continue;
        }
        succeeded.push(topic.as_ref());
    }
    for topic in succeeded {
        drop_fast_topic(shared, topic);
    }
    Ok(requested)
}

pub(crate) async fn partitions_for_timeout(
    shared: &Shared,
    topic: &Arc<str>,
    timeout: Duration,
) -> Result<i32> {
    if let Some(n) = fresh_partition_count(shared, topic) {
        return Ok(n);
    }
    if timeout.is_zero() {
        return Err(Error::Timeout);
    }
    let deadline = crate::net::Deadline::from_timeout(timeout);
    let mut conn = match tokio::time::timeout(timeout, shared.meta.lock()).await {
        Ok(guard) => guard,
        Err(_) => return Err(Error::Timeout),
    };
    // A send ahead of us may have populated this topic while we waited.
    // Respect invalidation, metadata.max.age and the original admission budget.
    deadline.check_expired()?;
    if let Some(n) = fresh_partition_count(shared, topic) {
        return Ok(n);
    }
    reopen_meta_if_idle(shared, &mut conn, deadline.target().into_std()).await?;
    let version = shared.metadata_version.load(Ordering::Relaxed);
    let allow = shared.cfg.allow_auto_topic_creation;
    let names = [topic.as_ref()];
    let mut encoded = bytes::BytesMut::new();
    encode_metadata_request_ref(&mut encoded, version, Some(&names), allow)?;
    let body = conn
        .roundtrip_deadline(
            METADATA,
            version,
            |buf| {
                buf.extend_from_slice(&encoded);
                Ok(())
            },
            deadline,
        )
        .await?;
    // Publish before releasing the async metadata socket. Decoding a large
    // response can yield, letting the next sender see a still-cold cache.
    let mut body = body;
    decode_shared_metadata(shared, &mut body, version)?;
    let n = partition_count_from_image(shared, topic.as_ref())?;
    drop(conn);
    drop_fast_topic(shared, topic);
    Ok(n)
}

pub(crate) fn fresh_partition_count(shared: &Shared, topic: &str) -> Option<i32> {
    let cluster = shared.cluster.lock();
    match cluster.partition_count(topic) {
        Some(n) if cluster.topic_fresh(topic, shared.cfg.metadata_max_age) => Some(n),
        _ => None,
    }
}

pub(crate) fn partition_count_from_image(shared: &Shared, topic: &str) -> Result<i32> {
    let image = shared.metadata_image.lock();
    let found = metadata_topic(&image.topics, topic)
        .ok_or_else(|| Error::UnknownTopic(topic.to_string()))?;
    if found.error_code != 0 {
        return Err(Error::broker(found.error_code, topic.to_string()));
    }
    let n = crate::protocol::buf::i32_from_usize(found.partitions.len())?;
    if n <= 0 {
        return Err(Error::UnknownTopic(topic.to_string()));
    }
    Ok(n)
}

pub(crate) fn drop_fast_topic(shared: &Shared, topic: &str) {
    shared.fast.write().remove(topic);
}

pub(crate) fn invalidate_cached_topic(shared: &Shared, topic: &str) {
    shared.cluster.lock().invalidate_topic(topic);
    drop_fast_topic(shared, topic);
}

pub(crate) fn requested_topic_set(requested: &[Arc<str>]) -> HashSet<&str> {
    requested.iter().map(|name| name.as_ref()).collect()
}

pub(crate) fn publish_meta_err(shared: &Shared, err: Option<Error>) {
    let mut slot = shared.last_meta_err.lock();
    let present = err.is_some();
    *slot = err;
    shared.meta_err_set.store(present, Ordering::Release);
}

pub(crate) fn peek_meta_err(shared: &Shared) -> Option<Error> {
    if !shared.meta_err_set.load(Ordering::Acquire) {
        return None;
    }
    shared.last_meta_err.lock().as_ref().map(clone_err)
}

/// The metadata error a send must return.
///
/// One that may pass is reported once. The next send then looks again instead of
/// repeating an error from an outage that is over.
pub(crate) fn report_meta_err(shared: &Shared) -> Option<Error> {
    let error = peek_meta_err(shared)?;
    if leader_may_appear(&error) {
        publish_meta_err(shared, None);
    }
    Some(error)
}
