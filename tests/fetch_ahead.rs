//! Fetch-ahead from one and several leaders, and cancelling a fetch part way.

#![expect(
    clippy::let_underscore_must_use,
    reason = "integration tests assert on a scripted loopback broker"
)]

use std::future::Future;
use std::sync::atomic::{AtomicBool, AtomicI64, AtomicUsize, Ordering};
use std::sync::Arc;
use std::task::Poll;
use std::time::Duration;

use bytes::{Bytes, BytesMut};
use parking_lot::Mutex;
use partitionline::protocol::api::{
    encode_api_versions_response, encode_metadata_response, ApiVersion, ApiVersionsResponse,
    Broker, MetadataResponse, PartitionMetadata, TopicMetadata,
};
use partitionline::protocol::api_keys::{API_VERSIONS, FETCH, METADATA};
use partitionline::protocol::fetch::{
    decode_fetch_request, encode_fetch_response, FetchedPartition, FetchedTopic,
};
use partitionline::protocol::header::{decode_request_header, encode_response_header};
use partitionline::protocol::records::{Record, RecordBatch};
use partitionline::{Consumer, ConsumerConfig, Error};
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::{TcpListener, TcpStream};

const NOT_LEADER: i16 = 6;

#[derive(Clone, Debug)]
struct Seen {
    node: i32,
    conn: usize,
    max_wait_ms: i32,
    offsets: Vec<(i32, i64)>,
}

impl Seen {
    fn asked(&self, partition: i32) -> Option<i64> {
        self.offsets
            .iter()
            .find(|(id, _)| *id == partition)
            .map(|(_, offset)| *offset)
    }
}

/// The brokers that lead the partitions of topic `t`.
struct Log {
    /// Leader of each partition.
    leaders: Mutex<Vec<i32>>,
    ports: Vec<u16>,
    /// A leader that lost partition 0 has not heard, and still serves it.
    slow_handover: AtomicBool,
    batch: i64,
    /// End offset of each partition.
    ends: Mutex<Vec<i64>>,
    seen: Mutex<Vec<Seen>>,
    conns: AtomicUsize,
    /// Only the first connection is served.
    one_conn: AtomicBool,
    /// Close the connection that asks for this offset, once.
    drop_at: AtomicI64,
    open: AtomicUsize,
    /// Highest Fetch version. Below 7 there are no Fetch sessions.
    fetch_version: i16,
}

impl Log {
    async fn start(partitions: i32, batch: i64, end: i64) -> (Arc<Self>, ConsumerConfig) {
        Self::start_version(12, partitions, batch, end).await
    }

    async fn start_version(
        fetch_version: i16,
        partitions: i32,
        batch: i64,
        end: i64,
    ) -> (Arc<Self>, ConsumerConfig) {
        Self::start_nodes(1, fetch_version, partitions, batch, end).await
    }

    /// Partition `p` starts at leader `p % nodes`.
    async fn start_nodes(
        nodes: i32,
        fetch_version: i16,
        partitions: i32,
        batch: i64,
        end: i64,
    ) -> (Arc<Self>, ConsumerConfig) {
        let mut listeners = Vec::new();
        for _ in 0..nodes {
            listeners.push(TcpListener::bind("127.0.0.1:0").await.unwrap());
        }
        let ports: Vec<u16> = listeners
            .iter()
            .map(|listener| listener.local_addr().unwrap().port())
            .collect();
        let bootstrap = format!("127.0.0.1:{}", ports[0]);
        let log = Arc::new(Self {
            leaders: Mutex::new((0..partitions).map(|id| id % nodes).collect()),
            ports,
            slow_handover: AtomicBool::new(false),
            batch,
            ends: Mutex::new((0..partitions).map(|_| end).collect()),
            seen: Mutex::new(Vec::new()),
            conns: AtomicUsize::new(0),
            one_conn: AtomicBool::new(false),
            drop_at: AtomicI64::new(-1),
            open: AtomicUsize::new(0),
            fetch_version,
        });
        for (node, listener) in (0..).zip(listeners) {
            let shared = Arc::clone(&log);
            drop(tokio::spawn(async move {
                while let Ok((socket, _)) = listener.accept().await {
                    let id = shared.conns.fetch_add(1, Ordering::SeqCst);
                    if id > 0 && shared.one_conn.load(Ordering::SeqCst) {
                        continue;
                    }
                    let log = Arc::clone(&shared);
                    drop(tokio::spawn(async move {
                        let _ = log.open.fetch_add(1, Ordering::SeqCst);
                        let _ = log.serve(node, id, socket).await;
                        let _ = log.open.fetch_sub(1, Ordering::SeqCst);
                    }));
                }
            }));
        }
        let cfg = ConsumerConfig::bootstrap([bootstrap])
            .request_timeout(Duration::from_secs(5))
            .retry_backoff(Duration::from_millis(1))
            .max_wait_ms(200);
        (log, cfg)
    }

    async fn serve(&self, node: i32, conn: usize, mut socket: TcpStream) -> std::io::Result<()> {
        loop {
            let size = usize::try_from(socket.read_i32().await?).unwrap();
            let mut frame = vec![0u8; size];
            let _ = socket.read_exact(&mut frame).await?;
            let mut request = frame.as_slice();
            let header = decode_request_header(&mut request).unwrap();
            let version = header.api_version;
            let mut out = BytesMut::new();
            encode_response_header(&mut out, header.api_key, version, header.correlation_id)
                .unwrap();
            match header.api_key {
                API_VERSIONS => {
                    let api_keys = [
                        (API_VERSIONS, 0, 4),
                        (METADATA, 1, 9),
                        (FETCH, 4, self.fetch_version),
                    ]
                    .into_iter()
                    .map(|(api_key, min_version, max_version)| ApiVersion {
                        api_key,
                        min_version,
                        max_version,
                    })
                    .collect();
                    let response = ApiVersionsResponse {
                        api_keys,
                        ..Default::default()
                    };
                    encode_api_versions_response(&mut out, version, &response).unwrap();
                }
                METADATA => {
                    let leaders = self.leaders.lock().clone();
                    let partitions = (0..)
                        .zip(leaders)
                        .map(|(id, leader)| {
                            PartitionMetadata::new(
                                0,
                                id,
                                Some(leader),
                                Some(0),
                                vec![leader],
                                vec![leader],
                                Vec::new(),
                            )
                        })
                        .collect();
                    let brokers = (0..)
                        .zip(&self.ports)
                        .map(|(id, port)| Broker::new(id, "127.0.0.1", i32::from(*port), None))
                        .collect();
                    let metadata = MetadataResponse {
                        throttle_time_ms: 0,
                        brokers,
                        cluster_id: None,
                        controller_id: 0,
                        topics: vec![TopicMetadata::new(0, "t", false, partitions)],
                        cluster_authorized_operations: i32::MIN,
                        error_code: 0,
                    };
                    encode_metadata_response(&mut out, version, &metadata).unwrap();
                }
                FETCH => {
                    let decoded = decode_fetch_request(&mut request, version).unwrap();
                    let offsets: Vec<(i32, i64)> = decoded
                        .2
                        .iter()
                        .flat_map(|topic| &topic.partitions)
                        .map(|part| (part.partition, part.fetch_offset))
                        .collect();
                    self.seen.lock().push(Seen {
                        node,
                        conn,
                        max_wait_ms: decoded.6,
                        offsets: offsets.clone(),
                    });
                    let drop_at = self.drop_at.load(Ordering::SeqCst);
                    if offsets.iter().any(|(_, offset)| *offset == drop_at) {
                        self.drop_at.store(-1, Ordering::SeqCst);
                        return Ok(());
                    }
                    let ends = self.ends.lock().clone();
                    let end = |id: i32| ends[usize::try_from(id).unwrap()];
                    if !offsets.is_empty() && offsets.iter().all(|(id, offset)| *offset >= end(*id))
                    {
                        let wait = u64::try_from(decoded.6).unwrap();
                        tokio::time::sleep(Duration::from_millis(wait)).await;
                    }
                    let leaders = self.leaders.lock().clone();
                    let partitions = offsets
                        .into_iter()
                        .map(|(id, offset)| {
                            let serves = id == 0 && self.slow_handover.load(Ordering::SeqCst);
                            if !serves && leaders[usize::try_from(id).unwrap()] != node {
                                return FetchedPartition::partition_response(id, NOT_LEADER);
                            }
                            let mut part = FetchedPartition::partition_response(id, 0);
                            let end = end(id);
                            part.high_watermark = end;
                            if offset < end {
                                // The brokers do not split the log the same way.
                                let uneven = self.slow_handover.load(Ordering::SeqCst) && node == 0;
                                let count = self.batch * if uneven { 2 } else { 1 };
                                part.records = vec![batch(offset, count.min(end - offset))];
                            }
                            part
                        })
                        .collect();
                    let topics = vec![FetchedTopic {
                        topic: "t".to_string(),
                        topic_id: [0; 16],
                        partitions,
                    }];
                    encode_fetch_response(&mut out, version, &topics).unwrap();
                }
                other => panic!("unexpected request {other}"),
            }
            let mut framed = i32::try_from(out.len()).unwrap().to_be_bytes().to_vec();
            framed.extend_from_slice(&out);
            socket.write_all(&framed).await?;
        }
    }

    fn seen(&self) -> Vec<Seen> {
        self.seen.lock().clone()
    }

    /// Wait for a request that asks partition 0 for `offset`.
    async fn wait_for(&self, offset: i64) {
        for _ in 0..500 {
            if self.seen().iter().any(|seen| seen.asked(0) == Some(offset)) {
                return;
            }
            tokio::time::sleep(Duration::from_millis(2)).await;
        }
        panic!("no request for offset {offset}: {:?}", self.seen());
    }
}

fn batch(base: i64, count: i64) -> RecordBatch {
    let records = (base..base + count)
        .map(|offset| Record {
            offset: 0,
            timestamp: 0,
            key: None,
            value: Some(Bytes::copy_from_slice(&offset.to_be_bytes())),
            headers: Vec::new(),
        })
        .collect();
    let mut batch = RecordBatch::from_records(records);
    batch.base_offset = base;
    batch
}

/// Fetch once and check that every partition continues where it stopped.
async fn read(consumer: &mut Consumer, next: &mut [i64]) -> usize {
    let records = consumer.fetch().await.expect("fetch");
    for record in records.as_ref() {
        let slot = &mut next[usize::try_from(record.partition()).unwrap()];
        assert_eq!(record.offset(), *slot, "partition {}", record.partition());
        assert_eq!(record.value(), Some(slot.to_be_bytes().as_slice()));
        *slot += 1;
    }
    records.count()
}

/// Read until a request has left on the second connection.
///
/// Returns the offset that request asked partition 0 for.
async fn read_until_ahead(log: &Log, consumer: &mut Consumer, next: &mut [i64]) -> i64 {
    for _ in 0..500 {
        let _ = read(consumer, next).await;
        tokio::time::sleep(Duration::from_millis(2)).await;
        if let Some(seen) = log.seen().last().filter(|seen| seen.conn > 0) {
            if let Some(offset) = seen.asked(0) {
                assert_eq!(offset, next[0], "the request is ahead of this poll");
                return offset;
            }
        }
    }
    panic!("no fetch-ahead: {:?}", log.seen());
}

#[tokio::test]
async fn the_next_fetch_leaves_before_the_application_polls_again() {
    for version in [6, 12] {
        check_the_next_fetch_leaves_before_the_application_polls_again(version).await;
    }
}

async fn check_the_next_fetch_leaves_before_the_application_polls_again(version: i16) {
    let (log, cfg) = Log::start_version(version, 1, 10, 3000).await;
    let mut consumer = Consumer::new(cfg).await.unwrap();
    consumer.assign("t", 0, 0).await.unwrap();
    let mut next = [0];
    let ahead = read_until_ahead(&log, &mut consumer, &mut next).await;
    assert_eq!(ahead, next[0]);
    while next[0] < 3000 {
        assert!(read(&mut consumer, &mut next).await > 0);
    }
    // Nothing is left to read, so the next poll waits at the broker.
    assert_eq!(read(&mut consumer, &mut next).await, 0);
    let seen = log.seen();
    for request in &seen {
        if request.asked(0) == Some(3000) {
            assert!(request.max_wait_ms > 0, "{request:?}");
        } else if request.conn > 0 {
            assert_eq!(request.max_wait_ms, 0, "{request:?}");
        }
    }
    // Every offset was asked for once: no early reply was thrown away.
    let mut asked: Vec<i64> = seen.iter().filter_map(|seen| seen.asked(0)).collect();
    let total = asked.len();
    asked.dedup();
    assert_eq!(asked.len(), total);
    log.ends.lock()[0] = 3005;
    while next[0] < 3005 {
        let _ = read(&mut consumer, &mut next).await;
    }
    consumer.close().await.unwrap();
    for _ in 0..200 {
        if log.open.load(Ordering::SeqCst) == 0 {
            return;
        }
        tokio::time::sleep(Duration::from_millis(5)).await;
    }
    panic!("close left a connection open");
}

#[tokio::test]
async fn a_seek_discards_only_the_partition_it_moved() {
    for version in [6, 12] {
        check_a_seek_discards_only_the_partition_it_moved(version).await;
    }
}

async fn check_a_seek_discards_only_the_partition_it_moved(version: i16) {
    let (log, cfg) = Log::start_version(version, 2, 10, 100_000).await;
    let mut consumer = Consumer::new(cfg).await.unwrap();
    consumer.assign("t", 0, 0).await.unwrap();
    consumer.assign("t", 1, 0).await.unwrap();
    let mut next = [0, 0];
    for target in [0, 7, 50_000] {
        let _ = read_until_ahead(&log, &mut consumer, &mut next).await;
        consumer.seek("t", 0, target).unwrap();
        next[0] = target;
        let other = next[1];
        assert!(read(&mut consumer, &mut next).await > 0);
        assert!(next[1] > other, "the other partition's early reply is used");
    }
    // A seek to the offset already asked for still reads it again.
    let ahead = read_until_ahead(&log, &mut consumer, &mut next).await;
    consumer.seek("t", 0, ahead).unwrap();
    let before = log.seen().len();
    while next[0] == ahead {
        let _ = read(&mut consumer, &mut next).await;
    }
    assert!(log.seen()[before..]
        .iter()
        .any(|seen| seen.asked(0) == Some(ahead)));
    consumer.close().await.unwrap();
}

#[tokio::test]
async fn a_paused_partition_keeps_its_early_reply() {
    let (log, cfg) = Log::start(1, 10, 100_000).await;
    let mut consumer = Consumer::new(cfg.max_wait_ms(5)).await.unwrap();
    consumer.assign("t", 0, 0).await.unwrap();
    let mut next = [0];
    let ahead = read_until_ahead(&log, &mut consumer, &mut next).await;
    consumer.pause([("t", 0)]);
    let sent = log.seen().len();
    for _ in 0..3 {
        assert_eq!(read(&mut consumer, &mut next).await, 0);
    }
    assert_eq!(consumer.position("t", 0).unwrap(), ahead);
    consumer.resume([("t", 0)]);
    assert!(read(&mut consumer, &mut next).await > 0);
    assert!(log.seen()[sent..]
        .iter()
        .all(|seen| seen.asked(0) != Some(ahead)));
    consumer.close().await.unwrap();
}

#[tokio::test]
async fn a_broker_that_serves_one_connection_is_still_read() {
    let (log, cfg) = Log::start(1, 10, 2000).await;
    log.one_conn.store(true, Ordering::SeqCst);
    let mut consumer = Consumer::new(cfg).await.unwrap();
    consumer.assign("t", 0, 0).await.unwrap();
    let mut next = [0];
    while next[0] < 2000 {
        assert!(read(&mut consumer, &mut next).await > 0);
    }
    assert!(log.seen().iter().all(|seen| seen.conn == 0));
    // A failed dial is not repeated for every reply.
    let conns = log.conns.load(Ordering::SeqCst);
    assert!(conns <= 4, "{conns} connections");
    consumer.close().await.unwrap();
}

#[tokio::test]
async fn losing_the_early_request_falls_back_to_an_ordinary_one() {
    let (log, cfg) = Log::start(1, 10, 3000).await;
    let mut consumer = Consumer::new(cfg).await.unwrap();
    consumer.assign("t", 0, 0).await.unwrap();
    let mut next = [0];
    let ahead = read_until_ahead(&log, &mut consumer, &mut next).await;
    log.drop_at.store(ahead + 10, Ordering::SeqCst);
    assert!(read(&mut consumer, &mut next).await > 0);
    log.wait_for(ahead + 10).await;
    while next[0] < 3000 {
        assert!(read(&mut consumer, &mut next).await > 0);
    }
    assert_eq!(log.drop_at.load(Ordering::SeqCst), -1);
    consumer.close().await.unwrap();
}

#[tokio::test]
async fn wakeup_leaves_the_early_reply_for_the_next_poll() {
    let (log, cfg) = Log::start(1, 10, 100_000).await;
    let mut consumer = Consumer::new(cfg).await.unwrap();
    consumer.assign("t", 0, 0).await.unwrap();
    let mut next = [0];
    let _ = read_until_ahead(&log, &mut consumer, &mut next).await;
    consumer.wakeup();
    assert!(matches!(consumer.fetch().await, Err(Error::Wakeup)));
    let sent = log.seen().len();
    let ahead = next[0];
    assert!(read(&mut consumer, &mut next).await > 0);
    assert!(log.seen()[sent..]
        .iter()
        .all(|seen| seen.asked(0) != Some(ahead)));
    consumer.close().await.unwrap();
}

/// Decoding yields, so a caller that gives up can drop the fetch after some
/// partitions were applied. Those records were never returned.
#[tokio::test]
async fn dropping_a_fetch_at_any_point_loses_no_records() {
    for (nodes, buffer) in [(1, 0), (1, 60_000), (3, 0), (3, 60_000)] {
        let (_log, cfg) = Log::start_nodes(nodes, 12, 4, 3000, 1_000_000).await;
        let cfg = cfg.buffer_memory(buffer).max_poll_records(5000);
        let mut consumer = Consumer::new(cfg).await.unwrap();
        for partition in 0..4 {
            consumer.assign("t", partition, 0).await.unwrap();
        }
        let mut next = [0; 4];
        let mut dropped = 0;
        for turns in (0..12).cycle().take(120) {
            // Give up on the poll after `turns`, wherever that is.
            let finished = {
                let fetch = consumer.fetch();
                tokio::pin!(fetch);
                let mut polls = 0;
                std::future::poll_fn(|cx| {
                    if polls == turns {
                        return Poll::Ready(None);
                    }
                    polls += 1;
                    fetch
                        .as_mut()
                        .poll(cx)
                        .map(|records| Some(records.unwrap()))
                })
                .await
            };
            match finished {
                Some(records) => {
                    for record in records.as_ref() {
                        let slot = &mut next[usize::try_from(record.partition()).unwrap()];
                        assert_eq!(record.offset(), *slot, "after {dropped} drops");
                        *slot += 1;
                    }
                }
                None => dropped += 1,
            }
            for _ in 0..2 {
                let _ = read(&mut consumer, &mut next).await;
            }
        }
        assert!(dropped > 10, "{dropped}");
        consumer.close().await.unwrap();
    }
}

/// Start a consumer at offset 0 of every partition.
async fn assigned(cfg: ConsumerConfig, partitions: i32) -> Consumer {
    let mut consumer = Consumer::new(cfg).await.unwrap();
    for partition in 0..partitions {
        consumer.assign("t", partition, 0).await.unwrap();
    }
    consumer
}

/// Read until every broker has an early request in flight or answered.
async fn read_until_all_ahead(log: &Log, consumer: &mut Consumer, next: &mut [i64]) {
    for _ in 0..500 {
        let sent = log.seen().len();
        let _ = read(consumer, next).await;
        tokio::time::sleep(Duration::from_millis(5)).await;
        let seen = log.seen();
        let ahead = |node| {
            seen[sent..]
                .iter()
                .any(|seen| seen.node == node && seen.max_wait_ms == 0)
        };
        if (0..3).all(ahead) {
            return;
        }
    }
    panic!("no fetch-ahead from every broker: {:?}", log.seen());
}

#[tokio::test]
async fn every_leader_is_asked_ahead() {
    for version in [6, 12] {
        let (log, cfg) = Log::start_nodes(3, version, 6, 10, 2000).await;
        let mut consumer = assigned(cfg, 6).await;
        let mut next = [0; 6];
        read_until_all_ahead(&log, &mut consumer, &mut next).await;
        while next.iter().any(|next| *next < 2000) {
            let _ = read(&mut consumer, &mut next).await;
        }
        // No early reply was thrown away: each offset was asked for once.
        let seen = log.seen();
        for partition in 0..6 {
            let mut asked: Vec<i64> = seen
                .iter()
                .filter_map(|seen| seen.asked(partition))
                .filter(|offset| *offset < 2000)
                .collect();
            let total = asked.len();
            asked.dedup();
            assert_eq!(asked.len(), total, "partition {partition}");
        }
        consumer.close().await.unwrap();
        for _ in 0..200 {
            if log.open.load(Ordering::SeqCst) == 0 {
                break;
            }
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
        assert_eq!(
            log.open.load(Ordering::SeqCst),
            0,
            "close left a connection"
        );
    }
}

#[tokio::test]
async fn a_caught_up_leader_does_not_slow_the_others() {
    let (log, cfg) = Log::start_nodes(3, 12, 3, 10, 1_000_000).await;
    log.ends.lock()[1] = 0;
    let mut consumer = assigned(cfg.max_wait_ms(500), 3).await;
    let mut next = [0; 3];
    for _ in 0..5 {
        let _ = read(&mut consumer, &mut next).await;
    }
    // Waiting for the third leader would hold every poll for 10 ms.
    let mut quick = 0;
    for _ in 0..100 {
        let started = std::time::Instant::now();
        assert!(read(&mut consumer, &mut next).await > 0);
        quick += usize::from(started.elapsed() < Duration::from_millis(8));
    }
    assert!(quick > 25, "{quick} quick polls of 100");
    // Its records are still delivered when they arrive.
    log.ends.lock()[1] = 5;
    while next[1] < 5 {
        let _ = read(&mut consumer, &mut next).await;
    }
    consumer.close().await.unwrap();
}

#[tokio::test]
async fn seek_and_pause_with_several_early_replies() {
    for version in [6, 12] {
        let (log, cfg) = Log::start_nodes(3, version, 6, 10, 1_000_000).await;
        let mut consumer = assigned(cfg, 6).await;
        let mut next = [0; 6];
        for target in [0, 7, 50_000] {
            read_until_all_ahead(&log, &mut consumer, &mut next).await;
            for partition in [0, 4] {
                consumer.seek("t", partition, target).unwrap();
                next[usize::try_from(partition).unwrap()] = target;
            }
            consumer.pause([("t", 2)]);
            let held = next[2];
            for _ in 0..5 {
                let _ = read(&mut consumer, &mut next).await;
            }
            assert_eq!(next[2], held, "a paused partition was delivered");
            consumer.resume([("t", 2)]);
            while next[0] == target || next[2] == held || next[4] == target {
                let _ = read(&mut consumer, &mut next).await;
            }
        }
        consumer.close().await.unwrap();
    }
}

#[tokio::test]
async fn losing_one_early_request_keeps_the_others() {
    let (log, cfg) = Log::start_nodes(3, 12, 3, 10, 5000).await;
    let mut consumer = assigned(cfg, 3).await;
    let mut next = [0; 3];
    read_until_all_ahead(&log, &mut consumer, &mut next).await;
    log.drop_at.store(3000, Ordering::SeqCst);
    while next.iter().any(|next| *next < 5000) {
        let _ = read(&mut consumer, &mut next).await;
    }
    assert_eq!(log.drop_at.load(Ordering::SeqCst), -1);
    consumer.close().await.unwrap();
}

/// The old leader's early reply and the new leader's can hold the same records.
#[tokio::test]
async fn a_partition_held_by_two_leaders_is_read_once() {
    let (log, cfg) = Log::start_nodes(2, 12, 4, 10, 1_000_000).await;
    log.slow_handover.store(true, Ordering::SeqCst);
    let mut consumer = assigned(cfg, 4).await;
    let mut next = [0; 4];
    for round in 0..40 {
        for _ in 0..3 {
            let _ = read(&mut consumer, &mut next).await;
            tokio::time::sleep(Duration::from_millis(2)).await;
        }
        // The refused partition makes the consumer learn about the other one.
        let (zero, one) = if round % 2 == 0 { (1, 0) } else { (0, 1) };
        let mut leaders = log.leaders.lock();
        leaders[0] = zero;
        leaders[1] = one;
    }
    assert!(next.iter().all(|next| *next > 0));
    consumer.close().await.unwrap();
}

#[tokio::test]
async fn partitions_that_change_leader_are_read_once() {
    for version in [6, 12] {
        let (log, cfg) = Log::start_nodes(3, version, 6, 10, 1_000_000).await;
        let mut consumer = assigned(cfg.max_wait_ms(20), 6).await;
        let mut next = [0; 6];
        for round in 0..60usize {
            log.leaders.lock()[round % 6] = i32::try_from((round / 2) % 3).unwrap();
            for _ in 0..round % 5 {
                let _ = read(&mut consumer, &mut next).await;
            }
        }
        let before = next;
        for _ in 0..500 {
            let _ = read(&mut consumer, &mut next).await;
            if next.iter().zip(&before).all(|(next, before)| next > before) {
                break;
            }
        }
        assert!(next.iter().zip(&before).all(|(next, before)| next > before));
        consumer.close().await.unwrap();
    }
}
