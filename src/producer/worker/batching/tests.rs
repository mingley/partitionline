use super::super::super::complete::{fail_pendings, fail_record};
use super::super::super::config::ProducerConfig;
use super::super::super::record::RecordMetadata;
use super::super::super::sequences::SettledSequences;
use super::super::super::worker::{ProduceGroupScratch, WorkerLease};
use super::super::acks::AckIndex;
use super::super::handle::WorkerAdmission;
use super::super::{in_flight::InFlight, topic_ids::ProduceTopicIds};
use super::*;
use crate::error::Result;
use crate::net::BrokerConn;
use crate::producer::test_support::*;
use crate::producer::worker::backlog::PendingQueue;
use crate::producer::worker::grouping::Grouper;
use crate::protocol::records::{CompressScratch, RecordBatch};
use bytes::{Bytes, BytesMut};
use std::collections::{HashMap, VecDeque};
use std::sync::atomic::Ordering;
use tokio::sync::{mpsc, oneshot};

#[test]
fn an_elapsed_linger_does_not_arm_an_immediate_timer() {
    let now = Instant::now();
    let started = now - Duration::from_millis(50);
    assert_eq!(
        Worker::worker_wake_delay(Duration::from_millis(10), Some(started), None, now),
        None,
        "an elapsed linger armed a zero sleep"
    );
    assert_eq!(
        Worker::worker_wake_delay(
            Duration::from_millis(10),
            Some(started),
            Some(now + Duration::from_millis(500)),
            now
        ),
        Some(Duration::from_millis(500))
    );
    assert_eq!(
        Worker::worker_wake_delay(
            Duration::from_millis(100),
            Some(now - Duration::from_millis(20)),
            Some(now + Duration::from_secs(5)),
            now
        ),
        Some(Duration::from_millis(80))
    );
    assert_eq!(
        Worker::worker_wake_delay(Duration::ZERO, None, Some(now), now),
        None
    );
}

fn records_of(groups: ProduceGroups) -> Vec<Pending> {
    groups.into_iter().flat_map(|group| group.2).collect()
}

type DrainReceipts = Vec<oneshot::Receiver<Result<RecordMetadata>>>;

async fn drain_pending_fixture(n: usize) -> (Worker, DrainReceipts) {
    pending_worker_fixture(n, None).await
}

async fn pending_worker_fixture(
    n: usize,
    retry_tx: Option<mpsc::UnboundedSender<Pending>>,
) -> (Worker, DrainReceipts) {
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap().to_string();
    let meta = BrokerConn::connect(&addr, "drain-meta", Duration::from_secs(1))
        .await
        .unwrap();
    let (_meta_peer, _) = listener.accept().await.unwrap();
    let conn = BrokerConn::connect(&addr, "drain-worker", Duration::from_secs(1))
        .await
        .unwrap();
    let (_worker_peer, _) = listener.accept().await.unwrap();
    let mut shared = test_shared(ProducerConfig::default(), meta);
    if let Some(retry_tx) = retry_tx {
        Arc::get_mut(&mut shared).unwrap().retry_tx = retry_tx;
    }
    let (_data, data_rx) = crate::producer::worker::queue::channel(1);
    let (_ctrl, ctrl_rx) = mpsc::channel(1);
    let id = Arc::new(());
    let admission = Arc::new(WorkerAdmission::for_producer(Arc::clone(&shared.closed)));
    let mut pending = Vec::with_capacity(n);
    let mut receivers = Vec::with_capacity(n);
    let deadline = Instant::now() + Duration::from_secs(60);
    for index in 0..n {
        let (tx, rx) = oneshot::channel();
        let partition = i32::try_from(index).unwrap();
        let mut record = queued("drain-fixture", Some(partition));
        record.rec.value = Some(Bytes::from_static(b"x"));
        record.size = record_size(&record.rec);
        record.deadline = if index == 0 {
            deadline
        } else {
            deadline + Duration::from_secs(1)
        };
        record.tx = Some(tx);
        pending.push(record);
        receivers.push(rx);
    }
    let pending_estimate = pending.iter().map(Pending::wire_size).sum();
    shared
        .buffered_bytes
        .store(u64::try_from(n).unwrap_or(u64::MAX), Ordering::SeqCst);
    shared.closed.store(true, Ordering::SeqCst);
    let live = WorkerLease::register(&shared);
    let worker = Worker {
        id,
        admission,
        node_id: 1,
        throttle: shared.broker_throttle(1),
        conn,
        data: data_rx,
        ctrl: ctrl_rx,
        shared,
        write_buf: BytesMut::new(),
        pending: pending.into(),
        sent: SettledSequences::default(),
        pending_estimate,
        earliest_deadline: Some(deadline),
        in_flight: VecDeque::new(),
        fail: None,
        compress_scratch: CompressScratch::default(),
        grouper: Grouper::default(),
        group_scratch: ProduceGroupScratch::default(),
        ack_index: AckIndex::default(),
        ack_slots: Vec::new(),
        spare_acks: Vec::new(),
        ack_requested: HashMap::new(),
        ack_seen: HashMap::new(),
        ack_tracker: None,
        _live: live,
    };
    (worker, receivers)
}

#[tokio::test]
async fn retry_linger_uses_the_original_enqueue_time() {
    let (mut worker, _receipts) = drain_pending_fixture(1).await;
    let now = Instant::now();
    let queued = now - worker.shared.cfg.linger;
    worker.pending.record_mut(0).queued_at = queued;
    // A fresh record still starts its usual worker-local linger.
    let fresh = worker.new_linger_start();
    assert!(fresh.is_some_and(|start| start >= now));

    worker.pending.record_mut(0).retry = 1;
    assert_eq!(worker.new_linger_start(), Some(queued));
    assert!(worker.can_fire(worker.new_linger_start()));

    // An early retry only consumes the time already spent in the queue.
    let recent = Instant::now();
    worker.pending.record_mut(0).queued_at = recent;
    assert_eq!(worker.new_linger_start(), Some(recent));
}

async fn check_drain(count: usize, total: usize) {
    let (mut worker, mut receivers) = drain_pending_fixture(total).await;
    let retained: Vec<_> = worker.pending.iter().skip(count).collect();
    let retained_estimate: usize = retained.iter().map(|pending| pending.wire_size()).sum();
    let retained_deadline = retained.iter().map(|pending| pending.deadline).min();
    let mut batch = records_of(worker.take_batch(count));
    assert_eq!(batch.len(), count);
    assert_eq!(worker.pending.fresh_len(), total - count);
    assert_eq!(worker.pending_estimate, retained_estimate);
    assert_eq!(worker.earliest_deadline, retained_deadline);
    for (index, pending) in batch.iter().chain(worker.pending.iter()).enumerate() {
        assert_eq!(pending.rec.partition, Some(i32::try_from(index).unwrap()));
    }

    let shared = Arc::clone(&worker.shared);
    fail_pendings(&shared, &mut batch, &Error::Closed);
    drop(worker);
    assert_eq!(shared.buffered_bytes.load(Ordering::SeqCst), 0);
    assert!(receivers
        .iter_mut()
        .all(|rx| matches!(rx.try_recv(), Ok(Err(Error::Closed)))));
}

#[test]
fn a_pending_queue_reports_the_soonest_deadline() {
    let start = Instant::now();
    let due = |seconds: u64| start + Duration::from_secs(seconds);
    let record = |seconds: u64| {
        let mut record = queued("orders", Some(i32::try_from(seconds).unwrap()));
        record.deadline = due(seconds);
        record
    };
    let mut queue = PendingQueue::default();
    assert_eq!(queue.earliest_deadline(), None);
    // A retried record can be due before the ones queued ahead of it.
    for seconds in [5, 7, 3, 9] {
        queue.push(record(seconds));
    }
    assert_eq!(queue.earliest_deadline(), Some(due(3)));
    let first = Grouper::default().take_batch(&mut queue, 3, usize::MAX);
    assert_eq!(records_of(first).len(), 3);
    assert_eq!(queue.earliest_deadline(), Some(due(9)));
    assert_eq!(queue.take().len(), 1);
    queue.received = vec![record(6), record(5)];
    queue.accept_received();
    assert_eq!(queue.earliest_deadline(), Some(due(5)));
    assert_eq!((queue.take().len(), queue.received.len()), (2, 0));
    // An emptied queue starts in order again.
    queue.push(record(4));
    queue.push(record(6));
    assert_eq!(queue.earliest_deadline(), Some(due(4)));
    // Large receives keep their own buffers. Order holds across them.
    let mut sent = Vec::new();
    for from in [10, 200, 210, 400] {
        queue.received.extend((from..from + from / 2).map(record));
        queue.accept_received();
        sent.extend(queue.pop_first().map(|r| r.deadline));
    }
    let left = queue.fresh_len();
    assert_eq!(queue.iter().count(), left);
    sent.extend(std::iter::from_fn(|| queue.pop_first()).map(|r| r.deadline));
    let seconds = [4, 6].into_iter();
    let expected = [10, 200, 210, 400]
        .into_iter()
        .flat_map(|from| from..from + from / 2);
    assert_eq!(sent, seconds.chain(expected).map(due).collect::<Vec<_>>());
    assert!(queue.is_empty() && queue.earliest_deadline().is_none());
}

#[tokio::test]
async fn a_connection_closed_by_the_idle_watch_retries_its_records() {
    let (retry_tx, mut retries) = mpsc::unbounded_channel();
    let (mut worker, mut receipts) = pending_worker_fixture(3, Some(retry_tx)).await;
    worker.shared.closed.store(false, Ordering::SeqCst);
    let groups = worker.take_batch(2);
    worker.in_flight.push_back(InFlight {
        correlation: 1,
        version: 9,
        topic_ids: ProduceTopicIds::Empty,
        groups,
        deadline: Instant::now() + Duration::from_secs(60),
    });
    worker.connection_failed(Error::Closed).unwrap();
    // Sent records go first, then the one still queued.
    for partition in 0..3 {
        let retried = retries.try_recv().unwrap();
        assert_eq!(retried.rec.partition, Some(partition));
        assert_eq!(retried.retry, 1);
        assert!(receipts[usize::try_from(partition).unwrap()]
            .try_recv()
            .is_err());
        fail_record(&worker.shared, retried, &Error::Timeout);
    }
    assert!(worker.in_flight.is_empty() && worker.pending.is_empty());
}

#[tokio::test]
async fn purging_removes_only_expired_records() {
    let (mut worker, mut receipts) = drain_pending_fixture(4).await;
    let past = Instant::now() - Duration::from_secs(1);
    for index in [1, 3] {
        worker.pending.record_mut(index).deadline = past;
    }
    worker.recompute_pending_estimate();
    worker.purge_expired_pending();
    let kept: Vec<_> = worker.pending.iter().map(|p| p.rec.partition).collect();
    assert_eq!(kept, [Some(0), Some(2)]);
    let estimated: usize = worker.pending.iter().map(Pending::wire_size).sum();
    assert_eq!(worker.pending_estimate, estimated);
    for index in [1, 3] {
        assert!(matches!(
            receipts[index].try_recv(),
            Ok(Err(Error::Timeout))
        ));
    }
    for index in [0, 2] {
        assert!(receipts[index].try_recv().is_err());
    }
}

#[tokio::test(flavor = "current_thread")]
async fn drain_pending_keeps_order_and_totals_for_the_retained_suffix() {
    for (count, total) in [(1, 65), (64, 65), (65, 65)] {
        check_drain(count, total).await;
    }
}

fn take(records: Vec<Pending>, max_records: usize, max_bytes: usize) -> usize {
    let mut queue = PendingQueue::from(records);
    let groups = Grouper::default().take_batch(&mut queue, max_records, max_bytes);
    records_of(groups).len()
}

#[test]
fn a_batch_charges_one_overhead_per_partition() {
    let same = || vec![queued("t", Some(0)), queued("t", Some(0))];
    let mixed = || vec![queued("t", Some(0)), queued("t", Some(1))];
    let overhead = usize::try_from(RecordBatch::RECORD_BATCH_OVERHEAD).unwrap();
    let record = queued("t", Some(0)).wire_size();
    let one = record + overhead;
    assert_eq!(take(same(), 10, one), 1);
    assert_eq!(take(same(), 10, one + record), 2);
    assert_eq!(take(mixed(), 10, one + record), 1);
    assert_eq!(take(mixed(), 10, one + record + overhead), 2);
    // A record over the limit still travels, alone.
    assert_eq!(take(same(), 10, 1), 1);
    assert_eq!(take(same(), 1, usize::MAX), 1);
    assert_eq!(take(Vec::new(), 10, usize::MAX), 0);
}

#[test]
fn a_retried_batch_is_sent_whole_and_before_newer_ones() {
    let record = |partition, base: Option<i64>, len| {
        let mut pending = queued("t", Some(partition));
        pending.batch_base_seq = base;
        pending.batch_len = len;
        pending
    };
    let mut queue = PendingQueue::default();
    // New records land between the members, and batch 5 is back before 2.
    queue.push(record(0, Some(5), 1));
    queue.push(record(0, Some(2), 3));
    queue.push(record(0, None, 1));
    queue.push(record(0, Some(2), 3));
    queue.push(record(1, Some(2), 1));
    assert_eq!((queue.fresh_len(), queue.iter().count()), (1, 5));
    let sent = |groups: ProduceGroups| {
        let mut sent: Vec<_> = groups
            .iter()
            .map(|(_, partition, records)| (*partition, records[0].batch_base_seq, records.len()))
            .collect();
        sent.sort_unstable();
        sent
    };
    assert_eq!(
        sent(queue.take_sequenced(usize::MAX, |_| true)),
        [(1, Some(2), 1)]
    );
    assert!(!queue.has_sequenced(|_| true));
    queue.push(record(0, Some(2), 3));
    queue.push(record(1, Some(9), 1));
    // The size limit never splits a batch or stops the first one.
    assert_eq!(sent(queue.take_sequenced(1, |_| true)), [(0, Some(2), 3)]);
    assert_eq!(
        sent(queue.take_sequenced(usize::MAX, |_| true)),
        [(0, Some(5), 1), (1, Some(9), 1)]
    );
    assert!(!queue.has_sequenced(|_| true) && !queue.is_empty());
    assert_eq!(queue.take().len(), 1);
    assert!(queue.is_empty());
}

#[test]
fn groups_keep_partition_order_and_share_the_first_topic_handle() {
    let mut grouper = Grouper::default();
    // Every record has its own handle for its topic name.
    let batch = || {
        [
            ("orders", 1),
            ("orders", 0),
            ("pay", 0),
            ("orders", 1),
            ("pay", 0),
        ]
        .into_iter()
        .enumerate()
        .map(|(at, (topic, partition))| {
            let mut record = queued(topic, Some(partition));
            record.rec.timestamp = i64::try_from(at).ok();
            record
        })
        .collect::<Vec<_>>()
    };
    for _ in 0..2 {
        let records = batch();
        let orders = Arc::clone(&records[0].rec.topic);
        let groups = grouper.group(records);
        let seen: Vec<_> = groups
            .iter()
            .map(|(topic, partition, records)| {
                let times: Vec<_> = records.iter().filter_map(|r| r.rec.timestamp).collect();
                (topic.as_ref(), *partition, times)
            })
            .collect();
        assert_eq!(
            seen,
            [
                ("orders", 1, vec![0, 3]),
                ("orders", 0, vec![1]),
                ("pay", 0, vec![2, 4]),
            ]
        );
        assert!(Arc::ptr_eq(&groups[0].0, &orders) && Arc::ptr_eq(&groups[1].0, &orders));
    }
    let one = grouper.group(vec![queued("orders", Some(0)), queued("orders", Some(0))]);
    assert!(matches!(one, ProduceGroups::One((_, 0, records)) if records.len() == 2));
}

#[test]
fn grouping_reuses_record_and_group_lists() {
    let mut grouper = Grouper::default();
    grouper.stash_list(Vec::with_capacity(8));
    grouper.stash_groups(Vec::with_capacity(4));
    let groups = grouper.group(vec![queued("t", Some(0)), queued("t", Some(1))]);
    let ProduceGroups::Many(groups) = groups else {
        panic!("expected two partitions");
    };
    assert!(groups[0].2.capacity() >= 8);
    // The stashed group list holds the next batch.
    let next = grouper.group(vec![queued("t", Some(0)), queued("t", Some(1))]);
    assert!(matches!(next, ProduceGroups::Many(groups) if groups.capacity() >= 4));
}
