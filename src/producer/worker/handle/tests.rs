use super::super::super::complete::fail_record;
use super::super::super::config::ProducerConfig;
use super::super::super::record::ProduceRecord;
use super::super::super::sequences::SettledSequences;
use super::super::super::worker::{ProduceGroupScratch, Worker, WorkerLease};
use super::super::acks::AckIndex;
use super::super::slots::retire_worker_nudge;
use super::*;
use crate::cluster::Cluster;
use crate::error::Error;
use crate::net::BrokerConn;
use crate::producer::test_support::*;
use crate::producer::worker::backlog::PendingQueue;
use crate::producer::worker::grouping::Grouper;
use crate::producer::{Inner, Producer};
use crate::protocol::api::MetadataResponse;
use crate::protocol::records::CompressScratch;
use bytes::{Bytes, BytesMut};
use std::collections::{HashMap, VecDeque};
use std::time::{Duration, Instant};

#[tokio::test(flavor = "current_thread")]
async fn unpolled_retired_worker_is_counted_until_its_resources_drop() {
    use tokio::io::AsyncReadExt;

    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap().to_string();
    let meta = BrokerConn::connect(&addr, "unpolled-meta", Duration::from_secs(1))
        .await
        .unwrap();
    let (_meta_peer, _) = listener.accept().await.unwrap();
    let conn = BrokerConn::connect(&addr, "unpolled-worker", Duration::from_secs(1))
        .await
        .unwrap();
    let (mut worker_peer, _) = listener.accept().await.unwrap();
    let shared = test_shared(ProducerConfig::default(), meta);
    let (data, data_rx) = crate::producer::worker::queue::channel(1);
    let (ctrl, ctrl_rx) = mpsc::channel(1);
    let id = Arc::new(());
    let admission = Arc::new(WorkerAdmission::for_producer(Arc::clone(&shared.closed)));
    let worker = Worker {
        id: Arc::clone(&id),
        admission: Arc::clone(&admission),
        node_id: 1,
        throttle: shared.broker_throttle(1),
        conn,
        data: data_rx,
        ctrl: ctrl_rx,
        shared: Arc::clone(&shared),
        write_buf: BytesMut::new(),
        pending: PendingQueue::default(),
        sent: SettledSequences::default(),
        pending_estimate: 0,
        earliest_deadline: None,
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
        _live: WorkerLease::register(&shared),
    };
    let handle = WorkerHandle::new(
        Arc::clone(&id),
        admission,
        data,
        ctrl,
        Arc::new(tokio::spawn(worker.run())),
    );
    let cached = Arc::new(handle.clone());
    let _previous = shared.nodes.lock().insert(1, vec![Some(handle)]);
    let (result, outcome) = oneshot::channel();
    let mut pending = queued("t", Some(0));
    pending.rec.value = Some(Bytes::from_static(b"value"));
    pending.size = record_size(&pending.rec);
    pending.tx = Some(result);
    shared.buffered_bytes.store(5, Ordering::SeqCst);
    assert!(cached.try_send(pending).is_ok());
    let retired = retire_worker_nudge(&shared, 1, &id).unwrap();
    // No await has run since spawn on this current-thread runtime. The
    // owned Worker must already be counted even before its first poll.
    assert!(!cached.task.is_finished());
    assert_eq!(
        shared.live_workers.load(Ordering::SeqCst),
        1,
        "an unpolled retired worker was invisible to shutdown"
    );
    shared.closed.store(true, Ordering::SeqCst);
    cached.task.abort();
    tokio::time::timeout(Duration::from_secs(1), async {
        while !cached.task.is_finished() {
            tokio::task::yield_now().await;
        }
    })
    .await
    .expect("unpolled worker cancellation did not finish");
    assert_eq!(shared.live_workers.load(Ordering::SeqCst), 0);
    assert_eq!(shared.buffered_bytes.load(Ordering::SeqCst), 0);
    assert_eq!(shared.retries_out.load(Ordering::SeqCst), 0);
    assert_eq!(shared.m_errors.load(Ordering::SeqCst), 1);
    assert!(cached.data.is_closed());
    assert!(matches!(outcome.await, Ok(Err(Error::Closed))));
    let mut byte = [0_u8; 1];
    assert_eq!(
        tokio::time::timeout(Duration::from_secs(1), worker_peer.read(&mut byte))
            .await
            .expect("unpolled worker socket stayed open")
            .unwrap(),
        0
    );
    drop(retired);
    drop(cached);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn retired_worker_live_count_and_shutdown_wait_for_drop_callbacks() {
    use tokio::io::AsyncReadExt;

    type ReleaseLatch = Arc<(parking_lot::Mutex<bool>, parking_lot::Condvar)>;
    struct BlockCleanup {
        entered: Arc<Notify>,
        release: ReleaseLatch,
    }
    impl crate::interceptor::ProducerInterceptor for BlockCleanup {
        fn on_error(&self, _error: &Error) {
            self.entered.notify_one();
            let (released, changed) = &*self.release;
            let mut released = released.lock();
            while !*released {
                changed.wait(&mut released);
            }
        }
    }
    struct ReleaseOnDrop(ReleaseLatch);
    impl Drop for ReleaseOnDrop {
        fn drop(&mut self) {
            let (released, changed) = &*self.0;
            *released.lock() = true;
            let _notified = changed.notify_all();
        }
    }
    let entered = Arc::new(Notify::new());
    let release = Arc::new((parking_lot::Mutex::new(false), parking_lot::Condvar::new()));
    // An expected baseline assertion failure must still release the runtime thread.
    let release_on_drop = ReleaseOnDrop(Arc::clone(&release));
    let cfg = ProducerConfig::default()
        .linger(Duration::from_secs(30))
        .interceptor(BlockCleanup {
            entered: Arc::clone(&entered),
            release,
        });
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap().to_string();
    let meta = BrokerConn::connect(&addr, "retired-drop-meta", Duration::from_secs(1))
        .await
        .unwrap();
    let (_meta_peer, _) = listener.accept().await.unwrap();
    let conn = BrokerConn::connect(&addr, "retired-drop-worker", Duration::from_secs(1))
        .await
        .unwrap();
    let (mut worker_peer, _) = listener.accept().await.unwrap();
    let shared = test_shared(cfg, meta);
    let (data, data_rx) = crate::producer::worker::queue::channel(1);
    let (ctrl, ctrl_rx) = mpsc::channel(1);
    let id = Arc::new(());
    let admission = Arc::new(WorkerAdmission::for_producer(Arc::clone(&shared.closed)));
    let worker = Worker {
        id: Arc::clone(&id),
        admission: Arc::clone(&admission),
        node_id: 1,
        throttle: shared.broker_throttle(1),
        conn,
        data: data_rx,
        ctrl: ctrl_rx,
        shared: Arc::clone(&shared),
        write_buf: BytesMut::new(),
        pending: PendingQueue::default(),
        sent: SettledSequences::default(),
        pending_estimate: 0,
        earliest_deadline: None,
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
        _live: WorkerLease::register(&shared),
    };
    let handle = WorkerHandle::new(
        Arc::clone(&id),
        admission,
        data,
        ctrl,
        Arc::new(tokio::spawn(worker.run())),
    );
    let cached = Arc::new(handle.clone());
    let _previous = shared.nodes.lock().insert(1, vec![Some(handle)]);
    tokio::time::timeout(Duration::from_secs(1), async {
        while shared.live_workers.load(Ordering::SeqCst) == 0 {
            tokio::task::yield_now().await;
        }
    })
    .await
    .expect("worker did not start");
    let (result, mut outcome) = oneshot::channel();
    let mut pending = queued("t", Some(0));
    pending.rec.value = Some(Bytes::from_static(b"value"));
    pending.size = record_size(&pending.rec);
    pending.tx = Some(result);
    pending.deadline = Instant::now() + Duration::from_secs(60);
    shared.buffered_bytes.store(5, Ordering::SeqCst);
    assert!(cached.try_send(pending).is_ok());
    let retired = retire_worker_nudge(&shared, 1, &id).unwrap();
    tokio::time::timeout(Duration::from_secs(1), entered.notified())
        .await
        .expect("retired worker did not enter its Drop callback");
    assert!(!cached.task.is_finished());
    assert_eq!(
        shared.live_workers.load(Ordering::SeqCst),
        1,
        "live count reached zero before retired-worker cleanup finished"
    );
    assert!(cached.data.is_closed());
    assert!(matches!(
        outcome.try_recv(),
        Err(oneshot::error::TryRecvError::Empty)
    ));
    let producer = Producer {
        inner: Arc::new(Inner {
            shared: Arc::clone(&shared),
        }),
    };
    let closing = tokio::spawn(async move {
        producer
            .shutdown_workers(Some(Instant::now() + Duration::from_secs(5)))
            .await;
    });
    tokio::time::timeout(Duration::from_secs(1), async {
        while !shared.closed.load(Ordering::SeqCst) {
            tokio::task::yield_now().await;
        }
    })
    .await
    .expect("shutdown did not start");
    for _ in 0..32 {
        tokio::task::yield_now().await;
    }
    assert!(
        !closing.is_finished(),
        "shutdown passed the outstanding callback"
    );
    drop(release_on_drop);
    tokio::time::timeout(Duration::from_secs(1), closing)
        .await
        .expect("shutdown did not finish after callback release")
        .unwrap();
    tokio::time::timeout(Duration::from_secs(1), async {
        while !cached.task.is_finished() {
            tokio::task::yield_now().await;
        }
    })
    .await
    .expect("retired task did not publish completion");
    assert_eq!(shared.live_workers.load(Ordering::SeqCst), 0);
    assert_eq!(shared.buffered_bytes.load(Ordering::SeqCst), 0);
    assert_eq!(shared.retries_out.load(Ordering::SeqCst), 0);
    assert!(matches!(outcome.await, Ok(Err(Error::Closed))));
    let mut byte = [0_u8; 1];
    assert_eq!(
        tokio::time::timeout(Duration::from_secs(1), worker_peer.read(&mut byte))
            .await
            .expect("worker socket did not close")
            .unwrap(),
        0
    );
    drop(retired);
    drop(cached);
}

#[tokio::test(flavor = "current_thread")]
async fn ready_reservation_does_not_bypass_an_earlier_capacity_waiter() {
    let (worker, mut rx) = admission_worker(1);
    assert!(worker.try_send(queued("t", Some(0))).is_ok());
    let first = worker.reserve();
    tokio::pin!(first);
    assert!(
        std::future::poll_fn(|context| {
            std::task::Poll::Ready(std::future::Future::poll(first.as_mut(), context).is_pending())
        })
        .await
    );
    assert_eq!(rx.try_recv().unwrap().rec.partition, Some(0));

    // The released channel slot belongs to the already registered waiter.
    // A later try_reserve fast path must respect the semaphore's FIFO queue.
    let second = worker.reserve();
    tokio::pin!(second);
    assert!(
        std::future::poll_fn(|context| {
            std::task::Poll::Ready(std::future::Future::poll(second.as_mut(), context).is_pending())
        })
        .await
    );
    let first = tokio::time::timeout(Duration::from_secs(1), first.as_mut())
        .await
        .expect("the first capacity waiter did not wake")
        .unwrap();
    assert!(first.send(queued("t", Some(1))).is_ok());
    assert_eq!(rx.try_recv().unwrap().rec.partition, Some(1));
    let second = tokio::time::timeout(Duration::from_secs(1), second.as_mut())
        .await
        .expect("the second capacity waiter did not wake")
        .unwrap();
    assert!(second.send(queued("t", Some(2))).is_ok());
    assert_eq!(rx.try_recv().unwrap().rec.partition, Some(2));
    assert!(rx.try_recv().is_err());
}

#[tokio::test(flavor = "current_thread")]
async fn concurrent_last_worker_handle_drops_cancel_the_task_with_observers() {
    struct MarkDropped(Arc<AtomicBool>);
    impl Drop for MarkDropped {
        fn drop(&mut self) {
            self.0.store(true, Ordering::Release);
        }
    }
    struct AbortOnDrop(tokio::task::AbortHandle);
    impl Drop for AbortOnDrop {
        fn drop(&mut self) {
            self.0.abort();
        }
    }
    let dropped = Arc::new(AtomicBool::new(false));
    let mark = MarkDropped(Arc::clone(&dropped));
    // A raw task observer, like test_worker_tasks(), must not extend the
    // lifetime of the worker owner. Keeping it also makes the old sampled
    // strong-count failure deterministic for either thread schedule.
    let task = Arc::new(tokio::spawn(async move {
        let _mark = mark;
        std::future::pending::<()>().await;
    }));
    let watch = task.abort_handle();
    let _cleanup = AbortOnDrop(watch.clone());
    let admission = Arc::new(WorkerAdmission::new());
    let (data, _data_rx) = crate::producer::worker::queue::channel(1);
    let (ctrl, _ctrl_rx) = mpsc::channel(1);
    let first = WorkerHandle::new(
        Arc::new(()),
        Arc::clone(&admission),
        data,
        ctrl,
        Arc::clone(&task),
    );
    let second = first.clone();
    let transient = first.clone();
    drop(transient);
    assert!(admission.is_accepting());
    assert!(
        !watch.is_finished(),
        "dropping one clone stopped the worker"
    );
    let start = Arc::new(std::sync::Barrier::new(3));
    std::thread::scope(|scope| {
        let first_start = Arc::clone(&start);
        let first = scope.spawn(move || {
            let _arrival = first_start.wait();
            drop(first);
        });
        let second_start = Arc::clone(&start);
        let second = scope.spawn(move || {
            let _arrival = second_start.wait();
            drop(second);
        });
        let _arrival = start.wait();
        first.join().unwrap();
        second.join().unwrap();
    });
    tokio::time::timeout(Duration::from_secs(1), async {
        while !watch.is_finished() {
            tokio::task::yield_now().await;
        }
    })
    .await
    .expect("last worker owners detached the task while an observer remained");
    assert!(dropped.load(Ordering::Acquire));
    assert!(!admission.is_accepting());
    assert!(task.is_finished());
}

#[tokio::test(flavor = "current_thread")]
async fn retiring_worker_rejects_a_previously_reserved_permit() {
    let (worker, mut rx) = admission_worker(1);
    let permit = worker.reserve().await.unwrap();
    worker.admission.close();
    rx.close();
    let record = permit.send(queued("t", Some(0))).err().unwrap();
    assert_eq!(record.rec.partition, Some(0));
    assert!(rx.try_recv().is_err());
    assert!(matches!(
        worker.try_send(record),
        Err(mpsc::error::TrySendError::Closed(_))
    ));
}

#[tokio::test(flavor = "current_thread")]
async fn retiring_worker_drains_every_send_committed_before_close() {
    let (worker, mut rx) = admission_worker(2);
    let committed = worker.reserve().await.unwrap();
    let held = worker.reserve().await.unwrap();
    assert!(committed.send(queued("t", Some(3))).is_ok());
    worker.admission.close();
    rx.close();
    assert!(held.send(queued("t", Some(4))).is_err());
    let received = rx.try_recv().unwrap();
    assert_eq!(received.rec.partition, Some(3));
    assert!(rx.try_recv().is_err());
    assert!(rx.recv().await.is_none());
}

#[tokio::test(flavor = "current_thread")]
async fn retiring_worker_returns_an_unaccepted_blocked_send() {
    let (worker, mut rx) = admission_worker(1);
    assert!(worker.try_send(queued("t", Some(0))).is_ok());
    let sending = worker.clone();
    let task = tokio::spawn(async move { sending.send(queued("t", Some(1))).await });
    tokio::task::yield_now().await;
    assert!(!task.is_finished());
    worker.admission.close();
    rx.close();
    let failed = task.await.unwrap().err().unwrap();
    assert_eq!(failed.0.rec.partition, Some(1));
    assert_eq!(rx.try_recv().unwrap().rec.partition, Some(0));
    assert!(rx.recv().await.is_none());
}

#[tokio::test(flavor = "current_thread")]
async fn closing_admission_wakes_capacity_waiters_while_receiver_stays_live() {
    let (worker, mut rx) = admission_worker(1);
    assert!(worker.try_send(queued("t", Some(0))).is_ok());
    let waiting_worker = worker.clone();
    let task = tokio::spawn(async move { waiting_worker.send(queued("t", Some(1))).await });
    tokio::task::yield_now().await;
    assert!(!task.is_finished());
    worker.admission.close();
    let returned = tokio::time::timeout(Duration::from_secs(1), task)
        .await
        .expect("retired channel waiter did not wake")
        .unwrap()
        .err()
        .unwrap();
    assert_eq!(returned.0.rec.partition, Some(1));
    // There has been no receiver close or receive to release capacity.
    assert_eq!(worker.data.capacity(), 0);
    assert_eq!(rx.try_recv().unwrap().rec.partition, Some(0));
    assert!(rx.try_recv().is_err());
    assert!(worker.reserve().await.is_err());
}

#[tokio::test(flavor = "current_thread")]
async fn retired_idle_worker_exits_while_cached_handles_remain() {
    use tokio::io::AsyncReadExt;

    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap().to_string();
    let meta = BrokerConn::connect(&addr, "retired-idle-meta", Duration::from_secs(1))
        .await
        .unwrap();
    let (_meta_peer, _) = listener.accept().await.unwrap();
    let conn = BrokerConn::connect(&addr, "retired-idle-worker", Duration::from_secs(1))
        .await
        .unwrap();
    let (mut worker_peer, _) = listener.accept().await.unwrap();
    let shared = test_shared(ProducerConfig::default(), meta);
    let (data, data_rx) = crate::producer::worker::queue::channel(1);
    let (ctrl, ctrl_rx) = mpsc::channel(1);
    let id = Arc::new(());
    let admission = Arc::new(WorkerAdmission::for_producer(Arc::clone(&shared.closed)));
    let worker = Worker {
        id: Arc::clone(&id),
        admission: Arc::clone(&admission),
        node_id: 1,
        throttle: shared.broker_throttle(1),
        conn,
        data: data_rx,
        ctrl: ctrl_rx,
        shared: Arc::clone(&shared),
        write_buf: BytesMut::new(),
        pending: PendingQueue::default(),
        sent: SettledSequences::default(),
        pending_estimate: 0,
        earliest_deadline: None,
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
        _live: WorkerLease::register(&shared),
    };
    let handle = WorkerHandle::new(
        Arc::clone(&id),
        admission,
        data,
        ctrl,
        Arc::new(tokio::spawn(worker.run())),
    );
    // FastRoutes retains an Arc<WorkerHandle> after the nodes entry leaves.
    let cached = Arc::new(handle.clone());
    let _previous = shared.nodes.lock().insert(1, vec![Some(handle)]);
    tokio::task::yield_now().await;
    assert_eq!(shared.live_workers.load(Ordering::SeqCst), 1);
    let retired = retire_worker_nudge(&shared, 1, &id).unwrap();
    tokio::time::timeout(Duration::from_secs(1), async {
        while !cached.task.is_finished() {
            tokio::task::yield_now().await;
        }
    })
    .await
    .expect("a cached handle kept the retired worker alive");
    assert_eq!(shared.live_workers.load(Ordering::SeqCst), 0);
    assert!(cached.data.is_closed());
    let mut byte = [0_u8; 1];
    assert_eq!(
        tokio::time::timeout(Duration::from_secs(1), worker_peer.read(&mut byte))
            .await
            .expect("retired worker socket stayed open")
            .unwrap(),
        0
    );
    drop(retired);
    drop(cached);
}

#[tokio::test(flavor = "current_thread")]
async fn retired_fast_route_falls_back_to_the_live_worker() {
    for asynchronous in [false, true] {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let meta =
            BrokerConn::connect(&addr.to_string(), "admission-cache", Duration::from_secs(1))
                .await
                .unwrap();
        let (peer, _) = listener.accept().await.unwrap();
        let shared = test_shared(ProducerConfig::default(), meta);
        let mut image = MetadataResponse::blank();
        image.brokers = vec![crate::protocol::api::Broker::new(
            1,
            "127.0.0.1",
            i32::from(addr.port()),
            None,
        )];
        image.topics = vec![crate::protocol::api::TopicMetadata::new(
            0,
            "t",
            false,
            vec![crate::protocol::api::PartitionMetadata {
                error_code: 0,
                partition_index: 0,
                leader_id: 1,
                leader_epoch: 1,
                replica_nodes: Vec::new(),
                isr_nodes: Vec::new(),
                offline_replicas: Vec::new(),
            }],
        )];
        let mut cluster = Cluster::default();
        cluster.apply_image(&image, 7);
        *shared.cluster.lock() = cluster;
        let producer = Producer {
            inner: Arc::new(Inner {
                shared: Arc::clone(&shared),
            }),
        };
        let (old, mut old_rx) = admission_worker(1);
        let old_id = Arc::clone(&old.id);
        let _previous = shared.nodes.lock().insert(1, vec![Some(old)]);
        let rec = ProduceRecord::to("t").partition(0).value("value");
        producer.remember_fast(&rec);
        assert!(producer.fast_route(&rec, false).is_some());
        let retired = retire_worker_nudge(&shared, 1, &old_id).unwrap();
        let (replacement, mut replacement_rx) = admission_worker(1);
        let _previous = shared.nodes.lock().insert(1, vec![Some(replacement)]);
        assert!(producer.fast_route(&rec, false).is_none());
        assert!(producer.fast_route(&rec, true).is_none());
        let rx = if asynchronous {
            Some(producer.enqueue_one(rec).await.unwrap())
        } else {
            producer.try_send(rec).unwrap();
            None
        };
        assert!(old_rx.try_recv().is_err());
        let accepted = replacement_rx
            .try_recv()
            .expect("replacement never received the record");
        assert_eq!(accepted.rec.partition, Some(0));
        assert_eq!(shared.buffered_bytes.load(Ordering::SeqCst), 5);
        fail_record(&shared, accepted, &Error::Timeout);
        assert_eq!(shared.buffered_bytes.load(Ordering::SeqCst), 0);
        if let Some(rx) = rx {
            assert!(matches!(rx.await.unwrap(), Err(Error::Timeout)));
        }
        drop(retired);
        drop(peer);
    }
}

#[tokio::test(flavor = "current_thread")]
async fn retired_worker_handle_keeps_transfer_alive_and_preserves_other_slots() {
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap().to_string();
    let meta = BrokerConn::connect(&addr, "worker-retire", Duration::from_secs(1))
        .await
        .unwrap();
    let (peer, _) = listener.accept().await.unwrap();
    let shared = test_shared(ProducerConfig::bootstrap([addr]).connections(2), meta);
    let (first_tx, _first_rx) = crate::producer::worker::queue::channel(1);
    let (first_ctrl, _first_ctrl_rx) = mpsc::channel(1);
    let first_task = tokio::spawn(std::future::pending());
    let first_abort = first_task.abort_handle();
    let first_id = Arc::new(());
    let first = WorkerHandle::new(
        Arc::clone(&first_id),
        Arc::new(WorkerAdmission::new()),
        first_tx,
        first_ctrl,
        Arc::new(first_task),
    );
    let (second_tx, _second_rx) = crate::producer::worker::queue::channel(1);
    let (second_ctrl, _second_ctrl_rx) = mpsc::channel(1);
    let second_task = tokio::spawn(std::future::pending());
    let second_abort = second_task.abort_handle();
    let second_id = Arc::new(());
    let second = WorkerHandle::new(
        Arc::clone(&second_id),
        Arc::new(WorkerAdmission::new()),
        second_tx,
        second_ctrl,
        Arc::new(second_task),
    );
    let _previous = shared
        .nodes
        .lock()
        .insert(1, vec![Some(first), Some(second)]);
    let retired = retire_worker_nudge(&shared, 1, &first_id).unwrap();
    tokio::task::yield_now().await;
    assert!(
        !first_abort.is_finished(),
        "retry transfer lost its task owner"
    );
    assert!(!second_abort.is_finished(), "another live slot was aborted");
    assert!(shared.nodes.lock().get(&1).unwrap()[1]
        .as_ref()
        .is_some_and(|worker| Arc::ptr_eq(&worker.id, &second_id)));
    drop(retired);
    tokio::time::timeout(Duration::from_secs(1), async {
        while !first_abort.is_finished() {
            tokio::task::yield_now().await;
        }
    })
    .await
    .expect("retired worker remained alive after its owner was dropped");
    assert!(!second_abort.is_finished());
    drop(peer);
}

#[tokio::test(flavor = "current_thread")]
async fn dropping_the_last_worker_handle_stops_the_task() {
    let task = Arc::new(tokio::spawn(async {
        tokio::time::sleep(Duration::from_secs(30)).await;
    }));
    let watch = task.abort_handle();
    let handle = WorkerHandle::new(
        Arc::new(()),
        Arc::new(WorkerAdmission::new()),
        crate::producer::worker::queue::channel(1).0,
        mpsc::channel(1).0,
        task,
    );
    assert!(!watch.is_finished(), "the worker should still be sleeping");
    drop(handle);
    let started = Instant::now();
    let mut turns = 0u32;
    while !watch.is_finished() && turns < 8 {
        turns = turns.saturating_add(1);
        tokio::task::yield_now().await;
    }
    assert!(
        started.elapsed() < Duration::from_millis(200),
        "drop waited for the worker: {:?}",
        started.elapsed()
    );
    assert!(
        watch.is_finished(),
        "dropping the last handle left the worker running"
    );
}
