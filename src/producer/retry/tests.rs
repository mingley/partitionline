use super::super::config::ProducerConfig;
use super::super::pending::StickyMember;
use super::super::worker::handle::{WorkerAdmission, WorkerHandle};
use super::*;
use crate::net::BrokerConn;
use crate::producer::test_support::*;
use bytes::Bytes;
use tokio::sync::oneshot;

#[tokio::test(flavor = "current_thread")]
async fn retry_actor_cancellation_during_metadata_releases_the_drained_batch() {
    struct ObserveRetryCount {
        shared: Arc<parking_lot::Mutex<std::sync::Weak<Shared>>>,
        counts: Arc<parking_lot::Mutex<Vec<usize>>>,
    }
    impl crate::interceptor::ProducerInterceptor for ObserveRetryCount {
        fn on_error(&self, _error: &Error) {
            let shared = self.shared.lock().upgrade();
            if let Some(shared) = shared {
                self.counts
                    .lock()
                    .push(shared.retries_out.load(Ordering::SeqCst));
            }
        }
    }
    let observed_shared = Arc::new(parking_lot::Mutex::new(std::sync::Weak::new()));
    let observed_counts = Arc::new(parking_lot::Mutex::new(Vec::new()));
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap().to_string();
    let meta = BrokerConn::connect(&addr, "retry-metadata-cancel", Duration::from_secs(1))
        .await
        .unwrap();
    let (_peer, _) = listener.accept().await.unwrap();
    let cfg = ProducerConfig::default().interceptor(ObserveRetryCount {
        shared: Arc::clone(&observed_shared),
        counts: Arc::clone(&observed_counts),
    });
    let mut shared = test_shared(cfg, meta);
    let (tx, rx) = mpsc::unbounded_channel();
    Arc::get_mut(&mut shared).unwrap().retry_tx = tx.clone();
    *observed_shared.lock() = Arc::downgrade(&shared);
    let metadata_lock = shared.meta.lock().await;
    let mut outcomes = Vec::new();
    for partition in 0..3 {
        let (result, outcome) = oneshot::channel();
        let mut pending = queued("t", Some(partition));
        pending.rec.value = Some(Bytes::from_static(b"value"));
        pending.size = record_size(&pending.rec);
        pending.tx = Some(result);
        pending.deadline = Instant::now() + Duration::from_secs(30);
        outcomes.push(outcome);
        assert!(shared.try_retry(pending).is_ok());
    }
    shared.buffered_bytes.store(15, Ordering::SeqCst);
    shared.retries_out.store(3, Ordering::SeqCst);
    let retry = tokio::spawn(retry_loop(Arc::downgrade(&shared), rx));
    // This runtime has one thread, so the actor runs until it waits,
    // which is after it drained the channel.
    for _ in 0..4 {
        tokio::task::yield_now().await;
    }
    assert!(!retry.is_finished());
    assert!(outcomes
        .iter_mut()
        .all(|outcome| matches!(outcome.try_recv(), Err(oneshot::error::TryRecvError::Empty))));
    retry.abort();
    assert!(retry.await.unwrap_err().is_cancelled());
    drop(metadata_lock);
    for outcome in outcomes {
        assert!(matches!(outcome.await, Ok(Err(Error::Timeout))));
    }
    assert_eq!(shared.buffered_bytes.load(Ordering::SeqCst), 0);
    assert_eq!(shared.retries_out.load(Ordering::SeqCst), 0);
    assert_eq!(shared.m_errors.load(Ordering::SeqCst), 3);
    let observed_counts = observed_counts.lock();
    assert_eq!(observed_counts.len(), 3);
    assert!(observed_counts.iter().all(|count| *count > 0));
}

#[tokio::test(flavor = "current_thread")]
async fn retry_actor_cancellation_during_transfer_releases_current_and_remaining_records() {
    struct ObserveRetryCount {
        shared: Arc<parking_lot::Mutex<std::sync::Weak<Shared>>>,
        counts: Arc<parking_lot::Mutex<Vec<usize>>>,
    }
    impl crate::interceptor::ProducerInterceptor for ObserveRetryCount {
        fn on_error(&self, _error: &Error) {
            if let Some(shared) = self.shared.lock().upgrade() {
                self.counts
                    .lock()
                    .push(shared.retries_out.load(Ordering::SeqCst));
            }
        }
    }
    for sticky in [false, true] {
        for count in [1_usize, 3] {
            let observed_shared = Arc::new(parking_lot::Mutex::new(std::sync::Weak::new()));
            let observed_counts = Arc::new(parking_lot::Mutex::new(Vec::new()));
            let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
            let addr = listener.local_addr().unwrap().to_string();
            let meta = BrokerConn::connect(&addr, "retry-transfer-cancel", Duration::from_secs(1))
                .await
                .unwrap();
            let (_peer, _) = listener.accept().await.unwrap();
            let mut cfg = ProducerConfig::default().interceptor(ObserveRetryCount {
                shared: Arc::clone(&observed_shared),
                counts: Arc::clone(&observed_counts),
            });
            if sticky {
                cfg = cfg.partitioner(crate::partitioner::StickyPartitioner::new());
            }
            let mut shared = test_shared(cfg, meta);
            let (tx, rx) = mpsc::unbounded_channel();
            Arc::get_mut(&mut shared).unwrap().retry_tx = tx.clone();
            *observed_shared.lock() = Arc::downgrade(&shared);
            let _previous = shared.cluster.lock().brokers.insert(1, addr.clone());
            let _previous = shared
                .cluster
                .lock()
                .leaders
                .insert(Arc::from("t"), vec![1]);
            let (worker, mut worker_rx) = admission_worker(1);
            assert!(worker.try_send(queued("occupier", Some(0))).is_ok());
            let _previous = shared.nodes.lock().insert(1, vec![Some(worker)]);
            let mut outcomes = Vec::new();
            for _ in 0..count {
                let (result, outcome) = oneshot::channel();
                let mut pending = queued("t", Some(0));
                pending.rec.value = Some(Bytes::from_static(b"value"));
                pending.size = record_size(&pending.rec);
                pending.tx = Some(result);
                pending.skip_meta_refresh = true;
                pending.deadline = Instant::now() + Duration::from_secs(30);
                pending.sticky = shared
                    .sticky_records
                    .as_ref()
                    .map(|records| {
                        records
                            .acquire()
                            .expect("the test record budget is available")
                    })
                    .map(|record| {
                        Box::new(StickyMember {
                            _record: Some(record),
                            tag: None,
                        })
                    });
                outcomes.push(outcome);
                assert!(shared.try_retry(pending).is_ok());
            }
            shared
                .buffered_bytes
                .store(5 * u64::try_from(count).unwrap(), Ordering::SeqCst);
            shared.retries_out.store(count, Ordering::SeqCst);
            let retry = tokio::spawn(retry_loop(Arc::downgrade(&shared), rx));
            // This runtime has one thread, so the actor runs until it waits,
            // which is after it drained the channel.
            for _ in 0..4 {
                tokio::task::yield_now().await;
            }
            assert!(!retry.is_finished());
            assert!(outcomes.iter_mut().all(|outcome| matches!(
                outcome.try_recv(),
                Err(oneshot::error::TryRecvError::Empty)
            )));
            retry.abort();
            assert!(retry.await.unwrap_err().is_cancelled());
            for outcome in outcomes {
                assert!(matches!(outcome.await, Ok(Err(Error::Timeout))));
            }
            assert_eq!(shared.buffered_bytes.load(Ordering::SeqCst), 0);
            assert_eq!(shared.retries_out.load(Ordering::SeqCst), 0);
            assert_eq!(
                shared.m_errors.load(Ordering::SeqCst),
                u64::try_from(count).unwrap()
            );
            assert_eq!(observed_counts.lock().len(), count);
            assert!(observed_counts
                .lock()
                .iter()
                .all(|outstanding| *outstanding > 0));
            if let Some(records) = &shared.sticky_records {
                assert_eq!(records.used.load(Ordering::Acquire), 0);
            }
            assert_eq!(worker_rx.try_recv().unwrap().rec.topic.as_ref(), "occupier");
            assert!(worker_rx.try_recv().is_err());
        }
    }
}

#[tokio::test(flavor = "current_thread")]
async fn retry_actor_cancellation_preserves_records_already_transferred_to_a_worker() {
    for sticky in [false, true] {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap().to_string();
        let meta = BrokerConn::connect(&addr, "retry-transferred-cancel", Duration::from_secs(1))
            .await
            .unwrap();
        let (_peer, _) = listener.accept().await.unwrap();
        let mut cfg = ProducerConfig::default();
        if sticky {
            cfg = cfg.partitioner(crate::partitioner::StickyPartitioner::new());
        }
        let mut shared = test_shared(cfg, meta);
        let (tx, rx) = mpsc::unbounded_channel();
        Arc::get_mut(&mut shared).unwrap().retry_tx = tx.clone();
        let _previous = shared.cluster.lock().brokers.insert(1, addr.clone());
        let _previous = shared
            .cluster
            .lock()
            .leaders
            .insert(Arc::from("t"), vec![1]);
        let (worker, mut worker_rx) = admission_worker(1);
        let _previous = shared.nodes.lock().insert(1, vec![Some(worker)]);
        let (result, mut outcome) = oneshot::channel();
        let mut pending = queued("t", Some(0));
        pending.rec.value = Some(Bytes::from_static(b"value"));
        pending.size = record_size(&pending.rec);
        pending.tx = Some(result);
        pending.skip_meta_refresh = true;
        pending.deadline = Instant::now() + Duration::from_secs(30);
        pending.sticky = shared
            .sticky_records
            .as_ref()
            .map(|records| {
                records
                    .acquire()
                    .expect("the test record budget is available")
            })
            .map(|record| {
                Box::new(StickyMember {
                    _record: Some(record),
                    tag: None,
                })
            });
        assert!(shared.try_retry(pending).is_ok());
        shared.buffered_bytes.store(5, Ordering::SeqCst);
        shared.retries_out.store(1, Ordering::SeqCst);
        let retry = tokio::spawn(retry_loop(Arc::downgrade(&shared), rx));
        tokio::time::timeout(Duration::from_secs(1), async {
            while worker_rx.is_empty() {
                tokio::task::yield_now().await;
            }
        })
        .await
        .expect("the worker never received the retry");
        let transferred = worker_rx.try_recv().expect("the worker received the retry");
        assert_eq!(shared.retries_out.load(Ordering::SeqCst), 0);
        retry.abort();
        assert!(retry.await.unwrap_err().is_cancelled());
        assert_eq!(shared.buffered_bytes.load(Ordering::SeqCst), 5);
        assert_eq!(shared.retries_out.load(Ordering::SeqCst), 0);
        assert_eq!(shared.m_errors.load(Ordering::SeqCst), 0);
        assert!(matches!(
            outcome.try_recv(),
            Err(oneshot::error::TryRecvError::Empty)
        ));
        if let Some(records) = &shared.sticky_records {
            assert_eq!(records.used.load(Ordering::Acquire), 1);
        }
        fail_pendings(&shared, vec![transferred], Error::Timeout);
        assert!(matches!(outcome.await, Ok(Err(Error::Timeout))));
        assert_eq!(shared.buffered_bytes.load(Ordering::SeqCst), 0);
        assert_eq!(shared.m_errors.load(Ordering::SeqCst), 1);
        if let Some(records) = &shared.sticky_records {
            assert_eq!(records.used.load(Ordering::Acquire), 0);
        }
    }
}

#[tokio::test(flavor = "current_thread")]
async fn retry_actor_final_channel_drain_keeps_counts_until_callbacks_finish() {
    struct ObserveRetryCount {
        shared: Arc<parking_lot::Mutex<std::sync::Weak<Shared>>>,
        counts: Arc<parking_lot::Mutex<Vec<usize>>>,
    }
    impl crate::interceptor::ProducerInterceptor for ObserveRetryCount {
        fn on_error(&self, _error: &Error) {
            if let Some(shared) = self.shared.lock().upgrade() {
                self.counts
                    .lock()
                    .push(shared.retries_out.load(Ordering::SeqCst));
            }
        }
    }
    let observed_shared = Arc::new(parking_lot::Mutex::new(std::sync::Weak::new()));
    let observed_counts = Arc::new(parking_lot::Mutex::new(Vec::new()));
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap().to_string();
    let meta = BrokerConn::connect(&addr, "retry-final-drain", Duration::from_secs(1))
        .await
        .unwrap();
    let (_peer, _) = listener.accept().await.unwrap();
    let cfg = ProducerConfig::default().interceptor(ObserveRetryCount {
        shared: Arc::clone(&observed_shared),
        counts: Arc::clone(&observed_counts),
    });
    let mut shared = test_shared(cfg, meta);
    let (tx, rx) = mpsc::unbounded_channel();
    Arc::get_mut(&mut shared).unwrap().retry_tx = tx.clone();
    *observed_shared.lock() = Arc::downgrade(&shared);
    let _previous = shared.cluster.lock().brokers.insert(1, addr.clone());
    let _previous = shared
        .cluster
        .lock()
        .leaders
        .insert(Arc::from("t"), vec![1]);
    let (worker, mut worker_rx) = admission_worker(1);
    let _previous = shared.nodes.lock().insert(1, vec![Some(worker)]);
    let (result, mut seed_outcome) = oneshot::channel();
    let mut seed = queued("t", Some(0));
    seed.rec.value = Some(Bytes::from_static(b"value"));
    seed.size = record_size(&seed.rec);
    seed.tx = Some(result);
    seed.skip_meta_refresh = true;
    seed.deadline = Instant::now() + Duration::from_secs(30);
    shared.buffered_bytes.store(5, Ordering::SeqCst);
    shared.retries_out.store(1, Ordering::SeqCst);
    assert!(shared.try_retry(seed).is_ok());
    let retry = tokio::spawn(retry_loop(Arc::downgrade(&shared), rx));
    let transferred = tokio::time::timeout(Duration::from_secs(1), worker_rx.recv())
        .await
        .expect("the seed retry was not transferred")
        .unwrap();
    assert_eq!(shared.retries_out.load(Ordering::SeqCst), 0);
    // On this current-thread runtime, the actor completed its seed transfer
    // and suspended in recv. Enqueue and abort without yielding so these
    // three records belong to RxDrain rather than the actor's local batch.
    let mut outcomes = Vec::new();
    shared.buffered_bytes.store(20, Ordering::SeqCst);
    shared.retries_out.store(3, Ordering::SeqCst);
    for partition in 0..3 {
        let (result, outcome) = oneshot::channel();
        let mut pending = queued("t", Some(partition));
        pending.rec.value = Some(Bytes::from_static(b"value"));
        pending.size = record_size(&pending.rec);
        pending.tx = Some(result);
        pending.deadline = Instant::now() + Duration::from_secs(30);
        outcomes.push(outcome);
        assert!(shared.try_retry(pending).is_ok());
    }
    retry.abort();
    assert!(retry.await.unwrap_err().is_cancelled());
    for outcome in outcomes {
        assert!(matches!(outcome.await, Ok(Err(Error::Timeout))));
    }
    assert_eq!(observed_counts.lock().as_slice(), &[3, 2, 1]);
    assert_eq!(shared.retries_out.load(Ordering::SeqCst), 0);
    assert_eq!(shared.buffered_bytes.load(Ordering::SeqCst), 5);
    assert_eq!(shared.m_errors.load(Ordering::SeqCst), 3);
    assert!(matches!(
        seed_outcome.try_recv(),
        Err(oneshot::error::TryRecvError::Empty)
    ));
    fail_pendings(&shared, vec![transferred], Error::Timeout);
    assert!(matches!(seed_outcome.await, Ok(Err(Error::Timeout))));
    assert_eq!(shared.buffered_bytes.load(Ordering::SeqCst), 0);
}

#[tokio::test(flavor = "current_thread")]
async fn unpolled_retry_actor_releases_queued_records_and_closes_admission() {
    struct ObserveRetryCount {
        shared: Arc<parking_lot::Mutex<std::sync::Weak<Shared>>>,
        counts: Arc<parking_lot::Mutex<Vec<usize>>>,
    }
    impl crate::interceptor::ProducerInterceptor for ObserveRetryCount {
        fn on_error(&self, _error: &Error) {
            if let Some(shared) = self.shared.lock().upgrade() {
                self.counts
                    .lock()
                    .push(shared.retries_out.load(Ordering::SeqCst));
            }
        }
    }
    for sticky in [false, true] {
        for spawned in [false, true] {
            let observed_shared = Arc::new(parking_lot::Mutex::new(std::sync::Weak::new()));
            let observed_counts = Arc::new(parking_lot::Mutex::new(Vec::new()));
            let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
            let addr = listener.local_addr().unwrap().to_string();
            let meta = BrokerConn::connect(&addr, "unpolled-retry", Duration::from_secs(1))
                .await
                .unwrap();
            let (_peer, _) = listener.accept().await.unwrap();
            let mut cfg = ProducerConfig::default().interceptor(ObserveRetryCount {
                shared: Arc::clone(&observed_shared),
                counts: Arc::clone(&observed_counts),
            });
            if sticky {
                cfg = cfg.partitioner(crate::partitioner::StickyPartitioner::new());
            }
            let mut shared = test_shared(cfg, meta);
            let (tx, rx) = mpsc::unbounded_channel();
            Arc::get_mut(&mut shared).unwrap().retry_tx = tx.clone();
            *observed_shared.lock() = Arc::downgrade(&shared);
            let mut outcomes = Vec::new();
            for partition in 0..3 {
                let (result, outcome) = oneshot::channel();
                let mut pending = queued("t", Some(partition));
                pending.rec.value = Some(Bytes::from_static(b"value"));
                pending.size = record_size(&pending.rec);
                pending.tx = Some(result);
                pending.deadline = Instant::now() + Duration::from_secs(30);
                pending.sticky = shared
                    .sticky_records
                    .as_ref()
                    .map(|records| {
                        records
                            .acquire()
                            .expect("the test record budget is available")
                    })
                    .map(|record| {
                        Box::new(StickyMember {
                            _record: Some(record),
                            tag: None,
                        })
                    });
                outcomes.push(outcome);
                assert!(shared.try_retry(pending).is_ok());
            }
            shared.buffered_bytes.store(15, Ordering::SeqCst);
            shared.retries_out.store(3, Ordering::SeqCst);
            let actor = retry_loop(Arc::downgrade(&shared), rx);
            if spawned {
                let task = tokio::spawn(actor);
                // No await since spawn on this current-thread runtime.
                task.abort();
                assert!(task.await.unwrap_err().is_cancelled());
            } else {
                drop(actor);
            }
            for outcome in outcomes {
                assert!(matches!(outcome.await, Ok(Err(Error::Timeout))));
            }
            assert_eq!(observed_counts.lock().as_slice(), &[3, 2, 1]);
            assert_eq!(shared.buffered_bytes.load(Ordering::SeqCst), 0);
            assert_eq!(shared.retries_out.load(Ordering::SeqCst), 0);
            assert_eq!(shared.m_errors.load(Ordering::SeqCst), 3);
            assert!(tx.is_closed());
            assert!(shared.try_retry(queued("later", Some(0))).is_err());
            if let Some(records) = &shared.sticky_records {
                assert_eq!(records.used.load(Ordering::Acquire), 0);
            }
        }
    }
}

#[tokio::test(flavor = "current_thread")]
async fn closed_retry_admission_rejects_after_the_final_drain() {
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let meta = BrokerConn::connect(&addr.to_string(), "retry-admission", Duration::from_secs(1))
        .await
        .unwrap();
    let (peer, _) = listener.accept().await.unwrap();
    let mut shared = test_shared(ProducerConfig::default(), meta);
    let (tx, mut rx) = mpsc::unbounded_channel();
    Arc::get_mut(&mut shared).unwrap().retry_tx = tx;
    assert!(shared.try_retry(queued("t", Some(0))).is_ok());
    shared.retry_admission.close();
    rx.close();
    assert_eq!(rx.try_recv().unwrap().rec.partition, Some(0));
    assert!(rx.try_recv().is_err());
    assert!(shared.try_retry(queued("t", Some(1))).is_err());
    assert!(rx.recv().await.is_none());
    drop(peer);
}

#[tokio::test(flavor = "current_thread")]
async fn closed_worker_retries_keep_pending_and_do_not_remove_replacement() {
    for sticky in [false, true] {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap().to_string();
        let meta = BrokerConn::connect(&addr, "retry-closed-worker", Duration::from_secs(1))
            .await
            .unwrap();
        let (peer, _) = listener.accept().await.unwrap();
        let mut cfg = ProducerConfig::bootstrap([addr.clone()]).connections(1);
        if sticky {
            cfg = cfg.partitioner(crate::partitioner::StickyPartitioner::new());
        }
        let shared = test_shared(cfg, meta);
        {
            let mut cluster = shared.cluster.lock();
            let _previous = cluster.brokers.insert(1, addr);
            let _previous = cluster.leaders.insert(Arc::from("t"), vec![1]);
        }
        let (old_tx, old_rx) = crate::producer::worker::queue::channel(1);
        drop(old_rx);
        let (old_ctrl, _old_ctrl_rx) = mpsc::channel(1);
        let old_id = Arc::new(());
        let old = WorkerHandle::new(
            Arc::clone(&old_id),
            Arc::new(WorkerAdmission::new()),
            old_tx,
            old_ctrl,
            Arc::new(tokio::spawn(std::future::pending())),
        );
        let _previous = shared.nodes.lock().insert(1, vec![Some(old)]);
        let now = Instant::now();
        let deadline = now + Duration::from_secs(2);
        let (result_tx, mut result_rx) = oneshot::channel();
        let rec = ProduceRecord::to("t").partition(0).value("value");
        let size = record_size(&rec);
        let pending = Pending {
            seq: Some(7),
            batch_base_seq: Some(7),
            deadline,
            retry: 2,
            skip_meta_refresh: true,
            ..Pending::new(rec, size, Some(result_tx), 3, now, Duration::ZERO)
        };

        shared.buffered_bytes.store(5, Ordering::SeqCst);
        let task_shared = Arc::clone(&shared);
        let retry = tokio::spawn(async move { retry_one(&task_shared, pending).await });
        tokio::time::timeout(Duration::from_secs(1), async {
            loop {
                let removed = shared
                    .nodes
                    .lock()
                    .get(&1)
                    .and_then(|slots| slots.first())
                    .is_some_and(Option::is_none);
                if removed {
                    break;
                }
                tokio::task::yield_now().await;
            }
        })
        .await
        .expect("retry did not retire the closed worker");
        assert!(matches!(
            result_rx.try_recv(),
            Err(oneshot::error::TryRecvError::Empty)
        ));
        assert_eq!(shared.buffered_bytes.load(Ordering::SeqCst), 5);

        let (new_tx, mut new_rx) = crate::producer::worker::queue::channel(1);
        let (new_ctrl, _new_ctrl_rx) = mpsc::channel(1);
        let new_id = Arc::new(());
        let replacement = WorkerHandle::new(
            Arc::clone(&new_id),
            Arc::new(WorkerAdmission::new()),
            new_tx,
            new_ctrl,
            Arc::new(tokio::spawn(std::future::pending())),
        );
        let _previous = shared.nodes.lock().insert(1, vec![Some(replacement)]);
        // A delayed observation of the old worker must not evict the new one.
        retire_closed_worker(&shared, 1, 0, &old_id);
        assert!(shared.nodes.lock().get(&1).unwrap()[0]
            .as_ref()
            .is_some_and(|worker| Arc::ptr_eq(&worker.id, &new_id)));
        let retried = tokio::time::timeout(Duration::from_secs(1), new_rx.recv())
            .await
            .unwrap()
            .expect("retry failed to transfer the pending record");
        assert!(retry.await.unwrap().is_none());
        assert_eq!(retried.seq, Some(7));
        assert_eq!(retried.batch_base_seq, Some(7));
        assert_eq!(retried.epoch_gen, 3);
        assert_eq!(retried.deadline, deadline);
        assert_eq!(retried.retry, 2);
        assert_eq!(shared.buffered_bytes.load(Ordering::SeqCst), 5);
        assert!(matches!(
            result_rx.try_recv(),
            Err(oneshot::error::TryRecvError::Empty)
        ));
        drop(retried);
        drop(peer);
    }
}

#[test]
fn retry_groups_share_a_topic_and_keep_the_larger_attempt() {
    let mut orders = queued("orders", Some(0));
    let mut payments = queued("payments", Some(1));
    let mut orders_again = queued("orders", Some(2));
    orders.retry = 0;
    payments.retry = 2;
    orders_again.retry = 5;
    let (group_of, groups) = retry_topic_groups(&[orders, payments, orders_again]);
    assert_eq!(group_of, vec![0, 1, 0]);
    assert_eq!(groups.len(), 2);
    assert_eq!(
        groups
            .first()
            .map(|(topic, retry)| (topic.as_ref(), *retry)),
        Some(("orders", 6))
    );
    assert_eq!(
        groups.get(1).map(|(topic, retry)| (topic.as_ref(), *retry)),
        Some(("payments", 3))
    );
}
