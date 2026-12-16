//! KL-02 slice: produce cancellation / shutdown outcome contract (mock).
//!
//! Dropping a `send` future must not be read as "never written". Buffered work
//! can still reach the broker; the caller's outcome is ambiguous until
//! `flush`/`close` settles delivery.

mod common;

use partitionline::error;
use partitionline::{Error, ProduceRecord, Producer, ProducerConfig};
use std::time::{Duration, Instant};
use tokio::time::{sleep, timeout};

#[tokio::test]
async fn send_completes_with_record_metadata() {
    let mock = common::Mock::start().await;
    let producer =
        Producer::new(ProducerConfig::bootstrap([mock.addr.clone()]).linger(Duration::ZERO))
            .await
            .unwrap();
    let md = producer
        .send(ProduceRecord::to("t").value(&b"ok"[..]))
        .await
        .unwrap();
    assert_eq!(md.topic.as_ref(), "t");
    assert_eq!(md.partition, 0);
    assert!(!mock.produce_nodes().is_empty());
    assert_eq!(producer.metrics().bytes_buffered, 0);
    producer.close().await.unwrap();
}

/// Dropping `send_all` aborts the metadata refresh it started.
#[tokio::test(flavor = "current_thread")]
async fn dropping_send_all_stops_the_metadata_refresh() {
    let mock = common::Mock::start().await;
    mock.set_topic_partitions("known", 1);
    let producer =
        Producer::new(ProducerConfig::bootstrap([mock.addr.clone()]).linger(Duration::ZERO))
            .await
            .unwrap();
    let _md = producer
        .send(ProduceRecord::to("known").value(&b"warm"[..]))
        .await
        .unwrap();
    mock.set_metadata_delay(Duration::from_secs(30));
    {
        let caller = producer.clone();
        let send = caller.send_all([
            ProduceRecord::to("fresh").value(&b"a"[..]),
            ProduceRecord::to("known").value(&b"b"[..]),
        ]);
        tokio::pin!(send);
        let started = Instant::now();
        loop {
            tokio::select! {
                biased;
                result = &mut send => {
                    panic!("send_all finished during the metadata delay: {result:?}");
                }
                () = tokio::time::sleep(Duration::from_millis(5)) => {}
            }
            if producer.test_live_metadata_refreshes() > 0 {
                break;
            }
            if started.elapsed() > Duration::from_secs(2) {
                panic!("metadata refresh did not start");
            }
        }
    }
    let mut turns = 0u32;
    while producer.test_live_metadata_refreshes() > 0 && turns < 8 {
        turns = turns.saturating_add(1);
        tokio::task::yield_now().await;
    }
    assert_eq!(
        producer.test_live_metadata_refreshes(),
        0,
        "dropping send_all left the metadata refresh running"
    );
    producer.close().await.unwrap();
}

/// Close stops a metadata refresh that is blocked in a broker read.
#[tokio::test(flavor = "current_thread")]
async fn close_finishes_a_blocked_metadata_refresh() {
    let mock = common::Mock::start().await;
    mock.set_topic_partitions("known", 1);
    let producer = Producer::new(
        ProducerConfig::bootstrap([mock.addr.clone()])
            .linger(Duration::ZERO)
            .request_timeout(Duration::from_secs(2)),
    )
    .await
    .unwrap();
    let _md = producer
        .send(ProduceRecord::to("known").value(&b"warm"[..]))
        .await
        .unwrap();
    mock.set_metadata_delay(Duration::from_secs(30));
    let caller = producer.clone();
    let send = caller.send_all([
        ProduceRecord::to("fresh").value(&b"a"[..]),
        ProduceRecord::to("known").value(&b"b"[..]),
    ]);
    tokio::pin!(send);
    let started = Instant::now();
    loop {
        tokio::select! {
            biased;
            result = &mut send => {
                panic!("send_all finished during the metadata delay: {result:?}");
            }
            () = tokio::time::sleep(Duration::from_millis(5)) => {}
        }
        if caller.test_live_metadata_refreshes() > 0 {
            break;
        }
        if started.elapsed() > Duration::from_secs(2) {
            panic!("metadata refresh did not start");
        }
    }
    let _close_result = producer.close_timeout(Duration::from_millis(200)).await;
    assert_eq!(
        caller.test_live_metadata_refreshes(),
        0,
        "close left the metadata refresh blocked in a broker read"
    );
}

#[tokio::test]
async fn send_fails_when_broker_returns_produce_error() {
    let mock = common::Mock::start().await;
    mock.set_produce_error(error::INVALID_RECORD);
    let producer = Producer::new(
        ProducerConfig::bootstrap([mock.addr.clone()])
            .linger(Duration::ZERO)
            .delivery_timeout(Duration::from_secs(2))
            .max_block(Duration::from_secs(2)),
    )
    .await
    .unwrap();
    let err = producer
        .send(ProduceRecord::to("t").value(&b"fail"[..]))
        .await
        .expect_err("broker produce error must fail the send future");
    assert!(
        !matches!(err, Error::Closed),
        "failed delivery is not Closed; got {err:?}"
    );
    assert_eq!(
        producer.metrics().bytes_buffered,
        0,
        "failed records must release buffer_memory"
    );
    assert_eq!(
        producer.close().await.unwrap_err().broker_code(),
        Some(error::INVALID_RECORD),
        "close reports the worker error observed by its initial flush"
    );
}

#[tokio::test]
async fn dropping_send_future_while_buffered_is_ambiguous_but_still_delivers() {
    let mock = common::Mock::start().await;
    // Long linger keeps the record buffered so we can drop before the wire send.
    let producer = Producer::new(
        ProducerConfig::bootstrap([mock.addr.clone()])
            .linger(Duration::from_secs(30))
            .delivery_timeout(Duration::from_secs(10)),
    )
    .await
    .unwrap();

    let mut send_fut = Box::pin(producer.send(ProduceRecord::to("t").value(&b"ambig"[..])));
    timeout(Duration::from_secs(5), async {
        loop {
            tokio::select! {
                biased;
                res = &mut send_fut => {
                    panic!("send completed before linger expiry: {res:?}");
                }
                _ = sleep(Duration::from_millis(10)) => {
                    if producer.metrics().bytes_buffered > 0 {
                        break;
                    }
                }
            }
        }
    })
    .await
    .expect("record should enter buffer_memory before linger fires");

    // Drop the caller future: outcome is ambiguous; worker must keep the record.
    drop(send_fut);

    producer.flush().await.unwrap();
    assert!(
        !mock.produce_nodes().is_empty(),
        "dropping send must not imply the record was never written"
    );
    assert_eq!(
        producer.metrics().bytes_buffered,
        0,
        "flush must release buffer after delivery"
    );
    producer.close().await.unwrap();
}

#[tokio::test]
async fn send_after_close_returns_closed() {
    let mock = common::Mock::start().await;
    let producer =
        Producer::new(ProducerConfig::bootstrap([mock.addr.clone()]).linger(Duration::ZERO))
            .await
            .unwrap();
    let other = producer.clone();
    producer.close().await.unwrap();
    let err = other
        .send(ProduceRecord::to("t").value(&b"late"[..]))
        .await
        .expect_err("send after close must fail");
    assert!(
        matches!(err, Error::Closed),
        "expected Closed after shutdown, got {err:?}"
    );
    let err = other.try_send(ProduceRecord::to("t").value(&b"late2"[..]));
    assert!(
        matches!(err, Err(Error::Closed) | Err(Error::QueueFull)),
        "try_send after close must not silently enqueue; got {err:?}"
    );
}

#[tokio::test]
async fn stalled_broker_close_timeout_terminates_boundedly_and_completes_inflight() {
    let mock = common::Mock::start().await;
    // Broker stalls on produce for 10s.
    mock.set_produce_delay(Duration::from_secs(10));
    let producer = Producer::new(
        ProducerConfig::bootstrap([mock.addr.clone()])
            .linger(Duration::ZERO)
            .request_timeout(Duration::from_secs(10))
            .delivery_timeout(Duration::from_secs(10)),
    )
    .await
    .unwrap();

    let send_producer = producer.clone();
    let send_handle = tokio::spawn(async move {
        send_producer
            .send(ProduceRecord::to("t").value(&b"stalled"[..]))
            .await
    });

    // Wait until record is transmitted to broker and in flight
    timeout(Duration::from_secs(2), async {
        while mock.produce_request_nodes().is_empty() {
            sleep(Duration::from_millis(5)).await;
        }
    })
    .await
    .expect("record must reach broker socket and be in flight");

    // close_timeout with 100ms
    let start = std::time::Instant::now();
    let p_close = producer.clone();
    let res = p_close.close_timeout(Duration::from_millis(100)).await;
    let elapsed = start.elapsed();

    assert!(
        matches!(res, Err(Error::Timeout)),
        "expected Timeout from stalled close_timeout, got {res:?}"
    );
    assert!(
        elapsed < Duration::from_millis(800),
        "stalled close_timeout must terminate boundedly, elapsed: {elapsed:?}"
    );

    // The in-flight send future must terminate with Error::Timeout (ambiguous delivery, NOT Closed).
    let send_res = timeout(Duration::from_secs(1), send_handle)
        .await
        .expect("send future must resolve boundedly")
        .unwrap();
    assert!(
        matches!(send_res, Err(Error::Timeout)),
        "in-flight record must fail with Timeout (ambiguous delivery), got {send_res:?}"
    );

    assert_eq!(
        producer.metrics().bytes_buffered,
        0,
        "buffer permits must be released exactly once after stalled shutdown"
    );

    // Clones observe Closed
    let err = producer
        .send(ProduceRecord::to("t").value(&b"new"[..]))
        .await
        .expect_err("new sends after closed producer must fail");
    assert!(
        matches!(err, Error::Closed),
        "expected Closed for send after close_timeout, got {err:?}"
    );
}

#[tokio::test]
async fn retry_queue_shutdown_boundedly_completes_and_releases_permits() {
    let mock = common::Mock::start().await;
    mock.set_produce_error(error::REQUEST_TIMED_OUT);
    let producer = Producer::new(
        ProducerConfig::bootstrap([mock.addr.clone()])
            .linger(Duration::ZERO)
            .retry_backoff(Duration::from_millis(50))
            .delivery_timeout(Duration::from_secs(10)),
    )
    .await
    .unwrap();

    let send_producer = producer.clone();
    let send_handle = tokio::spawn(async move {
        send_producer
            .send(ProduceRecord::to("t").value(&b"retry-me"[..]))
            .await
    });

    // Wait until record was transmitted and moved to retry queue
    timeout(Duration::from_secs(2), async {
        while mock.produce_request_nodes().is_empty() || producer.retries_in_flight() == 0 {
            sleep(Duration::from_millis(5)).await;
        }
    })
    .await
    .expect("record must be transmitted and in retry queue");

    let start = std::time::Instant::now();
    let p_close = producer.clone();
    let res = p_close.close_timeout(Duration::from_millis(100)).await;
    let elapsed = start.elapsed();

    assert!(
        matches!(res, Err(Error::Timeout)),
        "expected Timeout on retrying close_timeout, got {res:?}"
    );
    assert!(
        elapsed < Duration::from_millis(800),
        "retry shutdown must terminate boundedly, elapsed: {elapsed:?}"
    );

    let send_res = timeout(Duration::from_secs(1), send_handle)
        .await
        .expect("send future must resolve boundedly")
        .unwrap();
    assert!(
        matches!(send_res, Err(Error::Timeout)),
        "transmitted retrying record must report ambiguous Timeout, got {send_res:?}"
    );

    assert_eq!(
        producer.metrics().bytes_buffered,
        0,
        "buffer permit must be released exactly once on retry shutdown"
    );
}

#[tokio::test]
async fn last_handle_drop_releases_permits_and_aborts_tasks() {
    let mock = common::Mock::start().await;
    let producer = Producer::new(
        ProducerConfig::bootstrap([mock.addr.clone()])
            .linger(Duration::ZERO)
            .delivery_timeout(Duration::from_secs(10)),
    )
    .await
    .unwrap();

    // Warm up worker connection
    let _md = producer
        .send(ProduceRecord::to("t").value(&b"warm"[..]))
        .await
        .unwrap();
    let tasks = producer.test_worker_tasks();
    assert!(!tasks.is_empty(), "worker task must be running");

    // Stalled broker for subsequent produce
    mock.set_produce_delay(Duration::from_secs(10));
    producer
        .try_send(ProduceRecord::to("t").value(&b"dropped"[..]))
        .unwrap();
    assert!(producer.metrics().bytes_buffered > 0);

    // Drop the producer handle - this is the last handle
    drop(producer);

    // All worker tasks must abort and complete boundedly (not hanging for 10s)
    let start = std::time::Instant::now();
    for t in tasks {
        timeout(Duration::from_millis(800), async {
            while !t.is_finished() {
                sleep(Duration::from_millis(5)).await;
            }
        })
        .await
        .expect("worker task must terminate boundedly after last handle drop");
    }
    let elapsed = start.elapsed();
    assert!(
        elapsed < Duration::from_millis(800),
        "last handle drop must abort stalled tasks boundedly, elapsed: {elapsed:?}"
    );
}

#[tokio::test]
async fn concurrent_sends_during_close_do_not_hang_and_observe_closed() {
    let mock = common::Mock::start().await;
    let producer = Producer::new(
        ProducerConfig::bootstrap([mock.addr.clone()])
            .linger(Duration::from_millis(10))
            .delivery_timeout(Duration::from_secs(2)),
    )
    .await
    .unwrap();

    let p_close = producer.clone();
    let mut send_handles = Vec::new();
    for i in 0..10 {
        let p = producer.clone();
        send_handles.push(tokio::spawn(async move {
            let val = format!("val-{i}");
            p.send(ProduceRecord::to("t").value(val.into_bytes())).await
        }));
    }

    let close_handle =
        tokio::spawn(async move { p_close.close_timeout(Duration::from_millis(200)).await });

    let (close_res, _) = tokio::join!(close_handle, async {
        for h in send_handles {
            let res = h.await.expect("task must not panic");
            match res {
                Ok(md) => {
                    assert_eq!(md.topic.as_ref(), "t");
                }
                Err(e) => {
                    assert!(
                        matches!(e, Error::Closed | Error::Timeout),
                        "expected Closed or Timeout, got {e:?}"
                    );
                }
            }
        }
    });
    drop(close_res.expect("close task must not panic"));

    assert_eq!(
        producer.metrics().bytes_buffered,
        0,
        "all permits must be released after concurrent sends and close"
    );

    // Any send after close must observe Closed
    let err = producer
        .send(ProduceRecord::to("t").value(&b"late"[..]))
        .await
        .expect_err("send after close must fail");
    assert!(
        matches!(err, Error::Closed),
        "expected Closed after shutdown, got {err:?}"
    );
}

#[tokio::test]
async fn durable_closed_flag_across_clones() {
    let mock = common::Mock::start().await;
    let p1 = Producer::new(ProducerConfig::bootstrap([mock.addr.clone()]).linger(Duration::ZERO))
        .await
        .unwrap();
    let p2 = p1.clone();
    let p3 = p1.clone();

    p1.close().await.unwrap();

    let err2 = p2
        .send(ProduceRecord::to("t").value(&b"p2"[..]))
        .await
        .expect_err("p2 send must fail with Closed");
    assert!(
        matches!(err2, Error::Closed),
        "expected Closed on p2, got {err2:?}"
    );

    let err2_try = p2.try_send(ProduceRecord::to("t").value(&b"p2-try"[..]));
    assert!(
        matches!(err2_try, Err(Error::Closed)),
        "expected Closed on p2 try_send, got {err2_try:?}"
    );

    let err3 = p3
        .send_all([ProduceRecord::to("t").value(&b"p3"[..])])
        .await
        .expect_err("p3 send_all must fail with Closed");
    assert!(
        matches!(err3, Error::Closed),
        "expected Closed on p3, got {err3:?}"
    );

    // Repeated close on clone is idempotent Ok(())
    p3.close().await.unwrap();
}

#[tokio::test]
async fn delivery_deadline_shared_across_retries_and_consumes_remaining_time() {
    let mock = common::Mock::start().await;
    // Broker always returns retriable error
    mock.set_produce_error(error::REQUEST_TIMED_OUT);

    let producer = Producer::new(
        ProducerConfig::bootstrap([mock.addr.clone()])
            .linger(Duration::ZERO)
            .delivery_timeout(Duration::from_millis(150))
            .retry_backoff(Duration::from_millis(25))
            .retry_backoff_max(Duration::from_millis(25))
            .request_timeout(Duration::from_secs(10)),
    )
    .await
    .unwrap();

    let start = std::time::Instant::now();
    let err = producer
        .send(ProduceRecord::to("t").value(&b"retry-budget"[..]))
        .await
        .expect_err("send must time out when delivery deadline expires across retries");
    let elapsed = start.elapsed();

    assert!(
        matches!(err, Error::Timeout),
        "expected Timeout on exhausted delivery deadline, got {err:?}"
    );
    assert!(
        elapsed < Duration::from_millis(800),
        "delivery timeout must bound all retries, not restart a 10s request budget; elapsed: {elapsed:?}"
    );
    assert!(
        elapsed >= Duration::from_millis(100),
        "retries must consume time against the deadline; elapsed: {elapsed:?}"
    );

    // Multiple produce requests were attempted across retries
    let reqs = mock.produce_request_nodes().len();
    assert!(
        reqs > 1,
        "multiple retries should have been attempted, got {reqs}"
    );

    assert_eq!(
        producer.metrics().bytes_buffered,
        0,
        "buffer reservations must return to zero after timeout"
    );
    assert_eq!(
        producer.retries_in_flight(),
        0,
        "retries in flight must return to zero after timeout"
    );
    producer.close().await.unwrap();
}

#[tokio::test]
async fn delivery_deadline_enforces_acknowledgment_wait_bounded_by_remaining() {
    let mock = common::Mock::start().await;
    // Broker delays response for 5s, well beyond delivery_timeout
    mock.set_produce_delay(Duration::from_secs(5));

    let producer = Producer::new(
        ProducerConfig::bootstrap([mock.addr.clone()])
            .linger(Duration::ZERO)
            .delivery_timeout(Duration::from_millis(150))
            .request_timeout(Duration::from_secs(10)),
    )
    .await
    .unwrap();

    let start = std::time::Instant::now();
    let err = producer
        .send(ProduceRecord::to("t").value(&b"ack-wait"[..]))
        .await
        .expect_err("send must time out when ack wait exceeds remaining delivery deadline");
    let elapsed = start.elapsed();

    assert!(
        matches!(err, Error::Timeout),
        "transmitted record that timed out waiting for ack must report Timeout, got {err:?}"
    );
    assert!(
        elapsed < Duration::from_millis(800),
        "acknowledgment wait must be bounded by delivery deadline, not 5s produce delay; elapsed: {elapsed:?}"
    );

    // The record was actually transmitted to the broker socket
    assert!(
        !mock.produce_request_nodes().is_empty(),
        "record must have reached the broker socket"
    );

    assert_eq!(
        producer.metrics().bytes_buffered,
        0,
        "buffer reservations must return to zero after ack timeout"
    );
    producer.close().await.unwrap();
}

#[tokio::test]
async fn delivery_deadline_enforces_queueing_wait_under_long_linger() {
    let mock = common::Mock::start().await;

    let producer = Producer::new(
        ProducerConfig::bootstrap([mock.addr.clone()])
            // 10s linger would stall the record if delivery deadline was not checked
            .linger(Duration::from_secs(10))
            .delivery_timeout(Duration::from_millis(100)),
    )
    .await
    .unwrap();

    let start = std::time::Instant::now();
    let err = producer
        .send(ProduceRecord::to("t").value(&b"linger-expire"[..]))
        .await
        .expect_err("send must time out in queue when delivery deadline expires before linger");
    let elapsed = start.elapsed();

    assert!(
        matches!(err, Error::Timeout),
        "expected Timeout for record expiring in queue, got {err:?}"
    );
    assert!(
        elapsed < Duration::from_millis(800),
        "queueing wait must be bounded by delivery deadline, not 10s linger; elapsed: {elapsed:?}"
    );

    // Record was expired in queue before transmission
    assert!(
        mock.produce_request_nodes().is_empty(),
        "expired queued record must not be transmitted to broker"
    );

    assert_eq!(
        producer.metrics().bytes_buffered,
        0,
        "buffer reservations must return to zero after queue expiration"
    );
    producer.close().await.unwrap();
}

#[tokio::test]
async fn max_block_and_request_timeout_keep_distinct_documented_meanings() {
    let mock = common::Mock::start().await;
    mock.set_metadata_delay(Duration::from_secs(5));

    // max_block is 80ms; request_timeout is 5s; delivery_timeout is 10s
    let producer = Producer::new(
        ProducerConfig::bootstrap([mock.addr.clone()])
            .linger(Duration::ZERO)
            .max_block(Duration::from_millis(80))
            .request_timeout(Duration::from_secs(5))
            .delivery_timeout(Duration::from_secs(10)),
    )
    .await
    .unwrap();

    // With a topic that requires metadata and connection, ensure_ready blocks up to max_block
    let start = std::time::Instant::now();
    let err = producer
        .send(ProduceRecord::to("unknown-topic").value(&b"val"[..]))
        .await
        .expect_err("send must time out after max_block waiting for metadata/connection");
    let elapsed = start.elapsed();

    assert!(
        matches!(err, Error::Timeout),
        "expected Timeout from max_block expiration, got {err:?}"
    );
    assert!(
        elapsed < Duration::from_millis(600),
        "max_block must bound pre-enqueue wait (80ms), not 5s request_timeout or 10s delivery_timeout; elapsed: {elapsed:?}"
    );
    assert_eq!(
        producer.metrics().bytes_buffered,
        0,
        "unaccepted record must not hold buffer memory"
    );
    producer.close().await.unwrap();
}

#[tokio::test]
async fn retry_succeeds_when_broker_recovers_within_delivery_deadline() {
    let mock = common::Mock::start().await;
    // Fails twice with retriable error, then succeeds
    mock.set_produce_error_times(error::NOT_ENOUGH_REPLICAS, 2);

    let producer = Producer::new(
        ProducerConfig::bootstrap([mock.addr.clone()])
            .linger(Duration::ZERO)
            .delivery_timeout(Duration::from_secs(2))
            .retry_backoff(Duration::from_millis(20))
            .retry_backoff_max(Duration::from_millis(20)),
    )
    .await
    .unwrap();

    let md = producer
        .send(ProduceRecord::to("t").value(&b"recovered"[..]))
        .await
        .expect("send should succeed once retriable errors clear within deadline");

    assert_eq!(md.topic.as_ref(), "t");
    assert!(
        mock.produce_request_nodes().len() >= 3,
        "expected at least 3 produce attempts (2 failed + 1 success), got {}",
        mock.produce_request_nodes().len()
    );
    assert_eq!(
        producer.metrics().bytes_buffered,
        0,
        "buffer reservations must return to zero after successful retry"
    );
    assert_eq!(
        producer.retries_in_flight(),
        0,
        "retries in flight must be zero"
    );
    producer.close().await.unwrap();
}

#[tokio::test]
async fn delivery_deadline_bounds_metadata_refresh_during_retry() {
    let mock = common::Mock::start().await;
    let producer = Producer::new(
        ProducerConfig::bootstrap([mock.addr.clone()])
            .linger(Duration::ZERO)
            .delivery_timeout(Duration::from_millis(150))
            .retry_backoff(Duration::ZERO)
            .request_timeout(Duration::from_secs(10)),
    )
    .await
    .unwrap();

    // Warm up metadata and connection for topic "t"
    let _md = producer
        .send(ProduceRecord::to("t").value(&b"warm"[..]))
        .await
        .unwrap();

    // Now produce returns NOT_LEADER_OR_FOLLOWER which forces a metadata refresh
    mock.set_produce_error(error::NOT_LEADER_OR_FOLLOWER);
    // Metadata responses are delayed by 5s
    mock.set_metadata_delay(Duration::from_secs(5));

    let start = std::time::Instant::now();
    let err = producer
        .send(ProduceRecord::to("t").value(&b"meta-delay"[..]))
        .await
        .expect_err("send must time out when retry metadata refresh exceeds delivery deadline");
    let elapsed = start.elapsed();

    assert!(
        matches!(err, Error::Timeout),
        "expected Timeout on metadata refresh deadline expiration, got {err:?}"
    );
    assert!(
        elapsed < Duration::from_millis(800),
        "metadata refresh during retry must be bounded by delivery deadline, not 5s delay or 10s request_timeout; elapsed: {elapsed:?}"
    );
    assert_eq!(
        producer.metrics().bytes_buffered,
        0,
        "buffer reservations must return to zero after timeout"
    );
    producer.close().await.unwrap();
}

/// A worker blocked in a broker read is finished when close returns.
#[tokio::test(flavor = "current_thread")]
async fn close_timeout_finishes_a_stalled_worker() {
    let mock = common::Mock::start().await;
    let producer = Producer::new(
        ProducerConfig::bootstrap([mock.addr.clone()])
            .linger(Duration::ZERO)
            .delivery_timeout(Duration::from_secs(30))
            .request_timeout(Duration::from_secs(30)),
    )
    .await
    .unwrap();
    let _md = producer
        .send(ProduceRecord::to("t").value(&b"warm"[..]))
        .await
        .unwrap();
    mock.set_produce_delay(Duration::from_secs(30));
    producer
        .try_send(ProduceRecord::to("t").value(&b"stuck"[..]))
        .unwrap();
    tokio::task::yield_now().await;
    let tasks = producer.test_worker_tasks();
    assert!(!tasks.is_empty(), "a worker must be running");
    let _close_result = producer.close_timeout(Duration::from_millis(50)).await;
    assert!(
        tasks.iter().all(|task| task.is_finished()),
        "close returned while a stalled worker was still alive"
    );
}

/// Close finishes a slot dial that is blocked in a broker read.
#[tokio::test(flavor = "current_thread")]
async fn close_finishes_a_blocked_slot_dial() {
    use std::sync::atomic::{AtomicBool, Ordering};
    use std::sync::Arc;
    use tokio::io::AsyncReadExt;

    let mock = common::Mock::start().await;
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let slow = listener.local_addr().unwrap().to_string();
    let accepted = Arc::new(AtomicBool::new(false));
    let dropped = Arc::new(AtomicBool::new(false));
    let accepted_flag = Arc::clone(&accepted);
    let dropped_flag = Arc::clone(&dropped);
    let peer = tokio::spawn(async move {
        let (mut sock, _) = listener.accept().await.unwrap();
        accepted_flag.store(true, Ordering::SeqCst);
        let mut buf = [0u8; 64];
        loop {
            match sock.read(&mut buf).await {
                Ok(0) | Err(_) => break,
                Ok(_) => continue,
            }
        }
        dropped_flag.store(true, Ordering::SeqCst);
    });
    let producer = Producer::new(
        ProducerConfig::bootstrap([mock.addr.clone()])
            .linger(Duration::ZERO)
            .request_timeout(Duration::from_secs(2)),
    )
    .await
    .unwrap();
    producer.test_nudge_dial(9, slow);
    let started = Instant::now();
    while !accepted.load(Ordering::SeqCst) {
        if started.elapsed() > Duration::from_secs(2) {
            panic!("slot dial did not reach the broker");
        }
        tokio::task::yield_now().await;
    }
    producer.test_finish_connect_loop().await;
    assert!(
        dropped.load(Ordering::SeqCst),
        "close left the slot dial blocked in a broker read"
    );
    producer.close().await.unwrap();
    peer.abort();
}

/// Transaction discovery drops a slower handshake before the race returns.
#[tokio::test(flavor = "current_thread")]
async fn transaction_discovery_finishes_a_blocked_bootstrap_handshake() {
    use std::sync::atomic::{AtomicBool, Ordering};
    use std::sync::Arc;
    use tokio::io::AsyncReadExt;

    let mock = common::Mock::start().await;
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let slow = listener.local_addr().unwrap().to_string();
    let dropped = Arc::new(AtomicBool::new(false));
    let flag = Arc::clone(&dropped);
    let peer = tokio::spawn(async move {
        let (mut sock, _) = listener.accept().await.unwrap();
        let mut buf = [0u8; 64];
        loop {
            match sock.read(&mut buf).await {
                Ok(0) | Err(_) => break,
                Ok(_) => continue,
            }
        }
        flag.store(true, Ordering::SeqCst);
    });
    let mut cfg = ProducerConfig::bootstrap([mock.addr.clone(), slow.clone()]);
    cfg.request_timeout = Duration::from_secs(2);
    Producer::test_race_transaction_coordinator(cfg)
        .await
        .unwrap();
    assert!(
        dropped.load(Ordering::SeqCst),
        "discovery left the slower bootstrap handshake blocked in a broker read"
    );
    peer.abort();
}

/// Startup drops a slower bootstrap handshake before `Producer::new` returns.
#[tokio::test(flavor = "current_thread")]
async fn startup_finishes_a_blocked_bootstrap_handshake() {
    use std::sync::atomic::{AtomicBool, Ordering};
    use std::sync::Arc;
    use tokio::io::AsyncReadExt;

    let mock = common::Mock::start().await;
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let slow = listener.local_addr().unwrap().to_string();
    let dropped = Arc::new(AtomicBool::new(false));
    let flag = Arc::clone(&dropped);
    let peer = tokio::spawn(async move {
        let (mut sock, _) = listener.accept().await.unwrap();
        let mut buf = [0u8; 64];
        loop {
            match sock.read(&mut buf).await {
                Ok(0) | Err(_) => break,
                Ok(_) => continue,
            }
        }
        flag.store(true, Ordering::SeqCst);
    });
    Producer::test_race_bootstrap(
        ProducerConfig::bootstrap([mock.addr.clone(), slow.clone()]).linger(Duration::ZERO),
    )
    .await
    .unwrap();
    assert!(
        dropped.load(Ordering::SeqCst),
        "startup left the slower bootstrap handshake blocked in a broker read"
    );
    peer.abort();
}

/// Close cancels a reconnect timer that is still sleeping.
#[tokio::test(flavor = "current_thread")]
async fn close_finishes_a_sleeping_reconnect_timer() {
    let mock = common::Mock::start_two_node().await;
    mock.set_topic_partitions("t", 1);
    mock.set_partition_leader("t", 0, 2);
    let producer = Producer::new(
        ProducerConfig::bootstrap([mock.addr.clone()])
            .linger(Duration::ZERO)
            .max_block(Duration::from_millis(200))
            .reconnect_backoff(Duration::from_secs(30))
            .reconnect_backoff_max(Duration::from_secs(30)),
    )
    .await
    .unwrap();
    mock.refuse_connections(20);
    let err = producer
        .send(ProduceRecord::to("t").value(&b"dial"[..]))
        .await
        .expect_err("refused leader dial");
    assert!(
        matches!(err, Error::Timeout | Error::QueueFull),
        "refused dial should time out, got {err:?}"
    );
    let tasks = producer.test_reconnect_tasks();
    assert!(
        !tasks.is_empty(),
        "a refused dial should schedule a reconnect timer"
    );
    producer.close().await.unwrap();
    assert!(
        tasks.iter().all(|task| task.is_finished()),
        "close returned while a reconnect timer was still sleeping"
    );
}

/// Close waits until the background control tasks have actually stopped.
#[tokio::test(flavor = "current_thread")]
async fn close_finishes_control_tasks_before_returning() {
    let mock = common::Mock::start().await;
    let producer =
        Producer::new(ProducerConfig::bootstrap([mock.addr.clone()]).linger(Duration::ZERO))
            .await
            .unwrap();
    let tasks = producer.test_control_tasks();
    assert_eq!(
        tasks.len(),
        3,
        "metadata, connect, and retry tasks are running"
    );
    producer.close().await.unwrap();
    assert!(
        tasks.iter().all(|task| task.is_finished()),
        "close returned while a control task was still alive"
    );
}

/// Once close has taken ownership of control handles, cancellation must
/// not strand the remaining tasks outside the producer's registry.
#[tokio::test(flavor = "current_thread")]
async fn cancelling_close_does_not_detach_control_tasks() {
    use std::future::{poll_fn, Future};
    use std::task::Poll;

    let mock = common::Mock::start().await;
    let producer = Producer::new(ProducerConfig::bootstrap([mock.addr.clone()]))
        .await
        .unwrap();
    let observer = producer.clone();
    let tasks = producer.test_control_tasks();
    assert_eq!(tasks.len(), 3);

    let mut close = Box::pin(producer.close());
    poll_fn(|cx| {
        let result = close.as_mut().poll(cx);
        if observer.test_control_tasks().is_empty() {
            Poll::Ready(())
        } else {
            assert!(result.is_pending());
            Poll::Pending
        }
    })
    .await;
    drop(close);
    for _ in 0..32 {
        tokio::task::yield_now().await;
    }
    assert!(tasks.iter().all(|task| task.is_finished()));
    drop(observer);
}

#[tokio::test(flavor = "current_thread")]
async fn close_releases_all_warm_worker_sockets() {
    for timed in [false, true] {
        let mock = common::Mock::start().await;
        mock.set_topic_partitions("t", 3);
        let producer = Producer::new(
            ProducerConfig::bootstrap([mock.addr.clone()])
                .connections(3)
                .linger(Duration::ZERO),
        )
        .await
        .unwrap();
        for partition in 0..3 {
            let ack = producer
                .send(
                    ProduceRecord::to("t")
                        .partition(partition)
                        .value(&b"warm"[..]),
                )
                .await
                .unwrap();
            assert_eq!((ack.partition, ack.offset), (partition, 0));
        }
        let tasks = producer.test_worker_tasks();
        assert_eq!(tasks.len(), 3);
        assert_eq!(mock.open_conns(), 4);
        if timed {
            producer
                .close_timeout(Duration::from_secs(5))
                .await
                .unwrap();
        } else {
            producer.close().await.unwrap();
        }
        assert!(tasks.iter().all(|task| task.is_finished()));
        assert_eq!(mock.open_conns(), 0);
    }
}
