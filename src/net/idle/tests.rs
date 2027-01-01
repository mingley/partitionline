use super::super::test_io::{PendingTlsIo, ScriptIo};
use super::super::tests::assert_retired_peer;
use super::super::transport::Transport;
use super::super::{BrokerConn, BrokerPipeline, Deadline};
use super::*;
use crate::error::Error;
use bytes::BufMut;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::Arc;
use std::task::Poll;
use std::time::Duration;
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::{TcpListener, TcpStream};

#[tokio::test]
async fn idle_read_continues_a_frame_started_by_the_owner() {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap().to_string();
    // Split once inside the length and once inside the response body.
    for cut in [2, 13] {
        let mut conn = BrokerConn::connect(&addr, "fragments", Duration::from_secs(2))
            .await
            .unwrap();
        let (mut peer, _) = listener.accept().await.unwrap();
        let first = b"0123456789".repeat(2_500);
        let second = b"next response";
        let mut wire = Vec::new();
        for frame in [first.as_slice(), second.as_slice()] {
            wire.put_i32(i32::try_from(frame.len()).unwrap());
            wire.extend_from_slice(frame);
        }
        peer.write_all(&wire[..cut]).await.unwrap();
        conn.inbound_ready().await.unwrap();
        assert_eq!(conn.read_buf.len(), cut);
        peer.write_all(&wire[cut..]).await.unwrap();
        tokio::time::timeout(Duration::from_secs(2), async {
            while !conn.is_closed() && conn.link.prefetch.lock().len() < wire.len() - cut {
                tokio::task::yield_now().await;
            }
        })
        .await
        .unwrap();
        assert!(!conn.is_closed(), "healthy socket closed at split {cut}");
        assert!(
            tokio::time::timeout(Duration::from_millis(5), conn.peer_left())
                .await
                .is_err()
        );
        for expected in [first.as_slice(), second.as_slice()] {
            let frame = conn
                .read_frame(Deadline::from_timeout(Duration::from_secs(2)))
                .await
                .unwrap();
            assert_eq!(frame.as_ref(), expected);
        }
    }
}

#[tokio::test(flavor = "current_thread")]
async fn physical_retirement_timeout_keeps_a_closed_retryable_slot() {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap().to_string();
    let mut conn = BrokerConn::connect(&addr, "retire-timeout", Duration::from_secs(2))
        .await
        .unwrap();
    let (mut peer, _) = listener.accept().await.unwrap();
    let link = Arc::clone(&conn.link);
    let held = link.stream.lock().await;

    let result = conn
        .retire_physical_deadline(Deadline::from_timeout(Duration::from_millis(50)))
        .await;
    assert!(matches!(result, Err(Error::Timeout)));
    assert!(conn.is_closed());
    drop(held);
    assert_retired_peer(&mut peer).await;
    assert!(conn.is_closed(), "the abandoned slot must remain closed");

    conn.retire_physical_deadline(Deadline::from_timeout(Duration::from_secs(2)))
        .await
        .unwrap();
    assert_retired_peer(&mut peer).await;
}

#[tokio::test(flavor = "current_thread")]
async fn cancelling_physical_retirement_keeps_a_closed_retryable_slot() {
    use std::future::Future;

    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap().to_string();
    let mut conn = BrokerConn::connect(&addr, "retire-cancel", Duration::from_secs(2))
        .await
        .unwrap();
    let (mut peer, _) = listener.accept().await.unwrap();
    let link = Arc::clone(&conn.link);
    let held = link.stream.lock().await;

    let mut retiring =
        Box::pin(conn.retire_physical_deadline(Deadline::from_timeout(Duration::from_secs(2))));
    let first = std::future::poll_fn(|cx| Poll::Ready(retiring.as_mut().poll(cx))).await;
    assert!(
        first.is_pending(),
        "retirement should wait for the held lock"
    );
    drop(retiring);
    assert!(conn.is_closed());
    drop(held);
    assert_retired_peer(&mut peer).await;
    assert!(conn.is_closed(), "the abandoned slot must remain closed");

    conn.retire_physical_deadline(Deadline::from_timeout(Duration::from_secs(2)))
        .await
        .unwrap();
    assert_retired_peer(&mut peer).await;
}

#[tokio::test(flavor = "current_thread")]
async fn repeated_physical_retirement_outside_runtime_needs_no_cleanup_task() {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap().to_string();
    let conn = BrokerConn::connect(&addr, "retire-outside-runtime", Duration::from_secs(2))
        .await
        .unwrap();
    let (mut peer, _) = listener.accept().await.unwrap();
    let link = Arc::clone(&conn.link);
    let held = link.stream.lock().await;
    let worker = std::thread::spawn(move || {
        assert!(tokio::runtime::Handle::try_current().is_err());
        let mut conn = conn;
        for _ in 0..100 {
            assert!(!conn.try_retire_physical());
        }
        conn
    });
    let conn = worker.join().unwrap();
    assert!(conn.is_closed());
    drop(held);
    assert_retired_peer(&mut peer).await;
    assert!(conn.is_closed());
}

#[tokio::test(flavor = "current_thread")]
async fn canceled_queued_stream_waiter_finishes_retirement() {
    use std::future::Future;

    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap().to_string();
    let mut conn = BrokerConn::connect(&addr, "retire-waiter-cancel", Duration::from_secs(2))
        .await
        .unwrap();
    let (mut peer, _) = listener.accept().await.unwrap();
    let link = Arc::clone(&conn.link);
    let held = link.stream.lock().await;
    let mut waiting = Box::pin(link.stream.lock());
    let first = std::future::poll_fn(|cx| Poll::Ready(waiting.as_mut().poll(cx))).await;
    assert!(first.is_pending(), "the second lock must be queued");
    assert!(!conn.try_retire_physical());
    drop(held);
    assert!(
        link.stream.try_lock().is_err(),
        "the queued waiter must hold the reserved permit"
    );
    drop(waiting);
    assert_retired_peer(&mut peer).await;
    assert!(conn.is_closed());
}

#[tokio::test(flavor = "current_thread")]
async fn queued_stream_guard_handoff_finishes_retirement() {
    use std::future::Future;

    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap().to_string();
    let mut conn = BrokerConn::connect(&addr, "retire-waiter-guard", Duration::from_secs(2))
        .await
        .unwrap();
    let (mut peer, _) = listener.accept().await.unwrap();
    let link = Arc::clone(&conn.link);
    let held = link.stream.lock().await;
    let mut waiting = Box::pin(link.stream.lock());
    let first = std::future::poll_fn(|cx| Poll::Ready(waiting.as_mut().poll(cx))).await;
    assert!(first.is_pending(), "the second lock must be queued");
    assert!(!conn.try_retire_physical());
    drop(held);
    assert!(
        link.stream.try_lock().is_err(),
        "the queued waiter must hold the reserved permit"
    );
    let next = tokio::time::timeout(Duration::from_secs(2), &mut waiting)
        .await
        .unwrap();
    assert!(matches!(&next.transport, Transport::Tcp(_)));
    drop(waiting);
    drop(next);
    assert_retired_peer(&mut peer).await;
    assert!(conn.is_closed());
}

#[tokio::test(flavor = "current_thread")]
async fn dropped_watcher_waiter_retires_a_reserved_stream() {
    use std::future::Future;

    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap().to_string();
    let client = TcpStream::connect(&addr).await.unwrap();
    let (mut peer, _) = listener.accept().await.unwrap();
    let link = Link::new(Transport::Tcp(client));
    let held = link.stream.lock().await;
    let watcher_link = Arc::clone(&link);
    let watcher = async move {
        let _io = watcher_link.stream.lock().await;
        std::future::pending::<()>().await;
    };
    let mut watch = Box::pin(guard_idle_watch(Arc::clone(&link), watcher));
    let first = std::future::poll_fn(|cx| Poll::Ready(watch.as_mut().poll(cx))).await;
    assert!(first.is_pending());
    link.retire.store(true, Ordering::SeqCst);
    drop(held);
    assert!(
        link.stream.try_lock().is_err(),
        "the waiter must reserve the permit"
    );
    drop(watch);
    assert!(matches!(
        &link.stream.try_lock().unwrap().transport,
        Transport::Closed
    ));
    assert_retired_peer(&mut peer).await;
}

#[tokio::test(flavor = "current_thread")]
async fn dropping_owner_retires_a_stream_locked_by_its_watcher() {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap().to_string();
    let mut conn = BrokerConn::connect(&addr, "retire-owner-drop", Duration::from_secs(2))
        .await
        .unwrap();
    let (mut peer, _) = listener.accept().await.unwrap();
    conn.idle_watch.abort();
    tokio::time::timeout(Duration::from_secs(2), async {
        while !conn.idle_watch.is_finished() {
            tokio::task::yield_now().await;
        }
    })
    .await
    .unwrap();

    let link = Arc::clone(&conn.link);
    let watcher_link = Arc::clone(&link);
    let (held_tx, held_rx) = tokio::sync::oneshot::channel();
    let (release_tx, release_rx) = tokio::sync::oneshot::channel();
    let watcher = async move {
        let mut io = watcher_link.stream.lock().await;
        held_tx.send(()).unwrap();
        release_rx.await.unwrap();
        io.transport = Transport::Closed;
    };
    let task = tokio::spawn(guard_idle_watch(Arc::clone(&link), watcher));
    conn.idle_watch = task.abort_handle();
    held_rx.await.unwrap();
    assert!(!conn.try_retire_physical());
    drop(conn);
    release_tx.send(()).unwrap();
    tokio::time::timeout(Duration::from_secs(2), task)
        .await
        .unwrap()
        .unwrap();
    assert!(matches!(
        &link.stream.try_lock().unwrap().transport,
        Transport::Closed
    ));
    assert_retired_peer(&mut peer).await;
}

#[test]
fn runtime_shutdown_retires_a_stream_locked_by_its_watcher() {
    use std::io::Read;

    let runtime = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .unwrap();
    let (link, mut peer) = runtime.block_on(async {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap().to_string();
        let client = TcpStream::connect(&addr).await.unwrap();
        let (peer, _) = listener.accept().await.unwrap();
        let link = Link::new(Transport::Tcp(client));
        let watcher_link = Arc::clone(&link);
        let (held_tx, held_rx) = tokio::sync::oneshot::channel();
        let watcher = async move {
            let _io = watcher_link.stream.lock().await;
            held_tx.send(()).unwrap();
            std::future::pending::<()>().await;
        };
        let _task = tokio::spawn(guard_idle_watch(Arc::clone(&link), watcher));
        held_rx.await.unwrap();
        assert!(link.stream.try_lock().is_err());
        link.retire.store(true, Ordering::SeqCst);
        let peer = peer.into_std().unwrap();
        peer.set_nonblocking(false).unwrap();
        peer.set_read_timeout(Some(Duration::from_secs(2))).unwrap();
        (link, peer)
    });
    drop(runtime);
    assert!(matches!(
        &link.stream.try_lock().unwrap().transport,
        Transport::Closed
    ));
    let mut byte = [0u8; 1];
    match peer.read(&mut byte) {
        Ok(0) => {}
        Err(error) if error.kind() == std::io::ErrorKind::ConnectionReset => {}
        other => panic!("expected EOF or a reset after runtime shutdown, got {other:?}"),
    }
}

#[tokio::test(flavor = "current_thread")]
async fn retirement_wakes_a_watcher_already_draining_a_closed_socket() {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap().to_string();
    let mut conn = BrokerConn::connect(&addr, "retire-draining", Duration::from_secs(2))
        .await
        .unwrap();
    let (mut peer, _) = listener.accept().await.unwrap();
    conn.close();
    assert_retired_peer(&mut peer).await;
    assert!(
        !conn.idle_watch.is_finished(),
        "watcher must still be draining"
    );

    let link = Arc::clone(&conn.link);
    let held = link.stream.lock().await;
    assert!(!conn.try_retire_physical());
    drop(held);
    tokio::time::timeout(Duration::from_secs(2), async {
        loop {
            if link
                .stream
                .try_lock()
                .is_ok_and(|io| matches!(&io.transport, Transport::Closed))
            {
                break;
            }
            tokio::task::yield_now().await;
        }
    })
    .await
    .expect("the draining watcher did not retire the socket");
}

#[tokio::test(flavor = "current_thread")]
async fn canceled_retirement_waiter_closes_after_watcher_drops() {
    use std::future::Future;

    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap().to_string();
    let mut conn = BrokerConn::connect(&addr, "retire-waiter-exit", Duration::from_secs(2))
        .await
        .unwrap();
    let (mut peer, _) = listener.accept().await.unwrap();
    conn.idle_watch.abort();
    tokio::time::timeout(Duration::from_secs(2), async {
        while !conn.idle_watch.is_finished() {
            tokio::task::yield_now().await;
        }
    })
    .await
    .unwrap();
    let link = Arc::clone(&conn.link);
    let watcher_link = Arc::clone(&link);
    let watcher = async move {
        let _io = watcher_link.stream.lock().await;
        std::future::pending::<()>().await;
    };
    let mut watch = Box::pin(guard_idle_watch(Arc::clone(&link), watcher));
    let first = std::future::poll_fn(|cx| Poll::Ready(watch.as_mut().poll(cx))).await;
    assert!(first.is_pending());
    assert!(
        link.stream.try_lock().is_err(),
        "the watcher must hold the stream"
    );

    let mut retiring =
        Box::pin(conn.retire_physical_deadline(Deadline::from_timeout(Duration::from_secs(2))));
    let first = std::future::poll_fn(|cx| Poll::Ready(retiring.as_mut().poll(cx))).await;
    assert!(
        first.is_pending(),
        "retirement must queue behind the watcher"
    );
    drop(watch);
    assert!(
        link.stream.try_lock().is_err(),
        "the retirement waiter must hold the reserved permit"
    );
    drop(retiring);
    assert!(conn.is_closed());
    assert!(conn.physically_retired_for_test());
    assert_retired_peer(&mut peer).await;
}

#[tokio::test(flavor = "current_thread")]
async fn idle_watcher_closes_when_tls_shutdown_stalls_after_eof() {
    let shutdown_polled = Arc::new(AtomicBool::new(false));
    let dropped = Arc::new(AtomicBool::new(false));
    let link = Link::new(Transport::PendingTls(PendingTlsIo {
        shutdown_polled: Arc::clone(&shutdown_polled),
        dropped: Arc::clone(&dropped),
    }));
    let watch = spawn_idle_watch(&link);
    tokio::time::timeout(Duration::from_secs(2), async {
        while !watch.is_finished() {
            tokio::task::yield_now().await;
        }
    })
    .await
    .expect("TLS EOF watcher held the stream while shutdown was pending");
    assert!(shutdown_polled.load(Ordering::SeqCst));
    assert!(dropped.load(Ordering::SeqCst));
    assert!(matches!(
        &link.stream.try_lock().unwrap().transport,
        Transport::Closed
    ));
}

#[tokio::test(flavor = "current_thread")]
async fn owner_drop_keeps_retirement_watcher_until_detached_holder_releases() {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap().to_string();
    let mut conn = BrokerConn::connect(&addr, "retire-detached-holder", Duration::from_secs(2))
        .await
        .unwrap();
    let (mut peer, _) = listener.accept().await.unwrap();
    conn.idle_watch.abort();
    tokio::time::timeout(Duration::from_secs(2), async {
        while !conn.idle_watch.is_finished() {
            tokio::task::yield_now().await;
        }
    })
    .await
    .unwrap();

    let link = Arc::clone(&conn.link);
    let held = link.stream.lock().await;
    let watcher_link = Arc::clone(&link);
    let (started_tx, started_rx) = tokio::sync::oneshot::channel();
    let watcher = async move {
        started_tx.send(()).unwrap();
        let mut io = watcher_link.stream.lock().await;
        io.transport = Transport::Closed;
    };
    let mut task = tokio::spawn(guard_idle_watch(Arc::clone(&link), watcher));
    conn.idle_watch = task.abort_handle();
    started_rx.await.unwrap();
    assert!(!conn.try_retire_physical());
    drop(conn);
    assert!(
        tokio::time::timeout(Duration::from_millis(100), &mut task)
            .await
            .is_err(),
        "the retirement watcher must remain pending while the holder owns the stream"
    );
    drop(held);
    tokio::time::timeout(Duration::from_secs(2), task)
        .await
        .unwrap()
        .unwrap();
    assert!(matches!(
        &link.stream.try_lock().unwrap().transport,
        Transport::Closed
    ));
    assert_retired_peer(&mut peer).await;
}

#[tokio::test(flavor = "current_thread")]
async fn cancelling_first_poll_of_large_frame_retires_connection() {
    use std::future::Future;

    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let mut conn = BrokerConn::connect(&addr.to_string(), "cancel-frame", Duration::from_secs(1))
        .await
        .unwrap();
    let (mut peer, _) = listener.accept().await.unwrap();
    let body = vec![7u8; 2 * 1024 * 1024];
    let mut pending = Box::pin(conn.roundtrip_deadline(
        1,
        0,
        |buf| {
            buf.extend_from_slice(&body);
            Ok(())
        },
        Deadline::from_timeout(Duration::from_secs(1)),
    ));
    let first = std::future::poll_fn(|cx| Poll::Ready(pending.as_mut().poll(cx))).await;
    assert!(first.is_pending(), "large frame write must yield");
    drop(pending);
    assert!(conn.is_closed(), "cancellation must retire the connection");
    conn.release_if_closed().await;
    let mut received = Vec::new();
    let _read = tokio::time::timeout(Duration::from_secs(1), peer.read_to_end(&mut received))
        .await
        .unwrap()
        .unwrap();
    assert!(
        received.len() < body.len(),
        "cancelling after the first bounded write poll must leave this large frame incomplete"
    );
}

#[tokio::test(flavor = "current_thread")]
async fn a_ready_idle_flood_does_not_hold_the_caller() {
    let body = vec![5u8; 64 * 1024];
    let link = Link::new(Transport::Script(ScriptIo {
        body,
        pos: 0,
        chunk: usize::MAX,
        pause: Duration::from_millis(2),
    }));
    let watch = spawn_idle_watch(&link);
    let started = std::time::Instant::now();
    tokio::time::sleep(Duration::from_millis(30)).await;
    let elapsed = started.elapsed();
    watch.abort();
    assert!(
        elapsed < Duration::from_millis(80),
        "a ready idle flood held the caller for {elapsed:?}"
    );
}

#[tokio::test(flavor = "current_thread")]
async fn inbound_ready_closes_when_the_peer_closes() {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap().to_string();
    let server = tokio::spawn(async move {
        let (socket, _) = listener.accept().await.unwrap();
        drop(socket);
    });
    let mut conn = BrokerConn::connect(&addr, "eof", Duration::from_secs(2))
        .await
        .unwrap();
    for _ in 0..8 {
        tokio::task::yield_now().await;
    }
    let result = conn.inbound_ready().await;
    assert!(
        result.is_err(),
        "a closed peer should not look like a queued response"
    );
    assert!(
        conn.is_closed(),
        "a closed peer should close the connection"
    );
    server.abort();
}

#[tokio::test(flavor = "current_thread")]
async fn terminal_idle_watch_releases_its_stream_and_finishes() {
    let link = Link::new(Transport::Closed);
    let watch = spawn_idle_watch(&link);
    tokio::time::timeout(Duration::from_secs(1), async {
        while !watch.is_finished() {
            tokio::task::yield_now().await;
        }
    })
    .await
    .expect("terminal idle watcher did not finish");
    assert!(link.stream.try_lock().is_ok());
}

#[tokio::test(flavor = "current_thread")]
async fn closed_idle_watch_does_not_block_shutdown_while_peer_stays_open() {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let (saw_fin_tx, saw_fin_rx) = tokio::sync::oneshot::channel();
    let (release_tx, release_rx) = tokio::sync::oneshot::channel();
    let peer = tokio::spawn(async move {
        let (mut socket, _) = listener.accept().await.unwrap();
        let mut byte = [0u8; 1];
        assert_eq!(socket.read(&mut byte).await.unwrap(), 0);
        let _unused_result = saw_fin_tx.send(());
        let _unused_result = release_rx.await;
    });
    let mut conn = BrokerConn::connect(&addr.to_string(), "closed-watch", Duration::from_secs(1))
        .await
        .unwrap();
    conn.close();
    tokio::time::timeout(Duration::from_secs(1), saw_fin_rx)
        .await
        .expect("idle watcher did not shut down the write half")
        .unwrap();
    tokio::time::timeout(Duration::from_secs(1), conn.release_if_closed())
        .await
        .expect("peer kept the idle watch from releasing the stream lock");
    let _unused_result = release_tx.send(());
    peer.await.unwrap();
}

#[tokio::test(flavor = "current_thread")]
async fn idle_watch_keeps_bytes_that_arrive_before_the_peer_closes() {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let accepted = tokio::spawn(async move {
        let (socket, _) = listener.accept().await.unwrap();
        let (mut reader, mut writer) = socket.into_split();
        writer.write_all(&[0xAB]).await.unwrap();
        writer.shutdown().await.unwrap();
        let mut buf = [0u8; 8];
        tokio::time::timeout(Duration::from_millis(300), reader.read(&mut buf)).await
    });
    let mut conn = BrokerConn::connect(&addr.to_string(), "idle-prefetch", Duration::from_secs(2))
        .await
        .unwrap();
    tokio::time::sleep(Duration::from_millis(50)).await;
    let ready = conn.inbound_ready().await;
    assert!(
        ready.is_ok(),
        "a response that arrived before the close was dropped: {ready:?} closed {}",
        conn.is_closed()
    );
    assert!(!conn.read_buf.is_empty(), "the response byte was not kept");
    let saw = accepted.await.unwrap();
    assert!(matches!(saw, Ok(Ok(0))), "peer stayed in the read: {saw:?}");
    drop(conn);
}

#[tokio::test(flavor = "current_thread")]
async fn close_shuts_the_socket_while_the_idle_watch_is_parked() {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let accepted = tokio::spawn(async move {
        let (socket, _) = listener.accept().await.unwrap();
        let (mut reader, _writer) = socket.into_split();
        let mut buf = [0u8; 8];
        tokio::time::timeout(Duration::from_millis(300), reader.read(&mut buf)).await
    });
    let mut conn = BrokerConn::connect(&addr.to_string(), "flag-close", Duration::from_secs(2))
        .await
        .unwrap();
    tokio::time::sleep(Duration::from_millis(50)).await;
    conn.close();
    let saw = accepted.await.unwrap();
    assert!(
        matches!(saw, Ok(Ok(0))),
        "peer stayed in the read after the connection was marked closed: {saw:?}"
    );
    drop(conn);
}

#[tokio::test(flavor = "current_thread")]
async fn cancelled_read_rearms_the_idle_watch() {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let (gate_tx, gate_rx) = tokio::sync::oneshot::channel::<()>();
    let accepted = tokio::spawn(async move {
        let (socket, _) = listener.accept().await.unwrap();
        let (mut reader, mut writer) = socket.into_split();
        gate_rx.await.unwrap();
        writer.shutdown().await.unwrap();
        let mut buf = [0u8; 8];
        tokio::time::timeout(Duration::from_millis(300), reader.read(&mut buf)).await
    });
    let mut conn = BrokerConn::connect(&addr.to_string(), "cancel-read", Duration::from_secs(2))
        .await
        .unwrap();
    // Let the idle watch register before this read replaces that registration.
    tokio::time::sleep(Duration::from_millis(50)).await;
    {
        let mut ready = std::pin::pin!(conn.inbound_ready());
        tokio::select! {
            result = &mut ready => panic!("the read finished before it was cancelled: {result:?}"),
            _ = tokio::time::sleep(Duration::from_millis(30)) => {}
        }
    }
    gate_tx.send(()).unwrap();
    let saw = accepted.await.unwrap();
    assert!(
        matches!(saw, Ok(Ok(0))),
        "peer stayed in the read after a cancelled read stole the idle watch: {saw:?}"
    );
    drop(conn);
}

#[tokio::test(flavor = "current_thread")]
async fn idle_watch_sees_a_close_after_a_finished_read() {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let (byte_tx, byte_rx) = tokio::sync::oneshot::channel::<()>();
    let (gate_tx, gate_rx) = tokio::sync::oneshot::channel::<()>();
    let accepted = tokio::spawn(async move {
        let (socket, _) = listener.accept().await.unwrap();
        let (mut reader, mut writer) = socket.into_split();
        byte_rx.await.unwrap();
        writer.write_all(&[0x01]).await.unwrap();
        gate_rx.await.unwrap();
        writer.shutdown().await.unwrap();
        let mut buf = [0u8; 8];
        tokio::time::timeout(Duration::from_millis(300), reader.read(&mut buf)).await
    });
    let mut conn =
        BrokerConn::connect(&addr.to_string(), "idle-after-read", Duration::from_secs(2))
            .await
            .unwrap();
    tokio::time::sleep(Duration::from_millis(50)).await;
    byte_tx.send(()).unwrap();
    conn.inbound_ready().await.unwrap();
    gate_tx.send(()).unwrap();
    let saw = accepted.await.unwrap();
    assert!(
        matches!(saw, Ok(Ok(0))),
        "peer stayed in the read after a close that followed a finished read: {saw:?}"
    );
    drop(conn);
}

#[tokio::test(flavor = "current_thread")]
async fn idle_watch_sees_a_close_that_arrives_after_the_first_poll() {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let (gate_tx, gate_rx) = tokio::sync::oneshot::channel::<()>();
    let accepted = tokio::spawn(async move {
        let (socket, _) = listener.accept().await.unwrap();
        let (mut reader, mut writer) = socket.into_split();
        gate_rx.await.unwrap();
        writer.shutdown().await.unwrap();
        let mut buf = [0u8; 8];
        tokio::time::timeout(Duration::from_millis(300), reader.read(&mut buf)).await
    });
    let conn = BrokerConn::connect(&addr.to_string(), "idle-late", Duration::from_secs(2))
        .await
        .unwrap();
    tokio::time::sleep(Duration::from_millis(50)).await;
    gate_tx.send(()).unwrap();
    let saw = accepted.await.unwrap();
    assert!(
        matches!(saw, Ok(Ok(0))),
        "peer stayed in the read after a late write shutdown: {saw:?}"
    );
    drop(conn);
}

#[tokio::test(flavor = "current_thread")]
async fn closing_an_idle_socket_lets_the_peer_finish_writing() {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let (gate_tx, gate_rx) = tokio::sync::oneshot::channel::<()>();
    let accepted = tokio::spawn(async move {
        let (socket, _) = listener.accept().await.unwrap();
        let (mut reader, mut writer) = socket.into_split();
        gate_rx.await.unwrap();
        let chunk = vec![1u8; 64 * 1024];
        let write = async {
            for _ in 0..64 {
                writer.write_all(&chunk).await?;
            }
            Ok::<(), std::io::Error>(())
        };
        let wrote = tokio::time::timeout(Duration::from_millis(300), write).await;
        let saw =
            tokio::time::timeout(Duration::from_millis(300), reader.read(&mut [0u8; 8])).await;
        (wrote, saw)
    });
    let mut conn = BrokerConn::connect(
        &addr.to_string(),
        "idle-close-write",
        Duration::from_secs(2),
    )
    .await
    .unwrap();
    conn.close();
    conn.release_if_closed().await;
    gate_tx.send(()).unwrap();
    let (wrote, saw) = accepted.await.unwrap();
    assert!(
        wrote.is_ok(),
        "closing an idle socket left the peer blocked in its write: {wrote:?}"
    );
    assert!(
        matches!(saw, Ok(Ok(0))),
        "closing an idle socket left the peer blocked in its read: {saw:?}"
    );
    drop(conn);
}

#[tokio::test(flavor = "current_thread")]
async fn an_idle_flood_lets_the_peer_finish_writing() {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let accepted = tokio::spawn(async move {
        let (socket, _) = listener.accept().await.unwrap();
        let (mut reader, mut writer) = socket.into_split();
        let chunk = vec![0xabu8; 64 * 1024];
        let write = async {
            for _ in 0..64 {
                writer.write_all(&chunk).await?;
            }
            Ok::<(), std::io::Error>(())
        };
        let wrote = tokio::time::timeout(Duration::from_millis(300), write).await;
        let saw =
            tokio::time::timeout(Duration::from_millis(300), reader.read(&mut [0u8; 8])).await;
        (wrote, saw)
    });
    let conn = BrokerConn::connect(
        &addr.to_string(),
        "idle-flood-write",
        Duration::from_secs(2),
    )
    .await
    .unwrap();
    let (wrote, saw) = accepted.await.unwrap();
    assert!(
        wrote.is_ok(),
        "an idle flood left the peer blocked in its write: {wrote:?}"
    );
    assert!(
        matches!(saw, Ok(Ok(0))),
        "an idle flood left the peer blocked in its read: {saw:?}"
    );
    assert!(conn.is_closed(), "an idle flood left the connection open");
    drop(conn);
}

#[tokio::test(flavor = "current_thread")]
async fn idle_watch_stops_a_flood_of_unsolicited_bytes() {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let accepted = tokio::spawn(async move {
        let (socket, _) = listener.accept().await.unwrap();
        let (mut reader, mut writer) = socket.into_split();
        let chunk = vec![0xabu8; 64 * 1024];
        let limit = usize::try_from(MAX_FRAME).unwrap_or(usize::MAX) + chunk.len();
        let mut sent = 0usize;
        while sent < limit {
            if writer.write_all(&chunk).await.is_err() {
                break;
            }
            sent += chunk.len();
        }
        let mut buf = [0u8; 8];
        tokio::time::timeout(Duration::from_millis(300), reader.read(&mut buf)).await
    });
    let conn = BrokerConn::connect(&addr.to_string(), "idle-flood", Duration::from_secs(2))
        .await
        .unwrap();
    let saw = accepted.await.unwrap();
    assert!(
        matches!(saw, Ok(Ok(0))),
        "an idle flood left the peer blocked in its read: {saw:?}"
    );
    assert!(conn.is_closed(), "an idle flood left the connection open");
    drop(conn);
}

#[tokio::test(flavor = "current_thread")]
async fn queued_byte_does_not_close_an_idle_pipeline() {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let accepted = tokio::spawn(async move {
        let (socket, _) = listener.accept().await.unwrap();
        let (mut reader, mut writer) = socket.into_split();
        writer.write_all(&[0x01]).await.unwrap();
        let mut buf = [0u8; 8];
        tokio::time::timeout(Duration::from_millis(300), reader.read(&mut buf)).await
    });
    let conn = BrokerConn::connect(&addr.to_string(), "pipe-byte", Duration::from_secs(2))
        .await
        .unwrap();
    let pipeline = BrokerPipeline::new(conn);
    let saw = accepted.await.unwrap();
    assert!(
        saw.is_err(),
        "a queued byte closed an idle pipeline: {saw:?}"
    );
    assert!(
        !pipeline.is_closed(),
        "a queued byte marked the pipeline closed"
    );
    drop(pipeline);
}

#[tokio::test(flavor = "current_thread")]
async fn idle_pipeline_shuts_down_when_the_broker_stops_writing() {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let accepted = tokio::spawn(async move {
        let (socket, _) = listener.accept().await.unwrap();
        let (mut reader, mut writer) = socket.into_split();
        writer.shutdown().await.unwrap();
        let mut buf = [0u8; 8];
        tokio::time::timeout(Duration::from_millis(300), reader.read(&mut buf)).await
    });
    let conn = BrokerConn::connect(&addr.to_string(), "pipeline-idle", Duration::from_secs(2))
        .await
        .unwrap();
    let pipeline = BrokerPipeline::new(conn);
    let saw = accepted.await.unwrap();
    assert!(
        matches!(saw, Ok(Ok(0))),
        "peer stayed in the read after its write shutdown: {saw:?}"
    );
    drop(pipeline);
}
