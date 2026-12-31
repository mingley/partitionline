use super::*;
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::TcpListener;

#[tokio::test(flavor = "current_thread")]
async fn queued_bytes_do_not_block_the_heartbeat_interval() {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let accepted = tokio::spawn(async move {
        let (socket, _) = listener.accept().await.unwrap();
        let (_reader, mut writer) = socket.into_split();
        writer.write_all(&[0x01]).await.unwrap();
        // Stay open so the client is not simply observing a close.
        tokio::time::sleep(Duration::from_secs(2)).await;
    });
    let conn = BrokerConn::connect(&addr.to_string(), "queued-hb", Duration::from_secs(2))
        .await
        .unwrap();
    let mut conn = Some(conn);
    let queued = tokio::time::timeout(Duration::from_millis(300), async {
        loop {
            if conn.as_ref().is_some_and(BrokerConn::has_queued_response) {
                break;
            }
            tokio::task::yield_now().await;
        }
    })
    .await;
    assert!(
        queued.is_ok(),
        "queued bytes never became visible to the heartbeat"
    );
    {
        let mut waiting = std::pin::pin!(coordinator_lost(&mut conn));
        tokio::select! {
            _ = &mut waiting => panic!("queued bytes ended the heartbeat wait"),
            _ = tokio::time::sleep(Duration::from_millis(50)) => {}
        }
    }
    assert!(
        conn.is_some(),
        "queued bytes dropped the coordinator socket"
    );
    drop(conn);
    drop(accepted);
}
#[tokio::test(flavor = "current_thread")]
async fn close_after_queued_bytes_shuts_the_heartbeat_socket() {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let (gate_tx, gate_rx) = tokio::sync::oneshot::channel::<()>();
    let accepted = tokio::spawn(async move {
        let (socket, _) = listener.accept().await.unwrap();
        let (mut reader, mut writer) = socket.into_split();
        writer.write_all(&[0x01]).await.unwrap();
        gate_rx.await.unwrap();
        writer.shutdown().await.unwrap();
        let mut buf = [0u8; 8];
        tokio::time::timeout(Duration::from_millis(300), reader.read(&mut buf)).await
    });
    let conn = BrokerConn::connect(&addr.to_string(), "queued-close", Duration::from_secs(2))
        .await
        .unwrap();
    let mut conn = Some(conn);
    let queued = tokio::time::timeout(Duration::from_millis(300), async {
        loop {
            if conn.as_ref().is_some_and(BrokerConn::has_queued_response) {
                break;
            }
            tokio::task::yield_now().await;
        }
    })
    .await;
    assert!(
        queued.is_ok(),
        "queued bytes never became visible to the heartbeat"
    );
    {
        let mut waiting = std::pin::pin!(coordinator_lost(&mut conn));
        tokio::select! {
            _ = &mut waiting => panic!("closed before the peer shut its write half"),
            _ = tokio::time::sleep(Duration::from_millis(30)) => {}
        }
        gate_tx.send(()).unwrap();
        let noticed = tokio::time::timeout(Duration::from_millis(300), waiting).await;
        assert!(
            noticed.is_ok(),
            "a close after queued bytes was not noticed before the heartbeat interval"
        );
    }
    let saw = accepted.await.unwrap();
    assert!(
        matches!(saw, Ok(Ok(0))),
        "peer stayed in the read after it closed a socket that already had queued bytes: {saw:?}"
    );
    drop(conn);
}
#[test]
fn classic_heartbeat_rejoins_a_lost_generation_and_fails_a_fence() {
    assert!(matches!(classic_heartbeat(0), ClassicHeartbeat::Ready));
    assert!(matches!(
        classic_heartbeat(error::REBALANCE_IN_PROGRESS),
        ClassicHeartbeat::Rejoin
    ));
    assert!(matches!(
        classic_heartbeat(error::ILLEGAL_GENERATION),
        ClassicHeartbeat::Rejoin
    ));
    assert!(matches!(
        classic_heartbeat(error::UNKNOWN_MEMBER_ID),
        ClassicHeartbeat::Rejoin
    ));
    assert!(matches!(
        classic_heartbeat(error::FENCED_INSTANCE_ID),
        ClassicHeartbeat::Failed
    ));
    assert!(matches!(
        classic_heartbeat(error::UNSUPPORTED_VERSION),
        ClassicHeartbeat::Failed
    ));
}
