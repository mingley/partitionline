use std::time::Duration;
use tokio::io::AsyncReadExt;

pub(super) async fn assert_retired_peer(peer: &mut tokio::net::TcpStream) {
    let mut byte = [0u8; 1];
    let result = tokio::time::timeout(Duration::from_secs(2), peer.read(&mut byte))
        .await
        .expect("peer did not observe retirement");
    match result {
        Ok(0) => {}
        Err(error) if error.kind() == std::io::ErrorKind::ConnectionReset => {}
        other => panic!("expected EOF or a reset, got {other:?}"),
    }
}
