//! Opening connections.

use super::address::parse_and_validate_addresses;
use super::deadline::settle_closed_socket;
use super::idle::spawn_idle_watch;
use super::link::Link;
use super::tls::{wrap_tls, TlsConfig};
use super::transport::Transport;
use super::BrokerConn;
use crate::error::{Error, Result};
use bytes::BytesMut;
use std::sync::Arc;
use std::time::{Duration, Instant};
use tokio::net::TcpStream;
use tokio::task::{AbortHandle, JoinSet};
use tokio::time::timeout;

impl BrokerConn {
    /// Connect without TLS.
    pub async fn connect(addr: &str, client_id: &str, connect_timeout: Duration) -> Result<Self> {
        Self::connect_tls(addr, client_id, connect_timeout, None).await
    }

    /// Cancel connects that lost the race and wait until their sockets close.
    async fn finish_aborted_connects(mut losers: JoinSet<Result<Self>>) {
        losers.abort_all();
        let mut turns = 0;
        while turns < 8 && !losers.is_empty() {
            tokio::select! {
                biased;
                joined = losers.join_next() => {
                    if let Some(Ok(Ok(mut conn))) = joined {
                        conn.close_and_release().await;
                    }
                }
                () = tokio::task::yield_now() => turns += 1,
            }
        }
        settle_closed_socket().await;
    }

    /// Try each bootstrap address until one connects.
    pub async fn connect_tls_any(
        addrs: &[String],
        client_id: &str,
        connect_timeout: Duration,
        tls: Option<&TlsConfig>,
    ) -> Result<Self> {
        const PARALLELISM: usize = 8;
        let addrs = parse_and_validate_addresses(addrs)?;
        if let [addr] = addrs.as_slice() {
            return Self::connect_tls(addr, client_id, connect_timeout, tls).await;
        }
        let mut waiting = addrs.into_iter();
        let mut dialing = JoinSet::new();
        let mut last = Error::protocol("all bootstrap servers failed");
        loop {
            for addr in waiting.by_ref().take(PARALLELISM - dialing.len()) {
                let client_id = client_id.to_string();
                let tls = tls.cloned();
                let _ = dialing.spawn(async move {
                    Self::connect_tls(&addr, &client_id, connect_timeout, tls.as_ref()).await
                });
            }
            match dialing.join_next().await {
                Some(Ok(Ok(conn))) => {
                    Self::finish_aborted_connects(dialing).await;
                    return Ok(conn);
                }
                Some(Ok(Err(error))) => last = error,
                Some(Err(error)) => {
                    last = Error::protocol(format!("bootstrap handshake: {error}"));
                }
                None => return Err(last),
            }
        }
    }

    /// Connect, optionally with rustls.
    pub async fn connect_tls(
        addr: &str,
        client_id: &str,
        connect_timeout: Duration,
        tls: Option<&TlsConfig>,
    ) -> Result<Self> {
        let tcp = timeout(connect_timeout, TcpStream::connect(addr))
            .await
            .map_err(|_| Error::Timeout)??;
        tcp.set_nodelay(true)?;
        let transport = match tls {
            None => Transport::Tcp(tcp),
            Some(tls) => {
                // A peer that accepts TCP but never handshakes must time out,
                // and a failed handshake never falls back to plaintext.
                let handshake = timeout(connect_timeout, wrap_tls(tcp, addr, tls)).await;
                match handshake.unwrap_or(Err(Error::Timeout)) {
                    Ok(stream) => Transport::Tls(Box::new(stream)),
                    Err(error) => {
                        settle_closed_socket().await;
                        return Err(error);
                    }
                }
            }
        };
        let link = Link::new(transport);
        let idle_watch = spawn_idle_watch(&link);
        Ok(Self::with_link(link, idle_watch, addr, client_id))
    }

    fn with_link(link: Arc<Link>, idle_watch: AbortHandle, addr: &str, client_id: &str) -> Self {
        Self {
            link,
            idle_watch,
            read_buf: BytesMut::with_capacity(8 * 1024),
            write_buf: BytesMut::with_capacity(16 * 1024),
            next_correlation: 1,
            sasl_correlation: 0,
            client_id: client_id.to_string(),
            addr: addr.to_string(),
            last_io: Instant::now(),
            stats: None,
            produce_version: -1,
            fetch_version: -1,
            heartbeat_version: -1,
            sync_group_version: -1,
            leave_group_version: -1,
            consumer_group_heartbeat_version: -1,
            share_group_heartbeat_version: -1,
            sasl_handshake_version: -1,
            sasl_authenticate_version: -1,
            find_coordinator_version: -1,
            offset_commit_version: 0,
            offset_fetch_version: 0,
            join_group_version: 0,
            offset_commit_range: None,
            offset_fetch_range: None,
            session_lifetime_ms: None,
            authenticated_at: None,
            sasl_session_expires_at: None,
            reauth_at: None,
            in_flight: 0,
        }
    }

    /// A connection whose reads return `body` in ready `chunk`s, each followed
    /// by a pause. It has no idle watch.
    #[cfg(test)]
    pub(super) fn script_conn(body: Vec<u8>, chunk: usize, pause: Duration) -> Self {
        let parked = tokio::spawn(std::future::pending::<()>());
        parked.abort();
        let link = Link::new(Transport::Script(super::test_io::ScriptIo {
            body,
            pos: 0,
            chunk,
            pause,
        }));
        Self::with_link(link, parked.abort_handle(), "script", "script")
    }
}

#[cfg(test)]
mod tests;
