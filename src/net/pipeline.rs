//! Several requests in flight on one connection.

use super::deadline::Deadline;
use super::BrokerConn;
use crate::error::{Error, Result};
use bytes::{Bytes, BytesMut};
use run::{Command, PipelineLoop, Reply, Request};
use std::fmt;
use std::future::Future;
use std::pin::Pin;
use std::sync::atomic::{AtomicBool, AtomicU8, Ordering};
use std::sync::Arc;
use std::time::{Duration, Instant};
use tokio::sync::{mpsc, oneshot};

mod run;

/// State of a pipelined broker connection.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum PipelineState {
    /// Active and processing application requests.
    Active,
    /// Quiescing: waiting for all in-flight application requests on the wire to complete.
    /// New requests are queued in memory and held.
    Quiescing,
    /// Reauthenticating: mid-connection SASL reauthentication is executing on the wire.
    /// In-flight application request count is 0. New requests are queued in memory.
    Reauthenticating,
    /// Connection has been closed, disconnected, shut down, or session expired.
    Closed,
}

impl PipelineState {
    fn to_u8(self) -> u8 {
        match self {
            Self::Active => 0,
            Self::Quiescing => 1,
            Self::Reauthenticating => 2,
            Self::Closed => 3,
        }
    }

    fn from_u8(v: u8) -> Self {
        match v {
            0 => Self::Active,
            1 => Self::Quiescing,
            2 => Self::Reauthenticating,
            _ => Self::Closed,
        }
    }
}

/// A status snapshot of a [`BrokerPipeline`].
#[derive(Clone, Debug)]
pub struct PipelineStatus {
    /// Current state of the pipeline.
    pub state: PipelineState,
    /// Number of application requests currently in flight on the wire.
    pub in_flight: usize,
    /// Number of accepted application requests waiting in the queue.
    pub queued: usize,
    /// Broker session lifetime in milliseconds, if negotiated via SaslAuthenticate v1+.
    pub session_lifetime_ms: Option<i64>,
    /// Instant when SASL authentication completed.
    pub authenticated_at: Option<Instant>,
    /// Absolute instant when the broker SASL session expires.
    pub session_expiry: Option<Instant>,
    /// Instant at which proactive reauthentication should start (85% threshold).
    pub reauth_at: Option<Instant>,
    /// Whether the broker SASL session has expired.
    pub is_session_expired: bool,
    /// Whether the connection needs reauthentication.
    pub needs_reauth: bool,
    /// Whether the underlying connection is closed.
    pub is_closed: bool,
}

/// Several requests in flight on one connection, with SASL reauthentication.
///
/// While the connection reauthenticates:
/// 1. Requests on the wire finish first.
/// 2. New requests are accepted and queued.
/// 3. SASL runs on the quiet connection, with its own correlation ids.
/// 4. Queued requests are sent once it succeeds.
/// 5. If it fails, or the connection closes, every accepted request fails.
#[derive(Clone)]
pub struct BrokerPipeline {
    commands: mpsc::Sender<Command>,
    pub(super) closed: Arc<AtomicBool>,
    shared_state: Arc<AtomicU8>,
    pub(super) task: Arc<tokio::task::JoinHandle<()>>,
}

impl Drop for BrokerPipeline {
    fn drop(&mut self) {
        // The loop can be inside a socket write, where it does not watch the
        // command channel. Dropping the last handle aborts that write.
        // Dropping a `JoinHandle` alone would detach it.
        if Arc::strong_count(&self.task) == 1 {
            self.task.abort();
        }
    }
}

impl fmt::Debug for BrokerPipeline {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("BrokerPipeline")
            .field("state", &self.state())
            .field("closed", &self.is_closed())
            .finish()
    }
}

impl BrokerPipeline {
    /// Create a new pipelined connection wrapper with default max in-flight (5).
    #[must_use]
    pub fn new(conn: BrokerConn) -> Self {
        Self::with_max_in_flight(conn, 5)
    }

    /// Create a new pipelined connection wrapper with specified max in-flight requests.
    #[must_use]
    pub fn with_max_in_flight(conn: BrokerConn, max_in_flight: usize) -> Self {
        let (commands, received) = mpsc::channel(128);
        let closed = Arc::clone(&conn.link.closed);
        let shared_state = Arc::new(AtomicU8::new(PipelineState::Active.to_u8()));
        let pipeline =
            PipelineLoop::new(conn, max_in_flight.max(1), received, shared_state.clone());
        Self {
            commands,
            closed,
            shared_state,
            task: Arc::new(tokio::spawn(pipeline.run())),
        }
    }

    /// Send one command to the connection loop and wait for its answer.
    async fn call<T>(&self, command: impl FnOnce(Reply<T>) -> Command) -> Result<T> {
        let (reply, answer) = oneshot::channel();
        let sent = self.commands.send(command(reply)).await;
        sent.map_err(|_| Error::Closed)?;
        answer.await.map_err(|_| Error::Closed)?
    }

    /// Test hook: the connection loop task.
    #[doc(hidden)]
    #[must_use]
    pub fn test_task(&self) -> Arc<tokio::task::JoinHandle<()>> {
        Arc::clone(&self.task)
    }

    /// Whether this pipeline's underlying connection is closed.
    #[must_use]
    pub fn is_closed(&self) -> bool {
        self.closed.load(Ordering::SeqCst) || self.state() == PipelineState::Closed
    }

    /// Current pipeline state.
    #[must_use]
    pub fn state(&self) -> PipelineState {
        PipelineState::from_u8(self.shared_state.load(Ordering::SeqCst))
    }

    /// Submit an application request to the pipeline.
    ///
    /// If the pipeline is currently quiescing or reauthenticating, the request is
    /// accepted into the queue and will be dispatched once reauthentication succeeds
    /// and the pipeline resumes. Accepted work is never lost.
    pub async fn request<F>(
        &self,
        api_key: i16,
        api_version: i16,
        encode_body: F,
        timeout: Duration,
    ) -> Result<Bytes>
    where
        F: FnOnce(&mut BytesMut) -> Result<()> + Send + 'static,
    {
        if self.is_closed() {
            return Err(Error::Closed);
        }
        let deadline = Deadline::from_timeout(timeout);
        self.call(|reply| {
            Command::Request(Request {
                api_key,
                api_version,
                encode_body: Box::new(encode_body),
                reply,
                deadline,
            })
        })
        .await
    }

    /// Quiesce the pipeline: stop sending new requests and wait until all in-flight
    /// requests on the wire have received their responses.
    pub async fn quiesce(&self, timeout: Duration) -> Result<()> {
        let deadline = Deadline::from_timeout(timeout);
        self.call(|reply| Command::Quiesce { reply, deadline })
            .await
    }

    /// Resume the pipeline after a manual quiesce.
    pub async fn resume(&self) -> Result<()> {
        self.call(Command::Resume).await
    }

    /// Execute mid-connection reauthentication.
    ///
    /// Automatically quiesces in-flight application requests before invoking `reauth`,
    /// executes `reauth` on the quiet wire using reserved SASL correlation IDs, and
    /// resumes the pipeline upon success. Any application requests accepted while
    /// quiescing or reauthenticating are queued and dispatched upon resumption.
    pub async fn reauthenticate<F>(&self, reauth: F, timeout: Duration) -> Result<()>
    where
        F: for<'a> FnOnce(
                &'a mut BrokerConn,
                Duration,
            ) -> Pin<Box<dyn Future<Output = Result<()>> + Send + 'a>>
            + Send
            + 'static,
    {
        self.call(|reply| Command::Reauthenticate {
            reauth: Box::new(reauth),
            reply,
            timeout,
        })
        .await
    }

    /// Mid-connection OAUTHBEARER reauthentication with access token.
    pub async fn reauthenticate_oauthbearer_token(
        &self,
        token: &str,
        timeout: Duration,
    ) -> Result<()> {
        let token = token.to_string();
        self.reauthenticate(
            move |conn, timeout| {
                Box::pin(async move {
                    crate::protocol::sasl::reauthenticate_oauthbearer_token(conn, &token, timeout)
                        .await
                })
            },
            timeout,
        )
        .await
    }

    /// Mid-connection OAUTHBEARER reauthentication with token provider.
    pub async fn reauthenticate_with_token_provider<
        P: crate::protocol::oidc::TokenProvider + ?Sized,
    >(
        &self,
        provider: &P,
        timeout: Duration,
    ) -> Result<()> {
        let token = provider.token(timeout).await?;
        self.reauthenticate_oauthbearer_token(&token, timeout).await
    }

    /// Mid-connection PLAIN reauthentication.
    pub async fn reauthenticate_plain(
        &self,
        user: &str,
        pass: &str,
        timeout: Duration,
    ) -> Result<()> {
        let user = user.to_string();
        let pass = pass.to_string();
        self.reauthenticate(
            move |conn, timeout| {
                Box::pin(async move {
                    crate::protocol::sasl::reauthenticate_plain(conn, &user, &pass, timeout).await
                })
            },
            timeout,
        )
        .await
    }

    /// Mid-connection SCRAM reauthentication.
    pub async fn reauthenticate_scram(
        &self,
        alg: crate::protocol::scram::ScramAlg,
        user: &str,
        pass: &str,
        timeout: Duration,
    ) -> Result<()> {
        let user = user.to_string();
        let pass = pass.to_string();
        self.reauthenticate(
            move |conn, timeout| {
                Box::pin(async move {
                    crate::protocol::sasl::reauthenticate_scram(conn, alg, &user, &pass, timeout)
                        .await
                })
            },
            timeout,
        )
        .await
    }

    /// Query the pipeline status.
    pub async fn status(&self) -> Result<PipelineStatus> {
        self.call(Command::Status).await
    }

    /// Number of in-flight application requests currently on the wire.
    pub async fn in_flight_count(&self) -> Result<usize> {
        Ok(self.status().await?.in_flight)
    }

    /// Number of accepted application requests waiting in the queue.
    pub async fn queued_count(&self) -> Result<usize> {
        Ok(self.status().await?.queued)
    }

    /// Whether the pipeline is currently quiesced with 0 in-flight requests.
    pub async fn is_quiesced(&self) -> Result<bool> {
        let st = self.status().await?;
        Ok(st.state == PipelineState::Quiescing && st.in_flight == 0)
    }

    /// Broker session lifetime in milliseconds.
    pub async fn session_lifetime_ms(&self) -> Result<Option<i64>> {
        Ok(self.status().await?.session_lifetime_ms)
    }

    /// Whether the broker SASL session has expired.
    pub async fn is_session_expired(&self) -> Result<bool> {
        Ok(self.status().await?.is_session_expired)
    }

    /// Whether proactive reauthentication threshold has been reached.
    pub async fn needs_reauth(&self) -> Result<bool> {
        Ok(self.status().await?.needs_reauth)
    }

    /// Gracefully shutdown the pipeline and close the connection.
    pub async fn shutdown(&self) {
        // An error means the loop already ended, which is what was asked for.
        let _ended = self.call(Command::Shutdown).await;
    }
}

#[cfg(test)]
mod tests;
