//! The task that owns a pipelined connection.

use super::super::deadline::Deadline;
use super::super::session::session_expired;
use super::super::BrokerConn;
use super::{PipelineState, PipelineStatus};
use crate::error::{Error, Result};
use bytes::{Bytes, BytesMut};
use std::collections::VecDeque;
use std::future::Future;
use std::pin::Pin;
use std::sync::atomic::{AtomicU8, Ordering};
use std::sync::Arc;
use std::time::Duration;
use tokio::sync::{mpsc, oneshot};

pub(super) type Reply<T> = oneshot::Sender<Result<T>>;

type EncodeBody = Box<dyn FnOnce(&mut BytesMut) -> Result<()> + Send>;

type Reauth = Box<
    dyn for<'a> FnOnce(
            &'a mut BrokerConn,
            Duration,
        ) -> Pin<Box<dyn Future<Output = Result<()>> + Send + 'a>>
        + Send,
>;

pub(super) struct Request {
    pub(super) api_key: i16,
    pub(super) api_version: i16,
    pub(super) encode_body: EncodeBody,
    pub(super) reply: Reply<Bytes>,
    pub(super) deadline: Deadline,
}

pub(super) enum Command {
    Request(Request),
    Quiesce {
        reply: Reply<()>,
        deadline: Deadline,
    },
    Resume(Reply<()>),
    Reauthenticate {
        reauth: Reauth,
        reply: Reply<()>,
        timeout: Duration,
    },
    Status(Reply<PipelineStatus>),
    Shutdown(Reply<()>),
}

/// A request on the wire.
struct InFlight {
    correlation_id: i32,
    api_key: i16,
    api_version: i16,
    reply: Reply<Bytes>,
    deadline: Deadline,
}

/// Answer a caller, who may have stopped waiting.
fn answer<T>(reply: Reply<T>, result: Result<T>) {
    drop(reply.send(result));
}

/// Read the oldest response, or wait for the broker to leave if none is due.
/// Cancelling this keeps the connection usable.
async fn next_response(conn: &mut BrokerConn, oldest: Option<&InFlight>) -> Result<Bytes> {
    match oldest {
        Some(request) => {
            conn.read_response_resumable(
                request.api_key,
                request.api_version,
                request.correlation_id,
                request.deadline,
            )
            .await
        }
        None => {
            // Without this, a broker that leaves would wait for the next request.
            let _left = conn.peer_left().await;
            Err(Error::Closed)
        }
    }
}

pub(super) struct PipelineLoop {
    conn: BrokerConn,
    max_in_flight: usize,
    commands: mpsc::Receiver<Command>,
    state: PipelineState,
    /// Copy of `state` for the pipeline handles.
    shared_state: Arc<AtomicU8>,
    in_flight: VecDeque<InFlight>,
    queued: VecDeque<Request>,
    quiesce_waiters: Vec<Reply<()>>,
}

impl PipelineLoop {
    pub(super) fn new(
        conn: BrokerConn,
        max_in_flight: usize,
        commands: mpsc::Receiver<Command>,
        shared_state: Arc<AtomicU8>,
    ) -> Self {
        Self {
            conn,
            max_in_flight,
            commands,
            state: PipelineState::Active,
            shared_state,
            in_flight: VecDeque::new(),
            queued: VecDeque::new(),
            quiesce_waiters: Vec::new(),
        }
    }

    pub(super) async fn run(mut self) {
        while self.state != PipelineState::Closed {
            tokio::select! {
                read = next_response(&mut self.conn, self.in_flight.front()) => {
                    self.on_response(read).await;
                }
                command = self.commands.recv() => match command {
                    Some(command) => self.on_command(command).await,
                    None => self.close(&Error::Closed).await,
                },
            }
            self.send_queued().await;
        }
        while let Ok(command) = self.commands.try_recv() {
            self.refuse(command);
        }
    }

    fn set_state(&mut self, state: PipelineState) {
        self.state = state;
        self.shared_state.store(state.to_u8(), Ordering::SeqCst);
    }

    /// Close the connection, then fail everything that was accepted. The
    /// broker is gone by the time the callers hear about it.
    async fn close(&mut self, error: &Error) {
        self.conn.close_and_release().await;
        self.set_state(PipelineState::Closed);
        for request in self.in_flight.drain(..) {
            answer(request.reply, Err(error.clone()));
        }
        for request in self.queued.drain(..) {
            answer(request.reply, Err(error.clone()));
        }
        for reply in self.quiesce_waiters.drain(..) {
            answer(reply, Err(error.clone()));
        }
    }

    async fn send_queued(&mut self) {
        while self.state == PipelineState::Active && self.in_flight.len() < self.max_in_flight {
            let Some(request) = self.queued.pop_front() else {
                return;
            };
            if request.deadline.is_expired() {
                answer(request.reply, Err(Error::Timeout));
                continue;
            }
            let sent = self
                .conn
                .send_deadline(
                    request.api_key,
                    request.api_version,
                    request.encode_body,
                    request.deadline,
                )
                .await;
            match sent {
                Ok(correlation_id) => self.in_flight.push_back(InFlight {
                    correlation_id,
                    api_key: request.api_key,
                    api_version: request.api_version,
                    reply: request.reply,
                    deadline: request.deadline,
                }),
                Err(error) => {
                    self.close(&error).await;
                    answer(request.reply, Err(error));
                }
            }
        }
    }

    async fn on_response(&mut self, read: Result<Bytes>) {
        match read {
            Ok(body) => {
                if let Some(request) = self.in_flight.pop_front() {
                    answer(request.reply, Ok(body));
                }
                if self.in_flight.is_empty() && self.state == PipelineState::Quiescing {
                    self.answer_quiesced();
                }
            }
            Err(error) => self.close(&error).await,
        }
    }

    fn answer_quiesced(&mut self) {
        for reply in self.quiesce_waiters.drain(..) {
            answer(reply, Ok(()));
        }
    }

    async fn on_command(&mut self, command: Command) {
        if self.conn.is_closed() {
            return self.refuse(command);
        }
        match command {
            Command::Request(request) => {
                self.queued.push_back(request);
                if self.conn.is_session_expired() {
                    self.close(&session_expired()).await;
                }
            }
            Command::Quiesce { reply, deadline } => {
                if deadline.is_expired() {
                    return answer(reply, Err(Error::Timeout));
                }
                self.set_state(PipelineState::Quiescing);
                self.quiesce_waiters.push(reply);
                if self.in_flight.is_empty() {
                    self.answer_quiesced();
                }
            }
            Command::Resume(reply) => {
                self.set_state(PipelineState::Active);
                answer(reply, Ok(()));
            }
            Command::Reauthenticate {
                reauth,
                reply,
                timeout,
            } => {
                let result = self.reauthenticate(reauth, timeout).await;
                if let Err(error) = &result {
                    self.close(error).await;
                }
                answer(reply, result);
            }
            Command::Status(reply) => answer(reply, Ok(self.status())),
            Command::Shutdown(reply) => {
                self.close(&Error::Closed).await;
                answer(reply, Ok(()));
            }
        }
    }

    async fn reauthenticate(&mut self, reauth: Reauth, timeout: Duration) -> Result<()> {
        self.set_state(PipelineState::Quiescing);
        while let Some(oldest) = self.in_flight.front() {
            let body = next_response(&mut self.conn, Some(oldest)).await?;
            self.on_response(Ok(body)).await;
            while let Ok(command) = self.commands.try_recv() {
                self.on_command_while_draining(command).await;
            }
            if self.state == PipelineState::Closed {
                return Err(Error::Closed);
            }
        }
        self.answer_quiesced();
        self.set_state(PipelineState::Reauthenticating);
        reauth(&mut self.conn, timeout).await?;
        self.set_state(PipelineState::Active);
        Ok(())
    }

    async fn on_command_while_draining(&mut self, command: Command) {
        match command {
            Command::Request(request) => self.queued.push_back(request),
            Command::Quiesce { reply, .. } => self.quiesce_waiters.push(reply),
            Command::Resume(reply) => answer(
                reply,
                Err(Error::protocol("cannot resume while reauthenticating")),
            ),
            Command::Reauthenticate { reply, .. } => answer(
                reply,
                Err(Error::protocol("reauthentication already in progress")),
            ),
            Command::Status(reply) => answer(reply, Ok(self.status())),
            Command::Shutdown(reply) => {
                self.close(&Error::Closed).await;
                answer(reply, Ok(()));
            }
        }
    }

    /// Answer a command that arrived after the connection closed.
    fn refuse(&self, command: Command) {
        match command {
            Command::Request(request) => answer(request.reply, Err(Error::Closed)),
            Command::Quiesce { reply, .. }
            | Command::Resume(reply)
            | Command::Reauthenticate { reply, .. } => answer(reply, Err(Error::Closed)),
            Command::Status(reply) => answer(reply, Ok(self.status())),
            Command::Shutdown(reply) => answer(reply, Ok(())),
        }
    }

    fn status(&self) -> PipelineStatus {
        let conn = &self.conn;
        PipelineStatus {
            state: if conn.is_closed() {
                PipelineState::Closed
            } else {
                self.state
            },
            in_flight: self.in_flight.len(),
            queued: self.queued.len(),
            session_lifetime_ms: conn.session_lifetime_ms(),
            authenticated_at: conn.authenticated_at(),
            session_expiry: conn.session_expiry(),
            reauth_at: conn.reauth_at(),
            is_session_expired: conn.is_session_expired(),
            needs_reauth: conn.needs_reauth(),
            is_closed: conn.is_closed(),
        }
    }
}
