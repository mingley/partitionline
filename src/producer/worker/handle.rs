//! Queueing records to a broker worker.

use super::super::pending::Pending;
use crate::error::Result;
use crate::producer::payload::PayloadArena;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::Arc;
use tokio::sync::{mpsc, oneshot, Notify};

pub(crate) enum Ctrl {
    Flush(oneshot::Sender<Result<()>>),
    Close(oneshot::Sender<Result<()>>),
    /// Redial an idle leader socket. Ignored when a produce is already in flight.
    Reconnect,
}

#[derive(Clone)]
pub(crate) struct WorkerHandle {
    pub(crate) id: Arc<()>,
    pub(crate) admission: Arc<WorkerAdmission>,
    pub(crate) data: crate::producer::worker::queue::Sender<Pending>,
    pub(crate) ctrl: mpsc::Sender<Ctrl>,
    pub(crate) task: Arc<WorkerTask>,
}

/// Final worker ownership is separate from task handles used for observation.
pub(crate) struct WorkerTask {
    pub(crate) handle: Arc<tokio::task::JoinHandle<()>>,
    admission: Arc<WorkerAdmission>,
}

impl WorkerTask {
    pub(crate) fn abort(&self) {
        self.handle.abort();
    }

    #[cfg(test)]
    pub(crate) fn is_finished(&self) -> bool {
        self.handle.is_finished()
    }
}

impl Drop for WorkerTask {
    fn drop(&mut self) {
        self.admission.close();
        self.handle.abort();
    }
}

/// Linearizes a channel send with worker retirement. Receiver::close alone
/// cannot reject a permit that a sender acquired before the close.
pub(crate) struct WorkerAdmission {
    pub(crate) accepting: AtomicBool,
    /// Held while a send commits. Small payloads are copied in here then.
    pub(crate) commit: parking_lot::Mutex<PayloadArena>,
    producer_closed: Option<Arc<AtomicBool>>,
    pub(crate) closed: Notify,
}

impl WorkerAdmission {
    pub(crate) fn new() -> Self {
        Self {
            accepting: AtomicBool::new(true),
            commit: parking_lot::Mutex::default(),
            producer_closed: None,
            closed: Notify::new(),
        }
    }

    pub(crate) fn for_producer(closed: Arc<AtomicBool>) -> Self {
        Self {
            producer_closed: Some(closed),
            ..Self::new()
        }
    }

    pub(crate) fn is_accepting(&self) -> bool {
        self.accepting.load(Ordering::Acquire)
            && self
                .producer_closed
                .as_ref()
                .is_none_or(|closed| !closed.load(Ordering::SeqCst))
    }

    pub(crate) fn close(&self) {
        let commit = self.commit.lock();
        let was_accepting = self.accepting.swap(false, Ordering::AcqRel);
        drop(commit);
        if was_accepting {
            self.closed.notify_waiters();
        }
    }
}

pub(crate) struct WorkerPermit<'a> {
    admission: &'a WorkerAdmission,
    permit: crate::producer::worker::queue::Permit<'a, Pending>,
}

impl WorkerPermit<'_> {
    #[expect(
        clippy::result_large_err,
        reason = "Rejected sends return the owned record without allocating."
    )]
    pub(crate) fn send(self, mut pending: Pending) -> std::result::Result<(), Pending> {
        let mut arena = self.admission.commit.lock();
        if !self.admission.is_accepting() {
            return Err(pending);
        }
        arena.adopt(&mut pending.rec);
        self.permit.send(pending);
        Ok(())
    }
}

impl WorkerHandle {
    pub(crate) fn new(
        id: Arc<()>,
        admission: Arc<WorkerAdmission>,
        data: crate::producer::worker::queue::Sender<Pending>,
        ctrl: mpsc::Sender<Ctrl>,
        task: Arc<tokio::task::JoinHandle<()>>,
    ) -> Self {
        let task = Arc::new(WorkerTask {
            handle: task,
            admission: Arc::clone(&admission),
        });
        Self {
            id,
            admission,
            data,
            ctrl,
            task,
        }
    }

    pub(crate) async fn reserve(
        &self,
    ) -> std::result::Result<WorkerPermit<'_>, mpsc::error::SendError<()>> {
        if !self.admission.is_accepting() {
            return Err(mpsc::error::SendError(()));
        }
        match self.data.try_reserve() {
            Ok(permit) => {
                return Ok(WorkerPermit {
                    admission: &self.admission,
                    permit,
                });
            }
            Err(mpsc::error::TrySendError::Closed(())) => {
                return Err(mpsc::error::SendError(()));
            }
            Err(mpsc::error::TrySendError::Full(())) => {}
        }
        // Register before checking closure. Retirement need not wait for the
        // old receiver to be dropped before a blocked admission can reroute.
        let closed = self.admission.closed.notified();
        tokio::pin!(closed);
        let _registered = closed.as_mut().enable();
        if !self.admission.is_accepting() {
            return Err(mpsc::error::SendError(()));
        }
        let permit = tokio::select! {
            biased;
            () = closed.as_mut() => return Err(mpsc::error::SendError(())),
            result = self.data.reserve() => result?,
        };
        Ok(WorkerPermit {
            admission: &self.admission,
            permit,
        })
    }

    #[expect(
        clippy::result_large_err,
        reason = "Rejected sends return the owned record without allocating."
    )]
    pub(crate) async fn send(
        &self,
        pending: Pending,
    ) -> std::result::Result<(), mpsc::error::SendError<Pending>> {
        match self.reserve().await {
            Ok(permit) => permit.send(pending).map_err(mpsc::error::SendError),
            Err(_) => Err(mpsc::error::SendError(pending)),
        }
    }

    #[expect(
        clippy::result_large_err,
        reason = "Rejected sends return the owned record without allocating."
    )]
    pub(crate) fn try_send(
        &self,
        pending: Pending,
    ) -> std::result::Result<(), mpsc::error::TrySendError<Pending>> {
        let permit = match self.data.try_reserve() {
            Ok(permit) => permit,
            Err(mpsc::error::TrySendError::Full(())) if self.admission.is_accepting() => {
                return Err(mpsc::error::TrySendError::Full(pending));
            }
            Err(_) => return Err(mpsc::error::TrySendError::Closed(pending)),
        };
        WorkerPermit {
            admission: &self.admission,
            permit,
        }
        .send(pending)
        .map_err(mpsc::error::TrySendError::Closed)
    }
}

#[cfg(test)]
mod tests;
