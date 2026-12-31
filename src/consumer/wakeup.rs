//! Interrupting a blocked poll.

use super::Consumer;
use crate::error::{Error, Result};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::Arc;
use tokio::sync::watch;

/// Thread-safe handle that interrupts [`Consumer::fetch`] / group `poll`.
///
/// [`Consumer`] is not `Sync`. Clone this handle onto another task for shutdown.
#[derive(Clone)]
pub struct WakeupHandle {
    pub(super) flag: Arc<AtomicBool>,
    tx: watch::Sender<bool>,
}

impl WakeupHandle {
    /// Make the next (or in-flight) fetch return [`Error::Wakeup`].
    pub fn wakeup(&self) {
        self.flag.store(true, Ordering::SeqCst);
        let _previous = self.tx.send_replace(true);
    }
}

impl Consumer {
    pub(crate) fn wakeup_flag(&self) -> Arc<AtomicBool> {
        Arc::clone(&self.wakeup)
    }

    /// Watch the same flag [`Self::wakeup`] sets, so a dial can stop mid-read.
    pub(crate) fn subscribe_wakeup(&self) -> watch::Receiver<bool> {
        self.wakeup_tx.subscribe()
    }

    /// Interrupt [`Self::fetch`] (and group `poll` that calls it).
    ///
    /// Safe to call while fetch is running on this task. From another task,
    /// use [`Self::wakeup_handle`].
    pub fn wakeup(&self) {
        self.wakeup.store(true, Ordering::SeqCst);
        let _previous = self.wakeup_tx.send_replace(true);
    }

    /// Cloneable handle for [`Self::wakeup`] from another task.
    #[must_use]
    pub fn wakeup_handle(&self) -> WakeupHandle {
        WakeupHandle {
            flag: Arc::clone(&self.wakeup),
            tx: self.wakeup_tx.clone(),
        }
    }

    pub(crate) fn take_wakeup(&self) -> bool {
        let was = self.wakeup.swap(false, Ordering::SeqCst);
        if was {
            let _previous = self.wakeup_tx.send_replace(false);
        }
        was
    }

    pub(super) fn reject_pending_wakeup(&self) -> Result<()> {
        if self.take_wakeup() {
            Err(Error::Wakeup)
        } else {
            Ok(())
        }
    }

    pub(super) fn woken(&self) -> bool {
        self.wakeup.load(Ordering::SeqCst)
    }
}
