//! The transaction error state.

use super::super::shared::Shared;
use crate::error::{Error, Result};
use crate::protocol::txn::{can_handle_abortable_error, TxnErrorDisposition};
use std::sync::atomic::Ordering;

const TXN_ERROR_KIND_MASK: u64 = 7;

const TXN_ERROR_NONE: u64 = 0;

const TXN_ERROR_ABORT_PENDING: u64 = 1;

const TXN_ERROR_ABORTABLE: u64 = 2;

const TXN_ERROR_FATAL_PENDING: u64 = 3;

const TXN_ERROR_FATAL_COMMITTED: u64 = 4;

const TXN_ERROR_TICKET_STEP: u64 = 8;

impl Shared {
    /// Fail with the remembered error while fatal or abort-required.
    pub(crate) fn fail_on_txn_error(&self) -> Result<()> {
        match self.txn_error_state.load(Ordering::SeqCst) & TXN_ERROR_KIND_MASK {
            TXN_ERROR_NONE => return Ok(()),
            TXN_ERROR_ABORT_PENDING => {
                return Err(Error::protocol("transaction in error state"));
            }
            TXN_ERROR_FATAL_PENDING => {
                return Err(Error::protocol(
                    "transactional producer in fatal error state",
                ));
            }
            _ => {}
        }
        #[cfg(test)]
        super::state_races::pause(self, super::state_races::Point::ReaderBeforeCause);
        let error = self.txn_error.lock();
        // Clear or fatal publication can occur while this reader waits.
        match self.txn_error_state.load(Ordering::SeqCst) & TXN_ERROR_KIND_MASK {
            TXN_ERROR_NONE => Ok(()),
            TXN_ERROR_ABORT_PENDING => Err(Error::protocol("transaction in error state")),
            TXN_ERROR_FATAL_PENDING => Err(Error::protocol(
                "transactional producer in fatal error state",
            )),
            _ => match error.as_ref() {
                Some(error) => Err(error.clone()),
                None => Err(Error::protocol("transaction in error state")),
            },
        }
    }

    /// Abort is allowed while abort-required, but not when fatal.
    pub(crate) fn fail_on_txn_fatal(&self) -> Result<()> {
        match self.txn_error_state.load(Ordering::SeqCst) & TXN_ERROR_KIND_MASK {
            TXN_ERROR_FATAL_PENDING => Err(Error::protocol(
                "transactional producer in fatal error state",
            )),
            TXN_ERROR_FATAL_COMMITTED => match self.txn_error.lock().as_ref() {
                Some(error) => Err(error.clone()),
                None => Err(Error::protocol("transactional producer fenced")),
            },
            _ => Ok(()),
        }
    }

    /// Claim a fatal transition before waiting for the cause lock. A fatal
    /// cause replaces an earlier abortable cause; the first fatal wins.
    pub(crate) fn set_txn_fatal(&self, err: Error) {
        #[cfg(test)]
        super::state_races::mark(self, super::state_races::Point::FatalEntry);
        let mut state = self.txn_error_state.load(Ordering::SeqCst);
        loop {
            if state & TXN_ERROR_KIND_MASK >= TXN_ERROR_FATAL_PENDING {
                return;
            }
            let pending = (state & !TXN_ERROR_KIND_MASK) | TXN_ERROR_FATAL_PENDING;
            match self.txn_error_state.compare_exchange_weak(
                state,
                pending,
                Ordering::SeqCst,
                Ordering::SeqCst,
            ) {
                Ok(_) => {
                    self.commit_txn_fatal(pending, err);
                    return;
                }
                Err(observed) => state = observed,
            }
        }
    }

    fn commit_txn_fatal(&self, pending: u64, err: Error) {
        let mut error = self.txn_error.lock();
        *error = Some(err);
        self.txn_error_state.store(
            (pending & !TXN_ERROR_KIND_MASK) | TXN_ERROR_FATAL_COMMITTED,
            Ordering::SeqCst,
        );
    }

    /// Publish an abortable claim before waiting for its cause lock. A new
    /// ticket prevents a cleared old claim from overwriting a later error.
    pub(crate) fn set_txn_abortable(&self, err: Error) {
        #[cfg(test)]
        super::state_races::mark(self, super::state_races::Point::AbortEntry);
        let mut state = self.txn_error_state.load(Ordering::SeqCst);
        let pending = loop {
            if state & TXN_ERROR_KIND_MASK != TXN_ERROR_NONE {
                return;
            }
            let Some(next) = state.checked_add(TXN_ERROR_TICKET_STEP) else {
                #[cfg(test)]
                super::state_races::pause(self, super::state_races::Point::TicketBeforeClaim);
                let pending = (state & !TXN_ERROR_KIND_MASK) | TXN_ERROR_FATAL_PENDING;
                match self.txn_error_state.compare_exchange(
                    state,
                    pending,
                    Ordering::SeqCst,
                    Ordering::SeqCst,
                ) {
                    Ok(_) => {
                        #[cfg(test)]
                        super::state_races::pause(
                            self,
                            super::state_races::Point::TicketAfterClaim,
                        );
                        self.commit_txn_fatal(
                            pending,
                            Error::protocol("transactional error ticket exhausted"),
                        );
                        return;
                    }
                    Err(observed) => {
                        state = observed;
                        continue;
                    }
                }
            };
            let pending = next | TXN_ERROR_ABORT_PENDING;
            match self.txn_error_state.compare_exchange_weak(
                state,
                pending,
                Ordering::SeqCst,
                Ordering::SeqCst,
            ) {
                Ok(_) => break pending,
                Err(observed) => state = observed,
            }
        };
        #[cfg(test)]
        super::state_races::pause(self, super::state_races::Point::AbortClaimed);
        let mut error = self.txn_error.lock();
        if self.txn_error_state.load(Ordering::SeqCst) != pending {
            return;
        }
        #[cfg(test)]
        super::state_races::pause(self, super::state_races::Point::AbortBeforeCause);
        *error = Some(err);
        // A fatal setter can claim PENDING while this lock is held.
        let _published = self.txn_error_state.compare_exchange(
            pending,
            (pending & !TXN_ERROR_KIND_MASK) | TXN_ERROR_ABORTABLE,
            Ordering::SeqCst,
            Ordering::SeqCst,
        );
    }

    /// A completed abort clears its current abortable claim or cause, but
    /// cannot clear a fatal transition.
    pub(crate) fn clear_txn_abortable(&self) {
        #[cfg(test)]
        super::state_races::mark(self, super::state_races::Point::ClearEntry);
        let mut error = self.txn_error.lock();
        let state = self.txn_error_state.load(Ordering::SeqCst);
        if matches!(
            state & TXN_ERROR_KIND_MASK,
            TXN_ERROR_ABORT_PENDING | TXN_ERROR_ABORTABLE
        ) {
            #[cfg(test)]
            super::state_races::pause(self, super::state_races::Point::ClearBeforeCause);
            if self
                .txn_error_state
                .compare_exchange(
                    state,
                    state & !TXN_ERROR_KIND_MASK,
                    Ordering::SeqCst,
                    Ordering::SeqCst,
                )
                .is_ok()
            {
                *error = None;
            }
        }
    }

    #[cfg(test)]
    pub(crate) fn txn_error_test_snapshot(&self) -> (bool, bool) {
        let state = self.txn_error_state.load(Ordering::SeqCst) & TXN_ERROR_KIND_MASK;
        (
            state >= TXN_ERROR_FATAL_PENDING,
            matches!(state, TXN_ERROR_ABORT_PENDING | TXN_ERROR_ABORTABLE),
        )
    }

    #[cfg(test)]
    pub(crate) fn txn_error_test_force_ticket_exhaustion(&self) {
        self.txn_error_state
            .store(!TXN_ERROR_KIND_MASK, Ordering::SeqCst);
    }

    #[cfg(test)]
    pub(crate) fn txn_error_test_force_ticket_before_exhaustion(&self) {
        self.txn_error_state.store(
            (!TXN_ERROR_KIND_MASK) - TXN_ERROR_TICKET_STEP,
            Ordering::SeqCst,
        );
    }

    /// Java `TransactionManager.canHandleAbortableError` for the negotiated
    /// coordinator versions.
    pub(crate) fn txn_can_handle_abortable(&self) -> bool {
        can_handle_abortable_error(self.versions.init_producer_id, self.versions.end_txn)
    }

    /// Record a terminal [`TxnErrorDisposition`]. A retriable code only
    /// reaches here with an exhausted retry budget, which degrades to
    /// abortable (Java turns exhausted retries into `abortable` on the
    /// Produce path; aborting and retrying the whole transaction is safe
    /// for every transactional RPC).
    pub(crate) fn apply_txn_disposition(&self, disposition: TxnErrorDisposition, err: Error) {
        match disposition {
            TxnErrorDisposition::Fatal => self.set_txn_fatal(err),
            TxnErrorDisposition::Abortable | TxnErrorDisposition::Retriable => {
                self.set_txn_abortable(err);
            }
        }
    }
}
