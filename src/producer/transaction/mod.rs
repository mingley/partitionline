//! The transaction API.

pub(super) mod offsets;
pub(super) mod partitions;
pub(super) mod state;
#[cfg(test)]
mod state_races;

use super::complete::clone_err;
use super::coordinator::requests::{timeout_remaining, txn_retry_sleep, txn_roundtrip};
use super::identity::bump_producer_epoch;
use super::Producer;
use crate::error::{Error, Result};
use crate::protocol::api_keys::END_TXN;
use crate::protocol::txn::{
    classify_end_txn_error, decode_end_txn_response, encode_end_txn_request, TransactionResult,
    TxnErrorDisposition,
};
use std::sync::atomic::Ordering;
use std::time::Instant;

/// Java `KafkaProducer.throwIfInvalidGroupMetadata`.
pub(crate) fn reject_java_group_metadata(group: &crate::ConsumerGroupMetadata) -> Result<()> {
    if group.generation_id > 0 && group.member_id == crate::ConsumerGroupMetadata::UNKNOWN_MEMBER_ID
    {
        return Err(Error::protocol(format!(
            "Passed in group metadata {group} has generationId > 0 but the member.id is unknown"
        )));
    }
    Ok(())
}

/// Java `KafkaProducer.throwIfNoTransactionManager`.
pub(crate) fn reject_java_no_transaction_manager() -> Error {
    Error::protocol(
        "Cannot use transactional methods without enabling transactions by setting the transactional.id configuration property",
    )
}

impl Producer {
    /// Java `initTransactions`. [`Self::new`] already runs `InitProducerId`
    /// when [`ProducerConfig::transactional_id`](crate::ProducerConfig::transactional_id) is set. Safe to call again.
    ///
    /// Missing `transactional.id` is Java `IllegalStateException`
    /// (`Cannot use transactional methods without enabling transactions`).
    #[cfg_attr(feature = "tracing", tracing::instrument(skip(self)))]
    pub async fn init_transactions(&self) -> Result<()> {
        if self.inner.shared.cfg.transactional_id.is_none() {
            return Err(reject_java_no_transaction_manager());
        }
        if self.inner.shared.producer_id.load(Ordering::SeqCst) < 0 {
            return Err(Error::protocol("InitProducerId did not run"));
        }
        Ok(())
    }

    /// Start a transaction. Requires [`ProducerConfig::transactional_id`](crate::ProducerConfig::transactional_id).
    ///
    /// Missing `transactional.id` is the same Java message as
    /// [`Self::init_transactions`].
    ///
    /// Fails with the remembered error while the producer is fenced (fatal)
    /// or the previous transaction still needs an abort (Java
    /// `maybeFailWithError`): abort first, then begin again. A fenced
    /// producer never recovers; close it and create a replacement with the
    /// same `transactional.id`.
    ///
    /// Exactly-once scope: one transaction atomically commits its produced
    /// records together with the consumed input offsets sent via
    /// [`Self::send_offsets_to_transaction`]. Both land in a single broker
    /// outcome (commit or abort) and can never be split across outcomes.
    /// External side effects (database writes, RPCs, files) are *not* part
    /// of the transaction: this client cannot roll back anything outside the
    /// broker, so perform side effects only after
    /// [`Self::commit_transaction`] succeeds, and design them to tolerate
    /// duplicates when a commit outcome is ambiguous (timeout) and the
    /// application retries.
    #[cfg_attr(feature = "tracing", tracing::instrument(skip(self)))]
    pub async fn begin_transaction(&self) -> Result<()> {
        if self.inner.shared.cfg.transactional_id.is_none() {
            return Err(reject_java_no_transaction_manager());
        }
        self.inner.shared.fail_on_txn_error()?;
        self.inner.shared.in_txn.store(true, Ordering::SeqCst);
        self.inner.shared.txn_partitions.lock().clear();
        self.inner.shared.txn_added.lock().clear();
        Ok(())
    }

    /// Flush, then commit the current transaction (`EndTxn`
    /// [`TransactionResult::Commit`]).
    ///
    /// Fails without sending `EndTxn` when there is no open transaction, when
    /// the producer is fenced, or when the transaction is abort-required
    /// (Java `maybeFailWithError`): a failed commit never invents a partial
    /// outcome, so produced records and consumed offsets stay in one broker
    /// transaction until [`Self::abort_transaction`] runs.
    ///
    /// A transport timeout here is ambiguous: the broker may still have
    /// committed. The transaction stays open and `EndTxn` is idempotent, so
    /// retrying the commit is safe and can never commit the same records and
    /// offsets twice in different outcomes. See [`Self::begin_transaction`]
    /// for the external-side-effect limits this implies.
    #[cfg_attr(feature = "tracing", tracing::instrument(skip(self)))]
    pub async fn commit_transaction(&self) -> Result<()> {
        if self.inner.shared.cfg.transactional_id.is_none() {
            return Err(reject_java_no_transaction_manager());
        }
        self.inner.shared.fail_on_txn_error()?;
        if !self.inner.shared.in_txn.load(Ordering::SeqCst) {
            return Err(Error::protocol("no transaction in progress"));
        }
        self.flush().await?;
        self.end_txn(TransactionResult::Commit.id()).await
    }

    /// Drain in-flight Produce, then abort (`EndTxn`
    /// [`TransactionResult::Abort`]).
    ///
    /// Abort is the recovery path out of every abort-required error, so it is
    /// allowed while abort-required but still refused once the producer is
    /// fenced (Java `beginAbort`). Aborting with no open transaction is a
    /// programming error and fails without sending `EndTxn`.
    ///
    /// After an abortable transactional failure, classic coordinators
    /// (`EndTxn` below v5) re-init with the last producer id and epoch
    /// (KIP-360); the replacement identity always comes from that broker
    /// response, never from a local bump. `EndTxn` v5 already returns the
    /// bumped identity, so no re-init follows. `INVALID_PRODUCER_ID_MAPPING`
    /// on Produce is fatal (pinned Java `maybeTransitionToErrorState`), not
    /// bump-recoverable.
    ///
    /// A Produce that already completed [`Self::send`] with a broker error
    /// does not fail abort: Java still EndTxn-aborts, then optionally re-inits.
    /// [`Self::commit_transaction`] still fails on that error without
    /// sending `EndTxn`.
    #[cfg_attr(feature = "tracing", tracing::instrument(skip(self)))]
    pub async fn abort_transaction(&self) -> Result<()> {
        if self.inner.shared.cfg.transactional_id.is_none() {
            return Err(reject_java_no_transaction_manager());
        }
        self.inner.shared.fail_on_txn_fatal()?;
        if !self.inner.shared.in_txn.load(Ordering::SeqCst) {
            return Err(Error::protocol("no transaction in progress"));
        }
        self.drain_before_abort().await?;
        self.end_txn(TransactionResult::Abort.id()).await?;
        self.inner.shared.clear_txn_abortable();
        if let Err(e) = self.maybe_bump_epoch_after_abort().await {
            // The transaction aborted, but the producer identity cannot be
            // renewed: without a broker-authorized replacement identity the
            // producer must not transact again (Java effectively fences here:
            // the bump `InitProducerId` fails out of `INITIALIZING`).
            self.inner.shared.set_txn_fatal(clone_err(&e));
            return Err(e);
        }
        Ok(())
    }

    /// Wait for in-flight Produce the same way [`Self::flush`] does. Delivery
    /// errors already completed the caller's `send()` and must not block
    /// EndTxn. Closed / timeout still fail so abort does not race inflight.
    async fn drain_before_abort(&self) -> Result<()> {
        match self.flush().await {
            Ok(()) => Ok(()),
            Err(e) if matches!(e, Error::Closed | Error::Timeout) => Err(e),
            Err(_) => Ok(()),
        }
    }

    async fn maybe_bump_epoch_after_abort(&self) -> Result<()> {
        if !self
            .inner
            .shared
            .epoch_bump_required
            .swap(false, Ordering::SeqCst)
        {
            return Ok(());
        }
        bump_producer_epoch(&self.inner.shared).await
    }

    async fn end_txn(&self, committed: bool) -> Result<()> {
        let Some(tid) = self.inner.shared.cfg.transactional_id.clone() else {
            return Err(reject_java_no_transaction_manager());
        };
        let timeout = self.inner.shared.cfg.request_timeout;
        let pid = self.inner.shared.producer_id.load(Ordering::SeqCst);
        let epoch = self.inner.shared.producer_epoch.load(Ordering::SeqCst);
        let end_txn_version = self.inner.shared.end_txn_version;
        let is_abort = !committed;
        let deadline = Instant::now() + timeout;
        let mut attempt = 0u32;
        let (new_pid, new_epoch) = loop {
            // A transport error here is ambiguous (the broker may have
            // applied `EndTxn` anyway). It sets no sticky state: the
            // transaction stays open and the caller retries the same
            // idempotent `EndTxn`, which can never split one transaction
            // into two outcomes.
            let body = txn_roundtrip(
                &self.inner.shared,
                END_TXN,
                end_txn_version,
                |buf| encode_end_txn_request(buf, end_txn_version, &tid, pid, epoch, committed),
                timeout_remaining(deadline)?,
                |body| {
                    Box::pin(async move {
                        Ok(decode_end_txn_response(&mut { body }, end_txn_version)?.0)
                    })
                },
            )
            .await?;
            let (err, new_pid, new_epoch, ..) =
                decode_end_txn_response(&mut body.clone(), end_txn_version)?;
            if err == 0 {
                break (new_pid, new_epoch);
            }
            // Java `EndTxnHandler`: retry retriable codes (an `EndTxn`
            // commit is idempotent), otherwise fence or require an abort
            // (see the `AddOffsetsToTxn` loop for the exhausted-budget rule).
            let can_handle = self.inner.shared.txn_can_handle_abortable();
            if classify_end_txn_error(err, is_abort, can_handle) == TxnErrorDisposition::Retriable
                && Instant::now() < deadline
            {
                attempt += 1;
                txn_retry_sleep(&self.inner.shared, attempt, deadline).await;
                if Instant::now() < deadline {
                    continue;
                }
            }
            let e = Error::broker(err, "EndTxn");
            self.inner.shared.apply_txn_disposition(
                classify_end_txn_error(err, is_abort, can_handle),
                clone_err(&e),
            );
            return Err(e);
        };
        self.inner
            .shared
            .apply_end_txn_identity(end_txn_version, new_pid, new_epoch);
        self.inner.shared.in_txn.store(false, Ordering::SeqCst);
        self.inner.shared.txn_partitions.lock().clear();
        self.inner.shared.txn_added.lock().clear();
        Ok(())
    }
}

#[cfg(test)]
mod tests;
