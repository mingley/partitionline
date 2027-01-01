//! Deadlines shared by a whole operation.

use crate::error::{Error, Result};
use std::future::{poll_fn, Future};
use std::pin::pin;
use std::task::{Context, Poll};
use std::time::{Duration, Instant};
use tokio::time::Instant as TokioInstant;

/// The instant `timeout` from now.
pub(crate) fn deadline_after(timeout: Duration) -> Result<Instant> {
    Instant::now().checked_add(timeout).ok_or(Error::Timeout)
}

/// Time left before `deadline`, or [`Error::Timeout`] once it has passed.
pub(crate) fn time_left(deadline: Instant) -> Result<Duration> {
    let left = deadline.saturating_duration_since(Instant::now());
    if left.is_zero() {
        Err(Error::Timeout)
    } else {
        Ok(left)
    }
}

/// An absolute deadline for network operations.
///
/// Shared remaining-time contract for request write, header/body read,
/// and partial-frame progress.
#[derive(Clone, Copy, Debug)]
pub struct Deadline {
    instant: TokioInstant,
}

impl Deadline {
    /// Create a deadline expiring after `timeout` from now.
    #[must_use]
    pub fn from_timeout(timeout: Duration) -> Self {
        Self {
            instant: TokioInstant::now() + timeout,
        }
    }

    /// Create a deadline at an explicit [`TokioInstant`].
    #[must_use]
    pub fn at(instant: TokioInstant) -> Self {
        Self { instant }
    }

    /// Create a deadline from a standard [`std::time::Instant`].
    #[must_use]
    pub fn from_std(instant: Instant) -> Self {
        Self {
            instant: TokioInstant::from_std(instant),
        }
    }

    /// The target [`TokioInstant`].
    #[must_use]
    pub fn target(&self) -> TokioInstant {
        self.instant
    }

    /// Check if this deadline has passed.
    #[must_use]
    pub fn is_expired(&self) -> bool {
        TokioInstant::now() >= self.instant
    }

    /// Check if expired, returning [`Error::Timeout`] if so.
    pub fn check_expired(&self) -> Result<()> {
        if self.is_expired() {
            Err(Error::Timeout)
        } else {
            Ok(())
        }
    }

    /// Remaining duration until the deadline, or [`Error::Timeout`] if expired.
    pub fn remaining(&self) -> Result<Duration> {
        self.check_expired()?;
        Ok(self.instant.saturating_duration_since(TokioInstant::now()))
    }

    /// Run `future` bounded by this deadline. Returns [`Error::Timeout`] if
    /// the deadline is reached before `future` resolves.
    pub async fn run<F, T>(&self, future: F) -> Result<T>
    where
        F: Future<Output = Result<T>>,
    {
        self.check_expired()?;
        let outcome = {
            let mut future = pin!(future);
            let mut timer = pin!(tokio::time::sleep_until(self.instant));
            poll_fn(|cx| {
                // Check the clock too: the timer only fires once the runtime
                // has had a turn. Check again after a poll that took long.
                let mut expired =
                    |cx: &mut Context<'_>| self.is_expired() || timer.as_mut().poll(cx).is_ready();
                if expired(cx) {
                    return Poll::Ready(Err(Error::Timeout));
                }
                match future.as_mut().poll(cx) {
                    Poll::Pending if expired(cx) => Poll::Ready(Err(Error::Timeout)),
                    polled => polled,
                }
            })
            .await
        };
        if matches!(outcome, Err(Error::Timeout)) {
            // The dropped future may have owned a socket. Yield until it closes.
            settle_closed_socket().await;
        }
        outcome
    }

    /// Run an I/O future returning `std::io::Result<T>` bounded by this deadline.
    pub async fn run_io<F, T>(&self, future: F) -> Result<T>
    where
        F: Future<Output = std::io::Result<T>>,
    {
        self.run(async { future.await.map_err(Error::from) }).await
    }
}

/// Give spawned tasks and the loopback I/O driver a brief turn so a peer
/// observes a closed socket before the caller continues.
pub(crate) async fn settle_closed_socket() {
    for _ in 0..8 {
        tokio::task::yield_now().await;
    }
    #[cfg(not(windows))]
    tokio::time::sleep(Duration::from_millis(1)).await;
    #[cfg(windows)]
    std::thread::yield_now();
    for _ in 0..8 {
        tokio::task::yield_now().await;
    }
}

#[cfg(test)]
mod tests;
