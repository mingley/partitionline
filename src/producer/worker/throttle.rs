//! Broker throttle times.

use std::sync::atomic::{AtomicBool, Ordering};
use std::time::{Duration, Instant};

/// One broker's client quota, shared by all its connection slots. The atomic
/// fast path avoids a clock read and mutex when the broker has never throttled
/// or its interval has expired. Keep an outstanding interval across reconnects.
#[derive(Default)]
pub(crate) struct BrokerThrottle {
    pub(crate) active: AtomicBool,
    pub(crate) until: parking_lot::Mutex<Option<Instant>>,
}

impl BrokerThrottle {
    pub(crate) fn remaining(&self) -> Option<Duration> {
        if !self.active.load(Ordering::Acquire) {
            return None;
        }
        let mut until = self.until.lock();
        let rest = until.map(|end| end.saturating_duration_since(Instant::now()));
        if rest.is_some_and(|rest| !rest.is_zero()) {
            rest
        } else {
            *until = None;
            self.active.store(false, Ordering::Release);
            None
        }
    }

    pub(crate) fn observe(&self, millis: i32) {
        // Zero and negative values never cancel another connection's quota.
        let Ok(millis) = u64::try_from(millis) else {
            return;
        };
        if millis == 0 {
            return;
        }
        let Some(end) = Instant::now().checked_add(Duration::from_millis(millis)) else {
            return;
        };
        let mut until = self.until.lock();
        *until = Some(until.map_or(end, |old| old.max(end)));
        self.active.store(true, Ordering::Release);
    }
}

#[cfg(test)]
mod tests;
