//! Limits on what one response may allocate while it is decoded.

use super::record::Record;
use super::DEFAULT_MAX_RECORD_BATCH_DECODE_BYTES;
use crate::error::{Error, Result};

// Record and header Vec capacity is bounded separately from decompressed
// bytes. The floor keeps small explicit wire limits usable for ordinary
// records; the ceiling limits metadata retained by any one decoded batch.
pub(super) const MIN_DECODE_METADATA_BYTES: usize = 64 * 1024;

const MAX_DECODE_METADATA_BYTES: usize = 2 * DEFAULT_MAX_RECORD_BATCH_DECODE_BYTES;

// Bound speculative reservation while keeping ordinary batches in one allocation.
pub(super) const MAX_INITIAL_RECORD_METADATA_BYTES: usize = 128 * 1024;

pub(super) const MAX_INITIAL_RECORD_SLOTS: usize =
    1 << (MAX_INITIAL_RECORD_METADATA_BYTES / size_of::<Record>()).ilog2();

fn over_budget() -> Error {
    Error::protocol("decoded record metadata exceeds maximum allowable size")
}

fn slot_bytes<T>(slots: usize) -> Result<usize> {
    slots
        .checked_mul(size_of::<T>())
        .ok_or_else(|| Error::protocol("decoded metadata size overflow"))
}

/// Per-response accounting for retained decoded container capacity.
#[derive(Clone, Copy)]
pub(crate) struct DecodeMetadataBudget {
    limit: usize,
    used: usize,
}

impl DecodeMetadataBudget {
    /// Use a validated explicit response metadata limit.
    pub(crate) fn with_limit(limit: usize) -> Self {
        Self { limit, used: 0 }
    }

    pub(crate) fn for_wire_limit(max_decode_bytes: usize) -> Self {
        Self {
            limit: max_decode_bytes
                .min(DEFAULT_MAX_RECORD_BATCH_DECODE_BYTES)
                .saturating_mul(2)
                .clamp(MIN_DECODE_METADATA_BYTES, MAX_DECODE_METADATA_BYTES),
            used: 0,
        }
    }

    /// Fail unless `slots` more items fit.
    pub(crate) fn require<T>(&self, slots: usize) -> Result<()> {
        self.with_slots::<T>(slots).map(|_| ())
    }

    /// Bytes used once `slots` more items are charged.
    fn with_slots<T>(&self, slots: usize) -> Result<usize> {
        slot_bytes::<T>(slots)?
            .checked_add(self.used)
            .filter(|used| *used <= self.limit)
            .ok_or_else(over_budget)
    }

    /// Additional slots that fit without releasing currently charged capacity.
    pub(crate) fn remaining_slots<T>(&self) -> usize {
        self.limit
            .saturating_sub(self.used)
            .checked_div(size_of::<T>())
            .unwrap_or(usize::MAX)
    }

    /// Charge a capacity already retained in an existing vector, exactly once.
    pub(crate) fn charge<T>(&mut self, slots: usize) -> Result<()> {
        self.used = self.with_slots::<T>(slots)?;
        Ok(())
    }

    /// Release a capacity charge after the corresponding allocation is freed.
    pub(crate) fn release<T>(&mut self, slots: usize) -> Result<()> {
        self.used = self
            .used
            .checked_sub(slot_bytes::<T>(slots)?)
            .ok_or_else(|| Error::protocol("decoded metadata accounting underflow"))?;
        Ok(())
    }

    /// Make room for one more item in a charged vector, doubling it when full.
    ///
    /// The first growth reserves `first` slots, and no growth exceeds `most`.
    pub(crate) fn reserve_one<T>(
        &mut self,
        items: &mut Vec<T>,
        first: usize,
        most: usize,
    ) -> Result<()> {
        let capacity = items.capacity();
        if items.len() < capacity {
            return Ok(());
        }
        let doubled = capacity.saturating_mul(2).max(first);
        let target = doubled.min(most).min(self.remaining_slots::<T>());
        if target <= capacity {
            return Err(over_budget());
        }
        self.reserve(items, target)
    }

    /// Grow a vector whose previous capacity has already been charged.
    ///
    /// Growth is transactional: allocator over-allocation or allocation failure
    /// leaves both the original vector and its charge intact. The old and new
    /// allocations coexist during the move and both count against the budget.
    /// Allocator bookkeeping and excess capacity returned by the allocator may
    /// temporarily exceed the budget before that excess can be rejected.
    pub(crate) fn reserve<T>(&mut self, slots: &mut Vec<T>, target: usize) -> Result<()> {
        self.reserve_using(slots, target, |replacement, capacity| {
            replacement
                .try_reserve_exact(capacity)
                .map_err(|_| Error::protocol("decoded metadata reserve"))
        })
    }

    #[inline]
    pub(super) fn reserve_using<T>(
        &mut self,
        slots: &mut Vec<T>,
        target: usize,
        allocate: impl FnOnce(&mut Vec<T>, usize) -> Result<()>,
    ) -> Result<()> {
        if target <= slots.capacity() {
            return Ok(());
        }
        let old_capacity = slots.capacity();
        self.require::<T>(target)?;
        let mut replacement = Vec::new();
        allocate(&mut replacement, target)?;
        if replacement.capacity() < target {
            return Err(Error::protocol("decoded metadata reserve"));
        }
        self.charge::<T>(replacement.capacity())?;
        replacement.append(slots);
        *slots = replacement;
        self.release::<T>(old_capacity)
    }
}

#[cfg(test)]
mod tests;
