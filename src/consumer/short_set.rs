//! A set that stays on the stack while it is small.

use std::collections::HashSet;

/// A few values stay on the stack. The seventeenth value allocates a set.
pub(super) struct ShortSet<T> {
    stack: [Option<T>; 16],
    filled: usize,
    heap: HashSet<T>,
}

impl<T: Copy + Eq + std::hash::Hash> ShortSet<T> {
    pub(super) fn new() -> Self {
        Self {
            stack: [None; 16],
            filled: 0,
            heap: HashSet::new(),
        }
    }

    pub(super) fn contains(&self, value: &T) -> bool {
        if self.heap.is_empty() {
            self.stack
                .iter()
                .take(self.filled)
                .any(|slot| slot.as_ref() == Some(value))
        } else {
            self.heap.contains(value)
        }
    }

    pub(super) fn insert(&mut self, value: T) -> bool {
        if self.contains(&value) {
            return false;
        }
        if self.heap.capacity() == 0 && self.filled < self.stack.len() {
            if let Some(slot) = self.stack.get_mut(self.filled) {
                *slot = Some(value);
            }
            self.filled = self.filled.saturating_add(1);
            return true;
        }
        if self.heap.is_empty() {
            for seen in self.stack.iter().take(self.filled).copied().flatten() {
                let _ = self.heap.insert(seen);
            }
        }
        self.heap.insert(value)
    }

    pub(super) fn remove(&mut self, value: &T) -> bool {
        if !self.heap.is_empty() {
            return self.heap.remove(value);
        }
        let Some(index) = self
            .stack
            .iter()
            .take(self.filled)
            .position(|slot| slot.as_ref() == Some(value))
        else {
            return false;
        };
        self.filled = self.filled.saturating_sub(1);
        if index != self.filled {
            let tail = self.stack.get(self.filled).copied().flatten();
            if let Some(slot) = self.stack.get_mut(index) {
                *slot = tail;
            }
        }
        true
    }
}

#[cfg(test)]
mod tests;
