//! A list that stores a single item without allocating.

use super::budget::DecodeMetadataBudget;
use super::encoded_batch::EncodedBatch;
use crate::error::Result;

/// A short list that keeps its first item inline.
#[derive(Debug, PartialEq, Eq)]
pub(crate) enum SlotList<T> {
    /// The list has no items.
    Empty,
    /// The list has one item.
    One(T),
    /// The list has more than one item.
    Many(Vec<T>),
}

impl<T> SlotList<T> {
    /// A list with a bounded initial hint for `count` items.
    ///
    /// Zero and one stay inline. Longer lists initially reserve at most 256 slots.
    pub(crate) fn with_capacity(count: usize) -> Self {
        if count <= 1 {
            Self::Empty
        } else {
            Self::Many(Vec::with_capacity(count.min(256)))
        }
    }

    /// Reserve a bounded initial hint against a shared metadata budget.
    pub(crate) fn try_with_budget(count: usize, budget: &mut DecodeMetadataBudget) -> Result<Self> {
        let target = count.min(256).min(budget.remaining_slots::<T>());
        if target <= 1 {
            return Ok(Self::Empty);
        }
        let mut items = Vec::new();
        budget.reserve(&mut items, target)?;
        Ok(Self::Many(items))
    }

    /// Append while charging actual vector growth to a shared budget.
    pub(crate) fn try_push_with_budget(
        &mut self,
        item: T,
        budget: &mut DecodeMetadataBudget,
    ) -> Result<()> {
        match self {
            Self::Empty => {}
            // `push` moves both items into a vector of two.
            Self::One(_) => budget.charge::<T>(2)?,
            Self::Many(items) => budget.reserve_one(items, 4, usize::MAX)?,
        }
        self.push(item);
        Ok(())
    }

    /// Append one item. The second item moves the list into a vector.
    pub(crate) fn push(&mut self, item: T) {
        match std::mem::replace(self, Self::Empty) {
            Self::Empty => *self = Self::One(item),
            Self::One(first) => *self = Self::Many(vec![first, item]),
            Self::Many(mut items) => {
                items.push(item);
                *self = Self::Many(items);
            }
        }
    }
}

impl<T> SlotList<T> {
    /// The single item, or else the vector, which can then be reused.
    pub(crate) fn into_parts(self) -> (Option<T>, Vec<T>) {
        match self {
            Self::Empty => (None, Vec::new()),
            Self::One(item) => (Some(item), Vec::new()),
            Self::Many(items) => (None, items),
        }
    }
}

impl<T> std::ops::Deref for SlotList<T> {
    type Target = [T];

    fn deref(&self) -> &Self::Target {
        match self {
            Self::Empty => &[],
            Self::One(item) => std::slice::from_ref(item),
            Self::Many(items) => items,
        }
    }
}

impl<T> std::ops::DerefMut for SlotList<T> {
    fn deref_mut(&mut self) -> &mut Self::Target {
        match self {
            Self::Empty => &mut [],
            Self::One(item) => std::slice::from_mut(item),
            Self::Many(items) => items,
        }
    }
}

impl<'a, T> IntoIterator for &'a SlotList<T> {
    type Item = &'a T;
    type IntoIter = std::slice::Iter<'a, T>;

    fn into_iter(self) -> Self::IntoIter {
        self.iter()
    }
}

impl<T> IntoIterator for SlotList<T> {
    type Item = T;
    type IntoIter = SlotListIntoIter<T>;

    fn into_iter(self) -> Self::IntoIter {
        let (one, many) = self.into_parts();
        one.into_iter().chain(many)
    }
}

impl<T> FromIterator<T> for SlotList<T> {
    fn from_iter<I: IntoIterator<Item = T>>(iter: I) -> Self {
        let mut list = Self::Empty;
        for item in iter {
            list.push(item);
        }
        list
    }
}

/// Owned walk of a [`SlotList`].
pub(crate) type SlotListIntoIter<T> =
    std::iter::Chain<std::option::IntoIter<T>, std::vec::IntoIter<T>>;

/// Framed batches from one partition.
pub(crate) type BatchList = SlotList<EncodedBatch>;

#[cfg(test)]
mod tests;
