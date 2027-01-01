//! Records of a request, grouped by partition.

use super::super::pending::Pending;
use std::sync::Arc;

/// Partition groups for one Produce request.
///
/// One partition stays inline. Several partitions own a vector.
pub(crate) enum ProduceGroups {
    Empty,
    One((Arc<str>, i32, Vec<Pending>)),
    Many(Vec<(Arc<str>, i32, Vec<Pending>)>),
}

/// A produce group list opened for acknowledgement or failure.
///
/// One partition does not allocate the shell.
pub(crate) struct OpenedProduceGroups {
    pub(crate) one: Option<(Arc<str>, i32, Vec<Pending>)>,
    pub(crate) shell: Vec<(Arc<str>, i32, Vec<Pending>)>,
}

impl ProduceGroups {
    pub(crate) fn as_slice(&self) -> &[(Arc<str>, i32, Vec<Pending>)] {
        match self {
            Self::Empty => &[],
            Self::One(group) => std::slice::from_ref(group),
            Self::Many(groups) => groups,
        }
    }

    pub(crate) fn as_mut_slice(&mut self) -> &mut [(Arc<str>, i32, Vec<Pending>)] {
        match self {
            Self::Empty => &mut [],
            Self::One(group) => std::slice::from_mut(group),
            Self::Many(groups) => groups,
        }
    }

    /// One group stays beside an empty shell. Several groups keep their vector.
    pub(crate) fn into_one_many(self) -> OpenedProduceGroups {
        match self {
            Self::Empty => OpenedProduceGroups {
                one: None,
                shell: Vec::new(),
            },
            Self::One(group) => OpenedProduceGroups {
                one: Some(group),
                shell: Vec::new(),
            },
            Self::Many(groups) => OpenedProduceGroups {
                one: None,
                shell: groups,
            },
        }
    }
}

impl std::ops::Deref for ProduceGroups {
    type Target = [(Arc<str>, i32, Vec<Pending>)];

    fn deref(&self) -> &Self::Target {
        self.as_slice()
    }
}

impl std::ops::DerefMut for ProduceGroups {
    fn deref_mut(&mut self) -> &mut Self::Target {
        self.as_mut_slice()
    }
}

impl IntoIterator for ProduceGroups {
    type Item = (Arc<str>, i32, Vec<Pending>);
    type IntoIter = ProduceGroupsIntoIter;

    fn into_iter(self) -> Self::IntoIter {
        match self {
            Self::Empty => ProduceGroupsIntoIter {
                one: None,
                many: Vec::new().into_iter(),
            },
            Self::One(group) => ProduceGroupsIntoIter {
                one: Some(group),
                many: Vec::new().into_iter(),
            },
            Self::Many(groups) => ProduceGroupsIntoIter {
                one: None,
                many: groups.into_iter(),
            },
        }
    }
}

pub(crate) struct ProduceGroupsIntoIter {
    one: Option<(Arc<str>, i32, Vec<Pending>)>,
    many: std::vec::IntoIter<(Arc<str>, i32, Vec<Pending>)>,
}

impl Iterator for ProduceGroupsIntoIter {
    type Item = (Arc<str>, i32, Vec<Pending>);

    fn next(&mut self) -> Option<Self::Item> {
        if let Some(group) = self.one.take() {
            return Some(group);
        }
        self.many.next()
    }
}
