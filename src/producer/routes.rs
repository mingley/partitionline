//! Cached topic and partition routes.

use super::metadata::peek_meta_err;
use super::record::ProduceRecord;
use super::worker::handle::WorkerHandle;
use super::worker::slots::try_nudge_slot;
use super::Producer;
use crate::partitioner::{to_positive, Partitioner};
use std::collections::VecDeque;
use std::sync::Arc;
use std::time::Instant;

/// Topics kept with a ready partition-to-connection map.
const FAST_ROUTE_TOPICS: usize = 8;

pub(crate) struct FastRoute {
    np: i32,
    handles: Vec<Arc<WorkerHandle>>,
    tracker: Arc<crate::metrics::ProduceTopicTracker>,
    /// Metadata time captured when this route was built.
    fetched_at: Option<Instant>,
}

/// The most recently added topics, oldest first.
#[derive(Default)]
pub(crate) struct FastRoutes(VecDeque<(Arc<str>, FastRoute)>);

impl FastRoutes {
    pub(crate) fn get(&self, topic: &Arc<str>) -> Option<&FastRoute> {
        // Callers usually reuse one topic handle, which needs no comparison.
        let same_handle = self.0.iter().find(|(name, _)| Arc::ptr_eq(name, topic));
        same_handle
            .or_else(|| self.0.iter().find(|(name, _)| name == topic))
            .map(|(_, route)| route)
    }

    pub(crate) fn insert(&mut self, topic: Arc<str>, route: FastRoute) {
        if let Some((_, current)) = self.0.iter_mut().find(|(name, _)| *name == topic) {
            *current = route;
            return;
        }
        if self.0.len() >= FAST_ROUTE_TOPICS {
            drop(self.0.pop_front());
        }
        self.0.push_back((topic, route));
    }

    pub(crate) fn remove(&mut self, topic: &str) {
        self.0.retain(|(name, _)| name.as_ref() != topic);
    }

    pub(crate) fn clear(&mut self) {
        self.0.clear();
    }
}

impl Producer {
    pub(crate) fn apply_cached_partition(&self, rec: &mut ProduceRecord) -> bool {
        if rec.partition.is_some() {
            return true;
        }
        let Some(np) = self
            .inner
            .shared
            .cluster
            .lock()
            .partition_count(rec.topic.as_ref())
        else {
            return false;
        };
        rec.partition = Some(pick_part(rec, np, self.inner.shared.partitioner.as_ref()));
        true
    }

    pub(crate) fn fast_route(
        &self,
        rec: &ProduceRecord,
    ) -> Option<(
        i32,
        Arc<WorkerHandle>,
        Arc<crate::metrics::ProduceTopicTracker>,
    )> {
        let fast = self.inner.shared.fast.read();
        let f = fast.get(&rec.topic)?;
        if f.handles.is_empty() || f.np <= 0 {
            return None;
        }
        let p = match rec.partition {
            Some(p) => p,
            None => pick_part(rec, f.np, self.inner.shared.partitioner.as_ref()),
        };
        if p < 0 || p >= f.np {
            return None;
        }
        let i = usize::try_from(p).ok()?;
        let w = f.handles.get(i)?;
        if !w.admission.is_accepting() {
            return None;
        }
        Some((p, Arc::clone(w), Arc::clone(&f.tracker)))
    }

    /// A cached route whose metadata is still inside `metadata_max_age`.
    ///
    /// A recorded metadata error still goes through the slow path so the
    /// caller sees it before another record is queued.
    pub(crate) fn fresh_fast_route(
        &self,
        rec: &ProduceRecord,
    ) -> Option<(
        i32,
        Arc<WorkerHandle>,
        Arc<crate::metrics::ProduceTopicTracker>,
    )> {
        if peek_meta_err(&self.inner.shared).is_some() {
            return None;
        }
        let max_age = self.inner.shared.cfg.metadata_max_age;
        if max_age.is_zero() {
            return None;
        }
        let fast = self.inner.shared.fast.read();
        let f = fast.get(&rec.topic)?;
        let fresh = f
            .fetched_at
            .is_some_and(|at| Instant::now().saturating_duration_since(at) < max_age);
        if !fresh || f.handles.is_empty() || f.np <= 0 {
            return None;
        }
        let p = match rec.partition {
            Some(p) => p,
            None => pick_part(rec, f.np, self.inner.shared.partitioner.as_ref()),
        };
        if p < 0 || p >= f.np {
            return None;
        }
        let i = usize::try_from(p).ok()?;
        let w = f.handles.get(i)?;
        if !w.admission.is_accepting() {
            return None;
        }
        Some((p, Arc::clone(w), Arc::clone(&f.tracker)))
    }

    pub(crate) fn remember_fast(&self, rec: &ProduceRecord) {
        let (np, fetched_at, leader_nodes, complete) = {
            let cluster = self.inner.shared.cluster.lock();
            let Some(np) = cluster.partition_count(rec.topic.as_ref()) else {
                return;
            };
            if np <= 0 {
                return;
            }
            let Ok(n) = usize::try_from(np) else {
                return;
            };
            let leaders = cluster.leader_ids(rec.topic.as_ref());
            let mut leader_nodes = Vec::with_capacity(n);
            for partition in 0..np {
                let Some(idx) = usize::try_from(partition).ok() else {
                    break;
                };
                let Some(node) = leaders.get(idx).copied().filter(|id| *id >= 0) else {
                    break;
                };
                if !cluster.brokers.contains_key(&node) {
                    break;
                }
                leader_nodes.push(node);
            }
            let complete = leader_nodes.len() == n;
            (
                np,
                cluster.topic_fetched_at(rec.topic.as_ref()),
                leader_nodes,
                complete,
            )
        };
        let n_conn = self.inner.shared.cfg.connections.max(1);
        let mut handles = Vec::with_capacity(leader_nodes.len());
        {
            let nodes = self.inner.shared.nodes.lock();
            for (partition, node) in leader_nodes.into_iter().enumerate() {
                let slot = partition % n_conn;
                try_nudge_slot(&self.inner.shared.connect_tx, node, slot);
                let Some(handle) = nodes
                    .get(&node)
                    .and_then(|slots| slots.get(slot))
                    .cloned()
                    .flatten()
                else {
                    return;
                };
                handles.push(Arc::new(handle));
            }
        }
        if !complete {
            return;
        }
        let tracker = self.inner.shared.topic_tracker(&rec.topic);
        let route = FastRoute {
            np,
            handles,
            tracker,
            fetched_at,
        };
        self.inner
            .shared
            .fast
            .write()
            .insert(Arc::clone(&rec.topic), route);
    }
}

pub(crate) fn pick_part(rec: &ProduceRecord, np: i32, partitioner: &dyn Partitioner) -> i32 {
    if let Some(p) = rec.partition {
        return p;
    }
    if np <= 0 {
        return 0;
    }
    let p = partitioner.partition(rec.topic.as_ref(), rec.key.as_deref(), np);
    if (0..np).contains(&p) {
        p
    } else {
        to_positive(p) % np
    }
}
