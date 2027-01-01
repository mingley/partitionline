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

/// Where one record goes.
pub(crate) struct Route {
    pub(crate) partition: i32,
    pub(crate) worker: Arc<WorkerHandle>,
    pub(crate) tracker: Arc<crate::metrics::ProduceTopicTracker>,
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

    /// The worker for `rec`, from the routes that are kept ready.
    ///
    /// With `check_age`, a route whose metadata is older than
    /// `metadata_max_age` does not count. Neither does any route while there is
    /// a metadata error, so that the caller reports it.
    pub(crate) fn fast_route(&self, rec: &ProduceRecord, check_age: bool) -> Option<Route> {
        let shared = &self.inner.shared;
        if check_age && peek_meta_err(shared).is_some() {
            return None;
        }
        let routes = shared.fast.read();
        let route = routes.get(&rec.topic)?;
        let max_age = shared.cfg.metadata_max_age;
        if check_age && route.fetched_at.is_none_or(|at| at.elapsed() >= max_age) {
            return None;
        }
        let partition = match rec.partition {
            Some(partition) => partition,
            None => pick_part(rec, route.np, shared.partitioner.as_ref()),
        };
        let worker = route.handles.get(usize::try_from(partition).ok()?)?;
        worker.admission.is_accepting().then(|| Route {
            partition,
            worker: Arc::clone(worker),
            tracker: Arc::clone(&route.tracker),
        })
    }

    /// The worker for `rec` once its partition and leader are known, and keep
    /// the topic's routes ready for the next record.
    pub(crate) fn slow_route(&self, rec: &ProduceRecord) -> Option<Route> {
        let worker = self.worker_for(rec)?;
        self.remember_fast(rec);
        Some(Route {
            partition: rec.partition?,
            worker: Arc::new(worker),
            tracker: self.inner.shared.topic_tracker(&rec.topic),
        })
    }

    /// Keep a topic's routes ready if every partition has a connected leader.
    pub(crate) fn remember_fast(&self, rec: &ProduceRecord) {
        let shared = &self.inner.shared;
        let (np, fetched_at, leaders) = {
            let cluster = shared.cluster.lock();
            let Some(np) = cluster.partition_count(rec.topic.as_ref()) else {
                return;
            };
            let count = usize::try_from(np).unwrap_or(0);
            let leaders: Vec<i32> = cluster
                .leader_ids(rec.topic.as_ref())
                .iter()
                .copied()
                .take(count)
                .take_while(|node| *node >= 0 && cluster.brokers.contains_key(node))
                .collect();
            if count == 0 || leaders.len() != count {
                return;
            }
            (np, cluster.topic_fetched_at(rec.topic.as_ref()), leaders)
        };
        let mut handles = Vec::with_capacity(leaders.len());
        for (partition, node) in (0..np).zip(leaders) {
            let slot = shared.slot_of(partition);
            try_nudge_slot(&shared.connect_tx, node, slot);
            let Some(handle) = shared.worker_at(node, slot) else {
                return;
            };
            handles.push(Arc::new(handle));
        }
        let route = FastRoute {
            np,
            handles,
            tracker: shared.topic_tracker(&rec.topic),
            fetched_at,
        };
        shared.fast.write().insert(Arc::clone(&rec.topic), route);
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
