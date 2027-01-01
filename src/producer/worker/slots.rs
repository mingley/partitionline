//! Starting and replacing broker workers.

use super::super::complete::clone_err;
use super::super::connection::{open_produce_socket, retire_produce_conn};
use super::super::metadata::publish_meta_err;
use super::super::record::ProduceRecord;
use super::super::retry::{
    leader_scan_chunk, remember_known_leader_slots, remember_reconnect_slots,
};
use super::super::sequences::SettledSequences;
use super::super::shared::Shared;
use super::super::worker::{ProduceGroupScratch, Worker, WorkerLease};
use super::super::Producer;
use super::acks::AckIndex;
use super::handle::{Ctrl, WorkerAdmission, WorkerHandle};
use crate::error::{Error, Result};
use crate::producer::worker::backlog::PendingQueue;
use crate::producer::worker::grouping::Grouper;
use crate::protocol::records::CompressScratch;
use bytes::BytesMut;
use std::collections::{HashMap, HashSet, VecDeque};
use std::sync::atomic::Ordering;
use std::sync::Arc;
use tokio::sync::mpsc;

impl Producer {
    pub(crate) fn worker_for(&self, rec: &ProduceRecord) -> Option<WorkerHandle> {
        let p = rec.partition?;
        let cluster = self.inner.shared.cluster.lock();
        let node = cluster.leader_id(rec.topic.as_ref(), p).ok()?;
        drop(cluster);
        let n_conn = self.inner.shared.cfg.connections.max(1);
        let slot = usize::try_from(p).unwrap_or(0) % n_conn;
        try_nudge_slot(&self.inner.shared.connect_tx, node, slot);
        let nodes = self.inner.shared.nodes.lock();
        let slots = nodes.get(&node)?;
        slots.get(slot).cloned().flatten()
    }

    pub(crate) fn nudge_topic(&self, rec: &ProduceRecord) {
        drop(self.inner.shared.meta_tx.try_send(rec.topic.clone()));
        if let Some(p) = rec.partition {
            if let Ok(node) = self
                .inner
                .shared
                .cluster
                .lock()
                .leader_id(rec.topic.as_ref(), p)
            {
                let n_conn = self.inner.shared.cfg.connections.max(1);
                let slot = usize::try_from(p).unwrap_or(0) % n_conn;
                try_nudge_slot(&self.inner.shared.connect_tx, node, slot);
            }
        }
    }

    /// Redial idle leader sockets while a metadata refresh is still running.
    pub(crate) async fn reconnect_cached_leaders<'a>(
        &self,
        recs: impl Iterator<Item = &'a ProduceRecord>,
    ) {
        if self.inner.shared.sticky.is_some() {
            return;
        }
        let shared = &self.inner.shared;
        let n_conn = shared.cfg.connections.max(1);
        let mut slots = HashSet::new();
        let mut chunk = Vec::new();
        for rec in recs {
            chunk.push(rec);
            if chunk.len() == leader_scan_chunk() {
                remember_reconnect_slots(shared, &chunk, n_conn, &mut slots);
                chunk.clear();
                tokio::task::yield_now().await;
            }
        }
        if !chunk.is_empty() {
            remember_reconnect_slots(shared, &chunk, n_conn, &mut slots);
        }
        let nodes = shared.nodes.lock();
        for (node, slot) in slots {
            let Some(handle) = nodes
                .get(&node)
                .and_then(|slots| slots.get(slot))
                .and_then(|handle| handle.as_ref())
            else {
                continue;
            };
            handle.ctrl.try_send(Ctrl::Reconnect).unwrap_or(());
        }
    }

    /// Nudge a connection for every record whose leader is already known.
    pub(crate) async fn nudge_known_leaders<'a>(
        &self,
        recs: impl Iterator<Item = &'a ProduceRecord>,
    ) {
        if self.inner.shared.sticky.is_some() {
            return;
        }
        let shared = &self.inner.shared;
        let n_conn = shared.cfg.connections.max(1);
        let max_age = shared.cfg.metadata_max_age;
        let mut slots = HashSet::new();
        let mut chunk = Vec::new();
        for rec in recs {
            chunk.push(rec);
            if chunk.len() == leader_scan_chunk() {
                remember_known_leader_slots(shared, &chunk, n_conn, max_age, &mut slots);
                chunk.clear();
                tokio::task::yield_now().await;
            }
        }
        if !chunk.is_empty() {
            remember_known_leader_slots(shared, &chunk, n_conn, max_age, &mut slots);
        }
        for (node, slot) in slots {
            try_nudge_slot(&shared.connect_tx, node, slot);
        }
    }
}

pub(crate) fn try_nudge_slot(tx: &mpsc::Sender<(i32, usize)>, node: i32, slot: usize) {
    tx.try_send((node, slot)).unwrap_or(());
}

pub(crate) fn retire_worker_nudge(
    shared: &Shared,
    node: i32,
    id: &Arc<()>,
) -> Option<WorkerHandle> {
    let (slot, retired) = {
        let mut nodes = shared.nodes.lock();
        let slots = nodes.get_mut(&node)?;
        let slot = slots.iter().position(|entry| {
            entry
                .as_ref()
                .is_some_and(|worker| Arc::ptr_eq(&worker.id, id))
        })?;
        let retired = slots.get_mut(slot)?.take();
        if let Some(worker) = &retired {
            worker.admission.close();
        }
        (slot, retired)
    };
    try_nudge_slot(&shared.connect_tx, node, slot);
    retired
}

pub(crate) fn retire_closed_worker(shared: &Shared, node: i32, slot: usize, id: &Arc<()>) {
    let removed = {
        let mut nodes = shared.nodes.lock();
        let current = nodes.get_mut(&node).and_then(|slots| slots.get_mut(slot));
        match current {
            Some(current)
                if current
                    .as_ref()
                    .is_some_and(|worker| Arc::ptr_eq(&worker.id, id)) =>
            {
                let retired = current.take();
                if let Some(worker) = &retired {
                    worker.admission.close();
                }
                retired
            }
            _ => None,
        }
    };
    drop(removed);
    try_nudge_slot(&shared.connect_tx, node, slot);
    shared.cache_nudge.notify_waiters();
}

pub(crate) fn retire_observed_worker(shared: &Shared, id: &Arc<()>) {
    let found = {
        let nodes = shared.nodes.lock();
        nodes.iter().find_map(|(&node, slots)| {
            slots
                .iter()
                .position(|entry| {
                    entry
                        .as_ref()
                        .is_some_and(|worker| Arc::ptr_eq(&worker.id, id))
                })
                .map(|slot| (node, slot))
        })
    };
    if let Some((node, slot)) = found {
        retire_closed_worker(shared, node, slot, id);
    }
}

pub(crate) async fn connect_loop(
    weak: std::sync::Weak<Shared>,
    mut rx: mpsc::Receiver<(i32, usize)>,
    cap: usize,
) {
    let mut inflight = tokio::task::JoinSet::<(i32, usize, Result<WorkerHandle>)>::new();
    let mut rx_open = true;
    loop {
        if !rx_open && inflight.is_empty() {
            break;
        }
        let Some(shared) = weak.upgrade() else {
            Producer::finish_aborted_handshakes(inflight).await;
            break;
        };
        if shared.closed.load(Ordering::SeqCst) {
            drop(shared);
            Producer::finish_aborted_handshakes(inflight).await;
            break;
        }
        let closed = {
            let wake = shared.cache_nudge.notified();
            tokio::pin!(wake);
            let stop = shared.closed.load(Ordering::SeqCst);
            if !stop {
                tokio::select! {
                    biased;
                    joined = inflight.join_next(), if !inflight.is_empty() => {
                        let Some(joined) = joined else {
                            continue;
                        };
                        let Ok((node, slot, result)) = joined else {
                            continue;
                        };
                        finish_slot_connect(&shared, &weak, node, slot, result);
                    }
                    _ = &mut wake => {}
                    incoming = rx.recv(), if rx_open && inflight.len() < 8 => {
                        let Some((node, slot)) = incoming else {
                            rx_open = false;
                            continue;
                        };
                        if !shared.closed.load(Ordering::SeqCst) {
                            if let Some(addr) = prepare_slot_dial(&shared, node, slot) {
                                let shared = Arc::clone(&shared);
                                let _ = inflight.spawn(async move {
                                    let result = spawn_slot_worker(&shared, node, &addr, cap).await;
                                    (node, slot, result)
                                });
                            }
                        }
                    }
                }
            }
            stop || shared.closed.load(Ordering::SeqCst)
        };
        drop(shared);
        if closed {
            Producer::finish_aborted_handshakes(inflight).await;
            break;
        }
    }
}

fn prepare_slot_dial(shared: &Shared, node: i32, slot: usize) -> Option<String> {
    let n_conn = shared.cfg.connections.max(1);
    if slot >= n_conn {
        return None;
    }
    if shared
        .nodes
        .lock()
        .get(&node)
        .and_then(|slots| slots.get(slot))
        .is_some_and(|slot| slot.is_some())
    {
        shared.cache_nudge.notify_waiters();
        return None;
    }
    let addr = shared.cluster.lock().brokers.get(&node).cloned()?;
    {
        let mut busy = shared.reconnect_busy.lock();
        if !busy.insert((node, slot)) {
            return None;
        }
    }
    {
        let mut nodes = shared.nodes.lock();
        let _ = nodes.entry(node).or_insert_with(|| vec![None; n_conn]);
    }
    Some(addr)
}

fn finish_slot_connect(
    shared: &Shared,
    weak: &std::sync::Weak<Shared>,
    node: i32,
    slot: usize,
    result: Result<WorkerHandle>,
) {
    match result {
        Ok(handle) => {
            let _ = shared.reconnect_busy.lock().remove(&(node, slot));
            let _ = shared.reconnect_fails.lock().remove(&node);
            if let Some(slots) = shared.nodes.lock().get_mut(&node) {
                if let Some(s) = slots.get_mut(slot) {
                    *s = Some(handle);
                }
            }
            publish_meta_err(shared, None);
            shared.cache_nudge.notify_waiters();
        }
        Err(e) => {
            // KL09-25: the entry stays (other slots may be live); only
            // this slot remains vacant until the backoff re-nudge.
            let fails =
                crate::config::bump_reconnect_fails(&mut shared.reconnect_fails.lock(), node);
            if e.is_retriable() {
                let delay = crate::config::reconnect_backoff_delay(
                    shared.cfg.reconnect_backoff,
                    shared.cfg.reconnect_backoff_max,
                    fails,
                );
                let weak = weak.clone();
                let task = Arc::new(tokio::spawn(async move {
                    if !delay.is_zero() {
                        tokio::time::sleep(delay).await;
                    }
                    if let Some(shared) = weak.upgrade() {
                        if shared.closed.load(Ordering::SeqCst) {
                            return;
                        }
                        let _ = shared.reconnect_busy.lock().remove(&(node, slot));
                        try_nudge_slot(&shared.connect_tx, node, slot);
                    }
                }));
                let mut tasks = shared.reconnect_tasks.lock();
                tasks.retain(|task| !task.is_finished());
                tasks.push(task);
            } else {
                let _ = shared.reconnect_busy.lock().remove(&(node, slot));
                publish_meta_err(shared, Some(clone_err(&e)));
                shared.cache_nudge.notify_waiters();
            }
        }
    }
}

pub(crate) async fn spawn_slot_worker(
    shared: &Arc<Shared>,
    node: i32,
    addr: &str,
    cap: usize,
) -> Result<WorkerHandle> {
    if shared.closed.load(Ordering::SeqCst) {
        return Err(Error::Closed);
    }
    let mut conn = open_produce_socket(shared, addr).await?;
    if conn.produce_version() < 0 {
        retire_produce_conn(&mut conn).await;
        return Err(Error::Unsupported(format!(
            "broker at {addr} does not support usable Produce v3-13"
        )));
    }
    if shared.closed.load(Ordering::SeqCst) {
        retire_produce_conn(&mut conn).await;
        return Err(Error::Closed);
    }
    let (data_tx, data_rx) = crate::producer::worker::queue::channel(cap);
    let (ctrl_tx, ctrl_rx) = mpsc::channel(16);
    // KL09-33: compress scratch caps track the effective batch byte cap so
    // retained buffers stay proportional to the batches being encoded.
    let batch_cap = shared.cfg.produce_batch_bytes();
    let batch_cap = if batch_cap == 0 {
        1024 * 1024
    } else {
        batch_cap
    };
    let id = Arc::new(());
    let admission = Arc::new(WorkerAdmission::for_producer(Arc::clone(&shared.closed)));
    let worker = Worker {
        id: Arc::clone(&id),
        admission: Arc::clone(&admission),
        node_id: node,
        throttle: shared.broker_throttle(node),
        conn,
        data: data_rx,
        ctrl: ctrl_rx,
        shared: shared.clone(),
        write_buf: BytesMut::with_capacity(2 * 1024 * 1024),
        pending: PendingQueue::default(),
        sent: SettledSequences::default(),
        pending_estimate: 0,
        earliest_deadline: None,
        in_flight: VecDeque::new(),
        fail: None,
        compress_scratch: CompressScratch::with_caps(batch_cap, batch_cap),
        grouper: Grouper::default(),
        group_scratch: ProduceGroupScratch::default(),
        ack_index: AckIndex::default(),
        ack_slots: Vec::new(),
        spare_acks: Vec::new(),
        ack_requested: HashMap::new(),
        ack_seen: HashMap::new(),
        ack_tracker: None,
        _live: WorkerLease::register(shared),
    };
    let handle = tokio::spawn(worker.run());
    Ok(WorkerHandle::new(
        id,
        admission,
        data_tx,
        ctrl_tx,
        Arc::new(handle),
    ))
}
