//! Finding the group or transaction coordinator.

pub(super) mod requests;

use super::config::ProducerConfig;
use super::connection::{open_conn, retire_owned_conn, retire_ready_handshakes, ProducerHandshake};
use super::metadata::reopen_meta_if_idle;
use super::shared::Shared;
use super::Producer;
use crate::error;
use crate::error::{Error, Result};
use crate::net::BrokerConn;
use crate::protocol::api::{ApiVersion, ApiVersionsResponse};
use crate::protocol::api_keys::{pick_version, FIND_COORDINATOR, INIT_PRODUCER_ID};
use crate::protocol::group::{
    decode_find_coordinator_response, encode_find_coordinator_request_typed, COORDINATOR_GROUP,
};
use requests::timeout_remaining;
use std::time::{Duration, Instant};

// Keep the exact coordinator negotiation beside its connection, so a moved
// coordinator cannot inherit an InitProducerId version from the old socket.
pub(crate) struct CoordinatorConnection {
    pub(crate) conn: BrokerConn,
    pub(crate) init_producer_id_version: Option<i16>,
    /// The API versions this coordinator answered with.
    pub(crate) keys: Vec<ApiVersion>,
}

/// One search for the coordinator of a group or transactional id.
#[derive(Clone, Copy)]
pub(crate) struct CoordinatorLookup<'a> {
    pub(crate) cfg: &'a ProducerConfig,
    /// The group id or transactional id.
    pub(crate) key: &'a str,
    /// [`COORDINATOR_GROUP`] or [`COORDINATOR_TRANSACTION`](crate::protocol::group::COORDINATOR_TRANSACTION).
    pub(crate) key_type: i8,
    pub(crate) deadline: Instant,
}

/// Why one broker did not name a usable coordinator.
pub(crate) enum LookupFailure {
    /// Another broker may still answer.
    TryNext(Error),
    /// No other broker can do better.
    Stop(Error),
}

impl LookupFailure {
    pub(crate) fn into_error(self) -> Error {
        match self {
            Self::TryNext(error) | Self::Stop(error) => error,
        }
    }
}

type ReadyHandshakes = Vec<Option<Result<ProducerHandshake>>>;

impl CoordinatorLookup<'_> {
    /// Find the coordinator and connect to it, retrying until the deadline
    /// while brokers say that it is moving or loading.
    pub(crate) async fn discover(&self) -> Result<CoordinatorConnection> {
        let discovered = self.discover_with_retries().await;
        crate::net::settle_closed_socket().await;
        discovered
    }

    async fn discover_with_retries(&self) -> Result<CoordinatorConnection> {
        let mut attempt = 0u32;
        loop {
            let _remaining = timeout_remaining(self.deadline)?;
            let result = self.discover_once().await;
            let retriable = matches!(&result, Err(error)
                if error.broker_code().is_some_and(error::coordinator_retriable));
            if !retriable {
                return result;
            }
            crate::config::sleep_retry_backoff(
                self.cfg.retry_backoff.max(Duration::from_millis(1)),
                self.cfg.retry_backoff_max.max(Duration::from_millis(1)),
                attempt,
                self.deadline,
            )
            .await;
            attempt = attempt.saturating_add(1);
        }
    }

    async fn discover_once(&self) -> Result<CoordinatorConnection> {
        let [addr] = self.cfg.bootstrap.as_slice() else {
            return self.discover_raced().await;
        };
        let handshake = open_conn(addr, self.cfg, false, self.deadline).await?;
        self.ask(handshake, &mut [])
            .await
            .map_err(LookupFailure::into_error)
    }

    /// Connect to every bootstrap server at once and ask them in order.
    pub(crate) async fn discover_raced(&self) -> Result<CoordinatorConnection> {
        let mut inflight = tokio::task::JoinSet::new();
        for (index, addr) in self.cfg.bootstrap.iter().enumerate() {
            let (cfg, addr, deadline) = (self.cfg.clone(), addr.clone(), self.deadline);
            let _ = inflight
                .spawn(async move { (index, open_conn(&addr, &cfg, false, deadline).await) });
        }
        let mut ready = ReadyHandshakes::new();
        ready.resize_with(inflight.len(), || None);
        let found = self.ask_as_they_connect(&mut inflight, &mut ready).await;
        retire_ready_handshakes(&mut ready).await;
        Producer::finish_aborted_coord_handshakes(inflight).await;
        found
    }

    async fn ask_as_they_connect(
        &self,
        inflight: &mut tokio::task::JoinSet<(usize, Result<ProducerHandshake>)>,
        ready: &mut ReadyHandshakes,
    ) -> Result<CoordinatorConnection> {
        let mut last = Error::protocol("find coordinator failed");
        while !inflight.is_empty() {
            let remaining = timeout_remaining(self.deadline)?;
            let joined = tokio::time::timeout(remaining, inflight.join_next())
                .await
                .map_err(|_| Error::Timeout)?;
            let Some(Ok((index, result))) = joined else {
                break;
            };
            if let Some(slot) = ready.get_mut(index) {
                *slot = Some(result);
            }
            self.gather_ready(inflight, ready).await;
            for index in 0..ready.len() {
                let Some(result) = ready.get_mut(index).and_then(Option::take) else {
                    continue;
                };
                let handshake = match result {
                    Ok(handshake) => handshake,
                    Err(error) => {
                        last = error;
                        continue;
                    }
                };
                match self.ask(handshake, ready).await {
                    Ok(found) => return Ok(found),
                    Err(LookupFailure::Stop(error)) => return Err(error),
                    Err(LookupFailure::TryNext(error)) => last = error,
                }
            }
        }
        let _remaining = timeout_remaining(self.deadline)?;
        Err(last)
    }

    /// Collect the handshakes that finish within a few milliseconds.
    ///
    /// An earlier bootstrap server's final answer is then seen before a later
    /// one is asked. A handshake that is still running holds nobody up.
    async fn gather_ready(
        &self,
        inflight: &mut tokio::task::JoinSet<(usize, Result<ProducerHandshake>)>,
        ready: &mut ReadyHandshakes,
    ) {
        let rest = self.deadline.saturating_duration_since(Instant::now());
        let gather_done = tokio::time::sleep(rest.min(Duration::from_millis(5)));
        tokio::pin!(gather_done);
        loop {
            tokio::select! {
                biased;
                joined = inflight.join_next(), if !inflight.is_empty() => {
                    if let Some(Ok((index, result))) = joined {
                        if let Some(slot) = ready.get_mut(index) {
                            *slot = Some(result);
                        }
                    }
                }
                () = &mut gather_done => break,
            }
        }
    }

    /// Ask one connected broker for the coordinator and connect to that.
    ///
    /// `ready` holds other open connections. One that already leads to the
    /// coordinator is used instead of a new one.
    pub(crate) async fn ask(
        &self,
        (mut hop, versions): ProducerHandshake,
        ready: &mut [Option<Result<ProducerHandshake>>],
    ) -> std::result::Result<CoordinatorConnection, LookupFailure> {
        let addr = match self.locate(&mut hop, &versions).await {
            Ok(addr) if addr == hop.addr() => return Ok(coordinator_connection(hop, &versions)),
            Ok(addr) => addr,
            Err(failure) => {
                retire_owned_conn(hop).await;
                return Err(failure);
            }
        };
        let opened = match take_ready_handshake(ready, &addr) {
            Some(handshake) => Ok(handshake),
            None => open_conn(&addr, self.cfg, false, self.deadline).await,
        };
        retire_owned_conn(hop).await;
        let (conn, versions) = opened.map_err(LookupFailure::Stop)?;
        Ok(coordinator_connection(conn, &versions))
    }

    /// The coordinator's address, as the broker at `hop` knows it.
    async fn locate(
        &self,
        hop: &mut BrokerConn,
        versions: &ApiVersionsResponse,
    ) -> std::result::Result<String, LookupFailure> {
        let version = find_version_for_peer(versions).map_err(LookupFailure::Stop)?;
        find_coordinator(hop, version, self.key, self.key_type, self.deadline).await
    }

    /// Find the coordinator again after losing the one at `previous`.
    ///
    /// Most often it has not moved. With one bootstrap server to ask, the old
    /// address is dialed while that server answers.
    pub(crate) async fn rediscover(&self, previous: &str) -> Result<CoordinatorConnection> {
        let [bootstrap] = self.cfg.bootstrap.as_slice() else {
            return self.discover_raced().await;
        };
        let found = self.rediscover_from(bootstrap, previous).await;
        // A failed lookup has to finish the dial it started.
        crate::net::settle_closed_socket().await;
        found
    }

    async fn rediscover_from(
        &self,
        bootstrap: &str,
        previous: &str,
    ) -> Result<CoordinatorConnection> {
        let speculative = open_conn(previous, self.cfg, false, self.deadline);
        let located = async {
            let (mut hop, versions) = open_conn(bootstrap, self.cfg, false, self.deadline).await?;
            let located = self.locate(&mut hop, &versions).await;
            retire_owned_conn(hop).await;
            located.map_err(LookupFailure::into_error)
        };
        tokio::pin!(speculative);
        tokio::pin!(located);
        let (addr, opened) = tokio::select! {
            biased;
            addr = &mut located => (addr?, None),
            opened = &mut speculative => (located.await?, Some(opened)),
        };
        let (conn, versions) = if addr == previous {
            match opened {
                Some(opened) => opened?,
                None => speculative.await?,
            }
        } else {
            let moved = open_conn(&addr, self.cfg, false, self.deadline).await;
            if let Some(Ok((conn, _))) = opened {
                retire_owned_conn(conn).await;
            }
            moved?
        };
        Ok(coordinator_connection(conn, &versions))
    }
}

/// Ask the broker at `conn` for a coordinator's address.
pub(crate) async fn find_coordinator(
    conn: &mut BrokerConn,
    version: i16,
    key: &str,
    key_type: i8,
    deadline: Instant,
) -> std::result::Result<String, LookupFailure> {
    let remaining = timeout_remaining(deadline).map_err(LookupFailure::Stop)?;
    let body = conn
        .roundtrip(
            FIND_COORDINATOR,
            version,
            |buf| encode_find_coordinator_request_typed(buf, version, key, key_type),
            remaining,
        )
        .await
        .map_err(LookupFailure::TryNext)?;
    let (code, _node, host, port) = decode_find_coordinator_response(&mut body.as_ref(), version)
        .map_err(LookupFailure::Stop)?;
    let error = || Error::broker(code, "FindCoordinator");
    match code {
        0 => Ok(crate::net::format_address(&host, port)),
        code if error::coordinator_retriable(code) => Err(LookupFailure::TryNext(error())),
        _ => Err(LookupFailure::Stop(error())),
    }
}

/// Take an open connection that already leads to `addr`.
fn take_ready_handshake(
    ready: &mut [Option<Result<ProducerHandshake>>],
    addr: &str,
) -> Option<ProducerHandshake> {
    ready
        .iter_mut()
        .find(|slot| matches!(slot, Some(Ok((conn, _))) if conn.addr() == addr))?
        .take()?
        .ok()
}

pub(crate) fn coordinator_connection(
    conn: BrokerConn,
    versions: &ApiVersionsResponse,
) -> CoordinatorConnection {
    let init_producer_id_version = versions
        .api_version(INIT_PRODUCER_ID)
        .and_then(|v| pick_version(v.min_version, v.max_version, 0, 6));
    CoordinatorConnection {
        conn,
        init_producer_id_version,
        keys: versions.api_keys.clone(),
    }
}

pub(crate) fn require_coord_version(
    coord: &CoordinatorConnection,
    api_key: i16,
    version: i16,
) -> Result<()> {
    if coord.keys.iter().any(|api| {
        api.api_key == api_key && api.min_version <= version && version <= api.max_version
    }) {
        Ok(())
    } else {
        Err(Error::Unsupported(format!(
            "coordinator does not support API {api_key} version {version}"
        )))
    }
}

pub(crate) fn required_find_coordinator(version: Option<i16>) -> Result<i16> {
    version.filter(|version| *version >= 1).ok_or_else(|| {
        Error::Unsupported("transaction discovery requires FindCoordinator v1-6".into())
    })
}

fn find_version_for_peer(versions: &ApiVersionsResponse) -> Result<i16> {
    required_find_coordinator(
        versions
            .api_version(FIND_COORDINATOR)
            .and_then(|api| pick_version(api.min_version, api.max_version, 0, 6)),
    )
}

pub(crate) async fn discover_group_coordinator(
    shared: &Shared,
    group_id: &str,
    version: i16,
    deadline: Instant,
) -> Result<CoordinatorConnection> {
    if shared.cfg.bootstrap.len() != 1 {
        let lookup = CoordinatorLookup {
            cfg: &shared.cfg,
            key: group_id,
            key_type: COORDINATOR_GROUP,
            deadline,
        };
        return lookup.discover().await;
    }
    let addr = {
        let mut meta = tokio::time::timeout(timeout_remaining(deadline)?, shared.meta.lock())
            .await
            .map_err(|_| Error::Timeout)?;
        reopen_meta_if_idle(shared, &mut meta, deadline).await?;
        find_coordinator(&mut meta, version, group_id, COORDINATOR_GROUP, deadline)
            .await
            .map_err(LookupFailure::into_error)?
    };
    let (conn, versions) = open_conn(&addr, &shared.cfg, false, deadline).await?;
    Ok(coordinator_connection(conn, &versions))
}

#[cfg(test)]
mod tests;
