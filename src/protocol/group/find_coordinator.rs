//! FindCoordinator codec.

use crate::error::{Error, Result};
use crate::protocol::api::NodeEndpoint;
use crate::protocol::buf;
use bytes::{Buf, BufMut, BytesMut};
use std::collections::HashMap;
use std::fmt;

/// FindCoordinator `key_type` for a consumer group.
pub const COORDINATOR_GROUP: i8 = 0;

/// FindCoordinator `key_type` for a transactional.id (KIP-98).
pub const COORDINATOR_TRANSACTION: i8 = 1;

/// FindCoordinator `key_type` for a share group (KIP-932).
pub const COORDINATOR_SHARE: i8 = 2;

/// Java `FindCoordinatorRequest.MIN_BATCHED_VERSION` (KIP-699 CoordinatorKeys).
pub const MIN_BATCHED_VERSION: i16 = 4;

/// Java `FindCoordinatorRequest.CoordinatorType`.
///
/// [`std::fmt::Display`] is Java `CoordinatorType.toString` (`GROUP`). [`Self::from_id`]
/// is Java `CoordinatorType.forId` (unknown is `None`; Java throws).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum CoordinatorType {
    /// Java `GROUP` (`key_type` 0).
    Group,
    /// Java `TRANSACTION` (`key_type` 1).
    Transaction,
    /// Java `SHARE` (`key_type` 2).
    Share,
}

impl CoordinatorType {
    /// Java `CoordinatorType.id`.
    #[must_use]
    pub const fn id(self) -> i8 {
        match self {
            Self::Group => COORDINATOR_GROUP,
            Self::Transaction => COORDINATOR_TRANSACTION,
            Self::Share => COORDINATOR_SHARE,
        }
    }

    /// Java `CoordinatorType.forId`. Unknown values return `None`.
    #[must_use]
    pub const fn from_id(id: i8) -> Option<Self> {
        match id {
            COORDINATOR_GROUP => Some(Self::Group),
            COORDINATOR_TRANSACTION => Some(Self::Transaction),
            COORDINATOR_SHARE => Some(Self::Share),
            _ => None,
        }
    }

    /// Java `CoordinatorType.toString` (`GROUP` / `TRANSACTION` / `SHARE`).
    #[must_use]
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Group => "GROUP",
            Self::Transaction => "TRANSACTION",
            Self::Share => "SHARE",
        }
    }
}

impl fmt::Display for CoordinatorType {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(self.as_str())
    }
}

/// Java `FindCoordinatorResponse` helpers.
pub struct FindCoordinatorResponse;

impl FindCoordinatorResponse {
    /// Java `FindCoordinatorResponse.shouldClientThrottle`.
    #[must_use]
    pub const fn should_client_throttle(version: i16) -> bool {
        version >= 2
    }

    /// Java `FindCoordinatorResponse.errorCounts`.
    ///
    /// When `coordinators` is non-empty, counts each coordinator
    /// `errorCode` (including `NONE`) and does not add a separate
    /// top-level code. That matches v4+ `Coordinators[]` and this
    /// crate's v0–v3 one-entry vec (top-level fields folded into that
    /// entry). When empty, Java falls back to the top-level
    /// `errorCode` (v4+ JSON default is `NONE`).
    #[must_use]
    pub fn error_counts(coordinators: &[CoordinatorResult]) -> HashMap<i16, i32> {
        let mut counts = HashMap::new();
        if coordinators.is_empty() {
            let count = counts.entry(0).or_insert(0);
            *count += 1;
            return counts;
        }
        for coordinator in coordinators {
            let count = counts.entry(coordinator.error_code).or_insert(0);
            *count += 1;
        }
        counts
    }

    /// Java `FindCoordinatorResponse.hasError`.
    ///
    /// `error() != NONE` on the **top-level** `errorCode`. v1–v3 fold
    /// that field into the single [`CoordinatorResult`]. v4+ has no
    /// top-level ErrorCode on the wire (JSON default `NONE`), so
    /// coordinator-level codes are ignored. Empty Coordinators is
    /// `false`. Java `error()` is `Errors.forCode` only (identity on
    /// i16; not mapped). This crate supports 0–6. This is not
    /// [`Self::error_counts`] / [`Self::coordinator_by_key`] /
    /// getErrorResponse / OffsetFetch `hasError`.
    #[must_use]
    pub fn has_error(version: i16, coordinators: &[CoordinatorResult]) -> bool {
        if version >= MIN_BATCHED_VERSION {
            false
        } else {
            coordinators
                .first()
                .is_some_and(|coordinator| coordinator.error_code != 0)
        }
    }

    /// Java `FindCoordinatorResponse.prepareErrorResponse`.
    ///
    /// One [`CoordinatorResult`] per key: copies `Key`, sets ErrorCode,
    /// and fills `Node.noNode` (`id` `-1`, empty host, port `-1`).
    /// `ErrorMessage` is the JSON default (null); official Java also
    /// sets the English `Errors.message` string. Throttle is the JSON
    /// default (`0`).
    #[must_use]
    pub fn prepare_error_response<I>(keys: I, error_code: i16) -> Vec<CoordinatorResult>
    where
        I: IntoIterator,
        I::Item: Into<String>,
    {
        keys.into_iter()
            .map(|key| CoordinatorResult::error_for_key(error_code, key))
            .collect()
    }

    /// Java `FindCoordinatorResponse.prepareCoordinatorResponse`.
    ///
    /// Copies Key, ErrorCode, NodeId, Host, and Port from the arguments.
    /// `ErrorMessage` stays the JSON default (null); official Java also
    /// sets the English `Errors.message` string. Throttle is the JSON
    /// default (`0`). [`CoordinatorResult::error_for_key`] is this helper
    /// with `Node.noNode`. This crate supports 0–6. This is not
    /// [`Self::prepare_error_response`] / [`Self::error_results`].
    #[must_use]
    pub fn prepare_coordinator_response(
        error_code: i16,
        key: impl Into<String>,
        node_id: i32,
        host: impl Into<String>,
        port: i32,
    ) -> CoordinatorResult {
        CoordinatorResult {
            key: key.into(),
            node_id,
            host: host.into(),
            port,
            error_code,
            error_message: None,
        }
    }

    /// Java `FindCoordinatorResponse.prepareResponse`.
    ///
    /// A singleton Coordinators list from
    /// [`Self::prepare_coordinator_response`]. Throttle stays the JSON
    /// default (`0`). Convenience
    /// [`encode_find_coordinator_response`] still writes ErrorCode `0`.
    /// This crate supports 0–6. This is not [`Self::prepare_error_response`]
    /// / [`Self::error_results`] / [`CoordinatorResult::error_for_key`].
    #[must_use]
    pub fn prepare_response(
        error_code: i16,
        key: impl Into<String>,
        node_id: i32,
        host: impl Into<String>,
        port: i32,
    ) -> Vec<CoordinatorResult> {
        vec![Self::prepare_coordinator_response(
            error_code, key, node_id, host, port,
        )]
    }

    /// Java `FindCoordinatorRequest.getErrorResponse`.
    ///
    /// Below [`MIN_BATCHED_VERSION`] this is `prepareOldResponse` (one
    /// top-level coordinator; request keys are not copied). v4+ is
    /// [`Self::prepare_error_response`].
    #[must_use]
    pub fn error_results<I>(version: i16, keys: I, error_code: i16) -> Vec<CoordinatorResult>
    where
        I: IntoIterator,
        I::Item: Into<String>,
    {
        if version < MIN_BATCHED_VERSION {
            drop(keys);
            vec![CoordinatorResult::error(error_code)]
        } else {
            Self::prepare_error_response(keys, error_code)
        }
    }

    /// Java `FindCoordinatorResponse.coordinatorByKey`.
    ///
    /// v4+: the first coordinator whose `Key` equals `key`, or `None`
    /// when none match. An empty `Coordinators[]` follows Java's v0–v3
    /// path: a synthesized coordinator from JSON defaults (`errorCode`
    /// `NONE`, `nodeId` / `port` `0`, empty host, null `errorMessage`)
    /// with `Key` set to `key`. v0–v3 crate decode folds the top-level
    /// coordinator into a one-entry vec with empty `Key`; this helper
    /// copies that entry and sets `Key` to `key` (Java stuffs the lookup
    /// key because the wire has none).
    #[must_use]
    pub fn coordinator_by_key(
        version: i16,
        coordinators: &[CoordinatorResult],
        key: &str,
    ) -> Option<CoordinatorResult> {
        if version < MIN_BATCHED_VERSION {
            return Some(match coordinators.first() {
                Some(first) => CoordinatorResult {
                    key: key.into(),
                    node_id: first.node_id,
                    host: first.host.clone(),
                    port: first.port,
                    error_code: first.error_code,
                    error_message: first.error_message.clone(),
                },
                None => find_coordinator_top_level_for_key(key),
            });
        }
        if let Some(found) = coordinators.iter().find(|c| c.key == key) {
            return Some(found.clone());
        }
        if coordinators.is_empty() {
            return Some(find_coordinator_top_level_for_key(key));
        }
        None
    }

    /// Java `FindCoordinatorResponse.node`.
    ///
    /// v1–v3 use the folded top-level NodeId / Host / Port (first
    /// [`CoordinatorResult`]; empty Coordinators is JSON defaults
    /// `0` / empty host / `0`). v4+ Coordinators are ignored: Java reads
    /// the generated top-level fields, which are not on the wire, so this
    /// is JSON defaults even when Coordinators has a broker. Rack stays
    /// null (Java `Node(id, host, port)`). This is not `Node.noNode`
    /// (`-1` / empty / `-1`). This crate supports 0–6. This is not
    /// [`Self::coordinator_by_key`] / [`Self::prepare_response`] /
    /// [`Self::prepare_coordinator_response`].
    #[must_use]
    pub fn node(version: i16, coordinators: &[CoordinatorResult]) -> NodeEndpoint {
        if version < MIN_BATCHED_VERSION {
            coordinators
                .first()
                .map(|coordinator| {
                    NodeEndpoint::new(
                        coordinator.node_id,
                        coordinator.host.clone(),
                        coordinator.port,
                        None,
                    )
                })
                .unwrap_or_else(|| NodeEndpoint::new(0, "", 0, None))
        } else {
            NodeEndpoint::new(0, "", 0, None)
        }
    }

    /// Java `FindCoordinatorResponse.coordinators`.
    ///
    /// Non-empty Coordinators is the list as-is. Empty Coordinators
    /// synthesizes a singleton from JSON defaults (`errorCode` `NONE`,
    /// `nodeId` / `port` `0`, empty host, null `errorMessage`) with Key
    /// null (empty in this crate). Java `setKey(null)`. v1–v3 crate
    /// decode already folds the top-level coordinator into a one-entry
    /// vec, so decoded bodies skip this empty path. This crate speaks
    /// 1–6. This is not [`Self::coordinator_by_key`] (that helper stuffs
    /// the lookup key) / [`Self::node`] / [`Self::prepare_response`].
    #[must_use]
    pub fn coordinators(coordinators: &[CoordinatorResult]) -> Vec<CoordinatorResult> {
        if coordinators.is_empty() {
            vec![find_coordinator_top_level_for_key("")]
        } else {
            coordinators.to_vec()
        }
    }
}

/// Java `FindCoordinatorRequest` helpers.
pub struct FindCoordinatorRequest;

impl FindCoordinatorRequest {
    /// Java `FindCoordinatorRequest.Builder.build`.
    ///
    /// Returns `(key, coordinator_keys)` after the Java rewrite. `key`
    /// `None` is Java `data.key() == null`.
    ///
    /// `keyType` TRANSACTION below v1 is `UnsupportedVersionException`
    /// (`features supported only in 2 or later`). More than one
    /// CoordinatorKey below [`MIN_BATCHED_VERSION`] is
    /// `NoBatchedFindCoordinatorsException` (same message as encode).
    /// Below v4, a single CoordinatorKey is copied into `Key` and
    /// CoordinatorKeys is emptied. v4+ with empty CoordinatorKeys and a
    /// non-null `Key` copies that key into CoordinatorKeys and clears
    /// `Key` to the JSON default (`""`). Encode still writes Key on
    /// v1–v3 and CoordinatorKeys on v4+; this is the Builder rewrite.
    /// The builder rejects TRANSACTION at v0. Encoding rejects every
    /// non-GROUP v0 request. This is not [`FindCoordinatorResponse::has_error`] /
    /// [`FindCoordinatorResponse::error_counts`] / getErrorResponse /
    /// OffsetFetch `Builder.build`.
    pub fn build(
        version: i16,
        key: Option<&str>,
        key_type: i8,
        coordinator_keys: &[&str],
    ) -> Result<(Option<String>, Vec<String>)> {
        if version < 1 && key_type == COORDINATOR_TRANSACTION {
            return Err(Error::Unsupported(format!(
                "Cannot create a v{version} FindCoordinator request because we require features supported only in 2 or later."
            )));
        }
        if version < MIN_BATCHED_VERSION {
            if coordinator_keys.len() > 1 {
                return Err(Error::Unsupported(format!(
                    "Cannot create a v{version} FindCoordinator request because we require features supported only in {MIN_BATCHED_VERSION} or later."
                )));
            }
            if let Some(first) = coordinator_keys.first() {
                return Ok((Some((*first).to_string()), Vec::new()));
            }
            return Ok((key.map(str::to_string), Vec::new()));
        }
        if coordinator_keys.is_empty() {
            if let Some(k) = key {
                return Ok((Some(String::new()), vec![k.to_string()]));
            }
            return Ok((None, Vec::new()));
        }
        Ok((
            key.map(str::to_string),
            coordinator_keys.iter().map(|k| (*k).to_string()).collect(),
        ))
    }
}

/// `true` when FindCoordinator `version` is flexible (v3+).
///
/// v1–v2 are classic (Key + KeyType). v3 is compact strings plus tagged fields
/// (Apache JSON `flexibleVersions: "3+"`). v4–v6 replace Key with
/// CoordinatorKeys and the top-level coordinator fields with Coordinators
/// (KIP-699). v5 is TRANSACTION_ABORTABLE (KIP-890). v6 is share groups
/// (KIP-932). v0 (no KeyType) and v7+ are not spoken.
fn find_coordinator_flexible(version: i16) -> Result<bool> {
    match version {
        0..=2 => Ok(false),
        3..=6 => Ok(true),
        other => Err(Error::protocol(format!(
            "FindCoordinator version {other} is not implemented"
        ))),
    }
}

fn find_coordinator_batched(version: i16) -> bool {
    version >= MIN_BATCHED_VERSION
}

/// Java `FindCoordinatorResponse.coordinatorByKey` when `Coordinators[]`
/// is empty: top-level fields at JSON defaults, lookup `Key` stuffed in.
fn find_coordinator_top_level_for_key(key: impl Into<String>) -> CoordinatorResult {
    CoordinatorResult {
        key: key.into(),
        node_id: 0,
        host: String::new(),
        port: 0,
        error_code: 0,
        error_message: None,
    }
}

/// One coordinator in a FindCoordinator response (v0–v6).
///
/// v1–v3 have a single top-level coordinator (`key` is empty). v4+ is
/// Coordinators[] (KIP-699); `key` is `Coordinators[].Key`.
///
/// [`Self::error`] is Java `FindCoordinatorResponse.prepareOldResponse`
/// with `Node.noNode`. [`Self::error_for_key`] is Java
/// `prepareCoordinatorResponse` with `Node.noNode`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct CoordinatorResult {
    /// Coordinator key (group id, transactional.id, …). Empty on v1–v3.
    pub key: String,
    /// Broker node id (`-1` when ErrorCode is non-zero).
    pub node_id: i32,
    /// Broker host.
    pub host: String,
    /// Broker port.
    pub port: i32,
    /// Kafka error code (`0` is success).
    pub error_code: i16,
    /// Nullable error message (v4+ Coordinators[].ErrorMessage; v1–v3
    /// top-level ErrorMessage).
    pub error_message: Option<String>,
}

impl CoordinatorResult {
    /// Java `FindCoordinatorResponse.prepareOldResponse` (`error`,
    /// `Node.noNode()`).
    ///
    /// Sets ErrorCode, empty Key (v1–v3 / JSON default), NodeId `-1`,
    /// empty Host, and Port `-1`. `ErrorMessage` is the JSON default
    /// (null); official Java also sets the English `Errors.message`
    /// string. Throttle is the JSON default (`0`).
    #[must_use]
    pub fn error(error_code: i16) -> Self {
        Self::error_for_key(error_code, "")
    }

    /// Java `FindCoordinatorResponse.prepareCoordinatorResponse`
    /// (`error`, `key`, `Node.noNode()`).
    ///
    /// Copies `Key` and sets ErrorCode / `Node.noNode` (`id` `-1`, empty
    /// host, port `-1`). `ErrorMessage` is the JSON default (null);
    /// official Java also sets the English `Errors.message` string.
    /// [`FindCoordinatorResponse::prepare_coordinator_response`] is this
    /// helper with a caller Node.
    #[must_use]
    pub fn error_for_key(error_code: i16, key: impl Into<String>) -> Self {
        FindCoordinatorResponse::prepare_coordinator_response(error_code, key, -1, "", -1)
    }
}

/// Encode FindCoordinator for a consumer group id.
pub fn encode_find_coordinator_request(
    buf: &mut BytesMut,
    version: i16,
    key: &str,
) -> crate::error::Result<()> {
    encode_find_coordinator_request_typed(buf, version, key, CoordinatorType::Group.id())
}

/// Encode FindCoordinator with an explicit `key_type` (one key).
pub fn encode_find_coordinator_request_typed(
    buf: &mut BytesMut,
    version: i16,
    key: &str,
    key_type: i8,
) -> crate::error::Result<()> {
    encode_find_coordinator_request_keys(buf, version, &[key], key_type)
}

/// Encode FindCoordinator v4+ CoordinatorKeys of N (KIP-699).
///
/// v0–v3 support one key only. More than one key below
/// [`MIN_BATCHED_VERSION`] is Java `NoBatchedFindCoordinatorsException`.
/// Empty `keys` below v4 is a protocol error (`does not support
/// CoordinatorKeys`; use [`encode_find_coordinator_request_typed`]).
pub fn encode_find_coordinator_request_keys(
    buf: &mut BytesMut,
    version: i16,
    keys: &[&str],
    key_type: i8,
) -> crate::error::Result<()> {
    let flexible = find_coordinator_flexible(version)?;
    if version == 0 && key_type != COORDINATOR_GROUP {
        return Err(Error::Unsupported(
            "FindCoordinator v0 only supports GROUP".into(),
        ));
    }
    if find_coordinator_batched(version) {
        buf.put_i8(key_type);
        buf::put_array_len(buf, true, Some(keys.len()))?;
        for key in keys {
            buf::put_compact_string(buf, Some(key))?;
        }
        buf::put_empty_tagged_fields(buf);
        return Ok(());
    }
    if keys.len() > 1 {
        return Err(Error::Unsupported(format!(
            "Cannot create a v{version} FindCoordinator request because we require features supported only in {MIN_BATCHED_VERSION} or later."
        )));
    }
    let Some(key) = keys.first().copied() else {
        return Err(Error::protocol(format!(
            "FindCoordinator version {version} does not support CoordinatorKeys"
        )));
    };
    buf::put_string(buf, flexible, Some(key))?;
    if version >= 1 {
        buf.put_i8(key_type);
    }
    if flexible {
        buf::put_empty_tagged_fields(buf);
    }
    Ok(())
}

/// Decode FindCoordinator: `(key, key_type)` (first CoordinatorKey).
pub fn decode_find_coordinator_request<B: Buf>(buf: &mut B, version: i16) -> Result<(String, i8)> {
    let (keys, key_type) = decode_find_coordinator_request_keys(buf, version)?;
    let key = keys.into_iter().next().unwrap_or_default();
    Ok((key, key_type))
}

/// Decode FindCoordinator: every CoordinatorKey plus KeyType.
///
/// v1–v3 return a vec of 1 (the Key field). v4+ is CoordinatorKeys.
pub fn decode_find_coordinator_request_keys<B: Buf>(
    buf: &mut B,
    version: i16,
) -> Result<(Vec<String>, i8)> {
    if version == 0 && buf.remaining() > 65536 {
        return Err(Error::protocol("FindCoordinator v0 request exceeds limit"));
    }
    let flexible = find_coordinator_flexible(version)?;
    if find_coordinator_batched(version) {
        let key_type = buf::get_i8(buf)?;
        let n = buf::get_array_len(buf, true)?.unwrap_or(0);
        let mut keys = Vec::with_capacity(n);
        for _ in 0..n {
            keys.push(buf::get_compact_string(buf)?.unwrap_or_default());
        }
        buf::skip_tagged_fields(buf)?;
        return Ok((keys, key_type));
    }
    let key = match buf::get_string(buf, flexible)? {
        Some(key) => key,
        None if version == 0 => return Err(Error::protocol("null FindCoordinator v0 key")),
        None => String::new(),
    };
    let key_type = if version >= 1 {
        buf::get_i8(buf)?
    } else {
        COORDINATOR_GROUP
    };
    if flexible {
        buf::skip_tagged_fields(buf)?;
    }
    if version == 0 && buf.has_remaining() {
        return Err(Error::protocol("trailing FindCoordinator v0 request"));
    }
    Ok((vec![key], key_type))
}

/// Encode FindCoordinator: node, host, port (error `0`).
///
/// `key` is the coordinator key. v1–v3 omit it (top-level NodeId / Host /
/// Port). v4+ writes it as `Coordinators[].Key` (KIP-699).
pub fn encode_find_coordinator_response(
    buf: &mut BytesMut,
    version: i16,
    node_id: i32,
    host: &str,
    port: i32,
    key: &str,
) -> crate::error::Result<()> {
    if version == 0 && host.len() > i16::MAX as usize {
        return Err(Error::protocol(
            "FindCoordinator v0 response count/host exceeds limit",
        ));
    }
    let flexible = find_coordinator_flexible(version)?;
    if find_coordinator_batched(version) {
        if version >= 1 {
            buf.put_i32(0);
        }
        buf::put_array_len(buf, true, Some(1))?;
        buf::put_compact_string(buf, Some(key))?;
        buf.put_i32(node_id);
        buf::put_compact_string(buf, Some(host))?;
        buf.put_i32(port);
        buf.put_i16(0);
        buf::put_compact_string(buf, None)?;
        buf::put_empty_tagged_fields(buf);
        buf::put_empty_tagged_fields(buf);
        return Ok(());
    }
    if version >= 1 {
        buf.put_i32(0);
    }
    buf.put_i16(0);
    if version >= 1 {
        buf::put_string(buf, flexible, None)?;
    }
    buf.put_i32(node_id);
    buf::put_string(buf, flexible, Some(host))?;
    buf.put_i32(port);
    if flexible {
        buf::put_empty_tagged_fields(buf);
    }
    Ok(())
}

/// Encode FindCoordinator v4+ Coordinators of N (KIP-699).
///
/// v1–v3 support one coordinator only (`does not support Coordinators`
/// when `coordinators.len() != 1`). ThrottleTimeMs is the JSON default
/// (`0`) on every spoken version (JSON `1+`).
pub fn encode_find_coordinator_response_coordinators(
    buf: &mut BytesMut,
    version: i16,
    coordinators: &[CoordinatorResult],
) -> crate::error::Result<()> {
    encode_find_coordinator_response_coordinators_with_throttle(buf, version, coordinators, 0)
}

/// Encode FindCoordinator v0–v6 with optional ThrottleTimeMs.
///
/// ThrottleTimeMs is present from v1. v0–v2 are classic. v3 is flexible. v4–v6
/// are Coordinators (KIP-699; v5 TRANSACTION_ABORTABLE; v6 share groups). This
/// crate supports 0–6. v0 discovers GROUP coordinators only.
pub fn encode_find_coordinator_response_coordinators_with_throttle(
    buf: &mut BytesMut,
    version: i16,
    coordinators: &[CoordinatorResult],
    throttle_time_ms: i32,
) -> crate::error::Result<()> {
    if version == 0
        && (coordinators.len() != 1
            || coordinators
                .first()
                .is_some_and(|c| c.host.len() > i16::MAX as usize))
    {
        return Err(Error::protocol(
            "FindCoordinator v0 response count/host exceeds limit",
        ));
    }
    let flexible = find_coordinator_flexible(version)?;
    if find_coordinator_batched(version) {
        if version >= 1 {
            buf.put_i32(throttle_time_ms);
        }
        buf::put_array_len(buf, true, Some(coordinators.len()))?;
        for c in coordinators {
            buf::put_compact_string(buf, Some(&c.key))?;
            buf.put_i32(c.node_id);
            buf::put_compact_string(buf, Some(&c.host))?;
            buf.put_i32(c.port);
            buf.put_i16(c.error_code);
            buf::put_compact_string(buf, c.error_message.as_deref())?;
            buf::put_empty_tagged_fields(buf);
        }
        buf::put_empty_tagged_fields(buf);
        return Ok(());
    }
    if coordinators.len() != 1 {
        if version >= 1 {
            buf.put_i32(throttle_time_ms);
        }
        return Err(Error::protocol(format!(
            "FindCoordinator version {version} does not support Coordinators"
        )));
    }
    let c = coordinators
        .first()
        .ok_or_else(|| Error::protocol("missing FindCoordinator Coordinators"))?;
    if version >= 1 {
        buf.put_i32(throttle_time_ms);
    }
    buf.put_i16(c.error_code);
    if version >= 1 {
        buf::put_string(buf, flexible, c.error_message.as_deref())?;
    }
    buf.put_i32(c.node_id);
    buf::put_string(buf, flexible, Some(&c.host))?;
    buf.put_i32(c.port);
    if flexible {
        buf::put_empty_tagged_fields(buf);
    }
    Ok(())
}

/// Decode FindCoordinator: `(error_code, node_id, host, port)` (first
/// Coordinators entry).
pub fn decode_find_coordinator_response<B: Buf>(
    buf: &mut B,
    version: i16,
) -> Result<(i16, i32, String, i32)> {
    let (coords, ..) = decode_find_coordinator_response_coordinators(buf, version)?;
    let c = coords
        .into_iter()
        .next()
        .ok_or_else(|| Error::protocol("missing FindCoordinator Coordinators"))?;
    Ok((c.error_code, c.node_id, c.host, c.port))
}

/// Decode FindCoordinator v0–v6: every Coordinators entry.
///
/// Returns `(coordinators, throttle_time_ms)`. ThrottleTimeMs is JSON `1+`.
/// v0–v3 return a vec of 1 (`key` empty). v4+ is Coordinators[].
pub fn decode_find_coordinator_response_coordinators<B: Buf>(
    buf: &mut B,
    version: i16,
) -> Result<(Vec<CoordinatorResult>, i32)> {
    if version == 0 && buf.remaining() > 65536 {
        return Err(Error::protocol("FindCoordinator v0 response exceeds limit"));
    }
    let flexible = find_coordinator_flexible(version)?;
    let throttle_time_ms = if version >= 1 { buf::get_i32(buf)? } else { 0 };
    if find_coordinator_batched(version) {
        let n = buf::get_array_len(buf, true)?.unwrap_or(0);
        let mut out = Vec::with_capacity(n);
        for _ in 0..n {
            let key = buf::get_compact_string(buf)?.unwrap_or_default();
            let node_id = buf::get_i32(buf)?;
            let host = buf::get_compact_string(buf)?.unwrap_or_default();
            let port = buf::get_i32(buf)?;
            let error_code = buf::get_i16(buf)?;
            let error_message = buf::get_compact_string(buf)?;
            buf::skip_tagged_fields(buf)?;
            out.push(CoordinatorResult {
                key,
                node_id,
                host,
                port,
                error_code,
                error_message,
            });
        }
        buf::skip_tagged_fields(buf)?;
        return Ok((out, throttle_time_ms));
    }
    let error_code = buf::get_i16(buf)?;
    let error_message = if version >= 1 {
        buf::get_string(buf, flexible)?
    } else {
        None
    };
    let node_id = buf::get_i32(buf)?;
    let host = match buf::get_string(buf, flexible)? {
        Some(host) => host,
        None if version == 0 => return Err(Error::protocol("null FindCoordinator v0 host")),
        None => String::new(),
    };
    let port = buf::get_i32(buf)?;
    if flexible {
        buf::skip_tagged_fields(buf)?;
    }
    if version == 0 && buf.has_remaining() {
        return Err(Error::protocol("trailing FindCoordinator v0 response"));
    }
    Ok((
        vec![CoordinatorResult {
            key: String::new(),
            node_id,
            host,
            port,
            error_code,
            error_message,
        }],
        throttle_time_ms,
    ))
}

#[cfg(test)]
mod tests;
