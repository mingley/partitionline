//! Brokers and node endpoints shared by several responses.

use super::api_versions::expect_end;
use super::metadata::{metadata_array_len, metadata_string_len};
use crate::error::{Error, Result};
use crate::protocol::{buf, records};
use bytes::{Buf, BufMut, BytesMut};
use std::fmt;

/// Java `Node.toString`: `{host}:{port} (id: {id} rack: {rack|null} isFenced: {bool})`.
pub(crate) fn format_java_node(
    f: &mut fmt::Formatter<'_>,
    host: &str,
    port: i32,
    id: i32,
    rack: Option<&str>,
    is_fenced: bool,
) -> fmt::Result {
    write!(
        f,
        "{}:{} (id: {} rack: {} isFenced: {})",
        host,
        port,
        id,
        rack.unwrap_or("null"),
        is_fenced
    )
}

/// One broker in a Metadata response.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Broker {
    /// Broker id.
    pub node_id: i32,
    /// Hostname or IP.
    pub host: String,
    /// Port.
    pub port: i32,
    /// Rack id (v1+).
    pub rack: Option<String>,
}

impl Broker {
    /// Construct [`Self`] (Java `Node(id, host, port, rack)`).
    pub fn new(node_id: i32, host: impl Into<String>, port: i32, rack: Option<String>) -> Self {
        Self {
            node_id,
            host: host.into(),
            port,
            rack,
        }
    }

    /// Java `Node.id`.
    #[must_use]
    pub fn id(&self) -> i32 {
        self.node_id
    }

    /// Java `Node.host`.
    #[must_use]
    pub fn host(&self) -> &str {
        self.host.as_str()
    }

    /// Java `Node.port`.
    #[must_use]
    pub fn port(&self) -> i32 {
        self.port
    }

    /// Java `Node.rack`.
    #[must_use]
    pub fn rack(&self) -> Option<&str> {
        self.rack.as_deref()
    }

    /// Java `Node.hasRack`.
    #[must_use]
    pub fn has_rack(&self) -> bool {
        self.rack.is_some()
    }

    /// Java `Node.isFenced`. Metadata brokers are never fenced.
    #[must_use]
    pub fn is_fenced(&self) -> bool {
        false
    }

    /// Java `Node.idString` (`Integer.toString(id)`).
    #[must_use]
    pub fn id_string(&self) -> String {
        self.node_id.to_string()
    }

    /// Java `Node.isEmpty` (empty host or negative port).
    #[must_use]
    pub fn is_empty(&self) -> bool {
        self.host.is_empty() || self.port < 0
    }

    /// Java `Node.noNode` (`id` `-1`, empty host, port `-1`).
    #[must_use]
    pub fn no_node() -> Self {
        Self::new(-1, "", -1, None)
    }
}

impl fmt::Display for Broker {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        format_java_node(
            f,
            self.host.as_str(),
            self.port,
            self.node_id,
            self.rack.as_deref(),
            false,
        )
    }
}

/// Produce v10+ / Fetch v16+ `NodeEndpoint` (KIP-951).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct NodeEndpoint {
    /// Broker id.
    pub node_id: i32,
    /// Hostname or IP.
    pub host: String,
    /// Port.
    pub port: i32,
    /// Rack id, or `None`.
    pub rack: Option<String>,
}

impl NodeEndpoint {
    /// Construct [`Self`] (Java `Node(id, host, port, rack)`).
    pub fn new(node_id: i32, host: impl Into<String>, port: i32, rack: Option<String>) -> Self {
        Self {
            node_id,
            host: host.into(),
            port,
            rack,
        }
    }

    /// Java `Node.id`.
    #[must_use]
    pub fn id(&self) -> i32 {
        self.node_id
    }

    /// Java `Node.host`.
    #[must_use]
    pub fn host(&self) -> &str {
        self.host.as_str()
    }

    /// Java `Node.port`.
    #[must_use]
    pub fn port(&self) -> i32 {
        self.port
    }

    /// Java `Node.rack`.
    #[must_use]
    pub fn rack(&self) -> Option<&str> {
        self.rack.as_deref()
    }

    /// Java `Node.hasRack`.
    #[must_use]
    pub fn has_rack(&self) -> bool {
        self.rack.is_some()
    }

    /// Java `Node.isFenced`. NodeEndpoints are never fenced.
    #[must_use]
    pub fn is_fenced(&self) -> bool {
        false
    }

    /// Java `Node.idString` (`Integer.toString(id)`).
    #[must_use]
    pub fn id_string(&self) -> String {
        self.node_id.to_string()
    }

    /// Java `Node.isEmpty` (empty host or negative port).
    #[must_use]
    pub fn is_empty(&self) -> bool {
        self.host.is_empty() || self.port < 0
    }

    /// Java `Node.noNode` (`id` `-1`, empty host, port `-1`).
    #[must_use]
    pub fn no_node() -> Self {
        Self::new(-1, "", -1, None)
    }
}

impl fmt::Display for NodeEndpoint {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        format_java_node(
            f,
            self.host.as_str(),
            self.port,
            self.node_id,
            self.rack.as_deref(),
            false,
        )
    }
}

impl From<Broker> for NodeEndpoint {
    fn from(b: Broker) -> Self {
        Self {
            node_id: b.node_id,
            host: b.host,
            port: b.port,
            rack: b.rack,
        }
    }
}

impl From<NodeEndpoint> for Broker {
    fn from(e: NodeEndpoint) -> Self {
        Self {
            node_id: e.node_id,
            host: e.host,
            port: e.port,
            rack: e.rack,
        }
    }
}

/// Compact array of NodeEndpoint (nested tagged fields).
///
/// ShareFetch / ShareAcknowledge write this array untagged (JSON `0+`).
/// Produce / Fetch wrap it in tagged field 0.
pub(crate) fn put_compact_node_endpoints(
    buf: &mut BytesMut,
    endpoints: &[NodeEndpoint],
) -> Result<()> {
    buf::put_array_len(buf, true, Some(endpoints.len()))?;
    for endpoint in endpoints {
        write_node_endpoint(buf, endpoint)?;
    }
    Ok(())
}

/// Decode a compact NodeEndpoint array. Nested tagged fields are skipped.
pub(crate) fn get_compact_node_endpoints<B: Buf>(buf: &mut B) -> Result<Vec<NodeEndpoint>> {
    let n = buf::get_array_len(buf, true)?.unwrap_or(0);
    let mut out = Vec::with_capacity(n);
    for _ in 0..n {
        let node_id = buf::get_i32(buf)?;
        let host = buf::get_string(buf, true)?.unwrap_or_default();
        let port = buf::get_i32(buf)?;
        let rack = buf::get_string(buf, true)?;
        buf::skip_tagged_fields(buf)?;
        out.push(NodeEndpoint {
            node_id,
            host,
            port,
            rack,
        });
    }
    Ok(out)
}

/// Decode compact NodeEndpoints.
pub(crate) fn decode_node_endpoints(value: &[u8]) -> Result<Vec<NodeEndpoint>> {
    let mut cur = value;
    let out = get_compact_node_endpoints(&mut cur)?;
    expect_end(&cur, "NodeEndpoints")?;
    Ok(out)
}

pub(crate) fn compact_node_endpoints_len(endpoints: &[NodeEndpoint]) -> Result<usize> {
    let mut total = metadata_array_len(true, Some(endpoints.len()))?;
    for endpoint in endpoints {
        total = add_one_endpoint_len(total, endpoint)?;
    }
    Ok(total)
}

fn add_one_endpoint_len(total: usize, endpoint: &NodeEndpoint) -> Result<usize> {
    let mut total = add_endpoint_len(total, 4)?;
    total = add_endpoint_len(
        total,
        metadata_string_len(true, Some(endpoint.host.as_str()))?,
    )?;
    total = add_endpoint_len(total, 4)?;
    total = add_endpoint_len(total, metadata_string_len(true, endpoint.rack.as_deref())?)?;
    add_endpoint_len(total, buf::unsigned_varint_size(0))
}

fn write_node_endpoint(buf: &mut BytesMut, endpoint: &NodeEndpoint) -> Result<()> {
    buf.put_i32(endpoint.node_id);
    buf::put_string(buf, true, Some(endpoint.host.as_str()))?;
    buf.put_i32(endpoint.port);
    buf::put_string(buf, true, endpoint.rack.as_deref())?;
    buf::put_empty_tagged_fields(buf);
    Ok(())
}

fn add_endpoint_len(total: usize, next: usize) -> Result<usize> {
    total
        .checked_add(next)
        .ok_or_else(|| Error::protocol("node endpoint size overflow"))
}

pub(crate) fn encode_top_level_node_endpoints(
    buf: &mut BytesMut,
    include: bool,
    endpoints: &[NodeEndpoint],
) -> Result<()> {
    if include && !endpoints.is_empty() {
        let payload = compact_node_endpoints_len(endpoints)?;
        buf::put_unsigned_varint(buf, 1);
        buf::put_unsigned_varint(buf, 0);
        buf::put_unsigned_varint(buf, buf::u32_from_usize(payload)?);
        put_compact_node_endpoints(buf, endpoints)
    } else {
        buf::put_empty_tagged_fields(buf);
        Ok(())
    }
}

pub(crate) fn decode_top_level_node_endpoints<B: Buf>(
    buf: &mut B,
    include: bool,
) -> Result<Vec<NodeEndpoint>> {
    let mut endpoints = Vec::new();
    buf::visit_tagged_fields(buf, |tag, value| {
        if include && tag == 0 {
            endpoints = decode_node_endpoints(value)?;
        }
        Ok(())
    })?;
    Ok(endpoints)
}

/// Decode Fetch's tagged endpoints against the response-wide metadata budget.
pub(crate) fn decode_top_level_node_endpoints_with_budget<B: Buf>(
    buf: &mut B,
    include: bool,
    metadata: &mut records::DecodeMetadataBudget,
) -> Result<Vec<NodeEndpoint>> {
    let count = buf::usize_from_u32(buf::get_unsigned_varint(buf)?)?;
    if count > buf.remaining() {
        return Err(Error::protocol(
            "tagged field count exceeds remaining bytes",
        ));
    }
    let mut endpoints = Vec::new();
    let mut previous: Option<u32> = None;
    for _ in 0..count {
        let tag = buf::get_unsigned_varint(buf)?;
        if previous.is_some_and(|seen| tag <= seen) {
            return Err(Error::protocol(
                "tagged fields must be in ascending tag order",
            ));
        }
        previous = Some(tag);
        let size = buf::usize_from_u32(buf::get_unsigned_varint(buf)?)?;
        buf::need(buf, size)?;
        if include && tag == 0 {
            let mut value = (&mut *buf).take(size);
            endpoints = get_compact_node_endpoints_with_budget(&mut value, metadata)?;
            if value.remaining() != 0 {
                return Err(Error::protocol("NodeEndpoints leftover"));
            }
        } else {
            buf.advance(size);
        }
    }
    Ok(endpoints)
}

fn budgeted_endpoint_string<B: Buf>(
    buf: &mut B,
    metadata: &mut records::DecodeMetadataBudget,
) -> Result<Option<String>> {
    let n = buf::get_unsigned_varint(buf)?;
    if n == 0 {
        return Ok(None);
    }
    let len = buf::usize_from_u32(n - 1)?;
    buf::need(buf, len)?;
    let mut bytes = Vec::new();
    metadata.reserve(&mut bytes, len)?;
    bytes.resize(len, 0);
    buf.copy_to_slice(&mut bytes);
    String::from_utf8(bytes)
        .map(Some)
        .map_err(|error| Error::protocol(error.to_string()))
}

fn read_budgeted_endpoint<B: Buf>(
    buf: &mut B,
    metadata: &mut records::DecodeMetadataBudget,
) -> Result<NodeEndpoint> {
    let node_id = buf::get_i32(buf)?;
    let host = budgeted_endpoint_string(buf, metadata)?.unwrap_or_default();
    let port = buf::get_i32(buf)?;
    let rack = budgeted_endpoint_string(buf, metadata)?;
    buf::skip_tagged_fields(buf)?;
    Ok(NodeEndpoint {
        node_id,
        host,
        port,
        rack,
    })
}

fn push_budgeted_endpoint(
    out: &mut Vec<NodeEndpoint>,
    endpoint: NodeEndpoint,
    metadata: &mut records::DecodeMetadataBudget,
) -> Result<()> {
    if out.len() == out.capacity() {
        let remaining = metadata.remaining_slots::<NodeEndpoint>();
        let next = out.capacity().max(4).saturating_mul(2).min(remaining);
        if next <= out.capacity() {
            metadata.require::<NodeEndpoint>(1)?;
            return Err(Error::protocol("node endpoint reserve"));
        }
        metadata.reserve(out, next)?;
    }
    out.push(endpoint);
    Ok(())
}

fn get_compact_node_endpoints_with_budget<B: Buf>(
    buf: &mut B,
    metadata: &mut records::DecodeMetadataBudget,
) -> Result<Vec<NodeEndpoint>> {
    let count = buf::get_array_len(buf, true)?.unwrap_or(0);
    let mut out = Vec::new();
    // Never reserve against an unverified array count; padded malformed input
    // should only cause allocations for entries actually parsed.
    for _ in 0..count {
        let endpoint = read_budgeted_endpoint(buf, metadata)?;
        push_budgeted_endpoint(&mut out, endpoint, metadata)?;
    }
    Ok(out)
}

#[cfg(test)]
mod tests;
