//! Controller voter codecs: AddRaftVoter and RemoveRaftVoter.

use bytes::{Buf, BufMut, BytesMut};

use crate::error::{Error, Result};
use crate::protocol::buf;

/// A named controller endpoint for [`AddRaftVoterRequest`].
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RaftVoterEndpoint {
    /// Nonempty uppercase listener name, without surrounding whitespace.
    pub listener: String,
    /// DNS name or IP literal, without URI brackets or a port suffix.
    pub host: String,
    /// Nonzero TCP port. The wire field is unsigned 16-bit.
    pub port: u16,
}

impl RaftVoterEndpoint {
    /// Construct and validate an endpoint. Listener checks match Java 4.1;
    /// this client additionally rejects blank/whitespace hosts and port zero.
    pub fn new(listener: impl Into<String>, host: impl Into<String>, port: u16) -> Result<Self> {
        let endpoint = Self {
            listener: listener.into(),
            host: host.into(),
            port,
        };
        endpoint.validate()?;
        Ok(endpoint)
    }

    pub(crate) fn validate(&self) -> Result<()> {
        if self.listener.is_empty()
            || self.listener.trim() != self.listener
            || self.listener.to_uppercase() != self.listener
        {
            return Err(Error::protocol(
                "voter listener must be nonempty uppercase without surrounding whitespace",
            ));
        }
        if self.host.is_empty()
            || self
                .host
                .chars()
                .any(|c| c.is_whitespace() || c.is_control())
            || self.host.contains(['/', '\\', '@', '[', ']'])
            || self.port == 0
            || (self.host.contains(':') && self.host.parse::<std::net::Ipv6Addr>().is_err())
        {
            return Err(Error::protocol(
                "voter endpoint needs a nonblank host and nonzero port",
            ));
        }
        Ok(())
    }
}

/// How a successful AddRaftVoter result should be read.
///
/// The response schema has no durability field in v0 or v1. Decode always
/// sets [`Committed`](Self::Committed). [`crate::Admin::add_raft_voter`]
/// replaces that with [`LocalAppend`](Self::LocalAppend) only after a
/// successful call that sent `AckWhenCommitted=false`. Broker errors are
/// [`Error::Broker`] and do not carry either label.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum RaftVoterAcknowledgement {
    /// The caller asked for a committed voter set, or the bytes were decoded
    /// outside that local-append Admin path. v0 has only this mode.
    Committed,
    /// The leader reported that it wrote the voter change locally. This is
    /// not a committed or voting membership.
    LocalAppend,
}

/// AddRaftVoter (api 80), v0–v1, always flexible (KIP-853).
///
/// v1 adds `AckWhenCommitted` immediately before the tagged fields. v0 omits
/// it and can represent only the schema default, true.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct AddRaftVoterRequest {
    /// Optional expected cluster identity; `None` is the Java default.
    pub cluster_id: Option<String>,
    /// Remaining server-side operation budget in milliseconds.
    pub timeout_ms: i32,
    /// Replica identity of the new voter.
    pub voter_id: i32,
    /// Directory identity, big-endian Kafka UUID bytes.
    pub voter_directory_id: [u8; 16],
    /// Named endpoints for reaching that controller.
    pub listeners: Vec<RaftVoterEndpoint>,
    /// v1 `AckWhenCommitted`. True waits for a committed voter set. False
    /// asks the leader to return after a local append. Omitted on v0, which
    /// rejects false before any byte is written.
    pub ack_when_committed: bool,
}

/// AddRaftVoter v0/v1 result. Errors and throttling are top-level. The
/// acknowledgement label is not on the wire.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct AddRaftVoterResponse {
    /// Broker-reported quota throttle interval.
    pub throttle_time_ms: i32,
    /// Kafka error code, zero on success.
    pub error_code: i16,
    /// Nullable broker error message.
    pub error_message: Option<String>,
    /// Durability reading. Decode sets [`RaftVoterAcknowledgement::Committed`].
    /// The Admin local-append path overwrites a successful result.
    pub acknowledgement: RaftVoterAcknowledgement,
}

fn add_raft_voter_version(version: i16) -> Result<()> {
    if !(0..=1).contains(&version) {
        return Err(Error::Unsupported("AddRaftVoter supports v0 and v1".into()));
    }
    Ok(())
}

fn add_raft_voter_bool<B: Buf>(buf: &mut B) -> Result<bool> {
    match buf::get_i8(buf)? {
        0 => Ok(false),
        1 => Ok(true),
        _ => Err(Error::protocol("invalid AddRaftVoter AckWhenCommitted")),
    }
}

/// Encode AddRaftVoter v0 or v1. Semantic endpoint/identity validation belongs
/// to the high-level Admin API. v0 omits `AckWhenCommitted` and refuses false.
pub fn encode_add_raft_voter_request(
    buf: &mut BytesMut,
    version: i16,
    req: &AddRaftVoterRequest,
) -> Result<()> {
    add_raft_voter_version(version)?;
    if version < 1 && !req.ack_when_committed {
        return Err(Error::Unsupported(
            "AddRaftVoter local-append acknowledgement requires v1".into(),
        ));
    }
    buf::put_string(buf, true, req.cluster_id.as_deref())?;
    buf.put_i32(req.timeout_ms);
    buf.put_i32(req.voter_id);
    buf.extend_from_slice(&req.voter_directory_id);
    buf::put_array_len(buf, true, Some(req.listeners.len()))?;
    for endpoint in &req.listeners {
        buf::put_string(buf, true, Some(&endpoint.listener))?;
        buf::put_string(buf, true, Some(&endpoint.host))?;
        buf.put_u16(endpoint.port);
        buf::put_empty_tagged_fields(buf);
    }
    if version >= 1 {
        buf.put_i8(i8::from(req.ack_when_committed));
    }
    buf::put_empty_tagged_fields(buf);
    Ok(())
}

/// Decode AddRaftVoter v0 or v1, rejecting null required fields and skipping unknown tags.
///
/// v0 sets `ack_when_committed` to the schema default, true. A v0 body is not
/// a valid v1 body: its tagged-field byte is not `AckWhenCommitted`.
pub fn decode_add_raft_voter_request<B: Buf>(
    buf: &mut B,
    version: i16,
) -> Result<AddRaftVoterRequest> {
    add_raft_voter_version(version)?;
    let cluster_id = buf::get_string(buf, true)?;
    let timeout_ms = buf::get_i32(buf)?;
    let voter_id = buf::get_i32(buf)?;
    let voter_directory_id = buf::get_uuid(buf)?;
    let count =
        buf::get_array_len(buf, true)?.ok_or_else(|| Error::protocol("null voter listeners"))?;
    let mut listeners = Vec::with_capacity(count);
    for _ in 0..count {
        let listener = buf::get_string(buf, true)?
            .ok_or_else(|| Error::protocol("null voter listener name"))?;
        let host = buf::get_string(buf, true)?
            .ok_or_else(|| Error::protocol("null voter listener host"))?;
        buf::need(buf, 2)?;
        let port = buf.get_u16();
        buf::skip_tagged_fields(buf)?;
        listeners.push(RaftVoterEndpoint {
            listener,
            host,
            port,
        });
    }
    let ack_when_committed = if version >= 1 {
        add_raft_voter_bool(buf)?
    } else {
        true
    };
    buf::skip_tagged_fields(buf)?;
    Ok(AddRaftVoterRequest {
        cluster_id,
        timeout_ms,
        voter_id,
        voter_directory_id,
        listeners,
        ack_when_committed,
    })
}

/// Encode AddRaftVoter v0 or v1 response. The acknowledgement label is not written.
pub fn encode_add_raft_voter_response(
    buf: &mut BytesMut,
    version: i16,
    resp: &AddRaftVoterResponse,
) -> Result<()> {
    add_raft_voter_version(version)?;
    buf.put_i32(resp.throttle_time_ms);
    buf.put_i16(resp.error_code);
    buf::put_string(buf, true, resp.error_message.as_deref())?;
    buf::put_empty_tagged_fields(buf);
    Ok(())
}

/// Decode AddRaftVoter v0 or v1 response, retaining errors and throttle time.
///
/// v0 and v1 response bodies have the same fields. The decoded
/// acknowledgement is always [`RaftVoterAcknowledgement::Committed`].
pub fn decode_add_raft_voter_response<B: Buf>(
    buf: &mut B,
    version: i16,
) -> Result<AddRaftVoterResponse> {
    add_raft_voter_version(version)?;
    let throttle_time_ms = buf::get_i32(buf)?;
    let error_code = buf::get_i16(buf)?;
    let error_message = buf::get_string(buf, true)?;
    buf::skip_tagged_fields(buf)?;
    Ok(AddRaftVoterResponse {
        throttle_time_ms,
        error_code,
        error_message,
        acknowledgement: RaftVoterAcknowledgement::Committed,
    })
}

/// RemoveRaftVoter (api 81) v0 request (always flexible). The schema has no
/// TimeoutMs field; the high-level Admin deadline is enforced locally.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RemoveRaftVoterRequest {
    /// Optional expected cluster identity.
    pub cluster_id: Option<String>,
    /// Replica identity of the voter being removed.
    pub voter_id: i32,
    /// Directory identity, big-endian Kafka UUID bytes.
    pub voter_directory_id: [u8; 16],
}

/// RemoveRaftVoter v0 top-level result.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RemoveRaftVoterResponse {
    /// Broker-reported quota throttle interval.
    pub throttle_time_ms: i32,
    /// Kafka error code, zero on success.
    pub error_code: i16,
    /// Nullable broker error message.
    pub error_message: Option<String>,
}

fn remove_raft_voter_version(version: i16) -> Result<()> {
    if version != 0 {
        return Err(Error::Unsupported(
            "RemoveRaftVoter supports only v0".into(),
        ));
    }
    Ok(())
}

/// Encode RemoveRaftVoter v0, including nullable cluster identity.
pub fn encode_remove_raft_voter_request(
    buf: &mut BytesMut,
    version: i16,
    req: &RemoveRaftVoterRequest,
) -> Result<()> {
    remove_raft_voter_version(version)?;
    buf::put_string(buf, true, req.cluster_id.as_deref())?;
    buf.put_i32(req.voter_id);
    buf.extend_from_slice(&req.voter_directory_id);
    buf::put_empty_tagged_fields(buf);
    Ok(())
}

/// Decode RemoveRaftVoter v0, skipping unknown tagged fields.
pub fn decode_remove_raft_voter_request<B: Buf>(
    buf: &mut B,
    version: i16,
) -> Result<RemoveRaftVoterRequest> {
    remove_raft_voter_version(version)?;
    let cluster_id = buf::get_string(buf, true)?;
    let voter_id = buf::get_i32(buf)?;
    let voter_directory_id = buf::get_uuid(buf)?;
    buf::skip_tagged_fields(buf)?;
    Ok(RemoveRaftVoterRequest {
        cluster_id,
        voter_id,
        voter_directory_id,
    })
}

/// Encode RemoveRaftVoter v0 response.
pub fn encode_remove_raft_voter_response(
    buf: &mut BytesMut,
    version: i16,
    resp: &RemoveRaftVoterResponse,
) -> Result<()> {
    remove_raft_voter_version(version)?;
    buf.put_i32(resp.throttle_time_ms);
    buf.put_i16(resp.error_code);
    buf::put_string(buf, true, resp.error_message.as_deref())?;
    buf::put_empty_tagged_fields(buf);
    Ok(())
}

/// Decode RemoveRaftVoter v0 response, preserving errors and throttle time.
pub fn decode_remove_raft_voter_response<B: Buf>(
    buf: &mut B,
    version: i16,
) -> Result<RemoveRaftVoterResponse> {
    remove_raft_voter_version(version)?;
    let throttle_time_ms = buf::get_i32(buf)?;
    let error_code = buf::get_i16(buf)?;
    let error_message = buf::get_string(buf, true)?;
    buf::skip_tagged_fields(buf)?;
    Ok(RemoveRaftVoterResponse {
        throttle_time_ms,
        error_code,
        error_message,
    })
}

#[cfg(test)]
mod tests;
