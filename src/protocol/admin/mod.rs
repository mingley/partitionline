//! Admin Kafka protocol codecs: CreateTopics, DeleteTopics, DescribeConfigs,
//! UpdateFeatures, AlterUserScramCredentials, DescribeUserScramCredentials,
//! AlterClientQuotas, DescribeClientQuotas, DescribeProducers,
//! AllocateProducerIds, DescribeTransactions, ListTransactions,
//! UnregisterBroker, ConsumerGroupDescribe, DescribeGroups, ListGroups,
//! DeleteGroups, ShareGroupDescribe, DescribeShareGroupOffsets,
//! AlterShareGroupOffsets, DeleteShareGroupOffsets,
//! DescribeTopicPartitions, ListConfigResources,
//! GetTelemetrySubscriptions, PushTelemetry, AssignReplicasToDirs,
//! AlterReplicaLogDirs, DescribeLogDirs, CreateDelegationToken,
//! RenewDelegationToken, ExpireDelegationToken, DescribeDelegationToken,
//! ElectLeaders, DescribeQuorum.
//!
//! ACL codecs live in [`crate::protocol::acl`].

mod cluster;
mod configs;
mod consumer_groups;
mod delegation_tokens;
mod delete_records;
mod elections;
mod features;
mod groups;
mod log_dirs;
mod producers;
mod quorum;
mod quotas;
mod raft_voters;
mod reassignments;
mod scram;
mod share_group_offsets;
mod share_groups;
mod telemetry;
mod topic_partitions;
mod topics;
mod transactions;

pub use cluster::*;
pub use configs::*;
pub use consumer_groups::*;
pub use delegation_tokens::*;
pub use delete_records::*;
pub use elections::*;
pub use features::*;
pub use groups::*;
pub use log_dirs::*;
pub use producers::*;
pub use quorum::*;
pub use quotas::*;
pub use raft_voters::*;
pub use reassignments::*;
pub use scram::*;
pub use share_group_offsets::*;
pub use share_groups::*;
pub use telemetry::*;
pub use topic_partitions::*;
pub use topics::*;
pub use transactions::*;

use std::fmt;

use bytes::{Buf, BufMut, BytesMut};

use super::buf;
use crate::error::{Error, Result};

fn write_java_nullable_str(f: &mut fmt::Formatter<'_>, s: Option<&str>) -> fmt::Result {
    match s {
        Some(s) => f.write_str(s),
        None => f.write_str("null"),
    }
}

fn write_java_bracket_list<T: fmt::Display>(
    f: &mut fmt::Formatter<'_>,
    items: &[T],
) -> fmt::Result {
    f.write_str("[")?;
    for (i, item) in items.iter().enumerate() {
        if i > 0 {
            f.write_str(", ")?;
        }
        write!(f, "{item}")?;
    }
    f.write_str("]")
}

/// Java `Double.toString` for quota `toString` values.
fn write_java_double(f: &mut fmt::Formatter<'_>, v: f64) -> fmt::Result {
    if v.is_nan() {
        return f.write_str("NaN");
    }
    if v == f64::INFINITY {
        return f.write_str("Infinity");
    }
    if v == f64::NEG_INFINITY {
        return f.write_str("-Infinity");
    }
    write!(f, "{v:?}")
}

/// Java `OptionalInt.toString`.
fn write_java_optional_int(f: &mut fmt::Formatter<'_>, v: Option<i32>) -> fmt::Result {
    match v {
        Some(n) => write!(f, "OptionalInt[{n}]"),
        None => f.write_str("OptionalInt.empty"),
    }
}

/// Java `OptionalLong.toString`.
fn write_java_optional_long(f: &mut fmt::Formatter<'_>, v: Option<i64>) -> fmt::Result {
    match v {
        Some(n) => write!(f, "OptionalLong[{n}]"),
        None => f.write_str("OptionalLong.empty"),
    }
}

/// Java `ClientQuotaEntity.toString` for one or more type/name pairs.
fn write_java_client_quota_entity(
    f: &mut fmt::Formatter<'_>,
    entities: &[ClientQuotaEntity],
) -> fmt::Result {
    f.write_str("ClientQuotaEntity(entries={")?;
    for (i, entity) in entities.iter().enumerate() {
        if i > 0 {
            f.write_str(", ")?;
        }
        write!(f, "{}=", entity.entity_type)?;
        match entity.name.as_deref() {
            Some(name) => f.write_str(name)?,
            None => f.write_str("null")?,
        }
    }
    f.write_str("})")
}

fn put_i32_array(buf: &mut BytesMut, flexible: bool, items: &[i32]) -> crate::error::Result<()> {
    buf::put_array_len(buf, flexible, Some(items.len()))?;
    for v in items {
        buf.put_i32(*v);
    }
    Ok(())
}

// Peer-declared counts are only checked against remaining wire bytes. Limit
// the initial reservation until elements have actually been decoded. This is
// not a limit on the final response size or on aggregate process memory.
fn response_vec<T>(count: usize) -> Vec<T> {
    const INITIAL_RESPONSE_BYTES: usize = 16 * 1024;
    let element_size = std::mem::size_of::<T>().max(1);
    let initial_items = (INITIAL_RESPONSE_BYTES / element_size).max(1);
    Vec::with_capacity(count.min(initial_items))
}

fn get_i32_array<B: Buf>(buf: &mut B, flexible: bool) -> Result<Vec<i32>> {
    let n = buf::get_array_len(buf, flexible)?.unwrap_or(0);
    let mut out = Vec::with_capacity(n);
    for _ in 0..n {
        out.push(buf::get_i32(buf)?);
    }
    Ok(out)
}

fn get_string_array<B: Buf>(buf: &mut B, flexible: bool) -> Result<Option<Vec<String>>> {
    let n = buf::get_array_len(buf, flexible)?;
    let Some(n) = n else {
        return Ok(None);
    };
    let mut out = Vec::with_capacity(n);
    for _ in 0..n {
        out.push(
            buf::get_string(buf, flexible)?
                .ok_or_else(|| Error::protocol("null string in array"))?,
        );
    }
    Ok(Some(out))
}

fn put_string_array(
    buf: &mut BytesMut,
    flexible: bool,
    items: Option<&[String]>,
) -> crate::error::Result<()> {
    match items {
        None => buf::put_array_len(buf, flexible, None)?,
        Some(items) => {
            buf::put_array_len(buf, flexible, Some(items.len()))?;
            for s in items {
                buf::put_string(buf, flexible, Some(s))?;
            }
        }
    }
    Ok(())
}
