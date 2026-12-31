//! Request versions and coordinator error codes.

use super::coordinator::peek_error_code;
use crate::error::{Error, Result};
use crate::protocol::api_keys::{OFFSET_COMMIT, OFFSET_FETCH};
use crate::protocol::group::{decode_offset_commit_response, decode_offset_fetch_response};

pub(super) fn spoken_offset_fetch(version: i16) -> Result<i16> {
    if (1..=9).contains(&version) {
        Ok(version)
    } else {
        Err(Error::Unsupported(
            "broker does not support OffsetFetch v1-9".into(),
        ))
    }
}

pub(super) fn spoken_offset_commit(version: i16) -> Result<i16> {
    if (2..=9).contains(&version) {
        Ok(version)
    } else {
        Err(Error::Unsupported(
            "broker does not support OffsetCommit v2-9".into(),
        ))
    }
}

pub(super) fn spoken_join_group(version: i16) -> Result<i16> {
    if (2..=9).contains(&version) {
        Ok(version)
    } else {
        Err(Error::Unsupported(
            "broker does not support JoinGroup v2-9".into(),
        ))
    }
}

pub(super) fn spoken_sync_group(version: i16) -> Result<i16> {
    if (0..=5).contains(&version) {
        Ok(version)
    } else {
        Err(Error::Unsupported(
            "broker does not support SyncGroup v0-5".into(),
        ))
    }
}

pub(super) fn spoken_heartbeat(version: i16) -> Result<i16> {
    if (0..=4).contains(&version) {
        Ok(version)
    } else {
        Err(Error::Unsupported(
            "broker does not support Heartbeat v0-4".into(),
        ))
    }
}

pub(super) fn spoken_leave_group(version: i16) -> Result<i16> {
    if (0..=5).contains(&version) {
        Ok(version)
    } else {
        Err(Error::Unsupported(
            "broker does not support LeaveGroup v0-5".into(),
        ))
    }
}

pub(super) fn spoken_consumer_group_heartbeat(version: i16) -> Result<i16> {
    if (0..=1).contains(&version) {
        Ok(version)
    } else {
        Err(Error::Unsupported(
            "broker does not support ConsumerGroupHeartbeat v0-1".into(),
        ))
    }
}

/// OffsetCommit / OffsetFetch put coordinator errors on each partition (and
/// OffsetFetch also at the tail). Bytes 4–5 are the topic-array length, so a
/// throttle-then-i16 peek misses 14/15/16 and treats a recoverable code as fatal.
pub(super) fn offset_commit_error(version: i16, body: &[u8]) -> Option<i16> {
    match decode_offset_commit_response(&mut { body }, version) {
        Ok(0) => None,
        Ok(code) => Some(code),
        Err(_) => None,
    }
}

pub(super) fn offset_fetch_error(version: i16, body: &[u8]) -> Option<i16> {
    match decode_offset_fetch_response(&mut { body }, version) {
        Err(Error::Broker { code, .. }) => Some(code),
        Ok(topics) => topics
            .iter()
            .flat_map(|topic| topic.partitions.iter())
            .map(|partition| partition.error_code)
            .find(|code| *code != 0),
        Err(_) => None,
    }
}

pub(super) fn coordinator_error(api_key: i16, api_version: i16, body: &[u8]) -> Option<i16> {
    match api_key {
        OFFSET_COMMIT => match decode_offset_commit_response(&mut { body }, api_version) {
            Ok(0) => None,
            Ok(code) => Some(code),
            Err(_) => None,
        },
        OFFSET_FETCH => match decode_offset_fetch_response(&mut { body }, api_version) {
            Err(Error::Broker { code, .. }) => Some(code),
            Ok(topics) => topics
                .iter()
                .flat_map(|t| t.partitions.iter())
                .map(|p| p.error_code)
                .find(|code| *code != 0),
            Err(_) => None,
        },
        _ => peek_error_code(body),
    }
}

#[cfg(test)]
mod tests;
