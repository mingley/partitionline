//! Transaction markers and other control records.

use super::record::Record;
use crate::error::{Error, Result};
use std::fmt;

fn be_i16_at(buf: &[u8], offset: usize) -> Result<i16> {
    let b0 = buf
        .get(offset)
        .copied()
        .ok_or_else(|| Error::protocol("short control record"))?;
    let b1 = buf
        .get(offset.saturating_add(1))
        .copied()
        .ok_or_else(|| Error::protocol("short control record"))?;
    Ok(i16::from_be_bytes([b0, b1]))
}

fn be_i32_at(buf: &[u8], offset: usize) -> Result<i32> {
    let b0 = buf
        .get(offset)
        .copied()
        .ok_or_else(|| Error::protocol("short control record"))?;
    let b1 = buf
        .get(offset.saturating_add(1))
        .copied()
        .ok_or_else(|| Error::protocol("short control record"))?;
    let b2 = buf
        .get(offset.saturating_add(2))
        .copied()
        .ok_or_else(|| Error::protocol("short control record"))?;
    let b3 = buf
        .get(offset.saturating_add(3))
        .copied()
        .ok_or_else(|| Error::protocol("short control record"))?;
    Ok(i32::from_be_bytes([b0, b1, b2, b3]))
}

/// Java `ControlRecordType` (control-record key `type`).
///
/// [`std::fmt::Display`] is Java `ControlRecordType.toString` (`ABORT` / `COMMIT` /
/// `LEADER_CHANGE` / `SNAPSHOT_HEADER` / `SNAPSHOT_FOOTER` / `KRAFT_VERSION` /
/// `KRAFT_VOTERS` / `UNKNOWN`).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum ControlRecordType {
    /// Java `ABORT` (`type` 0).
    Abort,
    /// Java `COMMIT` (`type` 1).
    Commit,
    /// Java `LEADER_CHANGE` (`type` 2).
    LeaderChange,
    /// Java `SNAPSHOT_HEADER` (`type` 3).
    SnapshotHeader,
    /// Java `SNAPSHOT_FOOTER` (`type` 4).
    SnapshotFooter,
    /// Java `KRAFT_VERSION` (`type` 5).
    KraftVersion,
    /// Java `KRAFT_VOTERS` (`type` 6).
    KraftVoters,
    /// Java `UNKNOWN` (`type` -1).
    Unknown,
}

impl ControlRecordType {
    /// Java `ControlRecordType.CURRENT_CONTROL_RECORD_KEY_VERSION` (package-private).
    const CURRENT_CONTROL_RECORD_KEY_VERSION: i16 = 0;
    /// Java `ControlRecordType.CURRENT_CONTROL_RECORD_KEY_SIZE` (package-private).
    const CURRENT_CONTROL_RECORD_KEY_SIZE: usize = 4;

    /// Java `ControlRecordType.type`.
    #[must_use]
    pub const fn type_id(self) -> i16 {
        match self {
            Self::Abort => 0,
            Self::Commit => 1,
            Self::LeaderChange => 2,
            Self::SnapshotHeader => 3,
            Self::SnapshotFooter => 4,
            Self::KraftVersion => 5,
            Self::KraftVoters => 6,
            Self::Unknown => -1,
        }
    }

    /// Java `ControlRecordType.fromTypeId`. Unknown ids are [`Self::Unknown`].
    #[must_use]
    pub const fn from_type_id(type_id: i16) -> Self {
        match type_id {
            0 => Self::Abort,
            1 => Self::Commit,
            2 => Self::LeaderChange,
            3 => Self::SnapshotHeader,
            4 => Self::SnapshotFooter,
            5 => Self::KraftVersion,
            6 => Self::KraftVoters,
            _ => Self::Unknown,
        }
    }

    /// Java `ControlRecordType.toString`.
    #[must_use]
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Abort => "ABORT",
            Self::Commit => "COMMIT",
            Self::LeaderChange => "LEADER_CHANGE",
            Self::SnapshotHeader => "SNAPSHOT_HEADER",
            Self::SnapshotFooter => "SNAPSHOT_FOOTER",
            Self::KraftVersion => "KRAFT_VERSION",
            Self::KraftVoters => "KRAFT_VOTERS",
            Self::Unknown => "UNKNOWN",
        }
    }

    /// Java `ControlRecordType.parseTypeId`.
    pub fn parse_type_id(key: &[u8]) -> Result<i16> {
        if key.len() < Self::CURRENT_CONTROL_RECORD_KEY_SIZE {
            return Err(Error::protocol(format!(
                "Invalid value size found for end control record key. Must have at least {} bytes, but found only {}",
                Self::CURRENT_CONTROL_RECORD_KEY_SIZE,
                key.len()
            )));
        }
        let version = be_i16_at(key, 0)?;
        if version < 0 {
            return Err(Error::protocol(format!(
                "Invalid version found for control record: {version}. May indicate data corruption"
            )));
        }
        be_i16_at(key, 2)
    }

    /// Java `ControlRecordType.parse`.
    pub fn parse(key: &[u8]) -> Result<Self> {
        Ok(Self::from_type_id(Self::parse_type_id(key)?))
    }

    /// Java `ControlRecordType.recordKey` (version 0 key bytes). [`Self::Unknown`]
    /// cannot be serialized.
    pub fn record_key(self) -> Result<[u8; 4]> {
        if matches!(self, Self::Unknown) {
            return Err(Error::protocol(
                "Cannot serialize UNKNOWN control record type",
            ));
        }
        let tid = self.type_id().to_be_bytes();
        let hi = tid.first().copied().unwrap_or(0);
        let lo = tid.get(1).copied().unwrap_or(0);
        let ver = Self::CURRENT_CONTROL_RECORD_KEY_VERSION.to_be_bytes();
        let vh = ver.first().copied().unwrap_or(0);
        let vl = ver.get(1).copied().unwrap_or(0);
        Ok([vh, vl, hi, lo])
    }
}

impl fmt::Display for ControlRecordType {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(self.as_str())
    }
}

/// Java `EndTransactionMarker` (COMMIT/ABORT control record value).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub struct EndTransactionMarker {
    pub(super) control_type: ControlRecordType,
    coordinator_epoch: i32,
}

impl EndTransactionMarker {
    /// Java `EndTransactionMarker.CURRENT_END_TXN_MARKER_VERSION` (package-private).
    const CURRENT_END_TXN_MARKER_VERSION: i16 = 0;
    /// Java `EndTransactionMarker.CURRENT_END_TXN_MARKER_VALUE_SIZE` (package-private).
    const CURRENT_END_TXN_MARKER_VALUE_SIZE: usize = 6;

    /// Java `EndTransactionMarker(ControlRecordType, int)`. Only
    /// [`ControlRecordType::Commit`] and [`ControlRecordType::Abort`] are valid.
    pub fn new(control_type: ControlRecordType, coordinator_epoch: i32) -> Result<Self> {
        Self::ensure_transaction_marker_control_type(control_type)?;
        Ok(Self {
            control_type,
            coordinator_epoch,
        })
    }

    /// Java `EndTransactionMarker.coordinatorEpoch`.
    #[must_use]
    pub fn coordinator_epoch(self) -> i32 {
        self.coordinator_epoch
    }

    /// Java `EndTransactionMarker.controlType`.
    #[must_use]
    pub fn control_type(self) -> ControlRecordType {
        self.control_type
    }

    /// Java `EndTransactionMarker.serializeValue`.
    #[must_use]
    pub fn serialize_value(self) -> [u8; 6] {
        let epoch = self.coordinator_epoch.to_be_bytes();
        let ver = Self::CURRENT_END_TXN_MARKER_VERSION.to_be_bytes();
        [
            ver.first().copied().unwrap_or(0),
            ver.get(1).copied().unwrap_or(0),
            epoch.first().copied().unwrap_or(0),
            epoch.get(1).copied().unwrap_or(0),
            epoch.get(2).copied().unwrap_or(0),
            epoch.get(3).copied().unwrap_or(0),
        ]
    }

    /// Java `EndTransactionMarker.deserialize`.
    pub fn deserialize(record: &Record) -> Result<Self> {
        let key = record
            .key
            .as_deref()
            .ok_or_else(|| Error::protocol("end transaction marker key is null"))?;
        let value = record
            .value
            .as_deref()
            .ok_or_else(|| Error::protocol("end transaction marker value is null"))?;
        let control_type = ControlRecordType::parse(key)?;
        Self::deserialize_value(control_type, value)
    }

    fn ensure_transaction_marker_control_type(control_type: ControlRecordType) -> Result<()> {
        if matches!(
            control_type,
            ControlRecordType::Commit | ControlRecordType::Abort
        ) {
            Ok(())
        } else {
            Err(Error::protocol(format!(
                "Invalid control record type for end transaction marker{control_type}"
            )))
        }
    }

    fn deserialize_value(control_type: ControlRecordType, value: &[u8]) -> Result<Self> {
        Self::ensure_transaction_marker_control_type(control_type)?;
        if value.len() < Self::CURRENT_END_TXN_MARKER_VALUE_SIZE {
            return Err(Error::protocol(format!(
                "Invalid value size found for end transaction marker. Must have at least {} bytes, but found only {}",
                Self::CURRENT_END_TXN_MARKER_VALUE_SIZE,
                value.len()
            )));
        }
        let version = be_i16_at(value, 0)?;
        if version < 0 {
            return Err(Error::protocol(format!(
                "Invalid version found for end transaction marker: {version}. May indicate data corruption"
            )));
        }
        let coordinator_epoch = be_i32_at(value, 2)?;
        Ok(Self {
            control_type,
            coordinator_epoch,
        })
    }
}

#[cfg(test)]
mod tests;
