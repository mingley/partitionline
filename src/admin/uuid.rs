//! Kafka UUIDs.

use crate::error::{Error, Result};
use std::cmp::Ordering;
use std::fmt;

/// Kafka `org.apache.kafka.common.Uuid` (16 bytes; `toString` is base64url).
///
/// Wire TopicId / ClientInstanceId stay `[u8; 16]`. [`Self::from_string`] /
/// [`std::fmt::Display`] match Java `fromString` / `toString` (`URL_SAFE` without
/// padding). [`Self::random_uuid`] is Java `randomUuid`. Kafka 4.1 Raft
/// voter APIs are not spoken.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub struct Uuid([u8; 16]);

impl Uuid {
    /// Java `Uuid.ZERO_UUID` (`0, 0`).
    pub const ZERO: Self = Self([0; 16]);

    /// Java `Uuid.ZERO_UUID` ([`Self::ZERO`]).
    pub const ZERO_UUID: Self = Self::ZERO;

    /// Java `Uuid.ONE_UUID` (`0, 1`). Also [`Self::METADATA_TOPIC_ID`].
    pub const ONE: Self = Self([0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 1]);

    /// Java `Uuid.ONE_UUID` ([`Self::ONE`]).
    pub const ONE_UUID: Self = Self::ONE;

    /// Java `Uuid.METADATA_TOPIC_ID` (KRaft metadata topic).
    pub const METADATA_TOPIC_ID: Self = Self::ONE;

    /// Java `Uuid.RESERVED` (`ZERO_UUID`, `ONE_UUID` / `METADATA_TOPIC_ID`).
    ///
    /// [`Self::random_uuid`] never returns these.
    pub const RESERVED: [Self; 2] = [Self::ZERO, Self::ONE];

    /// Wrap a 16-byte Kafka UUID (big-endian most then least).
    #[must_use]
    pub const fn from_bytes(bytes: [u8; 16]) -> Self {
        Self(bytes)
    }

    /// 16-byte Kafka UUID.
    #[must_use]
    pub const fn to_bytes(self) -> [u8; 16] {
        self.0
    }

    /// 16-byte Kafka UUID.
    #[must_use]
    pub const fn as_bytes(&self) -> &[u8; 16] {
        &self.0
    }

    /// Java `Uuid(long, long)` (`mostSignificantBits`, `leastSignificantBits`).
    #[must_use]
    pub fn from_parts(most: i64, least: i64) -> Self {
        let mut bytes = [0u8; 16];
        if let Some(hi) = bytes.first_chunk_mut::<8>() {
            *hi = most.to_be_bytes();
        }
        if let Some(lo) = bytes.last_chunk_mut::<8>() {
            *lo = least.to_be_bytes();
        }
        Self(bytes)
    }

    /// Java `getMostSignificantBits`.
    #[must_use]
    pub fn most_significant_bits(self) -> i64 {
        match self.0.first_chunk::<8>() {
            Some(hi) => i64::from_be_bytes(*hi),
            None => 0,
        }
    }

    /// Java `getLeastSignificantBits`.
    #[must_use]
    pub fn least_significant_bits(self) -> i64 {
        match self.0.last_chunk::<8>() {
            Some(lo) => i64::from_be_bytes(*lo),
            None => 0,
        }
    }

    /// Java `Uuid.fromString` (base64url; optional padding).
    pub fn from_string(s: &str) -> Result<Self> {
        if s.len() > 24 {
            let prefix = s.get(..24).unwrap_or(s);
            return Err(Error::protocol(format!(
                "Input string with prefix `{prefix}` is too long to be decoded as a base64 UUID"
            )));
        }
        let decoded =
            match base64::Engine::decode(&base64::engine::general_purpose::URL_SAFE_NO_PAD, s) {
                Ok(b) => b,
                Err(_) => base64::Engine::decode(&base64::engine::general_purpose::URL_SAFE, s)
                    .map_err(|_| {
                        Error::protocol(format!("Uuid string `{s}` is not a base64url UUID"))
                    })?,
            };
        let n = decoded.len();
        let bytes = <[u8; 16]>::try_from(decoded).map_err(|_| {
            Error::protocol(format!(
                "Input string `{s}` decoded as {n} bytes, which is not equal to the expected 16 bytes of a base64-encoded UUID"
            ))
        })?;
        Ok(Self(bytes))
    }

    /// Java `Uuid.randomUuid` (RFC 4122 variant 2 version 4).
    ///
    /// Never returns [`Self::ZERO`], [`Self::ONE`] /
    /// [`Self::METADATA_TOPIC_ID`], or a UUID whose [`std::fmt::Display`]
    /// (base64url) starts with `-`.
    #[must_use]
    pub fn random_uuid() -> Self {
        loop {
            let uuid = Self::new_type4_uuid();
            if Self::RESERVED.contains(&uuid) || uuid.to_string().starts_with('-') {
                continue;
            }
            return uuid;
        }
    }

    fn new_type4_uuid() -> Self {
        let mut bytes = [0u8; 16];
        loop {
            if getrandom::fill(&mut bytes).is_ok() {
                break;
            }
        }
        if let Some(b6) = bytes.get_mut(6) {
            *b6 = (*b6 & 0x0f) | 0x40;
        }
        if let Some(b8) = bytes.get_mut(8) {
            *b8 = (*b8 & 0x3f) | 0x80;
        }
        Self(bytes)
    }
}

impl fmt::Display for Uuid {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(&base64::Engine::encode(
            &base64::engine::general_purpose::URL_SAFE_NO_PAD,
            self.0.as_slice(),
        ))
    }
}

impl From<[u8; 16]> for Uuid {
    fn from(bytes: [u8; 16]) -> Self {
        Self(bytes)
    }
}

impl From<Uuid> for [u8; 16] {
    fn from(id: Uuid) -> Self {
        id.0
    }
}

impl std::str::FromStr for Uuid {
    type Err = Error;

    fn from_str(s: &str) -> Result<Self> {
        Self::from_string(s)
    }
}

impl PartialOrd for Uuid {
    fn partial_cmp(&self, other: &Self) -> Option<Ordering> {
        Some(self.cmp(other))
    }
}

impl Ord for Uuid {
    fn cmp(&self, other: &Self) -> Ordering {
        // Java `Uuid.compareTo` compares the two longs as signed values.
        self.most_significant_bits()
            .cmp(&other.most_significant_bits())
            .then(
                self.least_significant_bits()
                    .cmp(&other.least_significant_bits()),
            )
    }
}

#[cfg(test)]
mod tests;
