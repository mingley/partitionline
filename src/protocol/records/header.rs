//! Record headers.

use super::display::write_java_byte_array;
use bytes::Bytes;
use std::fmt;

/// One Kafka record header (`RecordHeader`).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Header {
    /// Header key.
    pub key: String,
    /// Header value, or `None` when the wire value is null.
    pub value: Option<Bytes>,
}

impl Header {
    /// Header with a non-null value.
    pub fn new(key: impl Into<String>, value: impl Into<Bytes>) -> Self {
        Self {
            key: key.into(),
            value: Some(value.into()),
        }
    }

    /// Header with a null value (Java `RecordHeader(key, null)`).
    #[must_use]
    pub fn null(key: impl Into<String>) -> Self {
        Self {
            key: key.into(),
            value: None,
        }
    }

    /// Java `RecordHeader.key`.
    #[must_use]
    pub fn key(&self) -> &str {
        self.key.as_str()
    }

    /// Java `RecordHeader.value` (`None` is Java `null`).
    #[must_use]
    pub fn value(&self) -> Option<&[u8]> {
        self.value.as_deref()
    }

    /// Last header whose key is `key` (Java `Headers.lastHeader`).
    #[must_use]
    pub fn last_in<'a>(headers: &'a [Self], key: &str) -> Option<&'a Self> {
        headers.iter().rev().find(|h| h.key() == key)
    }

    /// Headers whose key is `key`, in insertion order (Java `Headers.headers(String)`).
    pub fn for_key<'a>(headers: &'a [Self], key: &'a str) -> impl Iterator<Item = &'a Self> + 'a {
        headers.iter().filter(move |h| h.key() == key)
    }
}

impl fmt::Display for Header {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "RecordHeader(key = {}, value = ", self.key())?;
        write_java_byte_array(f, self.value())?;
        f.write_str(")")
    }
}

#[cfg(test)]
mod tests;
