//! Schema Registry lookups and Confluent wire format for Kafka messages.
//!
//! **You bring the serializer.** This crate adds the header, finds schemas and
//! enforces limits. It works with any Kafka client.
//!
//! ```
//! use partitionline_schema::{decode, encode};
//!
//! let framed = encode(42, b"payload");
//! let message = decode(&framed).unwrap();
//! assert_eq!(message.schema_id, 42);
//! assert_eq!(message.payload, b"payload");
//! ```
//!
//! | Module | Feature | Use it to |
//! |---|---|---|
//! | `registry` | `registry` (default) | Look up schemas. Read only. |
//! | [`protobuf`] | always on | Frame Protobuf messages |
//! | `avro` | `avro` | Connect an Avro library |
//! | `json_schema` | `json-schema` | Connect a JSON Schema validator |

#![forbid(unsafe_code)]
#![deny(missing_docs)]

#[cfg(feature = "avro")]
pub mod avro;
#[cfg(feature = "json-schema")]
pub mod json_schema;
pub mod protobuf;
#[cfg(feature = "registry")]
pub mod registry;
mod wire;

pub use wire::{decode, encode, DecodeError, WireMessage, MAGIC};
