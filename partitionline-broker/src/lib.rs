//! Parts for building a Kafka broker in Rust. **Experimental: not for
//! production.**
//!
//! To run the ready-made single-node server, use the `operator` binary. See the
//! [operations guide].
//!
//! | To do this | Start with |
//! |---|---|
//! | Accept connections and limit them | [`transport`] |
//! | Serve metadata, topics, Produce and Fetch | [`metadata`], [`produce`], [`fetch`] |
//! | Store records | [`journal`], [`partition`], [`segments`], [`retention`], [`compaction`] |
//! | Agree on metadata between nodes | [`raft`], [`metadata_quorum`], [`controller`] |
//! | Copy records between nodes | [`replication`], [`high_watermark`], [`recovery`] |
//! | Coordinate groups and transactions | [`groups`], [`share_state`], [`transactions`], [`idempotence`] |
//! | Authenticate and authorize | [`security`] |
//!
//! The server uses only some of these. APIs here can change in any version.
//!
//! [operations guide]: https://github.com/mingley/partitionline/blob/main/docs/broker-operations.md

pub mod admin;
mod batch;
pub mod catalog;
pub mod compaction;
pub mod configs;
pub mod controller;
mod crc;
pub mod fetch;
pub mod groups;
pub mod high_watermark;
pub mod idempotence;
pub mod journal;
pub mod metadata;
pub mod metadata_quorum;
pub mod metrics;
pub mod partition;
pub mod produce;
pub mod protocol;
pub mod quotas;
pub mod raft;
pub mod records;
pub mod recovery;
pub mod replication;
pub mod retention;
pub mod segments;
pub mod share_delivery;
pub mod share_state;
pub mod tiered;
pub mod transactions;
pub mod transport;

#[cfg(feature = "codecs")]
pub mod codecs;

pub mod security;
