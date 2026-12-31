//! ApiVersions, Metadata, and Produce codecs.

mod api_versions;
mod metadata;
mod metadata_legacy;
mod nodes;
mod produce;
#[cfg(test)]
mod tests;

use crate::error::{Error, Result};

pub use api_versions::{
    decode_api_versions_handshake, decode_api_versions_request, decode_api_versions_response,
    decode_api_versions_response_with_metadata_limit, encode_api_versions_request,
    encode_api_versions_response, negotiate_api_versions, ApiVersion, ApiVersionsRequest,
    ApiVersionsResponse, FinalizedFeatureKey, SupportedFeatureKey,
};
pub use metadata::{
    decode_metadata_request, decode_metadata_request_topics, decode_metadata_response,
    encode_metadata_request, encode_metadata_request_topics,
    encode_metadata_request_topics_with_include_cluster_authorized_operations,
    encode_metadata_request_with, encode_metadata_response, MetadataRequest, MetadataRequestTopic,
    MetadataResponse, PartitionMetadata, TopicMetadata,
};
pub(crate) use metadata::{
    decode_metadata_response_into, encode_metadata_request_named, encode_metadata_request_ref,
    metadata_v0_names_ref,
};
pub(crate) use nodes::{
    compact_node_endpoints_len, decode_top_level_node_endpoints_with_budget,
    encode_top_level_node_endpoints, format_java_node, get_compact_node_endpoints,
    put_compact_node_endpoints,
};
pub use nodes::{Broker, NodeEndpoint};
pub(crate) use produce::{decode_produce_acks_into, ProduceAck};
pub use produce::{
    decode_produce_request, decode_produce_request_with_topic_ids, decode_produce_response,
    decode_produce_response_with_topic_ids, encode_produce_request,
    encode_produce_request_with_topic_ids, encode_produce_response,
    encode_produce_response_with_endpoints, encode_produce_response_with_throttle,
    encode_produce_response_with_topic_ids, DecodedProduceRequestWithTopicIds,
    DecodedProduceResponseWithTopicIds, ProducePartitionData, ProducePartitionResponse,
    ProduceRecordError, ProduceRequest, ProduceResponse, ProduceTopicData,
};

fn reserve_additional<T>(items: &mut Vec<T>, additional: usize) -> Result<()> {
    // Declared collection counts are untrusted; allocate an initial chunk and
    // grow as actual elements are decoded.
    let initial = additional.min(256);
    let need = items.len().saturating_add(initial);
    if items.capacity() < need {
        items
            .try_reserve_exact(initial)
            .map_err(|_| Error::protocol("produce response reserve"))?;
    }
    Ok(())
}
