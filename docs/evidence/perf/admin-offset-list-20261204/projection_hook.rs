#[doc(hidden)]
pub async fn local_measured_committed_projection(
    fetched: &mut [protocol::group::FetchedOffsetTopic],
    stage_only: bool,
) -> Result<(usize, Vec<(TopicPartition, OffsetAndMetadata)>)> {
    let entries = group::committed_offset_map_cooperative(fetched).await?;
    if stage_only {
        return Ok((
            entries.values().map(std::collections::HashMap::len).sum(),
            Vec::new(),
        ));
    }
    let rows = group::committed_offset_pairs_cooperative(entries).await;
    Ok((rows.len(), rows))
}
