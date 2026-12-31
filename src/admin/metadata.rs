//! Fetch and refresh cluster metadata.

use super::connection::startup_remaining;
use super::Admin;
use crate::error::{Error, Result};
use crate::protocol::api::{
    decode_metadata_response_into, encode_metadata_request_ref, encode_metadata_request_topics,
    MetadataRequestTopic,
};
use crate::protocol::api_keys::METADATA;
use bytes::BytesMut;
use std::sync::Arc;
use std::time::{Duration, Instant};

impl Admin {
    pub(super) async fn fetch_metadata_request_with(
        &mut self,
        topics: Option<&[MetadataRequestTopic]>,
        include_topic_authorized_operations: bool,
        timeout: Duration,
    ) -> Result<()> {
        let deadline = Instant::now().checked_add(timeout).ok_or(Error::Timeout)?;
        self.fetch_metadata_request_until(topics, include_topic_authorized_operations, deadline)
            .await
    }

    async fn fetch_metadata_request_until(
        &mut self,
        topics: Option<&[MetadataRequestTopic]>,
        include_topic_authorized_operations: bool,
        deadline: Instant,
    ) -> Result<()> {
        self.ensure_bootstrap(deadline).await?;
        let version = self.metadata_version;
        let mut encoded = BytesMut::new();
        encode_metadata_request_topics(
            &mut encoded,
            version,
            topics,
            version < 4 && topics.is_none(),
            include_topic_authorized_operations,
        )?;
        self.exchange_prepared_metadata(
            topics.is_some(),
            include_topic_authorized_operations,
            deadline,
            version,
            &encoded,
        )
        .await
    }

    /// Brokers and the controller, without downloading the topic list.
    ///
    /// Metadata v1+ empty topic array is that directory. v0 cannot say
    /// "no topics", so it still asks for every topic.
    pub(super) fn forget_controller(&mut self) {
        if let Ok(node) = self.cluster.controller() {
            self.controller_redial = Some(node);
        }
        self.cluster.invalidate_controller();
    }

    pub(super) async fn refresh_broker_directory(&mut self, deadline: Instant) -> Result<()> {
        let mut nodes = Vec::new();
        if let Some(node) = self.controller_redial.take() {
            nodes.push(node);
        }
        let dials = self.take_broker_dials(&nodes).await;
        if dials.is_empty() {
            return self.refresh_directory_metadata(deadline).await;
        }
        let opened =
            Self::dial_admin_nodes(self.cfg.clone(), Arc::clone(&self.stats), dials, deadline);
        let refreshed = self.refresh_directory_metadata(deadline);
        let (opened, refreshed) = tokio::join!(opened, refreshed);
        self.store_admin_dials(opened);
        refreshed
    }

    async fn refresh_directory_metadata(&mut self, deadline: Instant) -> Result<()> {
        if self.metadata_version == 0 {
            return self.refresh_metadata_until(None, deadline).await;
        }
        let topics: [&str; 0] = [];
        self.refresh_metadata_ref(Some(topics.as_slice()), deadline)
            .await
    }

    /// Refresh metadata using only the time still left on `deadline`.
    async fn refresh_metadata_until(
        &mut self,
        topics: Option<&[String]>,
        deadline: Instant,
    ) -> Result<()> {
        self.refresh_metadata_ref(topics, deadline).await
    }

    /// Refresh metadata for names the caller already holds.
    pub(super) async fn refresh_metadata_ref<T: AsRef<str> + Sync>(
        &mut self,
        topics: Option<&[T]>,
        deadline: Instant,
    ) -> Result<()> {
        let timeout = deadline.saturating_duration_since(Instant::now());
        if timeout.is_zero() {
            return Err(Error::Timeout);
        }
        let deadline = Instant::now().checked_add(timeout).ok_or(Error::Timeout)?;
        self.ensure_bootstrap(deadline).await?;
        let version = self.metadata_version;
        let mut encoded = BytesMut::new();
        encode_metadata_request_ref(
            &mut encoded,
            version,
            topics,
            version < 4 && topics.is_none(),
        )?;
        self.exchange_prepared_metadata(topics.is_some(), false, deadline, version, &encoded)
            .await
    }

    pub(super) async fn exchange_prepared_metadata(
        &mut self,
        topic_selection: bool,
        include_topic_authorized_operations: bool,
        deadline: Instant,
        version: i16,
        encoded: &[u8],
    ) -> Result<()> {
        if version == 0 && (topic_selection || include_topic_authorized_operations) {
            return Err(Error::Unsupported(
                "Metadata v0 cannot represent this Admin request".into(),
            ));
        }
        let mut body = self
            .roundtrip_bootstrap(
                METADATA,
                version,
                |buf| {
                    buf.extend_from_slice(encoded);
                    Ok(())
                },
                startup_remaining(deadline)?,
            )
            .await?;
        decode_metadata_response_into(&mut body, version, &mut self.metadata_image)?;
        self.metadata_image.check()?;
        self.cluster.apply_image(&self.metadata_image, version);
        Ok(())
    }
}
