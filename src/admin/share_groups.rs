//! Share groups and their offsets.

use super::coordinators::borrowed_ids;
use super::Admin;
use crate::error::{Error, Result};
use crate::protocol::admin::{
    decode_alter_share_group_offsets_response, decode_delete_share_group_offsets_response,
    decode_describe_share_group_offsets_response_versioned, decode_share_group_describe_response,
    encode_alter_share_group_offsets_request, encode_delete_share_group_offsets_request,
    encode_describe_share_group_offsets_request_refs, encode_share_group_describe_ids,
    AlterShareGroupOffsetsTopic, AlteredShareGroupOffsets, DeleteShareGroupOffsetsTopic,
    DeletedShareGroupOffsets, DescribeShareGroupOffsetsGroup, DescribedShareGroup,
    DescribedShareGroupOffsets, DescribedShareGroupOffsetsWithLag,
};
use crate::protocol::api_keys::{
    ALTER_SHARE_GROUP_OFFSETS, DELETE_SHARE_GROUP_OFFSETS, DESCRIBE_SHARE_GROUP_OFFSETS,
    SHARE_GROUP_DESCRIBE,
};
use crate::protocol::group::COORDINATOR_GROUP;
use std::time::{Duration, Instant};

impl Admin {
    /// Describe KIP-932 share groups (ShareGroupDescribe api 77).
    ///
    /// Sent to the group coordinator. Request and response fields are identical.
    /// This crate speaks 0–1. SHARE (`key_type=2`) is the FindCoordinator v6
    /// share-state key (`groupId:topicId:partition`) and is not used here. Java
    /// `describeShareGroups` is [`Self::describe_share_groups`]. Empty input is a
    /// no-op.
    pub async fn share_group_describe(
        &mut self,
        group_ids: &[&str],
        include_authorized_operations: bool,
    ) -> Result<Vec<DescribedShareGroup>> {
        let timeout = self.cfg.request_timeout;
        self.share_group_describe_timeout(group_ids, include_authorized_operations, timeout)
            .await
    }

    /// [`Self::share_group_describe`] with its own deadline.
    pub async fn share_group_describe_timeout(
        &mut self,
        group_ids: &[&str],
        include_authorized_operations: bool,
        timeout: Duration,
    ) -> Result<Vec<DescribedShareGroup>> {
        if group_ids.is_empty() {
            return Ok(Vec::new());
        }
        let version = self.share_group_describe_version.ok_or_else(|| {
            Error::Unsupported("broker does not support ShareGroupDescribe v0-1".into())
        })?;
        let deadline = Instant::now() + timeout;
        self.call_coordinators(
            group_ids,
            (SHARE_GROUP_DESCRIBE, version),
            deadline,
            |buf, idxs| {
                encode_share_group_describe_ids(
                    buf,
                    version,
                    &borrowed_ids(group_ids, idxs),
                    include_authorized_operations,
                )
            },
            |body| Ok(decode_share_group_describe_response(body, version)?.0),
        )
        .await
    }

    /// Describe share groups (Java `Admin.describeShareGroups`).
    ///
    /// Same wire as [`Self::share_group_describe`]: ShareGroupDescribe api 77 v0–v1
    /// on the group coordinator. Empty input is a no-op.
    pub async fn describe_share_groups(
        &mut self,
        group_ids: &[&str],
        include_authorized_operations: bool,
    ) -> Result<Vec<DescribedShareGroup>> {
        let timeout = self.cfg.request_timeout;
        self.describe_share_groups_timeout(group_ids, include_authorized_operations, timeout)
            .await
    }

    /// [`Self::describe_share_groups`] with its own deadline.
    pub async fn describe_share_groups_timeout(
        &mut self,
        group_ids: &[&str],
        include_authorized_operations: bool,
        timeout: Duration,
    ) -> Result<Vec<DescribedShareGroup>> {
        self.share_group_describe_timeout(group_ids, include_authorized_operations, timeout)
            .await
    }

    /// Describe KIP-932 share-group offsets (DescribeShareGroupOffsets api 90),
    /// negotiating v0–1 and explicitly projecting the typed v1 lag result to the
    /// legacy result shape. Use [`Self::describe_share_group_offsets_with_lag`] to
    /// retain lag values.
    ///
    /// Sent to the group coordinator. SHARE (`key_type=2`) is the FindCoordinator
    /// v6 share-state key (`groupId:topicId:partition`) and is not used here. Java
    /// `listShareGroupOffsets` is [`Self::list_share_group_offsets`]. Empty input
    /// is a no-op.
    pub async fn describe_share_group_offsets(
        &mut self,
        groups: &[DescribeShareGroupOffsetsGroup],
    ) -> Result<Vec<DescribedShareGroupOffsets>> {
        let timeout = self.cfg.request_timeout;
        self.describe_share_group_offsets_timeout(groups, timeout)
            .await
    }

    /// [`Self::describe_share_group_offsets`] with its own deadline.
    pub async fn describe_share_group_offsets_timeout(
        &mut self,
        groups: &[DescribeShareGroupOffsetsGroup],
        timeout: Duration,
    ) -> Result<Vec<DescribedShareGroupOffsets>> {
        // This documented legacy projection still negotiates/consumes v1.
        self.describe_share_group_offsets_with_lag_timeout(groups, timeout)
            .await
            .map(|groups| {
                groups
                    .into_iter()
                    .map(DescribedShareGroupOffsetsWithLag::into_legacy)
                    .collect()
            })
    }

    /// Describe share offsets retaining version1 lag (negative means absent).
    ///
    /// Version0 falls back to absent lag. Coordinator routing, retry and the
    /// absolute deadline are shared with the legacy operation.
    pub async fn describe_share_group_offsets_with_lag(
        &mut self,
        groups: &[DescribeShareGroupOffsetsGroup],
    ) -> Result<Vec<DescribedShareGroupOffsetsWithLag>> {
        let timeout = self.cfg.request_timeout;
        self.describe_share_group_offsets_with_lag_timeout(groups, timeout)
            .await
    }

    /// The typed lag operation with one absolute coordinator/RPC retry budget.
    pub async fn describe_share_group_offsets_with_lag_timeout(
        &mut self,
        groups: &[DescribeShareGroupOffsetsGroup],
        timeout: Duration,
    ) -> Result<Vec<DescribedShareGroupOffsetsWithLag>> {
        if groups.is_empty() {
            return Ok(Vec::new());
        }
        let ids: Vec<&str> = groups.iter().map(|g| g.group_id.as_str()).collect();
        let version = self.describe_share_group_offsets_version.ok_or_else(|| {
            Error::Unsupported("broker does not support DescribeShareGroupOffsets".into())
        })?;
        if timeout.is_zero() {
            return Err(Error::Timeout);
        }
        let deadline = Instant::now()
            .checked_add(timeout)
            .ok_or_else(|| Error::protocol("DescribeShareGroupOffsets deadline overflow"))?;
        self.call_coordinators(
            &ids,
            (DESCRIBE_SHARE_GROUP_OFFSETS, version),
            deadline,
            |buf, idxs| {
                let groups: Vec<_> = idxs.iter().filter_map(|&i| groups.get(i)).collect();
                encode_describe_share_group_offsets_request_refs(buf, version, &groups)
            },
            |body| {
                let (results, ..) =
                    decode_describe_share_group_offsets_response_versioned(body, version)?;
                if !body.is_empty() {
                    return Err(Error::protocol(
                        "DescribeShareGroupOffsets trailing response bytes",
                    ));
                }
                Ok(results)
            },
        )
        .await
    }

    /// List share-group offsets (Java `Admin.listShareGroupOffsets`).
    ///
    /// Same wire as [`Self::describe_share_group_offsets`]:
    /// DescribeShareGroupOffsets api 90 on the group coordinator. Empty input is a
    /// no-op.
    pub async fn list_share_group_offsets(
        &mut self,
        groups: &[DescribeShareGroupOffsetsGroup],
    ) -> Result<Vec<DescribedShareGroupOffsets>> {
        let timeout = self.cfg.request_timeout;
        self.list_share_group_offsets_timeout(groups, timeout).await
    }

    /// [`Self::list_share_group_offsets`] with its own deadline.
    pub async fn list_share_group_offsets_timeout(
        &mut self,
        groups: &[DescribeShareGroupOffsetsGroup],
        timeout: Duration,
    ) -> Result<Vec<DescribedShareGroupOffsets>> {
        self.describe_share_group_offsets_timeout(groups, timeout)
            .await
    }

    /// Alter KIP-932 share-group offsets (AlterShareGroupOffsets api 91).
    ///
    /// Sent to the group coordinator. SHARE (`key_type=2`) is the FindCoordinator
    /// v6 share-state key (`groupId:topicId:partition`) and is not used here.
    pub async fn alter_share_group_offsets(
        &mut self,
        group_id: &str,
        topics: &[AlterShareGroupOffsetsTopic],
    ) -> Result<AlteredShareGroupOffsets> {
        let timeout = self.cfg.request_timeout;
        self.alter_share_group_offsets_timeout(group_id, topics, timeout)
            .await
    }

    /// [`Self::alter_share_group_offsets`] with its own deadline.
    pub async fn alter_share_group_offsets_timeout(
        &mut self,
        group_id: &str,
        topics: &[AlterShareGroupOffsetsTopic],
        timeout: Duration,
    ) -> Result<AlteredShareGroupOffsets> {
        let version = self.alter_share_group_offsets_version.ok_or_else(|| {
            Error::Unsupported("broker does not support AlterShareGroupOffsets".into())
        })?;
        let deadline = Instant::now() + timeout;
        let (_, result) = self
            .call_coordinator(
                (COORDINATOR_GROUP, group_id),
                (ALTER_SHARE_GROUP_OFFSETS, version),
                deadline,
                |buf| encode_alter_share_group_offsets_request(buf, group_id, topics),
                |body| {
                    let result = decode_alter_share_group_offsets_response(body)?;
                    Ok((result.error_code, result))
                },
            )
            .await?;
        Ok(result)
    }

    /// Delete KIP-932 share-group offsets (DeleteShareGroupOffsets api 92).
    ///
    /// Sent to the group coordinator. SHARE (`key_type=2`) is the FindCoordinator
    /// v6 share-state key (`groupId:topicId:partition`) and is not used here.
    pub async fn delete_share_group_offsets(
        &mut self,
        group_id: &str,
        topics: &[DeleteShareGroupOffsetsTopic],
    ) -> Result<DeletedShareGroupOffsets> {
        let timeout = self.cfg.request_timeout;
        self.delete_share_group_offsets_timeout(group_id, topics, timeout)
            .await
    }

    /// [`Self::delete_share_group_offsets`] with its own deadline.
    pub async fn delete_share_group_offsets_timeout(
        &mut self,
        group_id: &str,
        topics: &[DeleteShareGroupOffsetsTopic],
        timeout: Duration,
    ) -> Result<DeletedShareGroupOffsets> {
        let version = self.delete_share_group_offsets_version.ok_or_else(|| {
            Error::Unsupported("broker does not support DeleteShareGroupOffsets".into())
        })?;
        let deadline = Instant::now() + timeout;
        let (_, result) = self
            .call_coordinator(
                (COORDINATOR_GROUP, group_id),
                (DELETE_SHARE_GROUP_OFFSETS, version),
                deadline,
                |buf| encode_delete_share_group_offsets_request(buf, group_id, topics),
                |body| {
                    let result = decode_delete_share_group_offsets_response(body)?;
                    Ok((result.error_code, result))
                },
            )
            .await?;
        Ok(result)
    }
}
