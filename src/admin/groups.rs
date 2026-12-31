//! List, describe and delete groups, and remove members.

use super::coordinators::borrowed_ids;
use super::helpers::open_result_slots;
use super::Admin;
use crate::error::{self, Error, Result};
use crate::protocol::admin::{
    decode_consumer_group_describe_response, decode_delete_groups_response,
    decode_describe_groups_response, decode_list_groups_response,
    encode_consumer_group_describe_ids, encode_delete_groups_ids, encode_describe_groups_ids,
    encode_list_groups_filters, DeletableGroupResult, DescribedConsumerGroup, DescribedGroup,
    GroupState, GroupType, ListedGroup,
};
use crate::protocol::api_keys::{
    pick_version, CONSUMER_GROUP_DESCRIBE, DELETE_GROUPS, DESCRIBE_GROUPS, LEAVE_GROUP, LIST_GROUPS,
};
use crate::protocol::group::{
    decode_leave_group_response_version, encode_leave_group_request_members, LeaveGroupMember,
    COORDINATOR_GROUP,
};
use bytes::BytesMut;
use std::time::{Duration, Instant};

/// One group from [`Admin::describe_consumer_groups`] (Java
/// `ConsumerGroupDescription`).
///
/// Kafka 4.0 `DescribeConsumerGroupsHandler` sends ConsumerGroupDescribe
/// (api 69) first. Per-group [`crate::error::UNSUPPORTED_VERSION`] (35) or
/// [`crate::error::GROUP_ID_NOT_FOUND`] (69), a broker that does not
/// advertise api 69, or an RPC-level [`Error::Unsupported`], fall back to
/// DescribeGroups (api 15).
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum ConsumerGroupDescription {
    /// New consumer protocol (KIP-848) via ConsumerGroupDescribe.
    Consumer(DescribedConsumerGroup),
    /// Classic protocol via DescribeGroups.
    Classic(DescribedGroup),
}

impl ConsumerGroupDescription {
    /// Kafka `group.id`.
    #[must_use]
    pub fn group_id(&self) -> &str {
        match self {
            Self::Consumer(g) => g.group_id.as_str(),
            Self::Classic(g) => g.group_id.as_str(),
        }
    }

    /// Kafka error code (`0` is success).
    #[must_use]
    pub fn error_code(&self) -> i16 {
        match self {
            Self::Consumer(g) => g.error_code,
            Self::Classic(g) => g.error_code,
        }
    }

    /// Group state name from the broker.
    #[must_use]
    pub fn group_state(&self) -> &str {
        match self {
            Self::Consumer(g) => g.group_state.as_str(),
            Self::Classic(g) => g.group_state.as_str(),
        }
    }

    /// Bitfield of authorized operations, or [`AUTHORIZED_OPERATIONS_OMITTED`](crate::admin::AUTHORIZED_OPERATIONS_OMITTED).
    #[must_use]
    pub fn authorized_operations(&self) -> i32 {
        match self {
            Self::Consumer(g) => g.authorized_operations,
            Self::Classic(g) => g.authorized_operations,
        }
    }

    /// `true` when this came from ConsumerGroupDescribe (api 69).
    #[must_use]
    pub fn is_consumer_protocol(&self) -> bool {
        matches!(self, Self::Consumer(_))
    }

    /// Java `ConsumerGroupDescription.isSimpleConsumerGroup`.
    ///
    /// [`DescribeConsumerGroupsHandler`](https://github.com/apache/kafka/blob/4.0.0/clients/src/main/java/org/apache/kafka/clients/admin/internals/DescribeConsumerGroupsHandler.java)
    /// is `false` for api 69 and empty classic `ProtocolType` for api 15.
    #[must_use]
    pub fn is_simple_consumer_group(&self) -> bool {
        match self {
            Self::Consumer(_) => false,
            Self::Classic(g) => g.is_simple_consumer_group(),
        }
    }

    /// Java `ConsumerGroupDescription.partitionAssignor`.
    #[must_use]
    pub fn partition_assignor(&self) -> &str {
        match self {
            Self::Consumer(g) => g.assignor_name(),
            Self::Classic(g) => g.protocol_data(),
        }
    }

    /// Java `ConsumerGroupDescription.type`.
    #[must_use]
    pub fn group_type(&self) -> GroupType {
        match self {
            Self::Consumer(_) => GroupType::Consumer,
            Self::Classic(_) => GroupType::Classic,
        }
    }

    /// Java `ConsumerGroupDescription.groupEpoch` (empty for CLASSIC groups).
    #[must_use]
    pub fn group_epoch(&self) -> Option<i32> {
        match self {
            Self::Consumer(g) => Some(g.group_epoch()),
            Self::Classic(_) => None,
        }
    }

    /// Java `ConsumerGroupDescription.targetAssignmentEpoch` (empty for CLASSIC groups).
    #[must_use]
    pub fn target_assignment_epoch(&self) -> Option<i32> {
        match self {
            Self::Consumer(g) => Some(g.assignment_epoch()),
            Self::Classic(_) => None,
        }
    }
}

/// Java `KafkaAdminClient.DEFAULT_LEAVE_GROUP_REASON` (KIP-800).
pub const DEFAULT_LEAVE_GROUP_REASON: &str = "member was removed by an admin";

/// LeaveGroup v5 Reason: empty/null → default; otherwise KIP-800 truncate.
fn admin_leave_reason(reason: Option<&str>) -> String {
    match reason {
        None | Some("") => DEFAULT_LEAVE_GROUP_REASON.to_string(),
        Some(r) => crate::group::truncate_group_reason(r),
    }
}

/// One static member for [`Admin::remove_members_from_consumer_group`].
///
/// Java `MemberToRemove`. Identified by Kafka `group.instance.id` (KIP-345).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct MemberToRemove {
    /// Kafka `group.instance.id`.
    pub group_instance_id: String,
}

impl MemberToRemove {
    /// Remove the static member with this `group.instance.id`.
    #[must_use]
    pub fn new(group_instance_id: impl Into<String>) -> Self {
        Self {
            group_instance_id: group_instance_id.into(),
        }
    }

    /// Java `MemberToRemove.groupInstanceId`.
    #[must_use]
    pub fn group_instance_id(&self) -> &str {
        self.group_instance_id.as_str()
    }
}

impl From<&str> for MemberToRemove {
    fn from(id: &str) -> Self {
        Self::new(id)
    }
}

impl From<String> for MemberToRemove {
    fn from(id: String) -> Self {
        Self::new(id)
    }
}

/// Per-member result of [`Admin::remove_members_from_consumer_group`].
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RemovedMember {
    /// Kafka member id from the LeaveGroup response (empty when unknown).
    pub member_id: String,
    /// Kafka `group.instance.id`, when present.
    pub group_instance_id: Option<String>,
    /// Per-member error code (`0` is success).
    pub error_code: i16,
}

impl RemovedMember {
    /// Kafka member id from the LeaveGroup response.
    #[must_use]
    pub fn member_id(&self) -> &str {
        self.member_id.as_str()
    }

    /// Kafka `group.instance.id`, when present.
    #[must_use]
    pub fn group_instance_id(&self) -> Option<&str> {
        self.group_instance_id.as_deref()
    }

    /// Per-member error code (`0` is success).
    #[must_use]
    pub fn error_code(&self) -> i16 {
        self.error_code
    }
}

impl Admin {
    /// Describe KIP-848 consumer groups (ConsumerGroupDescribe api 69).
    ///
    /// Sent to the group coordinator. Empty input is a no-op.
    pub async fn consumer_group_describe(
        &mut self,
        group_ids: &[&str],
        include_authorized_operations: bool,
    ) -> Result<Vec<DescribedConsumerGroup>> {
        let timeout = self.cfg.request_timeout;
        self.consumer_group_describe_timeout(group_ids, include_authorized_operations, timeout)
            .await
    }

    /// [`Self::consumer_group_describe`] with its own deadline.
    ///
    /// Java `Admin.describeConsumerGroups` is
    /// [`Self::describe_consumer_groups_timeout`] (tries this RPC, then
    /// DescribeGroups). This overload is the crate-first KIP-848 describe.
    pub async fn consumer_group_describe_timeout(
        &mut self,
        group_ids: &[&str],
        include_authorized_operations: bool,
        timeout: Duration,
    ) -> Result<Vec<DescribedConsumerGroup>> {
        if group_ids.is_empty() {
            return Ok(Vec::new());
        }
        let version = self.consumer_group_describe_version.ok_or_else(|| {
            Error::Unsupported("broker does not support ConsumerGroupDescribe v0-1".into())
        })?;
        let deadline = Instant::now() + timeout;
        self.call_coordinators(
            group_ids,
            (CONSUMER_GROUP_DESCRIBE, version),
            deadline,
            |buf, idxs| {
                encode_consumer_group_describe_ids(
                    buf,
                    version,
                    &borrowed_ids(group_ids, idxs),
                    include_authorized_operations,
                )
            },
            |body| Ok(decode_consumer_group_describe_response(body, version)?.0),
        )
        .await
    }

    /// Describe classic consumer groups (DescribeGroups api 15).
    ///
    /// Sent to the group coordinator. Java `describeClassicGroups` is
    /// [`Self::describe_classic_groups`]. Java `describeConsumerGroups` is
    /// [`Self::describe_consumer_groups`]. Empty input is a no-op.
    pub async fn describe_groups(
        &mut self,
        group_ids: &[&str],
        include_authorized_operations: bool,
    ) -> Result<Vec<DescribedGroup>> {
        let timeout = self.cfg.request_timeout;
        self.describe_groups_timeout(group_ids, include_authorized_operations, timeout)
            .await
    }

    /// [`Self::describe_groups`] with its own deadline.
    pub async fn describe_groups_timeout(
        &mut self,
        group_ids: &[&str],
        include_authorized_operations: bool,
        timeout: Duration,
    ) -> Result<Vec<DescribedGroup>> {
        if group_ids.is_empty() {
            return Ok(Vec::new());
        }
        let version = self.describe_groups_version.ok_or_else(|| {
            Error::Unsupported("broker does not support DescribeGroups v0-6".into())
        })?;
        let deadline = Instant::now() + timeout;
        self.call_coordinators(
            group_ids,
            (DESCRIBE_GROUPS, version),
            deadline,
            |buf, idxs| {
                encode_describe_groups_ids(
                    buf,
                    version,
                    &borrowed_ids(group_ids, idxs),
                    include_authorized_operations,
                )
            },
            |body| Ok(decode_describe_groups_response(body, version)?.0),
        )
        .await
    }

    /// Describe classic groups (Java `Admin.describeClassicGroups`).
    ///
    /// Same wire as [`Self::describe_groups`]: DescribeGroups api 15 on the group
    /// coordinator. Empty input is a no-op.
    pub async fn describe_classic_groups(
        &mut self,
        group_ids: &[&str],
        include_authorized_operations: bool,
    ) -> Result<Vec<DescribedGroup>> {
        let timeout = self.cfg.request_timeout;
        self.describe_classic_groups_timeout(group_ids, include_authorized_operations, timeout)
            .await
    }

    /// [`Self::describe_classic_groups`] with its own deadline.
    pub async fn describe_classic_groups_timeout(
        &mut self,
        group_ids: &[&str],
        include_authorized_operations: bool,
        timeout: Duration,
    ) -> Result<Vec<DescribedGroup>> {
        self.describe_groups_timeout(group_ids, include_authorized_operations, timeout)
            .await
    }

    /// Describe consumer groups (Java `Admin.describeConsumerGroups`).
    ///
    /// Kafka 4.0 `DescribeConsumerGroupsHandler` sends ConsumerGroupDescribe (api
    /// 69) on the group coordinator first. Per-group
    /// [`crate::error::UNSUPPORTED_VERSION`] (35) or
    /// [`crate::error::GROUP_ID_NOT_FOUND`] (69) retries that group with
    /// DescribeGroups (api 15). A broker that does not advertise api 69, or an
    /// RPC-level [`Error::Unsupported`] for that API, uses DescribeGroups for every
    /// group. Empty input is a no-op.
    pub async fn describe_consumer_groups(
        &mut self,
        group_ids: &[&str],
        include_authorized_operations: bool,
    ) -> Result<Vec<ConsumerGroupDescription>> {
        let timeout = self.cfg.request_timeout;
        self.describe_consumer_groups_timeout(group_ids, include_authorized_operations, timeout)
            .await
    }

    /// [`Self::describe_consumer_groups`] with its own deadline.
    pub async fn describe_consumer_groups_timeout(
        &mut self,
        group_ids: &[&str],
        include_authorized_operations: bool,
        timeout: Duration,
    ) -> Result<Vec<ConsumerGroupDescription>> {
        if group_ids.is_empty() {
            return Ok(Vec::new());
        }
        let deadline = Instant::now() + timeout;
        let mut out: Vec<Option<ConsumerGroupDescription>> = open_result_slots(group_ids.len());
        let mut classic_pending: Vec<usize> = Vec::new();
        if self.consumer_group_describe_version.is_some() {
            match self
                .consumer_group_describe_timeout(group_ids, include_authorized_operations, timeout)
                .await
            {
                Ok(groups) => {
                    for (i, g) in groups.into_iter().enumerate() {
                        if error::consumer_group_describe_classic_fallback(g.error_code) {
                            classic_pending.push(i);
                        } else if let Some(slot) = out.get_mut(i) {
                            *slot = Some(ConsumerGroupDescription::Consumer(g));
                        }
                    }
                }
                Err(Error::Unsupported(_)) => {
                    classic_pending.extend(0..group_ids.len());
                }
                Err(e) => return Err(e),
            }
        } else {
            classic_pending.extend(0..group_ids.len());
        }
        if !classic_pending.is_empty() {
            let classic_ids: Vec<&str> = classic_pending
                .iter()
                .filter_map(|&i| group_ids.get(i).copied())
                .collect();
            let remaining = deadline.saturating_duration_since(Instant::now());
            let classic = self
                .describe_groups_timeout(&classic_ids, include_authorized_operations, remaining)
                .await?;
            for (i, g) in classic_pending.iter().copied().zip(classic) {
                if let Some(slot) = out.get_mut(i) {
                    *slot = Some(ConsumerGroupDescription::Classic(g));
                }
            }
        }
        out.into_iter()
            .enumerate()
            .map(|(i, g)| {
                g.ok_or_else(|| {
                    let id = group_ids.get(i).copied().unwrap_or("");
                    Error::protocol(format!("describeConsumerGroups missing {id}"))
                })
            })
            .collect()
    }

    /// List consumer groups (ListGroups api 16).
    ///
    /// Any broker can answer. Java `listConsumerGroups` is
    /// [`Self::list_consumer_groups`].
    pub async fn list_groups(
        &mut self,
        states_filter: &[&str],
        types_filter: &[&str],
    ) -> Result<Vec<ListedGroup>> {
        let timeout = self.cfg.request_timeout;
        self.list_groups_timeout(states_filter, types_filter, timeout)
            .await
    }

    /// [`Self::list_groups`] with its own deadline.
    pub async fn list_groups_timeout(
        &mut self,
        states_filter: &[&str],
        types_filter: &[&str],
        timeout: Duration,
    ) -> Result<Vec<ListedGroup>> {
        self.list_groups_filters(states_filter, types_filter, timeout)
            .await
    }

    async fn list_groups_filters<S: AsRef<str> + Sync, T: AsRef<str> + Sync>(
        &mut self,
        states: &[S],
        types: &[T],
        timeout: Duration,
    ) -> Result<Vec<ListedGroup>> {
        let version = self
            .list_groups_version
            .ok_or_else(|| Error::Unsupported("broker does not support ListGroups v0-5".into()))?;
        let mut payload = BytesMut::new();
        encode_list_groups_filters(&mut payload, version, states, types)?;
        let body = self
            .roundtrip_bootstrap(
                LIST_GROUPS,
                version,
                |buf| {
                    buf.extend_from_slice(&payload);
                    Ok(())
                },
                timeout,
            )
            .await?;
        let (resp, ..) = decode_list_groups_response(&mut body.clone(), version)?;
        if resp.error_code != 0 {
            return Err(Error::broker(resp.error_code, "ListGroups"));
        }
        Ok(resp.groups)
    }

    /// [`Self::list_groups`] with Java `GroupState` / `GroupType`
    /// (`ListGroupsOptions.inGroupStates` / `withTypes`).
    ///
    /// TypesFilter strings are Java `GroupType.toString` (`Classic`, not
    /// `classic`).
    pub async fn list_groups_with(
        &mut self,
        states: impl IntoIterator<Item = GroupState>,
        types: impl IntoIterator<Item = GroupType>,
    ) -> Result<Vec<ListedGroup>> {
        let timeout = self.cfg.request_timeout;
        self.list_groups_with_timeout(states, types, timeout).await
    }

    /// [`Self::list_groups_with`] with its own deadline.
    pub async fn list_groups_with_timeout(
        &mut self,
        states: impl IntoIterator<Item = GroupState>,
        types: impl IntoIterator<Item = GroupType>,
        timeout: Duration,
    ) -> Result<Vec<ListedGroup>> {
        let states: Vec<&str> = states.into_iter().map(GroupState::as_str).collect();
        let types: Vec<&str> = types.into_iter().map(GroupType::as_str).collect();
        self.list_groups_filters(&states, &types, timeout).await
    }

    /// List every group (Java `Admin.listGroups()`).
    ///
    /// Same wire as [`Self::list_groups`] with empty StatesFilter and
    /// TypesFilter (Java `ListGroupsOptions` default).
    pub async fn list_groups_all(&mut self) -> Result<Vec<ListedGroup>> {
        self.list_groups(&[], &[]).await
    }

    /// [`Self::list_groups_all`] with its own deadline.
    pub async fn list_groups_all_timeout(&mut self, timeout: Duration) -> Result<Vec<ListedGroup>> {
        self.list_groups_timeout(&[], &[], timeout).await
    }

    /// List consumer groups (Java `Admin.listConsumerGroups`).
    ///
    /// Same wire as [`Self::list_groups`]: ListGroups api 16 on the connected
    /// broker.
    pub async fn list_consumer_groups(
        &mut self,
        states_filter: &[&str],
        types_filter: &[&str],
    ) -> Result<Vec<ListedGroup>> {
        self.list_groups(states_filter, types_filter).await
    }

    /// [`Self::list_consumer_groups`] with its own deadline.
    pub async fn list_consumer_groups_timeout(
        &mut self,
        states_filter: &[&str],
        types_filter: &[&str],
        timeout: Duration,
    ) -> Result<Vec<ListedGroup>> {
        self.list_groups_timeout(states_filter, types_filter, timeout)
            .await
    }

    /// [`Self::list_consumer_groups`] with Java `GroupState` / `GroupType`
    /// (`ListConsumerGroupsOptions.inGroupStates` / `withTypes`).
    ///
    /// Same wire as [`Self::list_groups_with`].
    pub async fn list_consumer_groups_with(
        &mut self,
        states: impl IntoIterator<Item = GroupState>,
        types: impl IntoIterator<Item = GroupType>,
    ) -> Result<Vec<ListedGroup>> {
        self.list_groups_with(states, types).await
    }

    /// [`Self::list_consumer_groups_with`] with its own deadline.
    pub async fn list_consumer_groups_with_timeout(
        &mut self,
        states: impl IntoIterator<Item = GroupState>,
        types: impl IntoIterator<Item = GroupType>,
        timeout: Duration,
    ) -> Result<Vec<ListedGroup>> {
        self.list_groups_with_timeout(states, types, timeout).await
    }

    /// List every consumer group (Java `Admin.listConsumerGroups()`).
    ///
    /// Same wire as [`Self::list_consumer_groups`] with empty StatesFilter
    /// and TypesFilter (Java `ListConsumerGroupsOptions` default).
    pub async fn list_consumer_groups_all(&mut self) -> Result<Vec<ListedGroup>> {
        self.list_groups_all().await
    }

    /// [`Self::list_consumer_groups_all`] with its own deadline.
    pub async fn list_consumer_groups_all_timeout(
        &mut self,
        timeout: Duration,
    ) -> Result<Vec<ListedGroup>> {
        self.list_groups_all_timeout(timeout).await
    }

    /// Delete consumer groups (DeleteGroups api 42).
    ///
    /// Sent to the group coordinator. Java `deleteShareGroups` is
    /// [`Self::delete_share_groups`]. Java `deleteConsumerGroups` is
    /// [`Self::delete_consumer_groups`]. Empty input is a no-op.
    pub async fn delete_groups(&mut self, group_ids: &[&str]) -> Result<Vec<DeletableGroupResult>> {
        let timeout = self.cfg.request_timeout;
        self.delete_groups_timeout(group_ids, timeout).await
    }

    /// [`Self::delete_groups`] with its own deadline.
    pub async fn delete_groups_timeout(
        &mut self,
        group_ids: &[&str],
        timeout: Duration,
    ) -> Result<Vec<DeletableGroupResult>> {
        self.delete_group_ids(group_ids, timeout).await
    }

    async fn delete_group_ids<T: AsRef<str>>(
        &mut self,
        ids: &[T],
        timeout: Duration,
    ) -> Result<Vec<DeletableGroupResult>> {
        if ids.is_empty() {
            return Ok(Vec::new());
        }
        let version = self.delete_groups_version.ok_or_else(|| {
            Error::Unsupported("broker does not support DeleteGroups v0-2".into())
        })?;
        let deadline = Instant::now() + timeout;
        self.call_coordinators(
            ids,
            (DELETE_GROUPS, version),
            deadline,
            |buf, idxs| encode_delete_groups_ids(buf, version, &borrowed_ids(ids, idxs)),
            |body| Ok(decode_delete_groups_response(body, version)?.0),
        )
        .await
    }

    /// Delete share groups (Java `Admin.deleteShareGroups`).
    ///
    /// Same wire as [`Self::delete_groups`]: DeleteGroups api 42 on the group
    /// coordinator. Empty input is a no-op.
    pub async fn delete_share_groups<'a, S>(
        &mut self,
        group_ids: impl IntoIterator<Item = &'a S>,
    ) -> Result<Vec<DeletableGroupResult>>
    where
        S: AsRef<str> + ?Sized + 'a,
    {
        let timeout = self.cfg.request_timeout;
        self.delete_share_groups_timeout(group_ids, timeout).await
    }

    /// [`Self::delete_share_groups`] with its own deadline.
    pub async fn delete_share_groups_timeout<'a, S>(
        &mut self,
        group_ids: impl IntoIterator<Item = &'a S>,
        timeout: Duration,
    ) -> Result<Vec<DeletableGroupResult>>
    where
        S: AsRef<str> + ?Sized + 'a,
    {
        let ids: Vec<&str> = group_ids.into_iter().map(AsRef::as_ref).collect();
        self.delete_group_ids(&ids, timeout).await
    }

    /// Delete consumer groups (Java `Admin.deleteConsumerGroups`).
    ///
    /// Same wire as [`Self::delete_groups`]: DeleteGroups api 42 on the group
    /// coordinator. Empty input is a no-op.
    pub async fn delete_consumer_groups<'a, S>(
        &mut self,
        group_ids: impl IntoIterator<Item = &'a S>,
    ) -> Result<Vec<DeletableGroupResult>>
    where
        S: AsRef<str> + ?Sized + 'a,
    {
        let timeout = self.cfg.request_timeout;
        self.delete_consumer_groups_timeout(group_ids, timeout)
            .await
    }

    /// [`Self::delete_consumer_groups`] with its own deadline.
    pub async fn delete_consumer_groups_timeout<'a, S>(
        &mut self,
        group_ids: impl IntoIterator<Item = &'a S>,
        timeout: Duration,
    ) -> Result<Vec<DeletableGroupResult>>
    where
        S: AsRef<str> + ?Sized + 'a,
    {
        let ids: Vec<&str> = group_ids.into_iter().map(AsRef::as_ref).collect();
        self.delete_group_ids(&ids, timeout).await
    }

    /// Remove static members from a consumer group (Java
    /// `removeMembersFromConsumerGroup`).
    ///
    /// LeaveGroup v3 (classic), v4 (flexible), or v5 (KIP-800 Reason) on the group
    /// coordinator with a members array. Each [`MemberToRemove`] is a
    /// `group.instance.id` (KIP-345); member id on the wire is empty. v5 sends
    /// [`DEFAULT_LEAVE_GROUP_REASON`]. Empty `members` returns an empty list. To
    /// remove every member, use [`Self::remove_all_members_from_consumer_group`].
    /// For a custom LeaveGroup v5 Reason, use
    /// [`Self::remove_members_from_consumer_group_with_reason`].
    pub async fn remove_members_from_consumer_group(
        &mut self,
        group_id: &str,
        members: impl IntoIterator<Item = impl Into<MemberToRemove>>,
    ) -> Result<Vec<RemovedMember>> {
        let timeout = self.cfg.request_timeout;
        self.remove_members_from_consumer_group_timeout(group_id, members, timeout)
            .await
    }

    /// [`Self::remove_members_from_consumer_group`] with its own deadline.
    pub async fn remove_members_from_consumer_group_timeout(
        &mut self,
        group_id: &str,
        members: impl IntoIterator<Item = impl Into<MemberToRemove>>,
        timeout: Duration,
    ) -> Result<Vec<RemovedMember>> {
        self.remove_members_from_consumer_group_timeout_with_reason(group_id, members, timeout, "")
            .await
    }

    /// [`Self::remove_members_from_consumer_group`] with Java
    /// `RemoveMembersFromConsumerGroupOptions.reason`.
    ///
    /// LeaveGroup v5 sends `reason` (KIP-800). Empty reason uses
    /// [`DEFAULT_LEAVE_GROUP_REASON`]. The string is truncated to 255 characters.
    /// Kafka 4.0 `KafkaAdminClient` does not wire this Options field; later Java
    /// and this crate do.
    pub async fn remove_members_from_consumer_group_with_reason(
        &mut self,
        group_id: &str,
        members: impl IntoIterator<Item = impl Into<MemberToRemove>>,
        reason: impl Into<String>,
    ) -> Result<Vec<RemovedMember>> {
        let timeout = self.cfg.request_timeout;
        self.remove_members_from_consumer_group_timeout_with_reason(
            group_id, members, timeout, reason,
        )
        .await
    }

    /// [`Self::remove_members_from_consumer_group_with_reason`] with its own
    /// deadline.
    pub async fn remove_members_from_consumer_group_timeout_with_reason(
        &mut self,
        group_id: &str,
        members: impl IntoIterator<Item = impl Into<MemberToRemove>>,
        timeout: Duration,
        reason: impl Into<String>,
    ) -> Result<Vec<RemovedMember>> {
        let reason = reason.into();
        let members: Vec<LeaveGroupMember> = members
            .into_iter()
            .map(|m| {
                let m = m.into();
                LeaveGroupMember {
                    member_id: String::new(),
                    group_instance_id: Some(m.group_instance_id),
                    reason: Some(reason.clone()),
                }
            })
            .collect();
        if members.is_empty() {
            return Ok(Vec::new());
        }
        self.leave_group_members(group_id, members, timeout).await
    }

    /// Remove every member of a consumer group (Java
    /// `RemoveMembersFromConsumerGroupOptions.removeAll`).
    ///
    /// DescribeGroups, then LeaveGroup v3–v5 with those members (member id plus
    /// `group.instance.id` when present). v5 sends [`DEFAULT_LEAVE_GROUP_REASON`].
    /// A group with no members is a no-op (no LeaveGroup). This is not
    /// [`Self::remove_members_from_consumer_group`] with an empty list. For a
    /// custom LeaveGroup v5 Reason, use
    /// [`Self::remove_all_members_from_consumer_group_with_reason`].
    pub async fn remove_all_members_from_consumer_group(
        &mut self,
        group_id: &str,
    ) -> Result<Vec<RemovedMember>> {
        let timeout = self.cfg.request_timeout;
        self.remove_all_members_from_consumer_group_timeout(group_id, timeout)
            .await
    }

    /// [`Self::remove_all_members_from_consumer_group`] with its own deadline.
    pub async fn remove_all_members_from_consumer_group_timeout(
        &mut self,
        group_id: &str,
        timeout: Duration,
    ) -> Result<Vec<RemovedMember>> {
        self.remove_all_members_from_consumer_group_timeout_with_reason(group_id, timeout, "")
            .await
    }

    /// [`Self::remove_all_members_from_consumer_group`] with Java
    /// `RemoveMembersFromConsumerGroupOptions.reason` plus `removeAll`.
    ///
    /// LeaveGroup v5 sends `reason` (KIP-800). Empty reason uses
    /// [`DEFAULT_LEAVE_GROUP_REASON`]. The string is truncated to 255 characters.
    /// Kafka 4.0 `KafkaAdminClient` does not wire this Options field; later Java
    /// and this crate do.
    pub async fn remove_all_members_from_consumer_group_with_reason(
        &mut self,
        group_id: &str,
        reason: impl Into<String>,
    ) -> Result<Vec<RemovedMember>> {
        let timeout = self.cfg.request_timeout;
        self.remove_all_members_from_consumer_group_timeout_with_reason(group_id, timeout, reason)
            .await
    }

    /// [`Self::remove_all_members_from_consumer_group_with_reason`] with its own
    /// deadline.
    pub async fn remove_all_members_from_consumer_group_timeout_with_reason(
        &mut self,
        group_id: &str,
        timeout: Duration,
        reason: impl Into<String>,
    ) -> Result<Vec<RemovedMember>> {
        let described = self
            .describe_groups_timeout(&[group_id], false, timeout)
            .await?;
        let Some(g) = described.first() else {
            return Ok(Vec::new());
        };
        if g.error_code != 0 {
            return Err(Error::broker(g.error_code, "DescribeGroups"));
        }
        let reason = reason.into();
        let members: Vec<LeaveGroupMember> = g
            .members
            .iter()
            .map(|m| LeaveGroupMember {
                member_id: m.member_id.clone(),
                group_instance_id: m.group_instance_id.clone(),
                reason: Some(reason.clone()),
            })
            .collect();
        if members.is_empty() {
            return Ok(Vec::new());
        }
        self.leave_group_members(group_id, members, timeout).await
    }

    async fn leave_group_members(
        &mut self,
        group_id: &str,
        members: Vec<LeaveGroupMember>,
        timeout: Duration,
    ) -> Result<Vec<RemovedMember>> {
        let version = self
            .versions
            .get(&LEAVE_GROUP)
            .and_then(|v| pick_version(v.min_version, v.max_version, 3, 5))
            .ok_or_else(|| Error::Unsupported("broker does not support LeaveGroup v3+".into()))?;
        let members: Vec<LeaveGroupMember> = members
            .into_iter()
            .map(|mut m| {
                m.reason = Some(admin_leave_reason(m.reason.as_deref()));
                m
            })
            .collect();
        let deadline = Instant::now() + timeout;
        let (err, results) = self
            .call_coordinator(
                (COORDINATOR_GROUP, group_id),
                (LEAVE_GROUP, version),
                deadline,
                |buf| encode_leave_group_request_members(buf, version, group_id, &members),
                |body| {
                    let (err, results, ..) = decode_leave_group_response_version(body, version)?;
                    Ok((err, results))
                },
            )
            .await?;
        if err != 0 {
            return Err(Error::broker(err, "LeaveGroup"));
        }
        Ok(results
            .into_iter()
            .map(|m| RemovedMember {
                member_id: m.member_id,
                group_instance_id: m.group_instance_id,
                error_code: m.error_code,
            })
            .collect())
    }
}

#[cfg(test)]
mod tests;
