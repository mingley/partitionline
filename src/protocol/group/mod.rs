//! Consumer group codecs: FindCoordinator, Join/Sync/Heartbeat/Leave,
//! OffsetCommit/OffsetFetch, OffsetDelete, and ConsumerProtocol assignment.

mod assignment;
mod find_coordinator;
mod heartbeat;
mod join;
mod leave;
mod offset_commit;
mod offset_delete;
mod offset_fetch;
mod offsets;
mod sync;
#[cfg(test)]
mod tests;
mod topic_name;
pub use offsets::*;

use std::collections::HashMap;

pub use assignment::{
    decode_assignment, decode_subscription, decode_subscription_owned, encode_assignment,
    encode_owned_assignment, encode_subscription, encode_subscription_owned, encode_tp_assignment,
    ConsumerProtocol, ConsumerProtocolAssignment, ConsumerProtocolSubscription,
};
pub use find_coordinator::{
    decode_find_coordinator_request, decode_find_coordinator_request_keys,
    decode_find_coordinator_response, decode_find_coordinator_response_coordinators,
    encode_find_coordinator_request, encode_find_coordinator_request_keys,
    encode_find_coordinator_request_typed, encode_find_coordinator_response,
    encode_find_coordinator_response_coordinators,
    encode_find_coordinator_response_coordinators_with_throttle, CoordinatorResult,
    CoordinatorType, FindCoordinatorRequest, FindCoordinatorResponse, COORDINATOR_GROUP,
    COORDINATOR_SHARE, COORDINATOR_TRANSACTION, MIN_BATCHED_VERSION,
};
pub use heartbeat::{
    decode_heartbeat_request, decode_heartbeat_response, encode_heartbeat_request,
    encode_heartbeat_response, encode_heartbeat_response_with_throttle, HeartbeatRequest,
    HeartbeatResponse,
};
pub use join::{
    decode_join_group_request, decode_join_group_request_protocols, decode_join_group_response,
    encode_join_group_protocols_request, encode_join_group_request, encode_join_group_response,
    encode_join_group_response_with_protocol_type, encode_join_group_response_with_skip_assignment,
    encode_join_group_response_with_throttle, JoinGroupProtocol, JoinGroupProtocolOwned,
    JoinGroupProtocolsRequest, JoinGroupRequest, JoinGroupResponse, JoinMember,
};
pub use leave::{
    decode_leave_group_request, decode_leave_group_request_version, decode_leave_group_response,
    decode_leave_group_response_version, encode_leave_group_request,
    encode_leave_group_request_members, encode_leave_group_response,
    encode_leave_group_response_version, encode_leave_group_response_with_throttle,
    LeaveGroupMember, LeaveGroupMemberResult, LeaveGroupRequest, LeaveGroupResponse,
};
pub use offset_commit::{
    decode_offset_commit_request, decode_offset_commit_response,
    decode_offset_commit_topics_response, encode_offset_commit_request,
    encode_offset_commit_response, encode_offset_commit_topics_response,
    encode_offset_commit_topics_response_with_throttle, OffsetCommitRequest, OffsetCommitResponse,
    OffsetCommitResponsePartition, OffsetCommitResponseTopic, OffsetPartition, OffsetTopic,
    DEFAULT_GENERATION_ID, DEFAULT_MEMBER_ID, DEFAULT_RETENTION_TIME,
};
pub use offset_delete::{
    decode_offset_delete_request, decode_offset_delete_response, encode_offset_delete_request,
    encode_offset_delete_response, encode_offset_delete_response_with_throttle,
    OffsetDeleteRequest, OffsetDeleteResponse, OffsetDeleteResult, OffsetDeleteTopic,
};
pub use offset_fetch::{
    decode_offset_fetch_groups_request, decode_offset_fetch_groups_response,
    decode_offset_fetch_request, decode_offset_fetch_response, encode_offset_fetch_groups_request,
    encode_offset_fetch_groups_response, encode_offset_fetch_groups_response_with_throttle,
    encode_offset_fetch_request, encode_offset_fetch_response, FetchedOffset, FetchedOffsetTopic,
    OffsetFetchGroup, OffsetFetchGroupResult, OffsetFetchRequest, OffsetFetchResponse,
    OffsetFetchTopic,
};
pub use sync::{
    decode_sync_group_request, decode_sync_group_response, encode_sync_group_request,
    encode_sync_group_response, encode_sync_group_response_with_protocol,
    encode_sync_group_response_with_throttle, SyncGroupRequest, SyncGroupResponse,
};
pub use topic_name::Topic;

pub(crate) fn merge_named_topics<'a, T, N, E>(
    current: &'a [T],
    new_topics: &'a [T],
    name: N,
    extend: E,
) -> Vec<T>
where
    T: Clone,
    N: for<'b> Fn(&'b T) -> &'b str,
    E: Fn(&mut T, &T),
{
    if current.is_empty() {
        return new_topics.to_vec();
    }
    let mut slots: HashMap<&str, usize> = HashMap::new();
    let mut out = Vec::with_capacity(current.len().saturating_add(new_topics.len()));
    for item in current {
        let topic = name(item);
        if slots.contains_key(topic) {
            out.push(item.clone());
            continue;
        }
        let slot = out.len();
        let _ = slots.insert(topic, slot);
        out.push(item.clone());
    }
    for item in new_topics {
        let topic = name(item);
        if let Some(&slot) = slots.get(topic) {
            if let Some(existing) = out.get_mut(slot) {
                extend(existing, item);
            }
            continue;
        }
        let slot = out.len();
        let _ = slots.insert(topic, slot);
        out.push(item.clone());
    }
    out
}

/// Append `value` under `topic`. The name is copied once, into the group.
/// Later values for that name append. `slots` borrows the caller's names.
fn remember_topic<'a, T>(
    groups: &mut Vec<(String, Vec<T>)>,
    slots: &mut HashMap<&'a str, usize>,
    topic: &'a str,
    value: T,
) {
    if let Some(&slot) = slots.get(topic) {
        if let Some((_, parts)) = groups.get_mut(slot) {
            parts.push(value);
            return;
        }
    }
    let slot = groups.len();
    let _ = slots.insert(topic, slot);
    groups.push((topic.to_owned(), vec![value]));
}
