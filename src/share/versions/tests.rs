use super::*;

#[test]
fn share_leader_retriable_is_not_leader_or_missing() {
    assert!(share_leader_retriable(&Error::broker(
        error::NOT_LEADER_OR_FOLLOWER,
        "x"
    )));
    assert!(share_leader_retriable(&Error::NoLeader {
        topic: "t".into(),
        partition: 0,
    }));
    assert!(!share_leader_retriable(&Error::broker(
        error::INVALID_RECORD_STATE,
        "x"
    )));
    assert!(share_session_reset(&Error::broker(
        error::INVALID_SHARE_SESSION_EPOCH,
        "x"
    )));
}
