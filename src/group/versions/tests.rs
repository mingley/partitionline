use super::*;
use crate::error;
use bytes::BytesMut;

#[test]
fn coordinator_retriable_covers_load_and_move() {
    assert!(error::coordinator_retriable(
        error::COORDINATOR_LOAD_IN_PROGRESS
    ));
    assert!(error::coordinator_retriable(
        error::COORDINATOR_NOT_AVAILABLE
    ));
    assert!(error::coordinator_retriable(error::NOT_COORDINATOR));
    assert!(!error::coordinator_retriable(0));
    assert!(!error::coordinator_retriable(error::INVALID_TXN_STATE));
    assert!(Error::broker(error::COORDINATOR_LOAD_IN_PROGRESS, "x").is_retriable());
    assert!(Error::broker(error::COORDINATOR_NOT_AVAILABLE, "x").is_retriable());
}
#[test]
fn offset_commit_load_in_progress_is_not_at_byte_four() {
    use crate::protocol::api_keys::OFFSET_COMMIT;
    use crate::protocol::group::{encode_offset_commit_response, OffsetPartition, OffsetTopic};
    let topics = vec![OffsetTopic {
        topic: "t".into(),
        partitions: vec![OffsetPartition::new(0, 1)],
    }];
    let mut buf = BytesMut::new();
    encode_offset_commit_response(&mut buf, 7, &topics, error::COORDINATOR_LOAD_IN_PROGRESS)
        .unwrap();
    assert_ne!(
        peek_error_code(&buf),
        Some(error::COORDINATOR_LOAD_IN_PROGRESS),
        "throttle + topic-array length must not look like error 14"
    );
    assert_eq!(
        coordinator_error(OFFSET_COMMIT, 7, &buf),
        Some(error::COORDINATOR_LOAD_IN_PROGRESS)
    );
}
#[test]
fn offset_commit_not_coordinator_is_not_at_byte_four() {
    use crate::protocol::api_keys::OFFSET_COMMIT;
    use crate::protocol::group::{encode_offset_commit_response, OffsetPartition, OffsetTopic};
    let topics = vec![OffsetTopic {
        topic: "t".into(),
        partitions: vec![OffsetPartition::new(0, 1)],
    }];
    let mut buf = BytesMut::new();
    encode_offset_commit_response(&mut buf, 7, &topics, error::NOT_COORDINATOR).unwrap();
    assert_ne!(
        peek_error_code(&buf),
        Some(error::NOT_COORDINATOR),
        "throttle + topic-array length must not look like error 16"
    );
    assert_eq!(
        coordinator_error(OFFSET_COMMIT, 7, &buf),
        Some(error::NOT_COORDINATOR)
    );
}
#[test]
fn offset_fetch_not_coordinator_is_not_at_byte_four() {
    use crate::protocol::api_keys::OFFSET_FETCH;
    use crate::protocol::group::{encode_offset_fetch_response, FetchedOffset, FetchedOffsetTopic};
    let topics = vec![FetchedOffsetTopic {
        topic: "t".into(),
        partitions: vec![FetchedOffset::new(0, -1, error::NOT_COORDINATOR)],
    }];
    let mut buf = BytesMut::new();
    encode_offset_fetch_response(&mut buf, 5, "g", &topics, 0).unwrap();
    assert_ne!(
        peek_error_code(&buf),
        Some(error::NOT_COORDINATOR),
        "throttle + topic-array length must not look like error 16"
    );
    assert_eq!(
        coordinator_error(OFFSET_FETCH, 5, &buf),
        Some(error::NOT_COORDINATOR)
    );
}
