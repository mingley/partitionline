use super::*;
use crate::protocol::share::{
    ACK_ACCEPT as SHARE_ACK_ACCEPT, ACK_REJECT as SHARE_ACK_REJECT,
    ACK_RELEASE as SHARE_ACK_RELEASE,
};

#[test]
fn acknowledge_type_matches_java() {
    assert_eq!(AcknowledgeType::Accept.id(), SHARE_ACK_ACCEPT);
    assert_eq!(AcknowledgeType::Release.id(), SHARE_ACK_RELEASE);
    assert_eq!(AcknowledgeType::Reject.id(), SHARE_ACK_REJECT);
    assert_eq!(AcknowledgeType::Accept.id(), 1);
    assert_eq!(AcknowledgeType::Release.id(), 2);
    assert_eq!(AcknowledgeType::Reject.id(), 3);
    assert_eq!(
        AcknowledgeType::from_id(SHARE_ACK_ACCEPT),
        Some(AcknowledgeType::Accept)
    );
    assert_eq!(
        AcknowledgeType::from_id(SHARE_ACK_RELEASE),
        Some(AcknowledgeType::Release)
    );
    assert_eq!(
        AcknowledgeType::from_id(SHARE_ACK_REJECT),
        Some(AcknowledgeType::Reject)
    );
    assert_eq!(AcknowledgeType::from_id(0), None);
    assert_eq!(AcknowledgeType::from_id(4), Some(AcknowledgeType::Renew));
    assert_eq!(AcknowledgeType::Renew.id(), 4);
    assert_eq!(AcknowledgeType::Renew.to_string(), "renew");
    assert_eq!(AcknowledgeType::from_id(5), None);
    assert_eq!(AcknowledgeType::Accept.to_string(), "accept");
    assert_eq!(AcknowledgeType::Release.to_string(), "release");
    assert_eq!(AcknowledgeType::Reject.to_string(), "reject");
    assert_eq!(AcknowledgeType::Accept.as_str(), "accept");
}
#[test]
fn share_request_metadata_matches_java() {
    let id = Uuid::ONE_UUID;
    assert_eq!(ShareRequestMetadata::INITIAL_EPOCH, 0);
    assert_eq!(ShareRequestMetadata::FINAL_EPOCH, -1);
    let initial = ShareRequestMetadata::initial_epoch(id);
    assert_eq!(initial.member_id(), id);
    assert_eq!(initial.epoch(), ShareRequestMetadata::INITIAL_EPOCH);
    assert!(initial.is_new_session());
    assert!(initial.is_full());
    assert!(!initial.is_final_epoch());
    let fin = initial.final_epoch();
    assert_eq!(fin.member_id(), id);
    assert_eq!(fin.epoch(), ShareRequestMetadata::FINAL_EPOCH);
    assert!(fin.is_final_epoch());
    assert!(fin.is_full());
    assert!(!fin.is_new_session());
    let mid = ShareRequestMetadata::new(id, 3);
    assert!(!mid.is_full());
    assert!(!mid.is_new_session());
    assert!(!mid.is_final_epoch());
    assert_eq!(
        ShareRequestMetadata::next_epoch(-1),
        ShareRequestMetadata::FINAL_EPOCH
    );
    assert_eq!(
        ShareRequestMetadata::next_epoch(-2),
        ShareRequestMetadata::FINAL_EPOCH
    );
    assert_eq!(
        ShareRequestMetadata::next_epoch(ShareRequestMetadata::INITIAL_EPOCH),
        1
    );
    assert_eq!(ShareRequestMetadata::next_epoch(i32::MAX), 1);
    assert_eq!(
        initial.next_epoch_metadata(),
        ShareRequestMetadata::new(id, 1)
    );
    assert_eq!(
        ShareRequestMetadata::new(id, i32::MAX).next_epoch_metadata(),
        ShareRequestMetadata::new(id, 1)
    );
    assert_eq!(
        fin.next_epoch_metadata(),
        ShareRequestMetadata::new(id, ShareRequestMetadata::FINAL_EPOCH)
    );
    assert_eq!(
        mid.next_close_existing_attempt_new(),
        ShareRequestMetadata::initial_epoch(id)
    );
    assert_eq!(
        initial.to_string(),
        format!("(memberId={id}, epoch=INITIAL)")
    );
    assert_eq!(fin.to_string(), format!("(memberId={id}, epoch=FINAL)"));
    assert_eq!(mid.to_string(), format!("(memberId={id}, epoch=3)"));
    assert_eq!(
        ShareRequestMetadata::initial_epoch(Uuid::ZERO_UUID).to_string(),
        format!("(memberId={}, epoch=INITIAL)", Uuid::ZERO_UUID)
    );
}
