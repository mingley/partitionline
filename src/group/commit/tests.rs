use super::*;

#[test]
fn a_commit_uses_the_fetched_epoch_ahead_of_metadata() {
    assert_eq!(commit_position_epoch(Some(1), 4, 9), 1);
    assert_eq!(commit_position_epoch(None, 4, 9), 4);
    assert_eq!(commit_position_epoch(None, -1, 9), 9);
    assert_eq!(commit_position_epoch(Some(-1), -1, 9), 9);
}
#[test]
fn a_reset_position_is_not_committed() {
    assert!(position_is_committable(0));
    assert!(position_is_committable(4));
    assert!(!position_is_committable(-1));
}
