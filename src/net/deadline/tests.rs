use super::*;
use crate::error::Error;
use std::time::Duration;

#[test]
fn deadline_contract_tracks_remaining_and_expiration() {
    let deadline = Deadline::from_timeout(Duration::from_millis(200));
    assert!(!deadline.is_expired());
    assert!(deadline.check_expired().is_ok());
    let rem = deadline.remaining().unwrap();
    assert!(rem > Duration::ZERO && rem <= Duration::from_millis(200));

    let expired = Deadline::at(TokioInstant::now() - Duration::from_millis(10));
    assert!(expired.is_expired());
    assert!(matches!(expired.check_expired(), Err(Error::Timeout)));
    assert!(matches!(expired.remaining(), Err(Error::Timeout)));
}

#[tokio::test]
async fn deadline_run_io_enforces_budget() {
    let deadline = Deadline::from_timeout(Duration::from_millis(30));
    let res = deadline
        .run_io(async {
            tokio::time::sleep(Duration::from_millis(100)).await;
            Ok::<(), std::io::Error>(())
        })
        .await;
    assert!(matches!(res, Err(Error::Timeout)));
}
