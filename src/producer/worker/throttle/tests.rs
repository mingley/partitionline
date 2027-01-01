use super::*;

#[test]
fn broker_throttle_extends_without_zero_or_negative_unmute() {
    let throttle = BrokerThrottle::default();
    assert_eq!(throttle.remaining(), None);
    throttle.observe(10_000);
    let first = *throttle.until.lock();
    for millis in [0, -1, i32::MIN, 1] {
        throttle.observe(millis);
    }
    assert_eq!(*throttle.until.lock(), first);
    throttle.observe(i32::MAX);
    assert!(throttle.remaining().unwrap() > Duration::from_secs(24 * 86400));
    *throttle.until.lock() = Some(Instant::now());
    assert_eq!(throttle.remaining(), None);
    assert!(!throttle.active.load(Ordering::Acquire));
    assert_eq!(*throttle.until.lock(), None);
}
