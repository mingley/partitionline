use super::*;

#[test]
fn response_reservation_uses_length_and_caps_untrusted_counts() {
    let mut reused = Vec::with_capacity(8);
    reused.extend([1_u8, 2, 3]);
    reserve_additional(&mut reused, 7).unwrap();
    assert!(reused.capacity() >= 10);
    let mut hostile = Vec::<u8>::new();
    reserve_additional(&mut hostile, usize::MAX).unwrap();
    assert!(hostile.capacity() <= 256);
}
