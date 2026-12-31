use crate::share::tests::rec;

#[test]
fn share_delivery_returns_its_buffer_when_the_poll_takes_every_record() {
    let mut pending = vec![rec(0, 1), rec(0, 2), rec(0, 3)];
    let all = super::take_delivery(&mut pending, 3);
    assert_eq!(all.len(), 3);
    assert!(pending.is_empty());
    assert_eq!(all.first().map(|record| record.offset), Some(1));
    assert_eq!(all.get(2).map(|record| record.offset), Some(3));
    let mut pending = vec![rec(0, 1), rec(0, 2), rec(0, 3)];
    let head = super::take_delivery(&mut pending, 1);
    assert_eq!(head.len(), 1);
    assert_eq!(head.first().map(|record| record.offset), Some(1));
    assert_eq!(pending.len(), 2);
    assert_eq!(pending.first().map(|record| record.offset), Some(2));
    assert_eq!(pending.get(1).map(|record| record.offset), Some(3));
    assert!(super::take_delivery(&mut pending, 0).is_empty());
    assert_eq!(pending.len(), 2);
}
#[test]
fn share_delivery_reserves_the_returned_buffer_once() {
    let mut pending = Vec::new();
    super::reserve_share_delivery(&mut pending, 8);
    assert!(pending.capacity() >= 8);
    let kept = pending.capacity();
    let taken = std::mem::take(&mut pending);
    assert!(taken.capacity() >= kept);
    assert_eq!(pending.capacity(), 0);
    super::reserve_share_delivery(&mut pending, 8);
    assert!(pending.capacity() >= 8);
    let again = pending.capacity();
    pending.push(rec(0, 1));
    assert_eq!(pending.capacity(), again);
}
#[test]
fn share_fetch_record_buffer_keeps_capacity() {
    let mut spare = Vec::new();
    let mut incoming = super::take_record_buf(&mut spare);
    incoming.push(rec(0, 1));
    incoming.push(rec(0, 2));
    let capacity = incoming.capacity();
    incoming.clear();
    super::park_record_buf(&mut spare, incoming);
    let again = super::take_record_buf(&mut spare);
    assert!(again.capacity() >= capacity);
    assert!(again.is_empty());
}
