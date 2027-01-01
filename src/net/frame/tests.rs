use super::*;
use bytes::BytesMut;

#[test]
fn a_full_frame_split_reserves_the_next_read() {
    let mut buf = BytesMut::new();
    assert_eq!(buf.capacity(), 0);
    restore_read_capacity(&mut buf, 32);
    assert!(buf.capacity() >= 32);
    let kept = buf.capacity();
    restore_read_capacity(&mut buf, 32);
    assert_eq!(buf.capacity(), kept);

    let mut filled = BytesMut::with_capacity(8);
    filled.extend_from_slice(&[1, 2, 3, 4, 5, 6, 7, 8]);
    let taken = filled.len();
    let frame = filled.split_to(taken);
    let spare = filled.capacity();
    restore_read_capacity(&mut filled, taken);
    if spare == 0 {
        assert!(filled.capacity() >= taken);
    } else {
        assert_eq!(filled.capacity(), spare);
    }
    assert!(filled.is_empty());
    drop(frame);
}

#[test]
fn reserve_frame_grows_once_to_known_size() {
    let mut buf = BytesMut::with_capacity(8);
    buf.extend_from_slice(&[0, 0, 0, 16]);
    reserve_frame(&mut buf, 4 + 1_000_000);
    assert!(buf.capacity() >= 1_000_004);
    assert_eq!(buf.len(), 4);
}

#[test]
fn next_read_fills_only_the_open_frame() {
    let mut buf = BytesMut::new();
    let (budget, end) = next_read(&buf, &mut 0);
    assert_eq!(budget, FIRST_READ);
    assert!(end.is_none());

    buf.extend_from_slice(&[0, 1]);
    let (budget, end) = next_read(&buf, &mut 0);
    assert_eq!(budget, FIRST_READ);
    assert!(end.is_none());

    let mut framed = BytesMut::new();
    framed.extend_from_slice(&3i32.to_be_bytes());
    framed.extend_from_slice(b"one");
    let (budget, end) = next_read(&framed, &mut 0);
    assert_eq!(budget, FIRST_READ);
    assert!(end.is_none());

    let at = framed.len();
    framed.extend_from_slice(&1i32.to_be_bytes());
    let (budget, end) = next_read(&framed, &mut 0);
    assert_eq!(budget, 1);
    assert_eq!(end, Some(at + 5));

    let mut illegal = BytesMut::new();
    illegal.extend_from_slice(&i32::MAX.to_be_bytes());
    let (budget, end) = next_read(&illegal, &mut 0);
    assert_eq!(budget, FIRST_READ);
    assert!(end.is_none());
}

#[test]
fn reserve_frame_is_noop_when_already_filled() {
    let mut buf = BytesMut::with_capacity(32);
    buf.extend_from_slice(&[0u8; 16]);
    let cap = buf.capacity();
    reserve_frame(&mut buf, 8);
    assert_eq!(buf.capacity(), cap);
    assert_eq!(buf.len(), 16);
}
