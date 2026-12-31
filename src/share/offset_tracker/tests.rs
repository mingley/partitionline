use super::*;
use std::collections::HashSet;

#[test]
fn in_order_share_offsets_do_not_spill() {
    let mut cursors = HashMap::new();
    assert!(super::note_share_offset(&mut cursors, 0, 1));
    assert!(super::note_share_offset(&mut cursors, 0, 2));
    assert!(super::note_share_offset(&mut cursors, 1, 2));
    assert!(cursors.values().all(|cursor| cursor.ranges.is_none()));
    assert!(!super::note_share_offset(&mut cursors, 0, 2));
    let mut cursors = HashMap::new();
    assert!(super::note_share_offset(&mut cursors, 0, 5));
    assert!(super::note_share_offset(&mut cursors, 0, 3));
    assert!(super::note_share_offset(&mut cursors, 0, 4));
    assert!(!super::note_share_offset(&mut cursors, 0, 5));
}
#[test]
fn share_offset_identity_includes_topic_and_partition() {
    let mut cursors = HashMap::new();
    let orders = ([1; 16], 0);
    let payments = ([2; 16], 0);
    assert!(super::note_share_offset(&mut cursors, orders, 0));
    assert!(super::note_share_offset(&mut cursors, payments, 0));
    assert!(!super::note_share_offset(&mut cursors, orders, 0));
}
#[test]
fn share_offset_tracker_rejects_older_duplicates_after_reordering() {
    let mut cursors = HashMap::new();
    for offset in [1, 2, 3] {
        assert!(super::note_share_offset(&mut cursors, 0, offset));
    }
    assert!(!super::note_share_offset(&mut cursors, 0, 1));
    assert!(!super::note_share_offset(&mut cursors, 0, 2));
    for offset in [6, 4, 5] {
        assert!(super::note_share_offset(&mut cursors, 0, offset));
    }
    assert!(!super::note_share_offset(&mut cursors, 0, 6));
    assert!(super::note_share_offset(&mut cursors, 0, i64::MIN));
    assert!(super::note_share_offset(&mut cursors, 0, i64::MAX));
    assert!(!super::note_share_offset(&mut cursors, 0, i64::MIN));

    let mut cursors = HashMap::new();
    let mut reference = HashSet::new();
    for index in 0_i64..10_000 {
        let offset = (index * 7_919) % 1_009;
        assert_eq!(
            super::note_share_offset(&mut cursors, 0, offset),
            reference.insert(offset),
        );
    }
}
