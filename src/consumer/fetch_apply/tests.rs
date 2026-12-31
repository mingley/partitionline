use super::super::assignment::{require_fetch_offset, require_partition};
use super::*;

#[test]
fn an_aborted_interval_is_remembered_once() {
    let mut intervals = AbortedIntervals::default();
    intervals.extend(&[(7, 1), (7, 1), (8, 4)]);
    assert_eq!(intervals.pending.len(), 2);
    assert_eq!(intervals.pending_keys.len(), 2);
    intervals.advance(1);
    assert!(intervals.pending_keys.contains(&(4, 8)));
    assert!(!intervals.pending_keys.contains(&(1, 7)));
    assert_eq!(intervals.active.get(&7), Some(&1));
    intervals.extend(&[(7, 1), (9, 2)]);
    assert!(!intervals.pending_keys.contains(&(1, 7)));
    assert!(intervals.pending_keys.contains(&(2, 9)));
    intervals.abort(7);
    intervals.extend(&[(7, 1)]);
    assert_eq!(intervals.pending.len(), 2);
    assert!(!intervals.pending_keys.contains(&(1, 7)));
    assert!(intervals.completed.contains(&(7, 1)));
}
#[test]
fn a_negative_fetch_offset_is_rejected() {
    assert!(require_fetch_offset(-1).is_err());
    assert!(require_fetch_offset(0).is_ok());
    assert!(require_partition(-1).is_err());
    assert!(require_partition(0).is_ok());
}
#[test]
fn a_position_past_the_high_watermark_is_truncated() {
    assert!(!position_past_high_watermark(2, 2));
    assert!(position_past_high_watermark(3, 2));
    assert!(!position_past_high_watermark(3, -1));
    assert!(position_before_log_start(1, 2));
    assert!(!position_before_log_start(2, 2));
    assert!(!position_before_log_start(0, -1));
    assert!(log_boundary_conflict(5, 2));
    assert!(!log_boundary_conflict(2, 2));
    assert!(!log_boundary_conflict(1, 4));
    assert!(!log_boundary_conflict(-1, 4));
    assert!(record_is_visible(1, 2));
    assert!(!record_is_visible(2, 2));
    assert!(record_is_visible(9, -1));
    assert!(!record_is_retained(1, 2));
    assert!(record_is_retained(2, 2));
    assert!(record_is_retained(0, -1));
    assert_eq!(cap_fetch_cursor(5, 2), 2);
    assert_eq!(cap_fetch_cursor(1, 2), 1);
    assert_eq!(cap_fetch_cursor(5, -1), 5);
}
#[test]
fn a_saturated_batch_count_does_not_jump_the_fetch_cursor() {
    let record = |offset| crate::protocol::records::Record {
        offset,
        timestamp: 0,
        key: None,
        value: None,
        headers: Vec::new(),
    };
    let mut batch = crate::RecordBatch::from_records(vec![record(0), record(0), record(0)]);
    batch.base_offset = i64::MAX - 1;
    for item in &mut batch.records {
        item.offset = i64::MAX - 2;
    }
    assert_eq!(batch_fetch_end(&batch).unwrap(), i64::MAX - 1);
    assert_eq!(
        fetch_end_after(None, Some(i64::MAX - 2)).unwrap(),
        i64::MAX - 1
    );
    assert_eq!(fetch_end_after(Some(11), Some(1)).unwrap(), 11);
    assert_eq!(fetch_end_after(Some(2), Some(5)).unwrap(), 6);
    let mut normal = crate::RecordBatch::from_records(vec![record(0), record(0)]);
    normal.records[0].offset = 0;
    normal.records[1].offset = 4;
    assert_eq!(batch_fetch_end(&normal).unwrap(), 5);
}
