use super::super::fetch_apply::defined_position;
use super::*;

#[test]
fn lag_counts_buffered_records_and_does_not_go_negative() {
    assert_eq!(partition_lag(5, 2), Some(3));
    assert_eq!(partition_lag(5, 5), Some(0));
    assert_eq!(partition_lag(2, 5), Some(0));
    assert_eq!(partition_lag(-1, 0), None);
    assert_eq!(partition_lag(5, -1), None);
    assert_eq!(defined_position(0), Some(0));
    assert_eq!(defined_position(4), Some(4));
    assert_eq!(defined_position(-1), None);
}
