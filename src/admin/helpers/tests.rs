use super::*;

#[test]
fn unique_topic_names_keep_the_first_copy() {
    assert_eq!(
        unique_names(["orders", "payments", "orders"]),
        ["orders", "payments"]
    );
    assert!(unique_names(std::iter::empty()).is_empty());
}
