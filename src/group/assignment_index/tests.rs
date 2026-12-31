use super::*;

#[tokio::test]
async fn revoked_partitions_match_by_borrowed_topic_name() {
    let revoked = vec![
        ("orders".to_owned(), 0),
        ("orders".to_owned(), 2),
        ("payments".to_owned(), 1),
        ("orders".to_owned(), 0),
    ];
    let index = index_revoked(&revoked);
    assert!(revoked_contains(&index, "orders", 0));
    assert!(revoked_contains(&index, "orders", 2));
    assert!(revoked_contains(&index, "payments", 1));
    assert!(!revoked_contains(&index, "orders", 1));
    assert!(!revoked_contains(&index, "payments", 0));
    assert!(!revoked_contains(&index, "other", 0));
    assert_eq!(index.get("orders").map(HashSet::len), Some(2));
}
