use super::*;

#[tokio::test(flavor = "current_thread")]
async fn joined_topics_keep_the_first_name() {
    let mut topics = vec!["orders".to_string()];
    let mut seen = HashSet::new();
    remember_existing_topics(&mut seen, &topics);
    extend_unique_topics(
        &mut topics,
        &mut seen,
        &[
            "orders".to_string(),
            "payments".to_string(),
            "orders".to_string(),
        ],
    );
    assert_eq!(
        topics.iter().map(String::as_str).collect::<Vec<_>>(),
        vec!["orders", "payments"]
    );
}
#[test]
fn collect_topics_keeps_the_first_copy() {
    let topics = collect_topics(["orders", "payments", "orders"]).unwrap();
    assert_eq!(topics, vec!["orders".to_string(), "payments".to_string()]);
    assert!(collect_topics(Vec::<String>::new()).is_err());
}
#[test]
fn filter_matching_topics_skips_internal_and_sorts() {
    let names = filter_matching_topics(
        [
            "z-a",
            "__consumer_offsets",
            "a-1",
            "a-1",
            "",
            "b-1",
            "bad name",
            ".",
            "..",
        ],
        |n| n.starts_with("a-") || n.starts_with("z-") || n == "bad name" || n == "." || n == "..",
    );
    assert_eq!(names, vec!["a-1".to_string(), "z-a".to_string()]);
}
