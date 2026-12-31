use super::super::committed::expand_topic_partitions;
use super::super::topics::remember_unique_topic;
use super::*;
use crate::protocol::group::ConsumerProtocolSubscription;

#[test]
fn an_assignment_expands_without_dropping_the_last_name() {
    let orders = "orders-topic-name-is-long".to_string();
    let orders_ptr = orders.as_ptr();
    let expanded = expand_topic_partitions(vec![(orders, vec![1, 0])]);
    assert_eq!(
        expanded
            .first()
            .map(|(topic, partition)| (topic.as_str(), *partition)),
        Some(("orders-topic-name-is-long", 1))
    );
    assert_eq!(
        expanded
            .get(1)
            .map(|(topic, partition)| (topic.as_ptr(), *partition)),
        Some((orders_ptr, 0))
    );
    let mut topics = vec!["orders".to_string()];
    remember_unique_topic(&mut topics, "orders");
    remember_unique_topic(&mut topics, "payments-topic-name-is-long");
    let payments_ptr = topics.get(1).map(|topic| topic.as_ptr());
    remember_unique_topic(&mut topics, "payments-topic-name-is-long");
    assert_eq!(
        topics.iter().map(String::as_str).collect::<Vec<_>>(),
        vec!["orders", "payments-topic-name-is-long"]
    );
    assert_eq!(topics.get(1).map(|topic| topic.as_ptr()), payments_ptr);
}
#[test]
fn range_splits_all_partitions_without_overlap() {
    let members = vec!["b".into(), "a".into()];
    let parts = vec![0, 1, 2, 3];
    let map = assign_range(&members, &parts);
    let mut union: Vec<i32> = map.values().flatten().copied().collect();
    union.sort();
    assert_eq!(union, parts);
    let a = map.get("a").cloned().unwrap_or_default();
    let b = map.get("b").cloned().unwrap_or_default();
    assert!(a.iter().all(|p| !b.contains(p)));
    assert_eq!(a, vec![0, 1]);
    assert_eq!(b, vec![2, 3]);
    let deduped = assign_range(&["a".into(), "a".into(), "b".into()], &[0, 0, 1, -1]);
    assert_eq!(deduped.get("a").cloned().unwrap_or_default(), vec![0]);
    assert_eq!(deduped.get("b").cloned().unwrap_or_default(), vec![1]);
}
#[test]
fn sticky_does_not_assign_one_partition_twice() {
    let members = vec!["a".into(), "b".into()];
    let parts = vec![0, 0, 1, -1];
    let map = assign_sticky(&members, &parts, &HashMap::new());
    let mut union: Vec<i32> = map.values().flatten().copied().collect();
    union.sort_unstable();
    assert_eq!(union, vec![0, 1]);
    let a = map.get("a").cloned().unwrap_or_default();
    let b = map.get("b").cloned().unwrap_or_default();
    assert!(a.iter().all(|p| !b.contains(p)));
}
#[test]
fn sticky_owned_repeat_by_the_same_member_keeps_the_partition() {
    let claims = vec![(
        "a".into(),
        vec![("t".into(), 0), ("t".into(), 0), ("t".into(), 1)],
        4,
    )];
    let got = resolve_sticky_owned_partitions(&claims);
    assert_eq!(
        got.get("a").cloned().unwrap_or_default(),
        vec![("t".into(), 0), ("t".into(), 1)]
    );
}
#[test]
fn sticky_owned_higher_generation_keeps_partition() {
    let claims = vec![
        (
            "a".into(),
            vec![("t".into(), 0), ("t".into(), 1)],
            ConsumerProtocolSubscription::DEFAULT_GENERATION,
        ),
        ("b".into(), vec![("t".into(), 0), ("t".into(), 2)], 3),
    ];
    let got = resolve_sticky_owned_partitions(&claims);
    assert_eq!(
        got.get("a").cloned().unwrap_or_default(),
        vec![("t".into(), 1)]
    );
    assert_eq!(
        got.get("b").cloned().unwrap_or_default(),
        vec![("t".into(), 0), ("t".into(), 2)]
    );
}
#[test]
fn sticky_owned_same_generation_revokes_from_both() {
    let gen = 4;
    let claims = vec![
        ("a".into(), vec![("t".into(), 0)], gen),
        ("b".into(), vec![("t".into(), 0)], gen),
    ];
    let got = resolve_sticky_owned_partitions(&claims);
    assert!(got.get("a").cloned().unwrap_or_default().is_empty());
    assert!(got.get("b").cloned().unwrap_or_default().is_empty());
}
#[test]
fn sticky_owned_later_higher_generation_takes_doubly_claimed() {
    let claims = vec![
        ("a".into(), vec![("t".into(), 0)], 5),
        ("b".into(), vec![("t".into(), 0)], 5),
        ("c".into(), vec![("t".into(), 0)], 6),
    ];
    let got = resolve_sticky_owned_partitions(&claims);
    assert!(got.get("a").cloned().unwrap_or_default().is_empty());
    assert!(got.get("b").cloned().unwrap_or_default().is_empty());
    assert_eq!(
        got.get("c").cloned().unwrap_or_default(),
        vec![("t".into(), 0)]
    );
}
#[test]
fn sticky_keeps_previous_when_still_valid() {
    let members = vec!["a".into(), "b".into()];
    let parts = vec![0, 1, 2, 3];
    let mut prev = HashMap::new();
    let _ = prev.insert("a".into(), vec![2, 3]);
    let _ = prev.insert("b".into(), vec![0, 1]);
    let map = assign_sticky(&members, &parts, &prev);
    assert_eq!(map.get("a").cloned().unwrap_or_default(), vec![2, 3]);
    assert_eq!(map.get("b").cloned().unwrap_or_default(), vec![0, 1]);
}
#[test]
fn sticky_rebalances_when_a_member_joins() {
    let members = vec!["a".into(), "b".into()];
    let parts = vec![0, 1, 2, 3];
    let mut prev = HashMap::new();
    let _ = prev.insert("a".into(), vec![0, 1, 2, 3]);
    let map = assign_sticky(&members, &parts, &prev);
    let a = map.get("a").cloned().unwrap_or_default();
    let b = map.get("b").cloned().unwrap_or_default();
    assert_eq!(a.len(), 2);
    assert_eq!(b.len(), 2);
    let mut union = a;
    union.extend(b);
    union.sort();
    assert_eq!(union, parts);
}
#[test]
fn cooperative_sticky_holds_owned_until_revoke() {
    let members = vec!["a".into(), "b".into()];
    let parts = vec![0, 1, 2, 3];
    let mut prev = HashMap::new();
    let _ = prev.insert("a".into(), vec![0, 1, 2, 3]);
    let first = assign_cooperative_sticky(&members, &parts, &prev);
    assert_eq!(first.get("a").map(Vec::len), Some(2));
    assert_eq!(first.get("b").map(Vec::len), Some(0));
    let mut prev2 = HashMap::new();
    let _ = prev2.insert("a".into(), first.get("a").cloned().unwrap_or_default());
    let _ = prev2.insert("b".into(), Vec::new());
    let second = assign_cooperative_sticky(&members, &parts, &prev2);
    let a = second.get("a").cloned().unwrap_or_default();
    let b = second.get("b").cloned().unwrap_or_default();
    assert_eq!(a.len(), 2);
    assert_eq!(b.len(), 2);
    assert!(a.iter().all(|p| !b.contains(p)));
}
#[test]
fn range_topics_assigns_each_topic_independently() {
    let members = vec!["a".into(), "b".into()];
    let topics = vec![("orders".into(), vec![0, 1]), ("payments".into(), vec![0])];
    let map = assign_range_topics(&members, &topics);
    let a = map.get("a").cloned().unwrap_or_default();
    let b = map.get("b").cloned().unwrap_or_default();
    let mut all = a;
    all.extend(b);
    all.sort();
    assert_eq!(
        all,
        vec![
            ("orders".into(), 0),
            ("orders".into(), 1),
            ("payments".into(), 0),
        ]
    );
}
#[test]
fn sticky_subscribed_keeps_a_previous_owner_and_one_subscription() {
    let subs = vec![
        ("a".into(), vec!["orders".into(), "orders".into()]),
        ("b".into(), vec!["orders".into(), "payments".into()]),
    ];
    let topics = vec![("orders".into(), vec![0, 1]), ("payments".into(), vec![0])];
    let mut prev = HashMap::new();
    let _ = prev.insert("a".into(), vec![("orders".into(), 1)]);
    let map = assign_sticky_subscribed(&subs, &topics, &prev);
    let mut a = map.get("a").cloned().unwrap_or_default();
    let mut b = map.get("b").cloned().unwrap_or_default();
    a.sort();
    b.sort();
    assert!(a.contains(&("orders".into(), 1)));
    assert_eq!(a.len() + b.len(), 3);
    assert!(b.iter().any(|owned| owned.0 == "payments"));
    assert!(!a.iter().any(|owned| owned.0 == "payments"));
}
#[test]
fn range_subscribed_keeps_members_on_their_topics() {
    let subs = vec![
        ("a".into(), vec!["orders".into()]),
        ("b".into(), vec!["payments".into()]),
    ];
    let topics = vec![
        ("orders".into(), vec![0, 1]),
        ("payments".into(), vec![0, 1]),
    ];
    let map = assign_range_subscribed(&subs, &topics);
    let mut a = map.get("a").cloned().unwrap_or_default();
    let mut b = map.get("b").cloned().unwrap_or_default();
    a.sort();
    b.sort();
    assert_eq!(a, vec![("orders".into(), 0), ("orders".into(), 1)]);
    assert_eq!(b, vec![("payments".into(), 0), ("payments".into(), 1)]);
}
