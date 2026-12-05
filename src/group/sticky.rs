//! Group-wide sticky assignment for members with different topic subscriptions.
use std::collections::{BTreeMap, BTreeSet, HashMap};
use std::future::Future;
use std::task::{Context, Poll, Waker};

type Assignment = HashMap<String, Vec<(String, i32)>>;
type Totals<'a> = BTreeMap<&'a str, usize>;

/// All work is local. The cooperative form can pause only at these checkpoints.
#[derive(Default)]
struct Budget<const COOPERATIVE: bool>(usize);

impl<const COOPERATIVE: bool> Budget<COOPERATIVE> {
    async fn step(&mut self) {
        if COOPERATIVE {
            self.0 += 1;
            if self.0 == 1024 {
                self.0 = 0;
                tokio::task::yield_now().await;
            }
        }
    }
}

/// Kafka metadata normally contains 0..N in order. Out-of-order or sparse
/// partition IDs stay distinct without allocating up to the largest ID.
#[derive(Default)]
struct Unassigned {
    claimed: Vec<bool>,
    sparse: BTreeSet<i32>,
    count: usize,
}

impl Unassigned {
    fn insert(&mut self, partition: i32) {
        let Ok(index) = usize::try_from(partition) else {
            return;
        };
        if index == self.claimed.len() {
            self.claimed.push(false);
            if !self.sparse.remove(&partition) {
                self.count += 1;
            }
        } else if index > self.claimed.len() && self.sparse.insert(partition) {
            self.count += 1;
        }
    }

    fn claim(&mut self, partition: i32) -> bool {
        let Ok(index) = usize::try_from(partition) else {
            return false;
        };
        let available = match self.claimed.get_mut(index) {
            Some(slot) => !std::mem::replace(slot, true),
            None => self.sparse.remove(&partition),
        };
        if available {
            self.count -= 1;
        }
        available
    }
}

#[derive(Default)]
struct Topic<'a> {
    remaining: Unassigned,
    by_member: BTreeMap<&'a str, Vec<i32>>,
}

impl<'a> Topic<'a> {
    async fn fill<const C: bool>(&mut self, totals: &mut Totals<'a>, budget: &mut Budget<C>) {
        let remaining = std::mem::take(&mut self.remaining);
        if remaining.count == 0 || self.by_member.is_empty() {
            return;
        }
        let mut load = BTreeSet::new();
        for &member in self.by_member.keys() {
            let _ = load.insert((totals.get(member).copied().unwrap_or(0), member));
            budget.step().await;
        }
        let mut place = |partition| {
            if let Some((count, member)) = load.pop_first() {
                if let Some(bucket) = self.by_member.get_mut(member) {
                    bucket.push(partition);
                }
                let _ = totals.insert(member, count + 1);
                let _ = load.insert((count + 1, member));
            }
        };
        for (index, used) in remaining.claimed.into_iter().enumerate() {
            if !used {
                if let Ok(partition) = i32::try_from(index) {
                    place(partition);
                }
            }
            budget.step().await;
        }
        for partition in remaining.sparse {
            place(partition);
            budget.step().await;
        }
    }

    /// Move only when it strictly reduces the difference in total group
    /// load. A heavily loaded subscriber may own no partition in this topic.
    async fn balance<const C: bool>(
        &mut self,
        totals: &mut Totals<'a>,
        budget: &mut Budget<C>,
    ) -> bool {
        if self.by_member.len() < 2 {
            return false;
        }
        let mut recipients = BTreeSet::new();
        let mut donors = BTreeSet::new();
        for (&member, parts) in &self.by_member {
            let key = (totals.get(member).copied().unwrap_or(0), member);
            let _ = recipients.insert(key);
            if !parts.is_empty() {
                let _ = donors.insert(key);
            }
            budget.step().await;
        }
        let mut moved = false;
        while let (Some(&light), Some(&heavy)) = (recipients.first(), donors.last()) {
            if heavy.0 <= light.0.saturating_add(1) {
                break;
            }
            let Some(from) = self.by_member.get_mut(heavy.1) else {
                break;
            };
            let Some(partition) = from.pop() else {
                break;
            };
            let still_donates = !from.is_empty();
            self.by_member.entry(light.1).or_default().push(partition);
            let _ = recipients.remove(&light);
            let _ = recipients.remove(&heavy);
            let _ = donors.remove(&light);
            let _ = donors.remove(&heavy);
            let lighter = (heavy.0 - 1, heavy.1);
            let heavier = (light.0 + 1, light.1);
            let _ = totals.insert(lighter.1, lighter.0);
            let _ = totals.insert(heavier.1, heavier.0);
            let _ = recipients.insert(lighter);
            let _ = recipients.insert(heavier);
            let _ = donors.insert(heavier);
            if still_donates {
                let _ = donors.insert(lighter);
            }
            moved = true;
            budget.step().await;
        }
        moved
    }
}

pub(super) fn inline(
    members: &[(String, Vec<String>)],
    metadata: &[(String, Vec<i32>)],
    previous: &Assignment,
) -> Assignment {
    // This specialization has no suspension points or runtime dependencies.
    let mut computation = std::pin::pin!(assign::<false>(members, metadata, previous));
    let mut context = Context::from_waker(Waker::noop());
    loop {
        if let Poll::Ready(assignment) = computation.as_mut().poll(&mut context) {
            return assignment;
        }
    }
}

pub(super) async fn assign<const COOPERATIVE: bool>(
    members: &[(String, Vec<String>)],
    metadata: &[(String, Vec<i32>)],
    previous: &Assignment,
) -> Assignment {
    let mut budget = Budget::<COOPERATIVE>::default();
    let mut topics = BTreeMap::<&str, Topic<'_>>::new();
    for (name, partitions) in metadata {
        let topic = topics.entry(name).or_default();
        for &partition in partitions {
            topic.remaining.insert(partition);
            budget.step().await;
        }
        budget.step().await;
    }

    let mut totals = Totals::new();
    for (member, subscriptions) in members {
        let _ = totals.insert(member, 0);
        for name in subscriptions {
            if let Some(topic) = topics.get_mut(name.as_str()) {
                let _ = topic.by_member.entry(member).or_default();
            }
            budget.step().await;
        }
        budget.step().await;
    }
    // Retain all valid prior ownership before assigning any new partition.
    // Member order also breaks ties deterministically in raw duplicate claims.
    for (&member, count) in &mut totals {
        if let Some(owned) = previous.get(member) {
            for (name, partition) in owned {
                if let Some(topic) = topics.get_mut(name.as_str()) {
                    if let Some(bucket) = topic.by_member.get_mut(member) {
                        if topic.remaining.claim(*partition) {
                            bucket.push(*partition);
                            *count += 1;
                        }
                    }
                }
                budget.step().await;
            }
        }
        budget.step().await;
    }

    // Place partitions with the fewest eligible members first. A later move
    // in an overlapping topic may make an earlier topic transferable again.
    let mut order = BTreeSet::new();
    for (&name, topic) in &topics {
        let _ = order.insert((topic.by_member.len(), name));
        budget.step().await;
    }
    for &(_, name) in &order {
        if let Some(topic) = topics.get_mut(name) {
            topic.fill(&mut totals, &mut budget).await;
        }
        budget.step().await;
    }
    loop {
        let (mut low, mut high) = (usize::MAX, 0);
        for &load in totals.values() {
            low = low.min(load);
            high = high.max(load);
            budget.step().await;
        }
        if high <= low.saturating_add(1) {
            break;
        }
        let mut moved = false;
        for &(_, name) in &order {
            if let Some(topic) = topics.get_mut(name) {
                moved |= topic.balance(&mut totals, &mut budget).await;
            }
            budget.step().await;
        }
        if !moved {
            break;
        }
    }

    let mut result = Assignment::new();
    for (member, count) in totals {
        let _ = result.insert(member.to_owned(), Vec::with_capacity(count));
        budget.step().await;
    }
    for (name, _) in metadata {
        if let Some(topic) = topics.remove(name.as_str()) {
            for (member, parts) in topic.by_member {
                if let Some(owned) = result.get_mut(member) {
                    for partition in parts {
                        owned.push((name.clone(), partition));
                        budget.step().await;
                    }
                }
                budget.step().await;
            }
        }
        budget.step().await;
    }
    result
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::group::{
        assign_cooperative_sticky_subscribed, assign_cooperative_sticky_subscribed_cooperative,
        assign_sticky_subscribed, assign_sticky_subscribed_cooperative,
    };

    fn ownership(assignment: &Assignment) -> BTreeMap<(&str, i32), &str> {
        let mut owners = BTreeMap::new();
        for (member, parts) in assignment {
            for (topic, partition) in parts {
                assert!(owners
                    .insert((topic.as_str(), *partition), member.as_str())
                    .is_none());
            }
        }
        owners
    }

    #[tokio::test]
    async fn preserve_or_transfer_across_topics_after_revocation() {
        let members = vec![
            ("rust".into(), vec!["a".into(), "b".into()]),
            ("java".into(), vec!["a".into()]),
        ];
        let topics = vec![
            ("a".into(), vec![0, 1, 2, 3]),
            ("b".into(), vec![0, 1, 2, 3]),
        ];
        let mut previous = Assignment::from([
            ("rust".into(), vec![("a".into(), 0), ("a".into(), 1)]),
            ("java".into(), vec![("a".into(), 2), ("a".into(), 3)]),
        ]);
        previous
            .entry("rust".into())
            .or_default()
            .extend((0..4).map(|p| ("b".into(), p)));
        let eager = assign_sticky_subscribed(&members, &topics, &previous);
        assert_eq!(
            eager,
            assign_sticky_subscribed_cooperative(&members, &topics, &previous).await
        );
        let expected: BTreeMap<_, _> = (0..4)
            .flat_map(|p| [(("a", p), "java"), (("b", p), "rust")])
            .collect();
        assert_eq!(ownership(&eager), expected);
        let revoke = assign_cooperative_sticky_subscribed(&members, &topics, &previous);
        assert_eq!(
            revoke,
            assign_cooperative_sticky_subscribed_cooperative(&members, &topics, &previous).await
        );
        let prior = ownership(&previous);
        let released = ownership(&revoke);
        assert_eq!(released.len(), 6);
        assert!(released.iter().all(|(p, m)| prior.get(p) == Some(m)));
        let settled = assign_cooperative_sticky_subscribed(&members, &topics, &revoke);
        assert_eq!(ownership(&settled), expected);
        assert_eq!(
            ownership(&assign_cooperative_sticky_subscribed(
                &members, &topics, &settled
            )),
            expected
        );
    }

    #[tokio::test]
    async fn two_conflicting_raw_claims_both_revoke_before_a_new_assignment() {
        let both = vec!["a".to_owned(), "b".to_owned()];
        let members = vec![("x".into(), both.clone()), ("y".into(), both)];
        let metadata = vec![("a".into(), vec![0]), ("b".into(), vec![0])];
        let duplicate = vec![("a".into(), 0), ("a".into(), 0)];
        let previous = Assignment::from([("x".into(), duplicate.clone()), ("y".into(), duplicate)]);
        let revoke = assign_cooperative_sticky_subscribed(&members, &metadata, &previous);
        assert!(!ownership(&revoke).contains_key(&("a", 0)));
        assert_eq!(
            revoke,
            assign_cooperative_sticky_subscribed_cooperative(&members, &metadata, &previous).await
        );
        let settled = assign_cooperative_sticky_subscribed(&members, &metadata, &revoke);
        assert_eq!(ownership(&settled).len(), 2);
    }

    #[test]
    fn sparse_metadata_and_overlapping_subscriptions_settle_without_a_transferable_gap() {
        let topics = vec![
            ("a".to_owned(), vec![4, 1, 1, -1, 0]),
            ("b".to_owned(), vec![i32::MAX, 7, 0, i32::MAX]),
            ("a".to_owned(), vec![0, 3, 4]),
        ];
        let valid = [
            ("a", 0),
            ("a", 1),
            ("a", 3),
            ("a", 4),
            ("b", 0),
            ("b", 7),
            ("b", i32::MAX),
        ];
        for masks in 0_u32..64 {
            let members: Vec<_> = (0..3)
                .map(|i| {
                    let mask = (masks >> (i * 2)) & 3;
                    let subs = ["a", "b", "a"]
                        .into_iter()
                        .filter(|name| mask & if *name == "a" { 1 } else { 2 } != 0)
                        .map(str::to_owned)
                        .collect::<Vec<_>>();
                    (format!("m{i}"), subs)
                })
                .collect();
            for seed in 0..4 {
                let mut previous = Assignment::new();
                for (i, &(t, p)) in valid.iter().enumerate() {
                    let m = format!("m{}", (i * seed + seed) % 4);
                    previous.entry(m).or_default().push((t.into(), p));
                }
                let eager = assign_sticky_subscribed(&members, &topics, &previous);
                let owners = ownership(&eager);
                for &(t, p) in &valid {
                    let eligible: Vec<_> = members
                        .iter()
                        .filter(|(_, s)| s.iter().any(|v| v == t))
                        .map(|(m, _)| m)
                        .collect();
                    if eligible.is_empty() {
                        assert!(!owners.contains_key(&(t, p)));
                        continue;
                    }
                    let owner = owners.get(&(t, p)).copied().unwrap_or_default();
                    assert!(eligible.iter().any(|m| m.as_str() == owner));
                    let high = eager.get(owner).map_or(0, Vec::len);
                    for member in eligible {
                        assert!(high <= eager.get(member).map_or(0, Vec::len) + 1);
                    }
                }
                assert_eq!(eager.len(), 3);
                let mut reverse = members.clone();
                reverse.reverse();
                let mut reversed_topics = topics.clone();
                reversed_topics.reverse();
                assert_eq!(
                    ownership(&assign_sticky_subscribed(
                        &reverse,
                        &reversed_topics,
                        &previous
                    )),
                    owners
                );
                let mut settled = false;
                for _ in 0..8 {
                    let round = assign_cooperative_sticky_subscribed(&members, &topics, &previous);
                    let earlier = ownership(&previous);
                    let now = ownership(&round);
                    assert!(now
                        .iter()
                        .all(|(part, member)| earlier.get(part).is_none_or(|v| v == member)));
                    if now == earlier {
                        settled = now.len() == owners.len();
                        break;
                    }
                    previous = round;
                }
                assert!(settled, "eligibility mask {masks}, ownership seed {seed}");
            }
        }
    }

    #[tokio::test]
    async fn large_multi_topic_assignment_yields_before_completing_and_can_restart() {
        let members = vec![("m".into(), vec!["a".into(), "b".into()])];
        let topics = vec![("a".into(), (0..8192).collect()), ("b".into(), vec![0])];
        let prev = Assignment::new();
        {
            let mut work = std::pin::pin!(assign_sticky_subscribed_cooperative(
                &members, &topics, &prev
            ));
            let first = std::future::poll_fn(|cx| Poll::Ready(work.as_mut().poll(cx))).await;
            assert!(first.is_pending());
        }
        let result = assign_sticky_subscribed_cooperative(&members, &topics, &prev).await;
        assert_eq!(ownership(&result).len(), 8193);
        assert_eq!(result, assign_sticky_subscribed(&members, &topics, &prev));
    }
}
