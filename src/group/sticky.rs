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

    async fn distribute<const C: bool>(self, mut place: impl FnMut(i32), budget: &mut Budget<C>) {
        for (index, used) in self.claimed.into_iter().enumerate() {
            if !used {
                if let Ok(partition) = i32::try_from(index) {
                    place(partition);
                }
            }
            budget.step().await;
        }
        for partition in self.sparse {
            place(partition);
            budget.step().await;
        }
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
        let mut buckets = Vec::with_capacity(self.by_member.len());
        let mut smallest = usize::MAX;
        let mut largest = 0;
        for (&member, parts) in &mut self.by_member {
            let count = totals.get(member).copied().unwrap_or(0);
            smallest = smallest.min(count);
            largest = largest.max(count);
            buckets.push((member, count, parts));
            budget.step().await;
        }
        if smallest == largest {
            // With equal group totals, repeated least-loaded selection is a
            // round robin in member-id order. Keep the per-member buckets
            // borrowed while placing, then update global totals once.
            let mut next = 0;
            let member_count = buckets.len();
            let per_member = remaining.count / member_count;
            let extra = remaining.count % member_count;
            remaining
                .distribute(
                    |partition| {
                        if let Some((_, _, parts)) = buckets.get_mut(next) {
                            parts.push(partition);
                        }
                        next += 1;
                        if next == member_count {
                            next = 0;
                        }
                    },
                    budget,
                )
                .await;
            for (index, (member, count, _)) in buckets.into_iter().enumerate() {
                let _ = totals.insert(member, count + per_member + usize::from(index < extra));
                budget.step().await;
            }
        } else {
            let mut load = BTreeSet::new();
            for (index, (_, count, _)) in buckets.iter().enumerate() {
                let _ = load.insert((*count, index));
                budget.step().await;
            }
            remaining
                .distribute(
                    |partition| {
                        if let Some((count, index)) = load.pop_first() {
                            if let Some((_, total, parts)) = buckets.get_mut(index) {
                                parts.push(partition);
                                *total = count + 1;
                                let _ = load.insert((*total, index));
                            }
                        }
                    },
                    budget,
                )
                .await;
            for (member, count, _) in buckets {
                let _ = totals.insert(member, count);
                budget.step().await;
            }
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
            let donor_after = (heavy.0 - 1, heavy.1);
            let recipient_after = (light.0 + 1, light.1);
            let _ = totals.insert(donor_after.1, donor_after.0);
            let _ = totals.insert(recipient_after.1, recipient_after.0);
            let _ = recipients.insert(donor_after);
            let _ = recipients.insert(recipient_after);
            let _ = donors.insert(recipient_after);
            if still_donates {
                let _ = donors.insert(donor_after);
            }
            moved = true;
            budget.step().await;
        }
        moved
    }
}

pub(super) struct Plan {
    pub(super) assignment: Assignment,
    check_revocations: bool,
}

impl Plan {
    pub(super) fn cooperative(self, previous: &Assignment) -> Assignment {
        if self.check_revocations {
            super::cooperative_filter(self.assignment, previous)
        } else {
            self.assignment
        }
    }

    pub(super) async fn cooperative_async(self, previous: &Assignment) -> Assignment {
        if self.check_revocations {
            super::cooperative_filter_cooperative(self.assignment, previous).await
        } else {
            self.assignment
        }
    }
}

pub(super) fn inline(
    members: &[(String, Vec<String>)],
    metadata: &[(String, Vec<i32>)],
    previous: &Assignment,
) -> Plan {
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
) -> Plan {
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
    let mut retained = 0usize;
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
        retained += *count;
        budget.step().await;
    }

    let mut prior_claims = 0usize;
    for parts in previous.values() {
        prior_claims = prior_claims.saturating_add(parts.len());
        budget.step().await;
    }
    // If every previous claim was retained, each newly placed partition was
    // genuinely unclaimed. Only a rejected claim or a balancing move can
    // then require comparing the result against old owners for KIP-429.
    let mut check_revocations = retained != prior_claims;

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
        check_revocations |= prior_claims != 0;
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
    Plan {
        assignment: result,
        check_revocations,
    }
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
    async fn single_topic_keeps_valid_claims_and_waits_for_ineligible_owners() {
        let members = vec![
            ("active".into(), vec!["a".into()]),
            ("unsubscribed".into(), Vec::new()),
        ];
        let topics = vec![("a".into(), vec![0, 1, 2])];
        let previous = Assignment::from([
            ("active".into(), vec![("a".into(), 0)]),
            ("unsubscribed".into(), vec![("a".into(), 1)]),
            ("departed".into(), vec![("a".into(), 2)]),
        ]);
        let first = assign_cooperative_sticky_subscribed(&members, &topics, &previous);
        assert_eq!(ownership(&first), BTreeMap::from([(("a", 0), "active")]));
        assert_eq!(
            first,
            assign_cooperative_sticky_subscribed_cooperative(&members, &topics, &previous).await
        );
        let settled = assign_cooperative_sticky_subscribed(&members, &topics, &first);
        assert_eq!(
            ownership(&settled),
            (0..3).map(|p| (("a", p), "active")).collect()
        );
        assert_eq!(
            settled,
            assign_cooperative_sticky_subscribed_cooperative(&members, &topics, &settled).await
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
