use super::*;

#[test]
fn group_type_and_state_match_java() {
    assert_eq!(GroupType::Classic.as_str(), "Classic");
    assert_eq!(GroupType::parse("classic"), GroupType::Classic);
    assert_eq!(GroupType::parse("CONSUMER"), GroupType::Consumer);
    assert_eq!(GroupType::parse("Unknown"), GroupType::Unknown);
    assert_eq!(GroupType::parse("Streams"), GroupType::Unknown);
    assert_eq!(GroupType::parse("nope"), GroupType::Unknown);
    assert_eq!(GroupState::Stable.as_str(), "Stable");
    assert_eq!(GroupState::parse("stable"), GroupState::Stable);
    assert_eq!(
        GroupState::parse("PreparingRebalance"),
        GroupState::PreparingRebalance
    );
    // Java keys `toString().toUpperCase()`, not the enum name: underscore
    // form is UNKNOWN, same as `GroupState.parse("PREPARING_REBALANCE")`.
    assert_eq!(
        GroupState::parse("PREPARING_REBALANCE"),
        GroupState::Unknown
    );
    assert_eq!(GroupState::parse("Unknown"), GroupState::Unknown);
    assert_eq!(GroupState::parse("nope"), GroupState::Unknown);
    assert_eq!(
        GroupState::group_states_for_type(GroupType::Share),
        &[GroupState::Stable, GroupState::Dead, GroupState::Empty]
    );
    assert!(GroupState::group_states_for_type(GroupType::Unknown).is_empty());
    let listed = ListedGroup {
        group_id: "g".into(),
        protocol_type: "consumer".into(),
        group_state: "Stable".into(),
        group_type: "classic".into(),
    };
    assert_eq!(listed.group_state(), GroupState::Stable);
    assert_eq!(listed.group_type(), GroupType::Classic);
    assert_eq!(listed.group_id(), "g");
    assert_eq!(listed.protocol(), "consumer");
    assert!(!listed.is_simple_consumer_group());
    assert_eq!(
        listed.to_string(),
        "(groupId='g', type=Classic, protocol='consumer', groupState=Stable)"
    );
    assert_eq!(
        ListedGroup::new("g").to_string(),
        "(groupId='g', type=none, protocol='', groupState=none)"
    );
    let simple = ListedGroup {
        group_id: "s".into(),
        protocol_type: String::new(),
        group_state: "Empty".into(),
        group_type: "classic".into(),
    };
    assert!(simple.is_simple_consumer_group());
    assert_eq!(simple.protocol(), "");
    let consumer = ConsumerGroupDescription::Consumer({
        let mut g = DescribedConsumerGroup::new("g-cons", 0);
        g.group_state = "Stable".into();
        g.group_epoch = 4;
        g.assignment_epoch = 5;
        g.assignor_name = "uniform".into();
        g
    });
    assert_eq!(consumer.group_id(), "g-cons");
    assert_eq!(consumer.group_state(), "Stable");
    assert_eq!(consumer.partition_assignor(), "uniform");
    assert_eq!(consumer.group_type(), GroupType::Consumer);
    assert_eq!(consumer.group_epoch(), Some(4));
    assert_eq!(consumer.target_assignment_epoch(), Some(5));
    assert!(!consumer.is_simple_consumer_group());
    assert!(consumer.is_consumer_protocol());
    let classic = ConsumerGroupDescription::Classic({
        let mut g = DescribedGroup::new("g-classic", 0);
        g.group_state = "Stable".into();
        g.protocol_type = "consumer".into();
        g.protocol_data = "range".into();
        g
    });
    assert_eq!(classic.partition_assignor(), "range");
    assert_eq!(classic.group_type(), GroupType::Classic);
    assert!(classic.group_epoch().is_none());
    assert!(classic.target_assignment_epoch().is_none());
    assert!(!classic.is_simple_consumer_group());
    assert!(!classic.is_consumer_protocol());
    let simple_desc = ConsumerGroupDescription::Classic(DescribedGroup::new("s", 0));
    assert!(simple_desc.is_simple_consumer_group());
    assert_eq!(simple_desc.partition_assignor(), "");
}
