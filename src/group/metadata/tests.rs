use super::*;

#[test]
fn consumer_group_metadata_getters_match_java() {
    let md = ConsumerGroupMetadata {
        group_id: "g".into(),
        generation_id: 4,
        member_id: "m".into(),
        group_instance_id: Some("i".into()),
    };
    assert_eq!(md.group_id(), "g");
    assert_eq!(md.generation_id(), 4);
    assert_eq!(md.member_id(), "m");
    assert_eq!(md.group_instance_id(), Some("i"));
    assert_eq!(
        md.to_string(),
        "GroupMetadata(groupId = g, generationId = 4, memberId = m, groupInstanceId = i)"
    );
    let classic = ConsumerGroupMetadata {
        group_id: "g".into(),
        generation_id: 1,
        member_id: "m".into(),
        group_instance_id: None,
    };
    assert!(classic.group_instance_id().is_none());
    assert_eq!(
        classic.to_string(),
        "GroupMetadata(groupId = g, generationId = 1, memberId = m, groupInstanceId = )"
    );
    let unknown = ConsumerGroupMetadata::new("g");
    assert_eq!(ConsumerGroupMetadata::UNKNOWN_GENERATION_ID, -1);
    assert_eq!(ConsumerGroupMetadata::UNKNOWN_MEMBER_ID, "");
    assert_eq!(
        ConsumerGroupMetadata::UNKNOWN_GENERATION_ID,
        JoinGroupRequest::UNKNOWN_GENERATION_ID
    );
    assert_eq!(
        ConsumerGroupMetadata::UNKNOWN_MEMBER_ID,
        JoinGroupRequest::UNKNOWN_MEMBER_ID
    );
    assert_eq!(unknown.group_id(), "g");
    assert_eq!(
        unknown.generation_id(),
        ConsumerGroupMetadata::UNKNOWN_GENERATION_ID
    );
    assert_eq!(
        unknown.member_id(),
        ConsumerGroupMetadata::UNKNOWN_MEMBER_ID
    );
    assert!(unknown.group_instance_id().is_none());
    assert_eq!(
        unknown.to_string(),
        "GroupMetadata(groupId = g, generationId = -1, memberId = , groupInstanceId = )"
    );
}
#[test]
fn group_protocol_matches_java() {
    assert_eq!(GroupProtocol::Classic.as_str(), "CLASSIC");
    assert_eq!(GroupProtocol::Consumer.as_str(), "CONSUMER");
    assert_eq!(GroupProtocol::Classic.to_string(), "CLASSIC");
    assert_eq!(GroupProtocol::Consumer.to_string(), "CONSUMER");
    assert_eq!(GroupProtocol::of("classic"), Some(GroupProtocol::Classic));
    assert_eq!(GroupProtocol::of("CONSUMER"), Some(GroupProtocol::Consumer));
    assert!(GroupProtocol::of("share").is_none());
    assert!(GroupProtocol::of("nope").is_none());
}
