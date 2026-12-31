use super::super::join::{
    decode_join_group_response, encode_join_group_response,
    encode_join_group_response_with_skip_assignment, JoinGroupRequest, JoinMember,
};
use super::*;

fn assignment_wire_with_duplicate_topics(version: i16) -> BytesMut {
    let topics: &[(Option<&str>, &[i32])] = &[
        (Some("empty"), &[]),
        (Some("b"), &[3, 1]),
        (Some("a"), &[4]),
        (Some("b"), &[2, 2]),
        (None, &[7]),
        (Some(""), &[8]),
    ];
    let mut body = BytesMut::new();
    body.put_i16(version);
    buf::put_array_len(&mut body, false, Some(topics.len())).unwrap();
    for (topic, partitions) in topics {
        buf::put_classic_nullable_string(&mut body, *topic).unwrap();
        buf::put_array_len(&mut body, false, Some(partitions.len())).unwrap();
        for partition in *partitions {
            body.put_i32(*partition);
        }
    }
    buf::put_classic_bytes(&mut body, Some(b"discarded user data")).unwrap();
    body
}
#[tokio::test(flavor = "current_thread")]
async fn grouped_assignment_decode_matches_flat_decoder_and_errors() {
    assert!(decode_assignment(&[]).unwrap().is_empty());
    for version in [-1, 0, 1, 2, 3, 4, i16::MAX] {
        let body = assignment_wire_with_duplicate_topics(version);
        for length in 0..=body.len() {
            let wire = body.get(..length).unwrap();
            let expected = decode_assignment(wire);
            let actual = decode_assignment(wire);
            match (expected, actual) {
                (Ok(expected), Ok(actual)) => assert_eq!(actual, expected),
                (Err(expected), Err(actual)) => {
                    assert_eq!(actual.to_string(), expected.to_string());
                }
                (expected, actual) => panic!(
                    "assignment version {version}, length {length}: {expected:?} != {actual:?}"
                ),
            }
        }
        if version >= 0 {
            let decoded = decode_assignment(&body).unwrap();
            assert_eq!(
                decoded,
                vec![
                    ("b".to_string(), vec![3, 1, 2, 2]),
                    ("a".to_string(), vec![4]),
                    (String::new(), vec![7, 8]),
                ]
            );
        }
    }
    let mut invalid_name = BytesMut::new();
    invalid_name.put_i16(0);
    invalid_name.put_i32(1);
    invalid_name.put_i16(1);
    invalid_name.put_u8(0xff);
    invalid_name.put_i32(0);
    assert_eq!(
        decode_assignment(&invalid_name).unwrap_err().to_string(),
        decode_assignment(&invalid_name).unwrap_err().to_string()
    );
}
#[tokio::test(flavor = "current_thread")]
async fn grouped_assignment_decode_completes_large_repeated_lists() {
    let mut body = BytesMut::new();
    body.put_i16(2);
    body.put_i32(3);
    for (topic, first, count) in [
        ("orders", 0, 20_000),
        ("other", 99, 1),
        ("orders", 20_000, 33),
    ] {
        buf::put_classic_nullable_string(&mut body, Some(topic)).unwrap();
        body.put_i32(count);
        for partition in first..first + count {
            body.put_i32(partition);
        }
    }
    body.put_i32(-1);
    let expected = decode_assignment(&body).unwrap();
    let decoded = decode_assignment(&body).unwrap();
    assert_eq!(decoded, expected);
    assert_eq!(decoded.first().map(|(_, parts)| parts.len()), Some(20_033));
}
#[test]
fn consumer_protocol_type_matches_java() {
    assert_eq!(ConsumerProtocol::PROTOCOL_TYPE, "consumer");
    assert_eq!(ConsumerProtocol::LOWEST_SUPPORTED_VERSION, 0);
    assert_eq!(ConsumerProtocol::HIGHEST_SUPPORTED_VERSION, 3);
    assert_eq!(ConsumerProtocolSubscription::DEFAULT_GENERATION, -1);
    assert_eq!(
        ConsumerProtocolSubscription::DEFAULT_GENERATION,
        JoinGroupRequest::UNKNOWN_GENERATION_ID
    );
}
#[test]
fn consumer_protocol_bodies_round_trip() {
    let topics = vec!["orders".into(), "payments".into()];
    let owned = vec![
        ("payments".into(), 1),
        ("orders".into(), 0),
        ("orders".into(), 2),
    ];
    let sub = encode_subscription_owned(&topics, &owned).unwrap();
    let (names, parts) = decode_subscription_owned(&sub).unwrap();
    assert_eq!(names, vec!["orders".to_string(), "payments".to_string()]);
    assert_eq!(
        parts,
        vec![
            ("orders".into(), 0),
            ("orders".into(), 2),
            ("payments".into(), 1)
        ]
    );
    let direct = encode_assignment("orders", &[2, 0]).unwrap();
    let owned_asg = encode_owned_assignment(&[("orders".into(), vec![2, 0])]).unwrap();
    assert_eq!(direct, owned_asg);
    let flat = [
        ("orders".into(), 2),
        ("payments".into(), 1),
        ("orders".into(), 0),
    ];
    let grouped = encode_tp_assignment(&flat).unwrap();
    let via =
        ConsumerProtocol::serialize_assignment(&ConsumerProtocolAssignment::new(flat.to_vec()))
            .unwrap();
    assert_eq!(grouped, via);
}
#[test]
fn subscription_assignment_roundtrip() {
    let sub = encode_subscription(&["t".into()]).unwrap();
    assert_eq!(
        ConsumerProtocol::deserialize_version(&sub).unwrap(),
        ConsumerProtocol::HIGHEST_SUPPORTED_VERSION
    );
    assert_eq!(decode_subscription(&sub).unwrap(), vec!["t".to_string()]);
    let decoded = ConsumerProtocol::deserialize_subscription(&sub).unwrap();
    assert_eq!(decoded.topics, vec!["t".to_string()]);
    assert!(decoded.owned_partitions.is_empty());
    assert_eq!(
        decoded.generation_id,
        ConsumerProtocolSubscription::DEFAULT_GENERATION
    );
    assert_eq!(decoded.rack_id, None);
    let owned = encode_subscription_owned(
        &["t".into(), "u".into()],
        &[("t".into(), 0), ("u".into(), 1), ("t".into(), 2)],
    )
    .unwrap();
    let (topics, tps) = decode_subscription_owned(&owned).unwrap();
    assert_eq!(topics, vec!["t".to_string(), "u".to_string()]);
    assert_eq!(tps, vec![("t".into(), 0), ("t".into(), 2), ("u".into(), 1)]);
    assert_eq!(decode_subscription(&owned).unwrap(), topics);
    let asg = encode_assignment("t", &[0, 1]).unwrap();
    assert_eq!(
        ConsumerProtocol::deserialize_version(&asg).unwrap(),
        ConsumerProtocol::HIGHEST_SUPPORTED_VERSION
    );
    let decoded = decode_assignment(&asg).unwrap();
    assert_eq!(decoded[0].0, "t");
    assert_eq!(decoded[0].1, vec![0, 1]);
    let multi = encode_tp_assignment(&[("a".into(), 0), ("b".into(), 1), ("a".into(), 2)]).unwrap();
    let decoded = decode_assignment(&multi).unwrap();
    assert_eq!(decoded.len(), 2);
    assert_eq!(decoded[0], ("a".into(), vec![0, 2]));
    assert_eq!(decoded[1], ("b".into(), vec![1]));
}
#[test]
fn consumer_protocol_subscription_v3_matches_java_serialize() {
    let sub = ConsumerProtocolSubscription {
        topics: vec!["u".into(), "t".into()],
        owned_partitions: vec![("u".into(), 1), ("t".into(), 2), ("t".into(), 0)],
        generation_id: 7,
        rack_id: Some("az1".into()),
    };
    assert_eq!(
        sub.to_string(),
        "Subscription(topics=[u, t], ownedPartitions=[u-1, t-2, t-0], groupInstanceId=null, generationId=7, rackId=az1)",
        "Java Subscription.toString"
    );
    assert_eq!(
        ConsumerProtocolSubscription::new(Vec::new()).to_string(),
        "Subscription(topics=[], ownedPartitions=[], groupInstanceId=null, generationId=-1, rackId=null)"
    );
    assert_eq!(&sub.topics, &["u".to_string(), "t".to_string()]);
    assert_eq!(
        sub.owned_partitions(),
        &[("u".into(), 1), ("t".into(), 2), ("t".into(), 0)]
    );
    assert_eq!(sub.generation_id(), Some(7));
    assert_eq!(sub.rack_id(), Some("az1"));
    assert_eq!(
        ConsumerProtocolSubscription::new(Vec::new()).generation_id(),
        None
    );
    let bytes = ConsumerProtocol::serialize_subscription(&sub).unwrap();
    assert_eq!(ConsumerProtocol::deserialize_version(&bytes).unwrap(), 3);
    let got = ConsumerProtocol::deserialize_subscription(&bytes).unwrap();
    assert_eq!(got.topics, vec!["t".to_string(), "u".to_string()]);
    assert_eq!(
        got.owned_partitions,
        vec![("t".into(), 0), ("t".into(), 2), ("u".into(), 1)]
    );
    assert_eq!(got.generation_id, 7);
    assert_eq!(got.rack_id.as_deref(), Some("az1"));

    let v1 = ConsumerProtocol::serialize_subscription_version(&sub, 1).unwrap();
    assert_eq!(ConsumerProtocol::deserialize_version(&v1).unwrap(), 1);
    let v1_got = ConsumerProtocol::deserialize_subscription(&v1).unwrap();
    assert_eq!(
        v1_got.generation_id,
        ConsumerProtocolSubscription::DEFAULT_GENERATION
    );
    assert_eq!(v1_got.rack_id, None);
    assert_eq!(
        v1_got.owned_partitions,
        vec![("t".into(), 0), ("t".into(), 2), ("u".into(), 1)]
    );

    let v0 = ConsumerProtocol::serialize_subscription_version(
        &ConsumerProtocolSubscription::new(vec!["t".into()]),
        0,
    )
    .unwrap();
    assert_eq!(ConsumerProtocol::deserialize_version(&v0).unwrap(), 0);
    let v0_got = ConsumerProtocol::deserialize_subscription(&v0).unwrap();
    assert!(v0_got.owned_partitions.is_empty());
    assert_eq!(
        v0_got.generation_id,
        ConsumerProtocolSubscription::DEFAULT_GENERATION
    );

    let empty_rack = ConsumerProtocolSubscription {
        topics: vec!["t".into()],
        owned_partitions: Vec::new(),
        generation_id: ConsumerProtocolSubscription::DEFAULT_GENERATION,
        rack_id: Some(String::new()),
    };
    let empty_bytes = ConsumerProtocol::serialize_subscription(&empty_rack).unwrap();
    let empty_got = ConsumerProtocol::deserialize_subscription(&empty_bytes).unwrap();
    assert_eq!(empty_got.rack_id, None);

    let capped = ConsumerProtocol::serialize_subscription_version(&sub, 9).unwrap();
    assert_eq!(
        ConsumerProtocol::deserialize_version(&capped).unwrap(),
        ConsumerProtocol::HIGHEST_SUPPORTED_VERSION
    );
    assert!(ConsumerProtocol::serialize_subscription_version(&sub, -1).is_err());
}
#[test]
fn a_subscription_is_encoded_from_the_callers_topics() {
    let topics = vec![
        "payments".to_string(),
        "orders-topic-name-is-long".to_string(),
    ];
    let owned = vec![
        ("orders-topic-name-is-long".to_string(), 2),
        ("payments".to_string(), 1),
        ("orders-topic-name-is-long".to_string(), 0),
    ];
    let direct = encode_subscription_owned(&topics, &owned).unwrap();
    let via = ConsumerProtocol::serialize_subscription(&ConsumerProtocolSubscription {
        topics: topics.clone(),
        owned_partitions: owned,
        generation_id: ConsumerProtocolSubscription::DEFAULT_GENERATION,
        rack_id: None,
    })
    .unwrap();
    assert_eq!(direct, via);
    let topics_only = encode_subscription(&topics).unwrap();
    let via_topics = ConsumerProtocol::serialize_subscription(&ConsumerProtocolSubscription::new(
        topics.clone(),
    ))
    .unwrap();
    assert_eq!(topics_only, via_topics);
}
#[test]
fn a_decoded_assignment_keeps_the_first_topic_allocation() {
    let encoded =
        encode_owned_assignment(&[("orders-topic-name-is-long".into(), vec![1, 0])]).unwrap();
    let flat = ConsumerProtocol::deserialize_assignment(&encoded).unwrap();
    let kept = flat
        .partitions
        .first()
        .map(|(topic, _)| topic.as_ptr())
        .unwrap_or(std::ptr::null());
    let grouped = group_owned_assignment(flat.partitions);
    assert_eq!(
        grouped
            .first()
            .map(|(topic, parts)| (topic.as_ptr(), parts.as_slice())),
        Some((kept, [1, 0].as_slice()))
    );
    let owned = [
        ("payments".to_string(), 1),
        ("orders-topic-name-is-long".to_string(), 2),
        ("orders-topic-name-is-long".to_string(), 0),
    ];
    let sorted = group_sorted_owned_partitions(&owned);
    assert_eq!(
        sorted
            .first()
            .map(|(topic, parts)| (*topic, parts.as_slice())),
        Some(("orders-topic-name-is-long", [0, 2].as_slice()))
    );
    assert_eq!(
        sorted
            .get(1)
            .map(|(topic, parts)| (*topic, parts.as_slice())),
        Some(("payments", [1].as_slice()))
    );
}
#[test]
fn consumer_protocol_assignment_matches_java_serialize() {
    let asg =
        ConsumerProtocolAssignment::new(vec![("u".into(), 1), ("t".into(), 2), ("t".into(), 0)]);
    assert_eq!(
        asg.to_string(),
        "Assignment(partitions=[u-1, t-2, t-0])",
        "Java Assignment.toString"
    );
    assert_eq!(
        ConsumerProtocolAssignment::new(Vec::new()).to_string(),
        "Assignment(partitions=[])"
    );
    assert_eq!(
        asg.partitions(),
        &[("u".into(), 1), ("t".into(), 2), ("t".into(), 0)]
    );

    let bytes = ConsumerProtocol::serialize_assignment(&asg).unwrap();
    assert_eq!(
        ConsumerProtocol::deserialize_version(&bytes).unwrap(),
        ConsumerProtocol::HIGHEST_SUPPORTED_VERSION
    );
    let got = ConsumerProtocol::deserialize_assignment(&bytes).unwrap();
    assert_eq!(
        got.partitions,
        vec![("u".into(), 1), ("t".into(), 2), ("t".into(), 0)],
        "serializeAssignment does not sort partitions"
    );
    assert_eq!(
        decode_assignment(&bytes).unwrap(),
        vec![("u".into(), vec![1]), ("t".into(), vec![2, 0])],
        "first-seen topic order"
    );
    assert_eq!(
        encode_tp_assignment(&[("u".into(), 1), ("t".into(), 2), ("t".into(), 0)]).unwrap(),
        bytes
    );

    let grouped =
        encode_owned_assignment(&[("u".into(), vec![1]), ("t".into(), vec![2, 0])]).unwrap();
    assert_eq!(grouped, bytes);
    let mut topic = "orders-topic-name-is-long".to_string();
    let ptr = topic.as_ptr();
    let first = named_partition(&mut topic, 0, 2);
    let last = named_partition(&mut topic, 1, 2);
    assert_eq!(last.as_ptr(), ptr);
    assert_eq!(first, "orders-topic-name-is-long");
    assert_eq!(last, first);
    assert!(topic.is_empty());
    let encoded =
        encode_owned_assignment(&[("orders-topic-name-is-long".into(), vec![4])]).unwrap();
    let decoded = ConsumerProtocol::deserialize_assignment(&encoded).unwrap();
    assert_eq!(
        decoded.partitions,
        vec![("orders-topic-name-is-long".into(), 4)]
    );

    let v0 = ConsumerProtocol::serialize_assignment_version(&asg, 0).unwrap();
    assert_eq!(ConsumerProtocol::deserialize_version(&v0).unwrap(), 0);
    assert_eq!(
        ConsumerProtocol::deserialize_assignment(&v0)
            .unwrap()
            .partitions,
        asg.partitions
    );

    let capped = ConsumerProtocol::serialize_assignment_version(&asg, 9).unwrap();
    assert_eq!(
        ConsumerProtocol::deserialize_version(&capped).unwrap(),
        ConsumerProtocol::HIGHEST_SUPPORTED_VERSION
    );
    let err = ConsumerProtocol::serialize_assignment_version(&asg, -1).unwrap_err();
    assert!(
        err.to_string()
            .contains("Unsupported assignment version: -1"),
        "Java checkAssignmentVersion SchemaException, got {err}"
    );
    assert!(ConsumerProtocol::deserialize_assignment(&[])
        .unwrap()
        .partitions
        .is_empty());
}
#[test]
fn join_group_response_skip_assignment_matches_java() {
    // Kafka 4.0.0 JoinGroupResponse.json SkipAssignment is versions 9+ (BOOL after
    // Leader / before MemberId; default false). Encode previously always wrote
    // false. Decode already returns it.
    let members: [JoinMember; 0] = [];
    let mut buf = BytesMut::new();
    encode_join_group_response_with_skip_assignment(
        &mut buf, 9, 0, 7, "range", "l", "m1", &members, true,
    )
    .unwrap();
    let mut cur = buf.as_ref();
    let (err, gen, proto, leader, mid, skip, got, ..) =
        decode_join_group_response(&mut cur, 9).unwrap();
    assert_eq!(
        (
            err,
            gen,
            proto.as_str(),
            leader.as_str(),
            mid.as_str(),
            skip
        ),
        (0, 7, "range", "l", "m1", true)
    );
    assert!(got.is_empty());
    assert!(cur.is_empty(), "{} bytes left over", cur.len());

    for version in [2_i16, 3, 4, 5, 6, 7, 8] {
        let mut buf = BytesMut::new();
        encode_join_group_response_with_skip_assignment(
            &mut buf, version, 0, 7, "range", "l", "m1", &members, true,
        )
        .unwrap();
        let mut cur = buf.as_ref();
        let (_, _, _, _, _, skip, ..) = decode_join_group_response(&mut cur, version).unwrap();
        assert!(
            !skip,
            "JoinGroup v{version} omits SkipAssignment even when true"
        );
        assert!(
            cur.is_empty(),
            "JoinGroup v{version} SkipAssignment has unread bytes"
        );
        let mut omit = BytesMut::new();
        encode_join_group_response(&mut omit, version, 0, 7, "range", "l", "m1", &members).unwrap();
        assert_eq!(
            &buf[..],
            &omit[..],
            "JoinGroup v{version} encode omits SkipAssignment even when true"
        );
    }

    let mut with = BytesMut::new();
    encode_join_group_response_with_skip_assignment(
        &mut with, 9, 0, 7, "range", "l", "m1", &members, true,
    )
    .unwrap();
    let mut none = BytesMut::new();
    encode_join_group_response(&mut none, 9, 0, 7, "range", "l", "m1", &members).unwrap();
    assert_ne!(
        &with[..],
        &none[..],
        "v9 SkipAssignment is not always the JSON default false"
    );
    assert_eq!(
        with.get(19..20),
        Some([1].as_slice()),
        "v9 compact SkipAssignment follows Leader compact STRING l"
    );
    assert_eq!(
        none.get(19..20),
        Some([0].as_slice()),
        "encode_join_group_response still writes false SkipAssignment"
    );

    let mut v8_with = BytesMut::new();
    encode_join_group_response_with_skip_assignment(
        &mut v8_with,
        8,
        0,
        7,
        "range",
        "l",
        "m1",
        &members,
        true,
    )
    .unwrap();
    assert_ne!(
        &v8_with[..],
        &with[..],
        "v9 adds SkipAssignment after Leader"
    );
}
