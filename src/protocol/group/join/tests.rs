use super::super::topic_name::Topic;
use super::*;

#[test]
fn join_group_request_matches_java() {
    assert_eq!(JoinGroupRequest::UNKNOWN_MEMBER_ID, "");
    assert_eq!(JoinGroupRequest::UNKNOWN_GENERATION_ID, -1);
    assert_eq!(JoinGroupRequest::UNKNOWN_PROTOCOL_NAME, "");
    assert!(!JoinGroupRequest::requires_known_member_id(3));
    assert!(JoinGroupRequest::requires_known_member_id(4));
    assert!(!JoinGroupRequest::requires_known_member_id_for(
        JoinGroupRequest::UNKNOWN_MEMBER_ID,
        None,
        3
    ));
    assert!(JoinGroupRequest::requires_known_member_id_for(
        JoinGroupRequest::UNKNOWN_MEMBER_ID,
        None,
        4
    ));
    assert!(
        !JoinGroupRequest::requires_known_member_id_for(
            JoinGroupRequest::UNKNOWN_MEMBER_ID,
            Some("worker-1"),
            4
        ),
        "static members skip MEMBER_ID_REQUIRED"
    );
    assert!(!JoinGroupRequest::requires_known_member_id_for(
        "m-1", None, 9
    ));
    assert!(!JoinGroupRequest::supports_skipping_assignment(8));
    assert!(JoinGroupRequest::supports_skipping_assignment(9));
    assert!(JoinGroupResponse::is_leader("m-1", "m-1"));
    assert!(!JoinGroupResponse::is_leader("m-1", "m-2"));
    assert!(!JoinGroupResponse::should_client_throttle(2));
    assert!(JoinGroupResponse::should_client_throttle(3));
    let keep = "a".repeat(255);
    assert_eq!(JoinGroupRequest::maybe_truncate_reason(&keep), keep);
    let long = "a".repeat(256);
    assert_eq!(JoinGroupRequest::maybe_truncate_reason(&long).len(), 255);
    assert_eq!(JoinGroupRequest::join_reason(None), "not provided");
    assert_eq!(JoinGroupRequest::join_reason(Some("")), "not provided");
    assert_eq!(
        JoinGroupRequest::join_reason(Some("rebalance enforced by user")),
        "rebalance enforced by user"
    );
    assert_eq!(
        JoinGroupRequest::join_reason(Some(" ")),
        " ",
        "Java isEmpty, not isBlank"
    );
    assert!(JoinGroupRequest::validate_group_instance_id("worker-1").is_ok());
    assert!(JoinGroupRequest::validate_group_instance_id(&"a".repeat(249)).is_ok());
    let empty = JoinGroupRequest::validate_group_instance_id("").unwrap_err();
    assert!(empty
        .to_string()
        .contains("Group instance id is invalid: the empty string is not allowed"));
    let dot = JoinGroupRequest::validate_group_instance_id(".").unwrap_err();
    assert!(dot
        .to_string()
        .contains("Group instance id is invalid: '.' is not allowed"));
    let dots = JoinGroupRequest::validate_group_instance_id("..").unwrap_err();
    assert!(dots
        .to_string()
        .contains("Group instance id is invalid: '..' is not allowed"));
    let long_id = "a".repeat(250);
    let long = JoinGroupRequest::validate_group_instance_id(&long_id).unwrap_err();
    assert!(long.to_string().contains(&format!(
        "Group instance id is invalid: the length of '{long_id}' is longer than the max allowed length 249"
    )));
    let bad = JoinGroupRequest::validate_group_instance_id("bad id").unwrap_err();
    assert!(bad.to_string().contains(
        "Group instance id is invalid: 'bad id' contains one or more characters other than ASCII alphanumerics, '.', '_' and '-'"
    ));
    Topic::validate("orders").unwrap();
    Topic::validate(&"a".repeat(249)).unwrap();
    let topic_empty = Topic::validate("").unwrap_err().to_string();
    assert!(
        topic_empty.contains("Topic name is invalid: the empty string is not allowed"),
        "{topic_empty}"
    );
    let topic_dot = Topic::validate(".").unwrap_err().to_string();
    assert!(
        topic_dot.contains("Topic name is invalid: '.' is not allowed"),
        "{topic_dot}"
    );
    let topic_dots = Topic::validate("..").unwrap_err().to_string();
    assert!(
        topic_dots.contains("Topic name is invalid: '..' is not allowed"),
        "{topic_dots}"
    );
    let long_topic = "a".repeat(250);
    let topic_long = Topic::validate(&long_topic).unwrap_err().to_string();
    assert!(
        topic_long.contains(&format!(
            "Topic name is invalid: the length of '{long_topic}' is longer than the max allowed length 249"
        )),
        "{topic_long}"
    );
    let topic_bad = Topic::validate("bad id").unwrap_err().to_string();
    assert!(
        topic_bad.contains(
            "Topic name is invalid: 'bad id' contains one or more characters other than ASCII alphanumerics, '.', '_' and '-'"
        ),
        "{topic_bad}"
    );
    assert_eq!(Topic::MAX_NAME_LENGTH, 249);
    assert_eq!(Topic::GROUP_METADATA_TOPIC_NAME, "__consumer_offsets");
    assert_eq!(Topic::TRANSACTION_STATE_TOPIC_NAME, "__transaction_state");
    assert_eq!(Topic::SHARE_GROUP_STATE_TOPIC_NAME, "__share_group_state");
    assert_eq!(Topic::CLUSTER_METADATA_TOPIC_NAME, "__cluster_metadata");
    assert_eq!(Topic::LEGAL_CHARS, "[a-zA-Z0-9._-]");
    assert!(Topic::is_valid("orders"));
    assert!(Topic::is_valid(&"a".repeat(249)));
    assert!(!Topic::is_valid(""));
    assert!(!Topic::is_valid("."));
    assert!(!Topic::is_valid(".."));
    assert!(!Topic::is_valid("bad id"));
    assert!(Topic::is_internal(Topic::GROUP_METADATA_TOPIC_NAME));
    assert!(Topic::is_internal(Topic::TRANSACTION_STATE_TOPIC_NAME));
    assert!(Topic::is_internal(Topic::SHARE_GROUP_STATE_TOPIC_NAME));
    assert!(!Topic::is_internal(Topic::CLUSTER_METADATA_TOPIC_NAME));
    assert!(!Topic::is_internal("orders"));
    assert!(Topic::has_collision_chars("foo.bar"));
    assert!(Topic::has_collision_chars("foo_bar"));
    assert!(!Topic::has_collision_chars("foobar"));
    assert_eq!(Topic::unify_collision_chars("foo.bar"), "foo_bar");
    assert!(Topic::has_collision("foo.bar", "foo_bar"));
    assert!(!Topic::has_collision("foo", "bar"));
}
#[test]
fn join_group_v5_sends_instance_id() {
    let mut buf = BytesMut::new();
    encode_join_group_request(
        &mut buf,
        5,
        &JoinGroupRequest {
            group_id: "g",
            session_timeout_ms: 10_000,
            rebalance_timeout_ms: 10_000,
            member_id: "m1",
            group_instance_id: Some("worker-1"),
            protocol_type: "consumer",
            protocol_name: "range",
            metadata: &[1, 2, 3],
            reason: None,
        },
    )
    .unwrap();
    let mut cur = &buf[..];
    let (gid, member, instance, meta, reason) = decode_join_group_request(&mut cur, 5).unwrap();
    assert_eq!(gid, "g");
    assert_eq!(member, "m1");
    assert_eq!(instance.as_deref(), Some("worker-1"));
    assert_eq!(meta, vec![1, 2, 3]);
    assert_eq!(reason, None);
    assert!(cur.is_empty(), "v5 decoder leftover {} bytes", cur.len());
}
fn join_req(metadata: &[u8]) -> JoinGroupRequest<'_> {
    JoinGroupRequest {
        group_id: "g",
        session_timeout_ms: 10_000,
        rebalance_timeout_ms: 10_000,
        member_id: "m1",
        group_instance_id: None,
        protocol_type: "consumer",
        protocol_name: "range",
        metadata,
        reason: None,
    }
}
#[test]
fn join_group_v2_v4_match_and_omit_instance() {
    // Request: "g", session/rebalance 10000, "m1", "consumer", one protocol
    // "range" metadata [1,2,3]. Instance id is v5+.
    const REQ: &[u8] = &[
        0x00, 0x01, 0x67, 0x00, 0x00, 0x27, 0x10, 0x00, 0x00, 0x27, 0x10, 0x00, 0x02, 0x6d, 0x31,
        0x00, 0x08, 0x63, 0x6f, 0x6e, 0x73, 0x75, 0x6d, 0x65, 0x72, 0x00, 0x00, 0x00, 0x01, 0x00,
        0x05, 0x72, 0x61, 0x6e, 0x67, 0x65, 0x00, 0x00, 0x00, 0x03, 0x01, 0x02, 0x03,
    ];
    let req = JoinGroupRequest {
        group_id: "g",
        session_timeout_ms: 10_000,
        rebalance_timeout_ms: 10_000,
        member_id: "m1",
        group_instance_id: Some("ignored-on-v2"),
        protocol_type: "consumer",
        protocol_name: "range",
        metadata: &[1, 2, 3],
        reason: None,
    };
    let mut v2 = BytesMut::new();
    encode_join_group_request(&mut v2, 2, &req).unwrap();
    let mut v3 = BytesMut::new();
    encode_join_group_request(&mut v3, 3, &req).unwrap();
    let mut v4 = BytesMut::new();
    encode_join_group_request(&mut v4, 4, &req).unwrap();
    assert_eq!(&v2[..], REQ);
    assert_eq!(v2.as_ref(), v3.as_ref(), "v2 and v3 request bodies match");
    assert_eq!(v3.as_ref(), v4.as_ref(), "v3 and v4 request bodies match");
    let mut cur = v2.as_ref();
    let (gid, member, instance, meta, reason) = decode_join_group_request(&mut cur, 2).unwrap();
    assert_eq!((gid.as_str(), member.as_str()), ("g", "m1"));
    assert_eq!(instance, None);
    assert_eq!(meta, vec![1, 2, 3]);
    assert_eq!(reason, None);
    assert!(cur.is_empty(), "{} bytes left over", cur.len());
    let mut cur = v4.as_ref();
    let (_gid, _member, instance, _meta, _reason) = decode_join_group_request(&mut cur, 4).unwrap();
    assert_eq!(instance, None);
    assert!(cur.is_empty(), "{} bytes left over", cur.len());

    let mut v5 = BytesMut::new();
    encode_join_group_request(&mut v5, 5, &req).unwrap();
    assert_ne!(v2.as_ref(), v5.as_ref(), "v5 request adds GroupInstanceId");

    let members = [JoinMember {
        member_id: "m1".into(),
        group_instance_id: None,
        metadata: vec![1, 2, 3],
    }];
    v2.clear();
    encode_join_group_response(&mut v2, 2, 0, 7, "range", "l", "m1", &members).unwrap();
    v3.clear();
    encode_join_group_response(&mut v3, 3, 0, 7, "range", "l", "m1", &members).unwrap();
    v4.clear();
    encode_join_group_response(&mut v4, 4, 0, 7, "range", "l", "m1", &members).unwrap();
    v5.clear();
    encode_join_group_response(&mut v5, 5, 0, 7, "range", "l", "m1", &members).unwrap();
    assert_eq!(v2.as_ref(), v3.as_ref(), "v2 and v3 response bodies match");
    assert_eq!(v3.as_ref(), v4.as_ref(), "v3 and v4 response bodies match");
    assert_ne!(
        v2.as_ref(),
        v5.as_ref(),
        "v5 response members add GroupInstanceId"
    );
    let mut cur = v2.as_ref();
    let (err, gen, proto, leader, mid, skip, got, ..) =
        decode_join_group_response(&mut cur, 2).unwrap();
    assert_eq!(
        (
            err,
            gen,
            proto.as_str(),
            leader.as_str(),
            mid.as_str(),
            skip
        ),
        (0, 7, "range", "l", "m1", false)
    );
    assert_eq!(got[0].member_id, "m1");
    assert_eq!(got[0].metadata, vec![1, 2, 3]);
    assert!(cur.is_empty(), "{} bytes left over", cur.len());

    v2.clear();
    let err = encode_join_group_request(&mut v2, 0, &req).unwrap_err();
    assert!(
        err.to_string().contains("not implemented"),
        "v0 is not spoken, got {err}"
    );
    v2.clear();
    let err = encode_join_group_request(&mut v2, 1, &req).unwrap_err();
    assert!(
        err.to_string().contains("not implemented"),
        "v1 is not spoken, got {err}"
    );
    assert_eq!(crate::protocol::api_keys::pick_version(2, 2, 2, 9), Some(2));
    assert_eq!(crate::protocol::api_keys::pick_version(2, 9, 2, 9), Some(9));
    assert_eq!(crate::protocol::api_keys::pick_version(0, 1, 2, 9), None);
    assert_eq!(crate::protocol::api_keys::pick_version(10, 10, 2, 9), None);
}
#[test]
fn join_group_v6_roundtrip_reads_every_byte() {
    let mut req = BytesMut::new();
    encode_join_group_request(&mut req, 6, &join_req(&[1, 2, 3])).unwrap();
    let mut cur = &req[..];
    let (gid, member, instance, meta, reason) = decode_join_group_request(&mut cur, 6).unwrap();
    assert_eq!((gid.as_str(), member.as_str()), ("g", "m1"));
    assert_eq!(instance, None);
    assert_eq!(meta, vec![1, 2, 3]);
    assert_eq!(reason, None);
    assert!(
        cur.is_empty(),
        "v6 decoder must consume compact fields and tagged fields; {} bytes left over",
        cur.len()
    );

    let members = [JoinMember {
        member_id: "m1".into(),
        group_instance_id: None,
        metadata: vec![1, 2, 3],
    }];
    let mut resp = BytesMut::new();
    encode_join_group_response(&mut resp, 6, 0, 7, "range", "l", "m1", &members).unwrap();
    let mut cur = &resp[..];
    let (err, gen, proto, leader, mid, skip, got, ..) =
        decode_join_group_response(&mut cur, 6).unwrap();
    assert_eq!(
        (
            err,
            gen,
            proto.as_str(),
            leader.as_str(),
            mid.as_str(),
            skip
        ),
        (0, 7, "range", "l", "m1", false)
    );
    assert_eq!(got.len(), 1);
    assert_eq!(got[0].metadata, vec![1, 2, 3]);
    assert!(cur.is_empty(), "v6 response leftover {} bytes", cur.len());
}
#[test]
fn join_group_v8_roundtrip_reads_every_byte() {
    let mut req = BytesMut::new();
    let mut body = join_req(&[1, 2, 3]);
    body.reason = Some("rejoin");
    encode_join_group_request(&mut req, 8, &body).unwrap();
    let mut cur = &req[..];
    let (gid, member, _, meta, reason) = decode_join_group_request(&mut cur, 8).unwrap();
    assert_eq!((gid.as_str(), member.as_str()), ("g", "m1"));
    assert_eq!(meta, vec![1, 2, 3]);
    assert_eq!(reason.as_deref(), Some("rejoin"));
    assert!(
        cur.is_empty(),
        "v8 decoder must consume Reason; {} bytes left over",
        cur.len()
    );

    let mut resp = BytesMut::new();
    encode_join_group_response(&mut resp, 8, 0, 7, "range", "l", "m1", &[]).unwrap();
    let mut cur = &resp[..];
    let (err, _, _, _, _, skip, members, ..) = decode_join_group_response(&mut cur, 8).unwrap();
    assert_eq!((err, skip, members.len()), (0, false, 0));
    assert!(cur.is_empty(), "v8 response leftover {} bytes", cur.len());
}
#[test]
fn join_group_v9_roundtrip_reads_every_byte() {
    let mut req = BytesMut::new();
    encode_join_group_request(&mut req, 9, &join_req(&[1, 2, 3])).unwrap();
    let mut v8 = BytesMut::new();
    encode_join_group_request(&mut v8, 8, &join_req(&[1, 2, 3])).unwrap();
    assert_eq!(&req[..], &v8[..], "JoinGroup v9 request matches v8");
    let mut cur = &req[..];
    let _ = decode_join_group_request(&mut cur, 9).unwrap();
    assert!(cur.is_empty(), "v9 request leftover {} bytes", cur.len());

    let mut resp = BytesMut::new();
    encode_join_group_response(&mut resp, 9, 0, 7, "range", "l", "m1", &[]).unwrap();
    let mut cur = &resp[..];
    let (err, _, _, _, _, skip, ..) = decode_join_group_response(&mut cur, 9).unwrap();
    assert_eq!((err, skip), (0, false));
    assert!(
        cur.is_empty(),
        "v9 response must consume SkipAssignment; {} bytes left over",
        cur.len()
    );
}
#[test]
fn join_group_v6_request_matches_compact_layout() {
    // Compact "g", session/rebalance 10000, compact "m1", null instance,
    // compact "consumer", one protocol "range" metadata [1,2,3], tagged.
    const REQ: &[u8] = &[
        0x02, 0x67, 0x00, 0x00, 0x27, 0x10, 0x00, 0x00, 0x27, 0x10, 0x03, 0x6d, 0x31, 0x00, 0x09,
        0x63, 0x6f, 0x6e, 0x73, 0x75, 0x6d, 0x65, 0x72, 0x02, 0x06, 0x72, 0x61, 0x6e, 0x67, 0x65,
        0x04, 0x01, 0x02, 0x03, 0x00, 0x00,
    ];
    let mut buf = BytesMut::new();
    encode_join_group_request(&mut buf, 6, &join_req(&[1, 2, 3])).unwrap();
    assert_eq!(&buf[..], REQ);
    let mut v5 = BytesMut::new();
    encode_join_group_request(&mut v5, 5, &join_req(&[1, 2, 3])).unwrap();
    assert_ne!(&buf[..], &v5[..], "JoinGroup v6 must not be classic v5");
    assert!(
        encode_join_group_request(&mut BytesMut::new(), 1, &join_req(&[1, 2, 3])).is_err(),
        "JoinGroup v0–v1 are not spoken"
    );
    assert!(
        encode_join_group_request(&mut BytesMut::new(), 10, &join_req(&[1, 2, 3])).is_err(),
        "JoinGroup v10+ is not spoken"
    );
}
#[test]
fn join_group_request_build_matches_java() {
    JoinGroupRequest::build(4, None).unwrap();
    JoinGroupRequest::build(5, None).unwrap();
    JoinGroupRequest::build(5, Some("i")).unwrap();
    JoinGroupRequest::build(5, Some("")).unwrap();
    JoinGroupRequest::build(9, Some("i")).unwrap();
    let v4 = JoinGroupRequest::build(4, Some("i")).unwrap_err();
    assert!(
        matches!(v4, Error::Unsupported(_)),
        "v4 with group.instance.id is Java UnsupportedVersionException, got {v4}"
    );
    assert!(
        v4.to_string()
            .contains("does not support usage of config group.instance.id"),
        "got {v4}"
    );
    let empty = JoinGroupRequest::build(2, Some("")).unwrap_err();
    assert!(
        matches!(empty, Error::Unsupported(_)),
        "empty group.instance.id is still present (Java != null), got {empty}"
    );
    let ignored = JoinGroupRequest {
        group_id: "g",
        session_timeout_ms: 10_000,
        rebalance_timeout_ms: 10_000,
        member_id: "m1",
        group_instance_id: Some("ignored-on-v2"),
        protocol_type: "consumer",
        protocol_name: "range",
        metadata: &[1, 2, 3],
        reason: None,
    };
    encode_join_group_request(&mut BytesMut::new(), 2, &ignored).unwrap();
    assert!(
        JoinGroupRequest::build(2, Some("ignored-on-v2")).is_err(),
        "encode omits group.instance.id below v5; Builder.build rejects it"
    );

    for version in [5_i16, 6] {
        JoinGroupRequest::build(version, Some("i")).unwrap();
        let req = JoinGroupRequest {
            group_id: "g",
            session_timeout_ms: 10_000,
            rebalance_timeout_ms: 10_000,
            member_id: "m1",
            group_instance_id: Some("i"),
            protocol_type: "consumer",
            protocol_name: "range",
            metadata: &[1, 2, 3],
            reason: None,
        };
        let mut buf = BytesMut::new();
        encode_join_group_request(&mut buf, version, &req).unwrap();
        let mut cur = buf.as_ref();
        let (gid, member, instance, meta, reason) =
            decode_join_group_request(&mut cur, version).unwrap();
        assert_eq!((gid.as_str(), member.as_str()), ("g", "m1"));
        assert_eq!(instance.as_deref(), Some("i"));
        assert_eq!(meta, vec![1, 2, 3]);
        assert_eq!(reason, None);
        assert!(
            !cur.has_remaining(),
            "JoinGroup v{version} Builder.build {} bytes left over",
            cur.remaining()
        );
    }
    for version in [2_i16, 4, 5, 9] {
        JoinGroupRequest::build(version, None).unwrap();
        let mut buf = BytesMut::new();
        encode_join_group_request(&mut buf, version, &join_req(&[1, 2, 3])).unwrap();
        let mut cur = buf.as_ref();
        let (gid, member, instance, meta, reason) =
            decode_join_group_request(&mut cur, version).unwrap();
        assert_eq!((gid.as_str(), member.as_str()), ("g", "m1"));
        assert_eq!(instance, None);
        assert_eq!(meta, vec![1, 2, 3]);
        assert_eq!(reason, None);
        assert!(
            !cur.has_remaining(),
            "JoinGroup v{version} Builder.build empty {} bytes left over",
            cur.remaining()
        );
    }
}
#[test]
fn join_group_protocols_of_n_v6_compact() {
    // Same header as v6 one-protocol, then Protocols of 2: "range" and
    // "sticky", each metadata [1,2,3], empty tags on each protocol and
    // the top-level.
    const REQ: &[u8] = &[
        0x02, 0x67, 0x00, 0x00, 0x27, 0x10, 0x00, 0x00, 0x27, 0x10, 0x03, 0x6d, 0x31, 0x00, 0x09,
        0x63, 0x6f, 0x6e, 0x73, 0x75, 0x6d, 0x65, 0x72, 0x03, 0x06, 0x72, 0x61, 0x6e, 0x67, 0x65,
        0x04, 0x01, 0x02, 0x03, 0x00, 0x07, 0x73, 0x74, 0x69, 0x63, 0x6b, 0x79, 0x04, 0x01, 0x02,
        0x03, 0x00, 0x00,
    ];
    let meta = [1u8, 2, 3];
    let protocols = [
        JoinGroupProtocol::new("range", &meta),
        JoinGroupProtocol::new("sticky", &meta),
    ];
    let req = JoinGroupProtocolsRequest {
        group_id: "g",
        session_timeout_ms: 10_000,
        rebalance_timeout_ms: 10_000,
        member_id: "m1",
        group_instance_id: None,
        protocol_type: "consumer",
        protocols: &protocols,
        reason: None,
    };
    let mut buf = BytesMut::new();
    encode_join_group_protocols_request(&mut buf, 6, &req).unwrap();
    assert_eq!(&buf[..], REQ);
    let mut cur = &buf[..];
    let (gid, member, instance, got, reason, ..) =
        decode_join_group_request_protocols(&mut cur, 6).unwrap();
    assert_eq!(gid, "g");
    assert_eq!(member, "m1");
    assert_eq!(instance, None);
    assert_eq!(reason, None);
    assert_eq!(got.len(), 2);
    assert_eq!(got[0].name, "range");
    assert_eq!(got[0].metadata, meta);
    assert_eq!(got[1].name, "sticky");
    assert_eq!(got[1].metadata, meta);
    assert!(cur.is_empty(), "{} bytes left over", cur.len());
    buf.clear();
    encode_join_group_protocols_request(
        &mut buf,
        6,
        &JoinGroupProtocolsRequest {
            group_id: "g",
            session_timeout_ms: 10_000,
            rebalance_timeout_ms: 10_000,
            member_id: "m1",
            group_instance_id: None,
            protocol_type: "consumer",
            protocols: &[JoinGroupProtocol::new("range", &meta)],
            reason: None,
        },
    )
    .unwrap();
    let mut one = BytesMut::new();
    encode_join_group_request(&mut one, 6, &join_req(&meta)).unwrap();
    assert_eq!(
        &buf[..],
        &one[..],
        "Protocols of 1 must match encode_join_group_request"
    );
}
#[test]
fn join_group_v8_request_matches_compact_layout() {
    // v6 body plus null Reason before top-level tagged fields.
    const REQ: &[u8] = &[
        0x02, 0x67, 0x00, 0x00, 0x27, 0x10, 0x00, 0x00, 0x27, 0x10, 0x03, 0x6d, 0x31, 0x00, 0x09,
        0x63, 0x6f, 0x6e, 0x73, 0x75, 0x6d, 0x65, 0x72, 0x02, 0x06, 0x72, 0x61, 0x6e, 0x67, 0x65,
        0x04, 0x01, 0x02, 0x03, 0x00, 0x00, 0x00,
    ];
    let mut buf = BytesMut::new();
    encode_join_group_request(&mut buf, 8, &join_req(&[1, 2, 3])).unwrap();
    assert_eq!(&buf[..], REQ);
    let mut v6 = BytesMut::new();
    encode_join_group_request(&mut v6, 6, &join_req(&[1, 2, 3])).unwrap();
    assert_ne!(&buf[..], &v6[..], "JoinGroup v8 must include Reason");
}
#[test]
fn join_group_request_session_timeout_ms_matches_java() {
    // Kafka 4.0 JoinGroupRequest.json SessionTimeoutMs is versions 0+ (INT32 after
    // GroupId). Encode already takes session_timeout_ms; decode previously
    // discarded it.
    let meta = [1u8, 2, 3];
    let req = JoinGroupRequest {
        group_id: "g",
        session_timeout_ms: 3_600_000,
        rebalance_timeout_ms: 3_600_000,
        member_id: "m1",
        group_instance_id: None,
        protocol_type: "consumer",
        protocol_name: "range",
        metadata: &meta,
        reason: None,
    };
    for version in [2_i16, 5, 6, 8, 9] {
        let mut buf = BytesMut::new();
        encode_join_group_request(&mut buf, version, &req).unwrap();
        let mut cur = buf.as_ref();
        let (gid, member, instance, got, reason, session_timeout_ms, ..) =
            decode_join_group_request_protocols(&mut cur, version).unwrap();
        assert_eq!(gid, "g");
        assert_eq!(member, "m1");
        assert_eq!(got.len(), 1);
        assert_eq!(reason, None);
        assert_eq!(session_timeout_ms, 3_600_000);
        if version >= 5 {
            assert_eq!(instance, None);
        }
        assert!(
            cur.is_empty(),
            "JoinGroup request v{version} SessionTimeoutMs has unread bytes"
        );
    }

    let mut with = BytesMut::new();
    encode_join_group_request(&mut with, 2, &req).unwrap();
    let mut ten = BytesMut::new();
    encode_join_group_request(&mut ten, 2, &join_req(&meta)).unwrap();
    assert_ne!(
        &with[..],
        &ten[..],
        "v2 SessionTimeoutMs is not always 10000"
    );
    let mut cur = ten.as_ref();
    let (.., session_timeout_ms, _, _) = decode_join_group_request_protocols(&mut cur, 2).unwrap();
    assert_eq!(session_timeout_ms, 10_000);
}
#[test]
fn join_group_request_rebalance_timeout_ms_matches_java() {
    // Kafka 4.0 JoinGroupRequest.json RebalanceTimeoutMs is versions 1+ (INT32
    // after SessionTimeoutMs; default -1; ignorable). Spoken v2–v9 always write
    // the field. Encode previously copied session_timeout_ms; decode discarded it.
    // Classic Java ClassicKafkaConsumer sends max.poll.interval.ms.
    let meta = [1u8, 2, 3];
    let req = JoinGroupRequest {
        group_id: "g",
        session_timeout_ms: 10_000,
        rebalance_timeout_ms: 300_000,
        member_id: "m1",
        group_instance_id: None,
        protocol_type: "consumer",
        protocol_name: "range",
        metadata: &meta,
        reason: None,
    };
    for version in [2_i16, 5, 6, 8, 9] {
        let mut buf = BytesMut::new();
        encode_join_group_request(&mut buf, version, &req).unwrap();
        let mut cur = buf.as_ref();
        let (gid, member, instance, got, reason, session_timeout_ms, rebalance_timeout_ms, ..) =
            decode_join_group_request_protocols(&mut cur, version).unwrap();
        assert_eq!(gid, "g");
        assert_eq!(member, "m1");
        assert_eq!(got.len(), 1);
        assert_eq!(reason, None);
        assert_eq!(session_timeout_ms, 10_000);
        assert_eq!(rebalance_timeout_ms, 300_000);
        if version >= 5 {
            assert_eq!(instance, None);
        }
        assert!(
            cur.is_empty(),
            "JoinGroup request v{version} RebalanceTimeoutMs has unread bytes"
        );
    }

    let mut with = BytesMut::new();
    encode_join_group_request(&mut with, 2, &req).unwrap();
    let mut copied = BytesMut::new();
    encode_join_group_request(&mut copied, 2, &join_req(&meta)).unwrap();
    assert_ne!(
        &with[..],
        &copied[..],
        "v2 RebalanceTimeoutMs is not always SessionTimeoutMs"
    );
    let mut cur = copied.as_ref();
    let (.., rebalance_timeout_ms, _) = decode_join_group_request_protocols(&mut cur, 2).unwrap();
    assert_eq!(rebalance_timeout_ms, 10_000);
}
#[test]
fn join_group_request_protocol_type_matches_java() {
    // Kafka 4.0 JoinGroupRequest.json ProtocolType is versions 0+ (STRING after
    // GroupInstanceId on v5+ / after MemberId below v5). Encode already takes
    // protocol_type; decode previously discarded it.
    let meta = [1u8, 2, 3];
    let req = JoinGroupRequest {
        group_id: "g",
        session_timeout_ms: 10_000,
        rebalance_timeout_ms: 10_000,
        member_id: "m1",
        group_instance_id: None,
        protocol_type: "connect",
        protocol_name: "range",
        metadata: &meta,
        reason: None,
    };
    for version in [2_i16, 5, 6, 8, 9] {
        let mut buf = BytesMut::new();
        encode_join_group_request(&mut buf, version, &req).unwrap();
        let mut cur = buf.as_ref();
        let (gid, member, instance, got, reason, session, rebalance, protocol_type) =
            decode_join_group_request_protocols(&mut cur, version).unwrap();
        assert_eq!(gid, "g");
        assert_eq!(member, "m1");
        assert_eq!(got.len(), 1);
        assert_eq!(reason, None);
        assert_eq!(session, 10_000);
        assert_eq!(rebalance, 10_000);
        assert_eq!(protocol_type, "connect");
        if version >= 5 {
            assert_eq!(instance, None);
        }
        assert!(
            cur.is_empty(),
            "JoinGroup request v{version} ProtocolType has unread bytes"
        );
    }

    let mut with = BytesMut::new();
    encode_join_group_request(&mut with, 2, &req).unwrap();
    let mut consumer = BytesMut::new();
    encode_join_group_request(&mut consumer, 2, &join_req(&meta)).unwrap();
    assert_ne!(
        &with[..],
        &consumer[..],
        "v2 ProtocolType is not always consumer"
    );
    let mut cur = consumer.as_ref();
    let (.., protocol_type) = decode_join_group_request_protocols(&mut cur, 2).unwrap();
    assert_eq!(protocol_type, "consumer");
}
#[test]
fn join_group_response_throttle_time_ms_matches_java() {
    // Kafka 4.0.0 JoinGroupResponse.json ThrottleTimeMs is versions 2+ (INT32 on
    // spoken v2–v9; first field; ignorable). KIP-219 only changes
    // shouldClientThrottle (v3+). Empty-Members v2 == v3 == v4 == v5 (classic;
    // GroupInstanceId is on members); v6 is compact; v7 == v8 (ProtocolType /
    // nullable ProtocolName; Reason is on the request); v9 adds SkipAssignment.
    // Top-level ErrorCode is at bytes 4–5.
    let members: &[JoinMember] = &[];
    for version in [2, 3, 4, 5, 6, 7, 8, 9] {
        let mut buf = BytesMut::new();
        encode_join_group_response_with_throttle(
            &mut buf, version, 0, 0, "", "", "", members, 3_600_000,
        )
        .unwrap();
        let mut cur = buf.as_ref();
        let (err, gen, protocol, leader, member, skip, got, ptype, throttle) =
            decode_join_group_response(&mut cur, version).unwrap();
        assert_eq!(err, 0);
        assert_eq!(gen, 0);
        assert_eq!(protocol, "");
        assert_eq!(leader, "");
        assert_eq!(member, "");
        assert!(!skip);
        assert!(got.is_empty());
        assert_eq!(ptype, None);
        assert_eq!(throttle, 3_600_000);
        assert!(
            cur.is_empty(),
            "JoinGroup v{version} ThrottleTimeMs has unread bytes"
        );
    }

    let mut with = BytesMut::new();
    encode_join_group_response_with_throttle(&mut with, 2, 0, 0, "", "", "", members, 3_600_000)
        .unwrap();
    let mut zero = BytesMut::new();
    encode_join_group_response_with_throttle(&mut zero, 2, 0, 0, "", "", "", members, 0).unwrap();
    assert_ne!(
        &with[..],
        &zero[..],
        "v2 ThrottleTimeMs is not always the JSON default 0"
    );
    let mut conv = BytesMut::new();
    encode_join_group_response(&mut conv, 2, 0, 0, "", "", "", members).unwrap();
    assert_eq!(
        &conv[..],
        &zero[..],
        "encode_join_group_response still writes ThrottleTimeMs 0"
    );
    assert_eq!(
        &with[4..6],
        &[0, 0],
        "v2 top-level ErrorCode is at bytes 4-5"
    );

    let mut v3_with = BytesMut::new();
    encode_join_group_response_with_throttle(&mut v3_with, 3, 0, 0, "", "", "", members, 3_600_000)
        .unwrap();
    let mut v4_with = BytesMut::new();
    encode_join_group_response_with_throttle(&mut v4_with, 4, 0, 0, "", "", "", members, 3_600_000)
        .unwrap();
    let mut v5_with = BytesMut::new();
    encode_join_group_response_with_throttle(&mut v5_with, 5, 0, 0, "", "", "", members, 3_600_000)
        .unwrap();
    assert_eq!(
        &with[..],
        &v3_with[..],
        "empty-Members ThrottleTimeMs bodies: v2 == v3"
    );
    assert_eq!(
        &v3_with[..],
        &v4_with[..],
        "empty-Members ThrottleTimeMs bodies: v3 == v4"
    );
    assert_eq!(
        &v4_with[..],
        &v5_with[..],
        "empty-Members ThrottleTimeMs bodies: v4 == v5"
    );
    let mut v6_with = BytesMut::new();
    encode_join_group_response_with_throttle(&mut v6_with, 6, 0, 0, "", "", "", members, 3_600_000)
        .unwrap();
    assert_ne!(&v5_with[..], &v6_with[..], "v6 adds compact tagged fields");
    let mut v7_with = BytesMut::new();
    encode_join_group_response_with_throttle(&mut v7_with, 7, 0, 0, "", "", "", members, 3_600_000)
        .unwrap();
    assert_ne!(
        &v6_with[..],
        &v7_with[..],
        "v7 adds ProtocolType after GenerationId"
    );
    let mut v8_with = BytesMut::new();
    encode_join_group_response_with_throttle(&mut v8_with, 8, 0, 0, "", "", "", members, 3_600_000)
        .unwrap();
    assert_eq!(
        &v7_with[..],
        &v8_with[..],
        "empty-Members ThrottleTimeMs bodies: v7 == v8"
    );
    let mut v9_with = BytesMut::new();
    encode_join_group_response_with_throttle(&mut v9_with, 9, 0, 0, "", "", "", members, 3_600_000)
        .unwrap();
    assert_ne!(
        &v8_with[..],
        &v9_with[..],
        "v9 adds SkipAssignment after Leader"
    );
}
#[test]
fn join_group_v6_response_matches_compact_layout() {
    // Throttle 0, error 0, generation 7, compact "range", compact "l",
    // compact "m1", empty members, tagged.
    const RESP: &[u8] = &[
        0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x07, 0x06, 0x72, 0x61, 0x6e, 0x67,
        0x65, 0x02, 0x6c, 0x03, 0x6d, 0x31, 0x01, 0x00,
    ];
    let mut buf = BytesMut::new();
    encode_join_group_response(&mut buf, 6, 0, 7, "range", "l", "m1", &[]).unwrap();
    assert_eq!(&buf[..], RESP);
}
#[test]
fn join_group_v7_response_matches_compact_layout() {
    // v6 plus null ProtocolType before ProtocolName.
    const RESP: &[u8] = &[
        0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x07, 0x00, 0x06, 0x72, 0x61, 0x6e,
        0x67, 0x65, 0x02, 0x6c, 0x03, 0x6d, 0x31, 0x01, 0x00,
    ];
    let mut buf = BytesMut::new();
    encode_join_group_response(&mut buf, 7, 0, 7, "range", "l", "m1", &[]).unwrap();
    assert_eq!(&buf[..], RESP);
    let mut v6 = BytesMut::new();
    encode_join_group_response(&mut v6, 6, 0, 7, "range", "l", "m1", &[]).unwrap();
    assert_ne!(
        &buf[..],
        &v6[..],
        "JoinGroup v7 response must include ProtocolType"
    );
}
#[test]
fn join_group_v9_response_matches_compact_layout() {
    // v7 plus SkipAssignment 0 after Leader.
    const RESP: &[u8] = &[
        0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x07, 0x00, 0x06, 0x72, 0x61, 0x6e,
        0x67, 0x65, 0x02, 0x6c, 0x00, 0x03, 0x6d, 0x31, 0x01, 0x00,
    ];
    let mut buf = BytesMut::new();
    encode_join_group_response(&mut buf, 9, 0, 7, "range", "l", "m1", &[]).unwrap();
    assert_eq!(&buf[..], RESP);
    let mut v7 = BytesMut::new();
    encode_join_group_response(&mut v7, 7, 0, 7, "range", "l", "m1", &[]).unwrap();
    assert_ne!(
        &buf[..],
        &v7[..],
        "JoinGroup v9 response must include SkipAssignment"
    );
}
#[test]
fn join_group_v7_empty_protocol_name_is_null() {
    // Java JoinGroupResponse: v7+ empty ProtocolName is null (compact 0x00);
    // v6 empty is compact empty string (0x01). Leader / member stay "".
    const V7: &[u8] = &[
        0x00, 0x00, 0x00, 0x00, 0x00, 0x10, 0xff, 0xff, 0xff, 0xff, 0x00, 0x00, 0x01, 0x01, 0x01,
        0x00,
    ];
    const V6: &[u8] = &[
        0x00, 0x00, 0x00, 0x00, 0x00, 0x10, 0xff, 0xff, 0xff, 0xff, 0x01, 0x01, 0x01, 0x01, 0x00,
    ];
    let mut v7 = BytesMut::new();
    encode_join_group_response(
        &mut v7,
        7,
        16,
        JoinGroupRequest::UNKNOWN_GENERATION_ID,
        JoinGroupRequest::UNKNOWN_PROTOCOL_NAME,
        JoinGroupRequest::UNKNOWN_MEMBER_ID,
        JoinGroupRequest::UNKNOWN_MEMBER_ID,
        &[],
    )
    .unwrap();
    assert_eq!(&v7[..], V7);
    let mut v6 = BytesMut::new();
    encode_join_group_response(
        &mut v6,
        6,
        16,
        JoinGroupRequest::UNKNOWN_GENERATION_ID,
        JoinGroupRequest::UNKNOWN_PROTOCOL_NAME,
        JoinGroupRequest::UNKNOWN_MEMBER_ID,
        JoinGroupRequest::UNKNOWN_MEMBER_ID,
        &[],
    )
    .unwrap();
    assert_eq!(&v6[..], V6);
    let mut cur = &v7[..];
    let (err, gen, protocol, leader, member, skip, members, ..) =
        decode_join_group_response(&mut cur, 7).unwrap();
    assert_eq!(err, 16);
    assert_eq!(gen, JoinGroupRequest::UNKNOWN_GENERATION_ID);
    assert_eq!(protocol, JoinGroupRequest::UNKNOWN_PROTOCOL_NAME);
    assert_eq!(leader, JoinGroupRequest::UNKNOWN_MEMBER_ID);
    assert_eq!(member, JoinGroupRequest::UNKNOWN_MEMBER_ID);
    assert!(!skip);
    assert!(members.is_empty());
    assert!(
        cur.is_empty(),
        "v7 null ProtocolName leftover {} bytes",
        cur.len()
    );
    let mut cur = &v6[..];
    let (err, _, protocol, ..) = decode_join_group_response(&mut cur, 6).unwrap();
    assert_eq!(err, 16);
    assert_eq!(protocol, JoinGroupRequest::UNKNOWN_PROTOCOL_NAME);
    assert!(
        cur.is_empty(),
        "v6 empty ProtocolName leftover {} bytes",
        cur.len()
    );
}
#[test]
fn join_group_response_protocol_name_matches_java() {
    assert_eq!(JoinGroupResponse::protocol_name(6, None), Some(""));
    assert_eq!(JoinGroupResponse::protocol_name(6, Some("")), Some(""));
    assert_eq!(
        JoinGroupResponse::protocol_name(6, Some("range")),
        Some("range")
    );
    assert_eq!(JoinGroupResponse::protocol_name(7, Some("")), None);
    assert_eq!(JoinGroupResponse::protocol_name(7, None), None);
    assert_eq!(
        JoinGroupResponse::protocol_name(7, Some("range")),
        Some("range")
    );
    assert_eq!(
        JoinGroupResponse::protocol_name(2, None),
        Some(JoinGroupRequest::UNKNOWN_PROTOCOL_NAME)
    );

    for version in [2_i16, 6, 7, 9] {
        let rewritten = JoinGroupResponse::protocol_name(version, Some(""));
        let mut buf = BytesMut::new();
        encode_join_group_response(
            &mut buf,
            version,
            16,
            JoinGroupRequest::UNKNOWN_GENERATION_ID,
            rewritten.unwrap_or(""),
            JoinGroupRequest::UNKNOWN_MEMBER_ID,
            JoinGroupRequest::UNKNOWN_MEMBER_ID,
            &[],
        )
        .unwrap();
        let mut cur = buf.as_ref();
        let (err, _, protocol, ..) = decode_join_group_response(&mut cur, version).unwrap();
        assert_eq!(err, 16);
        assert_eq!(protocol, JoinGroupRequest::UNKNOWN_PROTOCOL_NAME);
        assert!(cur.is_empty(), "{} bytes left over", cur.len());
    }
    for version in [2_i16, 6, 7, 9] {
        let rewritten = JoinGroupResponse::protocol_name(version, None);
        let mut buf = BytesMut::new();
        encode_join_group_response(
            &mut buf,
            version,
            16,
            JoinGroupRequest::UNKNOWN_GENERATION_ID,
            rewritten.unwrap_or(""),
            JoinGroupRequest::UNKNOWN_MEMBER_ID,
            JoinGroupRequest::UNKNOWN_MEMBER_ID,
            &[],
        )
        .unwrap();
        let mut cur = buf.as_ref();
        let (err, _, protocol, ..) = decode_join_group_response(&mut cur, version).unwrap();
        assert_eq!(err, 16);
        assert_eq!(protocol, JoinGroupRequest::UNKNOWN_PROTOCOL_NAME);
        assert!(cur.is_empty(), "{} bytes left over", cur.len());
    }
}
#[test]
fn join_group_error_response_matches_java() {
    // Java JoinGroupRequest.getErrorResponse: UNKNOWN generation /
    // protocol / member sentinels, empty members, throttle JSON default 0.
    // ProtocolName is null on v7+ and empty string below. SkipAssignment
    // on v9+ stays the JSON default (false).
    const V7: &[u8] = &[
        0x00, 0x00, 0x00, 0x00, 0x00, 0x10, 0xff, 0xff, 0xff, 0xff, 0x00, 0x00, 0x01, 0x01, 0x01,
        0x00,
    ];
    for version in [2_i16, 6, 7, 9] {
        let mut expected = BytesMut::new();
        encode_join_group_response(
            &mut expected,
            version,
            16,
            JoinGroupRequest::UNKNOWN_GENERATION_ID,
            JoinGroupRequest::UNKNOWN_PROTOCOL_NAME,
            JoinGroupRequest::UNKNOWN_MEMBER_ID,
            JoinGroupRequest::UNKNOWN_MEMBER_ID,
            &[],
        )
        .unwrap();
        let mut got = BytesMut::new();
        JoinGroupRequest::error_response(&mut got, version, 16, 0).unwrap();
        assert_eq!(
            &got[..],
            &expected[..],
            "JoinGroup v{version} getErrorResponse must match sentinel encode"
        );
        if version == 7 {
            assert_eq!(&got[..], V7);
        }
        let mut cur = &got[..];
        let (err, gen, protocol, leader, member, skip, members, ..) =
            decode_join_group_response(&mut cur, version).unwrap();
        assert_eq!(err, 16);
        assert_eq!(gen, JoinGroupRequest::UNKNOWN_GENERATION_ID);
        assert_eq!(protocol, JoinGroupRequest::UNKNOWN_PROTOCOL_NAME);
        assert_eq!(leader, JoinGroupRequest::UNKNOWN_MEMBER_ID);
        assert_eq!(member, JoinGroupRequest::UNKNOWN_MEMBER_ID);
        assert!(!skip, "v{version} SkipAssignment JSON default is false");
        assert!(members.is_empty());
        assert!(cur.is_empty(), "{} bytes left over", cur.len());
    }
    let mut v6 = BytesMut::new();
    JoinGroupRequest::error_response(&mut v6, 6, 16, 0).unwrap();
    let mut v7 = BytesMut::new();
    JoinGroupRequest::error_response(&mut v7, 7, 16, 0).unwrap();
    assert_ne!(
        &v6[..],
        &v7[..],
        "v7+ getErrorResponse ProtocolName is null, not empty compact string"
    );
    let mut v9 = BytesMut::new();
    JoinGroupRequest::error_response(&mut v9, 9, 16, 0).unwrap();
    assert_ne!(
        &v7[..],
        &v9[..],
        "v9 getErrorResponse must include SkipAssignment"
    );
}
#[test]
fn join_group_request_error_response_matches_java() {
    // Java 4.0 JoinGroupRequest.getErrorResponse writes UNKNOWN generation /
    // protocol / member sentinels, empty Members, and ThrottleTimeMs from the
    // argument. ProtocolName is null on v7+ and empty below. ProtocolType stays
    // JSON-null. SkipAssignment stays JSON-false on v9+. Convenience encode still
    // writes ThrottleTimeMs 0.
    let code = 16_i16;
    for version in [2_i16, 6, 7, 9] {
        let mut buf = BytesMut::new();
        JoinGroupRequest::error_response(&mut buf, version, code, 3_600_000).unwrap();
        let mut cur = buf.as_ref();
        let (err, gen, protocol, leader, member, skip, members, ptype, throttle) =
            decode_join_group_response(&mut cur, version).unwrap();
        assert_eq!(err, code);
        assert_eq!(gen, JoinGroupRequest::UNKNOWN_GENERATION_ID);
        assert_eq!(protocol, JoinGroupRequest::UNKNOWN_PROTOCOL_NAME);
        assert_eq!(leader, JoinGroupRequest::UNKNOWN_MEMBER_ID);
        assert_eq!(member, JoinGroupRequest::UNKNOWN_MEMBER_ID);
        assert!(!skip, "v{version} SkipAssignment JSON default is false");
        assert!(members.is_empty());
        assert!(ptype.is_none(), "v{version} ProtocolType stays JSON-null");
        assert_eq!(throttle, 3_600_000);
        check_join_group_error_response(version, cur);

        let mut expected = BytesMut::new();
        encode_join_group_response_with_throttle(
            &mut expected,
            version,
            code,
            JoinGroupRequest::UNKNOWN_GENERATION_ID,
            JoinGroupRequest::UNKNOWN_PROTOCOL_NAME,
            JoinGroupRequest::UNKNOWN_MEMBER_ID,
            JoinGroupRequest::UNKNOWN_MEMBER_ID,
            &[],
            3_600_000,
        )
        .unwrap();
        assert_eq!(&buf[..], &expected[..]);
    }

    let mut conv = BytesMut::new();
    encode_join_group_response(
        &mut conv,
        2,
        code,
        JoinGroupRequest::UNKNOWN_GENERATION_ID,
        JoinGroupRequest::UNKNOWN_PROTOCOL_NAME,
        JoinGroupRequest::UNKNOWN_MEMBER_ID,
        JoinGroupRequest::UNKNOWN_MEMBER_ID,
        &[],
    )
    .unwrap();
    let mut with = BytesMut::new();
    JoinGroupRequest::error_response(&mut with, 2, code, 3_600_000).unwrap();
    assert_ne!(
        &with[..],
        &conv[..],
        "JoinGroup Request.getErrorResponse must write the throttleTimeMs argument"
    );
    let mut zero = BytesMut::new();
    JoinGroupRequest::error_response(&mut zero, 2, code, 0).unwrap();
    assert_eq!(
        &zero[..],
        &conv[..],
        "JoinGroup Request.getErrorResponse throttle 0 matches convenience encode"
    );
}
fn check_join_group_error_response(version: i16, cur: &[u8]) {
    let msg = match version {
        2 => "JoinGroup v2 Request.getErrorResponse has unread bytes",
        6 => "JoinGroup v6 Request.getErrorResponse has unread bytes",
        7 => "JoinGroup v7 Request.getErrorResponse has unread bytes",
        9 => "JoinGroup v9 Request.getErrorResponse has unread bytes",
        _ => "JoinGroup Request.getErrorResponse has unread bytes",
    };
    assert!(cur.is_empty(), "{msg}; {} bytes left over", cur.len());
}
#[test]
fn join_group_response_error_counts_matches_java() {
    // Java JoinGroupResponse.errorCounts:
    // Collections.singletonMap(Errors.forCode(data.errorCode()), 1), including
    // NONE.
    assert_eq!(
        JoinGroupResponse::error_counts(0),
        HashMap::from([(0, 1)]),
        "NONE is a singleton 1, not an empty map"
    );
    assert_eq!(
        JoinGroupResponse::error_counts(crate::error::REBALANCE_IN_PROGRESS),
        HashMap::from([(crate::error::REBALANCE_IN_PROGRESS, 1)])
    );
    for version in 2..=9_i16 {
        let mut resp = BytesMut::new();
        encode_join_group_response(
            &mut resp,
            version,
            crate::error::NOT_COORDINATOR,
            JoinGroupRequest::UNKNOWN_GENERATION_ID,
            JoinGroupRequest::UNKNOWN_PROTOCOL_NAME,
            JoinGroupRequest::UNKNOWN_MEMBER_ID,
            JoinGroupRequest::UNKNOWN_MEMBER_ID,
            &[],
        )
        .unwrap();
        let mut cur = &resp[..];
        let (err, ..) = decode_join_group_response(&mut cur, version).unwrap();
        assert_eq!(
            JoinGroupResponse::error_counts(err),
            HashMap::from([(crate::error::NOT_COORDINATOR, 1)]),
            "JoinGroup v{version} errorCounts must count the decoded code"
        );
        assert!(cur.is_empty(), "{} bytes left over", cur.len());
    }
}
#[test]
fn join_group_response_protocol_type_matches_java() {
    for version in [7_i16, 8, 9] {
        let mut buf = BytesMut::new();
        encode_join_group_response_with_protocol_type(
            &mut buf,
            version,
            0,
            7,
            "range",
            "l",
            "m1",
            &[],
            Some("consumer"),
        )
        .unwrap();
        let mut cur = buf.as_ref();
        let (err, gen, proto, leader, mid, skip, members, ptype, ..) =
            decode_join_group_response(&mut cur, version).unwrap();
        assert_eq!(err, 0);
        assert_eq!(gen, 7);
        assert_eq!(proto, "range");
        assert_eq!(leader, "l");
        assert_eq!(mid, "m1");
        assert!(!skip);
        assert!(members.is_empty());
        assert_eq!(ptype.as_deref(), Some("consumer"));
        assert!(
            cur.is_empty(),
            "JoinGroup v{version} response ProtocolType has unread bytes"
        );
    }

    for version in [2_i16, 6] {
        let mut buf = BytesMut::new();
        encode_join_group_response_with_protocol_type(
            &mut buf,
            version,
            0,
            7,
            "range",
            "l",
            "m1",
            &[],
            Some("consumer"),
        )
        .unwrap();
        let mut cur = buf.as_ref();
        let (.., ptype, _) = decode_join_group_response(&mut cur, version).unwrap();
        assert!(
            cur.is_empty(),
            "JoinGroup v{version} response ProtocolType has unread bytes"
        );
        assert_eq!(
            ptype, None,
            "JoinGroup v{version} omits response ProtocolType even when the body has a value"
        );
    }

    let mut with = BytesMut::new();
    encode_join_group_response_with_protocol_type(
        &mut with,
        7,
        0,
        7,
        "range",
        "l",
        "m1",
        &[],
        Some("consumer"),
    )
    .unwrap();
    let mut none = BytesMut::new();
    encode_join_group_response_with_protocol_type(
        &mut none,
        7,
        0,
        7,
        "range",
        "l",
        "m1",
        &[],
        None,
    )
    .unwrap();
    assert_ne!(
        &with[..],
        &none[..],
        "v7 response ProtocolType is not always the JSON default null"
    );
    let mut conv = BytesMut::new();
    encode_join_group_response(&mut conv, 7, 0, 7, "range", "l", "m1", &[]).unwrap();
    assert_eq!(
        &conv[..],
        &none[..],
        "encode_join_group_response still writes null ProtocolType"
    );
    let mut v6_with = BytesMut::new();
    encode_join_group_response_with_protocol_type(
        &mut v6_with,
        6,
        0,
        7,
        "range",
        "l",
        "m1",
        &[],
        Some("consumer"),
    )
    .unwrap();
    let mut v6_none = BytesMut::new();
    encode_join_group_response_with_protocol_type(
        &mut v6_none,
        6,
        0,
        7,
        "range",
        "l",
        "m1",
        &[],
        None,
    )
    .unwrap();
    assert_eq!(
        &v6_with[..],
        &v6_none[..],
        "v6 encode omits response ProtocolType even when the body has a value"
    );
    assert_ne!(
        &v6_with[..],
        &with[..],
        "v7 adds response ProtocolType after GenerationId"
    );

    let mut empty_buf = BytesMut::new();
    encode_join_group_response_with_protocol_type(
        &mut empty_buf,
        7,
        0,
        7,
        "range",
        "l",
        "m1",
        &[],
        Some(""),
    )
    .unwrap();
    let mut cur = empty_buf.as_ref();
    let (.., ptype, _) = decode_join_group_response(&mut cur, 7).unwrap();
    assert_eq!(ptype.as_deref(), Some(""));
    assert!(cur.is_empty(), "{} bytes left over", cur.len());
    assert_ne!(
        &empty_buf[..],
        &none[..],
        "empty response ProtocolType is still present (Java != null)"
    );
}
#[test]
fn join_group_response_member_group_instance_id_matches_java() {
    // Kafka 4.0.0 JoinGroupResponse.json member GroupInstanceId is versions 5+
    // (nullable STRING after member MemberId / before Metadata; default null).
    // Encode previously always wrote null. Decode previously discarded it.
    let with_member = [JoinMember {
        member_id: "m1".into(),
        group_instance_id: Some("i".into()),
        metadata: vec![1, 2, 3],
    }];
    let none_member = [JoinMember {
        member_id: "m1".into(),
        group_instance_id: None,
        metadata: vec![1, 2, 3],
    }];
    for version in [5_i16, 6, 7, 8, 9] {
        let mut buf = BytesMut::new();
        encode_join_group_response(&mut buf, version, 0, 7, "range", "l", "m1", &with_member)
            .unwrap();
        let mut cur = buf.as_ref();
        let (err, gen, proto, leader, mid, skip, got, ..) =
            decode_join_group_response(&mut cur, version).unwrap();
        assert_eq!(
            (
                err,
                gen,
                proto.as_str(),
                leader.as_str(),
                mid.as_str(),
                skip
            ),
            (0, 7, "range", "l", "m1", false)
        );
        let member = got.first().expect("one member");
        assert_eq!(member.member_id, "m1");
        assert_eq!(member.group_instance_id.as_deref(), Some("i"));
        assert_eq!(member.metadata, vec![1, 2, 3]);
        assert!(
            cur.is_empty(),
            "JoinGroup v{version} member GroupInstanceId has unread bytes"
        );
    }

    for version in [2_i16, 3, 4] {
        let mut buf = BytesMut::new();
        encode_join_group_response(&mut buf, version, 0, 7, "range", "l", "m1", &with_member)
            .unwrap();
        let mut cur = buf.as_ref();
        let (.., got, _, _) = decode_join_group_response(&mut cur, version).unwrap();
        assert!(
            cur.is_empty(),
            "JoinGroup v{version} member GroupInstanceId has unread bytes"
        );
        let member = got.first().expect("one member");
        assert_eq!(
            member.group_instance_id, None,
            "JoinGroup v{version} omits member GroupInstanceId even when the body has an instance id"
        );
    }

    let mut with = BytesMut::new();
    encode_join_group_response(&mut with, 5, 0, 7, "range", "l", "m1", &with_member).unwrap();
    let mut none = BytesMut::new();
    encode_join_group_response(&mut none, 5, 0, 7, "range", "l", "m1", &none_member).unwrap();
    assert_ne!(
        &with[..],
        &none[..],
        "v5 member GroupInstanceId is not always the JSON default null"
    );
    let mut conv = BytesMut::new();
    encode_join_group_response(&mut conv, 5, 0, 7, "range", "l", "m1", &none_member).unwrap();
    assert_eq!(
        &conv[..],
        &none[..],
        "encode_join_group_response still writes null member GroupInstanceId when the body is None"
    );
    assert_eq!(
        with.get(32..35),
        Some([0, 1, b'i'].as_slice()),
        "v5 classic member GroupInstanceId follows member MemberId STRING m1"
    );

    let mut v2_with = BytesMut::new();
    encode_join_group_response(&mut v2_with, 2, 0, 7, "range", "l", "m1", &with_member).unwrap();
    let mut v2_none = BytesMut::new();
    encode_join_group_response(&mut v2_none, 2, 0, 7, "range", "l", "m1", &none_member).unwrap();
    assert_eq!(
        &v2_with[..],
        &v2_none[..],
        "v2 encode omits member GroupInstanceId even when the body has an instance id"
    );
    let mut v4_with = BytesMut::new();
    encode_join_group_response(&mut v4_with, 4, 0, 7, "range", "l", "m1", &with_member).unwrap();
    assert_eq!(
        &v2_with[..],
        &v4_with[..],
        "member GroupInstanceId bodies: v2 == v4"
    );
    assert_ne!(
        &v4_with[..],
        &with[..],
        "v5 adds member GroupInstanceId after member MemberId"
    );

    let mut v6 = BytesMut::new();
    encode_join_group_response(&mut v6, 6, 0, 7, "range", "l", "m1", &with_member).unwrap();
    assert_ne!(
        &with[..],
        &v6[..],
        "v6 adds compact strings and tagged fields"
    );
    let mut v7 = BytesMut::new();
    encode_join_group_response(&mut v7, 7, 0, 7, "range", "l", "m1", &with_member).unwrap();
    assert_ne!(&v6[..], &v7[..], "v7 adds response ProtocolType");
    let mut v8 = BytesMut::new();
    encode_join_group_response(&mut v8, 8, 0, 7, "range", "l", "m1", &with_member).unwrap();
    assert_eq!(&v7[..], &v8[..], "member GroupInstanceId bodies: v7 == v8");
    let mut v9 = BytesMut::new();
    encode_join_group_response(&mut v9, 9, 0, 7, "range", "l", "m1", &with_member).unwrap();
    assert_ne!(&v8[..], &v9[..], "v9 adds SkipAssignment");

    let empty_member = [JoinMember {
        member_id: "m1".into(),
        group_instance_id: Some(String::new()),
        metadata: vec![1, 2, 3],
    }];
    let mut empty = BytesMut::new();
    encode_join_group_response(&mut empty, 5, 0, 7, "range", "l", "m1", &empty_member).unwrap();
    let mut cur = empty.as_ref();
    let (.., got, _, _) = decode_join_group_response(&mut cur, 5).unwrap();
    assert_eq!(
        got.first().and_then(|m| m.group_instance_id.as_deref()),
        Some("")
    );
    assert!(cur.is_empty(), "{} bytes left over", cur.len());
    assert_ne!(
        &empty[..],
        &none[..],
        "empty member GroupInstanceId is still present (Java != null)"
    );
}
