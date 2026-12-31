use super::*;

#[test]
fn sync_group_are_mandatory_protocol_type_and_name_present_matches_java() {
    assert!(SyncGroupRequest::are_mandatory_protocol_type_and_name_present(4, None, None));
    assert!(SyncGroupRequest::are_mandatory_protocol_type_and_name_present(4, None, Some("range")));
    assert!(
        SyncGroupRequest::are_mandatory_protocol_type_and_name_present(
            5,
            Some("consumer"),
            Some("range")
        )
    );
    assert!(SyncGroupRequest::are_mandatory_protocol_type_and_name_present(5, Some(""), Some("")));
    assert!(
        !SyncGroupRequest::are_mandatory_protocol_type_and_name_present(5, None, Some("range"))
    );
    assert!(
        !SyncGroupRequest::are_mandatory_protocol_type_and_name_present(5, Some("consumer"), None)
    );
    assert!(!SyncGroupRequest::are_mandatory_protocol_type_and_name_present(5, None, None));
}
#[test]
fn sync_group_request_group_assignments_matches_java() {
    // Java SyncGroupRequest.groupAssignments: HashMap.put of
    // memberId → assignment bytes. A later member overwrites.
    assert!(SyncGroupRequest::group_assignments(&[]).is_empty());
    let one = vec![("m1".into(), vec![1, 2, 3])];
    assert_eq!(
        SyncGroupRequest::group_assignments(&one),
        HashMap::from([("m1".into(), vec![1, 2, 3])])
    );
    let overwrite = vec![
        ("m1".into(), vec![1]),
        ("m2".into(), vec![9]),
        ("m1".into(), vec![7, 8]),
    ];
    assert_eq!(
        SyncGroupRequest::group_assignments(&overwrite),
        HashMap::from([("m1".into(), vec![7, 8]), ("m2".into(), vec![9])])
    );
    let two = vec![("a".into(), vec![1]), ("b".into(), vec![2, 3])];
    let mut buf = BytesMut::new();
    encode_sync_group_request(&mut buf, 0, &sync_req(&two)).unwrap();
    let mut cur = buf.as_ref();
    let (_gid, _mid, decoded, ..) = decode_sync_group_request(&mut cur, 0).unwrap();
    assert_eq!(decoded, two);
    assert_eq!(
        SyncGroupRequest::group_assignments(&decoded),
        HashMap::from([("a".into(), vec![1]), ("b".into(), vec![2, 3])])
    );
    assert!(cur.is_empty(), "{} bytes left over", cur.len());
    buf.clear();
    encode_sync_group_request(&mut buf, 5, &sync_req(&two)).unwrap();
    let mut cur = buf.as_ref();
    let (_gid, _mid, decoded, ..) = decode_sync_group_request(&mut cur, 5).unwrap();
    assert_eq!(decoded, two);
    assert_eq!(
        SyncGroupRequest::group_assignments(&decoded),
        SyncGroupRequest::group_assignments(&two)
    );
    assert!(cur.is_empty(), "{} bytes left over", cur.len());
}
#[test]
fn sync_group_request_build_matches_java() {
    SyncGroupRequest::build(2, None).unwrap();
    SyncGroupRequest::build(3, None).unwrap();
    SyncGroupRequest::build(3, Some("i")).unwrap();
    SyncGroupRequest::build(3, Some("")).unwrap();
    SyncGroupRequest::build(5, Some("i")).unwrap();
    let v2 = SyncGroupRequest::build(2, Some("i")).unwrap_err();
    assert!(
        matches!(v2, Error::Unsupported(_)),
        "v2 with group.instance.id is Java UnsupportedVersionException, got {v2}"
    );
    assert!(
        v2.to_string()
            .contains("does not support usage of config group.instance.id"),
        "got {v2}"
    );
    let empty = SyncGroupRequest::build(0, Some("")).unwrap_err();
    assert!(
        matches!(empty, Error::Unsupported(_)),
        "empty group.instance.id is still present (Java != null), got {empty}"
    );
    let empty_assign: [(String, Vec<u8>); 0] = [];
    let ignored = SyncGroupRequest {
        group_id: "g",
        generation_id: 7,
        member_id: "m1",
        group_instance_id: Some("ignored-on-v0"),
        protocol_type: "consumer",
        protocol_name: "range",
        assignments: &empty_assign,
    };
    encode_sync_group_request(&mut BytesMut::new(), 0, &ignored).unwrap();
    assert!(
        SyncGroupRequest::build(0, Some("ignored-on-v0")).is_err(),
        "encode omits group.instance.id below v3; Builder.build rejects it"
    );

    let two = vec![("a".into(), vec![1]), ("b".into(), vec![2, 3])];
    for version in [3_i16, 5] {
        SyncGroupRequest::build(version, Some("i")).unwrap();
        let req = SyncGroupRequest {
            group_id: "g",
            generation_id: 7,
            member_id: "m1",
            group_instance_id: Some("i"),
            protocol_type: "consumer",
            protocol_name: "range",
            assignments: &two,
        };
        let mut buf = BytesMut::new();
        encode_sync_group_request(&mut buf, version, &req).unwrap();
        let mut cur = buf.as_ref();
        let decoded = decode_sync_group_request(&mut cur, version).unwrap().2;
        assert_eq!(decoded, two);
        assert!(cur.is_empty(), "{} bytes left over", cur.len());
    }
    for version in [0_i16, 2, 3, 5] {
        SyncGroupRequest::build(version, None).unwrap();
        let mut buf = BytesMut::new();
        encode_sync_group_request(&mut buf, version, &sync_req(&two)).unwrap();
        let mut cur = buf.as_ref();
        let decoded = decode_sync_group_request(&mut cur, version).unwrap().2;
        assert_eq!(decoded, two);
        assert!(cur.is_empty(), "{} bytes left over", cur.len());
    }
}
fn sync_req(assignments: &[(String, Vec<u8>)]) -> SyncGroupRequest<'_> {
    SyncGroupRequest {
        group_id: "g",
        generation_id: 7,
        member_id: "m1",
        group_instance_id: None,
        protocol_type: "consumer",
        protocol_name: "range",
        assignments,
    }
}
#[test]
fn sync_group_v0_v2_match_and_v1_adds_throttle() {
    // Instance id is v3+. ProtocolType / ProtocolName are v5+.
    const REQ: &[u8] = &[
        0x00, 0x01, 0x67, 0x00, 0x00, 0x00, 0x07, 0x00, 0x02, 0x6d, 0x31, 0x00, 0x00, 0x00, 0x00,
    ];
    let empty: [(String, Vec<u8>); 0] = [];
    let req = SyncGroupRequest {
        group_id: "g",
        generation_id: 7,
        member_id: "m1",
        group_instance_id: Some("ignored-on-v0"),
        protocol_type: "consumer",
        protocol_name: "range",
        assignments: &empty,
    };
    let mut v0 = BytesMut::new();
    encode_sync_group_request(&mut v0, 0, &req).unwrap();
    let mut v1 = BytesMut::new();
    encode_sync_group_request(&mut v1, 1, &req).unwrap();
    let mut v2 = BytesMut::new();
    encode_sync_group_request(&mut v2, 2, &req).unwrap();
    assert_eq!(&v0[..], REQ);
    assert_eq!(v0.as_ref(), v1.as_ref(), "v0 and v1 request bodies match");
    assert_eq!(v1.as_ref(), v2.as_ref(), "v1 and v2 request bodies match");
    let mut cur = v0.as_ref();
    let (gid, mid, got, ..) = decode_sync_group_request(&mut cur, 0).unwrap();
    assert_eq!((gid.as_str(), mid.as_str()), ("g", "m1"));
    assert!(got.is_empty());
    assert!(cur.is_empty(), "{} bytes left over", cur.len());
    let mut cur = v2.as_ref();
    let (_gid, mid, _got, ..) = decode_sync_group_request(&mut cur, 2).unwrap();
    assert_eq!(mid, "m1");
    assert!(cur.is_empty(), "{} bytes left over", cur.len());

    v0.clear();
    encode_sync_group_response(&mut v0, 0, 0, &[]).unwrap();
    v1.clear();
    encode_sync_group_response(&mut v1, 1, 0, &[]).unwrap();
    v2.clear();
    encode_sync_group_response(&mut v2, 2, 0, &[]).unwrap();
    // v0: error 0, empty BYTES. v1+: throttle 0 then error 0 then BYTES.
    const RESP_V0: &[u8] = &[0x00, 0x00, 0x00, 0x00, 0x00, 0x00];
    const RESP_V1: &[u8] = &[0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00];
    assert_eq!(&v0[..], RESP_V0);
    assert_eq!(&v1[..], RESP_V1);
    assert_ne!(v0.as_ref(), v1.as_ref(), "v1 response adds ThrottleTimeMs");
    assert_eq!(v1.as_ref(), v2.as_ref(), "v1 and v2 response bodies match");
    let mut cur = v0.as_ref();
    let (err, asg, ..) = decode_sync_group_response(&mut cur, 0).unwrap();
    assert_eq!((err, asg.as_slice()), (0, &[][..]));
    assert!(cur.is_empty(), "{} bytes left over", cur.len());
    let mut cur = v1.as_ref();
    let (err, asg, ..) = decode_sync_group_response(&mut cur, 1).unwrap();
    assert_eq!((err, asg.as_slice()), (0, &[][..]));
    assert!(cur.is_empty(), "{} bytes left over", cur.len());

    v0.clear();
    let err = encode_sync_group_request(&mut v0, 6, &req).unwrap_err();
    assert!(
        err.to_string().contains("not implemented"),
        "v6 is not spoken, got {err}"
    );
    assert_eq!(crate::protocol::api_keys::pick_version(0, 0, 0, 5), Some(0));
    assert_eq!(crate::protocol::api_keys::pick_version(0, 5, 0, 5), Some(5));
    assert_eq!(crate::protocol::api_keys::pick_version(3, 5, 0, 5), Some(5));
    assert_eq!(crate::protocol::api_keys::pick_version(6, 6, 0, 5), None);
}
#[test]
fn sync_group_v3_roundtrip_reads_every_byte() {
    let assignments = vec![("m1".into(), vec![1, 2, 3])];
    let mut buf = BytesMut::new();
    encode_sync_group_request(&mut buf, 3, &sync_req(&assignments)).unwrap();
    let mut cur = &buf[..];
    let (gid, mid, got, ..) = decode_sync_group_request(&mut cur, 3).unwrap();
    assert_eq!((gid.as_str(), mid.as_str()), ("g", "m1"));
    assert_eq!(got, assignments);
    assert!(
        cur.is_empty(),
        "v3 decoder must consume instance id and assignments; {} bytes left over",
        cur.len()
    );

    buf.clear();
    encode_sync_group_response(&mut buf, 3, 0, &[1, 2, 3]).unwrap();
    let mut cur = &buf[..];
    let (err, asg, ..) = decode_sync_group_response(&mut cur, 3).unwrap();
    assert_eq!((err, asg.as_slice()), (0, &[1, 2, 3][..]));
    assert!(cur.is_empty(), "v3 response leftover {} bytes", cur.len());
}
#[test]
fn sync_group_v4_roundtrip_reads_every_byte() {
    let assignments = vec![("m1".into(), vec![1, 2, 3])];
    let mut req = BytesMut::new();
    encode_sync_group_request(&mut req, 4, &sync_req(&assignments)).unwrap();
    let mut cur = &req[..];
    let (gid, mid, got, ..) = decode_sync_group_request(&mut cur, 4).unwrap();
    assert_eq!((gid.as_str(), mid.as_str()), ("g", "m1"));
    assert_eq!(got, assignments);
    assert!(
        cur.is_empty(),
        "v4 decoder must consume compact fields and tagged fields; {} bytes left over",
        cur.len()
    );

    let mut resp = BytesMut::new();
    encode_sync_group_response(&mut resp, 4, 0, &[1, 2, 3]).unwrap();
    let mut cur = &resp[..];
    let (err, asg, ..) = decode_sync_group_response(&mut cur, 4).unwrap();
    assert_eq!((err, asg.as_slice()), (0, &[1, 2, 3][..]));
    assert!(
        cur.is_empty(),
        "v4 response must consume tagged fields; {} bytes left over",
        cur.len()
    );
}
#[test]
fn sync_group_v5_roundtrip_reads_every_byte() {
    let assignments = vec![("m1".into(), vec![1, 2, 3])];
    let mut req = BytesMut::new();
    encode_sync_group_request(&mut req, 5, &sync_req(&assignments)).unwrap();
    let mut cur = &req[..];
    let (gid, mid, got, ..) = decode_sync_group_request(&mut cur, 5).unwrap();
    assert_eq!((gid.as_str(), mid.as_str()), ("g", "m1"));
    assert_eq!(got, assignments);
    assert!(
        cur.is_empty(),
        "v5 decoder must consume ProtocolType / ProtocolName; {} bytes left over",
        cur.len()
    );

    let mut resp = BytesMut::new();
    encode_sync_group_response(&mut resp, 5, 0, &[1, 2, 3]).unwrap();
    let mut cur = &resp[..];
    let (err, asg, ..) = decode_sync_group_response(&mut cur, 5).unwrap();
    assert_eq!((err, asg.as_slice()), (0, &[1, 2, 3][..]));
    assert!(
        cur.is_empty(),
        "v5 response must consume ProtocolType / ProtocolName; {} bytes left over",
        cur.len()
    );
}
#[test]
fn sync_group_group_instance_id_matches_java() {
    let empty: [(String, Vec<u8>); 0] = [];
    for version in [3_i16, 4, 5] {
        let mut req = sync_req(&empty);
        req.group_instance_id = Some("i");
        let mut buf = BytesMut::new();
        encode_sync_group_request(&mut buf, version, &req).unwrap();
        let mut cur = buf.as_ref();
        let (gid, mid, got, inst, ..) = decode_sync_group_request(&mut cur, version).unwrap();
        assert_eq!((gid.as_str(), mid.as_str()), ("g", "m1"));
        assert!(got.is_empty());
        assert_eq!(inst.as_deref(), Some("i"));
        assert!(
            cur.is_empty(),
            "SyncGroup v{version} GroupInstanceId has unread bytes"
        );
    }

    let mut req = sync_req(&empty);
    req.group_instance_id = Some("i");
    let mut buf = BytesMut::new();
    encode_sync_group_request(&mut buf, 0, &req).unwrap();
    let mut cur = buf.as_ref();
    let (_, _, _, inst, ..) = decode_sync_group_request(&mut cur, 0).unwrap();
    assert!(cur.is_empty(), "{} bytes left over", cur.len());
    assert_eq!(
        inst, None,
        "SyncGroup v0 omits GroupInstanceId even when the body has an instance id"
    );

    let mut buf = BytesMut::new();
    encode_sync_group_request(&mut buf, 2, &req).unwrap();
    let mut cur = buf.as_ref();
    let (_, _, _, inst, ..) = decode_sync_group_request(&mut cur, 2).unwrap();
    assert!(cur.is_empty(), "{} bytes left over", cur.len());
    assert_eq!(
        inst, None,
        "SyncGroup v2 omits GroupInstanceId even when the body has an instance id"
    );

    let mut with = BytesMut::new();
    encode_sync_group_request(&mut with, 3, &req).unwrap();
    let none_req = sync_req(&empty);
    let mut none = BytesMut::new();
    encode_sync_group_request(&mut none, 3, &none_req).unwrap();
    assert_ne!(
        &with[..],
        &none[..],
        "v3 GroupInstanceId is not always the JSON default null"
    );
    let mut v0_with = BytesMut::new();
    encode_sync_group_request(&mut v0_with, 0, &req).unwrap();
    let mut v0_none = BytesMut::new();
    encode_sync_group_request(&mut v0_none, 0, &none_req).unwrap();
    assert_eq!(
        &v0_with[..],
        &v0_none[..],
        "v0 encode omits GroupInstanceId even when the body has an instance id"
    );
    let mut v2_with = BytesMut::new();
    encode_sync_group_request(&mut v2_with, 2, &req).unwrap();
    assert_eq!(
        &v0_with[..],
        &v2_with[..],
        "v0–v2 SyncGroup requests omit GroupInstanceId"
    );
    assert_ne!(
        &v2_with[..],
        &with[..],
        "v3 adds GroupInstanceId after MemberId"
    );

    let mut empty_id = sync_req(&empty);
    empty_id.group_instance_id = Some("");
    let mut empty_buf = BytesMut::new();
    encode_sync_group_request(&mut empty_buf, 3, &empty_id).unwrap();
    let mut cur = empty_buf.as_ref();
    let (_, _, _, inst, ..) = decode_sync_group_request(&mut cur, 3).unwrap();
    assert_eq!(inst.as_deref(), Some(""));
    assert!(cur.is_empty(), "{} bytes left over", cur.len());
    assert_ne!(
        &empty_buf[..],
        &none[..],
        "empty GroupInstanceId is still present (Java != null)"
    );
}
#[test]
fn sync_group_generation_id_matches_java() {
    // Kafka 4.0.0 SyncGroupRequest.json GenerationId is versions 0+ (INT32 after
    // GroupId / before MemberId on spoken v0–v5). Encode already writes
    // generation_id. Decode previously discarded it.
    let empty: [(String, Vec<u8>); 0] = [];
    for version in [0_i16, 1, 2, 3, 4, 5] {
        let req = sync_req(&empty);
        let mut buf = BytesMut::new();
        encode_sync_group_request(&mut buf, version, &req).unwrap();
        let mut cur = buf.as_ref();
        let (gid, mid, got, .., gen) = decode_sync_group_request(&mut cur, version).unwrap();
        assert_eq!((gid.as_str(), mid.as_str()), ("g", "m1"));
        assert!(got.is_empty());
        assert_eq!(gen, 7);
        assert!(
            cur.is_empty(),
            "SyncGroup v{version} GenerationId has unread bytes"
        );
    }

    let mut with = sync_req(&empty);
    with.generation_id = 7;
    let mut other = sync_req(&empty);
    other.generation_id = 1;
    let mut seven = BytesMut::new();
    encode_sync_group_request(&mut seven, 0, &with).unwrap();
    let mut one = BytesMut::new();
    encode_sync_group_request(&mut one, 0, &other).unwrap();
    assert_ne!(
        &seven[..],
        &one[..],
        "v0 GenerationId is not always the same INT32"
    );
    let mut cur = seven.as_ref();
    let (.., gen) = decode_sync_group_request(&mut cur, 0).unwrap();
    assert_eq!(gen, 7);
    assert!(cur.is_empty(), "{} bytes left over", cur.len());
    let mut cur = one.as_ref();
    let (.., gen) = decode_sync_group_request(&mut cur, 0).unwrap();
    assert_eq!(gen, 1);
    assert_eq!(
        seven.get(3..7),
        Some([0, 0, 0, 7].as_slice()),
        "v0 classic GenerationId follows GroupId STRING g"
    );

    let mut v1 = BytesMut::new();
    encode_sync_group_request(&mut v1, 1, &with).unwrap();
    assert_eq!(
        &seven[..],
        &v1[..],
        "empty-Assignments GenerationId bodies: v0 == v1"
    );
    let mut v2 = BytesMut::new();
    encode_sync_group_request(&mut v2, 2, &with).unwrap();
    assert_eq!(
        &v1[..],
        &v2[..],
        "empty-Assignments GenerationId bodies: v1 == v2"
    );
    let mut v3 = BytesMut::new();
    encode_sync_group_request(&mut v3, 3, &with).unwrap();
    assert_ne!(&v2[..], &v3[..], "v3 adds GroupInstanceId after MemberId");
    let mut v4 = BytesMut::new();
    encode_sync_group_request(&mut v4, 4, &with).unwrap();
    assert_ne!(&v3[..], &v4[..], "v4 adds compact tagged fields");
    let mut v5 = BytesMut::new();
    encode_sync_group_request(&mut v5, 5, &with).unwrap();
    assert_ne!(
        &v4[..],
        &v5[..],
        "v5 adds ProtocolType / ProtocolName after GroupInstanceId"
    );
}
#[test]
fn sync_group_protocol_type_name_matches_java() {
    let empty: [(String, Vec<u8>); 0] = [];
    let req = sync_req(&empty);
    let mut buf = BytesMut::new();
    encode_sync_group_request(&mut buf, 5, &req).unwrap();
    let mut cur = buf.as_ref();
    let (gid, mid, got, _, ptype, pname, ..) = decode_sync_group_request(&mut cur, 5).unwrap();
    assert_eq!((gid.as_str(), mid.as_str()), ("g", "m1"));
    assert!(got.is_empty());
    assert_eq!(ptype.as_deref(), Some("consumer"));
    assert_eq!(pname.as_deref(), Some("range"));
    assert!(cur.is_empty(), "{} bytes left over", cur.len());

    let mut buf = BytesMut::new();
    encode_sync_group_request(&mut buf, 4, &req).unwrap();
    let mut cur = buf.as_ref();
    let (_, _, _, _, ptype, pname, ..) = decode_sync_group_request(&mut cur, 4).unwrap();
    assert!(cur.is_empty(), "{} bytes left over", cur.len());
    assert_eq!(
        (ptype, pname),
        (None, None),
        "SyncGroup v4 omits ProtocolType / ProtocolName even when the body has values"
    );

    let mut buf = BytesMut::new();
    encode_sync_group_request(&mut buf, 0, &req).unwrap();
    let mut cur = buf.as_ref();
    let (_, _, _, _, ptype, pname, ..) = decode_sync_group_request(&mut cur, 0).unwrap();
    assert!(cur.is_empty(), "{} bytes left over", cur.len());
    assert_eq!(
        (ptype, pname),
        (None, None),
        "SyncGroup v0 omits ProtocolType / ProtocolName even when the body has values"
    );

    let mut other = sync_req(&empty);
    other.protocol_type = "sticky";
    other.protocol_name = "cooperative-sticky";
    let mut v5_consumer = BytesMut::new();
    encode_sync_group_request(&mut v5_consumer, 5, &req).unwrap();
    let mut v5_sticky = BytesMut::new();
    encode_sync_group_request(&mut v5_sticky, 5, &other).unwrap();
    assert_ne!(
        &v5_consumer[..],
        &v5_sticky[..],
        "v5 ProtocolType / ProtocolName are not always the JSON default null"
    );
    let mut v4_consumer = BytesMut::new();
    encode_sync_group_request(&mut v4_consumer, 4, &req).unwrap();
    let mut v4_sticky = BytesMut::new();
    encode_sync_group_request(&mut v4_sticky, 4, &other).unwrap();
    assert_eq!(
        &v4_consumer[..],
        &v4_sticky[..],
        "v4 encode omits ProtocolType / ProtocolName even when the body has values"
    );
    assert_ne!(
        &v4_consumer[..],
        &v5_consumer[..],
        "v5 adds ProtocolType / ProtocolName after GroupInstanceId"
    );

    let mut empty_proto = sync_req(&empty);
    empty_proto.protocol_type = "";
    empty_proto.protocol_name = "";
    let mut empty_buf = BytesMut::new();
    encode_sync_group_request(&mut empty_buf, 5, &empty_proto).unwrap();
    let mut cur = empty_buf.as_ref();
    let (_, _, _, _, ptype, pname, ..) = decode_sync_group_request(&mut cur, 5).unwrap();
    assert_eq!(ptype.as_deref(), Some(""));
    assert_eq!(pname.as_deref(), Some(""));
    assert!(cur.is_empty(), "{} bytes left over", cur.len());
    assert_ne!(
        &empty_buf[..],
        &v5_consumer[..],
        "empty ProtocolType / ProtocolName are still present (Java != null)"
    );
}
#[test]
fn sync_group_response_protocol_type_name_matches_java() {
    let assignment = b"asg";
    let mut buf = BytesMut::new();
    encode_sync_group_response_with_protocol(
        &mut buf,
        5,
        0,
        assignment,
        Some("consumer"),
        Some("range"),
    )
    .unwrap();
    let mut cur = buf.as_ref();
    let (err, asg, ptype, pname, ..) = decode_sync_group_response(&mut cur, 5).unwrap();
    assert_eq!(err, 0);
    assert_eq!(asg, assignment);
    assert_eq!(ptype.as_deref(), Some("consumer"));
    assert_eq!(pname.as_deref(), Some("range"));
    assert!(cur.is_empty(), "{} bytes left over", cur.len());

    let mut buf = BytesMut::new();
    encode_sync_group_response_with_protocol(
        &mut buf,
        4,
        0,
        assignment,
        Some("consumer"),
        Some("range"),
    )
    .unwrap();
    let mut cur = buf.as_ref();
    let (_, asg, ptype, pname, ..) = decode_sync_group_response(&mut cur, 4).unwrap();
    assert_eq!(asg, assignment);
    assert!(cur.is_empty(), "{} bytes left over", cur.len());
    assert_eq!(
        (ptype, pname),
        (None, None),
        "SyncGroup v4 omits response ProtocolType / ProtocolName even when the body has values"
    );

    let mut buf = BytesMut::new();
    encode_sync_group_response_with_protocol(
        &mut buf,
        0,
        0,
        assignment,
        Some("consumer"),
        Some("range"),
    )
    .unwrap();
    let mut cur = buf.as_ref();
    let (_, _, ptype, pname, ..) = decode_sync_group_response(&mut cur, 0).unwrap();
    assert!(cur.is_empty(), "{} bytes left over", cur.len());
    assert_eq!(
        (ptype, pname),
        (None, None),
        "SyncGroup v0 omits response ProtocolType / ProtocolName even when the body has values"
    );

    let mut with = BytesMut::new();
    encode_sync_group_response_with_protocol(
        &mut with,
        5,
        0,
        assignment,
        Some("consumer"),
        Some("range"),
    )
    .unwrap();
    let mut none = BytesMut::new();
    encode_sync_group_response_with_protocol(&mut none, 5, 0, assignment, None, None).unwrap();
    assert_ne!(
        &with[..],
        &none[..],
        "v5 response ProtocolType / ProtocolName are not always the JSON default null"
    );
    let mut conv = BytesMut::new();
    encode_sync_group_response(&mut conv, 5, 0, assignment).unwrap();
    assert_eq!(
        &conv[..],
        &none[..],
        "encode_sync_group_response still writes null ProtocolType / ProtocolName"
    );
    let mut v4_with = BytesMut::new();
    encode_sync_group_response_with_protocol(
        &mut v4_with,
        4,
        0,
        assignment,
        Some("consumer"),
        Some("range"),
    )
    .unwrap();
    let mut v4_none = BytesMut::new();
    encode_sync_group_response_with_protocol(&mut v4_none, 4, 0, assignment, None, None).unwrap();
    assert_eq!(
        &v4_with[..],
        &v4_none[..],
        "v4 encode omits response ProtocolType / ProtocolName even when the body has values"
    );
    assert_ne!(
        &v4_with[..],
        &with[..],
        "v5 adds response ProtocolType / ProtocolName after ErrorCode"
    );

    let mut empty_buf = BytesMut::new();
    encode_sync_group_response_with_protocol(&mut empty_buf, 5, 0, assignment, Some(""), Some(""))
        .unwrap();
    let mut cur = empty_buf.as_ref();
    let (_, _, ptype, pname, ..) = decode_sync_group_response(&mut cur, 5).unwrap();
    assert_eq!(ptype.as_deref(), Some(""));
    assert_eq!(pname.as_deref(), Some(""));
    assert!(cur.is_empty(), "{} bytes left over", cur.len());
    assert_ne!(
        &empty_buf[..],
        &none[..],
        "empty response ProtocolType / ProtocolName are still present (Java != null)"
    );
}
#[test]
fn sync_group_v4_request_matches_compact_layout() {
    // Compact "g", generation 7, compact "m1", null instance, empty
    // assignments, tagged. v4 has no ProtocolType / ProtocolName.
    const REQ: &[u8] = &[
        0x02, 0x67, 0x00, 0x00, 0x00, 0x07, 0x03, 0x6d, 0x31, 0x00, 0x01, 0x00,
    ];
    let empty: [(String, Vec<u8>); 0] = [];
    let mut buf = BytesMut::new();
    encode_sync_group_request(&mut buf, 4, &sync_req(&empty)).unwrap();
    assert_eq!(&buf[..], REQ);
    let mut v3 = BytesMut::new();
    encode_sync_group_request(&mut v3, 3, &sync_req(&empty)).unwrap();
    assert_ne!(&buf[..], &v3[..], "SyncGroup v4 must not be classic v3");
    assert!(
        encode_sync_group_request(&mut BytesMut::new(), 6, &sync_req(&empty)).is_err(),
        "SyncGroup v6+ is not spoken"
    );
}
#[test]
fn sync_group_v5_request_matches_compact_layout() {
    // v4 body plus compact "consumer" / "range" after instance.
    const REQ: &[u8] = &[
        0x02, 0x67, 0x00, 0x00, 0x00, 0x07, 0x03, 0x6d, 0x31, 0x00, 0x09, 0x63, 0x6f, 0x6e, 0x73,
        0x75, 0x6d, 0x65, 0x72, 0x06, 0x72, 0x61, 0x6e, 0x67, 0x65, 0x01, 0x00,
    ];
    let empty: [(String, Vec<u8>); 0] = [];
    let mut buf = BytesMut::new();
    encode_sync_group_request(&mut buf, 5, &sync_req(&empty)).unwrap();
    assert_eq!(&buf[..], REQ);
    let mut v4 = BytesMut::new();
    encode_sync_group_request(&mut v4, 4, &sync_req(&empty)).unwrap();
    assert_ne!(
        &buf[..],
        &v4[..],
        "SyncGroup v5 must include ProtocolType / ProtocolName"
    );
}
#[test]
fn sync_group_v4_response_matches_compact_layout() {
    // Throttle 0, error 0, compact empty assignment, tagged.
    const RESP: &[u8] = &[0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x01, 0x00];
    let mut buf = BytesMut::new();
    encode_sync_group_response(&mut buf, 4, 0, &[]).unwrap();
    assert_eq!(&buf[..], RESP);
    let mut v3 = BytesMut::new();
    encode_sync_group_response(&mut v3, 3, 0, &[]).unwrap();
    assert_ne!(
        &buf[..],
        &v3[..],
        "SyncGroup v4 response must use compact bytes"
    );
}
#[test]
fn sync_group_v5_response_matches_compact_layout() {
    // Throttle 0, error 0, null ProtocolType / ProtocolName, compact
    // empty assignment, tagged.
    const RESP: &[u8] = &[0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x01, 0x00];
    let mut buf = BytesMut::new();
    encode_sync_group_response(&mut buf, 5, 0, &[]).unwrap();
    assert_eq!(&buf[..], RESP);
    let mut v4 = BytesMut::new();
    encode_sync_group_response(&mut v4, 4, 0, &[]).unwrap();
    assert_ne!(
        &buf[..],
        &v4[..],
        "SyncGroup v5 response must include ProtocolType / ProtocolName"
    );
}
#[test]
fn sync_group_throttle_time_ms_matches_java() {
    for version in [1_i16, 2, 3, 4, 5] {
        let mut buf = BytesMut::new();
        encode_sync_group_response_with_throttle(&mut buf, version, 16, &[], 3_600_000).unwrap();
        let mut cur = buf.as_ref();
        let (err, asg, ptype, pname, throttle) =
            decode_sync_group_response(&mut cur, version).unwrap();
        assert_eq!(err, 16);
        assert!(asg.is_empty());
        assert_eq!((ptype, pname), (None, None));
        assert_eq!(throttle, 3_600_000);
        assert!(
            cur.is_empty(),
            "SyncGroup v{version} ThrottleTimeMs has unread bytes"
        );
    }

    let mut buf = BytesMut::new();
    encode_sync_group_response_with_throttle(&mut buf, 0, 16, &[], 3_600_000).unwrap();
    let mut cur = buf.as_ref();
    let (err, _, _, _, throttle) = decode_sync_group_response(&mut cur, 0).unwrap();
    assert_eq!(err, 16);
    assert!(cur.is_empty(), "{} bytes left over", cur.len());
    assert_eq!(
        throttle, 0,
        "SyncGroup v0 omits ThrottleTimeMs even when the body has a non-zero value"
    );

    let mut with = BytesMut::new();
    encode_sync_group_response_with_throttle(&mut with, 1, 16, &[], 3_600_000).unwrap();
    let mut zero = BytesMut::new();
    encode_sync_group_response_with_throttle(&mut zero, 1, 16, &[], 0).unwrap();
    assert_ne!(
        &with[..],
        &zero[..],
        "v1 ThrottleTimeMs is not always the JSON default 0"
    );
    let mut conv = BytesMut::new();
    encode_sync_group_response(&mut conv, 1, 16, &[]).unwrap();
    assert_eq!(
        &conv[..],
        &zero[..],
        "encode_sync_group_response still writes ThrottleTimeMs 0"
    );
    let mut v0_with = BytesMut::new();
    encode_sync_group_response_with_throttle(&mut v0_with, 0, 16, &[], 3_600_000).unwrap();
    let mut v0_zero = BytesMut::new();
    encode_sync_group_response_with_throttle(&mut v0_zero, 0, 16, &[], 0).unwrap();
    assert_eq!(
        &v0_with[..],
        &v0_zero[..],
        "v0 encode omits ThrottleTimeMs even when the body has a non-zero value"
    );
    assert_ne!(
        &v0_with[..],
        &with[..],
        "v1 adds ThrottleTimeMs before ErrorCode"
    );

    for version in [0_i16, 1, 4, 5] {
        let mut expected = BytesMut::new();
        encode_sync_group_response_with_throttle(&mut expected, version, 16, &[], 3_600_000)
            .unwrap();
        let mut got = BytesMut::new();
        SyncGroupRequest::error_response(&mut got, version, 16, 3_600_000).unwrap();
        assert_eq!(
            &got[..],
            &expected[..],
            "SyncGroup v{version} getErrorResponse must match with_throttle encode"
        );
        let mut cur = got.as_ref();
        let (err, asg, _, _, throttle) = decode_sync_group_response(&mut cur, version).unwrap();
        assert_eq!(err, 16);
        assert!(asg.is_empty(), "v{version} assignment must be empty");
        if version >= 1 {
            assert_eq!(throttle, 3_600_000);
        } else {
            assert_eq!(throttle, 0);
        }
        assert!(
            cur.is_empty(),
            "SyncGroup v{version} getErrorResponse has unread bytes"
        );
    }
}
#[test]
fn sync_group_error_response_matches_java() {
    // Java SyncGroupRequest.getErrorResponse: empty assignment, throttle
    // from the argument (0 here is the JSON default) on v1+. ProtocolType /
    // ProtocolName stay JSON default (null) on v5+.
    const V5: &[u8] = &[0x00, 0x00, 0x00, 0x00, 0x00, 0x10, 0x00, 0x00, 0x01, 0x00];
    for version in [0_i16, 1, 4, 5] {
        let mut expected = BytesMut::new();
        encode_sync_group_response(&mut expected, version, 16, &[]).unwrap();
        let mut got = BytesMut::new();
        SyncGroupRequest::error_response(&mut got, version, 16, 0).unwrap();
        assert_eq!(
            &got[..],
            &expected[..],
            "SyncGroup v{version} getErrorResponse must match empty-assignment encode"
        );
        if version == 5 {
            assert_eq!(&got[..], V5);
        }
        let mut cur = &got[..];
        let (err, assignment, ..) = decode_sync_group_response(&mut cur, version).unwrap();
        assert_eq!(err, 16);
        assert!(assignment.is_empty(), "v{version} assignment must be empty");
        assert!(cur.is_empty(), "{} bytes left over", cur.len());
    }
    let mut v4 = BytesMut::new();
    SyncGroupRequest::error_response(&mut v4, 4, 16, 0).unwrap();
    let mut v5 = BytesMut::new();
    SyncGroupRequest::error_response(&mut v5, 5, 16, 0).unwrap();
    assert_ne!(
        &v4[..],
        &v5[..],
        "v5 getErrorResponse ProtocolType / ProtocolName are null"
    );
    let mut v0 = BytesMut::new();
    SyncGroupRequest::error_response(&mut v0, 0, 16, 0).unwrap();
    let mut v1 = BytesMut::new();
    SyncGroupRequest::error_response(&mut v1, 1, 16, 0).unwrap();
    assert_ne!(&v0[..], &v1[..], "v1+ getErrorResponse includes throttle");
}
#[test]
fn sync_group_response_error_counts_matches_java() {
    // Java SyncGroupResponse.errorCounts:
    // Collections.singletonMap(Errors.forCode(data.errorCode()), 1), including
    // NONE.
    assert_eq!(
        SyncGroupResponse::error_counts(0),
        HashMap::from([(0, 1)]),
        "NONE is a singleton 1, not an empty map"
    );
    assert_eq!(
        SyncGroupResponse::error_counts(crate::error::REBALANCE_IN_PROGRESS),
        HashMap::from([(crate::error::REBALANCE_IN_PROGRESS, 1)])
    );
    for version in 0..=5_i16 {
        let mut resp = BytesMut::new();
        encode_sync_group_response(&mut resp, version, crate::error::NOT_COORDINATOR, &[]).unwrap();
        let mut cur = &resp[..];
        let (err, ..) = decode_sync_group_response(&mut cur, version).unwrap();
        assert_eq!(
            SyncGroupResponse::error_counts(err),
            HashMap::from([(crate::error::NOT_COORDINATOR, 1)]),
            "SyncGroup v{version} errorCounts must count the decoded code"
        );
        assert!(cur.is_empty(), "{} bytes left over", cur.len());
    }
}
