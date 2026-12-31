use super::*;

#[test]
fn offset_delete_response_error_counts_matches_java() {
    assert_eq!(
        OffsetDeleteResponse::error_counts(0, &[]),
        HashMap::from([(0, 1)])
    );
    assert!(OffsetDeleteResponse::should_client_throttle(0));
    let counts = OffsetDeleteResponse::error_counts(
        0,
        &[
            OffsetDeleteResult::new("ok", 0, 0),
            OffsetDeleteResult::new("ok", 1, crate::error::GROUP_SUBSCRIBED_TO_TOPIC),
            OffsetDeleteResult::new("missing", 0, crate::error::UNKNOWN_TOPIC_OR_PARTITION),
            OffsetDeleteResult::new("ok2", 0, 0),
        ],
    );
    assert_eq!(
        counts,
        HashMap::from([
            (0, 3),
            (crate::error::GROUP_SUBSCRIBED_TO_TOPIC, 1),
            (crate::error::UNKNOWN_TOPIC_OR_PARTITION, 1),
        ])
    );
    let top = OffsetDeleteResponse::error_counts(crate::error::NOT_COORDINATOR, &[]);
    assert_eq!(top, HashMap::from([(crate::error::NOT_COORDINATOR, 1)]));
}
#[test]
fn offset_delete_response_groups_repeated_topics_from_the_caller() {
    let results = [
        OffsetDeleteResult::new("orders-topic-name-is-long", 2, 0),
        OffsetDeleteResult::new("payments", 1, 16),
        OffsetDeleteResult::new("orders-topic-name-is-long", 0, 42),
    ];
    let mut got = BytesMut::new();
    encode_offset_delete_response_with_throttle(&mut got, 7, &results, 12).unwrap();
    let (error_code, decoded, throttle) = decode_offset_delete_response(&mut got.as_ref()).unwrap();
    assert_eq!(error_code, 7);
    assert_eq!(throttle, 12);
    assert_eq!(
        decoded,
        vec![
            OffsetDeleteResult::new("orders-topic-name-is-long", 2, 0),
            OffsetDeleteResult::new("orders-topic-name-is-long", 0, 42),
            OffsetDeleteResult::new("payments", 1, 16),
        ]
    );
}
#[test]
fn offset_delete_response_throttle_time_ms_matches_java() {
    // Kafka 4.0.0 OffsetDeleteResponse.json ThrottleTimeMs is versions 0+ (INT32
    // on spoken v0; second field; ignorable). ErrorCode is first (bytes 0–1);
    // throttle occupies bytes 2–5. Empty-Topics only one version.
    let results: Vec<OffsetDeleteResult> = vec![];
    let mut buf = BytesMut::new();
    encode_offset_delete_response_with_throttle(&mut buf, 0, &results, 3_600_000).unwrap();
    let mut cur = buf.as_ref();
    let (err, decoded, throttle) = decode_offset_delete_response(&mut cur).unwrap();
    assert_eq!(err, 0);
    assert_eq!(decoded, results);
    assert_eq!(throttle, 3_600_000);
    assert!(cur.is_empty(), "{} bytes left over", cur.len());

    let mut with = BytesMut::new();
    encode_offset_delete_response_with_throttle(&mut with, 0, &results, 3_600_000).unwrap();
    let mut zero = BytesMut::new();
    encode_offset_delete_response_with_throttle(&mut zero, 0, &results, 0).unwrap();
    assert_ne!(
        &with[..],
        &zero[..],
        "v0 ThrottleTimeMs is not always the JSON default 0"
    );
    let mut conv = BytesMut::new();
    encode_offset_delete_response(&mut conv, 0, &results).unwrap();
    assert_eq!(
        &conv[..],
        &zero[..],
        "encode_offset_delete_response still writes ThrottleTimeMs 0"
    );
    assert_eq!(
        &with[0..2],
        &[0, 0],
        "v0 top-level ErrorCode is at bytes 0-1"
    );
    assert_eq!(
        &with[2..6],
        &3_600_000_i32.to_be_bytes(),
        "v0 ThrottleTimeMs occupies bytes 2-5"
    );
}
#[test]
fn offset_delete_v0_roundtrip_reads_every_byte() {
    let topics = vec![OffsetDeleteTopic::new("t", vec![0, 1])];
    let mut buf = BytesMut::new();
    encode_offset_delete_request(&mut buf, "g", &topics).unwrap();
    let mut cur = &buf[..];
    let (gid, got) = decode_offset_delete_request(&mut cur).unwrap();
    assert_eq!(gid, "g");
    assert_eq!(got, topics);
    assert!(cur.is_empty(), "{} bytes left over", cur.len());

    let results = vec![
        OffsetDeleteResult::new("orders-topic-name-is-long", 0, 0),
        OffsetDeleteResult::new("orders-topic-name-is-long", 1, 0),
    ];
    buf.clear();
    encode_offset_delete_response(&mut buf, 0, &results).unwrap();
    let mut cur = &buf[..];
    let (err, decoded, ..) = decode_offset_delete_response(&mut cur).unwrap();
    assert_eq!(err, 0);
    assert_eq!(decoded, results);
    assert!(cur.is_empty(), "{} bytes left over", cur.len());

    let topic = OffsetDeleteTopic::new("t", vec![0, 3]);
    assert_eq!(topic.topic(), "t");
    assert_eq!(topic.partitions(), &[0, 3]);
    let part_err = topic.error_result(crate::error::UNKNOWN_TOPIC_OR_PARTITION);
    assert_eq!(
        part_err,
        vec![
            OffsetDeleteResult::new("t", 0, crate::error::UNKNOWN_TOPIC_OR_PARTITION),
            OffsetDeleteResult::new("t", 3, crate::error::UNKNOWN_TOPIC_OR_PARTITION),
        ]
    );
    let first = part_err.first().expect("error partition");
    assert_eq!(first.topic(), "t");
    assert_eq!(first.partition(), 0);
    assert_eq!(first.error_code, crate::error::UNKNOWN_TOPIC_OR_PARTITION);
    buf.clear();
    encode_offset_delete_response(&mut buf, 0, &part_err).unwrap();
    let mut cur = buf.as_ref();
    let (top, decoded, ..) = decode_offset_delete_response(&mut cur).unwrap();
    assert_eq!(top, 0);
    assert_eq!(decoded, part_err);
    assert!(
        !cur.has_remaining(),
        "OffsetDelete addPartitions {} bytes left over",
        cur.remaining()
    );
}
#[test]
fn offset_delete_error_response_matches_java() {
    // Java OffsetDeleteRequest.getErrorResponse: top-level ErrorCode
    // only. Topics stay empty (Builder.addPartitions is a different
    // path). Throttle JSON default 0. ErrorCode is before throttle.
    let mut expected = BytesMut::new();
    encode_offset_delete_response(&mut expected, 16, &[]).unwrap();
    let mut got = BytesMut::new();
    OffsetDeleteRequest::error_response(&mut got, 16, 0).unwrap();
    assert_eq!(
        &got[..],
        &expected[..],
        "OffsetDelete getErrorResponse must match empty-Topics encode"
    );
    let mut cur = &got[..];
    let (err, results, ..) = decode_offset_delete_response(&mut cur).unwrap();
    assert_eq!(err, 16);
    assert!(results.is_empty(), "getErrorResponse Topics must be empty");
    assert!(cur.is_empty(), "{} bytes left over", cur.len());
    let copied = OffsetDeleteTopic::new("t", vec![0, 1]).error_result(16);
    let mut with_topics = BytesMut::new();
    encode_offset_delete_response(&mut with_topics, 16, &copied).unwrap();
    assert_ne!(
        &got[..],
        &with_topics[..],
        "getErrorResponse must not copy request partitions"
    );
}
#[test]
fn offset_delete_request_error_response_matches_java() {
    // Java 4.0 OffsetDeleteRequest.getErrorResponse writes only the top-level
    // ErrorCode (Topics stay empty) and ThrottleTimeMs from the argument.
    // ErrorCode is before throttle. Convenience encode still writes ThrottleTimeMs
    // 0.
    let code = crate::error::NOT_COORDINATOR;
    let mut buf = BytesMut::new();
    OffsetDeleteRequest::error_response(&mut buf, code, 3_600_000).unwrap();
    let mut cur = buf.as_ref();
    let (err, results, throttle) = decode_offset_delete_response(&mut cur).unwrap();
    assert_eq!(err, code);
    assert!(results.is_empty(), "getErrorResponse Topics must be empty");
    assert_eq!(throttle, 3_600_000);
    assert!(cur.is_empty(), "{} bytes left over", cur.len());

    let mut expected = BytesMut::new();
    encode_offset_delete_response_with_throttle(&mut expected, code, &[], 3_600_000).unwrap();
    assert_eq!(&buf[..], &expected[..]);

    let mut conv = BytesMut::new();
    encode_offset_delete_response(&mut conv, code, &[]).unwrap();
    assert_ne!(
        &buf[..],
        &conv[..],
        "OffsetDelete Request.getErrorResponse must write the throttleTimeMs argument"
    );
    let copied = OffsetDeleteTopic::new("t", vec![0, 1]).error_result(code);
    let mut with_topics = BytesMut::new();
    encode_offset_delete_response_with_throttle(&mut with_topics, code, &copied, 3_600_000)
        .unwrap();
    assert_ne!(
        &buf[..],
        &with_topics[..],
        "getErrorResponse must not copy request partitions"
    );
    let mut zero = BytesMut::new();
    OffsetDeleteRequest::error_response(&mut zero, code, 0).unwrap();
    assert_eq!(
        &zero[..],
        &conv[..],
        "OffsetDelete Request.getErrorResponse throttle 0 matches convenience encode"
    );
}
#[test]
fn offset_delete_results_group_by_the_first_topic() {
    let results = [
        OffsetDeleteResult::new("orders", 1, 0),
        OffsetDeleteResult::new("payments", 0, 3),
        OffsetDeleteResult::new("orders", 0, 0),
    ];
    let groups = offset_delete_group_results(&results);
    assert_eq!(
        groups
            .first()
            .map(|(topic, parts)| (topic.as_str(), parts.as_slice())),
        Some(("orders", &[(1, 0), (0, 0)][..]))
    );
    assert_eq!(
        groups
            .get(1)
            .map(|(topic, parts)| (topic.as_str(), parts.as_slice())),
        Some(("payments", &[(0, 3)][..]))
    );
    let orders = "orders-topic-name-is-long".to_string();
    let orders_ptr = orders.as_ptr();
    let flat = offset_delete_flatten_results(vec![(orders, vec![(1, 0), (0, 3)])]);
    assert_eq!(
        flat.first().map(|result| result.topic.as_str()),
        Some("orders-topic-name-is-long")
    );
    assert_eq!(
        flat.get(1).map(|result| result.topic.as_ptr()),
        Some(orders_ptr)
    );
    assert_eq!(
        flat.iter()
            .map(|result| result.partition)
            .collect::<Vec<_>>(),
        vec![1, 0]
    );
}
#[test]
fn offset_delete_response_merge_matches_java() {
    // Java OffsetDeleteResponse.Builder.merge: replace when the new
    // top-level ErrorCode is not NONE, or when current Topics are
    // empty. Otherwise append topics / partitions (no overlap check).
    let t1_p0 = OffsetDeleteResult::new("t1", 0, 0);
    let t1_p1 = OffsetDeleteResult::new("t1", 1, crate::error::GROUP_SUBSCRIBED_TO_TOPIC);
    let t2_p0 = OffsetDeleteResult::new("t2", 0, crate::error::UNKNOWN_TOPIC_OR_PARTITION);
    let current = vec![t1_p0.clone()];
    let new_same_topic = vec![t1_p1.clone()];
    let (err, merged) = OffsetDeleteResponse::merge(0, &current, 0, &new_same_topic);
    assert_eq!(err, 0, "merge keeps current ErrorCode when new is NONE");
    assert_eq!(merged, vec![t1_p0.clone(), t1_p1.clone()]);
    let mut got = BytesMut::new();
    encode_offset_delete_response(&mut got, err, &merged).unwrap();
    let mut cur = &got[..];
    let (decoded_err, decoded, ..) = decode_offset_delete_response(&mut cur).unwrap();
    assert_eq!(decoded_err, 0);
    assert_eq!(decoded, merged);
    assert!(cur.is_empty(), "{} bytes left over", cur.len());

    let (err, merged) = OffsetDeleteResponse::merge(0, &current, 0, std::slice::from_ref(&t2_p0));
    assert_eq!(err, 0);
    assert_eq!(merged, vec![t1_p0.clone(), t2_p0.clone()]);
    got.clear();
    encode_offset_delete_response(&mut got, err, &merged).unwrap();
    let mut cur = &got[..];
    let (decoded_err, decoded, ..) = decode_offset_delete_response(&mut cur).unwrap();
    assert_eq!(decoded_err, 0);
    assert_eq!(decoded, merged);
    assert!(cur.is_empty(), "{} bytes left over", cur.len());

    let (err, replaced) =
        OffsetDeleteResponse::merge(0, &current, crate::error::NOT_COORDINATOR, &[]);
    assert_eq!(err, crate::error::NOT_COORDINATOR);
    assert!(
        replaced.is_empty(),
        "non-NONE new ErrorCode replaces current Topics"
    );
    got.clear();
    encode_offset_delete_response(&mut got, err, &replaced).unwrap();
    let mut expected = BytesMut::new();
    OffsetDeleteRequest::error_response(&mut expected, crate::error::NOT_COORDINATOR, 0).unwrap();
    assert_eq!(
        &got[..],
        &expected[..],
        "non-NONE merge must match empty-Topics getErrorResponse"
    );
    let mut cur = &got[..];
    let (decoded_err, decoded, ..) = decode_offset_delete_response(&mut cur).unwrap();
    assert_eq!(decoded_err, crate::error::NOT_COORDINATOR);
    assert!(decoded.is_empty());
    assert!(cur.is_empty(), "{} bytes left over", cur.len());

    let (err, from_empty) =
        OffsetDeleteResponse::merge(crate::error::NOT_COORDINATOR, &[], 0, &current);
    assert_eq!(err, 0, "empty current Topics takes new ErrorCode");
    assert_eq!(from_empty, current);
    got.clear();
    encode_offset_delete_response(&mut got, err, &from_empty).unwrap();
    let mut cur = &got[..];
    let (decoded_err, decoded, ..) = decode_offset_delete_response(&mut cur).unwrap();
    assert_eq!(decoded_err, 0);
    assert_eq!(decoded, current);
    assert!(cur.is_empty(), "{} bytes left over", cur.len());

    let (err, empty_both) = OffsetDeleteResponse::merge(0, &[], 0, &[]);
    assert_eq!(err, 0);
    assert!(empty_both.is_empty());
    let interleaved_new = vec![t2_p0.clone(), t1_p1.clone()];
    let (err, grouped) = OffsetDeleteResponse::merge(0, &current, 0, &interleaved_new);
    assert_eq!(err, 0);
    assert_eq!(
        grouped,
        vec![t1_p0, t1_p1, t2_p0],
        "new partitions of an existing topic append onto that topic"
    );
    got.clear();
    encode_offset_delete_response(&mut got, err, &grouped).unwrap();
    let mut cur = &got[..];
    let (decoded_err, decoded, ..) = decode_offset_delete_response(&mut cur).unwrap();
    assert_eq!(decoded_err, 0);
    assert_eq!(decoded, grouped);
    assert!(cur.is_empty(), "{} bytes left over", cur.len());
}
