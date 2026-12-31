use super::*;
use std::collections::HashMap;

#[test]
fn get_telemetry_subscriptions_response_throttle_time_ms_matches_java() {
    // Kafka 4.0.0 GetTelemetrySubscriptionsResponse.json
    // ThrottleTimeMs is versions 0+ (INT32 on the spoken v0).
    // Official Java GetTelemetrySubscriptionsRequest.getErrorResponse
    // / GetTelemetrySubscriptionsResponse.throttleTimeMs set / read
    // it. Encode writes GetTelemetrySubscriptionsResponse.throttle_time_ms
    // (JSON default 0; GetTelemetrySubscriptionsResponse::new fills
    // 0). This crate speaks v0 only. This is not ListConfigResources
    // ThrottleTimeMs.
    let zero = GetTelemetrySubscriptionsResponse::new(
        crate::error::UNSUPPORTED_VERSION,
        [0x11; 16],
        1,
        vec![1],
        1000,
        100,
        true,
        vec!["m".into()],
    );
    let mut with = zero.clone();
    with.throttle_time_ms = 3_600_000;
    let mut buf = BytesMut::new();
    encode_get_telemetry_subscriptions_response(&mut buf, &with).unwrap();
    let mut cur = buf.as_ref();
    let got = decode_get_telemetry_subscriptions_response(&mut cur).unwrap();
    assert_eq!(got, with);
    assert_eq!(got.throttle_time_ms, 3_600_000);
    assert_eq!(got.throttle_time_ms(), 3_600_000);
    assert!(
        cur.is_empty(),
        "GetTelemetrySubscriptions v0 ThrottleTimeMs leftover-empty"
    );

    let mut with_buf = BytesMut::new();
    encode_get_telemetry_subscriptions_response(&mut with_buf, &with).unwrap();
    let mut zero_buf = BytesMut::new();
    encode_get_telemetry_subscriptions_response(&mut zero_buf, &zero).unwrap();
    assert_ne!(
        &with_buf[..],
        &zero_buf[..],
        "v0 ThrottleTimeMs is not always the JSON default 0"
    );
    assert_eq!(
        zero.throttle_time_ms, 0,
        "GetTelemetrySubscriptionsResponse::new still fills ThrottleTimeMs 0"
    );
}

#[test]
fn get_telemetry_subscriptions_response_error_counts_matches_java() {
    // Java GetTelemetrySubscriptionsResponse.errorCounts:
    // updateErrorCounts(map, Errors.forCode(data.errorCode())),
    // including NONE (same singleton as AbstractResponse.errorCounts).
    // Official Java GetTelemetrySubscriptionsResponse.errorCounts.
    // Java error() is Errors.forCode only (identity on i16; not
    // mapped). ClientInstanceId / compression types / requested
    // metrics are not counted. This is not PushTelemetry
    // errorCounts / ListConfigResources errorCounts.
    let none = GetTelemetrySubscriptionsResponse::new(
        0,
        [0x11; 16],
        1,
        vec![1],
        1000,
        100,
        true,
        vec!["m".into()],
    );
    assert_eq!(
        none.error_counts(),
        HashMap::from([(0, 1)]),
        "NONE is a singleton 1, not an empty map"
    );
    let full = GetTelemetrySubscriptionsResponse::new(
        crate::error::UNKNOWN_SUBSCRIPTION_ID,
        [0x11; 16],
        1,
        vec![1],
        1000,
        100,
        true,
        vec!["m".into()],
    );
    assert_eq!(
        full.error_counts(),
        HashMap::from([(crate::error::UNKNOWN_SUBSCRIPTION_ID, 1)])
    );
    let mut resp = BytesMut::new();
    encode_get_telemetry_subscriptions_response(&mut resp, &full).unwrap();
    let mut cur = &resp[..];
    let decoded = decode_get_telemetry_subscriptions_response(&mut cur).unwrap();
    assert_eq!(
        decoded.error_counts(),
        HashMap::from([(crate::error::UNKNOWN_SUBSCRIPTION_ID, 1)]),
        "GetTelemetrySubscriptions v0 errorCounts must count the decoded code"
    );
    assert!(
        cur.is_empty(),
        "GetTelemetrySubscriptions v0 errorCounts leftover-empty; leftover {} bytes",
        cur.len()
    );
}

#[test]
fn get_telemetry_subscriptions_response_has_error_matches_java() {
    // Java 4.0 GetTelemetrySubscriptionsResponse.hasError is
    // error() != Errors.NONE. Official Java
    // GetTelemetrySubscriptionsResponse.hasError. Java error() is
    // Errors.forCode only (identity on i16; not mapped). This crate
    // speaks 0. This is not errorCounts / getErrorResponse /
    // PushTelemetry hasError / CreateDelegationToken hasError.
    let none = GetTelemetrySubscriptionsResponse::new(
        0,
        [0x22; 16],
        1,
        vec![1],
        1000,
        100,
        true,
        vec!["m".into()],
    );
    assert!(!none.has_error(), "NONE is not hasError");
    let full = GetTelemetrySubscriptionsResponse::new(
        crate::error::INVALID_RECORD,
        [0x22; 16],
        1,
        vec![1],
        1000,
        100,
        true,
        vec!["m".into()],
    );
    assert!(full.has_error());
    let mut resp = BytesMut::new();
    encode_get_telemetry_subscriptions_response(&mut resp, &full).unwrap();
    let mut cur = &resp[..];
    let decoded = decode_get_telemetry_subscriptions_response(&mut cur).unwrap();
    assert!(
        decoded.has_error(),
        "GetTelemetrySubscriptions v0 hasError must follow the decoded ErrorCode"
    );
    assert!(
        cur.is_empty(),
        "GetTelemetrySubscriptions v0 hasError leftover-empty; leftover {} bytes",
        cur.len()
    );
    let mut none_buf = BytesMut::new();
    encode_get_telemetry_subscriptions_response(&mut none_buf, &none).unwrap();
    let mut err_buf = BytesMut::new();
    encode_get_telemetry_subscriptions_response(&mut err_buf, &full).unwrap();
    assert_ne!(
        &none_buf[..],
        &err_buf[..],
        "v0 ErrorCode is not always NONE"
    );
    assert_eq!(
        &err_buf[4..6],
        crate::error::INVALID_RECORD.to_be_bytes(),
        "GetTelemetrySubscriptions v0 ErrorCode is at bytes 4-5"
    );
}

#[test]
fn get_telemetry_subscriptions_request_error_response_matches_java() {
    // Java 4.0 GetTelemetrySubscriptionsRequest.getErrorResponse:
    // Errors.forException then setErrorCode / setThrottleTimeMs.
    // ClientInstanceId / SubscriptionId / compression types / push
    // interval / max bytes / delta temporality / requested metrics
    // stay JSON defaults. Request ClientInstanceId is not copied.
    // Official Java GetTelemetrySubscriptionsRequest.getErrorResponse.
    // Official Java sets throttleTimeMs from the argument;
    // GetTelemetrySubscriptionsResponse::new fills 0. This crate
    // speaks 0. This is not errorCounts / ListConfigResources
    // getErrorResponse / PushTelemetry getErrorResponse.
    let err =
        GetTelemetrySubscriptionsRequest::error_response(crate::error::THROTTLING_QUOTA_EXCEEDED);
    assert_eq!(err.error_code, crate::error::THROTTLING_QUOTA_EXCEEDED);
    assert_eq!(err.client_instance_id, [0u8; 16]);
    assert_eq!(err.subscription_id, 0);
    assert!(err.accepted_compression_types.is_empty());
    assert_eq!(err.push_interval_ms, 0);
    assert_eq!(err.telemetry_max_bytes, 0);
    assert!(!err.delta_temporality);
    assert!(err.requested_metrics.is_empty());
    assert_eq!(
        err.throttle_time_ms, 0,
        "GetTelemetrySubscriptionsResponse::new still fills ThrottleTimeMs 0"
    );
    let mut resp = BytesMut::new();
    encode_get_telemetry_subscriptions_response(&mut resp, &err).unwrap();
    let mut cur = &resp[..];
    let decoded = decode_get_telemetry_subscriptions_response(&mut cur).unwrap();
    assert_eq!(decoded, err);
    assert!(
        cur.is_empty(),
        "GetTelemetrySubscriptions v0 getErrorResponse leftover-empty; leftover {} bytes",
        cur.len()
    );
    let mut with = err.clone();
    with.throttle_time_ms = 3_600_000;
    let mut with_buf = BytesMut::new();
    encode_get_telemetry_subscriptions_response(&mut with_buf, &with).unwrap();
    let mut zero_buf = BytesMut::new();
    encode_get_telemetry_subscriptions_response(&mut zero_buf, &err).unwrap();
    assert_ne!(
        &with_buf[..],
        &zero_buf[..],
        "v0 ThrottleTimeMs is not always the JSON default 0"
    );
    let mut conv = BytesMut::new();
    encode_get_telemetry_subscriptions_response(&mut conv, &err).unwrap();
    assert_eq!(
        &conv[..],
        &zero_buf[..],
        "error_response still fills ThrottleTimeMs 0"
    );
}

#[test]
fn get_telemetry_subscriptions_response_round_trips() {
    let id = [7u8; 16];
    let response = GetTelemetrySubscriptionsResponse {
        throttle_time_ms: 12,
        error_code: 0,
        client_instance_id: id,
        subscription_id: 3,
        accepted_compression_types: vec![0, 2, 3],
        push_interval_ms: 30_000,
        telemetry_max_bytes: 1_024,
        delta_temporality: true,
        requested_metrics: vec!["org.apache.kafka.producer".into(), "jvm".into()],
    };
    let mut buf = BytesMut::new();
    encode_get_telemetry_subscriptions_response(&mut buf, &response).unwrap();
    let mut cur = &buf[..];
    let decoded = decode_get_telemetry_subscriptions_response(&mut cur).unwrap();
    assert!(cur.is_empty());
    assert_eq!(decoded, response);
}

#[test]
fn get_telemetry_subscriptions_v0_matches_kafka_protocol_0_18() {
    // Independent encode from kafka-protocol 0.18.0 (client encodes
    // the request; broker encodes the response). Apache JSON api 71
    // validVersions 0, flexibleVersions 0+, listeners broker only.
    // This crate targets v0 (VERSIONS.max). Not copied from
    // ListConfigResources / DeleteShareGroupOffsets /
    // AlterShareGroupOffsets / ListGroups (top-level ErrorCode at
    // bytes 4-5, different fields after), DescribeTopicPartitions /
    // ShareGroupDescribe / DescribeGroups (first-topic / first-
    // group ErrorCode at bytes 5-6), DeleteGroups (after GroupId
    // at bytes 7-8), DescribeShareGroupOffsets (first-group after
    // GroupId and Topics at bytes 8-9), DescribeProducers (first-
    // partition ErrorCode at bytes 12-13), or DescribeTopicPartitions
    // first-partition (bytes 27-28).
    const REQ: &[u8] = &[
        0x11, 0x11, 0x11, 0x11, 0x11, 0x11, 0x11, 0x11, 0x11, 0x11, 0x11, 0x11, 0x11, 0x11, 0x11,
        0x11, 0x00,
    ];
    const RESP_35: &[u8] = &[
        0x00, 0x00, 0x00, 0x00, 0x00, 0x23, 0x11, 0x11, 0x11, 0x11, 0x11, 0x11, 0x11, 0x11, 0x11,
        0x11, 0x11, 0x11, 0x11, 0x11, 0x11, 0x11, 0x00, 0x00, 0x00, 0x01, 0x02, 0x01, 0x00, 0x00,
        0x03, 0xe8, 0x00, 0x00, 0x00, 0x64, 0x01, 0x02, 0x02, 0x6d, 0x00,
    ];
    let mut buf = BytesMut::new();
    encode_get_telemetry_subscriptions_request(&mut buf, &[0x11; 16]).unwrap();
    assert_eq!(&buf[..], REQ);
    let resp = GetTelemetrySubscriptionsResponse::new(
        crate::error::UNSUPPORTED_VERSION,
        [0x11; 16],
        1,
        vec![1],
        1000,
        100,
        true,
        vec!["m".into()],
    );
    buf.clear();
    encode_get_telemetry_subscriptions_response(&mut buf, &resp).unwrap();
    assert_eq!(&buf[..], RESP_35);
}

#[test]
fn get_telemetry_subscriptions_v0_roundtrip_is_leftover_empty() {
    let id = [0x11u8; 16];
    let mut buf = BytesMut::new();
    encode_get_telemetry_subscriptions_request(&mut buf, &id).unwrap();
    let mut cur = &buf[..];
    assert_eq!(
        decode_get_telemetry_subscriptions_request(&mut cur).unwrap(),
        id
    );
    assert!(
        !cur.has_remaining(),
        "GetTelemetrySubscriptions v0 request must be leftover-empty"
    );

    let resp = GetTelemetrySubscriptionsResponse::new(
        0,
        id,
        1,
        vec![1],
        1000,
        100,
        true,
        vec!["m".into()],
    );
    buf.clear();
    encode_get_telemetry_subscriptions_response(&mut buf, &resp).unwrap();
    let mut cur = &buf[..];
    assert_eq!(
        decode_get_telemetry_subscriptions_response(&mut cur).unwrap(),
        resp
    );
    assert!(
        !cur.has_remaining(),
        "GetTelemetrySubscriptions v0 response must be leftover-empty"
    );
}

#[test]
fn get_telemetry_subscriptions_top_level_error_code_is_at_bytes_4_5() {
    // Official v0 body: throttle INT32, then top-level ErrorCode
    // INT16, then ClientInstanceId UUID, SubscriptionId INT32,
    // compact AcceptedCompressionTypes, PushIntervalMs,
    // TelemetryMaxBytes, DeltaTemporality, compact RequestedMetrics.
    // There is no first-subscription ErrorCode and no first-metric
    // ErrorCode. Measured independently from Apache
    // GetTelemetrySubscriptionsResponse.json and a kafka-protocol
    // 0.18.0 broker encode (`features = ["broker"]`) on leftover-
    // empty fixture ClientInstanceId [0x11; 16], SubscriptionId 1,
    // accepted compression [1], PushIntervalMs 1000,
    // TelemetryMaxBytes 100, DeltaTemporality true, RequestedMetrics
    // ["m"]. Do not assume bytes 4-5 from ListConfigResources /
    // DeleteShareGroupOffsets / AlterShareGroupOffsets / ListGroups,
    // bytes 5-6 from DescribeTopicPartitions / ShareGroupDescribe /
    // DescribeGroups / ConsumerGroupDescribe, bytes 7-8 from
    // DeleteGroups after GroupId, bytes 8-9 from
    // DescribeShareGroupOffsets first-group, bytes 12-13 from
    // DescribeProducers, or bytes 27-28 from DescribeTopicPartitions
    // first-partition. Official JSON lists no errorCodes; official
    // handler writes UNSUPPORTED_VERSION (35) via getErrorResponse
    // on the older ZooKeeper path.
    let resp = GetTelemetrySubscriptionsResponse::new(
        crate::error::UNSUPPORTED_VERSION,
        [0x11; 16],
        1,
        vec![1],
        1000,
        100,
        true,
        vec!["m".into()],
    );
    let mut buf = BytesMut::new();
    encode_get_telemetry_subscriptions_response(&mut buf, &resp).unwrap();
    let b4 = buf.get(4).copied().unwrap();
    let b5 = buf.get(5).copied().unwrap();
    assert_eq!(
        i16::from_be_bytes([b4, b5]),
        crate::error::UNSUPPORTED_VERSION,
        "v0 top-level ErrorCode must be the INT16 at bytes 4-5"
    );
    let b5b = buf.get(5).copied().unwrap();
    let b6 = buf.get(6).copied().unwrap();
    assert_ne!(
        i16::from_be_bytes([b5b, b6]),
        crate::error::UNSUPPORTED_VERSION,
        "v0 ErrorCode is not a first-subscription field at bytes 5-6"
    );
    let b7 = buf.get(7).copied().unwrap();
    let b8 = buf.get(8).copied().unwrap();
    assert_ne!(
        i16::from_be_bytes([b7, b8]),
        crate::error::UNSUPPORTED_VERSION,
        "v0 ErrorCode is not at DeleteGroups after-GroupId bytes 7-8"
    );
    let b8b = buf.get(8).copied().unwrap();
    let b9 = buf.get(9).copied().unwrap();
    assert_ne!(
        i16::from_be_bytes([b8b, b9]),
        crate::error::UNSUPPORTED_VERSION,
        "v0 ErrorCode is not at DescribeShareGroupOffsets first-group bytes 8-9"
    );
    let b12 = buf.get(12).copied().unwrap();
    let b13 = buf.get(13).copied().unwrap();
    assert_ne!(
        i16::from_be_bytes([b12, b13]),
        crate::error::UNSUPPORTED_VERSION,
        "v0 ErrorCode is not at DescribeProducers first-partition bytes 12-13"
    );
    let b27 = buf.get(27).copied().unwrap();
    let b28 = buf.get(28).copied().unwrap();
    assert_ne!(
        i16::from_be_bytes([b27, b28]),
        crate::error::UNSUPPORTED_VERSION,
        "v0 ErrorCode is not at DescribeTopicPartitions first-partition bytes 27-28"
    );
    let mut cur = &buf[..];
    assert_eq!(
        decode_get_telemetry_subscriptions_response(&mut cur).unwrap(),
        resp
    );
    assert!(
        !cur.has_remaining(),
        "GetTelemetrySubscriptions v0 ErrorCode body must be leftover-empty"
    );
}

#[test]
fn push_telemetry_response_throttle_time_ms_matches_java() {
    // Kafka 4.0.0 PushTelemetryResponse.json ThrottleTimeMs is
    // versions 0+ (INT32 on the spoken v0). Official Java
    // PushTelemetryRequest.getErrorResponse /
    // PushTelemetryRequest.errorResponse /
    // PushTelemetryResponse.throttleTimeMs set / read it. Encode
    // writes PushTelemetryResponse.throttle_time_ms (JSON default
    // 0; PushTelemetryResponse::new fills 0). This crate speaks v0
    // only. This is not GetTelemetrySubscriptions ThrottleTimeMs.
    let zero = PushTelemetryResponse::new(42);
    let mut with = zero.clone();
    with.throttle_time_ms = 3_600_000;
    let mut buf = BytesMut::new();
    encode_push_telemetry_response(&mut buf, &with).unwrap();
    let mut cur = buf.as_ref();
    let got = decode_push_telemetry_response(&mut cur).unwrap();
    assert_eq!(got, with);
    assert_eq!(got.throttle_time_ms, 3_600_000);
    assert_eq!(got.throttle_time_ms(), 3_600_000);
    assert!(
        cur.is_empty(),
        "PushTelemetry v0 ThrottleTimeMs leftover-empty"
    );

    let mut with_buf = BytesMut::new();
    encode_push_telemetry_response(&mut with_buf, &with).unwrap();
    let mut zero_buf = BytesMut::new();
    encode_push_telemetry_response(&mut zero_buf, &zero).unwrap();
    assert_ne!(
        &with_buf[..],
        &zero_buf[..],
        "v0 ThrottleTimeMs is not always the JSON default 0"
    );
    assert_eq!(
        zero.throttle_time_ms, 0,
        "PushTelemetryResponse::new still fills ThrottleTimeMs 0"
    );
}

#[test]
fn push_telemetry_response_error_counts_matches_java() {
    // Java PushTelemetryResponse.errorCounts:
    // updateErrorCounts(map, Errors.forCode(data.errorCode())),
    // including NONE (same singleton as AbstractResponse.errorCounts).
    // Official Java PushTelemetryResponse.errorCounts. Java error()
    // is Errors.forCode only (identity on i16; not mapped). The
    // response has no metrics array. This is not
    // GetTelemetrySubscriptions errorCounts / ListConfigResources
    // errorCounts.
    assert_eq!(
        PushTelemetryResponse::new(0).error_counts(),
        HashMap::from([(0, 1)]),
        "NONE is a singleton 1, not an empty map"
    );
    let full = PushTelemetryResponse::new(crate::error::TELEMETRY_TOO_LARGE);
    assert_eq!(
        full.error_counts(),
        HashMap::from([(crate::error::TELEMETRY_TOO_LARGE, 1)])
    );
    let mut resp = BytesMut::new();
    encode_push_telemetry_response(&mut resp, &full).unwrap();
    let mut cur = &resp[..];
    let decoded = decode_push_telemetry_response(&mut cur).unwrap();
    assert_eq!(
        decoded.error_counts(),
        HashMap::from([(crate::error::TELEMETRY_TOO_LARGE, 1)]),
        "PushTelemetry v0 errorCounts must count the decoded code"
    );
    assert!(
        cur.is_empty(),
        "PushTelemetry v0 errorCounts leftover-empty; leftover {} bytes",
        cur.len()
    );
}

#[test]
fn push_telemetry_response_has_error_matches_java() {
    // Java 4.0 PushTelemetryResponse.hasError is error() != Errors.NONE.
    // Official Java PushTelemetryResponse.hasError. Java error() is
    // Errors.forCode only (identity on i16; not mapped). This crate
    // speaks 0. This is not errorCounts / getErrorResponse /
    // GetTelemetrySubscriptions hasError / CreateDelegationToken
    // hasError.
    assert!(
        !PushTelemetryResponse::new(0).has_error(),
        "NONE is not hasError"
    );
    let full = PushTelemetryResponse::new(crate::error::UNKNOWN_SUBSCRIPTION_ID);
    assert!(full.has_error());
    let mut resp = BytesMut::new();
    encode_push_telemetry_response(&mut resp, &full).unwrap();
    let mut cur = &resp[..];
    let decoded = decode_push_telemetry_response(&mut cur).unwrap();
    assert!(
        decoded.has_error(),
        "PushTelemetry v0 hasError must follow the decoded ErrorCode"
    );
    assert!(
        cur.is_empty(),
        "PushTelemetry v0 hasError leftover-empty; leftover {} bytes",
        cur.len()
    );
    let mut none_buf = BytesMut::new();
    encode_push_telemetry_response(&mut none_buf, &PushTelemetryResponse::new(0)).unwrap();
    let mut err_buf = BytesMut::new();
    encode_push_telemetry_response(&mut err_buf, &full).unwrap();
    assert_ne!(
        &none_buf[..],
        &err_buf[..],
        "v0 ErrorCode is not always NONE"
    );
    assert_eq!(
        &err_buf[4..6],
        crate::error::UNKNOWN_SUBSCRIPTION_ID.to_be_bytes(),
        "PushTelemetry v0 ErrorCode is at bytes 4-5"
    );
}

#[test]
fn push_telemetry_request_error_response_matches_java() {
    // Java 4.0 PushTelemetryRequest.getErrorResponse delegates to
    // errorResponse(throttleTimeMs, Errors.forException(e)):
    // setErrorCode / setThrottleTimeMs. Request ClientInstanceId /
    // SubscriptionId / terminating / compression / metrics are not
    // copied. Official Java PushTelemetryRequest.getErrorResponse.
    // Official Java sets throttleTimeMs from the argument;
    // PushTelemetryResponse::new fills 0. This crate speaks 0. This
    // is not errorCounts / GetTelemetrySubscriptions getErrorResponse
    // / ListConfigResources getErrorResponse.
    let err = PushTelemetryRequest::error_response(crate::error::THROTTLING_QUOTA_EXCEEDED);
    assert_eq!(
        err,
        PushTelemetryResponse::new(crate::error::THROTTLING_QUOTA_EXCEEDED)
    );
    assert_eq!(
        err.throttle_time_ms, 0,
        "PushTelemetryResponse::new still fills ThrottleTimeMs 0"
    );
    let mut resp = BytesMut::new();
    encode_push_telemetry_response(&mut resp, &err).unwrap();
    let mut cur = &resp[..];
    let decoded = decode_push_telemetry_response(&mut cur).unwrap();
    assert_eq!(decoded, err);
    assert!(
        cur.is_empty(),
        "PushTelemetry v0 getErrorResponse leftover-empty; leftover {} bytes",
        cur.len()
    );
    let mut with = err.clone();
    with.throttle_time_ms = 3_600_000;
    let mut with_buf = BytesMut::new();
    encode_push_telemetry_response(&mut with_buf, &with).unwrap();
    let mut zero_buf = BytesMut::new();
    encode_push_telemetry_response(&mut zero_buf, &err).unwrap();
    assert_ne!(
        &with_buf[..],
        &zero_buf[..],
        "v0 ThrottleTimeMs is not always the JSON default 0"
    );
    let mut conv = BytesMut::new();
    encode_push_telemetry_response(&mut conv, &err).unwrap();
    assert_eq!(
        &conv[..],
        &zero_buf[..],
        "error_response still fills ThrottleTimeMs 0"
    );
}

#[test]
fn push_telemetry_request_metrics_content_type_matches_java() {
    // Java 4.0 PushTelemetryRequest.metricsContentType returns
    // "OTLP" (KIP-714; the request has no content-type field).
    // Official Java PushTelemetryRequest.metricsContentType.
    // This crate speaks 0. This is not getErrorResponse / errorCounts
    // / metricsData.
    let req = PushTelemetryRequest::new([0x11; 16], 1, false, 0, Vec::new());
    assert_eq!(req.metrics_content_type(), "OTLP");
    let mut buf = BytesMut::new();
    encode_push_telemetry_request(&mut buf, &req).unwrap();
    let mut cur = buf.as_ref();
    let decoded = decode_push_telemetry_request(&mut cur).unwrap();
    assert_eq!(decoded, req);
    assert_eq!(decoded.metrics_content_type(), "OTLP");
    assert!(
        cur.is_empty(),
        "PushTelemetry v0 metricsContentType leftover-empty; leftover {} bytes",
        cur.len()
    );
}

#[test]
fn push_telemetry_request_metrics_data_matches_java() {
    // Java 4.0 PushTelemetryRequest.metricsData: CompressionType.forId
    // then NONE returns data.metrics(), else
    // ClientTelemetryUtils.decompress. Official Java
    // PushTelemetryRequest.metricsData. Unknown ids are
    // IllegalArgumentException ("Unknown compression type id: {id}").
    // zstd (4) is not spoken. This crate speaks 0. This is not
    // metricsContentType / getErrorResponse / errorCounts.
    let none = PushTelemetryRequest::new([0x11; 16], 1, false, 0, b"m".to_vec());
    assert_eq!(none.metrics_data().unwrap(), b"m");
    let mut buf = BytesMut::new();
    encode_push_telemetry_request(&mut buf, &none).unwrap();
    let mut cur = buf.as_ref();
    let decoded = decode_push_telemetry_request(&mut cur).unwrap();
    assert_eq!(decoded, none);
    assert_eq!(decoded.metrics_data().unwrap(), b"m");
    assert!(
        cur.is_empty(),
        "PushTelemetry v0 metricsData leftover-empty; leftover {} bytes",
        cur.len()
    );

    for codec in [
        crate::protocol::records::Compression::Gzip,
        crate::protocol::records::Compression::Snappy,
        crate::protocol::records::Compression::Lz4,
    ] {
        let compressed = codec.codec_compress(b"m").unwrap();
        let req = PushTelemetryRequest::new([0x11; 16], 1, false, codec.id(), compressed.clone());
        assert_eq!(req.metrics_data().unwrap(), b"m");
        buf.clear();
        encode_push_telemetry_request(&mut buf, &req).unwrap();
        let mut cur = buf.as_ref();
        let decoded = decode_push_telemetry_request(&mut cur).unwrap();
        assert_eq!(decoded.metrics(), compressed);
        assert_eq!(decoded.metrics_data().unwrap(), b"m");
        assert!(
            cur.is_empty(),
            "PushTelemetry v0 metricsData leftover-empty; leftover {} bytes",
            cur.len()
        );
    }

    let unknown = PushTelemetryRequest::new([0x11; 16], 1, false, 99, b"m".to_vec());
    let err = unknown.metrics_data().unwrap_err();
    assert!(
        matches!(err, Error::Protocol(_)),
        "unknown CompressionType.forId is Java IllegalArgumentException, got {err}"
    );
    assert!(
        err.to_string().contains("Unknown compression type id: 99"),
        "got {err}"
    );
    let zstd = PushTelemetryRequest::new([0x11; 16], 1, false, 4, b"m".to_vec());
    let zstd_err = zstd.metrics_data().unwrap_err();
    assert!(
        matches!(zstd_err, Error::Protocol(_)),
        "zstd is not spoken; Java CompressionType.forId returns ZSTD, got {zstd_err}"
    );
    let bad = PushTelemetryRequest::new([0x11; 16], 1, false, 1, b"not-gzip".to_vec());
    let bad_err = bad.metrics_data().unwrap_err();
    assert!(
        matches!(bad_err, Error::Protocol(_)),
        "decompress failure is Java KafkaException, got {bad_err}"
    );
    assert!(
        bad_err
            .to_string()
            .contains("Failed to decompress metrics data"),
        "got {bad_err}"
    );
}

#[test]
fn push_telemetry_round_trips() {
    let request = PushTelemetryRequest {
        client_instance_id: [7; 16],
        subscription_id: 3,
        terminating: false,
        compression_type: 2,
        metrics: vec![1, 2, 3, 4, 5, 6, 7, 8],
    };
    let mut buf = BytesMut::new();
    encode_push_telemetry_request(&mut buf, &request).unwrap();
    let mut cur = &buf[..];
    let decoded = decode_push_telemetry_request(&mut cur).unwrap();
    assert!(cur.is_empty());
    assert_eq!(decoded, request);

    let response = PushTelemetryResponse {
        throttle_time_ms: 12,
        error_code: 0,
    };
    let mut buf = BytesMut::new();
    encode_push_telemetry_response(&mut buf, &response).unwrap();
}

#[test]
fn push_telemetry_borrowed_metrics_match_owned_metrics() {
    let metrics = [1_u8, 2, 3, 4, 5, 6, 7, 8];
    let request = PushTelemetryRequest::new([7; 16], 3, false, 2, metrics.to_vec());
    let mut expected = BytesMut::new();
    encode_push_telemetry_request(&mut expected, &request).unwrap();
    let mut got = BytesMut::new();
    encode_push_telemetry_metrics(&mut got, &[7; 16], 3, false, 2, &metrics).unwrap();
    assert_eq!(got.as_ref(), expected.as_ref());
}

#[test]
fn push_telemetry_v0_matches_kafka_protocol_0_18() {
    // Independent encode from kafka-protocol 0.18.0 (client encodes
    // the request; broker encodes the response). Apache JSON api 72
    // validVersions 0, flexibleVersions 0+, listeners broker only.
    // This crate targets v0 (VERSIONS.max). Not copied from
    // GetTelemetrySubscriptions / ListConfigResources /
    // DeleteShareGroupOffsets / AlterShareGroupOffsets / ListGroups
    // (top-level ErrorCode at bytes 4-5, different fields after),
    // DescribeTopicPartitions / ShareGroupDescribe / DescribeGroups
    // (first-topic / first-group ErrorCode at bytes 5-6),
    // DeleteGroups (after GroupId at bytes 7-8),
    // DescribeShareGroupOffsets (first-group after GroupId and
    // Topics at bytes 8-9), DescribeProducers (first-partition
    // ErrorCode at bytes 12-13), or DescribeTopicPartitions
    // first-partition (bytes 27-28).
    const REQ: &[u8] = &[
        0x11, 0x11, 0x11, 0x11, 0x11, 0x11, 0x11, 0x11, 0x11, 0x11, 0x11, 0x11, 0x11, 0x11, 0x11,
        0x11, 0x00, 0x00, 0x00, 0x01, 0x00, 0x00, 0x02, 0x6d, 0x00,
    ];
    // INVALID_REQUEST (42). Leftover-empty body is 7 bytes.
    const RESP_42: &[u8] = &[0x00, 0x00, 0x00, 0x00, 0x00, 0x2a, 0x00];
    let req = PushTelemetryRequest::new([0x11; 16], 1, false, 0, b"m".to_vec());
    let mut buf = BytesMut::new();
    encode_push_telemetry_request(&mut buf, &req).unwrap();
    assert_eq!(&buf[..], REQ);
    let resp = PushTelemetryResponse::new(42);
    buf.clear();
    encode_push_telemetry_response(&mut buf, &resp).unwrap();
    assert_eq!(&buf[..], RESP_42);
}

#[test]
fn push_telemetry_v0_roundtrip_is_leftover_empty() {
    let req = PushTelemetryRequest::new([0x11; 16], 1, false, 0, b"m".to_vec());
    let mut buf = BytesMut::new();
    encode_push_telemetry_request(&mut buf, &req).unwrap();
    let mut cur = &buf[..];
    assert_eq!(decode_push_telemetry_request(&mut cur).unwrap(), req);
    assert!(
        !cur.has_remaining(),
        "PushTelemetry v0 request must be leftover-empty"
    );

    let resp = PushTelemetryResponse::new(0);
    buf.clear();
    encode_push_telemetry_response(&mut buf, &resp).unwrap();
    let mut cur = &buf[..];
    assert_eq!(decode_push_telemetry_response(&mut cur).unwrap(), resp);
    assert!(
        !cur.has_remaining(),
        "PushTelemetry v0 response must be leftover-empty"
    );
}

#[test]
fn push_telemetry_top_level_error_code_is_at_bytes_4_5() {
    // Official v0 body: throttle INT32, then top-level ErrorCode
    // INT16, then tagged. There is no first-metric ErrorCode and
    // no first-payload ErrorCode. Metrics live on the request.
    // Measured independently from Apache PushTelemetryResponse.json
    // and a kafka-protocol 0.18.0 broker encode
    // (`features = ["broker"]`) on leftover-empty fixture throttle
    // 0, error INVALID_REQUEST (42). Do not assume bytes 4-5 from
    // GetTelemetrySubscriptions / ListConfigResources /
    // DeleteShareGroupOffsets / AlterShareGroupOffsets / ListGroups,
    // bytes 5-6 from DescribeTopicPartitions / ShareGroupDescribe /
    // DescribeGroups / ConsumerGroupDescribe, bytes 7-8 from
    // DeleteGroups after GroupId, bytes 8-9 from
    // DescribeShareGroupOffsets first-group, bytes 12-13 from
    // DescribeProducers, or bytes 27-28 from DescribeTopicPartitions
    // first-partition. Official JSON lists no errorCodes; official
    // handler writes INVALID_REQUEST (42) via getErrorResponse on
    // catch-all / reserved ClientInstanceId.
    let resp = PushTelemetryResponse::new(42);
    let mut buf = BytesMut::new();
    encode_push_telemetry_response(&mut buf, &resp).unwrap();
    assert_eq!(
        buf.len(),
        7,
        "v0 leftover-empty ErrorCode body is throttle + INT16 + tagged"
    );
    let b4 = buf.get(4).copied().unwrap();
    let b5 = buf.get(5).copied().unwrap();
    assert_eq!(
        i16::from_be_bytes([b4, b5]),
        42,
        "v0 top-level ErrorCode must be the INT16 at bytes 4-5"
    );
    let b5b = buf.get(5).copied().unwrap();
    let b6 = buf.get(6).copied().unwrap();
    assert_ne!(
        i16::from_be_bytes([b5b, b6]),
        42,
        "v0 ErrorCode is not a first-metric / first-payload field at bytes 5-6"
    );
    assert!(
        buf.get(7).is_none(),
        "v0 ErrorCode is not at DeleteGroups after-GroupId bytes 7-8"
    );
    assert!(
        buf.get(8).is_none(),
        "v0 ErrorCode is not at DescribeShareGroupOffsets first-group bytes 8-9"
    );
    assert!(
        buf.get(12).is_none(),
        "v0 ErrorCode is not at DescribeProducers first-partition bytes 12-13"
    );
    assert!(
        buf.get(27).is_none(),
        "v0 ErrorCode is not at DescribeTopicPartitions first-partition bytes 27-28"
    );
    let mut cur = &buf[..];
    assert_eq!(decode_push_telemetry_response(&mut cur).unwrap(), resp);
    assert!(
        !cur.has_remaining(),
        "PushTelemetry v0 ErrorCode body must be leftover-empty"
    );
}
