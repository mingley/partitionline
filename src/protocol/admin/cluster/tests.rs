use super::*;
use std::collections::HashMap;

#[test]
fn unregister_broker_response_error_counts_matches_java() {
    assert!(UnregisterBrokerResponse::new(0, None)
        .error_counts()
        .is_empty());
    assert_eq!(
        UnregisterBrokerResponse::new(crate::error::NOT_CONTROLLER, None).error_counts(),
        HashMap::from([(crate::error::NOT_CONTROLLER, 1)])
    );
    assert!(UnregisterBrokerResponse::should_client_throttle(0));
    assert!(UnregisterBrokerResponse::should_client_throttle(1));
}

#[test]
fn describe_cluster_response_throttle_time_ms_matches_java() {
    // Kafka 4.0.0 DescribeClusterResponse.json ThrottleTimeMs is
    // versions 0+ (INT32 on spoken v0–v2; first field). Official Java
    // DescribeClusterResponse.throttleTimeMs /
    // maybeSetThrottleTimeMs set / read it.
    // DescribeClusterRequest.getErrorResponse leaves ThrottleTimeMs
    // at the JSON default (does not set the argument). Encode writes
    // ClusterDescription.throttle_time_ms (JSON default 0;
    // ClusterDescription::new fills 0). Empty-Brokers v0 != v1
    // (EndpointType); v1 == v2 (IsFenced only on broker entries).
    // Top-level ErrorCode is at bytes 4–5. This crate speaks 0–2.
    // This is not UnregisterBroker ThrottleTimeMs.
    let zero = ClusterDescription::new(
        0,
        None,
        Some("c".into()),
        1,
        ENDPOINT_TYPE_BROKERS,
        AUTHORIZED_OPERATIONS_OMITTED,
        vec![],
    );
    let mut with = zero.clone();
    with.throttle_time_ms = 3_600_000;
    let mut v0 = BytesMut::new();
    let mut v1 = BytesMut::new();
    for version in [0, 1, 2] {
        let mut buf = BytesMut::new();
        encode_describe_cluster_response(&mut buf, version, &with).unwrap();
        let mut cur = buf.as_ref();
        let got = decode_describe_cluster_response(&mut cur, version).unwrap();
        assert_eq!(got, with);
        assert_eq!(got.throttle_time_ms, 3_600_000);
        assert_eq!(got.throttle_time_ms(), 3_600_000);
        assert!(
            cur.is_empty(),
            "DescribeCluster v{version} ThrottleTimeMs leftover-empty"
        );
        if version == 0 {
            v0.extend_from_slice(&buf);
        }
        if version == 1 {
            v1.extend_from_slice(&buf);
        }
    }

    let mut v2 = BytesMut::new();
    encode_describe_cluster_response(&mut v2, 2, &with).unwrap();
    assert_ne!(
        &v0[..],
        &v1[..],
        "empty-Brokers v0 and v1 bodies differ (v1 EndpointType)"
    );
    assert_eq!(
        &v1[..],
        &v2[..],
        "empty-Brokers v1 and v2 bodies match (IsFenced only on broker entries)"
    );
    let mut zero_v0 = BytesMut::new();
    encode_describe_cluster_response(&mut zero_v0, 0, &zero).unwrap();
    assert_ne!(
        &v0[..],
        &zero_v0[..],
        "v0 ThrottleTimeMs is not always the JSON default 0"
    );
    assert_eq!(
        zero.throttle_time_ms, 0,
        "ClusterDescription::new still fills ThrottleTimeMs 0"
    );
}

#[test]
fn describe_cluster_request_round_trips() {
    for version in [0_i16, 1, 2] {
        let mut buf = BytesMut::new();
        encode_describe_cluster_request(&mut buf, version, true, ENDPOINT_TYPE_CONTROLLERS, true)
            .unwrap();
        let mut cur = &buf[..];
        let (include, endpoint_type, fenced) =
            decode_describe_cluster_request(&mut cur, version).unwrap();
        assert!(cur.is_empty());
        assert!(include);
        if version >= 1 {
            assert_eq!(endpoint_type, ENDPOINT_TYPE_CONTROLLERS);
        }
        if version >= 2 {
            assert!(fenced);
        }
    }
}

#[test]
fn describe_cluster_response_round_trips() {
    let desc = ClusterDescription {
        throttle_time_ms: 12,
        error_code: 0,
        error_message: Some("ok".into()),
        cluster_id: Some("cluster-1".into()),
        controller_id: 1,
        endpoint_type: ENDPOINT_TYPE_BROKERS,
        cluster_authorized_operations: 7,
        brokers: vec![
            DescribeClusterBroker::new(1, "a.example", 9092, Some("rack-a".into()), false),
            DescribeClusterBroker::new(2, "b.example", 9092, None, true),
        ],
    };
    for version in [0_i16, 1, 2] {
        let mut buf = BytesMut::new();
        encode_describe_cluster_response(&mut buf, version, &desc).unwrap();
        let mut cur = &buf[..];
        let decoded = decode_describe_cluster_response(&mut cur, version).unwrap();
        assert!(cur.is_empty());
        assert_eq!(decoded.throttle_time_ms, 12);
        assert_eq!(decoded.cluster_id.as_deref(), Some("cluster-1"));
        assert_eq!(decoded.brokers.len(), 2);
    }
}

#[test]
fn describe_cluster_v0_roundtrip() {
    assert_eq!(EndpointType::Brokers.id(), ENDPOINT_TYPE_BROKERS);
    assert_eq!(EndpointType::Controllers.id(), ENDPOINT_TYPE_CONTROLLERS);
    assert_eq!(
        EndpointType::from_id(ENDPOINT_TYPE_BROKERS),
        Some(EndpointType::Brokers)
    );
    assert_eq!(
        EndpointType::from_id(ENDPOINT_TYPE_CONTROLLERS),
        Some(EndpointType::Controllers)
    );
    assert!(EndpointType::from_id(0).is_none());
    assert!(EndpointType::from_id(99).is_none());
    assert_eq!(EndpointType::Brokers.to_string(), "BROKER");
    assert_eq!(EndpointType::Controllers.to_string(), "CONTROLLER");
    let desc = ClusterDescription::new(
        0,
        None,
        Some("mock".into()),
        1,
        ENDPOINT_TYPE_BROKERS,
        AUTHORIZED_OPERATIONS_OMITTED,
        vec![DescribeClusterBroker::new(
            1,
            "127.0.0.1",
            9092,
            None,
            false,
        )],
    );
    let mut req = BytesMut::new();
    encode_describe_cluster_request(&mut req, 0, false, ENDPOINT_TYPE_BROKERS, false).unwrap();
    let mut cur = &req[..];
    let (include, endpoint, fenced) = decode_describe_cluster_request(&mut cur, 0).unwrap();
    assert!(!include);
    assert_eq!(endpoint, ENDPOINT_TYPE_BROKERS);
    assert!(!fenced);
    assert!(
        !cur.has_remaining(),
        "DescribeCluster v0 request must be leftover-empty"
    );
    let mut buf = BytesMut::new();
    encode_describe_cluster_response(&mut buf, 0, &desc).unwrap();
    let mut cur = &buf[..];
    assert_eq!(decode_describe_cluster_response(&mut cur, 0).unwrap(), desc);
    assert!(
        !cur.has_remaining(),
        "DescribeCluster v0 response must be leftover-empty"
    );
}

#[test]
fn describe_cluster_v2_compact_layout_matches_independent_encode() {
    // IncludeClusterAuthorizedOperations false, EndpointType brokers,
    // IncludeFencedBrokers false, empty tagged fields.
    const REQ_V2: &[u8] = &[0x00, 0x01, 0x00, 0x00];
    const REQ_V1: &[u8] = &[0x00, 0x01, 0x00];
    const REQ_V0: &[u8] = &[0x00, 0x00];
    let mut buf = BytesMut::new();
    encode_describe_cluster_request(&mut buf, 2, false, ENDPOINT_TYPE_BROKERS, false).unwrap();
    assert_eq!(&buf[..], REQ_V2);
    let mut cur = &buf[..];
    let (include, endpoint, fenced) = decode_describe_cluster_request(&mut cur, 2).unwrap();
    assert!(!include);
    assert_eq!(endpoint, ENDPOINT_TYPE_BROKERS);
    assert!(!fenced);
    assert!(
        !cur.has_remaining(),
        "DescribeCluster v2 request must consume compact fields and tagged fields"
    );
    let mut v1 = BytesMut::new();
    encode_describe_cluster_request(&mut v1, 1, false, ENDPOINT_TYPE_BROKERS, false).unwrap();
    assert_eq!(&v1[..], REQ_V1);
    assert_ne!(&buf[..], &v1[..], "DescribeCluster v2 must include fenced");
    let mut v0 = BytesMut::new();
    encode_describe_cluster_request(&mut v0, 0, false, ENDPOINT_TYPE_BROKERS, false).unwrap();
    assert_eq!(&v0[..], REQ_V0);
    assert_ne!(
        &v1[..],
        &v0[..],
        "DescribeCluster v1 must include EndpointType"
    );
    assert!(
        encode_describe_cluster_request(
            &mut BytesMut::new(),
            3,
            false,
            ENDPOINT_TYPE_BROKERS,
            false
        )
        .is_err(),
        "DescribeCluster v3+ is not spoken"
    );

    buf.clear();
    encode_describe_cluster_request(&mut buf, 2, true, ENDPOINT_TYPE_CONTROLLERS, true).unwrap();
    assert_eq!(&buf[..], &[0x01, 0x02, 0x01, 0x00]);
    let mut cur = &buf[..];
    let (include, endpoint, fenced) = decode_describe_cluster_request(&mut cur, 2).unwrap();
    assert!(include);
    assert_eq!(endpoint, ENDPOINT_TYPE_CONTROLLERS);
    assert!(fenced);

    let desc = ClusterDescription::new(
        0,
        None,
        Some("m".into()),
        1,
        ENDPOINT_TYPE_BROKERS,
        AUTHORIZED_OPERATIONS_OMITTED,
        vec![DescribeClusterBroker::new(1, "h", 9092, None, false)],
    );
    // Throttle 0, error 0, null message, EndpointType 1, cluster "m",
    // controller 1, 1 broker id=1 host "h" port 9092 rack null unfenced,
    // authorized ops omitted, empty tagged fields.
    const RESP_V2: &[u8] = &[
        0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x01, 0x02, 0x6d, 0x00, 0x00, 0x00, 0x01, 0x02,
        0x00, 0x00, 0x00, 0x01, 0x02, 0x68, 0x00, 0x00, 0x23, 0x84, 0x00, 0x00, 0x00, 0x80, 0x00,
        0x00, 0x00, 0x00,
    ];
    buf.clear();
    encode_describe_cluster_response(&mut buf, 2, &desc).unwrap();
    assert_eq!(&buf[..], RESP_V2);
    let mut cur = &buf[..];
    assert_eq!(decode_describe_cluster_response(&mut cur, 2).unwrap(), desc);
    assert!(
        !cur.has_remaining(),
        "DescribeCluster v2 response must be leftover-empty"
    );
    let mut v1r = BytesMut::new();
    encode_describe_cluster_response(&mut v1r, 1, &desc).unwrap();
    assert_ne!(
        &buf[..],
        &v1r[..],
        "DescribeCluster v2 response must include IsFenced"
    );
    let mut v0r = BytesMut::new();
    encode_describe_cluster_response(&mut v0r, 0, &desc).unwrap();
    assert_ne!(
        &v1r[..],
        &v0r[..],
        "DescribeCluster v1 response must include EndpointType"
    );
    let mut cur = &v0r[..];
    let got0 = decode_describe_cluster_response(&mut cur, 0).unwrap();
    assert_eq!(got0.endpoint_type, ENDPOINT_TYPE_BROKERS);
    assert!(!got0.brokers[0].is_fenced);
    assert!(
        encode_describe_cluster_response(&mut BytesMut::new(), 3, &desc).is_err(),
        "DescribeCluster v3+ is not spoken"
    );
}

#[test]
fn describe_cluster_response_nodes_matches_java() {
    // Java DescribeClusterResponse.nodes: Collectors.toMap(Node::id)
    // with no merge. Duplicate broker ids are IllegalStateException.
    assert!(DescribeClusterResponse::nodes(&[]).unwrap().is_empty());
    let a = DescribeClusterBroker::new(1, "h1", 9092, None, false);
    let b = DescribeClusterBroker::new(2, "h2", 9093, Some("r".into()), true);
    assert_eq!(
        DescribeClusterResponse::nodes(std::slice::from_ref(&a)).unwrap(),
        HashMap::from([(1, a.clone())])
    );
    assert_eq!(
        DescribeClusterResponse::nodes(&[a.clone(), b.clone()]).unwrap(),
        HashMap::from([(1, a.clone()), (2, b.clone())])
    );
    let dup = [
        a.clone(),
        DescribeClusterBroker::new(1, "other", 1, None, false),
    ];
    let err = DescribeClusterResponse::nodes(&dup).unwrap_err();
    assert!(
        matches!(err, Error::Protocol(_)),
        "duplicate broker id is Java IllegalStateException"
    );
    let v0 = ClusterDescription::new(
        0,
        None,
        Some("c".into()),
        1,
        ENDPOINT_TYPE_BROKERS,
        AUTHORIZED_OPERATIONS_OMITTED,
        vec![
            DescribeClusterBroker::new(1, "h1", 9092, None, false),
            DescribeClusterBroker::new(2, "h2", 9093, Some("r".into()), false),
        ],
    );
    let mut buf = BytesMut::new();
    encode_describe_cluster_response(&mut buf, 0, &v0).unwrap();
    let mut cur = buf.as_ref();
    let decoded = decode_describe_cluster_response(&mut cur, 0).unwrap();
    assert_eq!(decoded, v0);
    assert_eq!(
        DescribeClusterResponse::nodes(&decoded.brokers).unwrap(),
        DescribeClusterResponse::nodes(&v0.brokers).unwrap()
    );
    assert!(
        cur.is_empty(),
        "DescribeCluster v0 nodes leftover-empty; leftover {} bytes",
        cur.len()
    );
    let v2 = ClusterDescription::new(
        0,
        None,
        Some("c".into()),
        2,
        ENDPOINT_TYPE_BROKERS,
        AUTHORIZED_OPERATIONS_OMITTED,
        vec![a.clone(), b.clone()],
    );
    buf.clear();
    encode_describe_cluster_response(&mut buf, 2, &v2).unwrap();
    let mut cur = buf.as_ref();
    let decoded = decode_describe_cluster_response(&mut cur, 2).unwrap();
    assert_eq!(decoded, v2);
    assert_eq!(
        DescribeClusterResponse::nodes(&decoded.brokers).unwrap(),
        HashMap::from([(1, a), (2, b)])
    );
    assert!(
        cur.is_empty(),
        "DescribeCluster v2 nodes leftover-empty; leftover {} bytes",
        cur.len()
    );
}

#[test]
fn describe_cluster_response_error_counts_matches_java() {
    // Java DescribeClusterResponse.errorCounts:
    // errorCounts(Errors.forCode(data.errorCode())), including NONE
    // (AbstractResponse.errorCounts is Collections.singletonMap).
    // Official Java DescribeClusterResponse.errorCounts. Java
    // DescribeClusterResponse has no error() helper. Brokers are not
    // counted. This is not Metadata errorCounts / ListGroups
    // errorCounts / DescribeClusterResponse.nodes.
    assert_eq!(
        DescribeClusterResponse::error_counts(0),
        HashMap::from([(0, 1)]),
        "NONE is a singleton 1, not an empty map"
    );
    assert_eq!(
        DescribeClusterResponse::error_counts(crate::error::CLUSTER_AUTHORIZATION_FAILED),
        HashMap::from([(crate::error::CLUSTER_AUTHORIZATION_FAILED, 1)])
    );
    for version in 0..=2_i16 {
        let desc = ClusterDescription::new(
            crate::error::CLUSTER_AUTHORIZATION_FAILED,
            None,
            Some("c".into()),
            1,
            ENDPOINT_TYPE_BROKERS,
            AUTHORIZED_OPERATIONS_OMITTED,
            vec![DescribeClusterBroker::new(1, "h", 9092, None, false)],
        );
        let mut resp = BytesMut::new();
        encode_describe_cluster_response(&mut resp, version, &desc).unwrap();
        let mut cur = &resp[..];
        let decoded = decode_describe_cluster_response(&mut cur, version).unwrap();
        assert_eq!(
            DescribeClusterResponse::error_counts(decoded.error_code),
            HashMap::from([(crate::error::CLUSTER_AUTHORIZATION_FAILED, 1)]),
            "DescribeCluster v{version} errorCounts must count the decoded code"
        );
        assert!(
            cur.is_empty(),
            "DescribeCluster v{version} errorCounts leftover-empty; leftover {} bytes",
            cur.len()
        );
    }
}

#[test]
fn describe_cluster_request_error_response_matches_java() {
    // Java 4.0 DescribeClusterRequest.getErrorResponse:
    // ApiError.fromThrowable then setErrorCode / setErrorMessage.
    // Does not set throttleTimeMs (JSON default 0). Brokers stay
    // empty. ClusterId / ControllerId / EndpointType /
    // ClusterAuthorizedOperations stay JSON defaults. Request
    // IncludeClusterAuthorizedOperations / EndpointType /
    // IncludeFencedBrokers are not copied. Official Java
    // DescribeClusterRequest.getErrorResponse.
    // ApiError.fromThrowable fills a null message when the
    // exception uses the generic Errors.message (or
    // UNKNOWN_SERVER_ERROR); this crate fills the JSON default
    // null. ClusterDescription::new fills throttle 0, matching
    // official Java. This crate speaks 0-2. Empty-Brokers v0 !=
    // v1 (EndpointType); v1 == v2 (IsFenced only on broker
    // entries). Top-level ErrorCode is at bytes 4-5. This is not
    // errorCounts / UnregisterBroker getErrorResponse /
    // AllocateProducerIds getErrorResponse.
    assert_eq!(
        DescribeClusterRequest::error_response(0),
        ClusterDescription::new(
            0,
            None,
            Some(String::new()),
            -1,
            ENDPOINT_TYPE_BROKERS,
            AUTHORIZED_OPERATIONS_OMITTED,
            Vec::new(),
        )
    );
    let err = DescribeClusterRequest::error_response(crate::error::INVALID_REQUEST);
    assert_eq!(
        err,
        ClusterDescription::new(
            crate::error::INVALID_REQUEST,
            None,
            Some(String::new()),
            -1,
            ENDPOINT_TYPE_BROKERS,
            AUTHORIZED_OPERATIONS_OMITTED,
            Vec::new(),
        )
    );
    assert_eq!(
        err.error_message, None,
        "getErrorResponse must not invent ErrorMessage"
    );
    assert!(
        err.brokers.is_empty(),
        "getErrorResponse must not invent Brokers"
    );
    assert_eq!(
        err.throttle_time_ms, 0,
        "ClusterDescription::new still fills ThrottleTimeMs 0"
    );
    let mut v0 = BytesMut::new();
    let mut v1 = BytesMut::new();
    for version in 0..=2_i16 {
        let mut buf = BytesMut::new();
        encode_describe_cluster_response(&mut buf, version, &err).unwrap();
        assert_eq!(
            &buf[4..6],
            crate::error::INVALID_REQUEST.to_be_bytes(),
            "DescribeCluster v{version} ErrorCode is at bytes 4-5"
        );
        let mut cur = buf.as_ref();
        let decoded = decode_describe_cluster_response(&mut cur, version).unwrap();
        assert_eq!(decoded, err);
        assert!(
            cur.is_empty(),
            "DescribeCluster v{version} getErrorResponse leftover-empty; leftover {} bytes",
            cur.len()
        );
        if version == 0 {
            v0.extend_from_slice(&buf);
        }
        if version == 1 {
            v1.extend_from_slice(&buf);
        }
    }
    let mut v2 = BytesMut::new();
    encode_describe_cluster_response(&mut v2, 2, &err).unwrap();
    assert_ne!(
        &v0[..],
        &v1[..],
        "empty-Brokers v0 and v1 bodies differ (v1 EndpointType)"
    );
    assert_eq!(
        &v1[..],
        &v2[..],
        "empty-Brokers v1 and v2 bodies match (IsFenced only on broker entries)"
    );
    let mut with = err.clone();
    with.throttle_time_ms = 3_600_000;
    let mut with_buf = BytesMut::new();
    encode_describe_cluster_response(&mut with_buf, 0, &with).unwrap();
    let mut zero_buf = BytesMut::new();
    encode_describe_cluster_response(&mut zero_buf, 0, &err).unwrap();
    assert_ne!(
        &with_buf[..],
        &zero_buf[..],
        "v0 ThrottleTimeMs is not always the JSON default 0"
    );
    let mut conv = BytesMut::new();
    encode_describe_cluster_response(&mut conv, 0, &err).unwrap();
    assert_eq!(
        &conv[..],
        &zero_buf[..],
        "error_response still fills ThrottleTimeMs 0"
    );
}

#[test]
fn unregister_broker_response_throttle_time_ms_matches_java() {
    // Kafka 4.0.0 UnregisterBrokerResponse.json ThrottleTimeMs is
    // versions 0+ (INT32 on spoken v0; first field). Official Java
    // UnregisterBrokerRequest.getErrorResponse /
    // UnregisterBrokerResponse.throttleTimeMs set / read it.
    // Encode writes UnregisterBrokerResponse.throttle_time_ms
    // (JSON default 0; UnregisterBrokerResponse::new fills 0).
    // Empty-ErrorMessage only one version. Top-level ErrorCode is
    // at bytes 4–5. This crate speaks v0 only. This is not
    // ListTransactions ThrottleTimeMs.
    let zero = UnregisterBrokerResponse::new(0, None);
    let mut with = zero.clone();
    with.throttle_time_ms = 3_600_000;
    let mut buf = BytesMut::new();
    encode_unregister_broker_response(&mut buf, &with).unwrap();
    let mut cur = buf.as_ref();
    let got = decode_unregister_broker_response(&mut cur).unwrap();
    assert_eq!(got, with);
    assert_eq!(got.throttle_time_ms, 3_600_000);
    assert_eq!(got.throttle_time_ms(), 3_600_000);
    assert!(
        cur.is_empty(),
        "UnregisterBroker v0 ThrottleTimeMs leftover-empty"
    );

    let mut with_buf = BytesMut::new();
    encode_unregister_broker_response(&mut with_buf, &with).unwrap();
    let mut zero_buf = BytesMut::new();
    encode_unregister_broker_response(&mut zero_buf, &zero).unwrap();
    assert_ne!(
        &with_buf[..],
        &zero_buf[..],
        "v0 ThrottleTimeMs is not always the JSON default 0"
    );
    assert_eq!(
        zero.throttle_time_ms, 0,
        "UnregisterBrokerResponse::new still fills ThrottleTimeMs 0"
    );
}

#[test]
fn unregister_broker_request_error_response_matches_java() {
    // Java 4.0 UnregisterBrokerRequest.getErrorResponse:
    // Errors.forException then setErrorCode / setThrottleTimeMs.
    // ErrorMessage stays the JSON default (null). Request BrokerId
    // is not copied. Official Java
    // UnregisterBrokerRequest.getErrorResponse. Official Java sets
    // throttleTimeMs from the argument;
    // UnregisterBrokerResponse::new fills 0. This crate speaks 0.
    // This is not errorCounts / AllocateProducerIds getErrorResponse
    // / DescribeCluster getErrorResponse.
    assert_eq!(
        UnregisterBrokerRequest::error_response(0),
        UnregisterBrokerResponse::new(0, None)
    );
    let err = UnregisterBrokerRequest::error_response(crate::error::CLUSTER_AUTHORIZATION_FAILED);
    assert_eq!(
        err,
        UnregisterBrokerResponse::new(crate::error::CLUSTER_AUTHORIZATION_FAILED, None)
    );
    assert_eq!(
        err.error_message, None,
        "getErrorResponse must not invent ErrorMessage"
    );
    assert_eq!(
        err.throttle_time_ms, 0,
        "UnregisterBrokerResponse::new still fills ThrottleTimeMs 0"
    );
    let mut resp = BytesMut::new();
    encode_unregister_broker_response(&mut resp, &err).unwrap();
    let mut cur = &resp[..];
    let decoded = decode_unregister_broker_response(&mut cur).unwrap();
    assert_eq!(decoded, err);
    assert!(
        cur.is_empty(),
        "UnregisterBroker v0 getErrorResponse leftover-empty; leftover {} bytes",
        cur.len()
    );
    let mut with = err.clone();
    with.throttle_time_ms = 3_600_000;
    let mut with_buf = BytesMut::new();
    encode_unregister_broker_response(&mut with_buf, &with).unwrap();
    let mut zero_buf = BytesMut::new();
    encode_unregister_broker_response(&mut zero_buf, &err).unwrap();
    assert_ne!(
        &with_buf[..],
        &zero_buf[..],
        "v0 ThrottleTimeMs is not always the JSON default 0"
    );
    let mut conv = BytesMut::new();
    encode_unregister_broker_response(&mut conv, &err).unwrap();
    assert_eq!(
        &conv[..],
        &zero_buf[..],
        "error_response still fills ThrottleTimeMs 0"
    );
}

#[test]
fn unregister_broker_v0_matches_kafka_protocol_0_18() {
    // Independent encode from kafka-protocol 0.18.0 (client encodes the
    // request; broker encodes the response). Apache JSON api 64
    // validVersions 0, flexibleVersions 0+. This crate targets v0.
    // Not copied from AllocateProducerIds (BrokerId then BrokerEpoch)
    // or DescribeUserScramCredentials (same 41 offset, Results after
    // ErrorMessage).
    const REQ: &[u8] = &[0x00, 0x00, 0x00, 0x07, 0x00];
    const RESP_41: &[u8] = &[
        0x00, 0x00, 0x00, 0x00, 0x00, 0x29, 0x0f, 0x4e, 0x6f, 0x74, 0x20, 0x63, 0x6f, 0x6e, 0x74,
        0x72, 0x6f, 0x6c, 0x6c, 0x65, 0x72, 0x00,
    ];
    let mut buf = BytesMut::new();
    encode_unregister_broker_request(&mut buf, 7).unwrap();
    assert_eq!(&buf[..], REQ);
    let resp =
        UnregisterBrokerResponse::new(crate::error::NOT_CONTROLLER, Some("Not controller".into()));
    assert_eq!(resp.error_code(), crate::error::NOT_CONTROLLER);
    assert_eq!(resp.error_message(), Some("Not controller"));
    buf.clear();
    encode_unregister_broker_response(&mut buf, &resp).unwrap();
    assert_eq!(&buf[..], RESP_41);
}

#[test]
fn unregister_broker_v0_roundtrip_is_leftover_empty() {
    let mut buf = BytesMut::new();
    encode_unregister_broker_request(&mut buf, 7).unwrap();
    let mut cur = &buf[..];
    assert_eq!(decode_unregister_broker_request(&mut cur).unwrap(), 7);
    assert!(
        !cur.has_remaining(),
        "UnregisterBroker v0 request must be leftover-empty"
    );

    let resp = UnregisterBrokerResponse::new(0, None);
    buf.clear();
    encode_unregister_broker_response(&mut buf, &resp).unwrap();
    let mut cur = &buf[..];
    assert_eq!(decode_unregister_broker_response(&mut cur).unwrap(), resp);
    assert!(
        !cur.has_remaining(),
        "UnregisterBroker v0 response must be leftover-empty"
    );
}

#[test]
fn unregister_broker_not_controller_is_at_bytes_4_5() {
    // Official v0 body: throttle INT32, then top-level ErrorCode
    // INT16. Measured independently from Apache
    // UnregisterBrokerResponse.json and a kafka-protocol 0.18.0
    // broker encode (`features = ["broker"]`). Not copied from
    // AlterUserScramCredentials (41 after compact User at 11-12),
    // DescribeTransactions (first-result code at bytes 5-6), or
    // DescribeUserScramCredentials (same offset, Results after the
    // INT16 + ErrorMessage).
    let resp =
        UnregisterBrokerResponse::new(crate::error::NOT_CONTROLLER, Some("Not controller".into()));
    let mut buf = BytesMut::new();
    encode_unregister_broker_response(&mut buf, &resp).unwrap();
    let b4 = buf.get(4).copied().unwrap();
    let b5 = buf.get(5).copied().unwrap();
    assert_eq!(
        i16::from_be_bytes([b4, b5]),
        crate::error::NOT_CONTROLLER,
        "v0 throttle then top-level error must be 41 at bytes 4-5"
    );
    let b5b = buf.get(5).copied().unwrap();
    let b6 = buf.get(6).copied().unwrap();
    assert_ne!(
        i16::from_be_bytes([b5b, b6]),
        crate::error::NOT_CONTROLLER,
        "v0 41 is not a first-result ErrorCode at bytes 5-6"
    );
    let mut cur = &buf[..];
    assert_eq!(decode_unregister_broker_response(&mut cur).unwrap(), resp);
    assert!(
        !cur.has_remaining(),
        "UnregisterBroker v0 NOT_CONTROLLER must be leftover-empty"
    );
}
