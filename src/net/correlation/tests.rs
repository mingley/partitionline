use super::*;
use crate::protocol::header::{RequestHeader, ResponseHeader};

#[test]
fn reserved_correlation_ids_match_java() {
    assert_eq!(MAX_RESERVED_CORRELATION_ID, i32::MAX);
    assert_eq!(MIN_RESERVED_CORRELATION_ID, i32::MAX - 7);
    assert!(!is_reserved_correlation_id(i32::MAX - 8));
    assert!(is_reserved_correlation_id(MIN_RESERVED_CORRELATION_ID));
    assert!(is_reserved_correlation_id(MAX_RESERVED_CORRELATION_ID));
    assert!(!is_reserved_correlation_id(i32::MIN));
    assert!(!is_reserved_correlation_id(0));
    assert!(!is_reserved_correlation_id(1));
}

#[test]
fn next_correlation_id_skips_sasl_reserved_range() {
    // NetworkClientTest.testCorrelationId: 100 ids, none reserved.
    let mut correlation = 0i32;
    let mut ids = Vec::new();
    for _ in 0..100 {
        ids.push(next_correlation_id(&mut correlation));
    }
    assert_eq!(ids.len(), 100);
    let mut unique = ids.clone();
    unique.sort_unstable();
    unique.dedup();
    assert_eq!(unique.len(), 100);
    for id in ids {
        assert!(
            !is_reserved_correlation_id(id),
            "reserved correlation id {id}"
        );
        assert!(id < MIN_RESERVED_CORRELATION_ID);
    }

    let mut wrap = MIN_RESERVED_CORRELATION_ID - 1;
    assert_eq!(next_correlation_id(&mut wrap), i32::MAX - 8);
    assert_eq!(next_correlation_id(&mut wrap), i32::MIN);
    assert_eq!(next_correlation_id(&mut wrap), i32::MIN + 1);
}

#[test]
fn next_sasl_correlation_id_uses_reserved_range() {
    // SaslClientAuthenticator.nextCorrelationId: field starts at 0.
    let mut correlation = 0i32;
    assert_eq!(
        next_sasl_correlation_id(&mut correlation),
        MIN_RESERVED_CORRELATION_ID
    );
    assert_eq!(
        next_sasl_correlation_id(&mut correlation),
        MIN_RESERVED_CORRELATION_ID + 1
    );

    let mut cycling = MIN_RESERVED_CORRELATION_ID;
    let mut issued = Vec::new();
    for _ in 0..8 {
        issued.push(next_sasl_correlation_id(&mut cycling));
    }
    assert_eq!(
        issued,
        (MIN_RESERVED_CORRELATION_ID..=MAX_RESERVED_CORRELATION_ID).collect::<Vec<_>>()
    );
    assert_eq!(cycling, i32::MIN);
    // After Integer.MAX_VALUE the field wraps to MIN_VALUE, which is
    // not reserved, so the next id resets to MIN_RESERVED.
    assert_eq!(
        next_sasl_correlation_id(&mut cycling),
        MIN_RESERVED_CORRELATION_ID
    );
    assert!(!is_reserved_correlation_id(i32::MIN));
}

#[test]
fn parse_response_wraps_unrelated_sasl_correlation() {
    let sasl = RequestHeader {
        api_key: crate::protocol::api_keys::SASL_HANDSHAKE,
        api_version: 1,
        correlation_id: MIN_RESERVED_CORRELATION_ID,
        client_id: Some("client".into()),
    };
    let kafka = ResponseHeader { correlation_id: 1 };
    let err = check_parse_response_correlation(&sasl, &kafka).unwrap_err();
    let want = format!(
        "The response is unrelated to Sasl request since its correlation id is 1 and the reserved range for Sasl request is [ {MIN_RESERVED_CORRELATION_ID},{MAX_RESERVED_CORRELATION_ID}]"
    );
    assert!(err.to_string().contains(&want), "{err}");

    let other_sasl = ResponseHeader {
        correlation_id: MAX_RESERVED_CORRELATION_ID,
    };
    let mismatch = check_parse_response_correlation(&sasl, &other_sasl).unwrap_err();
    assert!(
        mismatch.to_string().contains("Correlation id for response"),
        "{mismatch}"
    );

    let kafka_req = RequestHeader {
        api_key: crate::protocol::api_keys::PRODUCE,
        api_version: 9,
        correlation_id: 1,
        client_id: Some("client".into()),
    };
    let kafka_resp = ResponseHeader { correlation_id: 2 };
    let kafka_err = check_parse_response_correlation(&kafka_req, &kafka_resp).unwrap_err();
    assert!(
        kafka_err
            .to_string()
            .contains("Correlation id for response"),
        "{kafka_err}"
    );
    check_parse_response_correlation(&kafka_req, &ResponseHeader { correlation_id: 1 }).unwrap();
}
