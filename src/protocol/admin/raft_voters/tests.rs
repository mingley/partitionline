use super::*;

#[test]
fn add_raft_voter_round_trips() {
    let request = AddRaftVoterRequest {
        cluster_id: Some("cluster".into()),
        timeout_ms: 1_000,
        voter_id: 2,
        voter_directory_id: [3; 16],
        listeners: vec![RaftVoterEndpoint {
            listener: "CONTROLLER".into(),
            host: "a.example".into(),
            port: 9093,
        }],
        ack_when_committed: true,
    };
    for version in [0_i16, 1] {
        let mut buf = BytesMut::new();
        encode_add_raft_voter_request(&mut buf, version, &request).unwrap();
        let mut cur = &buf[..];
        let decoded = decode_add_raft_voter_request(&mut cur, version).unwrap();
        assert!(cur.is_empty());
        assert_eq!(decoded, request);
    }
    let response = AddRaftVoterResponse {
        throttle_time_ms: 12,
        error_code: 0,
        error_message: Some("added".into()),
        acknowledgement: RaftVoterAcknowledgement::Committed,
    };
    let mut buf = BytesMut::new();
    encode_add_raft_voter_response(&mut buf, 1, &response).unwrap();
    let mut cur = &buf[..];
    let decoded = decode_add_raft_voter_response(&mut cur, 1).unwrap();
    assert!(cur.is_empty());
    assert_eq!(decoded, response);
}

#[test]
fn remove_raft_voter_round_trips() {
    let request = RemoveRaftVoterRequest {
        cluster_id: Some("cluster".into()),
        voter_id: 2,
        voter_directory_id: [3; 16],
    };
    let mut buf = BytesMut::new();
    encode_remove_raft_voter_request(&mut buf, 0, &request).unwrap();
    let mut cur = &buf[..];
    let decoded = decode_remove_raft_voter_request(&mut cur, 0).unwrap();
    assert!(cur.is_empty());
    assert_eq!(decoded, request);

    let response = RemoveRaftVoterResponse {
        throttle_time_ms: 12,
        error_code: 0,
        error_message: Some("removed".into()),
    };
    let mut out = BytesMut::new();
    encode_remove_raft_voter_response(&mut out, 0, &response).unwrap();
    let mut cur = &out[..];
    let decoded = decode_remove_raft_voter_response(&mut cur, 0).unwrap();
    assert!(cur.is_empty());
    assert_eq!(decoded, response);
}

#[test]
fn add_raft_voter_endpoint_validation() {
    for (listener, host, port) in [
        ("", "localhost", 9093),
        ("controller", "localhost", 9093),
        (" CONTROLLER", "localhost", 9093),
        ("CONTROLLER ", "localhost", 9093),
        ("CONTROLLER", "", 9093),
        ("CONTROLLER", "host name", 9093),
        ("CONTROLLER", "host:9093", 9093),
        ("CONTROLLER", "[::1]", 9093),
        ("CONTROLLER", "http://localhost", 9093),
        ("CONTROLLER", "user@localhost", 9093),
        ("CONTROLLER", "localhost", 0),
    ] {
        assert!(RaftVoterEndpoint::new(listener, host, port).is_err());
    }
    assert!(RaftVoterEndpoint::new("CONTROLLER", "localhost", 65535).is_ok());
    assert!(RaftVoterEndpoint::new("CONTROLLER", "::1", 9093).is_ok());
}
