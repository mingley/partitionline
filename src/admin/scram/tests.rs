use super::*;
use crate::protocol::admin::{SCRAM_SHA_256, SCRAM_SHA_512, SCRAM_UNKNOWN};

#[test]
fn user_scram_credential_alteration_user_matches_java() {
    let d = UserScramCredentialDeletion::new("alice", SCRAM_SHA_256);
    assert_eq!(d.user(), "alice");
    assert_eq!(d.mechanism(), ScramMechanism::Sha256);
    assert_eq!(UserScramCredentialAlteration::from(d).user(), "alice");
    let u =
        UserScramCredentialUpsertion::new("bob", SCRAM_SHA_256, 4096, b"s".to_vec(), b"p".to_vec());
    assert_eq!(u.user(), "bob");
    assert_eq!(u.salt(), b"s");
    assert_eq!(u.credential_info().mechanism(), ScramMechanism::Sha256);
    assert_eq!(u.credential_info().iterations(), 4096);
    assert_eq!(UserScramCredentialAlteration::from(u).user(), "bob");
    let result = UserScramCredentialResult {
        user: "alice".into(),
        error_code: 0,
        error_message: None,
    };
    assert_eq!(result.user(), "alice");
    assert_eq!(result.error_code(), 0);
    assert!(result.error_message().is_none());
}

#[test]
fn scram_mechanism_matches_protocol_consts() {
    assert_eq!(i8::from(ScramMechanism::Unknown), SCRAM_UNKNOWN);
    assert_eq!(i8::from(ScramMechanism::Sha256), SCRAM_SHA_256);
    assert_eq!(i8::from(ScramMechanism::Sha512), SCRAM_SHA_512);
    assert_eq!(ScramMechanism::Unknown.id(), SCRAM_UNKNOWN);
    assert_eq!(ScramMechanism::Sha256.id(), SCRAM_SHA_256);
    assert_eq!(ScramMechanism::Sha512.id(), SCRAM_SHA_512);
    assert_eq!(
        ScramMechanism::from_id(SCRAM_SHA_256),
        ScramMechanism::Sha256
    );
    assert_eq!(ScramMechanism::from_id(0), ScramMechanism::Unknown);
    assert_eq!(ScramMechanism::from_id(99), ScramMechanism::Unknown);
    assert_eq!(
        ScramMechanism::from_mechanism_name("SCRAM-SHA-256"),
        ScramMechanism::Sha256
    );
    assert_eq!(
        ScramMechanism::from_mechanism_name("SCRAM_SHA_256"),
        ScramMechanism::Unknown
    );
    assert_eq!(ScramMechanism::Sha256.mechanism_name(), "SCRAM-SHA-256");
    assert_eq!(ScramMechanism::Unknown.to_string(), "UNKNOWN");
    assert_eq!(ScramMechanism::Sha256.to_string(), "SCRAM_SHA_256");
    assert_eq!(ScramMechanism::Sha512.to_string(), "SCRAM_SHA_512");
    let info = ScramCredentialInfo::new(ScramMechanism::Sha512, 8192);
    assert_eq!(info.mechanism(), ScramMechanism::Sha512);
    assert_eq!(info.iterations(), 8192);
    assert_eq!(
        info.to_string(),
        "ScramCredentialInfo{mechanism=SCRAM_SHA_512, iterations=8192}"
    );
    let described = DescribeUserScramCredentialsResult {
        user: "alice".into(),
        error_code: 0,
        error_message: None,
        credential_infos: vec![ScramCredentialInfo::new(ScramMechanism::Sha256, 4096)],
    };
    assert_eq!(
        described.to_string(),
        "UserScramCredentialsDescription{name='alice', credentialInfos=[ScramCredentialInfo{mechanism=SCRAM_SHA_256, iterations=4096}]}"
    );
}
