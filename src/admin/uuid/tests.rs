use super::*;
use crate::admin::topics::TopicListing;

#[test]
fn uuid_matches_java() {
    assert_eq!(Uuid::ZERO.to_string(), "AAAAAAAAAAAAAAAAAAAAAA");
    assert_eq!(Uuid::ONE.to_string(), "AAAAAAAAAAAAAAAAAAAAAQ");
    assert_eq!(Uuid::ZERO_UUID, Uuid::ZERO);
    assert_eq!(Uuid::ONE_UUID, Uuid::ONE);
    assert_eq!(Uuid::METADATA_TOPIC_ID, Uuid::ONE);
    assert_eq!(Uuid::ZERO.most_significant_bits(), 0);
    assert_eq!(Uuid::ZERO.least_significant_bits(), 0);
    assert_eq!(Uuid::ONE.most_significant_bits(), 0);
    assert_eq!(Uuid::ONE.least_significant_bits(), 1);
    assert_eq!(
        Uuid::from_string("AAAAAAAAAAAAAAAAAAAAAA").unwrap(),
        Uuid::ZERO
    );
    assert_eq!(
        Uuid::from_string("AAAAAAAAAAAAAAAAAAAAAQ").unwrap(),
        Uuid::ONE
    );
    assert_eq!(
        Uuid::from_string("AAAAAAAAAAAAAAAAAAAAAQ==").unwrap(),
        Uuid::ONE,
        "Java fromString accepts URL-safe padding"
    );
    let invalid = Uuid::from_string("!!!!").unwrap_err();
    assert!(
        invalid
            .to_string()
            .contains("Uuid string `!!!!` is not a base64url UUID"),
        "{invalid}"
    );
    let too_long = Uuid::from_string("AAAAAAAAAAAAAAAAAAAAAAAAA").unwrap_err();
    assert!(
        too_long.to_string().contains(
            "Input string with prefix `AAAAAAAAAAAAAAAAAAAAAAAA` is too long to be decoded as a base64 UUID"
        ),
        "{too_long}"
    );
    let wrong_len = Uuid::from_string("AAAA").unwrap_err();
    assert!(
        wrong_len.to_string().contains(
            "Input string `AAAA` decoded as 3 bytes, which is not equal to the expected 16 bytes of a base64-encoded UUID"
        ),
        "{wrong_len}"
    );
    let parsed: Uuid = "AAAAAAAAAAAAAAAAAAAAAA".parse().unwrap();
    assert_eq!(parsed, Uuid::ZERO);
    assert_eq!(<[u8; 16]>::from(Uuid::ONE), Uuid::ONE.to_bytes());
    let neg = Uuid::from_parts(i64::MIN, 0);
    assert!(neg < Uuid::ZERO, "Java compareTo uses signed longs");
    let listing = TopicListing::new("t", Uuid::ONE, false);
    assert_eq!(listing.topic_id(), Uuid::ONE);
    assert_eq!(listing.name(), "t");
    assert!(!listing.is_internal());
    assert_eq!(
        listing.to_string(),
        "(name=t, topicId=AAAAAAAAAAAAAAAAAAAAAQ, internal=false)"
    );
    assert!(Uuid::RESERVED.contains(&Uuid::ZERO));
    assert!(Uuid::RESERVED.contains(&Uuid::ONE));
    assert!(Uuid::RESERVED.contains(&Uuid::METADATA_TOPIC_ID));
    let samples: Vec<Uuid> = (0..32).map(|_| Uuid::random_uuid()).collect();
    for (i, u) in samples.iter().enumerate() {
        assert_ne!(*u, Uuid::ZERO);
        assert_ne!(*u, Uuid::ONE);
        assert!(
            !u.to_string().starts_with('-'),
            "Java randomUuid skips dash-prefixed base64url"
        );
        assert_eq!(
            u.as_bytes().get(6).map(|b| b >> 4),
            Some(4),
            "Java randomUuid is RFC 4122 version 4"
        );
        assert_eq!(
            u.as_bytes().get(8).map(|b| b >> 6),
            Some(2),
            "Java randomUuid is RFC 4122 variant 2"
        );
        for (j, other) in samples.iter().enumerate() {
            if i != j {
                assert_ne!(*u, *other);
            }
        }
    }
}
