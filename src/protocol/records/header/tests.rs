use super::*;

#[test]
fn header_getters_match_java() {
    let h = Header::new("k", Bytes::from_static(b"v"));
    assert_eq!(h.key(), "k");
    assert_eq!(h.value(), Some(&b"v"[..]));
    let n = Header::null("n");
    assert_eq!(n.key(), "n");
    assert!(n.value().is_none());
    assert_eq!(h.to_string(), "RecordHeader(key = k, value = [118])");
    assert_eq!(n.to_string(), "RecordHeader(key = n, value = null)");
    let signed = Header::new("s", Bytes::from_static(&[0xff]));
    assert_eq!(signed.to_string(), "RecordHeader(key = s, value = [-1])");
    let many = [
        Header::new("k", Bytes::from_static(b"1")),
        Header::new("k", Bytes::from_static(b"2")),
        Header::null("empty"),
    ];
    assert_eq!(
        Header::last_in(&many, "k").and_then(Header::value),
        Some(&b"2"[..])
    );
    assert!(Header::last_in(&many, "missing").is_none());
    let keyed: Vec<_> = Header::for_key(&many, "k").map(Header::key).collect();
    assert_eq!(keyed, vec!["k", "k"]);
}
