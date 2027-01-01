use super::*;

#[test]
fn utils_host_port_match_java() {
    for protocol in ["PLAINTEXT", "SASL_PLAINTEXT", "SSL", "SASL_SSL"] {
        assert_eq!(
            get_host(&format!("{protocol}://mydomain.com:8080")),
            Some("mydomain.com")
        );
        assert_eq!(
            get_host(&format!("{protocol}://MyDomain.com:8080")),
            Some("MyDomain.com")
        );
        assert_eq!(
            get_host(&format!("{protocol}://My_Domain.com:8080")),
            Some("My_Domain.com")
        );
        assert_eq!(get_host(&format!("{protocol}://[::1]:1234")), Some("::1"));
        assert_eq!(
            get_host(&format!(
                "{protocol}://[2001:db8:85a3:8d3:1319:8a2e:370:7348]:5678"
            )),
            Some("2001:db8:85a3:8d3:1319:8a2e:370:7348")
        );
        assert_eq!(
            get_host(&format!(
                "{protocol}://[2001:DB8:85A3:8D3:1319:8A2E:370:7348]:5678"
            )),
            Some("2001:DB8:85A3:8D3:1319:8A2E:370:7348")
        );
        assert_eq!(
            get_host(&format!("{protocol}://[fe80::b1da:69ca:57f7:63d8%3]:5678")),
            Some("fe80::b1da:69ca:57f7:63d8%3")
        );
        assert_eq!(get_host(&format!("{protocol}://mydo)main.com:8080")), None);
        assert_eq!(get_host(&format!("{protocol}://mydo(main.com:8080")), None);
    }
    assert_eq!(get_host("127.0.0.1:8000"), Some("127.0.0.1"));
    assert_eq!(get_host("[::1]:1234"), Some("::1"));
    assert_eq!(get_host("ho)st:9092"), None);
    assert_eq!(get_port("127.0.0.1:8000"), Some(8000));
    assert_eq!(get_port("mydomain.com:8080"), Some(8080));
    assert_eq!(get_port("[::1]:1234"), Some(1234));
    assert_eq!(
        get_port("[2001:db8:85a3:8d3:1319:8a2e:370:7348]:5678"),
        Some(5678)
    );
    assert_eq!(get_port("[fe80::b1da:69ca:57f7:63d8%3]:5678"), Some(5678));
    assert_eq!(get_port("host:-92"), None);
    assert_eq!(get_port("host:-9-2"), None);
    assert_eq!(get_port("host:92-"), None);
    assert_eq!(get_port("host:9-2"), None);
    assert!(valid_host_pattern("127.0.0.1"));
    assert!(valid_host_pattern("mydomain.com"));
    assert!(valid_host_pattern("My_Domain.com"));
    assert!(valid_host_pattern("::1"));
    assert_eq!(format_address("127.0.0.1", 8000), "127.0.0.1:8000");
    assert_eq!(format_address("mydomain.com", 8080), "mydomain.com:8080");
    assert_eq!(format_address("::1", 1234), "[::1]:1234");
    assert_eq!(
        format_address("2001:db8:85a3:8d3:1319:8a2e:370:7348", 5678),
        "[2001:db8:85a3:8d3:1319:8a2e:370:7348]:5678"
    );
    assert_eq!(host_of("127.0.0.1:9092"), "127.0.0.1");
    assert_eq!(host_of("[::1]:9092"), "::1");
    assert_eq!(host_of("PLAINTEXT://broker.local:9093"), "broker.local");
}

#[test]
fn parse_and_validate_addresses_match_java() {
    let empty: Vec<String> = Vec::new();
    assert!(parse_and_validate_addresses(&empty)
        .unwrap_err()
        .to_string()
        .contains("no bootstrap servers"));
    let blanks = vec![String::new(), String::new()];
    assert!(parse_and_validate_addresses(&blanks)
        .unwrap_err()
        .to_string()
        .contains("No resolvable bootstrap urls given in bootstrap.servers"));
    let bad = vec!["ho)st:9092".to_string()];
    assert!(parse_and_validate_addresses(&bad)
        .unwrap_err()
        .to_string()
        .contains("Invalid url in bootstrap.servers: ho)st:9092"));
    let port = vec!["host:70000".to_string()];
    assert!(parse_and_validate_addresses(&port)
        .unwrap_err()
        .to_string()
        .contains("Invalid port in bootstrap.servers: host:70000"));
    let scheme = vec!["PLAINTEXT://127.0.0.1:9092".to_string()];
    assert_eq!(
        parse_and_validate_addresses(&scheme).unwrap(),
        vec!["127.0.0.1:9092".to_string()]
    );
    let v6 = vec!["[::1]:9092".to_string()];
    assert_eq!(
        parse_and_validate_addresses(&v6).unwrap(),
        vec!["[::1]:9092".to_string()]
    );
}
