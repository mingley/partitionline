use super::*;

#[test]
fn client_tls_config_does_not_install_global_crypto_provider() {
    let before = rustls::crypto::CryptoProvider::get_default().is_some();
    let config = build_client_tls_config(&TlsConfig::default()).unwrap();
    let after = rustls::crypto::CryptoProvider::get_default().is_some();
    assert!(!config.alpn_protocols.iter().any(|p| p.is_empty()));
    if !before {
        assert!(
            !after,
            "building a client TLS config must not install a process-global CryptoProvider"
        );
    }
}
