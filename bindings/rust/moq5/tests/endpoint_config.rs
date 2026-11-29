//! Native endpoint resolution controls that cannot select a dialable backend.

use moq5::{
    Backend, Endpoint, EndpointConfig, Error, Protocol, TLS_GROUP_SECP256R1, TLS_GROUP_X25519,
};

#[test]
fn tls_group_zero_is_invalid_before_backend_capability_checks() {
    // mvfst cannot serve WebTransport. Even if the preference were omitted,
    // this configuration would be refused before networking on every SDK.
    let config = EndpointConfig::new("https://127.0.0.1:9/moq")
        .protocol(Protocol::WebTransport)
        .backend(Backend::Mvfst);
    assert_eq!(Endpoint::connect(&config).err(), Some(Error::UNSUPPORTED));
    for group in [TLS_GROUP_X25519, TLS_GROUP_SECP256R1, 0x8001, u16::MAX] {
        assert_eq!(
            Endpoint::connect(&config.clone().preferred_tls_group(group)).err(),
            Some(Error::UNSUPPORTED)
        );
    }
    assert_eq!(
        Endpoint::connect(&config.preferred_tls_group(0)).err(),
        Some(Error::INVAL)
    );
}
