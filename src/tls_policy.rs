//! The outbound TLS policy (CS-774): X25519MLKEM768 is offered first.
//!
//! reqwest takes rustls without its default features, so `prefer-post-quantum`
//! is on only because this crate depends on rustls directly, with that feature.
//! Without it the first ClientHello carries an X25519 share, and a server that
//! wants the hybrid group (WhatsOnChain does, captured in CS-778) answers with
//! a HelloRetryRequest, costing a round trip on every new connection.

#[cfg(test)]
mod tests {
    /// What reqwest builds its client config from: no provider is installed,
    /// so it takes aws-lc-rs's default, whose groups `prefer-post-quantum`
    /// reorders. Fails if the direct rustls dependency, or its feature, goes.
    #[test]
    fn cs_774_tls_offers_x25519mlkem768_first() {
        let provider = rustls::crypto::aws_lc_rs::default_provider();
        let groups: Vec<_> = provider.kx_groups.iter().map(|g| g.name()).collect();
        assert_eq!(
            groups.first(),
            Some(&rustls::NamedGroup::X25519MLKEM768),
            "key exchange groups in offer order: {groups:?}"
        );
    }
}
