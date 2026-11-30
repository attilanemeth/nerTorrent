//! TLS trust policy shared by the tracker and web seed HTTP clients.

use std::error::Error as _;
use std::sync::{Arc, Once};

use reqwest::{Client, ClientBuilder};
use rustls::{ClientConfig, RootCertStore, crypto::CryptoProvider};

/// Build a client with platform trust, falling back to bundled Mozilla roots when the
/// platform verifier cannot initialize. The factory must reproduce the same transport
/// settings on both attempts, including the resolver, proxy and redirect policy. This
/// helper owns TLS configuration for the engine’s HTTP/1.1 transports.
pub fn build(builder: impl Fn() -> ClientBuilder) -> reqwest::Result<Client> {
    ensure_crypto_provider();
    build_with_platform(builder, ClientBuilder::build)
}

/// Installs aws-lc-rs as the process-wide rustls provider unless one is already set.
///
/// rustls picks a provider from its crate features only when exactly one of `aws-lc-rs`
/// and `ring` is enabled. A binary that links another crate enabling `ring` (the desktop
/// app's updater does) would otherwise panic on its first TLS client.
pub fn ensure_crypto_provider() {
    if CryptoProvider::get_default().is_none() {
        // Losing a race to another installer is fine: some provider is set either way.
        let _ = rustls::crypto::aws_lc_rs::default_provider().install_default();
    }
}

fn build_with_platform(
    builder: impl Fn() -> ClientBuilder,
    platform: impl FnOnce(ClientBuilder) -> reqwest::Result<Client>,
) -> reqwest::Result<Client> {
    let error = match platform(builder().tls_backend_rustls()) {
        Ok(client) => return Ok(client),
        Err(error) => error,
    };
    // reqwest wraps Verifier::new's rustls error as the source of a builder error.
    if !error.is_builder()
        || !error
            .source()
            .is_some_and(|source| source.is::<rustls::Error>())
    {
        return Err(error);
    }

    // Match reqwest's choice of crypto provider, including an embedder's installed default.
    let provider = CryptoProvider::get_default()
        .cloned()
        .unwrap_or_else(|| Arc::new(rustls::crypto::aws_lc_rs::default_provider()));
    let Ok(tls) =
        ClientConfig::builder_with_provider(provider).with_safe_default_protocol_versions()
    else {
        return Err(error);
    };
    let mut tls = tls
        .with_root_certificates(bundled_roots())
        .with_no_client_auth();
    tls.alpn_protocols = vec![b"http/1.1".to_vec()];
    let client = builder().tls_backend_preconfigured(tls).build()?;
    static WARNED: Once = Once::new();
    WARNED.call_once(|| {
        tracing::warn!("system CA store unavailable, using bundled Mozilla roots for HTTPS");
    });
    Ok(client)
}

fn bundled_roots() -> RootCertStore {
    // Copy the trust anchors intact. Name constraints may be supplied by Mozilla
    // independently of the extensions in the original root certificate.
    RootCertStore {
        roots: webpki_roots::TLS_SERVER_ROOTS.to_vec(),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use tokio::io::{AsyncReadExt, AsyncWriteExt};
    use tokio::net::TcpListener;

    fn unavailable_platform(builder: ClientBuilder) -> reqwest::Result<Client> {
        // An unusable DER root makes rustls fail during verifier initialization.
        builder
            .tls_certs_only([reqwest::Certificate::from_der(&[0])?])
            .build()
    }

    #[test]
    fn bundled_store_preserves_mozilla_constraints() {
        let bundled = webpki_roots::TLS_SERVER_ROOTS;
        assert!(
            bundled
                .iter()
                .any(|anchor| anchor.name_constraints.is_some())
        );
        assert_eq!(bundled_roots().roots, bundled);
    }

    #[test]
    fn unrelated_builder_error_does_not_retry_with_bundled_roots() {
        let builds = std::cell::Cell::new(0);
        let error = build(|| {
            builds.set(builds.get() + 1);
            Client::builder().user_agent("invalid\nheader")
        })
        .expect_err("invalid user agent");
        assert!(error.is_builder());
        assert_eq!(builds.get(), 1);
    }

    #[tokio::test]
    async fn fallback_client_preserves_https_only_policy() -> reqwest::Result<()> {
        let client = build_with_platform(
            || Client::builder().no_proxy().https_only(true),
            unavailable_platform,
        )?;
        let error = client
            .get("http://tracker.invalid/")
            .send()
            .await
            .expect_err("the caller's HTTPS-only policy must reject HTTP before DNS");
        assert!(error.is_builder());
        Ok(())
    }

    #[tokio::test]
    async fn unavailable_platform_roots_still_allow_http() -> Result<(), Box<dyn std::error::Error>>
    {
        let listener = TcpListener::bind("127.0.0.1:0").await?;
        let address = listener.local_addr()?;
        let client = build_with_platform(
            || {
                Client::builder()
                    .no_proxy()
                    .timeout(std::time::Duration::from_secs(5))
                    .resolve("tracker.invalid", address)
            },
            unavailable_platform,
        )?;
        let server = tokio::spawn(async move {
            let (mut stream, _) = listener.accept().await?;
            let mut request = [0; 1024];
            let n = stream.read(&mut request).await?;
            assert!(n > 0);
            stream
                .write_all(b"HTTP/1.1 200 OK\r\nContent-Length: 2\r\n\r\nok")
                .await
        });
        let request = client
            .get(format!("http://tracker.invalid:{}/", address.port()))
            .send();
        assert_eq!(request.await?.text().await?, "ok");
        server.await??;
        Ok(())
    }
}
