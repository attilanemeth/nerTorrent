//! The macOS TLS platform verifier with network retrieval disabled per trust evaluation.

use std::sync::Arc;

use core_foundation::date::CFDate;
use rustls::{
    CertificateError, DigitallySignedStruct, Error, OtherError, SignatureScheme,
    client::danger::{HandshakeSignatureValid, ServerCertVerified, ServerCertVerifier},
    crypto::{CryptoProvider, verify_tls12_signature, verify_tls13_signature},
    pki_types::{CertificateDer, ServerName, UnixTime},
};
use security_framework::{
    certificate::SecCertificate,
    policy::{RevocationPolicy, SecPolicy},
    secure_transport::SslProtocolSide,
    trust::SecTrust,
};

/// Reqwest's platform verifier uses the same server SSL policy and the system anchors.
/// Its API does not expose the network controls needed for a bound connection.
#[derive(Debug)]
pub(super) struct OfflinePlatformVerifier {
    provider: Arc<CryptoProvider>,
    revocation: SecPolicy,
}

impl OfflinePlatformVerifier {
    pub(super) fn new(provider: Arc<CryptoProvider>) -> Result<Self, Error> {
        let revocation = SecPolicy::create_revocation(
            RevocationPolicy::USE_ANY_METHOD_AVAILABLE | RevocationPolicy::NETWORK_ACCESS_DISABLED,
        )
        .map_err(security_error)?;
        Ok(Self {
            provider,
            revocation,
        })
    }

    fn trust(
        &self,
        certificates: &[SecCertificate],
        server_name: &ServerName<'_>,
    ) -> Result<SecTrust, Error> {
        let host = server_name.to_str();
        let host = host.strip_suffix('.').unwrap_or(&host);
        let ssl = SecPolicy::create_ssl(SslProtocolSide::SERVER, Some(host));
        let mut trust =
            SecTrust::create_with_certificates(certificates, &[ssl, self.revocation.clone()])
                .map_err(security_error)?;
        trust
            .set_network_fetch_allowed(false)
            .map_err(security_error)?;
        Ok(trust)
    }
}

impl ServerCertVerifier for OfflinePlatformVerifier {
    fn verify_server_cert(
        &self,
        end_entity: &CertificateDer<'_>,
        intermediates: &[CertificateDer<'_>],
        server_name: &ServerName<'_>,
        ocsp_response: &[u8],
        now: UnixTime,
    ) -> Result<ServerCertVerified, Error> {
        let certificates = std::iter::once(end_entity)
            .chain(intermediates)
            .map(|cert| SecCertificate::from_der(cert))
            .collect::<Result<Vec<_>, _>>()
            .map_err(|_| Error::InvalidCertificate(CertificateError::BadEncoding))?;
        let mut trust = self.trust(&certificates, server_name)?;
        // Core Foundation's epoch is 2001-01-01 UTC.
        const UNIX_TO_CF_EPOCH: f64 = 978_307_200.0;
        trust
            .set_trust_verify_date(&CFDate::new(now.as_secs() as f64 - UNIX_TO_CF_EPOCH))
            .map_err(security_error)?;
        if !ocsp_response.is_empty() {
            trust
                .set_trust_ocsp_response(std::iter::once(ocsp_response))
                .map_err(security_error)?;
        }
        trust.evaluate_with_error().map_err(|error| {
            let error = std::io::Error::other(format!("{error} ({})", error.code()));
            Error::InvalidCertificate(CertificateError::Other(OtherError(Arc::new(error))))
        })?;
        Ok(ServerCertVerified::assertion())
    }

    fn verify_tls12_signature(
        &self,
        message: &[u8],
        cert: &CertificateDer<'_>,
        dss: &DigitallySignedStruct,
    ) -> Result<HandshakeSignatureValid, Error> {
        verify_tls12_signature(
            message,
            cert,
            dss,
            &self.provider.signature_verification_algorithms,
        )
    }

    fn verify_tls13_signature(
        &self,
        message: &[u8],
        cert: &CertificateDer<'_>,
        dss: &DigitallySignedStruct,
    ) -> Result<HandshakeSignatureValid, Error> {
        verify_tls13_signature(
            message,
            cert,
            dss,
            &self.provider.signature_verification_algorithms,
        )
    }

    fn supported_verify_schemes(&self) -> Vec<SignatureScheme> {
        self.provider
            .signature_verification_algorithms
            .supported_schemes()
    }
}

fn security_error(error: security_framework::base::Error) -> Error {
    Error::Other(OtherError(Arc::new(error)))
}
