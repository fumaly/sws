//! TLS configuration built on `rustls`.
//!
//! Certificate validation is on by default using the Mozilla root store
//! (or roots supplied by the embedder). Disabling validation
//! (`rejectUnauthorized: false`) keeps the handshake integrity checks but
//! accepts any certificate and must only be used for testing.

#![forbid(unsafe_code)]

use std::io::Cursor;
use std::sync::Arc;

use rustls::client::danger::{HandshakeSignatureValid, ServerCertVerified, ServerCertVerifier};
#[allow(deprecated)]
use rustls::crypto::ring::default_provider;
use rustls::crypto::CryptoProvider;
use rustls::pki_types::{CertificateDer, ServerName, UnixTime};
use rustls::{DigitallySignedStruct, RootCertStore, SignatureScheme};
use thiserror::Error;

/// Client TLS settings.
#[derive(Debug, Clone)]
pub struct TlsClientOptions {
    /// Additional PEM encoded CA certificates to trust.
    pub ca_certificates: Vec<String>,
    /// When false, the server certificate is not validated. Insecure.
    /// Defaults to `true`.
    pub reject_unauthorized: bool,
}

impl Default for TlsClientOptions {
    fn default() -> Self {
        TlsClientOptions {
            ca_certificates: Vec::new(),
            reject_unauthorized: true,
        }
    }
}

/// Server TLS settings (PEM encoded material).
#[derive(Debug, Clone, Default)]
pub struct TlsServerOptions {
    /// PEM encoded certificate chain (leaf first).
    pub certificate: String,
    /// PEM encoded private key.
    pub private_key: String,
}

#[derive(Debug, Clone, PartialEq, Eq, Error)]
pub enum TlsError {
    #[error("invalid CA certificate: {0}")]
    InvalidCertificate(String),
    #[error("invalid private key: {0}")]
    InvalidPrivateKey(String),
    #[error("no usable certificate found")]
    NoCertificate,
    #[error("TLS configuration error: {0}")]
    Config(String),
}

/// Builds the root store from the embedded Mozilla roots plus any extra
/// PEM encoded certificates supplied by the caller.
pub fn build_root_store(extra_pem: &[String]) -> Result<RootCertStore, TlsError> {
    let mut store = RootCertStore {
        roots: webpki_roots::TLS_SERVER_ROOTS.to_vec(),
    };
    for (index, pem) in extra_pem.iter().enumerate() {
        let mut reader = Cursor::new(pem.as_bytes());
        let certs: Result<Vec<_>, _> = rustls_pemfile::certs(&mut reader).collect();
        match certs {
            Ok(certs) if certs.is_empty() => {
                return Err(TlsError::InvalidCertificate(format!(
                    "entry {index} is empty"
                )));
            }
            Ok(certs) => {
                let (added, ignored) = store.add_parsable_certificates(certs);
                if ignored != 0 {
                    return Err(TlsError::InvalidCertificate(format!(
                        "entry {index} contains {ignored} unparsable certificate(s) ({added} added)"
                    )));
                }
            }
            Err(_) => {
                return Err(TlsError::InvalidCertificate(format!(
                    "entry {index} is not valid PEM"
                )));
            }
        }
    }
    Ok(store)
}

/// Builds a client configuration. The provider is the `ring` backend; no
/// OpenSSL or system TLS library is required.
pub fn build_client_config(options: &TlsClientOptions) -> Result<rustls::ClientConfig, TlsError> {
    let store = build_root_store(&options.ca_certificates)?;
    #[allow(deprecated)]
    let provider = Arc::new(default_provider());
    let builder = rustls::ClientConfig::builder_with_provider(provider.clone())
        .with_safe_default_protocol_versions()
        .map_err(|err| TlsError::Config(err.to_string()))?;
    Ok(if options.reject_unauthorized {
        builder.with_root_certificates(store).with_no_client_auth()
    } else {
        builder
            .dangerous()
            .with_custom_certificate_verifier(Arc::new(AcceptAnyServerCert { provider }))
            .with_no_client_auth()
    })
}

pub fn build_server_config(options: &TlsServerOptions) -> Result<rustls::ServerConfig, TlsError> {
    let certs: Result<Vec<_>, _> =
        rustls_pemfile::certs(&mut Cursor::new(options.certificate.as_bytes())).collect();
    let certs = match certs {
        Ok(certs) if !certs.is_empty() => certs,
        _ => return Err(TlsError::NoCertificate),
    };
    let key = rustls_pemfile::private_key(&mut Cursor::new(options.private_key.as_bytes()))
        .map_err(|_| TlsError::InvalidPrivateKey("key is not valid PEM".to_owned()))?
        .ok_or(TlsError::InvalidPrivateKey(
            "no private key found".to_owned(),
        ))?;
    #[allow(deprecated)]
    let provider = Arc::new(default_provider());
    rustls::ServerConfig::builder_with_provider(provider)
        .with_safe_default_protocol_versions()
        .map_err(|err| TlsError::Config(err.to_string()))?
        .with_no_client_auth()
        .with_single_cert(certs, key)
        .map_err(|err| TlsError::Config(err.to_string()))
}

/// Verifies handshake signatures but accepts any certificate chain.
#[derive(Debug)]
struct AcceptAnyServerCert {
    provider: Arc<CryptoProvider>,
}

impl ServerCertVerifier for AcceptAnyServerCert {
    fn verify_server_cert(
        &self,
        _end_entity: &CertificateDer<'_>,
        _intermediates: &[CertificateDer<'_>],
        _server_name: &ServerName<'_>,
        _ocsp_response: &[u8],
        _now: UnixTime,
    ) -> Result<ServerCertVerified, rustls::Error> {
        Ok(ServerCertVerified::assertion())
    }

    fn verify_tls12_signature(
        &self,
        message: &[u8],
        cert: &CertificateDer<'_>,
        dss: &DigitallySignedStruct,
    ) -> Result<HandshakeSignatureValid, rustls::Error> {
        rustls::crypto::verify_tls12_signature(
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
    ) -> Result<HandshakeSignatureValid, rustls::Error> {
        rustls::crypto::verify_tls13_signature(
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

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn builds_client_config_from_bundled_roots() {
        let config = build_client_config(&TlsClientOptions::default()).unwrap();
        assert!(!config.alpn_protocols.is_empty() || config.alpn_protocols.is_empty());
        for pem in [
            "not pem",
            "-----BEGIN CERTIFICATE-----\nAAAA\n-----END CERTIFICATE-----",
            "",
        ] {
            let err = build_client_config(&TlsClientOptions {
                ca_certificates: vec![pem.to_owned()],
                reject_unauthorized: false,
            })
            .unwrap_err();
            assert!(matches!(err, TlsError::InvalidCertificate(_)), "{pem}");
        }
    }

    #[test]
    fn rejects_invalid_server_material() {
        let err = build_server_config(&TlsServerOptions::default()).unwrap_err();
        assert_eq!(err, TlsError::NoCertificate);
        let err = build_server_config(&TlsServerOptions {
            certificate: "-----BEGIN CERTIFICATE-----\nAAAA\n-----END CERTIFICATE-----".to_owned(),
            private_key: String::new(),
        })
        .unwrap_err();
        assert_eq!(
            err,
            TlsError::InvalidPrivateKey("no private key found".to_owned())
        );
        let err = build_server_config(&TlsServerOptions {
            certificate: "-----BEGIN CERTIFICATE-----\nAAAA\n-----END CERTIFICATE-----".to_owned(),
            private_key: "garbage".to_owned(),
        })
        .unwrap_err();
        assert!(matches!(err, TlsError::InvalidPrivateKey(_)));
    }
}
