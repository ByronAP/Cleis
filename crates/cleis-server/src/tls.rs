//! TLS configuration and certificate loading.
//!
//! Provides helpers for loading PEM certificates and private keys,
//! building `rustls` configurations for both the TCP and QUIC listeners.

use serde::Deserialize;
use std::path::PathBuf;
use std::sync::Arc;
use tracing::{info, warn};

/// TLS configuration for all server listeners.
///
/// TLS is **always enabled**. If no certificate/key files are provided,
/// a self-signed certificate is automatically generated at startup.
/// This ensures all connections (TCP, QUIC, gRPC) are encrypted.
#[derive(Debug, Clone, Deserialize, Default)]
pub struct TlsConfig {
    /// Path to the PEM-encoded TLS certificate. If empty, a self-signed cert is generated.
    #[serde(default)]
    pub cert_file: String,
    /// Path to the PEM-encoded TLS private key. If empty, a self-signed key is generated.
    #[serde(default)]
    pub key_file: String,
    /// Optional CA file for mutual TLS (client certificate verification).
    #[serde(default)]
    pub ca_file: String,
}

impl TlsConfig {
    /// Load or generate a rustls ServerConfig.
    ///
    /// If `cert_file` and `key_file` are provided, loads them from disk.
    /// Otherwise, generates a self-signed certificate for localhost.
    ///
    /// TLS is **mandatory** — this function always returns a valid config
    /// or an error describing why cert loading failed.
    pub fn load_server_config(
        &self,
    ) -> Result<Arc<rustls::ServerConfig>, Box<dyn std::error::Error>> {
        let (certs, key) = if self.cert_file.is_empty() || self.key_file.is_empty() {
            // No cert/key provided — generate self-signed
            info!("No TLS cert/key configured — generating self-signed certificate");
            generate_self_signed_cert()?
        } else {
            // Load from disk
            let cert_path = PathBuf::from(&self.cert_file);
            let key_path = PathBuf::from(&self.key_file);
            let certs = load_certs(&cert_path)
                .map_err(|e| format!("failed to load TLS cert '{}': {}", self.cert_file, e))?;
            let key = load_key(&key_path)
                .map_err(|e| format!("failed to load TLS key '{}': {}", self.key_file, e))?;
            (certs, key)
        };

        let mut config = if self.ca_file.is_empty() {
            rustls::ServerConfig::builder()
                .with_no_client_auth()
                .with_single_cert(certs, key)
                .map_err(|e| format!("failed to build TLS server config: {}", e))?
        } else {
            // mTLS: require client certificates
            let ca_path = PathBuf::from(&self.ca_file);
            let ca_certs = load_certs(&ca_path)
                .map_err(|e| format!("failed to load CA cert '{}': {}", self.ca_file, e))?;
            let mut root_store = rustls::RootCertStore::empty();
            for cert in ca_certs {
                root_store
                    .add(cert)
                    .map_err(|e| format!("failed to add CA cert to root store: {}", e))?;
            }
            let verifier = rustls::server::WebPkiClientVerifier::builder(Arc::new(root_store))
                .build()
                .map_err(|e| format!("failed to build client cert verifier: {}", e))?;
            rustls::ServerConfig::builder()
                .with_client_cert_verifier(verifier)
                .with_single_cert(certs, key)
                .map_err(|e| format!("failed to build mTLS server config: {}", e))?
        };

        config.alpn_protocols = vec![b"cleisbin/1".to_vec(), b"h2".to_vec()];
        Ok(Arc::new(config))
    }
}

/// Generate a self-signed certificate for development/default use.
fn generate_self_signed_cert() -> Result<
    (
        Vec<rustls::pki_types::CertificateDer<'static>>,
        rustls::pki_types::PrivateKeyDer<'static>,
    ),
    Box<dyn std::error::Error>,
> {
    let cert =
        rcgen::generate_simple_self_signed(vec!["localhost".to_string(), "127.0.0.1".to_string()])?;

    let cert_der = rustls::pki_types::CertificateDer::from(cert.cert);
    let key_der = rustls::pki_types::PrivateKeyDer::try_from(cert.key_pair.serialize_der())
        .map_err(|e| format!("failed to convert private key: {}", e))?;

    warn!(
        "Using auto-generated self-signed TLS certificate — configure cert_file/key_file for production"
    );

    Ok((vec![cert_der], key_der))
}

/// Load PEM-encoded certificates from a file.
fn load_certs(
    path: &std::path::Path,
) -> Result<Vec<rustls::pki_types::CertificateDer<'static>>, Box<dyn std::error::Error>> {
    let cert_data = std::fs::read(path)?;
    let certs: Vec<_> = rustls_pemfile::certs(&mut &cert_data[..])
        .filter_map(|r| r.ok())
        .collect();
    if certs.is_empty() {
        return Err("no certificates found in file".into());
    }
    Ok(certs)
}

/// Load a PEM-encoded private key from a file.
fn load_key(
    path: &std::path::Path,
) -> Result<rustls::pki_types::PrivateKeyDer<'static>, Box<dyn std::error::Error>> {
    let key_data = std::fs::read(path)?;
    let key = rustls_pemfile::private_key(&mut &key_data[..])?.ok_or("no private key found")?;
    Ok(key)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_default_generates_self_signed() {
        let _ = rustls::crypto::aws_lc_rs::default_provider().install_default();
        let config = TlsConfig::default();
        // Should always return a usable config (self-signed)
        let server_config = config
            .load_server_config()
            .expect("self-signed should succeed");
        assert!(!server_config.alpn_protocols.is_empty());
    }

    #[test]
    fn test_explicit_cert_must_exist() {
        let _ = rustls::crypto::aws_lc_rs::default_provider().install_default();
        let config = TlsConfig {
            cert_file: "/nonexistent/cert.pem".to_string(),
            key_file: "/nonexistent/key.pem".to_string(),
            ca_file: String::new(),
        };
        let result = config.load_server_config();
        assert!(result.is_err());
        let err_msg = result.unwrap_err().to_string();
        assert!(
            err_msg.contains("failed to load TLS cert"),
            "unexpected error: {}",
            err_msg
        );
    }
}
