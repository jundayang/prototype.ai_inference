use axum_server::tls_rustls::RustlsConfig;
use rustls::{RootCertStore, server::WebPkiClientVerifier};
use std::{io::BufReader, sync::Arc};

// Ring is deliberately retained for this prototype; post-quantum TLS is not required.
#[allow(deprecated)]
fn provider() -> Arc<rustls::crypto::CryptoProvider> {
    Arc::new(rustls::crypto::ring::default_provider())
}
pub fn install_provider() {
    let _ = (*provider()).clone().install_default();
}
pub async fn server(
    cert: &str,
    key: &str,
    client_ca: Option<&str>,
) -> anyhow::Result<RustlsConfig> {
    install_provider();
    let certs = rustls_pemfile::certs(&mut BufReader::new(std::fs::File::open(cert)?))
        .collect::<Result<Vec<_>, _>>()?;
    let key = rustls_pemfile::private_key(&mut BufReader::new(std::fs::File::open(key)?))?
        .ok_or_else(|| anyhow::anyhow!("missing key"))?;
    let builder = rustls::ServerConfig::builder_with_provider(provider())
        .with_protocol_versions(&[&rustls::version::TLS13])?;
    let mut config = if let Some(ca) = client_ca {
        let mut roots = RootCertStore::empty();
        for cert in rustls_pemfile::certs(&mut BufReader::new(std::fs::File::open(ca)?)) {
            roots.add(cert?)?;
        }
        builder
            .with_client_cert_verifier(
                WebPkiClientVerifier::builder_with_provider(Arc::new(roots), provider()).build()?,
            )
            .with_single_cert(certs, key)?
    } else {
        builder.with_no_client_auth().with_single_cert(certs, key)?
    };
    config.alpn_protocols = vec![b"h2".to_vec(), b"http/1.1".to_vec()];
    Ok(RustlsConfig::from_config(Arc::new(config)))
}
