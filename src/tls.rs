use std::fs::File;
use std::io::BufReader;
use std::path::Path;
use std::sync::Arc;
use std::time::Duration;

use anyhow::{Context, Result};
use axum::Router;
use hyper::Request;
use hyper::body::Incoming;
use hyper_util::rt::{TokioExecutor, TokioIo};
use hyper_util::server::conn::auto::Builder as AutoBuilder;
use rustls::ServerConfig;
use rustls::pki_types::{CertificateDer, PrivateKeyDer};
use tokio::net::TcpListener;
use tokio_rustls::TlsAcceptor;
use tower_service::Service;
use tracing::warn;

/// Build a `reqwest::Client` that optionally trusts a custom PEM CA certificate.
/// Build the HTTP client every relevo component uses. It keeps reqwest's system proxy
/// support (`HTTP_PROXY`/`http_proxy` for `http://` URLs, `HTTPS_PROXY`, `ALL_PROXY` and
/// `NO_PROXY`), so a client in a sandbox reaches a worker's `client_url` through its proxy.
/// Never call `.no_proxy()` here.
pub fn build_http_client(
    connect_timeout_secs: u64,
    request_timeout_secs: Option<u64>,
    ca_cert_path: Option<&Path>,
) -> Result<reqwest::Client> {
    let mut builder = reqwest::Client::builder()
        .connect_timeout(Duration::from_secs(connect_timeout_secs.max(1)));
    if let Some(t) = request_timeout_secs {
        builder = builder.timeout(Duration::from_secs(t.max(1)));
    }
    if let Some(ca_path) = ca_cert_path {
        let pem = std::fs::read(ca_path)
            .with_context(|| format!("failed to read TLS CA cert {}", ca_path.display()))?;
        let cert = reqwest::Certificate::from_pem(&pem)
            .with_context(|| format!("failed to parse TLS CA cert {}", ca_path.display()))?;
        builder = builder.add_root_certificate(cert);
    }
    builder.build().context("failed to build HTTP client")
}

/// Load a `rustls::ServerConfig` from PEM certificate chain and private key files.
pub fn load_server_tls_config(cert_path: &Path, key_path: &Path) -> Result<Arc<ServerConfig>> {
    #[allow(deprecated)]
    let _ = rustls::crypto::ring::default_provider().install_default();

    let cert_file = File::open(cert_path)
        .with_context(|| format!("failed to open TLS cert {}", cert_path.display()))?;
    let mut cert_reader = BufReader::new(cert_file);
    let certs: Vec<CertificateDer<'static>> = rustls_pemfile::certs(&mut cert_reader)
        .collect::<std::result::Result<Vec<_>, _>>()
        .with_context(|| format!("failed to parse TLS cert {}", cert_path.display()))?;
    if certs.is_empty() {
        anyhow::bail!("no certificates found in {}", cert_path.display());
    }

    let key_file = File::open(key_path)
        .with_context(|| format!("failed to open TLS key {}", key_path.display()))?;
    let mut key_reader = BufReader::new(key_file);
    let key: PrivateKeyDer<'static> = rustls_pemfile::private_key(&mut key_reader)
        .with_context(|| format!("failed to parse TLS key {}", key_path.display()))?
        .with_context(|| format!("no private key found in {}", key_path.display()))?;

    let mut cfg = ServerConfig::builder()
        .with_no_client_auth()
        .with_single_cert(certs, key)
        .context("failed to build rustls ServerConfig")?;
    cfg.alpn_protocols = vec![b"h2".to_vec(), b"http/1.1".to_vec()];
    Ok(Arc::new(cfg))
}

/// Serve an Axum router on `listener`, enabling TLS when both `cert_path` and `key_path`
/// are provided, or serving plain HTTP otherwise.
pub async fn serve_with_optional_tls(
    listener: TcpListener,
    app: Router,
    cert_path: Option<&Path>,
    key_path: Option<&Path>,
) -> Result<()> {
    match (cert_path, key_path) {
        (Some(cert), Some(key)) => {
            let tls_cfg = load_server_tls_config(cert, key)?;
            let acceptor = TlsAcceptor::from(tls_cfg);
            loop {
                let (tcp, peer) = match listener.accept().await {
                    Ok(conn) => conn,
                    Err(err) => {
                        warn!(error = %err, "TCP accept error");
                        continue;
                    }
                };
                let acceptor = acceptor.clone();
                let app = app.clone();
                tokio::spawn(async move {
                    let tls_stream = match acceptor.accept(tcp).await {
                        Ok(s) => s,
                        Err(err) => {
                            warn!(peer = %peer, error = %err, "TLS handshake failed");
                            return;
                        }
                    };
                    let io = TokioIo::new(tls_stream);
                    let service = hyper::service::service_fn(move |req: Request<Incoming>| {
                        let mut app = app.clone();
                        async move {
                            let req = req.map(axum::body::Body::new);
                            app.call(req).await
                        }
                    });
                    if let Err(err) = AutoBuilder::new(TokioExecutor::new())
                        .serve_connection(io, service)
                        .await
                    {
                        warn!(peer = %peer, error = %err, "TLS connection error");
                    }
                });
            }
        }
        (None, None) => axum::serve(listener, app)
            .await
            .context("HTTP server exited with error"),
        _ => anyhow::bail!("both tls_cert and tls_key must be set together"),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use axum::routing::get;

    #[tokio::test]
    async fn optional_tls_serves_https_with_custom_ca() {
        let tmp = tempfile::tempdir().unwrap();
        let ca_key = tmp.path().join("ca.key");
        let ca_cert = tmp.path().join("ca.pem");
        let srv_key = tmp.path().join("srv.key");
        let srv_csr = tmp.path().join("srv.csr");
        let srv_cert = tmp.path().join("srv.pem");
        let ext_file = tmp.path().join("ext.cnf");

        // 1. Create a private CA certificate.
        let s1 = std::process::Command::new("openssl")
            .args([
                "req",
                "-x509",
                "-newkey",
                "ec",
                "-pkeyopt",
                "ec_paramgen_curve:prime256v1",
                "-keyout",
                ca_key.to_str().unwrap(),
                "-out",
                ca_cert.to_str().unwrap(),
                "-days",
                "1",
                "-nodes",
                "-subj",
                "/CN=relevo-test-ca",
                "-addext",
                "basicConstraints=critical,CA:TRUE",
                "-addext",
                "keyUsage=critical,keyCertSign,cRLSign",
            ])
            .stdout(std::process::Stdio::null())
            .stderr(std::process::Stdio::null())
            .status()
            .unwrap();
        assert!(s1.success(), "openssl CA generation failed");

        // 2. Create a server leaf certificate signed by that CA with SAN=IP:127.0.0.1.
        std::fs::write(
            &ext_file,
            "basicConstraints=critical,CA:FALSE\nkeyUsage=critical,digitalSignature\nextendedKeyUsage=serverAuth\nsubjectAltName=DNS:localhost,IP:127.0.0.1\n",
        )
        .unwrap();
        let s2 = std::process::Command::new("openssl")
            .args([
                "req",
                "-newkey",
                "ec",
                "-pkeyopt",
                "ec_paramgen_curve:prime256v1",
                "-keyout",
                srv_key.to_str().unwrap(),
                "-out",
                srv_csr.to_str().unwrap(),
                "-nodes",
                "-subj",
                "/CN=localhost",
            ])
            .stdout(std::process::Stdio::null())
            .stderr(std::process::Stdio::null())
            .status()
            .unwrap();
        assert!(s2.success(), "openssl CSR generation failed");

        let s3 = std::process::Command::new("openssl")
            .args([
                "x509",
                "-req",
                "-in",
                srv_csr.to_str().unwrap(),
                "-CA",
                ca_cert.to_str().unwrap(),
                "-CAkey",
                ca_key.to_str().unwrap(),
                "-CAcreateserial",
                "-out",
                srv_cert.to_str().unwrap(),
                "-days",
                "1",
                "-extfile",
                ext_file.to_str().unwrap(),
            ])
            .stdout(std::process::Stdio::null())
            .stderr(std::process::Stdio::null())
            .status()
            .unwrap();
        assert!(s3.success(), "openssl cert signing failed");

        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let app = Router::new().route("/health", get(|| async { "ok-tls" }));

        let c_clone = srv_cert.clone();
        let k_clone = srv_key.clone();
        let server = tokio::spawn(async move {
            let _ = serve_with_optional_tls(listener, app, Some(&c_clone), Some(&k_clone)).await;
        });

        let client = build_http_client(5, Some(5), Some(&ca_cert)).unwrap();
        let body = client
            .get(format!("https://{addr}/health"))
            .send()
            .await
            .unwrap()
            .text()
            .await
            .unwrap();
        assert_eq!(body, "ok-tls");

        server.abort();
    }
}
