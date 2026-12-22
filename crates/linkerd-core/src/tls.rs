//! TLS 支持 — rustls 0.23 封装
//!
//! Server: build_acceptor() → Arc<TlsAcceptor>
//! Client: build_connector() → Arc<TlsConnector> + connect_stream()

use std::sync::Arc;

use tokio::net::TcpStream;
use tokio_rustls::client::TlsStream;

use crate::error::{LinkerError, LinkerResult};
use rustls::crypto::CryptoProvider;
use rustls::pki_types::{CertificateDer, PrivateKeyDer, ServerName};
use rustls::{ClientConfig, RootCertStore, ServerConfig};

pub type TlsAcceptor = tokio_rustls::TlsAcceptor;
pub type TlsConnector = tokio_rustls::TlsConnector;

fn default_provider() -> LinkerResult<Arc<CryptoProvider>> {
    Ok(Arc::new(rustls::crypto::aws_lc_rs::default_provider()))
}

// ---- Server TLS Acceptor ----

pub fn build_acceptor(
    cert_file: &str,
    key_file: &str,
    _ca_file: Option<&str>,
    _mtls_enable: bool,
) -> LinkerResult<Arc<TlsAcceptor>> {
    let certs = load_pem_certs(cert_file)?;
    let key = load_pem_key(key_file)?;
    let provider = default_provider()?;

    let config = ServerConfig::builder_with_provider(provider)
        .with_safe_default_protocol_versions()
        .map_err(|e| LinkerError::Tls(e.to_string()))?
        .with_no_client_auth()
        .with_single_cert(certs, key)
        .map_err(|e| LinkerError::Tls(e.to_string()))?;

    Ok(Arc::new(TlsAcceptor::from(Arc::new(config))))
}

// ---- Client TLS Connector ----

pub fn build_connector(
    ca_file: Option<&str>,
    insecure: bool,
    client_cert_file: Option<&str>,
    client_key_file: Option<&str>,
) -> LinkerResult<Arc<TlsConnector>> {
    // 信任根分三种场景：
    //  1. insecure=true   → 跳过验证（RootCertStore 为空）
    //  2. ca_file=None    → 加载 Mozilla 根证书（公开 CA 签发的 server 证书）
    //  3. ca_file=Some(…) → 只加载用户指定的 CA 证书（自签/私钥体系）
    let root_store = if insecure {
        RootCertStore::empty()
    } else {
        match ca_file {
            None => {
                // 场景 2：webpki-roots（Mozilla 根）覆盖 Let's Encrypt / DigiCert / GlobalSign 等主流公开 CA
                RootCertStore::from_iter(webpki_roots::TLS_SERVER_ROOTS.iter().cloned())
            }
            Some(ca) => {
                // 场景 3：仅信任用户指定的 CA（自签/企业私钥体系），不混入公开根
                let mut s = RootCertStore::empty();
                for c in load_pem_certs(ca)? {
                    s.add(c).map_err(|e| LinkerError::Tls(e.to_string()))?;
                }
                s
            }
        }
    };

    let provider = default_provider()?;

    let builder = ClientConfig::builder_with_provider(provider)
        .with_safe_default_protocol_versions()
        .map_err(|e| LinkerError::Tls(e.to_string()))?
        .with_root_certificates(root_store);

    let builder = match (client_cert_file, client_key_file) {
        (Some(cf), Some(kf)) => {
            let certs = load_pem_certs(cf)?;
            let key = load_pem_key(kf)?;
            builder
                .with_client_auth_cert(certs, key)
                .map_err(|e| LinkerError::Tls(e.to_string()))?
        }
        _ => builder.with_no_client_auth(),
    };

    Ok(Arc::new(TlsConnector::from(Arc::new(builder))))
}

// ---- PEM 加载 ----

fn load_pem_certs(path: &str) -> LinkerResult<Vec<CertificateDer<'static>>> {
    let data =
        std::fs::read(path).map_err(|e| LinkerError::Config(format!("read cert {path}: {e}")))?;
    let mut cursor = std::io::Cursor::new(data);
    let certs = rustls_pemfile::certs(&mut cursor)
        .collect::<Result<Vec<_>, _>>()
        .map_err(|e| LinkerError::Tls(format!("parse cert {path}: {e}")))?;
    if certs.is_empty() {
        return Err(LinkerError::Tls(format!("no certs found in {path}")));
    }
    Ok(certs)
}

fn load_pem_key(path: &str) -> LinkerResult<PrivateKeyDer<'static>> {
    let data =
        std::fs::read(path).map_err(|e| LinkerError::Config(format!("read key {path}: {e}")))?;
    let mut cursor = std::io::Cursor::new(data);
    rustls_pemfile::private_key(&mut cursor)
        .map_err(|e| LinkerError::Tls(format!("parse key {path}: {e}")))?
        .ok_or_else(|| LinkerError::Tls(format!("no private key found in {path}")))
}

// ---- Client TLS connect helper ----

/// 用 connector 把 TcpStream TLS-wrap。server_addr 用于证书域名校验。
pub async fn connect_stream(
    connector: &TlsConnector,
    server_addr: &str,
    stream: TcpStream,
) -> LinkerResult<TlsStream<TcpStream>> {
    connect_stream_with(connector, server_addr, stream).await
}

/// 泛型版本：接受任意 `AsyncRead + AsyncWrite`（如 UDP 可靠流），TLS 组合方式不变。
pub async fn connect_stream_with<S>(
    connector: &TlsConnector,
    server_addr: &str,
    stream: S,
) -> LinkerResult<TlsStream<S>>
where
    S: tokio::io::AsyncRead + tokio::io::AsyncWrite + Unpin,
{
    let server_name = ServerName::try_from(server_addr.to_string())
        .map_err(|e| LinkerError::Tls(format!("invalid server name '{server_addr}': {e}")))?;
    connector.connect(server_name, stream).await.map_err(|e| LinkerError::Tls(e.to_string()))
}
