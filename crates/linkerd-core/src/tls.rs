//! TLS 支持 — rustls 0.23 封装
//!
//! Server: build_acceptor() → Arc<TlsAcceptor>（可选 mTLS 客户端证书校验）
//! Client: build_connector() → Arc<TlsConnector> + connect_stream()

use std::sync::Arc;

use tokio::net::TcpStream;
use tokio_rustls::client::TlsStream;

use crate::error::{LinkerError, LinkerResult};
use rustls::client::danger::{HandshakeSignatureValid, ServerCertVerified, ServerCertVerifier};
use rustls::crypto::CryptoProvider;
use rustls::pki_types::{CertificateDer, PrivateKeyDer, ServerName, UnixTime};
use rustls::server::WebPkiClientVerifier;
use rustls::{ClientConfig, DigitallySignedStruct, RootCertStore, ServerConfig, SignatureScheme};

pub type TlsAcceptor = tokio_rustls::TlsAcceptor;
pub type TlsConnector = tokio_rustls::TlsConnector;

fn default_provider() -> LinkerResult<Arc<CryptoProvider>> {
    Ok(Arc::new(rustls::crypto::aws_lc_rs::default_provider()))
}

// ---- Server TLS Acceptor ----

/// 构建服务端 acceptor
///
/// - `mtls_enable = true`：用 `ca_file` 构建 WebPkiClientVerifier，强制客户端出示证书
/// - `mtls_enable = false`：不验证客户端证书
pub fn build_acceptor(
    cert_file: &str,
    key_file: &str,
    ca_file: Option<&str>,
    mtls_enable: bool,
) -> LinkerResult<Arc<TlsAcceptor>> {
    let certs = load_pem_certs(cert_file)?;
    let key = load_pem_key(key_file)?;
    let provider = default_provider()?;

    let builder = ServerConfig::builder_with_provider(provider.clone())
        .with_safe_default_protocol_versions()
        .map_err(|e| LinkerError::Tls(e.to_string()))?;

    let builder = if mtls_enable {
        let ca = ca_file
            .ok_or_else(|| LinkerError::Tls("mtls_enable = true requires ca_file".to_string()))?;
        let mut roots = RootCertStore::empty();
        for c in load_pem_certs(ca)? {
            roots.add(c).map_err(|e| LinkerError::Tls(format!("bad CA in {ca}: {e}")))?;
        }
        let verifier =
            WebPkiClientVerifier::builder_with_provider(Arc::new(roots), provider.clone())
                .build()
                .map_err(|e| LinkerError::Tls(format!("build client verifier: {e}")))?;
        builder.with_client_cert_verifier(verifier)
    } else {
        builder.with_no_client_auth()
    };

    let config =
        builder.with_single_cert(certs, key).map_err(|e| LinkerError::Tls(e.to_string()))?;

    Ok(Arc::new(TlsAcceptor::from(Arc::new(config))))
}

// ---- Client TLS Connector ----

pub fn build_connector(
    ca_file: Option<&str>,
    insecure: bool,
    client_cert_file: Option<&str>,
    client_key_file: Option<&str>,
) -> LinkerResult<Arc<TlsConnector>> {
    let provider = default_provider()?;

    if insecure {
        // insecure = 真正跳过证书校验：使用显式 dangerous verifier，
        // 而不是"空 RootCertStore"（空信任库会让所有握手直接失败）。
        let builder = ClientConfig::builder_with_provider(provider.clone())
            .with_safe_default_protocol_versions()
            .map_err(|e| LinkerError::Tls(e.to_string()))?
            .dangerous()
            .with_custom_certificate_verifier(Arc::new(NoCertVerifier { provider }));
        let builder = with_client_auth(builder, client_cert_file, client_key_file)?;
        return Ok(Arc::new(TlsConnector::from(Arc::new(builder))));
    }

    // 信任根分两种场景：
    //  1. ca_file=None    → 加载 Mozilla 根证书（公开 CA 签发的 server 证书）
    //  2. ca_file=Some(…) → 只加载用户指定的 CA 证书（自签/私钥体系）
    let root_store = match ca_file {
        None => RootCertStore::from_iter(webpki_roots::TLS_SERVER_ROOTS.iter().cloned()),
        Some(ca) => {
            let mut s = RootCertStore::empty();
            for c in load_pem_certs(ca)? {
                s.add(c).map_err(|e| LinkerError::Tls(format!("bad CA in {ca}: {e}")))?;
            }
            s
        }
    };

    let builder = ClientConfig::builder_with_provider(provider)
        .with_safe_default_protocol_versions()
        .map_err(|e| LinkerError::Tls(e.to_string()))?
        .with_root_certificates(root_store);

    let builder = with_client_auth(builder, client_cert_file, client_key_file)?;
    Ok(Arc::new(TlsConnector::from(Arc::new(builder))))
}

fn with_client_auth(
    builder: rustls::ConfigBuilder<ClientConfig, rustls::client::WantsClientCert>,
    client_cert_file: Option<&str>,
    client_key_file: Option<&str>,
) -> LinkerResult<ClientConfig> {
    match (client_cert_file, client_key_file) {
        (Some(cf), Some(kf)) => {
            let certs = load_pem_certs(cf)?;
            let key = load_pem_key(kf)?;
            builder.with_client_auth_cert(certs, key).map_err(|e| LinkerError::Tls(e.to_string()))
        }
        (Some(_), None) | (None, Some(_)) => Err(LinkerError::Tls(
            "client cert_file and key_file must be configured together".into(),
        )),
        _ => Ok(builder.with_no_client_auth()),
    }
}

/// insecure 模式使用的证书校验器：接受任何证书，但仍用 provider 的算法校验签名结构
#[derive(Debug)]
struct NoCertVerifier {
    provider: Arc<CryptoProvider>,
}

impl ServerCertVerifier for NoCertVerifier {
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
        self.provider.signature_verification_algorithms.supported_schemes()
    }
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

#[cfg(test)]
mod tests {
    use std::io::Write;
    use std::path::PathBuf;
    use std::sync::atomic::{AtomicU32, Ordering};

    use tokio::net::{TcpListener, TcpStream};

    use super::*;

    static DIR_SEQ: AtomicU32 = AtomicU32::new(0);

    /// 临时目录（Drop 自动清理）
    struct TempDir(PathBuf);

    impl TempDir {
        fn new() -> Self {
            let n = DIR_SEQ.fetch_add(1, Ordering::Relaxed);
            let dir =
                std::env::temp_dir().join(format!("linkerd-tls-test-{}-{n}", std::process::id()));
            std::fs::create_dir_all(&dir).unwrap();
            TempDir(dir)
        }

        fn write(&self, name: &str, content: &str) -> String {
            let path = self.0.join(name);
            let mut f = std::fs::File::create(&path).unwrap();
            f.write_all(content.as_bytes()).unwrap();
            path.to_string_lossy().to_string()
        }
    }

    impl Drop for TempDir {
        fn drop(&mut self) {
            let _ = std::fs::remove_dir_all(&self.0);
        }
    }

    /// 生成自签证书，返回 (cert_pem, key_pem)
    fn self_signed(cn: &str) -> (String, String) {
        let cert = rcgen::generate_simple_self_signed(vec![cn.to_string()]).unwrap();
        (cert.cert.pem(), cert.key_pair.serialize_pem())
    }

    /// 起一个 TLS listener，接受任意多次连接并 echo 一次
    async fn spawn_tls_echo(acceptor: Arc<TlsAcceptor>) -> std::net::SocketAddr {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        tokio::spawn(async move {
            loop {
                let Ok((stream, _)) = listener.accept().await else { return };
                let acceptor = acceptor.clone();
                tokio::spawn(async move {
                    let Ok(mut tls) = acceptor.accept(stream).await else { return };
                    use tokio::io::{AsyncReadExt, AsyncWriteExt};
                    let mut buf = [0u8; 4];
                    if tls.read_exact(&mut buf).await.is_ok() {
                        let _ = tls.write_all(&buf).await;
                        let _ = tls.flush().await;
                    }
                    // 给对端一点时间读完 echo
                    tokio::time::sleep(std::time::Duration::from_millis(100)).await;
                });
            }
        });
        addr
    }

    /// 完成 TLS 握手 + 一次 echo 往返（TLS1.3 下 client 可能先"握手成功"，
    /// 真正的客户端证书校验失败要等第一次读写才暴露）
    async fn echo_round_trip(
        connector: &TlsConnector,
        addr: std::net::SocketAddr,
    ) -> Result<(), String> {
        use tokio::io::{AsyncReadExt, AsyncWriteExt};
        let tcp = TcpStream::connect(addr).await.map_err(|e| e.to_string())?;
        let mut tls =
            connect_stream(connector, "localhost", tcp).await.map_err(|e| e.to_string())?;
        tls.write_all(b"PING").await.map_err(|e| e.to_string())?;
        tls.flush().await.map_err(|e| e.to_string())?;
        let mut buf = [0u8; 4];
        tls.read_exact(&mut buf).await.map_err(|e| e.to_string())?;
        if &buf == b"PING" { Ok(()) } else { Err("unexpected echo".into()) }
    }

    #[tokio::test]
    async fn server_and_client_handshake_with_ca() {
        let dir = TempDir::new();
        let (cert, key) = self_signed("localhost");
        let cert_path = dir.write("server.pem", &cert);
        let key_path = dir.write("server.key", &key);

        let acceptor = build_acceptor(&cert_path, &key_path, None, false).unwrap();
        let addr = spawn_tls_echo(acceptor).await;

        let connector = build_connector(Some(&cert_path), false, None, None).unwrap();
        echo_round_trip(&connector, addr).await.expect("tls echo round trip failed");
    }

    #[tokio::test]
    async fn client_with_unknown_ca_fails() {
        let dir = TempDir::new();
        let (server_cert, server_key) = self_signed("localhost");
        let (other_cert, _) = self_signed("other");
        let cert_path = dir.write("server.pem", &server_cert);
        let key_path = dir.write("server.key", &server_key);
        let other_path = dir.write("other.pem", &other_cert);

        let acceptor = build_acceptor(&cert_path, &key_path, None, false).unwrap();
        let addr = spawn_tls_echo(acceptor).await;

        // 信任另一个 CA → 校验必须失败
        let connector = build_connector(Some(&other_path), false, None, None).unwrap();
        assert!(
            echo_round_trip(&connector, addr).await.is_err(),
            "unknown CA must fail verification"
        );

        // insecure 必须跳过校验并成功
        let insecure = build_connector(None, true, None, None).unwrap();
        echo_round_trip(&insecure, addr)
            .await
            .expect("insecure must skip certificate verification");
    }

    #[tokio::test]
    async fn mtls_requires_client_certificate() {
        let dir = TempDir::new();
        let (server_cert, server_key) = self_signed("localhost");
        let (client_cert, client_key) = self_signed("client");
        let server_cert_path = dir.write("server.pem", &server_cert);
        let server_key_path = dir.write("server.key", &server_key);
        let client_cert_path = dir.write("client.pem", &client_cert);
        let client_key_path = dir.write("client.key", &client_key);

        // server 用 client 证书当信任根 → 只接受这个 client
        let acceptor =
            build_acceptor(&server_cert_path, &server_key_path, Some(&client_cert_path), true)
                .unwrap();
        let addr = spawn_tls_echo(acceptor).await;

        // 不带客户端证书 → 失败（TLS1.3 下可能在首次读写时才暴露）
        let no_cert = build_connector(Some(&server_cert_path), false, None, None).unwrap();
        assert!(
            echo_round_trip(&no_cert, addr).await.is_err(),
            "mTLS must reject clients without a certificate"
        );

        // 带正确客户端证书 → 成功
        let with_cert = build_connector(
            Some(&server_cert_path),
            false,
            Some(&client_cert_path),
            Some(&client_key_path),
        )
        .unwrap();
        echo_round_trip(&with_cert, addr).await.expect("mTLS client with cert should connect");
    }

    #[test]
    fn mtls_without_ca_is_rejected() {
        let dir = TempDir::new();
        let (cert, key) = self_signed("localhost");
        let cert_path = dir.write("server.pem", &cert);
        let key_path = dir.write("server.key", &key);
        assert!(build_acceptor(&cert_path, &key_path, None, true).is_err());
    }
}
