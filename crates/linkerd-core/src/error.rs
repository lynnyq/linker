use thiserror::Error;

/// Linker 统一错误类型
#[derive(Debug, Error)]
pub enum LinkerError {
    #[error("IO error: {0}")]
    Io(#[from] std::io::Error),

    #[error("Yamux error: {0}")]
    Yamux(String),

    #[error("Protocol error: {0}")]
    Protocol(String),

    #[error("Protobuf decode error: {0}")]
    Prost(#[from] prost::DecodeError),

    #[error("Protobuf encode error: {0}")]
    ProstEncode(#[from] prost::EncodeError),

    #[error("Auth error: {0}")]
    Auth(String),

    #[error("Config error: {0}")]
    Config(String),

    #[error("Proxy error: {0}")]
    Proxy(String),

    #[error("Connection error: {0}")]
    Connection(String),

    #[error("TLS error: {0}")]
    Tls(String),

    #[error("{0}")]
    Other(String),
}

pub type LinkerResult<T> = Result<T, LinkerError>;
