//! XTCP 相关错误

use std::fmt;

#[derive(Debug)]
pub enum XtcpError {
    SocketBind,
    StunTimeout,
    StunParse,
    Io(std::io::Error),
    Unknown,
}

impl fmt::Display for XtcpError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            XtcpError::SocketBind => write!(f, "failed to bind UDP socket"),
            XtcpError::StunTimeout => write!(f, "STUN probe timeout"),
            XtcpError::StunParse => write!(f, "failed to parse STUN response"),
            XtcpError::Io(e) => write!(f, "IO error: {e}"),
            XtcpError::Unknown => write!(f, "unknown XTCP error"),
        }
    }
}

impl std::error::Error for XtcpError {}

impl From<std::io::Error> for XtcpError {
    fn from(e: std::io::Error) -> Self {
        XtcpError::Io(e)
    }
}
