//! linkerd-yamux — 多路复用封装
//!
//! 对 `yamux` crate 做薄封装，提供统一的 [`Connection`] trait，
//! 让上层代码不直接依赖 yamux 的具体类型。

pub mod connection;
pub mod stream;

pub use connection::{Connection, YamuxClientConnection, YamuxServerConnection};
pub use stream::{BoxStream, YamuxStream};
