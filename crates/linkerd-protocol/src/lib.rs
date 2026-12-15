//! linkerd-protocol — 协议编解码
//!
//! 定义 server 和 client 之间通信的 Protobuf 消息，
//! 提供 encode / decode 辅助函数。

pub mod message;

pub use message::Message;
