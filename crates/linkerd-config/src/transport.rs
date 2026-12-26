//! 传输层配置 —— `[common] transport` + `[transport.udp]` 子表
//!
//! 默认 `transport = "tcp"`，UDP 为显式开关；`tcp` 模式下忽略 `[transport.udp]`。

use linkerd_core::{LinkerError, LinkerResult};
use serde::{Deserialize, Serialize};

/// 隧道传输方式
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Deserialize, Serialize, Default)]
#[serde(rename_all = "lowercase")]
pub enum TransportMode {
    /// 现有 TCP 隧道（默认）
    #[default]
    Tcp,
    /// UDP 可靠传输（高丢包链路）
    Udp,
}

impl TransportMode {
    pub fn as_str(self) -> &'static str {
        match self {
            TransportMode::Tcp => "tcp",
            TransportMode::Udp => "udp",
        }
    }
}

/// 根级 `[transport]` 表
#[derive(Debug, Clone, PartialEq, Deserialize, Serialize, Default)]
pub struct TransportSection {
    #[serde(default)]
    pub udp: UdpOptions,
}

impl TransportSection {
    /// 序列化时用它跳过整个 `[transport]` 表，避免生成空键
    pub fn is_default(&self) -> bool {
        *self == TransportSection::default()
    }
}

/// `[transport.udp]`
#[derive(Debug, Clone, PartialEq, Deserialize, Serialize)]
pub struct UdpOptions {
    #[serde(default = "default_mtu")]
    pub mtu: u16,
    #[serde(default = "default_window")]
    pub window: u32,
    #[serde(default = "default_keepalive_ms")]
    pub keepalive_ms: u64,
    #[serde(default = "default_handshake_timeout_ms")]
    pub handshake_timeout_ms: u64,
    /// UDP 握手失败时自动回退 TCP
    #[serde(default = "default_true")]
    pub fallback_to_tcp: bool,
    #[serde(default)]
    pub fec: FecOptions,
    #[serde(default)]
    pub pacing: PacingOptions,
}

/// `[transport.udp.fec]`
#[derive(Debug, Clone, PartialEq, Deserialize, Serialize)]
pub struct FecOptions {
    #[serde(default)]
    pub enabled: bool,
    #[serde(default = "default_data_shards")]
    pub data_shards: u8,
    #[serde(default = "default_parity_shards")]
    pub parity_shards: u8,
    /// 按实测丢包率自适应冗余比
    #[serde(default = "default_true")]
    pub adaptive: bool,
}

/// `[transport.udp.pacing]`
#[derive(Debug, Clone, PartialEq, Deserialize, Serialize)]
pub struct PacingOptions {
    #[serde(default)]
    pub enabled: bool,
    #[serde(default = "default_max_rate_mbps")]
    pub max_rate_mbps: u32,
    #[serde(default = "default_gain")]
    pub gain: f64,
}

fn default_mtu() -> u16 {
    1200
}
fn default_window() -> u32 {
    4 * 1024 * 1024
}
fn default_keepalive_ms() -> u64 {
    15_000
}
fn default_handshake_timeout_ms() -> u64 {
    5_000
}
fn default_true() -> bool {
    true
}
fn default_data_shards() -> u8 {
    8
}
fn default_parity_shards() -> u8 {
    2
}
fn default_max_rate_mbps() -> u32 {
    100
}
fn default_gain() -> f64 {
    1.25
}

impl Default for UdpOptions {
    fn default() -> Self {
        UdpOptions {
            mtu: default_mtu(),
            window: default_window(),
            keepalive_ms: default_keepalive_ms(),
            handshake_timeout_ms: default_handshake_timeout_ms(),
            fallback_to_tcp: true,
            fec: FecOptions::default(),
            pacing: PacingOptions::default(),
        }
    }
}

impl Default for FecOptions {
    fn default() -> Self {
        FecOptions {
            enabled: false,
            data_shards: default_data_shards(),
            parity_shards: default_parity_shards(),
            adaptive: true,
        }
    }
}

impl Default for PacingOptions {
    fn default() -> Self {
        PacingOptions {
            enabled: false,
            max_rate_mbps: default_max_rate_mbps(),
            gain: default_gain(),
        }
    }
}

impl UdpOptions {
    pub fn validate(&self) -> LinkerResult<()> {
        if !(576..=1500).contains(&self.mtu) {
            return Err(LinkerError::Config(format!(
                "transport.udp.mtu out of range 576..=1500: {}",
                self.mtu
            )));
        }
        if (self.window as usize) < 64 * 1024 {
            return Err(LinkerError::Config(format!(
                "transport.udp.window too small (min 65536): {}",
                self.window
            )));
        }
        if self.fec.data_shards == 0 || self.fec.parity_shards >= self.fec.data_shards {
            return Err(LinkerError::Config(format!(
                "transport.udp.fec requires parity_shards < data_shards (got {}/{})",
                self.fec.parity_shards, self.fec.data_shards
            )));
        }
        if !self.pacing.enabled {
            return Ok(());
        }
        if self.pacing.max_rate_mbps == 0 {
            return Err(LinkerError::Config(
                "transport.udp.pacing.max_rate_mbps must be > 0".into(),
            ));
        }
        if self.pacing.gain <= 0.0 {
            return Err(LinkerError::Config("transport.udp.pacing.gain must be > 0".into()));
        }
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_defaults() {
        let o = UdpOptions::default();
        assert_eq!(o.mtu, 1200);
        assert_eq!(o.window, 4 * 1024 * 1024);
        assert!(o.fallback_to_tcp);
        assert!(!o.fec.enabled);
        assert!(!o.pacing.enabled);
        o.validate().expect("defaults valid");
    }

    #[test]
    fn test_parse_mode() {
        #[derive(Deserialize)]
        struct ModeDoc {
            transport: TransportMode,
        }
        let doc: ModeDoc = toml::from_str("transport = \"udp\"").expect("parse mode");
        assert_eq!(doc.transport, TransportMode::Udp);
        let doc: ModeDoc = toml::from_str("transport = \"tcp\"").expect("parse mode");
        assert_eq!(doc.transport, TransportMode::Tcp);
        assert!(toml::from_str::<ModeDoc>("transport = \"quic\"").is_err());
    }

    #[test]
    fn test_parse_from_toml() {
        #[derive(Deserialize)]
        struct Root {
            #[serde(default)]
            transport: TransportSection,
        }
        let doc = r#"
[transport.udp]
mtu = 1400
window = 1048576

[transport.udp.fec]
enabled = true
data_shards = 10
parity_shards = 3

[transport.udp.pacing]
enabled = true
max_rate_mbps = 20
gain = 1.5
"#;
        let root: Root = toml::from_str(doc).expect("parse");
        assert_eq!(root.transport.udp.mtu, 1400);
        assert_eq!(root.transport.udp.fec.data_shards, 10);
        assert!((root.transport.udp.pacing.gain - 1.5).abs() < f64::EPSILON);
        root.transport.udp.validate().expect("valid");
    }

    #[test]
    fn test_invalid_fec_ratio() {
        let mut o = UdpOptions::default();
        o.fec.parity_shards = 8;
        assert!(o.validate().is_err());
    }
}
