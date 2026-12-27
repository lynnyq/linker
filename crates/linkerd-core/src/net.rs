//! 网络地址判定 —— CIDR 解析 + 特殊地址分类
//!
//! 供 SOCKS 出站策略使用：默认策略要挡住回环 / 私网 / 链路本地 / 组播 / 保留地址。

use std::net::{IpAddr, Ipv4Addr, Ipv6Addr};

/// 简单的 CIDR 表示（只保留前缀长度，不依赖第三方 crate）
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Cidr {
    pub addr: IpAddr,
    pub prefix: u8,
}

impl Cidr {
    /// 判断某个地址是否落在本网段内
    pub fn contains(&self, ip: IpAddr) -> bool {
        match (self.addr, ip) {
            (IpAddr::V4(net), IpAddr::V4(ip)) => {
                let mask = if self.prefix == 0 { 0 } else { u32::MAX << (32 - self.prefix as u32) };
                u32::from(net) & mask == u32::from(ip) & mask
            }
            (IpAddr::V6(net), IpAddr::V6(ip)) => {
                let mask =
                    if self.prefix == 0 { 0u128 } else { u128::MAX << (128 - self.prefix as u32) };
                u128::from(net) & mask == u128::from(ip) & mask
            }
            _ => false,
        }
    }
}

/// 解析 `1.2.3.0/24` / `::1/128` / 裸地址（等价于 /32 或 /128）
pub fn parse_cidr(text: &str) -> Result<Cidr, String> {
    let text = text.trim();
    let (addr_str, prefix_str) = match text.split_once('/') {
        Some((a, p)) => (a, Some(p)),
        None => (text, None),
    };
    let addr: IpAddr =
        addr_str.parse().map_err(|e| format!("invalid address '{addr_str}': {e}"))?;
    let max = if addr.is_ipv4() { 32 } else { 128 };
    let prefix = match prefix_str {
        Some(p) => p.parse::<u8>().map_err(|e| format!("invalid prefix '{p}': {e}"))?,
        None => max,
    };
    if prefix > max {
        return Err(format!("prefix /{prefix} out of range for {addr}"));
    }
    Ok(Cidr { addr, prefix })
}

/// 该地址是否属于“不应被代理访问”的特殊网段
pub fn is_private_or_special(ip: IpAddr) -> bool {
    match ip {
        IpAddr::V4(v4) => is_private_v4(v4),
        IpAddr::V6(v6) => is_private_v6(v6),
    }
}

fn is_private_v4(ip: Ipv4Addr) -> bool {
    let o = ip.octets();
    ip.is_loopback()
        || ip.is_private()
        || ip.is_link_local()
        || ip.is_broadcast()
        || ip.is_multicast()
        || ip.is_unspecified()
        || ip.is_documentation()
        // 100.64.0.0/10 CGNAT
        || (o[0] == 100 && (64..128).contains(&o[1]))
        // 0.0.0.0/8
        || o[0] == 0
        // 198.18.0.0/15 benchmarking
        || (o[0] == 198 && (o[1] == 18 || o[1] == 19))
        // 240.0.0.0/4 reserved
        || o[0] >= 240
}

fn is_private_v6(ip: Ipv6Addr) -> bool {
    if ip.is_loopback() || ip.is_unspecified() || ip.is_multicast() {
        return true;
    }
    let seg = ip.segments();
    // fc00::/7 unique local
    (seg[0] & 0xfe00) == 0xfc00
        // fe80::/10 link local
        || (seg[0] & 0xffc0) == 0xfe80
        // IPv4-mapped: 按 IPv4 规则判断
        || ip.to_ipv4_mapped().is_some_and(is_private_v4)
}

/// SOCKS 出站访问策略
#[derive(Debug, Clone, Default)]
pub struct EgressPolicy {
    /// 拒绝 loopback / 私网 / 链路本地 / 组播 / 保留地址
    pub deny_private: bool,
    /// 白名单（命中则无视 deny_private）
    pub allowed: Vec<Cidr>,
}

impl EgressPolicy {
    pub fn new(deny_private: bool, allowed_cidrs: &[String]) -> Result<Self, String> {
        let mut allowed = Vec::with_capacity(allowed_cidrs.len());
        for c in allowed_cidrs {
            allowed.push(parse_cidr(c)?);
        }
        Ok(EgressPolicy { deny_private, allowed })
    }

    /// 判断一个 IP 目标是否允许代理
    pub fn allows(&self, ip: IpAddr) -> bool {
        if self.allowed.iter().any(|c| c.contains(ip)) {
            return true;
        }
        if !self.deny_private {
            return true;
        }
        !is_private_or_special(ip)
    }

    /// 域名目标：无法在客户端解析前判断，交给服务端解析后再校验
    pub fn allows_host(&self, host: &str) -> bool {
        match host.parse::<IpAddr>() {
            Ok(ip) => self.allows(ip),
            Err(_) => true,
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn parses_ipv4_cidr_and_matches() {
        let c = parse_cidr("10.0.0.0/8").unwrap();
        assert!(c.contains("10.1.2.3".parse().unwrap()));
        assert!(!c.contains("11.1.2.3".parse().unwrap()));
    }

    #[test]
    fn parses_ipv6_cidr_and_matches() {
        let c = parse_cidr("2001:db8::/32").unwrap();
        assert!(c.contains("2001:db8::1".parse().unwrap()));
        assert!(!c.contains("2001:db9::1".parse().unwrap()));
    }

    #[test]
    fn rejects_bad_cidr() {
        assert!(parse_cidr("10.0.0.0/33").is_err());
        assert!(parse_cidr("not-an-ip").is_err());
    }

    #[test]
    fn denies_private_targets_by_default() {
        let p = EgressPolicy::new(true, &[]).unwrap();
        assert!(!p.allows("127.0.0.1".parse().unwrap()));
        assert!(!p.allows("192.168.1.1".parse().unwrap()));
        assert!(!p.allows("169.254.1.1".parse().unwrap()));
        assert!(!p.allows("::1".parse().unwrap()));
        assert!(p.allows("1.1.1.1".parse().unwrap()));
    }

    #[test]
    fn whitelist_overrides_deny() {
        let p = EgressPolicy::new(true, &["192.168.1.0/24".to_string()]).unwrap();
        assert!(p.allows("192.168.1.10".parse().unwrap()));
        assert!(!p.allows("192.168.2.10".parse().unwrap()));
    }
}
