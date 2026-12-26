//! 分组 FEC —— GF(2^8) 上的系统化 Vandermonde 纠删码。
//!
//! 每个组固定 `data_shards` 个 DATA 段（seq 连续），发送方附加 `parity_shards`
//! 个冗余包；接收方在组内丢失 ≤ `parity_shards` 且冗余包够用时无需重传即可恢复。
//!
//! 冗余包 payload 布局（8 字节）：
//! `[group_id u32][parity_idx u8][shard_len u16][reserved u8]` + 冗余数据。

use std::collections::BTreeMap;
use std::sync::LazyLock;
use std::time::{Duration, Instant};

use bytes::Bytes;

/// FEC 包 payload 里的元数据长度
pub const FEC_HDR_LEN: usize = 8;
/// 组状态最大保留时长（超过则由 ARQ 兜底）
const GROUP_TTL: Duration = Duration::from_secs(2);
/// 同时跟踪的组上限
const MAX_GROUPS: usize = 64;

// ---------------- GF(2^8) ----------------

struct Gf {
    exp: [u8; 512],
    log: [u8; 256],
}

impl Gf {
    fn new() -> Self {
        let mut exp = [0u8; 512];
        let mut log = [0u8; 256];
        let mut x: u16 = 1;
        for (i, slot) in exp.iter_mut().enumerate().take(255) {
            *slot = x as u8;
            log[x as usize] = i as u8;
            x <<= 1;
            if x & 0x100 != 0 {
                x ^= 0x11d;
            }
        }
        for i in 255..512 {
            exp[i] = exp[i - 255];
        }
        Gf { exp, log }
    }

    fn mul(&self, a: u8, b: u8) -> u8 {
        if a == 0 || b == 0 {
            return 0;
        }
        self.exp[self.log[a as usize] as usize + self.log[b as usize] as usize]
    }

    fn inv(&self, a: u8) -> u8 {
        debug_assert!(a != 0);
        self.exp[255 - self.log[a as usize] as usize]
    }

    fn pow(&self, base: u8, mut n: usize) -> u8 {
        if n == 0 {
            return 1;
        }
        n %= 255;
        self.exp[(self.log[base as usize] as usize * n) % 255]
    }
}

static GF: LazyLock<Gf> = LazyLock::new(Gf::new);

/// 系统化纠删码：数据段原样发送，冗余段由 Vandermonde 系数线性组合得到。
pub struct FecCodec {
    data_shards: usize,
    parity_shards: usize,
    /// tables[p][i] = 系数 (α^(p*i)) 的 256 字节乘法表
    tables: Vec<Vec<[u8; 256]>>,
}

impl FecCodec {
    pub fn new(data_shards: usize, parity_shards: usize) -> Self {
        let data_shards = data_shards.max(1);
        let parity_shards = parity_shards.min(8);
        let mut tables = Vec::with_capacity(parity_shards);
        for p in 1..=parity_shards {
            let mut row = Vec::with_capacity(data_shards);
            for i in 0..data_shards {
                let coef = GF.pow(2, p * i);
                let mut table = [0u8; 256];
                for (b, slot) in table.iter_mut().enumerate() {
                    *slot = GF.mul(coef, b as u8);
                }
                row.push(table);
            }
            tables.push(row);
        }
        FecCodec { data_shards, parity_shards, tables }
    }

    pub fn data_shards(&self) -> usize {
        self.data_shards
    }

    pub fn parity_shards(&self) -> usize {
        self.parity_shards
    }

    /// 生成第 `parity_idx` 个冗余段（长度 = 数据段长度 = shard_len）
    pub fn encode(&self, parity_idx: usize, shards: &[Bytes]) -> Vec<u8> {
        let shard_len = shards.iter().map(|s| s.len()).max().unwrap_or(0);
        let mut out = vec![0u8; shard_len];
        let Some(tables) = self.tables.get(parity_idx) else {
            return out;
        };
        for (i, shard) in shards.iter().enumerate() {
            let Some(table) = tables.get(i) else { continue };
            for (o, &b) in out.iter_mut().zip(shard.iter()) {
                *o ^= table[b as usize];
            }
        }
        out
    }

    /// 尝试恢复缺失的数据段：返回 (组内下标, 数据)
    pub fn recover(
        &self,
        shards: &[Option<Bytes>],
        parity: &BTreeMap<usize, Bytes>,
        shard_len: usize,
    ) -> Option<Vec<(usize, Bytes)>> {
        let missing: Vec<usize> =
            shards.iter().enumerate().filter(|(_, s)| s.is_none()).map(|(i, _)| i).collect();
        if missing.is_empty() {
            return Some(Vec::new());
        }
        if missing.len() > self.parity_shards {
            return None;
        }
        let rows: Vec<usize> = parity
            .keys()
            .copied()
            .filter(|p| *p < self.parity_shards && parity[p].len() >= shard_len)
            .take(missing.len())
            .collect();
        if rows.len() < missing.len() {
            return None;
        }

        // rhs[r] = parity_p XOR Σ(已知数据段 × 系数)
        let mut rhs: Vec<Vec<u8>> = Vec::with_capacity(rows.len());
        for &p in &rows {
            let mut v = parity.get(&p)?.to_vec();
            v.truncate(shard_len);
            for (i, shard) in shards.iter().enumerate() {
                let Some(shard) = shard else { continue };
                let table = &self.tables[p][i];
                for (o, &b) in v.iter_mut().zip(shard.iter()) {
                    *o ^= table[b as usize];
                }
            }
            rhs.push(v);
        }

        // 增广矩阵 [A | rhs]，A[r][k] = 系数
        let m = missing.len();
        let mut mat: Vec<Vec<u8>> = Vec::with_capacity(m);
        for (r, &p) in rows.iter().enumerate() {
            let mut row = vec![0u8; m + shard_len];
            for (k, &i) in missing.iter().enumerate() {
                row[k] = self.tables[p][i][1]; // mul(coef, 1) == coef
            }
            row[m..].copy_from_slice(&rhs[r]);
            mat.push(row);
        }

        // Gauss-Jordan 消元（GF(2^8)）
        for col in 0..m {
            let pivot = (col..m).find(|r| mat[*r][col] != 0)?;
            mat.swap(col, pivot);
            let inv = GF.inv(mat[col][col]);
            for v in &mut mat[col][col..] {
                *v = GF.mul(inv, *v);
            }
            for r in 0..m {
                if r == col || mat[r][col] == 0 {
                    continue;
                }
                let factor = mat[r][col];
                for j in col..m + shard_len {
                    let v = GF.mul(factor, mat[col][j]);
                    mat[r][j] ^= v;
                }
            }
        }

        let mut recovered = Vec::with_capacity(m);
        for (k, &i) in missing.iter().enumerate() {
            recovered.push((i, Bytes::copy_from_slice(&mat[k][m..])));
        }
        Some(recovered)
    }
}

// ---------------- 接收侧组管理 ----------------

struct FecGroup {
    shards: Vec<Option<Bytes>>,
    parity: BTreeMap<usize, Bytes>,
    /// 出现非整段数据（流尾部）时该组不可恢复
    broken: bool,
    created: Instant,
}

/// 接收侧 FEC 组跟踪：喂 DATA / FEC 包，产出可恢复的数据段
pub struct FecReceiver {
    codec: FecCodec,
    shard_len: usize,
    groups: BTreeMap<u64, FecGroup>,
    recovered_total: u64,
}

impl FecReceiver {
    pub fn new(data_shards: usize, parity_shards: usize, shard_len: usize) -> Self {
        FecReceiver {
            codec: FecCodec::new(data_shards, parity_shards),
            shard_len,
            groups: BTreeMap::new(),
            recovered_total: 0,
        }
    }

    pub fn data_shards(&self) -> usize {
        self.codec.data_shards()
    }

    pub fn recovered_total(&self) -> u64 {
        self.recovered_total
    }

    fn ensure_group(&mut self, group_id: u64, now: Instant) -> &mut FecGroup {
        if self.groups.len() >= MAX_GROUPS {
            if let Some(oldest) = self.groups.keys().next().copied() {
                self.groups.remove(&oldest);
            }
        }
        self.groups.entry(group_id).or_insert_with(|| FecGroup {
            shards: vec![None; self.codec.data_shards()],
            parity: BTreeMap::new(),
            broken: false,
            created: now,
        })
    }

    /// 记录一个已收到的数据段
    pub fn on_data(&mut self, seq: u64, payload: &Bytes, now: Instant) {
        let n = self.codec.data_shards();
        let shard_len = self.shard_len;
        let group_id = seq / n as u64;
        let idx = (seq % n as u64) as usize;
        let group = self.ensure_group(group_id, now);
        if payload.len() != shard_len {
            // 流尾部不足一段：该组没有冗余，交给 ARQ
            group.broken = true;
            return;
        }
        if !group.broken && group.shards[idx].is_none() {
            group.shards[idx] = Some(payload.clone());
        }
    }

    /// 记录一个冗余包，返回本次能恢复出的数据段 (seq, payload)
    pub fn on_parity(
        &mut self,
        group_id: u64,
        parity_idx: usize,
        payload: Bytes,
        now: Instant,
    ) -> Vec<(u64, Bytes)> {
        let group = self.ensure_group(group_id, now);
        group.parity.entry(parity_idx).or_insert(payload);
        self.try_recover(group_id)
    }

    /// 周期性尝试恢复超时组，并清理陈旧状态
    pub fn poll(&mut self, now: Instant) -> Vec<(u64, Bytes)> {
        let stale: Vec<u64> = self
            .groups
            .iter()
            .filter(|(_, g)| now.saturating_duration_since(g.created) > GROUP_TTL)
            .map(|(id, _)| *id)
            .collect();
        let mut out = Vec::new();
        for id in stale {
            out.extend(self.try_recover(id));
            // 恢复失败则丢弃（ARQ 已经或即将补齐）
            self.groups.remove(&id);
        }
        out
    }

    fn try_recover(&mut self, group_id: u64) -> Vec<(u64, Bytes)> {
        let Some(group) = self.groups.get(&group_id) else {
            return Vec::new();
        };
        if group.broken {
            return Vec::new();
        }
        let missing = group.shards.iter().filter(|s| s.is_none()).count();
        if missing == 0 {
            self.groups.remove(&group_id);
            return Vec::new();
        }
        if missing > group.parity.len() {
            return Vec::new();
        }
        let Some(recovered) = self.codec.recover(&group.shards, &group.parity, self.shard_len)
        else {
            return Vec::new();
        };
        self.groups.remove(&group_id);
        self.recovered_total += recovered.len() as u64;
        let n = self.codec.data_shards() as u64;
        recovered.into_iter().map(|(idx, data)| (group_id * n + idx as u64, data)).collect()
    }
}

/// 编码冗余包 payload（含 8 字节元数据）
pub fn encode_parity_payload(
    group_id: u64,
    parity_idx: usize,
    shard_len: usize,
    data: &[u8],
) -> Vec<u8> {
    let mut out = Vec::with_capacity(FEC_HDR_LEN + data.len());
    out.extend_from_slice(&(group_id as u32).to_le_bytes());
    out.push(parity_idx as u8);
    out.extend_from_slice(&(shard_len as u16).to_le_bytes());
    out.push(0);
    out.extend_from_slice(data);
    out
}

/// 解析冗余包 payload：返回 (group_id, parity_idx, shard_len, data)
pub fn decode_parity_payload(payload: &[u8]) -> Option<(u64, usize, usize, Bytes)> {
    if payload.len() < FEC_HDR_LEN {
        return None;
    }
    let group_id = u32::from_le_bytes(payload[0..4].try_into().ok()?) as u64;
    let parity_idx = payload[4] as usize;
    let shard_len = u16::from_le_bytes(payload[5..7].try_into().ok()?) as usize;
    let data = &payload[FEC_HDR_LEN..];
    if data.len() < shard_len {
        return None;
    }
    Some((group_id, parity_idx, shard_len, Bytes::copy_from_slice(&data[..shard_len])))
}

#[cfg(test)]
mod tests {
    use super::*;

    fn shard(seed: u8, len: usize) -> Bytes {
        Bytes::from((0..len).map(|i| seed.wrapping_add(i as u8)).collect::<Vec<u8>>())
    }

    #[test]
    fn test_encode_recover_single_loss() {
        let codec = FecCodec::new(8, 2);
        let shards: Vec<Bytes> = (0..8).map(|i| shard(i, 64)).collect();
        let p0 = codec.encode(0, &shards);
        let p1 = codec.encode(1, &shards);

        let mut recv: Vec<Option<Bytes>> = shards.iter().cloned().map(Some).collect();
        recv[3] = None;
        let mut parity = BTreeMap::new();
        parity.insert(0, Bytes::from(p0));
        parity.insert(1, Bytes::from(p1));

        let got = codec.recover(&recv, &parity, 64).expect("should recover");
        assert_eq!(got.len(), 1);
        assert_eq!(got[0].0, 3);
        assert_eq!(got[0].1, shards[3]);
    }

    #[test]
    fn test_encode_recover_two_losses() {
        let codec = FecCodec::new(8, 2);
        let shards: Vec<Bytes> = (0..8).map(|i| shard(i * 7, 200)).collect();
        let p0 = Bytes::from(codec.encode(0, &shards));
        let p1 = Bytes::from(codec.encode(1, &shards));

        let mut recv: Vec<Option<Bytes>> = shards.iter().cloned().map(Some).collect();
        recv[0] = None;
        recv[5] = None;
        let mut parity = BTreeMap::new();
        parity.insert(0, p0);
        parity.insert(1, p1);

        let got = codec.recover(&recv, &parity, 200).expect("should recover 2 losses");
        assert_eq!(got.len(), 2);
        let mut got = got;
        got.sort_by_key(|(i, _)| *i);
        assert_eq!(got[0], (0, shards[0].clone()));
        assert_eq!(got[1], (5, shards[5].clone()));
    }

    #[test]
    fn test_recover_three_losses_fails_with_two_parity() {
        let codec = FecCodec::new(8, 2);
        let shards: Vec<Bytes> = (0..8).map(|i| shard(i, 32)).collect();
        let mut recv: Vec<Option<Bytes>> = shards.iter().cloned().map(Some).collect();
        recv[1] = None;
        recv[3] = None;
        recv[6] = None;
        let mut parity = BTreeMap::new();
        parity.insert(0, Bytes::from(codec.encode(0, &shards)));
        parity.insert(1, Bytes::from(codec.encode(1, &shards)));
        assert!(codec.recover(&recv, &parity, 32).is_none());
    }

    #[test]
    fn test_receiver_group_recovery() {
        let shard_len = 100;
        let codec = FecCodec::new(4, 2);
        let shards: Vec<Bytes> = (0..4).map(|i| shard(i, shard_len)).collect();
        let mut rx = FecReceiver::new(4, 2, shard_len);
        let now = Instant::now();

        // seq 0..4 → group 0
        rx.on_data(0, &shards[0], now);
        rx.on_data(1, &shards[1], now);
        // 丢 seq 2
        rx.on_data(3, &shards[3], now);

        let mut recovered = Vec::new();
        for p in 0..2 {
            let payload = encode_parity_payload(0, p, shard_len, &codec.encode(p, &shards));
            let (gid, idx, len, data) = decode_parity_payload(&payload).expect("decode payload");
            assert_eq!(gid, 0);
            assert_eq!(len, shard_len);
            recovered.extend(rx.on_parity(gid, idx, data, now));
        }
        assert_eq!(recovered.len(), 1);
        assert_eq!(recovered[0].0, 2);
        assert_eq!(recovered[0].1, shards[2]);
    }

    #[test]
    fn test_receiver_partial_shard_breaks_group() {
        let mut rx = FecReceiver::new(4, 2, 100);
        let now = Instant::now();
        rx.on_data(0, &Bytes::from_static(b"short"), now);
        let codec = FecCodec::new(4, 2);
        let full: Vec<Bytes> = (0..4).map(|i| shard(i, 100)).collect();
        let payload = encode_parity_payload(0, 0, 100, &codec.encode(0, &full));
        let (gid, idx, _, data) = decode_parity_payload(&payload).expect("decode");
        assert!(rx.on_parity(gid, idx, data, now).is_empty());
    }
}
