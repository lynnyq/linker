//! 证书落库：把用户选中的 PEM 复制进配置目录
//!
//! 配置里存的是路径，直接引用用户原文件的话，源文件被移动或删除后配置就失效了。
//! 这里统一复制到 `<配置目录>/certs/`，文件名带上内容哈希，同一份文件重复选择不会产生副本。

use std::path::{Path, PathBuf};

/// 单个证书文件上限，防止误选大文件
const MAX_CERT_SIZE: u64 = 1024 * 1024;

/// 复制证书并返回落库后的绝对路径
pub fn store(config_dir: &Path, source: &Path) -> Result<PathBuf, String> {
    let meta =
        std::fs::metadata(source).map_err(|e| format!("无法读取 {}: {e}", source.display()))?;
    if !meta.is_file() {
        return Err(format!("不是文件: {}", source.display()));
    }
    if meta.len() > MAX_CERT_SIZE {
        return Err(format!("证书文件过大（{} 字节），上限 1 MiB", meta.len()));
    }

    let bytes = std::fs::read(source).map_err(|e| e.to_string())?;
    let dir = config_dir.join("certs");
    std::fs::create_dir_all(&dir).map_err(|e| e.to_string())?;

    let stem = sanitize(source.file_stem().and_then(|s| s.to_str()).unwrap_or("cert"));
    let ext = sanitize(source.extension().and_then(|s| s.to_str()).unwrap_or("pem"));
    let hash = fnv1a(&bytes, stem.as_bytes());
    let dest = dir.join(format!("{stem}-{hash:016x}.{ext}"));

    if !dest.exists() {
        // 先写临时文件再 rename，避免中途失败留下半截证书
        let tmp = dir.join(format!(".{hash:016x}.tmp"));
        std::fs::write(&tmp, &bytes).map_err(|e| e.to_string())?;
        #[cfg(unix)]
        {
            use std::os::unix::fs::PermissionsExt;
            // 私钥也走这条路径，统一按 0600 收口
            let _ = std::fs::set_permissions(&tmp, std::fs::Permissions::from_mode(0o600));
        }
        std::fs::rename(&tmp, &dest).map_err(|e| e.to_string())?;
    }
    Ok(dest)
}

/// 文件名只保留安全字符，避免奇怪文件名带出路径问题
fn sanitize(raw: &str) -> String {
    let cleaned: String = raw
        .chars()
        .map(|c| if c.is_ascii_alphanumeric() || c == '-' || c == '_' { c } else { '_' })
        .collect();
    if cleaned.is_empty() { "cert".into() } else { cleaned }
}

/// FNV-1a：只用来生成稳定的落库文件名，不用于任何安全场景
fn fnv1a(bytes: &[u8], extra: &[u8]) -> u64 {
    let mut hash: u64 = 0xcbf2_9ce4_8422_2325;
    for b in bytes.iter().chain(extra.iter()) {
        hash ^= *b as u64;
        hash = hash.wrapping_mul(0x0000_0100_0000_01b3);
    }
    hash
}

#[cfg(test)]
mod tests {
    use super::*;

    fn scratch_dir(tag: &str) -> PathBuf {
        let root = std::env::temp_dir().join(format!("linker-certs-{tag}-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&root);
        std::fs::create_dir_all(&root).expect("建临时目录");
        root
    }

    #[test]
    fn copy_survives_source_deletion() {
        let root = scratch_dir("copy");
        let config_dir = root.join("config");
        let source = root.join("ca.pem");
        std::fs::write(&source, b"-----BEGIN CERTIFICATE-----\nA\n").unwrap();

        let dest = store(&config_dir, &source).expect("落库成功");
        std::fs::remove_file(&source).unwrap();

        assert!(dest.starts_with(config_dir.join("certs")));
        assert_eq!(std::fs::read(&dest).unwrap(), b"-----BEGIN CERTIFICATE-----\nA\n");
        std::fs::remove_dir_all(&root).ok();
    }

    #[test]
    fn same_file_is_stored_once() {
        let root = scratch_dir("dedupe");
        let source = root.join("client.key");
        std::fs::write(&source, b"key").unwrap();

        let first = store(&root, &source).unwrap();
        let second = store(&root, &source).unwrap();
        assert_eq!(first, second);
        assert_eq!(std::fs::read_dir(root.join("certs")).unwrap().count(), 1);
        std::fs::remove_dir_all(&root).ok();
    }

    #[test]
    fn stored_key_is_owner_only() {
        let root = scratch_dir("mode");
        let source = root.join("client.key");
        std::fs::write(&source, b"secret").unwrap();
        let dest = store(&root, &source).unwrap();

        #[cfg(unix)]
        {
            use std::os::unix::fs::PermissionsExt;
            let mode = std::fs::metadata(&dest).unwrap().permissions().mode() & 0o777;
            assert_eq!(mode, 0o600, "私钥副本应为 0600");
        }
        std::fs::remove_dir_all(&root).ok();
    }

    #[test]
    fn missing_source_is_rejected() {
        let root = scratch_dir("missing");
        let err = store(&root, &root.join("nope.pem")).unwrap_err();
        assert!(err.contains("无法读取"), "错误信息应指明读取失败: {err}");
        std::fs::remove_dir_all(&root).ok();
    }
}
