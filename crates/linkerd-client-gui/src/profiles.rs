//! 配置档存储：`profiles.json` 索引 + `profiles/<id>.toml`
//!
//! 设计要点：
//! - 文件内容就是标准 `client.toml`，索引只存显示名与最近使用时间，不污染 TOML
//! - 所有写入走「临时文件 + rename」，避免写坏
//! - 索引损坏时备份为 `.bak` 并回退空列表；索引与文件不一致时清理孤儿条目

use std::path::{Path, PathBuf};
use std::time::{SystemTime, UNIX_EPOCH};

use linkerd_config::client::ClientConfig;
use linkerd_core::{LinkerError, LinkerResult};
use serde::{Deserialize, Serialize};

/// 索引条目
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct ProfileMeta {
    pub id: String,
    pub name: String,
    /// 最近使用时间（unix 秒），用于「上次使用」排序与恢复
    #[serde(default)]
    pub last_used: Option<u64>,
}

/// `profiles.json` 根结构
#[derive(Debug, Default, Deserialize, Serialize)]
struct IndexFile {
    #[serde(default)]
    profiles: Vec<ProfileMeta>,
}

pub struct ProfileStore {
    root: PathBuf,
}

impl ProfileStore {
    pub fn new(root: impl Into<PathBuf>) -> Self {
        ProfileStore { root: root.into() }
    }

    fn index_path(&self) -> PathBuf {
        self.root.join("profiles.json")
    }

    pub fn dir(&self) -> PathBuf {
        self.root.join("profiles")
    }

    pub fn path_of(&self, id: &str) -> LinkerResult<PathBuf> {
        check_id(id)?;
        Ok(self.dir().join(format!("{id}.toml")))
    }

    /// 列表：顺带清理索引里指向已删除文件的孤儿条目
    pub fn list(&self) -> Vec<ProfileMeta> {
        let (entries, backup) = self.read_index();
        let before = entries.len();
        let kept: Vec<ProfileMeta> = entries
            .into_iter()
            .filter(|m| self.path_of(&m.id).is_ok_and(|p| p.is_file()))
            .collect();
        if kept.len() != before || backup {
            if let Err(e) = self.write_index(&kept) {
                tracing::warn!("清理孤儿配置档失败: {e}");
            }
            if kept.len() != before {
                tracing::info!("清理 {} 个孤儿配置档条目", before - kept.len());
            }
        }
        kept
    }

    pub fn load(&self, id: &str) -> LinkerResult<ClientConfig> {
        let path = self.path_of(id)?;
        if !path.is_file() {
            return Err(LinkerError::Config(format!("配置档不存在: {id}")));
        }
        ClientConfig::from_file(&path.to_string_lossy())
    }

    /// 新建配置档：校验通过后落盘并登记索引
    pub fn create(&self, name: &str, config: &ClientConfig) -> LinkerResult<ProfileMeta> {
        let id = new_id();
        let mut meta = ProfileMeta { id, name: name.trim().to_string(), last_used: None };
        self.write_profile(&meta.id, config)?;
        meta.last_used = Some(now_secs());
        let mut entries = self.list();
        entries.push(meta.clone());
        self.write_index(&entries)?;
        Ok(meta)
    }

    /// 更新已有配置档（内容 + 显示名）
    pub fn update(&self, id: &str, name: &str, config: &ClientConfig) -> LinkerResult<ProfileMeta> {
        self.write_profile(id, config)?;
        let mut entries = self.list();
        let meta = match entries.iter_mut().find(|m| m.id == id) {
            Some(meta) => {
                meta.name = name.trim().to_string();
                meta.clone()
            }
            None => {
                let meta = ProfileMeta {
                    id: id.to_string(),
                    name: name.trim().to_string(),
                    last_used: None,
                };
                entries.push(meta.clone());
                meta
            }
        };
        self.write_index(&entries)?;
        Ok(meta)
    }

    /// 导入：先用 `ClientConfig::from_file` 校验，再原样复制文本（保留用户注释与环境变量占位）
    pub fn import(&self, src: &Path) -> LinkerResult<ProfileMeta> {
        if !src.is_file() {
            return Err(LinkerError::Config(format!("文件不存在: {}", src.display())));
        }
        ClientConfig::from_file(&src.to_string_lossy())?;
        let text = std::fs::read_to_string(src).map_err(|e| LinkerError::Config(e.to_string()))?;

        let id = new_id();
        let path = self.path_of(&id)?;
        std::fs::create_dir_all(self.dir()).map_err(|e| LinkerError::Config(e.to_string()))?;
        write_atomic(&path, text.as_bytes()).map_err(|e| LinkerError::Config(e.to_string()))?;

        let name = src
            .file_stem()
            .map(|s| s.to_string_lossy().to_string())
            .unwrap_or_else(|| "导入的配置".into());
        let meta = ProfileMeta { id, name, last_used: Some(now_secs()) };
        let mut entries = self.list();
        entries.push(meta.clone());
        self.write_index(&entries)?;
        Ok(meta)
    }

    /// 导出：内容不做任何改写
    pub fn export(&self, id: &str, dest: &Path) -> LinkerResult<()> {
        let src = self.path_of(id)?;
        if !src.is_file() {
            return Err(LinkerError::Config(format!("配置档不存在: {id}")));
        }
        let text = std::fs::read_to_string(&src).map_err(|e| LinkerError::Config(e.to_string()))?;
        if let Some(parent) = dest.parent() {
            std::fs::create_dir_all(parent).map_err(|e| LinkerError::Config(e.to_string()))?;
        }
        write_atomic(dest, text.as_bytes()).map_err(|e| LinkerError::Config(e.to_string()))
    }

    pub fn delete(&self, id: &str) -> LinkerResult<()> {
        let path = self.path_of(id)?;
        if path.exists() {
            std::fs::remove_file(&path).map_err(|e| LinkerError::Config(e.to_string()))?;
        }
        let entries: Vec<ProfileMeta> = self.list().into_iter().filter(|m| m.id != id).collect();
        self.write_index(&entries)
    }

    /// 记录最近使用时间（用于恢复上次配置与排序）
    pub fn mark_used(&self, id: &str) {
        let mut entries = self.list();
        if let Some(meta) = entries.iter_mut().find(|m| m.id == id) {
            meta.last_used = Some(now_secs());
            if let Err(e) = self.write_index(&entries) {
                tracing::warn!("写入最近使用时间失败: {e}");
            }
        }
    }

    fn write_profile(&self, id: &str, config: &ClientConfig) -> LinkerResult<()> {
        config.validate()?;
        let path = self.path_of(id)?;
        if let Some(parent) = path.parent() {
            std::fs::create_dir_all(parent).map_err(|e| LinkerError::Config(e.to_string()))?;
        }
        let text = config.to_toml()?;
        write_atomic(&path, text.as_bytes()).map_err(|e| LinkerError::Config(e.to_string()))
    }

    /// 读取索引；解析失败时备份为 `.bak` 并回退空列表（返回 `true` 表示发生过备份）
    fn read_index(&self) -> (Vec<ProfileMeta>, bool) {
        let path = self.index_path();
        let text = match std::fs::read_to_string(&path) {
            Ok(text) => text,
            Err(_) => return (Vec::new(), false),
        };
        match serde_json::from_str::<IndexFile>(&text) {
            Ok(file) => (file.profiles, false),
            Err(e) => {
                tracing::warn!("profiles.json 解析失败，已备份并回退空列表: {e}");
                let backup = path.with_extension("json.bak");
                let _ = std::fs::copy(&path, &backup);
                (Vec::new(), true)
            }
        }
    }

    fn write_index(&self, entries: &[ProfileMeta]) -> LinkerResult<()> {
        if let Some(parent) = self.index_path().parent() {
            std::fs::create_dir_all(parent).map_err(|e| LinkerError::Config(e.to_string()))?;
        }
        let text = serde_json::to_vec_pretty(&IndexFile { profiles: entries.to_vec() })
            .map_err(|e| LinkerError::Config(e.to_string()))?;
        write_atomic(&self.index_path(), &text).map_err(|e| LinkerError::Config(e.to_string()))
    }
}

/// id 会成为文件名，必须限制字符集，避免前端传 `../` 越界
fn check_id(id: &str) -> LinkerResult<()> {
    if id.is_empty()
        || id.len() > 64
        || !id.bytes().all(|b| b.is_ascii_alphanumeric() || b == b'-' || b == b'_')
    {
        return Err(LinkerError::Config(format!("非法配置档 id: {id}")));
    }
    Ok(())
}

fn new_id() -> String {
    uuid::Uuid::new_v4().simple().to_string()
}

fn now_secs() -> u64 {
    SystemTime::now().duration_since(UNIX_EPOCH).map(|d| d.as_secs()).unwrap_or(0)
}

/// 临时文件 + rename；同一目录内 rename 是原子的
fn write_atomic(path: &Path, bytes: &[u8]) -> std::io::Result<()> {
    let mut tmp = path.as_os_str().to_os_string();
    tmp.push(".tmp");
    let tmp = PathBuf::from(tmp);
    std::fs::write(&tmp, bytes)?;
    std::fs::rename(&tmp, path)
}

#[cfg(test)]
mod tests {
    use super::*;
    use linkerd_config::client::{Common, ProxyItem};

    fn scratch(tag: &str) -> PathBuf {
        let dir =
            std::env::temp_dir().join(format!("linkerd-profiles-{}-{tag}", std::process::id()));
        let _ = std::fs::remove_dir_all(&dir);
        std::fs::create_dir_all(&dir).expect("create scratch");
        dir
    }

    fn sample_config() -> ClientConfig {
        ClientConfig {
            common: Common {
                server_addr: "127.0.0.1".into(),
                server_port: 7000,
                ..Common::default()
            },
            transport: Default::default(),
            proxies: vec![ProxyItem {
                name: "ssh".into(),
                proxy_type: "tcp".into(),
                local_ip: "127.0.0.1".into(),
                local_port: 22,
                remote_port: Some(6000),
                custom_domains: Vec::new(),
                secret_key: None,
                username: None,
                transport: None,
                role: linkerd_config::client::ProxyRole::Server,
            }],
        }
    }

    #[test]
    fn create_load_list_round_trip() {
        let dir = scratch("crud");
        let store = ProfileStore::new(&dir);

        let meta = store.create("家里 NAS", &sample_config()).expect("create");
        assert_eq!(store.list().len(), 1);
        assert!(store.path_of(&meta.id).expect("path").is_file());

        let loaded = store.load(&meta.id).expect("load");
        assert_eq!(loaded, sample_config());

        store.update(&meta.id, "改名后", &sample_config()).expect("update");
        let entries = store.list();
        assert_eq!(entries[0].name, "改名后");

        store.delete(&meta.id).expect("delete");
        assert!(store.list().is_empty());
        assert!(!store.path_of(&meta.id).expect("path").exists());
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn corrupted_index_falls_back_to_empty() {
        let dir = scratch("corrupt");
        std::fs::write(dir.join("profiles.json"), b"{ not json").expect("write bad index");
        let store = ProfileStore::new(&dir);

        assert!(store.list().is_empty());
        assert!(dir.join("profiles.json.bak").is_file(), "损坏索引应被备份");
        assert!(dir.join("profiles.json").is_file(), "回退后应重写合法索引");
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn orphan_entries_are_cleaned() {
        let dir = scratch("orphan");
        let store = ProfileStore::new(&dir);
        let kept = store.create("保留", &sample_config()).expect("create kept");
        let removed = store.create("被删", &sample_config()).expect("create removed");

        std::fs::remove_file(store.path_of(&removed.id).expect("path")).expect("remove toml");
        let entries = store.list();
        assert_eq!(entries.len(), 1);
        assert_eq!(entries[0].id, kept.id);

        // 索引文件也应同步落盘
        let text = std::fs::read_to_string(dir.join("profiles.json")).expect("read index");
        assert!(!text.contains(&removed.id));
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn import_rejects_invalid_toml_without_writing() {
        let dir = scratch("bad-import");
        let bad = dir.join("bad.toml");
        std::fs::write(&bad, b"[common]\nserver_port = 0\n").expect("write bad");
        let store = ProfileStore::new(&dir);

        let err = store.import(&bad).expect_err("应拒绝非法配置");
        assert!(err.to_string().contains("server_addr") || err.to_string().contains("server_port"));

        assert!(!store.dir().exists(), "校验失败时不应创建 profiles 目录");
        assert!(!dir.join("profiles.json").exists(), "校验失败时不应写索引");
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn import_export_keeps_content() {
        let dir = scratch("import-export");
        let src = dir.join("client.toml");
        let text = "# 注释保留\n[common]\nserver_addr = \"10.0.0.1\"\nserver_port = 7000\nclient_id = \"gui-client\"\n\n[[proxies]]\nname = \"web\"\ntype = \"http\"\nlocal_port = 8080\ncustom_domains = [\"a.example.com\"]\n";
        std::fs::write(&src, text).expect("write src");
        let store = ProfileStore::new(&dir);

        let meta = store.import(&src).expect("import");
        assert_eq!(meta.name, "client");

        let dest = dir.join("out/client.toml");
        store.export(&meta.id, &dest).expect("export");
        assert_eq!(std::fs::read_to_string(&dest).expect("read export"), text);
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn rejects_path_traversal_id() {
        let dir = scratch("traversal");
        let store = ProfileStore::new(&dir);
        assert!(store.load("../settings").is_err());
        assert!(store.delete("a/b").is_err());
        let _ = std::fs::remove_dir_all(&dir);
    }

    /// T15：导入仓库示例 → 改地址端口 → 保存 → 导出，导出文件要能被 CLI 原样加载
    #[test]
    fn import_example_then_export_for_cli() {
        let example =
            PathBuf::from(env!("CARGO_MANIFEST_DIR")).join("../../configs/client.toml.example");
        let dir = scratch("t15");
        let store = ProfileStore::new(&dir);

        let meta = store.import(&example).expect("导入示例配置");
        assert_eq!(meta.name, "client.toml");
        let mut cfg = store.load(&meta.id).expect("读取导入结果");
        assert_eq!(cfg.proxies.len(), 5, "示例里应有 5 个代理");
        assert_eq!(cfg.common.server_addr, "linker.example.com");

        // 等价于在表单里改「服务器地址 / 端口 / token」
        cfg.common.server_addr = "127.0.0.1".into();
        cfg.common.server_port = 17000;
        cfg.common.token = Some("devtoken".into());
        store.update(&meta.id, "E2E 导入", &cfg).expect("保存修改");

        // 导出到 target/ 下，供 CLI --dry-run 做对拍
        let out = PathBuf::from(env!("CARGO_MANIFEST_DIR")).join("../../target/m2-e2e/client.toml");
        store.export(&meta.id, &out).expect("导出配置");
        assert!(out.is_file());

        let reloaded =
            ClientConfig::from_file(&out.to_string_lossy()).expect("导出文件应可再次加载");
        assert_eq!(reloaded, cfg, "导出后字段应与表单一致");
        let _ = std::fs::remove_dir_all(&dir);
    }
}
