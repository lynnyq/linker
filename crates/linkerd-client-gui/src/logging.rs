//! 日志层：内存环形缓冲（2000 行）+ 5 MB 轮转落盘 + 向前端推送
//!
//! GUI 不调用 `linkerd_core::init_logging()`（内部用 `.init()`），
//! 这里自行组装 `fmt::layer()`（终端）+ `RingBufferLayer`（界面/文件）。

use std::collections::VecDeque;
use std::fs::{File, OpenOptions};
use std::io::Write;
use std::path::PathBuf;
use std::sync::{Arc, Mutex};

use serde::Serialize;
use tauri::{AppHandle, Emitter};
use tracing::field::{Field, Visit};
use tracing::{Event, Subscriber};
use tracing_subscriber::layer::{Context, Layer};

/// 界面可回溯的最大行数
const MAX_LINES: usize = 2000;
/// 单文件上限，超出后 app.log → app.log.1（只保留 1 份）
const MAX_FILE_BYTES: u64 = 5 * 1024 * 1024;

/// 一行日志：`seq` 单调递增，前端据此增量拉取
#[derive(Debug, Clone, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct LogLine {
    pub seq: u64,
    pub ts_ms: u64,
    pub level: String,
    pub target: String,
    pub message: String,
}

#[derive(Clone)]
pub struct LogBuffer {
    inner: Arc<Inner>,
}

struct Inner {
    path: PathBuf,
    state: Mutex<BufferState>,
    app: Mutex<Option<AppHandle>>,
}

struct BufferState {
    lines: VecDeque<LogLine>,
    seq: u64,
    file: Option<File>,
    written: u64,
}

impl LogBuffer {
    pub fn new(path: PathBuf) -> Self {
        LogBuffer {
            inner: Arc::new(Inner {
                path,
                state: Mutex::new(BufferState {
                    lines: VecDeque::new(),
                    seq: 0,
                    file: None,
                    written: 0,
                }),
                app: Mutex::new(None),
            }),
        }
    }

    /// 拿到 AppHandle 后接上事件推送（此前只写内存与文件）
    pub fn attach(&self, app: AppHandle) {
        *self.inner.app.lock().expect("log app handle mutex") = Some(app);
    }

    /// 写一行：先进环形缓冲与文件，再推送 `log://line`
    pub fn push(&self, level: &str, target: &str, message: String) {
        let line = {
            let mut state = self.inner.state.lock().expect("log state mutex");
            let seq = state.seq + 1;
            state.seq = seq;
            let line = LogLine {
                seq,
                ts_ms: now_ms(),
                level: level.to_ascii_lowercase(),
                target: target.to_string(),
                message,
            };
            state.lines.push_back(line.clone());
            while state.lines.len() > MAX_LINES {
                state.lines.pop_front();
            }
            self.inner.write_file(&mut state, &line);
            line
        };

        let app = self.inner.app.lock().expect("log app handle mutex").clone();
        if let Some(app) = app {
            let _ = app.emit("log://line", &line);
        }
    }

    /// 取 seq > since 的行
    pub fn tail(&self, since: u64) -> Vec<LogLine> {
        let state = self.inner.state.lock().expect("log state mutex");
        state.lines.iter().filter(|l| l.seq > since).cloned().collect()
    }

    /// 清空内存缓冲（磁盘日志保留，便于事后排查）
    pub fn clear(&self) {
        let mut state = self.inner.state.lock().expect("log state mutex");
        state.lines.clear();
    }
}

impl Inner {
    fn write_file(&self, state: &mut BufferState, line: &LogLine) {
        let text = format!(
            "{} {:<5} {}: {}\n",
            line.ts_ms,
            line.level.to_ascii_uppercase(),
            line.target,
            line.message
        );
        let len = text.len() as u64;
        if state.file.is_some() && state.written + len > MAX_FILE_BYTES {
            self.rotate(state);
        }
        if state.file.is_none() {
            match OpenOptions::new().create(true).append(true).open(&self.path) {
                Ok(file) => {
                    state.written = file.metadata().map(|m| m.len()).unwrap_or(0);
                    state.file = Some(file);
                }
                Err(e) => {
                    eprintln!("open log file failed: {e}");
                    return;
                }
            }
        }
        if let Some(file) = state.file.as_mut() {
            if file.write_all(text.as_bytes()).is_ok() {
                state.written += len;
            }
        }
    }

    fn rotate(&self, state: &mut BufferState) {
        state.file = None;
        let backup = self.path.with_extension("log.1");
        let _ = std::fs::remove_file(&backup);
        let _ = std::fs::rename(&self.path, &backup);
        state.written = 0;
    }
}

/// 把 tracing 事件写进 LogBuffer 的 Layer
struct RingBufferLayer {
    buffer: LogBuffer,
}

impl<S: Subscriber> Layer<S> for RingBufferLayer {
    fn on_event(&self, event: &Event<'_>, _ctx: Context<'_, S>) {
        let mut visitor = FieldVisitor::default();
        event.record(&mut visitor);
        let mut message = visitor.message;
        if !visitor.extra.is_empty() {
            if !message.is_empty() {
                message.push(' ');
            }
            message.push_str(&visitor.extra.join(" "));
        }
        self.buffer.push(event.metadata().level().as_str(), event.metadata().target(), message);
    }
}

#[derive(Default)]
struct FieldVisitor {
    message: String,
    extra: Vec<String>,
}

impl Visit for FieldVisitor {
    fn record_str(&mut self, field: &Field, value: &str) {
        if field.name() == "message" {
            self.message.push_str(value);
        } else {
            self.extra.push(format!("{}={}", field.name(), value));
        }
    }

    fn record_debug(&mut self, field: &Field, value: &dyn std::fmt::Debug) {
        if field.name() == "message" {
            self.message.push_str(&format!("{value:?}"));
        } else {
            self.extra.push(format!("{}={value:?}", field.name()));
        }
    }
}

/// 安装全局 subscriber：终端 + 内存/文件
pub fn init(buffer: LogBuffer) -> Result<(), Box<dyn std::error::Error>> {
    use tracing_subscriber::layer::SubscriberExt;
    use tracing_subscriber::util::SubscriberInitExt;

    // 默认 info；本项目 crate 开到 debug，窗口库的 TRACE 噪音压到 warn
    let filter = tracing_subscriber::EnvFilter::try_from_default_env().unwrap_or_else(|_| {
        tracing_subscriber::EnvFilter::new(
            "info,linkerd_client=debug,linkerd_client_gui=debug,tao=warn,wry=warn,muda=warn",
        )
    });

    let fmt_layer = tracing_subscriber::fmt::layer().with_target(false);
    tracing_subscriber::registry()
        .with(filter)
        .with(fmt_layer)
        .with(RingBufferLayer { buffer })
        .try_init()?;
    Ok(())
}

fn now_ms() -> u64 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map(|d| d.as_millis() as u64)
        .unwrap_or(0)
}
