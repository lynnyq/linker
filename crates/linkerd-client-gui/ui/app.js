// Linker 桌面客户端前端（无框架、无构建步骤）
// 职责：渲染后端派生的状态，不自行推断连接状态。

const invoke = window.__TAURI__.core.invoke;
const listen = window.__TAURI__.event.listen;

const THEME_KEY = "linker.theme"; // 仅缓存首帧，真实来源是 settings.json
const LEVEL_RANK = { trace: 0, debug: 1, info: 2, warn: 3, error: 4 };

const state = {
  settings: { theme: "system", closeToTray: true },
  status: { stage: "idle", proxies: [], totalIn: 0, totalOut: 0 },
  logs: [],
  configPath: "",
  filterLevel: "info",
  search: "",
  configDir: "",
};

const $ = (id) => document.getElementById(id);

// ---------- 主题 ----------

function systemTheme() {
  return window.matchMedia("(prefers-color-scheme: light)").matches ? "light" : "dark";
}

function applyTheme(mode) {
  const resolved = mode === "system" ? systemTheme() : mode;
  document.documentElement.dataset.theme = resolved;
  $("theme-toggle").textContent = resolved === "dark" ? "☀︎" : "☾";
  $("theme-select").value = mode;
  localStorage.setItem(THEME_KEY, mode);
}

async function setTheme(mode) {
  state.settings.theme = mode;
  applyTheme(mode);
  try {
    await invoke("update_settings", { patch: { theme: mode } });
  } catch (err) {
    console.error("保存主题失败", err);
  }
}

// ---------- 格式化 ----------

function formatBytes(n) {
  if (!n) return "0 B";
  const units = ["B", "KB", "MB", "GB", "TB"];
  let value = n;
  let i = 0;
  while (value >= 1024 && i < units.length - 1) {
    value /= 1024;
    i += 1;
  }
  return `${value.toFixed(i === 0 ? 0 : 1)} ${units[i]}`;
}

function formatTime(ms) {
  const d = new Date(ms);
  const pad = (v, w = 2) => String(v).padStart(w, "0");
  return `${pad(d.getHours())}:${pad(d.getMinutes())}:${pad(d.getSeconds())}.${pad(d.getMilliseconds(), 3)}`;
}

const STAGE_TEXT = {
  idle: "未连接",
  connecting: "连接中…",
  connected: "已连接",
  reconnecting: "重连中",
  stopping: "正在断开…",
};

// ---------- 渲染 ----------

function render() {
  const status = state.status;
  const stage = status.stage || "idle";
  const proxies = status.proxies || [];
  const registered = proxies.filter((p) => p.stage === "registered").length;

  $("state-pill").dataset.stage = stage;
  $("state-pill").textContent = STAGE_TEXT[stage] || stage;
  $("kpi-state").textContent = STAGE_TEXT[stage] || stage;
  $("kpi-proxies").textContent = `${registered} / ${proxies.length}`;
  $("kpi-in").textContent = formatBytes(status.totalIn);
  $("kpi-out").textContent = formatBytes(status.totalOut);

  const running = stage !== "idle";
  const btn = $("toggle-conn");
  btn.textContent = running ? "断开" : "连接";
  btn.disabled = stage === "stopping";
  $("load-connect").disabled = running;

  const name = state.configPath ? state.configPath.split("/").pop() : "";
  $("profile-name").textContent = name || "未选择配置";

  const banner = $("last-error");
  if (status.lastError && stage !== "connected") {
    banner.hidden = false;
    banner.textContent = status.lastError;
  } else {
    banner.hidden = true;
  }

  renderProxies(proxies);
}

function proxyStatusCell(p) {
  if (p.stage === "failed") return `<span class="tag failed" title="${p.error || ""}">失败</span>`;
  if (p.stage === "registering") return `<span class="tag registering">注册中</span>`;
  return `<span class="tag registered">正常</span>`;
}

function renderProxies(proxies) {
  const overview = $("overview-proxies");
  const table = $("proxies-table");

  if (!proxies.length) {
    overview.innerHTML = `<tr class="empty"><td colspan="5">尚无代理</td></tr>`;
    table.innerHTML = `<tr class="empty"><td colspan="7">尚无代理</td></tr>`;
    return;
  }

  overview.innerHTML = proxies
    .map(
      (p) => `<tr>
        <td>${p.name}</td>
        <td>${p.type}</td>
        <td class="mono">${p.localAddr || "—"} → ${p.remotePort ?? "—"}</td>
        <td>${proxyStatusCell(p)}</td>
        <td>${formatBytes(p.bytesIn + p.bytesOut)}</td>
      </tr>`,
    )
    .join("");

  table.innerHTML = proxies
    .map(
      (p) => `<tr>
        <td>${p.name}</td>
        <td>${p.type}</td>
        <td class="mono">${p.localAddr || "—"}</td>
        <td>${p.remotePort ?? "—"}</td>
        <td>${proxyStatusCell(p)}${p.error ? ` <span class="muted tiny">${p.error}</span>` : ""}</td>
        <td>${formatBytes(p.bytesIn)}</td>
        <td>${formatBytes(p.bytesOut)}</td>
      </tr>`,
    )
    .join("");
}

function visibleLogs() {
  const min = state.filterLevel === "all" ? -1 : LEVEL_RANK[state.filterLevel] ?? 0;
  const keyword = state.search.trim().toLowerCase();
  return state.logs.filter((line) => {
    if (min >= 0 && (LEVEL_RANK[line.level] ?? 0) < min) return false;
    if (!keyword) return true;
    return (
      line.message.toLowerCase().includes(keyword) || line.target.toLowerCase().includes(keyword)
    );
  });
}

function renderLogs() {
  const list = $("log-list");
  const lines = visibleLogs();
  list.innerHTML = lines
    .map(
      (line) => `<div class="log-line">
        <span class="log-time">${formatTime(line.tsMs)}</span>
        <span class="log-level ${line.level}">${line.level}</span>
        <span>${escapeHtml(line.message)}</span>
      </div>`,
    )
    .join("");
  if ($("log-autoscroll").checked) list.scrollTop = list.scrollHeight;
}

function escapeHtml(text) {
  return text
    .replace(/&/g, "&amp;")
    .replace(/</g, "&lt;")
    .replace(/>/g, "&gt;");
}

function appendLog(line) {
  state.logs.push(line);
  if (state.logs.length > 2000) state.logs.splice(0, state.logs.length - 2000);
  // 只在日志页可见时重绘，避免无谓的 DOM 操作
  if ($("page-logs").classList.contains("active")) renderLogs();
}

// ---------- 命令 ----------

async function connect() {
  const path = $("config-path").value.trim();
  state.configPath = path;
  $("load-connect").disabled = true;
  try {
    const status = await invoke("connect", { path: path || null });
    state.status = status;
    render();
  } catch (err) {
    $("last-error").hidden = false;
    $("last-error").textContent = String(err);
    $("load-connect").disabled = false;
  }
}

async function disconnect() {
  try {
    state.status = await invoke("disconnect");
    render();
  } catch (err) {
    $("last-error").hidden = false;
    $("last-error").textContent = String(err);
  }
}

async function refreshStatus() {
  try {
    state.status = await invoke("get_status");
    render();
  } catch (err) {
    console.error("获取状态失败", err);
  }
}

// ---------- 初始化 ----------

async function bootstrap() {
  const data = await invoke("get_bootstrap");
  state.settings = data.settings;
  state.status = data.status;
  state.logs = data.logs || [];
  state.configPath = data.configPath || "";
  state.configDir = data.configDir || "";

  $("version-label").textContent = `v${data.version}`;
  $("about-version").textContent = data.version;
  $("about-dir").textContent = state.configDir;
  $("config-path").value = state.configPath;
  $("close-to-tray").checked = !!data.settings.closeToTray;

  applyTheme(state.settings.theme || "system");
  render();
  renderLogs();
}

function bindEvents() {
  // 侧栏切换
  document.querySelectorAll(".nav-item[data-page]").forEach((btn) => {
    btn.addEventListener("click", () => {
      document.querySelectorAll(".nav-item[data-page]").forEach((b) => b.classList.remove("active"));
      document.querySelectorAll(".page").forEach((p) => p.classList.remove("active"));
      btn.classList.add("active");
      $(`page-${btn.dataset.page}`).classList.add("active");
      if (btn.dataset.page === "logs") renderLogs();
    });
  });

  $("theme-toggle").addEventListener("click", () => {
    const current = document.documentElement.dataset.theme;
    setTheme(current === "dark" ? "light" : "dark");
  });
  $("theme-select").addEventListener("change", (e) => setTheme(e.target.value));

  $("toggle-conn").addEventListener("click", () => {
    if (state.status.stage === "idle") connect();
    else disconnect();
  });
  $("load-connect").addEventListener("click", connect);

  $("close-to-tray").addEventListener("change", async (e) => {
    try {
      state.settings = await invoke("update_settings", {
        patch: { closeToTray: e.target.checked },
      });
    } catch (err) {
      console.error("保存设置失败", err);
    }
  });

  $("open-dir").addEventListener("click", () => invoke("reveal_config_dir"));

  $("log-level").addEventListener("change", (e) => {
    state.filterLevel = e.target.value;
    renderLogs();
  });
  $("log-search").addEventListener("input", (e) => {
    state.search = e.target.value;
    renderLogs();
  });
  $("log-clear").addEventListener("click", async () => {
    state.logs = [];
    renderLogs();
    await invoke("clear_logs");
  });
  $("log-copy").addEventListener("click", async () => {
    const text = visibleLogs()
      .map((l) => `${formatTime(l.tsMs)} ${l.level.toUpperCase()} ${l.target}: ${l.message}`)
      .join("\n");
    await navigator.clipboard.writeText(text);
  });

  window.matchMedia("(prefers-color-scheme: light)").addEventListener("change", () => {
    if (state.settings.theme === "system") applyTheme("system");
  });
}

async function main() {
  bindEvents();
  applyTheme(localStorage.getItem(THEME_KEY) || "system");

  await listen("session://state", (event) => {
    state.status = event.payload;
    render();
  });
  await listen("log://line", (event) => appendLog(event.payload));

  try {
    await bootstrap();
  } catch (err) {
    console.error("bootstrap 失败", err);
  }

  // 首帧就绪后再显示窗口（后端以 visible:false 创建）
  await invoke("frontend_ready");

  // 主循环只管兜底：事件丢失或流量变化时定期校正一次
  setInterval(refreshStatus, 2000);
}

main();
