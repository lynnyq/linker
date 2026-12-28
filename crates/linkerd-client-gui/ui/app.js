// Linker 桌面客户端前端（无框架、无构建步骤）
// 职责：渲染后端派生的状态，不自行推断连接状态；配置档编辑复用同一套表单渲染。

const invoke = window.__TAURI__.core.invoke;
const listen = window.__TAURI__.event.listen;

const THEME_KEY = "linker.theme"; // 仅缓存首帧，真实来源是 settings.json
const LEVEL_RANK = { trace: 0, debug: 1, info: 2, warn: 3, error: 4 };
const PROXY_TYPES = ["tcp", "http", "udp", "stcp", "xtcp", "socks"];
const SECRET_TYPES = ["stcp", "xtcp"]; // secret_key 必填；socks 允许留空（免认证）
const REMOTE_PORT_TYPES = ["tcp", "udp"];

const state = {
  settings: { theme: "system", closeToTray: true },
  status: { stage: "idle", proxies: [], totalIn: 0, totalOut: 0 },
  logs: [],
  profiles: [],
  currentProfile: null,
  currentConfig: null,
  filterLevel: "info",
  search: "",
  configDir: "",
  // 流量：每秒一个样本，保留 120 个点；rates 按代理名索引
  samples: [],
  rates: {},
};

// 编辑态：mode = "wizard" | "edit"
const editor = {
  mode: null,
  step: 1,
  section: "server",
  id: null,
  name: "",
  cfg: null,
};

const $ = (id) => document.getElementById(id);

// 删除需要在同一个按钮上点两次（WebView 不支持原生 confirm）
let pendingDelete = null;

// ---------- 通用 ----------

function esc(value) {
  return String(value ?? "")
    .replace(/&/g, "&amp;")
    .replace(/</g, "&lt;")
    .replace(/>/g, "&gt;")
    .replace(/"/g, "&quot;")
    .replace(/'/g, "&#39;");
}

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

/// 取整到 1/2/2.5/5/10 的“漂亮”刻度间隔
function niceStep(rough) {
  if (!(rough > 0)) return 1;
  const exp = Math.floor(Math.log10(rough));
  const base = 10 ** exp;
  const f = rough / base;
  const nice = f <= 1 ? 1 : f <= 2 ? 2 : f <= 2.5 ? 2.5 : f <= 5 ? 5 : 10;
  return nice * base;
}

/// 按量级选择纵轴显示单位（B/KB/MB…）与对应除数
function pickUnit(peak) {
  const units = ["B", "KB", "MB", "GB", "TB"];
  let idx = 0;
  let div = 1;
  while (peak / div >= 1024 && idx < units.length - 1) {
    div *= 1024;
    idx += 1;
  }
  return [units[idx], div];
}

function formatTime(ms) {
  const d = new Date(ms);
  const pad = (v, w = 2) => String(v).padStart(w, "0");
  return `${pad(d.getHours())}:${pad(d.getMinutes())}:${pad(d.getSeconds())}.${pad(d.getMilliseconds(), 3)}`;
}

function formatDate(secs) {
  if (!secs) return "—";
  const d = new Date(secs * 1000);
  const pad = (v) => String(v).padStart(2, "0");
  return `${d.getFullYear()}-${pad(d.getMonth() + 1)}-${pad(d.getDate())} ${pad(d.getHours())}:${pad(d.getMinutes())}`;
}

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
  drawTrafficChart();
  try {
    await invoke("update_settings", { patch: { theme: mode } });
  } catch (err) {
    console.error("保存主题失败", err);
  }
}

// ---------- 状态渲染 ----------

const STAGE_TEXT = {
  idle: "未连接",
  connecting: "连接中…",
  connected: "已连接",
  reconnecting: "重连中",
  stopping: "正在断开…",
};

/// 运行态承载层徽标：TCP / UDP / TCP+UDP，UDP 带实际端口（已结束的会话不参与）
function sessionBadge(status) {
  const sessions = (status.sessions || []).filter((s) => s.stage && s.stage !== "idle");
  if (!sessions.length) return "";
  const names = sessions.map((s) => (s.transport || "").toUpperCase()).sort();
  let text = names.join("+");
  const udp = sessions.find((s) => s.transport === "udp" && s.udpPort);
  if (udp) text += ` :${udp.udpPort}`;
  return text;
}

function render() {
  const status = state.status;
  const stage = status.stage || "idle";
  const proxies = status.proxies || [];
  const registered = proxies.filter((p) => p.stage === "registered").length;

  const badge = sessionBadge(status);
  const stageText = STAGE_TEXT[stage] || stage;
  $("state-pill").dataset.stage = stage;
  $("state-pill").textContent = badge ? `${stageText} · ${badge}` : stageText;
  $("kpi-state").textContent = stageText;
  $("kpi-proxies").textContent = `${registered} / ${proxies.length}`;
  $("kpi-in").textContent = formatBytes(status.totalIn);
  $("kpi-out").textContent = formatBytes(status.totalOut);

  const running = stage !== "idle";
  const disabled = stage === "stopping" || (!running && !state.currentProfile);
  const btn = $("toggle-conn");
  btn.textContent = running ? "断开" : "连接";
  btn.disabled = disabled;

  const heroState = $("hero-state");
  if (heroState) {
    heroState.dataset.stage = stage;
    $("hero-state-text").textContent = stageText;
  }
  const heroBtn = $("hero-connect");
  if (heroBtn) {
    heroBtn.textContent = running ? "断开连接" : "连接";
    heroBtn.disabled = disabled;
  }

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
  if (p.stage === "failed") return `<span class="tag failed" title="${esc(p.error || "")}">失败</span>`;
  if (p.stage === "registering") return `<span class="tag registering">注册中</span>`;
  return `<span class="tag registered">正常</span>`;
}

function renderProxies(proxies) {
  const overview = $("overview-proxies");
  const table = $("proxies-table");
  const transportCell = (p) =>
    `<td class="mono tiny">${esc((p.transport || "—").toUpperCase())}</td>`;

  if (!proxies.length) {
    overview.innerHTML = `<tr class="empty"><td colspan="6">尚无代理</td></tr>`;
    table.innerHTML = `<div class="empty-card">尚无代理</div>`;
    return;
  }

  overview.innerHTML = proxies
    .map(
      (p) => `<tr>
        <td>${esc(p.name)}</td>
        <td>${esc(p.type)}</td>
        ${transportCell(p)}
        <td class="mono">${esc(p.localAddr || "—")} → ${p.remotePort ?? "—"}</td>
        <td>${proxyStatusCell(p)}</td>
        <td>${formatBytes(p.bytesIn + p.bytesOut)}</td>
      </tr>`,
    )
    .join("");

  table.innerHTML = proxies
    .map(
      (p) => `<div class="psc">
        <div class="psc-head">
          <span class="psc-name">${esc(p.name)}</span>
          <span class="psc-tags">${proxyStatusCell(p)}</span>
        </div>
        <div class="psc-sub">
          <span>${esc(p.type)}</span>
          <span class="psc-sep">·</span>
          <span class="mono">${esc((p.transport || "—").toUpperCase())}</span>
        </div>
        <div class="psc-rows">
          <div class="psc-row"><span>本地</span><span class="mono">${esc(p.localAddr || "—")}</span></div>
          <div class="psc-row"><span>远端端口</span><span class="mono">${p.remotePort ?? "—"}</span></div>
          <div class="psc-row"><span>速率</span><span class="mono rate-cell" data-rate="${esc(p.name)}">—</span></div>
          <div class="psc-row"><span>累计</span><span class="mono">↓${formatBytes(p.bytesIn)} ↑${formatBytes(p.bytesOut)}</span></div>
        </div>
        ${p.error ? `<div class="psc-error">${esc(p.error)}</div>` : ""}
      </div>`,
    )
    .join("");
  updateRateCells();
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
  list.innerHTML = visibleLogs()
    .map(
      (line) => `<div class="log-line">
        <span class="log-time">${formatTime(line.tsMs)}</span>
        <span class="log-level ${line.level}">${line.level}</span>
        <span>${esc(line.message)}</span>
      </div>`,
    )
    .join("");
  if ($("log-autoscroll").checked) list.scrollTop = list.scrollHeight;
}

function appendLog(line) {
  state.logs.push(line);
  if (state.logs.length > 2000) state.logs.splice(0, state.logs.length - 2000);
  if ($("page-logs").classList.contains("active")) renderLogs();
}

// ---------- 流量 ----------

const TRAFFIC_POINTS = 120;

function resetTraffic() {
  state.samples = [];
  state.rates = {};
  $("traffic-rates").textContent = "入站 0 B/s · 出站 0 B/s";
  updateRateCells();
  drawTrafficChart();
}

function updateRateCells() {
  document.querySelectorAll(".rate-cell").forEach((cell) => {
    const rate = state.rates[cell.dataset.rate];
    cell.textContent = rate ? `↓${formatBytes(rate.in)}/s ↑${formatBytes(rate.out)}/s` : "—";
  });
}

function onTraffic(sample) {
  state.rates = {};
  (sample.proxies || []).forEach((p) => {
    state.rates[p.name] = { in: p.inRate, out: p.outRate };
  });
  // 会话结束后的清零样本不进曲线
  if ((state.status.stage || "idle") === "idle") return;

  state.samples.push({ inRate: sample.inRate, outRate: sample.outRate });
  if (state.samples.length > TRAFFIC_POINTS) {
    state.samples.splice(0, state.samples.length - TRAFFIC_POINTS);
  }
  $("traffic-rates").textContent =
    `入站 ${formatBytes(sample.inRate)}/s · 出站 ${formatBytes(sample.outRate)}/s`;
  updateRateCells();
  drawTrafficChart();
}

/// 手写 canvas 折线图：两条线固定 120 槽，颜色取自主题变量；
/// 每条曲线带同色面积渐变，末尾点标记当前值。
function drawTrafficChart() {
  const canvas = $("traffic-chart");
  if (!canvas) return;
  const width = Math.max(240, canvas.getBoundingClientRect().width);
  const height = 168;
  const dpr = window.devicePixelRatio || 1;
  if (canvas.width !== Math.round(width * dpr) || canvas.height !== Math.round(height * dpr)) {
    canvas.width = Math.round(width * dpr);
    canvas.height = Math.round(height * dpr);
  }
  const ctx = canvas.getContext("2d");
  ctx.setTransform(dpr, 0, 0, dpr, 0, 0);
  ctx.clearRect(0, 0, width, height);

  const styles = getComputedStyle(document.documentElement);
  const border = styles.getPropertyValue("--border").trim() || "rgba(255,255,255,0.08)";
  const colorIn =
    styles.getPropertyValue("--chart-in").trim() ||
    styles.getPropertyValue("--ok").trim() ||
    "#22d3ee";
  const colorOut =
    styles.getPropertyValue("--chart-out").trim() ||
    styles.getPropertyValue("--accent").trim() ||
    "#a78bfa";
  const muted = styles.getPropertyValue("--text-muted").trim() || "#8b96b2";
  const labelW = 50;
  const topPad = 18;
  const bottomPad = 8;
  const plotTop = topPad;
  const plotBottom = height - bottomPad;

  const data = state.samples;
  const rawPeak = data.reduce((m, s) => Math.max(m, s.inRate, s.outRate), 1024);
  const [unit, divisor] = pickUnit(rawPeak);
  const stepDisplay = niceStep(rawPeak / divisor / 4);
  const niceMaxDisplay = stepDisplay * 4;
  const niceMax = niceMaxDisplay * divisor;
  const decimals =
    stepDisplay >= 10 ? 0 : Number.isInteger(stepDisplay) ? 0 : 1;

  // 纵轴单位
  ctx.font = '600 10px ui-sans-serif, -apple-system, "Segoe UI", sans-serif';
  ctx.fillStyle = muted;
  ctx.textAlign = "left";
  ctx.textBaseline = "top";
  ctx.fillText(`${unit}/s`, 0, 1);

  // 网格线与刻度（5 条，含单位）
  const ticks = 4;
  ctx.font = '10px ui-sans-serif, -apple-system, "Segoe UI", sans-serif';
  for (let i = 0; i <= ticks; i += 1) {
    const y = plotTop + ((plotBottom - plotTop) * i) / ticks;
    const value = (niceMaxDisplay * (ticks - i)) / ticks;
    ctx.strokeStyle = border;
    ctx.lineWidth = 1;
    ctx.beginPath();
    ctx.moveTo(labelW, y);
    ctx.lineTo(width, y);
    ctx.stroke();
    ctx.fillStyle = muted;
    ctx.textAlign = "right";
    ctx.textBaseline = "middle";
    ctx.fillText(value.toFixed(decimals), labelW - 8, y);
  }
  ctx.textAlign = "left";
  ctx.textBaseline = "alphabetic";

  if (data.length < 2) return;
  const stepX = (width - labelW - 1) / (TRAFFIC_POINTS - 1);
  const start = TRAFFIC_POINTS - data.length;
  const points = data.map((s, i) => ({
    x: labelW + 1 + (start + i) * stepX,
    inY: plotBottom - (s.inRate / niceMax) * (plotBottom - plotTop),
    outY: plotBottom - (s.outRate / niceMax) * (plotBottom - plotTop),
  }));

  const series = (yKey, color) => {
    // 面积渐变
    const grad = ctx.createLinearGradient(0, plotTop, 0, plotBottom);
    grad.addColorStop(0, color);
    grad.addColorStop(1, "transparent");
    ctx.beginPath();
    ctx.moveTo(points[0].x, plotBottom);
    points.forEach((p) => ctx.lineTo(p.x, p[yKey]));
    ctx.lineTo(points[points.length - 1].x, plotBottom);
    ctx.closePath();
    ctx.globalAlpha = 0.2;
    ctx.fillStyle = grad;
    ctx.fill();
    ctx.globalAlpha = 1;

    // 折线（带霓虹辉光）
    ctx.beginPath();
    points.forEach((p, i) => (i === 0 ? ctx.moveTo(p.x, p[yKey]) : ctx.lineTo(p.x, p[yKey])));
    ctx.strokeStyle = color;
    ctx.lineWidth = 2;
    ctx.lineJoin = "round";
    ctx.lineCap = "round";
    ctx.shadowColor = color;
    ctx.shadowBlur = 12;
    ctx.stroke();
    ctx.shadowBlur = 0;
    ctx.shadowColor = "transparent";

    // 当前值圆点
    const last = points[points.length - 1];
    ctx.beginPath();
    ctx.arc(last.x, last[yKey], 3, 0, Math.PI * 2);
    ctx.fillStyle = color;
    ctx.shadowColor = color;
    ctx.shadowBlur = 14;
    ctx.fill();
    ctx.shadowBlur = 0;
    ctx.shadowColor = "transparent";
    ctx.beginPath();
    ctx.arc(last.x, last[yKey], 6, 0, Math.PI * 2);
    ctx.globalAlpha = 0.18;
    ctx.fill();
    ctx.globalAlpha = 1;
  };
  series("inY", colorIn);
  series("outY", colorOut);
}

// ---------- 配置档列表 ----------

function currentMeta() {
  return state.profiles.find((p) => p.id === state.currentProfile) || null;
}

/// 列表里显示用户指定的名称
function profileLabel(meta) {
  return (meta.name || "").trim() || "未命名";
}

function renderProfiles() {
  const select = $("profile-select");
  select.innerHTML = state.profiles.length
    ? state.profiles
        .map((p) => `<option value="${esc(p.id)}">${esc(profileLabel(p))}</option>`)
        .join("")
    : `<option value="">未选择配置</option>`;
  select.value = state.currentProfile || "";
  select.disabled = state.profiles.length === 0;
  $("edit-profile").disabled = !state.currentProfile;

  const tbody = $("profile-table");
  if (!state.profiles.length) {
    tbody.innerHTML = `<tr class="empty"><td colspan="3">还没有配置档，点击左下角「+ 新建配置」</td></tr>`;
  } else {
    tbody.innerHTML = state.profiles
      .map(
        (p) => `<tr>
          <td>${
            p.id === state.currentProfile
              ? "<strong>" + esc(profileLabel(p)) + "</strong>"
              : esc(profileLabel(p))
          }</td>
          <td class="muted">${formatDate(p.lastUsed)}</td>
          <td class="actions">
            <button class="secondary small" data-act="use" data-id="${esc(p.id)}" type="button">切换</button>
            <button class="secondary small" data-act="edit" data-id="${esc(p.id)}" type="button">编辑</button>
            <button class="secondary small" data-act="export" data-id="${esc(p.id)}" type="button">导出</button>
            <button class="secondary small danger" data-act="delete" data-id="${esc(p.id)}" type="button">删除</button>
          </td>
        </tr>`,
      )
      .join("");
  }

  const cfg = state.currentConfig;
  const meta = currentMeta();
  $("hero-name").textContent = meta ? profileLabel(meta) : "未选择配置";
  $("current-summary").textContent = cfg
    ? `${cfg.common.server_addr}:${cfg.common.server_port}`
    : "未选择配置档";
  const chip = (text, accent) =>
    `<span class="chip${accent ? " accent" : ""}">${esc(text)}</span>`;
  $("hero-chips").innerHTML = cfg
    ? [
        chip(`${cfg.proxies.length} 个代理`),
        chip(configBadge(cfg), true),
        chip(cfg.common.token ? "Token 鉴权" : "不鉴权"),
      ].join("")
    : "";
  $("detail-badge").textContent = cfg ? configBadge(cfg) : "—";
  $("detail-server").textContent = cfg
    ? `${cfg.common.server_addr}:${cfg.common.server_port}`
    : "—";
  $("detail-auth").textContent = cfg ? (cfg.common.token ? "Token 鉴权" : "不鉴权") : "—";
  $("detail-tls").textContent = cfg
    ? cfg.common.tls_enable
      ? cfg.common.insecure
        ? "开启 · 跳过校验"
        : "开启"
      : "关闭"
    : "—";
  $("detail-proxies").textContent = cfg ? `${cfg.proxies.length} 个` : "—";
  $("detail-udp").textContent = cfg
    ? cfg.common.udp_port
      ? String(cfg.common.udp_port)
      : "自动发现"
    : "—";
  render();
}

/// 由配置推导实际会建立的承载层集合（`proxy.transport ?? common.transport`）
function configTransports(cfg) {
  const fallback = (cfg.common && cfg.common.transport) || "tcp";
  const modes = new Set();
  (cfg.proxies || []).forEach((p) => modes.add(p.transport || fallback));
  if (!modes.size) modes.add(fallback);
  return modes;
}

/// 配置级徽标：TCP / UDP / TCP+UDP
function configBadge(cfg) {
  const modes = configTransports(cfg);
  return ["tcp", "udp"].filter((m) => modes.has(m)).map((m) => m.toUpperCase()).join("+") || "TCP";
}

/// 会话预览：`2 条会话：tcp[ssh] · udp[socks · 自动]`
function sessionPreview(cfg) {
  const fallback = (cfg.common && cfg.common.transport) || "tcp";
  const groups = new Map();
  (cfg.proxies || []).forEach((p) => {
    const mode = p.transport || fallback;
    if (!groups.has(mode)) groups.set(mode, []);
    groups.get(mode).push(p.name || "未命名");
  });
  if (!groups.size) return "0 条会话";
  const parts = ["tcp", "udp"]
    .filter((m) => groups.has(m))
    .map((m) => {
      const names = groups.get(m).join(", ");
      return m === "udp" ? `udp[${names} · 自动]` : `tcp[${names}]`;
    });
  return `${groups.size} 条会话：${parts.join(" · ")}`;
}

async function loadCurrentConfig() {
  if (!state.currentProfile) {
    state.currentConfig = null;
    return;
  }
  try {
    state.currentConfig = await invoke("get_profile", { id: state.currentProfile });
  } catch (err) {
    state.currentConfig = null;
    showIoError(String(err));
  }
}

async function refreshProfiles() {
  state.profiles = await invoke("list_profiles");
  if (state.currentProfile && !state.profiles.some((p) => p.id === state.currentProfile)) {
    state.currentProfile = null;
  }
  if (!state.currentProfile && state.profiles.length) {
    state.currentProfile = state.profiles[0].id;
  }
  if (state.currentProfile) {
    await invoke("select_profile", { id: state.currentProfile }).catch(() => {});
  }
  await loadCurrentConfig();
  renderProfiles();
}

async function selectProfile(id) {
  if (!id) return;
  try {
    await invoke("select_profile", { id });
    state.currentProfile = id;
    await loadCurrentConfig();
    renderProfiles();
  } catch (err) {
    showIoError(String(err));
  }
}

function showIoError(text) {
  const el = $("io-error");
  el.hidden = !text;
  el.textContent = text || "";
}

// ---------- 表单 HTML ----------

function blankUdp() {
  return {
    mtu: 1200,
    window: 4194304,
    keepalive_ms: 15000,
    handshake_timeout_ms: 5000,
    fallback_to_tcp: true,
    fec: { enabled: false, data_shards: 8, parity_shards: 2, adaptive: true },
    pacing: { enabled: false, max_rate_mbps: 100, gain: 1.25 },
  };
}

function blankConfig() {
  return {
    common: {
      server_addr: "",
      server_port: 7000,
      token: null,
      tls_enable: false,
      client_id: null,
      ca_file: null,
      insecure: false,
      cert_file: null,
      key_file: null,
      transport: "tcp",
      udp_port: null,
    },
    transport: { udp: blankUdp() },
    proxies: [],
  };
}

function blankProxy() {
  return {
    name: "",
    type: "tcp",
    local_ip: "127.0.0.1",
    local_port: null,
    remote_port: null,
    custom_domains: [],
    secret_key: null,
    username: null,
    transport: null,
    role: "server",
  };
}

/// 后端返回的 TOML 可能省略默认字段（transport、token 等），补全后表单才好渲染
function withDefaults(raw) {
  const base = blankConfig();
  const udp = (raw.transport || {}).udp || {};
  const cfg = {
    common: { ...base.common, ...(raw.common || {}) },
    transport: {
      udp: {
        ...base.transport.udp,
        ...udp,
        fec: { ...base.transport.udp.fec, ...(udp.fec || {}) },
        pacing: { ...base.transport.udp.pacing, ...(udp.pacing || {}) },
      },
    },
    proxies: (raw.proxies || []).map((p) => ({
      ...blankProxy(),
      ...p,
      custom_domains: p.custom_domains || [],
      transport: p.transport ?? null,
    })),
  };
  return cfg;
}

function serverFormHtml() {
  const c = editor.cfg.common;
  return `<section class="form-section">
    <div class="section-head"><h3>连接信息</h3><span>配置档名称与远端服务器地址</span></div>
    <div class="form-grid">
      <div class="field wide">
        <label for="f-name">配置名称</label>
        <input type="text" id="f-name" value="${esc(editor.name)}" placeholder="例如：家里 NAS" />
        <span class="hint">仅在本机展示，便于区分多台服务器</span>
      </div>
      <div class="field wide">
        <label for="f-server-addr">服务器地址</label>
        <input type="text" id="f-server-addr" value="${esc(c.server_addr)}" placeholder="linker.example.com" />
      </div>
      <div class="field">
        <label for="f-server-port">服务器端口</label>
        <input type="number" id="f-server-port" min="1" max="65535" value="${c.server_port || ""}" />
      </div>
      <div class="field">
        <label for="f-token">Token</label>
        <input type="text" id="f-token" value="${esc(c.token || "")}" placeholder="留空表示不鉴权" />
        <span class="hint">需要与服务端 token 一致</span>
      </div>
    </div>
  </section>

  <section class="form-section">
    <div class="section-head"><h3>安全</h3><span>链路加密与证书校验</span></div>
    <div class="switch-list">
      <label class="switch-row" for="f-tls">
        <span class="switch-text">
          <strong>启用 TLS</strong>
          <span>加密客户端与服务器之间的通信</span>
        </span>
        <input type="checkbox" class="switch" id="f-tls" ${c.tls_enable ? "checked" : ""} />
      </label>
      <label class="switch-row" for="f-insecure">
        <span class="switch-text">
          <strong>跳过证书校验</strong>
          <span>仅用于自签名证书调试，存在中间人风险</span>
        </span>
        <input type="checkbox" class="switch" id="f-insecure" ${c.insecure ? "checked" : ""} />
      </label>
    </div>
  </section>

  <details class="advanced">
    <summary>高级选项（client_id / 证书 / UDP 端口）</summary>
    <div class="form-grid">
      <div class="field wide">
        <label for="f-client-id">client_id</label>
        <input type="text" id="f-client-id" value="${esc(c.client_id || "")}" placeholder="可选" />
        <span class="hint">用于在服务端固定识别本客户端，留空则由服务端生成</span>
      </div>
      <div class="field">
        <label for="f-ca-file">CA 文件</label>
        <div class="path-row">
          <input type="text" id="f-ca-file" value="${esc(c.ca_file || "")}" placeholder="可选" />
          <button class="secondary" type="button" data-pick="ca">选择…</button>
        </div>
      </div>
      <div class="field">
        <label for="f-cert-file">客户端证书</label>
        <div class="path-row">
          <input type="text" id="f-cert-file" value="${esc(c.cert_file || "")}" placeholder="可选" />
          <button class="secondary" type="button" data-pick="cert">选择…</button>
        </div>
      </div>
      <div class="field">
        <label for="f-key-file">客户端私钥</label>
        <div class="path-row">
          <input type="text" id="f-key-file" value="${esc(c.key_file || "")}" placeholder="可选" />
          <button class="secondary" type="button" data-pick="key">选择…</button>
        </div>
      </div>
      <div class="field">
        <label for="f-udp-port">UDP 端口</label>
        <input type="number" id="f-udp-port" min="1" max="65535" value="${c.udp_port ?? ""}"
               placeholder="留空 = 自动发现" />
        <span class="hint">通常留空：客户端会在握手时自动获取服务端 UDP 端口</span>
      </div>
    </div>
  </details>`;
}

function proxyCardHtml(p, index) {
  const typeOptions = PROXY_TYPES.map(
    (t) => `<option value="${t}" ${p.type === t ? "selected" : ""}>${t}</option>`,
  ).join("");
  const transportOptions = ["", "tcp", "udp"]
    .map((t) => {
      const label = t === "" ? "跟随全局" : t === "udp" ? "udp（严格，不回退）" : "tcp";
      return `<option value="${t}" ${(p.transport || "") === t ? "selected" : ""}>${label}</option>`;
    })
    .join("");
  const remoteField = REMOTE_PORT_TYPES.includes(p.type)
    ? `<div class="field"><label>远端端口</label>
        <input type="number" data-field="remote_port" min="1" max="65535" value="${p.remote_port ?? ""}" /></div>`
    : "";
  const domainField =
    p.type === "http"
      ? `<div class="field wide"><label>自定义域名</label>
          <input type="text" data-field="custom_domains" value="${esc((p.custom_domains || []).join(", "))}"
                 placeholder="多个域名用英文逗号分隔" /></div>`
      : "";
  const secretLabel = SECRET_TYPES.includes(p.type)
    ? "secret_key（必填）"
    : p.type === "socks"
      ? "secret_key（可选，作为 SOCKS 密码）"
      : null;
  const secretField = secretLabel
    ? `<div class="field wide"><label>${secretLabel}</label>
        <input type="text" data-field="secret_key" value="${esc(p.secret_key || "")}"
               placeholder="${p.type === "socks" ? "留空即免认证" : ""}" /></div>`
    : "";
  // STCP / XTCP 需要区分 owner(server) 与 visitor
  const roleField = SECRET_TYPES.includes(p.type)
    ? `<div class="field"><label>角色</label>
        <select data-field="role">
          <option value="server" ${(p.role || "server") === "server" ? "selected" : ""}>server（持有后端）</option>
          <option value="visitor" ${p.role === "visitor" ? "selected" : ""}>visitor（本地监听）</option>
        </select></div>`
    : "";
  const userField =
    p.type === "socks"
      ? `<div class="field"><label>用户名（可选）</label>
        <input type="text" data-field="username" value="${esc(p.username || "")}" /></div>`
      : "";

  return `<div class="proxy-card" data-index="${index}">
    <div class="proxy-head">
      <span class="proxy-index">${index + 1}</span>
      <div class="proxy-title">
        <strong>${esc(p.name || "未命名代理")}</strong>
        <span>${esc(p.type)}${p.transport ? ` · ${esc(p.transport)}` : ""}</span>
      </div>
      <button class="secondary danger small" data-remove="${index}" type="button">删除</button>
    </div>
    <div class="form-grid">
      <div class="field"><label>名称</label>
        <input type="text" data-field="name" value="${esc(p.name)}" placeholder="例如：ssh" /></div>
      <div class="field"><label>类型</label>
        <select data-field="type">${typeOptions}</select></div>
      <div class="field"><label>本地 IP</label>
        <input type="text" data-field="local_ip" value="${esc(p.local_ip)}" /></div>
      <div class="field"><label>本地端口</label>
        <input type="number" data-field="local_port" min="1" max="65535" value="${p.local_port ?? ""}" /></div>
      ${remoteField}
      ${domainField}
      ${secretField}
      ${userField}
      ${roleField}
      <div class="field"><label>隧道传输</label>
        <select data-field="transport">${transportOptions}</select>
        <span class="hint">同 transport 的代理共用一条会话，严格性作用于整组</span></div>
    </div>
    ${
      p.type === "socks"
        ? `<p class="form-note">SOCKS5 仅支持 CONNECT（TCP），本项只影响 client ↔ server 隧道承载。</p>`
        : ""
    }
  </div>`;
}

function proxiesFormHtml() {
  const list = editor.cfg.proxies;
  return `<div class="proxy-list" id="proxy-list">${
    list.length
      ? list.map(proxyCardHtml).join("")
      : `<p class="empty-card">还没有代理，点下方按钮添加第一条转发规则</p>`
  }</div>
  <button class="secondary" id="proxy-add" type="button">＋ 添加代理</button>`;
}

function transportFormHtml() {
  const c = editor.cfg.common;
  const u = editor.cfg.transport.udp;
  const anyUdp = (editor.cfg.proxies || []).some((p) => p.transport === "udp");
  return `<section class="form-section">
    <div class="section-head"><h3>全局承载层</h3><span>代理未单独指定时使用</span></div>
    <div class="form-grid">
      <div class="field">
        <label for="f-transport">全局传输</label>
        <select id="f-transport">
          <option value="tcp" ${c.transport === "tcp" ? "selected" : ""}>tcp（默认）</option>
          <option value="udp" ${c.transport === "udp" ? "selected" : ""}>udp（优先，失败回退 TCP）</option>
        </select>
        <span class="hint">选择 udp 时读取下方参数；单个代理可以在「代理」页覆盖</span>
      </div>
    </div>
    <p class="form-note">任一同 transport 的代理显式选择 udp 时，该组整体不回退 TCP，握手失败会直接报错。</p>
  </section>

  <details class="advanced" ${c.transport === "udp" || anyUdp ? "open" : ""}>
    <summary>UDP 传输参数</summary>

    <div class="form-section">
      <div class="section-head"><h3>链路</h3><span>MTU、窗口与保活</span></div>
      <div class="form-grid dense">
        <div class="field"><label for="f-udp-mtu">MTU</label>
          <input type="number" id="f-udp-mtu" min="576" max="1500" value="${u.mtu}" /></div>
        <div class="field"><label for="f-udp-window">窗口（字节）</label>
          <input type="number" id="f-udp-window" value="${u.window}" /></div>
        <div class="field"><label for="f-udp-keepalive">keepalive (ms)</label>
          <input type="number" id="f-udp-keepalive" value="${u.keepalive_ms}" /></div>
        <div class="field"><label for="f-udp-handshake">握手超时 (ms)</label>
          <input type="number" id="f-udp-handshake" value="${u.handshake_timeout_ms}" /></div>
      </div>
      <div class="switch-list">
        <label class="switch-row" for="f-udp-fallback">
          <span class="switch-text">
            <strong>握手失败回退 TCP</strong>
            <span>严格 UDP 分组会自动忽略此项</span>
          </span>
          <input type="checkbox" class="switch" id="f-udp-fallback" ${u.fallback_to_tcp ? "checked" : ""} />
        </label>
      </div>
    </div>

    <div class="form-section">
      <div class="section-head"><h3>FEC 前向纠错</h3><span>用冗余包抵抗丢包</span></div>
      <div class="switch-list">
        <label class="switch-row" for="f-fec-enabled">
          <span class="switch-text">
            <strong>开启 FEC</strong>
            <span>按数据/冗余分片比例生成校验包</span>
          </span>
          <input type="checkbox" class="switch" id="f-fec-enabled" ${u.fec.enabled ? "checked" : ""} />
        </label>
        <label class="switch-row" for="f-fec-adaptive">
          <span class="switch-text">
            <strong>自适应冗余</strong>
            <span>根据实时丢包率动态调整冗余比例</span>
          </span>
          <input type="checkbox" class="switch" id="f-fec-adaptive" ${u.fec.adaptive ? "checked" : ""} />
        </label>
      </div>
      <div class="form-grid dense">
        <div class="field"><label for="f-fec-data">data_shards</label>
          <input type="number" id="f-fec-data" value="${u.fec.data_shards}" /></div>
        <div class="field"><label for="f-fec-parity">parity_shards</label>
          <input type="number" id="f-fec-parity" value="${u.fec.parity_shards}" /></div>
      </div>
    </div>

    <div class="form-section">
      <div class="section-head"><h3>Pacing 限速</h3><span>平滑发送速率，避免突发排队</span></div>
      <div class="switch-list">
        <label class="switch-row" for="f-pacing-enabled">
          <span class="switch-text">
            <strong>开启 pacing</strong>
            <span>按目标速率均匀发送数据包</span>
          </span>
          <input type="checkbox" class="switch" id="f-pacing-enabled" ${u.pacing.enabled ? "checked" : ""} />
        </label>
      </div>
      <div class="form-grid dense">
        <div class="field"><label for="f-pacing-rate">限速 (Mbps)</label>
          <input type="number" id="f-pacing-rate" value="${u.pacing.max_rate_mbps}" /></div>
        <div class="field"><label for="f-pacing-gain">pacing gain</label>
          <input type="number" id="f-pacing-gain" step="0.05" value="${u.pacing.gain}" /></div>
      </div>
    </div>
  </details>`;
}

function summaryHtml() {
  const c = editor.cfg;
  const rows = c.proxies
    .map(
      (p) =>
        `<div class="summary-row"><span class="mono">${esc(p.name)} · ${esc(p.type)}</span>
         <span class="muted tiny">${esc(p.local_ip)}:${p.local_port ?? "—"}${
           p.remote_port ? ` → ${p.remote_port}` : ""
         }</span></div>`,
    )
    .join("");
  return `<div class="summary">
    <div class="summary-row"><strong>${esc(editor.name)}</strong>
      <span class="muted tiny">${esc(c.common.server_addr)}:${c.common.server_port} · ${configBadge(c)}</span></div>
    ${rows || `<div class="muted tiny">还没有代理</div>`}
    <div class="summary-row"><span class="muted tiny" id="session-preview">${esc(sessionPreview(c))}</span></div>
  </div>
  <div class="test-result" id="wizard-check">正在校验配置…</div>`;
}

// ---------- 表单读写 ----------

function num(value) {
  const n = Number(value);
  return Number.isFinite(n) ? n : null;
}

function collect() {
  const cfg = editor.cfg;
  if (!cfg) return cfg;

  if ($("f-name")) editor.name = $("f-name").value.trim();
  if ($("f-server-addr")) {
    cfg.common.server_addr = $("f-server-addr").value.trim();
    cfg.common.server_port = num($("f-server-port").value) ?? 0;
    cfg.common.token = $("f-token").value.trim();
    cfg.common.tls_enable = $("f-tls").checked;
    cfg.common.insecure = $("f-insecure").checked;
  }
  if ($("f-client-id")) {
    cfg.common.client_id = $("f-client-id").value.trim();
    cfg.common.ca_file = $("f-ca-file").value.trim();
    cfg.common.cert_file = $("f-cert-file").value.trim();
    cfg.common.key_file = $("f-key-file").value.trim();
    cfg.common.udp_port = num($("f-udp-port").value);
  }

  const list = $("proxy-list");
  if (list) {
    const cards = [...list.querySelectorAll(".proxy-card")];
    cfg.proxies = cards.map((card, index) => {
      const base = cfg.proxies[index] || blankProxy();
      const get = (field) => card.querySelector(`[data-field="${field}"]`);
      const next = {
        ...base,
        name: get("name").value.trim(),
        type: get("type").value,
        local_ip: get("local_ip").value.trim() || "127.0.0.1",
        local_port: num(get("local_port").value),
        transport: get("transport").value || null,
      };
      const remote = get("remote_port");
      next.remote_port = remote ? num(remote.value) : null;
      const domains = get("custom_domains");
      next.custom_domains = domains
        ? domains.value
            .split(",")
            .map((s) => s.trim())
            .filter(Boolean)
        : [];
      const secret = get("secret_key");
      next.secret_key = secret ? secret.value.trim() || null : null;
      const user = get("username");
      next.username = user ? user.value.trim() || null : null;
      const role = get("role");
      next.role = role ? role.value : "server";
      return next;
    });
  }

  if ($("f-transport")) cfg.common.transport = $("f-transport").value;
  if ($("f-udp-mtu")) {
    const u = cfg.transport.udp;
    u.mtu = num($("f-udp-mtu").value) ?? 0;
    u.window = num($("f-udp-window").value) ?? 0;
    u.keepalive_ms = num($("f-udp-keepalive").value) ?? 0;
    u.handshake_timeout_ms = num($("f-udp-handshake").value) ?? 0;
    u.fallback_to_tcp = $("f-udp-fallback").checked;
    u.fec.enabled = $("f-fec-enabled").checked;
    u.fec.data_shards = num($("f-fec-data").value) ?? 0;
    u.fec.parity_shards = num($("f-fec-parity").value) ?? 0;
    u.fec.adaptive = $("f-fec-adaptive").checked;
    u.pacing.enabled = $("f-pacing-enabled").checked;
    u.pacing.max_rate_mbps = num($("f-pacing-rate").value) ?? 0;
    u.pacing.gain = Number($("f-pacing-gain").value) || 0;
  }
  return cfg;
}

/// 空字符串 → null，空数组照常；后端按 Option 语义处理
function normalize(cfg) {
  const text = (v) => {
    const t = (v ?? "").toString().trim();
    return t ? t : null;
  };
  const out = {
    common: {
      ...cfg.common,
      token: text(cfg.common.token),
      client_id: text(cfg.common.client_id),
      ca_file: text(cfg.common.ca_file),
      cert_file: text(cfg.common.cert_file),
      key_file: text(cfg.common.key_file),
      udp_port: cfg.common.udp_port || null,
    },
    transport: { udp: cfg.transport.udp },
    proxies: cfg.proxies.map((p) => ({
      name: (p.name || "").trim(),
      type: p.type,
      local_ip: (p.local_ip || "127.0.0.1").trim(),
      local_port: p.local_port || 0,
      remote_port: p.remote_port || null,
      custom_domains: (p.custom_domains || []).filter(Boolean),
      secret_key: text(p.secret_key),
      username: text(p.username),
      transport: p.transport || null,
      role: SECRET_TYPES.includes(p.type) ? p.role || "server" : "server",
    })),
  };
  return out;
}

/// 保存前的本地必填检查（后端 validate 只做语义校验）
function localCheck(cfg) {
  if (!editor.name) return "请填写配置名称";
  if (!cfg.common.server_addr) return "请填写服务器地址";
  if (!cfg.common.server_port) return "请填写服务器端口";
  for (const [i, p] of cfg.proxies.entries()) {
    if (!p.name) return `第 ${i + 1} 个代理缺少名称`;
    if (!p.local_port) return `代理「${p.name || i + 1}」缺少本地端口`;
    if (p.type === "http" && !(p.custom_domains || []).length) {
      return `HTTP 代理「${p.name}」至少需要一个自定义域名`;
    }
    if (SECRET_TYPES.includes(p.type) && !(p.secret_key || "").trim()) {
      return `代理「${p.name}」需要 secret_key`;
    }
  }
  return null;
}

// ---------- 校验 / 测试连接 ----------

function reportHtml(report) {
  const rows = (report.proxies || [])
    .map(
      (p) => `<div class="tr-row"><span class="mono">${esc(p.name)} · ${esc(
        p.transport || "tcp",
      )} · ${p.remotePort ?? "—"}</span>
        ${p.ok ? `<span class="tag registered">${p.remotePort ?? "已注册"}</span>` : `<span class="tag failed">${esc(p.error || "失败")}</span>`}</div>`,
    )
    .join("");
  return `<div class="tr-head ${report.ok ? "ok" : "err"}">${
    report.ok ? "测试通过" : "测试失败"
  } · ${report.elapsedMs} ms${report.error ? ` · ${esc(report.error)}` : ""}</div>${rows}`;
}

async function validateTo(el) {
  const cfg = normalize(collect());
  const localError = localCheck(collect());
  if (localError) {
    el.hidden = false;
    el.innerHTML = `<div class="tr-head err">${esc(localError)}</div>`;
    return false;
  }
  try {
    await invoke("validate_profile", { config: cfg });
    const probes = await invoke("probe_local_backends", { config: cfg });
    const rows = probes
      .map(
        (p) => `<div class="tr-row"><span class="mono">${esc(p.name)}</span>
          <span class="muted tiny">${esc(p.addr)}</span>
          <span class="tag ${p.ok ? "registered" : "failed"}">${esc(p.message)}</span></div>`,
      )
      .join("");
    el.hidden = false;
    el.innerHTML = `<div class="tr-head ok">配置字段校验通过</div>${rows}`;
    return true;
  } catch (err) {
    el.hidden = false;
    el.innerHTML = `<div class="tr-head err">${esc(String(err))}</div>`;
    return false;
  }
}

async function testTo(el) {
  const cfg = normalize(collect());
  const localError = localCheck(collect());
  if (localError) {
    el.hidden = false;
    el.innerHTML = `<div class="tr-head err">${esc(localError)}</div>`;
    return;
  }
  el.hidden = false;
  el.innerHTML = `<div class="tr-head">正在连接服务器…</div>`;
  try {
    const report = await invoke("test_connect", { config: cfg });
    el.innerHTML = reportHtml(report);
  } catch (err) {
    el.innerHTML = `<div class="tr-head err">${esc(String(err))}</div>`;
  }
}

// ---------- 向导 ----------

function openWizard() {
  editor.mode = "wizard";
  editor.step = 1;
  editor.id = null;
  editor.name = "新配置";
  editor.cfg = blankConfig();
  editor.cfg.proxies = [blankProxy()];
  $("wizard").hidden = false;
  renderWizard();
}

function renderWizard() {
  $("wizard-steps").querySelectorAll(".step").forEach((el) => {
    el.classList.toggle("active", Number(el.dataset.step) === editor.step);
  });

  const body = $("wizard-body");
  if (editor.step === 1) body.innerHTML = serverFormHtml();
  else if (editor.step === 2) body.innerHTML = proxiesFormHtml();
  else body.innerHTML = summaryHtml();

  $("wizard-prev").disabled = editor.step === 1;
  $("wizard-next").hidden = editor.step === 3;
  $("wizard-save").hidden = editor.step !== 3;
  $("wizard-hint").textContent =
    editor.step === 1
      ? "填好服务器与 token 后进入下一步"
      : editor.step === 2
        ? "至少添加一个代理；http 需要域名，stcp/xtcp/socks 需要 secret_key"
        : "确认无误后保存，配置会写入 profiles/<id>.toml";

  if (editor.step === 3) {
    validateTo($("wizard-check")).then((ok) => {
      if (ok && !editor.cfg.proxies.length) {
        $("wizard-check").innerHTML += `<div class="tr-row muted tiny">未配置代理，仅测试握手</div>`;
      }
    });
  }
}

async function wizardNext() {
  collect();
  if (editor.step === 1) {
    if (!editor.name || !editor.cfg.common.server_addr || !editor.cfg.common.server_port) {
      $("wizard-hint").textContent = "请先填写配置名称、服务器地址与端口";
      return;
    }
  }
  if (editor.step === 2) {
    const error = localCheck(collect());
    if (error) {
      $("wizard-hint").textContent = error;
      return;
    }
  }
  editor.step = Math.min(3, editor.step + 1);
  renderWizard();
}

// ---------- 编辑器 ----------

async function openEditor(id) {
  const target = id || state.currentProfile;
  if (!target) return;
  try {
    const cfg = await invoke("get_profile", { id: target });
    editor.mode = "edit";
    editor.id = target;
    editor.cfg = withDefaults(cfg);
    editor.name = (currentMeta() || {}).name || "未命名";
    editor.section = "server";
    $("editor-subtitle").textContent = editor.name;
    $("editor").hidden = false;
    $("editor-result").hidden = true;
    $("editor-hint").textContent = "";
    renderEditor();
  } catch (err) {
    showIoError(String(err));
  }
}

function renderEditor() {
  $("editor-nav").querySelectorAll("button").forEach((el) => {
    el.classList.toggle("active", el.dataset.section === editor.section);
  });
  const form = $("editor-form");
  if (editor.section === "server") form.innerHTML = serverFormHtml();
  else if (editor.section === "proxies") form.innerHTML = proxiesFormHtml();
  else form.innerHTML = transportFormHtml();
  const preview = $("editor-sessions");
  if (preview) preview.textContent = sessionPreview(editor.cfg);
}

function setEditorHint(text, kind) {
  const el = $("editor-hint");
  el.textContent = text || "";
  el.classList.toggle("ok", kind === "ok");
  el.classList.toggle("err", kind === "err");
}

async function saveEditor() {
  collect();
  const error = localCheck(collect());
  if (error) {
    setEditorHint(error, "err");
    return;
  }
  const payload = normalize(collect());
  try {
    const meta = await invoke("save_profile", {
      id: editor.mode === "edit" ? editor.id : null,
      name: editor.name,
      config: payload,
    });
    state.currentProfile = meta.id;
    closeModals();
    await refreshProfiles();
    showIoError("");
  } catch (err) {
    setEditorHint(String(err), "err");
  }
}

function closeModals() {
  $("wizard").hidden = true;
  $("editor").hidden = true;
  editor.mode = null;
}

function renderCurrentModal() {
  if (editor.mode === "wizard") renderWizard();
  else if (editor.mode === "edit") renderEditor();
}

// ---------- 证书 ----------

const CERT_INPUTS = { ca: "f-ca-file", cert: "f-cert-file", key: "f-key-file" };

/// 选文件后复制进配置目录：配置里只存副本路径，源文件删了也不影响
async function pickCert(kind) {
  const inputId = CERT_INPUTS[kind];
  if (!inputId) return;
  try {
    const picked = await window.__TAURI__.dialog.open({
      title: "选择证书文件",
      multiple: false,
      directory: false,
      filters: [{ name: "证书", extensions: ["pem", "crt", "cer", "key"] }],
    });
    const source = Array.isArray(picked) ? picked[0] : picked;
    if (!source) return;
    const stored = await invoke("import_cert_file", { source });
    $(inputId).value = stored;
    setEditorHint(`已复制到 ${stored}`, "ok");
  } catch (err) {
    setEditorHint(String(err), "err");
  }
}

// ---------- 导入导出 ----------

async function importProfile() {
  const path = $("io-path").value.trim();
  if (!path) {
    showIoError("请先填写要导入的 client.toml 绝对路径，或点「导入配置文件…」选择");
    return;
  }
  try {
    const meta = await invoke("import_profile", { path });
    state.currentProfile = meta.id;
    await invoke("select_profile", { id: meta.id });
    showIoError("");
    await refreshProfiles();
  } catch (err) {
    showIoError(String(err));
  }
}

/// 选文件后直接导入，省去手抄绝对路径
async function pickImportProfile() {
  try {
    const picked = await window.__TAURI__.dialog.open({
      title: "选择 client.toml",
      multiple: false,
      directory: false,
      filters: [{ name: "配置文件", extensions: ["toml"] }],
    });
    const path = Array.isArray(picked) ? picked[0] : picked;
    if (!path) return;
    $("io-path").value = path;
    await importProfile();
  } catch (err) {
    showIoError(String(err));
  }
}

async function exportProfile() {
  if (!state.currentProfile) {
    showIoError("还没有可导出的配置档");
    return;
  }
  const explicit = $("io-path").value.trim();
  const name = (currentMeta() || {}).name || "client";
  const path = explicit || `${state.configDir}/${name}.toml`;
  try {
    await invoke("export_profile", { id: state.currentProfile, path });
    showIoError("");
    $("io-path").value = path;
    setEditorHint(`已导出到 ${path}`, "ok");
  } catch (err) {
    showIoError(String(err));
  }
}

// ---------- 会话 ----------

async function connect() {
  if (!state.currentProfile) {
    showIoError("请先选择或新建配置档");
    return;
  }
  $("toggle-conn").disabled = true;
  try {
    state.status = await invoke("connect", { profileId: state.currentProfile });
    render();
  } catch (err) {
    $("last-error").hidden = false;
    $("last-error").textContent = String(err);
  } finally {
    $("toggle-conn").disabled = false;
    render();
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

function toggleConnection() {
  if ((state.status.stage || "idle") === "idle") connect();
  else disconnect();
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
  state.configDir = data.configDir || "";
  state.profiles = data.profiles || [];
  state.currentProfile = data.currentProfile || null;

  $("version-label").textContent = `v${data.version}`;
  $("about-version").textContent = data.version;
  $("update-current").textContent = `v${data.version}`;
  $("about-dir").textContent = state.configDir;
  $("settings-dir").textContent = state.configDir || "配置文件与证书副本的存放位置";
  $("close-to-tray").checked = !!data.settings.closeToTray;
  $("notifications").checked = !!data.settings.notifications;
  $("autostart").checked = !!data.settings.autostart;

  applyTheme(state.settings.theme || "system");
  await loadCurrentConfig();
  renderProfiles();
  renderLogs();
  drawTrafficChart();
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

  $("toggle-conn").addEventListener("click", toggleConnection);
  $("hero-connect").addEventListener("click", toggleConnection);

  $("profile-select").addEventListener("change", (e) => selectProfile(e.target.value));
  $("new-profile").addEventListener("click", openWizard);
  $("edit-profile").addEventListener("click", () => openEditor(state.currentProfile));
  $("btn-edit-current").addEventListener("click", () => openEditor(state.currentProfile));
  $("btn-edit-proxies").addEventListener("click", () => {
    openEditor(state.currentProfile).then(() => {
      editor.section = "proxies";
      if (editor.mode === "edit") renderEditor();
    });
  });
  $("btn-test-connect").addEventListener("click", async () => {
    if (!state.currentProfile) {
      showIoError("请先选择配置档");
      return;
    }
    const el = $("test-result");
    el.hidden = false;
    el.innerHTML = `<div class="tr-head">正在连接服务器…</div>`;
    try {
      const cfg = await invoke("get_profile", { id: state.currentProfile });
      const report = await invoke("test_connect", { config: cfg });
      el.innerHTML = reportHtml(report);
    } catch (err) {
      el.innerHTML = `<div class="tr-head err">${esc(String(err))}</div>`;
    }
  });

  // 配置档表格里的行内操作
  $("profile-table").addEventListener("click", async (e) => {
    const btn = e.target.closest("button[data-act]");
    if (!btn) return;
    const id = btn.dataset.id;
    switch (btn.dataset.act) {
      case "use":
        await selectProfile(id);
        break;
      case "edit":
        await openEditor(id);
        break;
      case "export":
        await selectProfile(id);
        await exportProfile();
        break;
      case "delete":
        if (pendingDelete !== id) {
          pendingDelete = id;
          btn.textContent = "确认删除？";
          return;
        }
        pendingDelete = null;
        try {
          state.profiles = await invoke("delete_profile", { id });
          if (state.currentProfile === id) state.currentProfile = null;
          await refreshProfiles();
        } catch (err) {
          showIoError(String(err));
        }
        break;
      default:
        break;
    }
  });

  $("btn-import").addEventListener("click", importProfile);
  $("btn-import-pick").addEventListener("click", pickImportProfile);
  $("btn-export").addEventListener("click", exportProfile);

  // 证书的「选择…」按钮在动态渲染的表单里，走事件委托
  document.addEventListener("click", (e) => {
    const btn = e.target.closest("button[data-pick]");
    if (btn) pickCert(btn.dataset.pick);
  });

  // 向导
  $("wizard-close").addEventListener("click", closeModals);
  $("wizard-prev").addEventListener("click", () => {
    collect();
    editor.step = Math.max(1, editor.step - 1);
    renderWizard();
  });
  $("wizard-next").addEventListener("click", wizardNext);
  $("wizard-save").addEventListener("click", saveEditor);
  $("wizard-steps").addEventListener("click", (e) => {
    const step = e.target.closest(".step");
    if (!step) return;
    const target = Number(step.dataset.step);
    if (target > editor.step) return; // 只允许回看已完成步骤
    collect();
    editor.step = target;
    renderWizard();
  });

  // 编辑器
  $("editor-close").addEventListener("click", closeModals);
  $("editor-cancel").addEventListener("click", closeModals);
  $("editor-save").addEventListener("click", saveEditor);
  $("editor-validate").addEventListener("click", () => {
    validateTo($("editor-result"));
  });
  $("editor-test").addEventListener("click", () => {
    testTo($("editor-result"));
  });
  $("editor-nav").addEventListener("click", (e) => {
    const btn = e.target.closest("button[data-section]");
    if (!btn) return;
    collect();
    editor.section = btn.dataset.section;
    renderEditor();
  });

  // 表单联动：代理类型 / 全局传输变化时整段重绘
  for (const id of ["wizard-body", "editor-form"]) {
    $(id).addEventListener("change", (e) => {
      const field = e.target.dataset.field;
      if (field === "type" || field === "transport" || e.target.id === "f-transport") {
        collect();
        renderCurrentModal();
      }
    });
    $(id).addEventListener("click", (e) => {
      if (e.target.closest("#proxy-add")) {
        collect();
        editor.cfg.proxies.push(blankProxy());
        renderCurrentModal();
        return;
      }
      const remove = e.target.closest("[data-remove]");
      if (remove) {
        collect();
        editor.cfg.proxies.splice(Number(remove.dataset.remove), 1);
        renderCurrentModal();
      }
    });
  }

  $("close-to-tray").addEventListener("change", async (e) => {
    try {
      state.settings = await invoke("update_settings", {
        patch: { closeToTray: e.target.checked },
      });
    } catch (err) {
      console.error("保存设置失败", err);
    }
  });

  $("notifications").addEventListener("change", async (e) => {
    try {
      state.settings = await invoke("update_settings", {
        patch: { notifications: e.target.checked },
      });
    } catch (err) {
      console.error("保存通知设置失败", err);
      e.target.checked = !e.target.checked;
    }
  });

  $("autostart").addEventListener("change", async (e) => {
    try {
      state.settings = await invoke("update_settings", {
        patch: { autostart: e.target.checked },
      });
      // 以系统实际状态为准回填，失败时插件会保持原值
      e.target.checked = !!state.settings.autostart;
    } catch (err) {
      console.error("设置开机自启失败", err);
      e.target.checked = !e.target.checked;
    }
  });

  window.addEventListener("resize", () => drawTrafficChart());

  $("open-dir").addEventListener("click", () => invoke("reveal_config_dir"));

  $("update-check").addEventListener("click", checkUpdate);
  $("update-install").addEventListener("click", installUpdate);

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

// ---------- 自动更新 ----------

function setUpdateStatus(text) {
  $("update-status").textContent = text;
}

function setUpdateError(text) {
  const banner = $("update-error");
  banner.hidden = !text;
  banner.textContent = text || "";
}

async function checkUpdate() {
  const btn = $("update-check");
  btn.disabled = true;
  setUpdateError("");
  setUpdateStatus("正在检查…");
  try {
    const info = await invoke("check_update");
    $("update-install").hidden = !info.available;
    setUpdateStatus(
      info.available
        ? `发现新版本 v${info.version}（当前 v${info.current}）`
        : `已是最新版本（v${info.current}）`,
    );
  } catch (err) {
    $("update-install").hidden = true;
    setUpdateStatus("检查失败");
    setUpdateError(String(err));
  } finally {
    btn.disabled = false;
  }
}

async function installUpdate() {
  const install = $("update-install");
  const check = $("update-check");
  install.disabled = true;
  check.disabled = true;
  setUpdateError("");
  setUpdateStatus("正在下载…");
  try {
    // 成功后进程自动重启，这里正常不会返回
    await invoke("install_update");
  } catch (err) {
    setUpdateStatus("安装失败");
    setUpdateError(String(err));
    install.disabled = false;
    check.disabled = false;
  }
}

async function main() {
  bindEvents();
  applyTheme(localStorage.getItem(THEME_KEY) || "system");

  await listen("session://state", (event) => {
    const prevStage = state.status.stage;
    state.status = event.payload;
    if (event.payload.stage === "idle" && prevStage !== "idle") resetTraffic();
    render();
  });
  await listen("log://line", (event) => appendLog(event.payload));
  await listen("traffic://sample", (event) => onTraffic(event.payload));

  // 托盘「切换配置」子菜单生效后同步前端
  await listen("profiles://current", async (event) => {
    const id = event.payload;
    if (id === state.currentProfile) return;
    state.currentProfile = id;
    await loadCurrentConfig();
    renderProfiles();
  });

  // 托盘操作的错误提示
  await listen("app://toast", (event) => {
    const banner = $("last-error");
    banner.hidden = false;
    banner.textContent = String(event.payload);
    setTimeout(render, 4000);
  });

  // 启动静默检查发现的版本 / 下载进度
  await listen("update://available", (event) => {
    const info = event.payload;
    $("update-install").hidden = false;
    setUpdateStatus(`发现新版本 v${info.version}（当前 v${info.current}）`);
  });
  await listen("update://progress", (event) => {
    const { downloaded, total } = event.payload;
    const text =
      total && total > 0
        ? `${Math.min(100, Math.round((downloaded / total) * 100))}%（${formatBytes(downloaded)} / ${formatBytes(total)}）`
        : formatBytes(downloaded);
    setUpdateStatus(`正在下载 ${text}`);
  });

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
