"use strict";
const $ = (id) => document.getElementById(id);
const esc = (s) => String(s == null ? "" : s).replace(/[&<>"']/g, (c) =>
  ({ "&": "&amp;", "<": "&lt;", ">": "&gt;", '"': "&quot;", "'": "&#39;" }[c]));

const state = {
  page: "dashboard",
  sessions: [],
  tasks: [],
  stats: null,
  schedules: [],
  webhooks: [],
  boardView: "kanban",
  drawerKey: null,
  loggedIn: false,
};

const STATE_LABEL = { attention: "需要你", running: "运行中", queued: "排队", idle: "闲置", done: "已完结", archived: "已归档" };
const STATE_ORDER = ["attention", "running", "queued", "idle", "done", "archived"];
const TASK_LABEL = {
  pending: "待处理", queued: "排队", claimed: "已接单", running: "运行中",
  completed: "已完成", failed: "失败", error: "出错", cancelled: "已取消",
  interrupted: "已中断", timeout: "超时",
};
const WEEKDAY = ["周一", "周二", "周三", "周四", "周五", "周六", "周日"];

/* ---------------- 基础工具 ---------------- */
async function api(path, opts = {}) {
  const r = await fetch(path, { headers: { "Content-Type": "application/json" }, ...opts });
  const data = await r.json().catch(() => ({}));
  if (!r.ok) {
    const e = new Error(data.error || ("HTTP " + r.status));
    e.status = r.status;
    if (r.status === 401) showLogin();
    throw e;
  }
  return data;
}
function toast(msg, isErr) {
  const t = $("toast");
  t.textContent = msg;
  t.className = "toast" + (isErr ? " err" : "");
  t.hidden = false;
  clearTimeout(t._timer);
  t._timer = setTimeout(() => { t.hidden = true; }, 3200);
}
function banner(msg) {
  const b = $("banner");
  if (!msg) { b.hidden = true; return; }
  b.textContent = msg;
  b.hidden = false;
}
function absTime(epoch) {
  if (!epoch) return "-";
  return new Date(epoch * 1000).toLocaleString("zh-CN", { timeZone: "Asia/Shanghai", hour12: false });
}
function relTime(epoch) {
  if (!epoch) return "-";
  const d = Math.max(0, Date.now() / 1000 - epoch);
  if (d < 60) return "刚刚";
  if (d < 3600) return Math.floor(d / 60) + " 分钟前";
  if (d < 86400) return Math.floor(d / 3600) + " 小时前";
  if (d < 86400 * 30) return Math.floor(d / 86400) + " 天前";
  return absTime(epoch);
}
function timeCell(epoch) {
  return `<span title="${esc(absTime(epoch))}">${esc(relTime(epoch))}</span>`;
}
function fmtDur(s) {
  if (s == null || isNaN(s)) return "-";
  if (s < 1) return Math.round(s * 1000) + "ms";
  if (s < 60) return s.toFixed(1) + "s";
  return (s / 60).toFixed(1) + " 分钟";
}
function fmtPct(x) {
  if (x == null || isNaN(x)) return "-";
  return (x * 100).toFixed(1) + "%";
}
function fbCounts(fb) {
  fb = fb || {};
  return { good: fb.good != null ? fb.good : (fb.up || 0), bad: fb.bad != null ? fb.bad : (fb.down || 0) };
}
function stateBadge(s) {
  return `<span class="badge ${esc(s)}">${esc(STATE_LABEL[s] || s)}</span>`;
}
function taskBadge(s) {
  return `<span class="badge ${esc(s)}">${esc(TASK_LABEL[s] || s)}</span>`;
}
function sessionTitle(s) {
  return s.title || (s.chat_type === "p2p" ? "私聊会话" : "未命名会话");
}
function shortKey(k) {
  k = String(k || "");
  return k.length > 22 ? k.slice(0, 10) + "…" + k.slice(-6) : k;
}
function attentionText(s) {
  if (typeof s.attention === "string" && s.attention) return s.attention;
  if (s.attention) return "等待你处理";
  return "";
}
function sessionOps(s, inDrawer) {
  const key = esc(s.session_key);
  const locked = s.locked ? 1 : 0;
  const archBtn = s.state === "archived"
    ? `<button class="btn sm" data-action="restore" data-key="${key}">恢复</button>`
    : `<button class="btn sm" data-action="archive" data-key="${key}">归档</button>`;
  const lockBtn = locked
    ? `<button class="btn sm" data-action="unlock" data-key="${key}">解锁</button>`
    : `<button class="btn sm" data-action="lock" data-key="${key}">锁定</button>`;
  const insightBtn = inDrawer ? "" :
    `<button class="btn sm primary" data-action="insight" data-key="${key}">洞察</button>`;
  return `<div class="ops">
    <button class="btn sm" data-action="locate" data-key="${key}">定位</button>
    ${archBtn}${lockBtn}${insightBtn}</div>`;
}

/* ---------------- 登录 ---------------- */
function showLogin() {
  state.loggedIn = false;
  $("app").hidden = true;
  $("loginWrap").hidden = false;
}
async function showApp() {
  state.loggedIn = true;
  $("loginWrap").hidden = true;
  $("app").hidden = false;
  await refreshAll();
}
$("loginBtn").onclick = async () => {
  $("loginMsg").textContent = "";
  try {
    await api("/admin/login", { method: "POST", body: JSON.stringify({ api_key: $("apiKey").value.trim() }) });
    $("apiKey").value = "";
    await showApp();
  } catch (e) {
    $("loginMsg").textContent = "登录失败：" + e.message;
  }
};
$("apiKey").addEventListener("keydown", (e) => { if (e.key === "Enter") $("loginBtn").click(); });
$("logoutBtn").onclick = async () => {
  try { await api("/admin/logout", { method: "POST" }); } catch (e) { /* 忽略 */ }
  showLogin();
};

/* ---------------- 导航 ---------------- */
function gotoPage(page) {
  state.page = page;
  document.querySelectorAll("#nav button").forEach((b) =>
    b.classList.toggle("active", b.dataset.page === page));
  document.querySelectorAll(".page").forEach((p) => { p.hidden = p.id !== "page-" + page; });
  refreshPage();
}
document.querySelectorAll("#nav button").forEach((b) => {
  b.onclick = () => gotoPage(b.dataset.page);
});

/* ---------------- 数据加载 ---------------- */
async function loadHealth() {
  try {
    const d = await api("/readyz");
    $("health").textContent = "就绪 · 引擎 " + (d.engine || "-");
    $("health").className = "pill";
  } catch (e) {
    $("health").textContent = "未就绪";
    $("health").className = "pill bad";
  }
}
async function loadStats() {
  state.stats = await api("/admin/stats");
  renderDashboard();
  renderStatsPage();
  renderMonitor();
}
async function loadSessions() {
  const d = await api("/admin/sessions");
  state.sessions = d.sessions || [];
  renderBoard();
  renderDashboardAttention();
  renderWebhookSessionOptions();
}
async function loadTasks() {
  const d = await api("/admin/tasks");
  state.tasks = d.tasks || [];
  renderDashboardTasks();
}
async function loadSchedules() {
  const d = await api("/admin/schedules");
  state.schedules = d.schedules || [];
  renderSchedules();
}
async function loadWebhooks() {
  const d = await api("/admin/webhooks");
  state.webhooks = d.webhooks || [];
  renderWebhooks();
}
async function loadOutbox() {
  const d = await api("/admin/outbox");
  renderOutbox(d.pending || []);
}
async function guard(fn, label) {
  try { await fn(); banner(""); }
  catch (e) { if (e.status !== 401) banner(label + "加载失败：" + e.message); }
}
async function refreshPage() {
  if (!state.loggedIn) return;
  loadHealth();
  const p = state.page;
  if (p === "dashboard") { guard(loadStats, "统计"); guard(loadSessions, "会话"); guard(loadTasks, "任务"); }
  else if (p === "board") { guard(loadSessions, "会话"); }
  else if (p === "schedules") { guard(loadSchedules, "定时任务"); }
  else if (p === "stats") { guard(loadStats, "统计"); }
  else if (p === "monitor") { guard(loadStats, "监控"); guard(loadOutbox, "Outbox"); }
  else if (p === "bots") { guard(loadBots, "机器人"); }
  else if (p === "webhooks") { guard(loadWebhooks, "Webhook"); guard(loadSessions, "会话"); }
}
async function refreshAll() {
  await Promise.allSettled([loadHealth(), loadStats(), loadSessions(), loadTasks(), loadSchedules(), loadBots(), loadWebhooks(), loadOutbox()]);
}

/* ---------------- 工作台 ---------------- */
function statCard(num, lbl, cls) {
  return `<div class="stat-card ${cls || ""}"><div class="num">${esc(num)}</div><div class="lbl">${esc(lbl)}</div></div>`;
}
function renderDashboard() {
  const st = state.stats;
  if (!st) return;
  const t = st.tasks || {}, s = st.sessions || {}, sv = st.service || {};
  const hb = sv.heartbeat_age_s;
  $("dashStats").innerHTML = [
    statCard(sv.bots_online != null ? sv.bots_online : "-", "在线机器人"),
    statCard(s.attention != null ? s.attention : "-", "需要你处理", s.attention > 0 ? "warn" : "ok"),
    statCard(s.running != null ? s.running : "-", "运行中会话"),
    statCard(t.today_count != null ? t.today_count : "-", "今日任务"),
    statCard(fmtPct(t.today_success_rate), "今日成功率"),
    statCard(fmtDur(t.avg_elapsed_s), "平均耗时"),
    statCard(t.pending != null ? t.pending : "-", "待处理任务", t.pending > 0 ? "warn" : ""),
    statCard(hb == null ? "无心跳" : fmtDur(hb), "热备心跳年龄", hb == null || hb > 120 ? "warn" : "ok"),
  ].join("");
}
function renderDashboardAttention() {
  const el = $("dashAttention");
  const attn = state.sessions.filter((s) => s.state === "attention" || s.attention);
  const downs = (state.stats && state.stats.feedback && state.stats.feedback.recent_down) || [];
  let html = "";
  if (attn.length) {
    html += `<table><tr><th>会话</th><th>原因</th><th>最后活跃</th><th>操作</th></tr>` +
      attn.map((s) => `<tr>
        <td><b>${esc(sessionTitle(s))}</b><div class="sub">${esc(shortKey(s.session_key))}</div></td>
        <td>${esc(attentionText(s) || "需要你处理")}</td>
        <td>${timeCell(s.last_active_at)}</td>
        <td><div class="row-actions">
          <button class="btn sm primary" data-action="insight" data-key="${esc(s.session_key)}">查看</button>
          <button class="btn sm" data-action="locate" data-key="${esc(s.session_key)}">定位</button>
        </div></td></tr>`).join("") + "</table>";
  } else {
    html += `<p class="muted">没有等待你处理的会话。</p>`;
  }
  if (downs.length) {
    html += `<h3 style="margin-top:14px">最近差评</h3><table><tr><th>会话</th><th>问题</th><th>时间</th></tr>` +
      downs.slice(0, 5).map((d) => `<tr>
        <td>${esc(shortKey(d.session_key))}</td>
        <td>${esc(d.question || "-")}</td>
        <td>${timeCell(d.created_at)}</td></tr>`).join("") + "</table>";
  }
  el.innerHTML = html;
}
function retryBtn(t) {
  if (["running", "pending", "queued", "claimed"].includes(t.status)) return "";
  return `<button class="btn sm" data-action="retry" data-id="${esc(t.id)}">重试</button>`;
}
function taskTable(tasks, limit) {
  if (!tasks.length) return `<p class="muted">暂无任务。</p>`;
  return `<table><tr><th>任务</th><th>状态</th><th>耗时</th><th>创建时间</th><th>操作</th></tr>` +
    tasks.slice(0, limit).map((t) => `<tr>
      <td>${esc((t.prompt || "").slice(0, 80) || t.id)}<div class="sub">${esc(shortKey(t.session_key))}${t.error ? " · " + esc(t.error) : ""}</div></td>
      <td>${taskBadge(t.status)}</td>
      <td>${esc(fmtDur(t.elapsed))}</td>
      <td>${timeCell(t.created_at)}</td>
      <td><div class="row-actions">${retryBtn(t)}</div></td></tr>`).join("") + "</table>";
}
function renderDashboardTasks() {
  $("dashTasks").innerHTML = taskTable(state.tasks, 10);
}

/* ---------------- 会话看板 ---------------- */
$("viewKanban").onclick = () => { state.boardView = "kanban"; $("viewKanban").classList.add("active"); $("viewTable").classList.remove("active"); renderBoard(); };
$("viewTable").onclick = () => { state.boardView = "table"; $("viewTable").classList.add("active"); $("viewKanban").classList.remove("active"); renderBoard(); };
$("boardStateFilter").onchange = renderBoard;
$("boardSearch").oninput = renderBoard;
$("boardRefresh").onclick = () => guard(loadSessions, "会话");

function filteredSessions() {
  const f = $("boardStateFilter").value;
  const q = $("boardSearch").value.trim().toLowerCase();
  return state.sessions.filter((s) => {
    if (f && s.state !== f) return false;
    if (q && !(sessionTitle(s).toLowerCase().includes(q) || String(s.session_key).toLowerCase().includes(q))) return false;
    return true;
  });
}
function sessionCard(s) {
  const attn = attentionText(s);
  return `<div class="scard">
    <div class="t">${esc(sessionTitle(s))} ${s.locked ? '<span class="badge lock">已锁定</span>' : ""}</div>
    <div class="meta">
      ${stateBadge(s.state)} · 回合 ${esc(s.turns != null ? s.turns : "-")} · 上下文 ${esc(s.context_entries != null ? s.context_entries : "-")} 条<br>
      最后活跃 ${timeCell(s.last_active_at)} · ${esc(s.chat_type || "")} · ${esc(shortKey(s.session_key))}
      ${s.summary_preview ? `<br>摘要：${esc(String(s.summary_preview).slice(0, 60))}` : ""}
    </div>
    ${attn ? `<div class="attn">⚠ ${esc(attn)}</div>` : ""}
    ${sessionOps(s, false)}
  </div>`;
}
function renderBoard() {
  const list = filteredSessions();
  const el = $("boardBody");
  if (!state.sessions.length) { el.innerHTML = `<p class="muted">暂无会话。给飞书机器人发一条消息后会出现在这里。</p>`; return; }
  if (!list.length) { el.innerHTML = `<p class="muted">没有符合筛选条件的会话。</p>`; return; }
  if (state.boardView === "table") {
    el.innerHTML = `<div class="card"><table><tr><th>会话</th><th>状态</th><th>回合</th><th>上下文</th><th>最后活跃</th><th>操作</th></tr>` +
      list.map((s) => `<tr>
        <td><b>${esc(sessionTitle(s))}</b>${s.locked ? ' <span class="badge lock">已锁定</span>' : ""}<div class="sub">${esc(shortKey(s.session_key))}</div></td>
        <td>${stateBadge(s.state)}${attentionText(s) ? `<div class="sub" style="color:#c0392b">${esc(attentionText(s))}</div>` : ""}</td>
        <td>${esc(s.turns != null ? s.turns : "-")}</td>
        <td>${esc(s.context_entries != null ? s.context_entries : "-")} 条</td>
        <td>${timeCell(s.last_active_at)}</td>
        <td>${sessionOps(s, false)}</td></tr>`).join("") + "</table></div>";
    return;
  }
  el.innerHTML = `<div class="kanban">` + STATE_ORDER.map((st) => {
    const col = list.filter((s) => s.state === st);
    return `<div class="kcol"><h4>${esc(STATE_LABEL[st])}<span>${col.length}</span></h4>` +
      (col.length ? col.map(sessionCard).join("") : `<div class="empty">无</div>`) + "</div>";
  }).join("") + "</div>";
}

/* ---------------- 洞察抽屉 ---------------- */
async function openInsight(key) {
  state.drawerKey = key;
  const s = state.sessions.find((x) => x.session_key === key);
  $("drawerTitle").textContent = s ? sessionTitle(s) : "会话洞察";
  $("drawerBody").innerHTML = `<p class="muted">加载中…</p>`;
  $("drawer").hidden = false;
  $("drawerMask").hidden = false;
  const enc = encodeURIComponent(key);
  try {
    const [ins, turns] = await Promise.all([
      api(`/admin/sessions/${enc}/insight`),
      api(`/admin/sessions/${enc}/turns`),
    ]);
    renderInsight(key, s, ins, turns.turns || []);
  } catch (e) {
    $("drawerBody").innerHTML = `<p class="err">洞察加载失败：${esc(e.message)}</p>`;
  }
}
function renderInsight(key, s, ins, turns) {
  const fb = fbCounts(ins.feedback);
  const byStatus = (ins.tasks && ins.tasks.by_status) || {};
  const statusRows = Object.entries(byStatus).map(([st, v]) =>
    `<tr><td>${taskBadge(st)}</td><td>${esc(v.count)}</td><td>${esc(fmtDur(v.avg_elapsed_s))}</td></tr>`).join("");
  const recent = (ins.recent_tasks || []).map((t) =>
    `<tr><td>${esc((t.p || t.id || "").slice(0, 50))}</td><td>${taskBadge(t.status)}</td><td>${esc(fmtDur(t.elapsed))}</td><td>${timeCell(t.created_at)}</td></tr>`).join("");
  const turnHtml = turns.slice(-20).map((t) =>
    `<div class="turn"><span class="who">${t.role === "user" ? "用户" : "Muse"}</span><span class="when">${esc(absTime(t.created_at))}</span>
     <div class="body">${esc(String(t.content || "").slice(0, 500))}</div></div>`).join("");
  $("drawerBody").innerHTML = `
    ${s ? sessionOps(s, true) : ""}
    <dl class="kv" style="margin-top:12px">
      <dt>会话 ID</dt><dd>${esc(key)}</dd>
      <dt>状态</dt><dd>${s ? stateBadge(s.state) : "-"}</dd>
      <dt>总回合</dt><dd>${esc(ins.turns != null ? ins.turns : "-")}（用户 ${esc(ins.user_turns != null ? ins.user_turns : "-")}）</dd>
      <dt>首次活动</dt><dd>${esc(absTime(ins.first_at))}</dd>
      <dt>最近活动</dt><dd>${esc(absTime(ins.last_at))}</dd>
      <dt>任务成功率</dt><dd>${esc(fmtPct(ins.tasks && ins.tasks.success_rate))}</dd>
      <dt>反馈</dt><dd>👍 ${esc(fb.good)} · 👎 ${esc(fb.bad)}</dd>
    </dl>
    <h3>任务分布</h3>
    ${statusRows ? `<table><tr><th>状态</th><th>数量</th><th>平均耗时</th></tr>${statusRows}</table>` : `<p class="muted">暂无任务。</p>`}
    <h3 style="margin-top:14px">最近任务</h3>
    ${recent ? `<table><tr><th>任务</th><th>状态</th><th>耗时</th><th>时间</th></tr>${recent}</table>` : `<p class="muted">暂无任务。</p>`}
    <h3 style="margin-top:14px">最近回合</h3>
    ${turnHtml || `<p class="muted">暂无回合记录。</p>`}`;
}
function closeDrawer() {
  $("drawer").hidden = true;
  $("drawerMask").hidden = true;
  state.drawerKey = null;
}
$("drawerClose").onclick = closeDrawer;
$("drawerMask").onclick = closeDrawer;

/* ---------------- 定时任务 ---------------- */
function schedDesc(sc) {
  const tags = [];
  if (sc.calendar === "workday") tags.push("工作日");
  if (sc.silent) tags.push("静默");
  if (sc.until_done) tags.push("直到完成");
  let main;
  if (sc.cron_expr) main = "cron " + sc.cron_expr;
  else if (sc.kind === "daily") main = "每天 " + (sc.time_hhmm || "");
  else if (sc.kind === "weekly") main = (WEEKDAY[sc.weekday === 7 ? 6 : (sc.weekday || 0)] || "每周") + " " + (sc.time_hhmm || "");
  else if (sc.kind === "once") main = "一次 " + (sc.time_hhmm || "");
  else if (sc.kind === "interval" || sc.interval_sec) {
    const sec = sc.interval_sec || 0;
    main = sec >= 86400 ? "每 " + (sec / 86400) + " 天"
      : sec >= 3600 ? "每 " + (sec / 3600) + " 小时"
      : sec >= 60 ? "每 " + (sec / 60) + " 分钟" : "每 " + sec + " 秒";
  } else main = sc.kind || "-";
  return main + (tags.length ? "（" + tags.join(" · ") + "）" : "");
}
function renderSchedules() {
  const el = $("schedBody");
  if (!state.schedules.length) { el.innerHTML = `<p class="muted">暂无定时任务。在飞书里用 /schedule 创建。</p>`; return; }
  el.innerHTML = `<table><tr><th>计划</th><th>内容</th><th>下次运行</th><th>状态</th><th>操作</th></tr>` +
    state.schedules.map((sc) => `<tr>
      <td>${esc(schedDesc(sc))}<div class="sub">${esc(shortKey(sc.session_key))}${sc.fail_streak ? " · 连续失败 " + esc(sc.fail_streak) + " 次" : ""}</div></td>
      <td>${esc(String(sc.prompt || "").slice(0, 70))}</td>
      <td>${sc.enabled ? esc(absTime(sc.next_run_at)) : "-"}</td>
      <td>${sc.enabled ? '<span class="badge done">启用</span>' : '<span class="badge idle">暂停</span>'}</td>
      <td><div class="row-actions">
        ${sc.enabled
          ? `<button class="btn sm" data-action="sched-pause" data-id="${esc(sc.id)}">暂停</button>`
          : `<button class="btn sm" data-action="sched-resume" data-id="${esc(sc.id)}">恢复</button>`}
        <button class="btn sm" data-action="sched-run" data-id="${esc(sc.id)}">立即运行</button>
        <button class="btn sm danger" data-action="sched-delete" data-id="${esc(sc.id)}">删除</button>
      </div></td></tr>`).join("") + "</table>";
}

/* ---------------- 数据统计 ---------------- */
function renderStatsPage() {
  const st = state.stats;
  if (!st) return;
  const t = st.tasks || {}, s = st.sessions || {}, sc = st.schedules || {};
  const fb = fbCounts(st.feedback);
  const byStatus = t.by_status || {};
  const max = Math.max(1, ...Object.values(byStatus).map((v) => (typeof v === "object" ? v.count : v) || 0));
  const bars = Object.entries(byStatus).map(([k, v]) => {
    const n = typeof v === "object" ? (v.count || 0) : v;
    return `<div class="bar-row"><span>${esc(TASK_LABEL[k] || k)}</span><div class="bar"><div style="width:${Math.round(n / max * 100)}%"></div></div><span>${esc(n)}</span></div>`;
  }).join("");
  const downs = (st.feedback && st.feedback.recent_down) || [];
  $("statsBody").innerHTML = `
    <div class="stat-grid">
      ${statCard(t.today_count != null ? t.today_count : "-", "今日任务")}
      ${statCard(fmtPct(t.today_success_rate), "今日成功率")}
      ${statCard(fmtDur(t.avg_elapsed_s), "平均耗时")}
      ${statCard(t.pending != null ? t.pending : "-", "待处理")}
      ${statCard("👍 " + fb.good + " / 👎 " + fb.bad, "用户反馈")}
      ${statCard(s.total != null ? s.total : "-", "会话总数")}
      ${statCard(s.archived != null ? s.archived : "-", "已归档会话")}
      ${statCard(sc.enabled != null ? sc.enabled : "-", "启用中的定时任务")}
    </div>
    <div class="card"><h3>任务状态分布</h3>${bars || `<p class="muted">暂无数据。</p>`}</div>
    <div class="card"><h3>最近差评</h3>
      ${downs.length ? `<table><tr><th>会话</th><th>问题</th><th>时间</th></tr>` +
        downs.map((d) => `<tr><td>${esc(shortKey(d.session_key))}</td><td>${esc(d.question || "-")}</td><td>${timeCell(d.created_at)}</td></tr>`).join("") + "</table>"
        : `<p class="muted">暂无差评。</p>`}
    </div>
    <div class="card"><h3>会话与定时</h3>
      <dl class="kv">
        <dt>会话总数</dt><dd>${esc(s.total != null ? s.total : "-")}</dd>
        <dt>需要你处理</dt><dd>${esc(s.attention != null ? s.attention : "-")}</dd>
        <dt>运行中</dt><dd>${esc(s.running != null ? s.running : "-")}</dd>
        <dt>已归档</dt><dd>${esc(s.archived != null ? s.archived : "-")}</dd>
        <dt>下个定时触发</dt><dd>${esc(absTime(sc.next_run_at))}</dd>
      </dl>
    </div>`;
}

/* ---------------- 监控 ---------------- */
function renderMonitor() {
  const st = state.stats;
  if (!st) return;
  const sv = st.service || {}, t = st.tasks || {};
  const hb = sv.heartbeat_age_s;
  $("monitorStats").innerHTML = [
    statCard(sv.engine || "-", "引擎"),
    statCard(sv.bots_online != null ? sv.bots_online : "-", "机器人在线数"),
    statCard(hb == null ? "无心跳" : fmtDur(hb), "热备心跳年龄", hb == null || hb > 120 ? "warn" : "ok"),
    statCard(t.pending != null ? t.pending : "-", "待处理任务数", t.pending > 0 ? "warn" : "ok"),
  ].join("");
}
function renderOutbox(pending) {
  const el = $("outboxBody");
  if (!pending.length) { el.innerHTML = `<p class="muted">Outbox 为空，没有待处理任务。</p>`; return; }
  el.innerHTML = `<table><tr><th>任务</th><th>会话</th><th>创建时间</th></tr>` +
    pending.map((p) => `<tr>
      <td>${esc(String(p.prompt || p.id || "").slice(0, 80))}<div class="sub">${esc(p.id || "")}</div></td>
      <td>${esc(shortKey(p.session_key))}</td>
      <td>${timeCell(p.created_at)}</td></tr>`).join("") + "</table>";
}
$("outboxBtn").onclick = () => guard(loadOutbox, "Outbox");

/* ---------------- 机器人（保留原逻辑） ---------------- */
async function loadBots() {
  const d = await api("/admin/bots");
  $("bots").innerHTML = d.bots.length ? d.bots.map((b) =>
    `<div class="bot"><b>${esc(b.name || b.id)}</b> ${esc(b.brand)} · app ${esc(b.app_id)} · secret ${b.has_secret ? esc(b.app_secret_masked) : "无"} · ${b.enabled ? "启用" : "停用"} · CardKit ${b.cardkit_enabled ? "开" : "兼容模式"}</div>`).join("")
    : "还没有机器人。按 docs/FEISHU_SETUP.md 建好飞书应用后，在下面添加。";
}
$("addBotBtn").onclick = async () => {
  const csv = (v) => v.split(",").map((s) => s.trim()).filter(Boolean);
  try {
    await api("/admin/bots", { method: "POST", body: JSON.stringify({
      name: $("botName").value, app_id: $("botAppId").value.trim(),
      app_secret: $("botSecret").value, brand: $("botBrand").value,
      allowed_users: csv($("botAllowed").value), admin_users: csv($("botAdmins").value) }) });
    $("botMsg").textContent = "已添加";
    $("botSecret").value = "";
    guard(loadBots, "机器人");
  } catch (e) { $("botMsg").textContent = "失败：" + e.message; }
};

/* ---------------- Webhook ---------------- */
function renderWebhookSessionOptions() {
  const sel = $("whSession");
  const cur = sel.value;
  sel.innerHTML = state.sessions.length
    ? state.sessions.map((s) => `<option value="${esc(s.session_key)}">${esc(sessionTitle(s))}（${esc(shortKey(s.session_key))}）</option>`).join("")
    : `<option value="">暂无会话</option>`;
  if (cur) sel.value = cur;
}
function renderWebhooks() {
  const el = $("whList");
  if (!state.webhooks.length) { el.innerHTML = `<p class="muted">暂无 Webhook。</p>`; return; }
  el.innerHTML = `<table><tr><th>名称</th><th>目标会话</th><th>创建时间</th><th>最近使用</th><th>操作</th></tr>` +
    state.webhooks.map((w) => `<tr>
      <td>${esc(w.label || w.id)}</td>
      <td>${esc(shortKey(w.session_key))}</td>
      <td>${timeCell(w.created_at)}</td>
      <td>${w.last_used_at ? timeCell(w.last_used_at) : "从未"}</td>
      <td><button class="btn sm danger" data-action="wh-delete" data-id="${esc(w.id)}">删除</button></td></tr>`).join("") + "</table>";
}
$("whCreateBtn").onclick = async () => {
  const session_key = $("whSession").value;
  const label = $("whLabel").value.trim();
  if (!session_key) { toast("请先选择目标会话", true); return; }
  try {
    const d = await api("/admin/webhooks", { method: "POST", body: JSON.stringify({ session_key, label }) });
    const wh = d.webhook || {};
    const url = location.origin + "/webhook/" + (wh.token || "");
    $("whCreated").innerHTML = `<div class="token-box">
      <b>创建成功。</b>完整 POST 路径（只显示这一次，请立即保存）：<br>
      <code>${esc(url)}</code><br>
      <button class="btn sm" id="whCopyBtn">复制</button>
      <span class="muted">向该地址 POST JSON 即可把消息送进目标会话。</span></div>`;
    $("whCopyBtn").onclick = async () => {
      try { await navigator.clipboard.writeText(url); toast("已复制"); }
      catch (e) { toast("复制失败，请手动选中复制", true); }
    };
    $("whLabel").value = "";
    guard(loadWebhooks, "Webhook");
  } catch (e) { toast("创建失败：" + e.message, true); }
};

/* ---------------- Playground（保留原逻辑） ---------------- */
$("pgBtn").onclick = async () => {
  $("pgOut").textContent = "运行中…";
  try {
    const d = await api("/api/chat", { method: "POST", body: JSON.stringify({ text: $("pgText").value }) });
    $("pgOut").textContent = JSON.stringify(d, null, 2);
  } catch (e) { $("pgOut").textContent = "失败：" + e.message; }
};

/* ---------------- 全局搜索 ---------------- */
let searchTimer = null;
$("globalSearch").addEventListener("input", () => {
  clearTimeout(searchTimer);
  const q = $("globalSearch").value.trim();
  if (!q) { $("searchResults").hidden = true; return; }
  searchTimer = setTimeout(() => runSearch(q), 300);
});
$("globalSearch").addEventListener("blur", () => {
  setTimeout(() => { $("searchResults").hidden = true; }, 200);
});
async function runSearch(q) {
  const box = $("searchResults");
  box.hidden = false;
  box.innerHTML = `<div class="sr-empty">搜索中…</div>`;
  const ql = q.toLowerCase();
  const titleHits = state.sessions.filter((s) =>
    sessionTitle(s).toLowerCase().includes(ql) || String(s.session_key).toLowerCase().includes(ql));
  let contentHits = [];
  try {
    const d = await api("/admin/search?q=" + encodeURIComponent(q));
    contentHits = d.results || [];
  } catch (e) {
    box.innerHTML = `<div class="sr-empty">搜索失败：${esc(e.message)}</div>`;
    return;
  }
  const seen = new Set();
  const items = [];
  titleHits.forEach((s) => { seen.add(s.session_key); items.push({ key: s.session_key, title: sessionTitle(s), snippet: "会话 · " + (STATE_LABEL[s.state] || s.state) }); });
  contentHits.forEach((r) => {
    if (seen.has(r.session_key)) return;
    seen.add(r.session_key);
    items.push({ key: r.session_key, title: r.title || shortKey(r.session_key), snippet: (r.role === "user" ? "用户：" : "Muse：") + String(r.snippet || "").slice(0, 80) });
  });
  box.innerHTML = items.length
    ? items.slice(0, 12).map((it) => `<div class="sr-item" data-action="search-open" data-key="${esc(it.key)}">
        <div class="sr-title">${esc(it.title)}</div><div class="sr-snippet">${esc(it.snippet)}</div></div>`).join("")
    : `<div class="sr-empty">没有找到相关会话。</div>`;
}

/* ---------------- 操作（事件委托） ---------------- */
async function sessionAction(key, action, body) {
  const enc = encodeURIComponent(key);
  await api(`/admin/sessions/${enc}/${action}`, { method: "POST", body: JSON.stringify(body || {}) });
}
document.addEventListener("click", async (ev) => {
  const el = ev.target.closest("[data-action]");
  if (!el) return;
  const action = el.dataset.action;
  const key = el.dataset.key;
  const id = el.dataset.id;
  try {
    if (action === "insight" || action === "search-open") {
      if (action === "search-open") { gotoPage("board"); $("searchResults").hidden = true; }
      await openInsight(key);
    } else if (action === "locate") {
      await sessionAction(key, "locate");
      toast("已在飞书中定位该会话");
    } else if (action === "archive") {
      await sessionAction(key, "archive");
      toast("会话已归档");
      await guard(loadSessions, "会话");
      if (state.drawerKey === key) openInsight(key);
    } else if (action === "restore") {
      await sessionAction(key, "restore");
      toast("会话已恢复");
      await guard(loadSessions, "会话");
      if (state.drawerKey === key) openInsight(key);
    } else if (action === "lock") {
      await sessionAction(key, "lock", { locked: true });
      toast("会话已锁定");
      await guard(loadSessions, "会话");
      if (state.drawerKey === key) openInsight(key);
    } else if (action === "unlock") {
      await sessionAction(key, "lock", { locked: false });
      toast("会话已解锁");
      await guard(loadSessions, "会话");
      if (state.drawerKey === key) openInsight(key);
    } else if (action === "retry") {
      await api(`/admin/tasks/${encodeURIComponent(id)}/retry`, { method: "POST" });
      toast("已重新排队重试");
      await guard(loadTasks, "任务");
      guard(loadStats, "统计");
    } else if (action === "sched-pause" || action === "sched-resume" || action === "sched-run" || action === "sched-delete") {
      const op = action.slice(6);
      if (op === "delete" && !confirm("确定删除这个定时任务？")) return;
      await api(`/admin/schedules/${encodeURIComponent(id)}/${op}`, { method: "POST" });
      toast(op === "run" ? "已触发立即运行" : op === "delete" ? "已删除" : op === "pause" ? "已暂停" : "已恢复");
      await guard(loadSchedules, "定时任务");
    } else if (action === "wh-delete") {
      if (!confirm("确定删除这个 Webhook？删除后该路径立即失效。")) return;
      await api(`/admin/webhooks/${encodeURIComponent(id)}/delete`, { method: "POST" });
      toast("Webhook 已删除");
      await guard(loadWebhooks, "Webhook");
    }
  } catch (e) {
    toast("操作失败：" + e.message, true);
  }
});

/* ---------------- 自动刷新 ---------------- */
setInterval(() => {
  if (!state.loggedIn || !$("autoRefresh").checked) return;
  refreshPage();
}, 5000);

/* ---------------- 启动 ---------------- */
(async () => {
  try {
    await api("/admin/stats");
    await showApp();
  } catch (e) {
    showLogin();
    if (e.status && e.status !== 401) $("loginMsg").textContent = "服务连接异常：" + e.message;
  }
})();
