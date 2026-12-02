/* A6API Router dashboard: market, routing deviation, and real usage.
 * Local-only by default. The only remote read is the explicit refresh button. */
"use strict";

const ESC_MAP = { "&": "&amp;", "<": "&lt;", ">": "&gt;", '"': "&quot;", "'": "&#39;" };

export function esc(value) {
  return String(value ?? "—").replace(/[&<>"']/g, (c) => ESC_MAP[c]);
}

const isNum = (v) => typeof v === "number" && Number.isFinite(v);

function num(value) {
  if (isNum(value)) return value;
  if (typeof value === "string" && value.trim() !== "" && Number.isFinite(Number(value))) return Number(value);
  return null;
}

function fmtScore(value) {
  const v = num(value);
  if (v == null) return "—";
  if (v === 0) return "0";
  if (Math.abs(v) >= 0.01) return v.toFixed(4);
  return v.toFixed(6);
}

function fmtUsd(value) {
  const v = num(value);
  return v == null ? "—" : `$${v.toFixed(4)}`;
}

function fmtPct(value, digits = 1) {
  const v = num(value);
  return v == null ? "—" : `${v.toFixed(digits)}%`;
}

function fmtMs(value) {
  const v = num(value);
  if (v == null) return "—";
  return v >= 1000 ? `${(v / 1000).toFixed(1)}s` : `${Math.round(v)}ms`;
}

function fmtTokens(value) {
  const v = num(value);
  if (v == null) return "—";
  if (v >= 1e9) return `${(v / 1e9).toFixed(2)}B`;
  if (v >= 1e6) return `${(v / 1e6).toFixed(2)}M`;
  if (v >= 1e3) return `${(v / 1e3).toFixed(1)}K`;
  return String(Math.round(v));
}

function fmtGap(value) {
  const v = num(value);
  if (v == null) return "—";
  return `${v > 0 ? "+" : ""}${v.toFixed(1)}%`;
}

function verdictOf(value) {
  const v = String(value || "unknown");
  if (v === "optimal" || v === "acceptable" || v === "deviated") return v;
  return "unknown";
}

const VERDICT_LABEL = { optimal: "最优带", acceptable: "可接受", deviated: "可优化", unknown: "证据不足" };
const VERDICT_CLASS = { optimal: "ok", acceptable: "warn", deviated: "bad", unknown: "muted" };

function badge(text, cls = "") {
  return `<span class="badge ${cls}">${esc(text)}</span>`;
}

function card(title, main, sub) {
  return `<div class="card"><div class="card-k">${esc(title)}</div><div class="card-v">${esc(main)}</div><div class="card-s">${esc(sub || "")}</div></div>`;
}

/** a6api 站级账单防护行：只读本地状态。 */
export function protectionRow(bp) {
  const d = bp?.data || {};
  const s = d.station;
  if (!s) {
    return `<div class="protection-row"><h3>账单防护 <span class="tag">a6api</span></h3>
      <div class="sub">${esc(d.error || "本地无 a6api 账单防护状态（未布防 / 尚无事件）")}</div></div>`;
  }
  const circuits = Array.isArray(s.active_circuits) ? s.active_circuits : [];
  const reasons = circuits.map((c) => `${c?.reason ?? "unknown"}${c?.model ? `:${c.model}` : ""}`).join(", ");
  const cov = s.guard_coverage || {};
  const topCov = d.guard_coverage || {};
  const gap = Array.isArray(topCov.unguarded) && topCov.unguarded.length ? topCov.unguarded
    : (Array.isArray(cov.unguarded) ? cov.unguarded : []);
  const covered = `${cov.protected ?? topCov.protected ?? 0}/${cov.total ?? topCov.total ?? 0}`;
  const flags = [
    s.armed === true ? "布防" : "未布防",
    d.disabled ? "开关关闭" : null,
    s.degraded || d.degraded ? "降级" : null,
    s.stale ? "事件陈旧" : null,
    s.balance_stale ? "余额陈旧" : null,
  ].filter(Boolean);
  const items = [
    ["状态", s.status ?? "unknown"],
    ["结算", fmtUsd(s.settled_usd)],
    ["估算", s.estimated_usd == null ? "—" : fmtUsd(s.estimated_usd)],
    ["余额", s.balance_stale ? "—" : fmtUsd(s.balance_usd)],
    ["耗尽", s.runway_h == null ? "—" : `${Number(s.runway_h).toFixed(1)}h`],
    ["缓存", s.cache_state ? `${s.cache_state}${s.cache_ratio == null ? "" : ` / ${Number(s.cache_ratio).toFixed(1)}%`}` : "—"],
    ["电路", circuits.length ? `${circuits.length} 开（${reasons}）` : "0"],
    ["覆盖", `${covered}${gap.length ? ` · 未覆盖 ${gap.join(", ")}` : ""}`],
    ["请求", s.observed_requests ?? "—"],
    ["最后事件", s.last_event_at ?? "—"],
  ];
  return `<div class="protection-row"><h3>账单防护 <span class="tag">a6api</span>
      <span class="sub">${esc(flags.join(" · "))}</span></h3>
      <div class="prot-grid">${items
        .map(([k, v]) => `<div class="prot-item"><span class="prot-k">${esc(k)}</span><span class="prot-v">${esc(v)}</span></div>`)
        .join("")}</div></div>`;
}

async function loadProtection(f = fetch) {
  const el = document.getElementById("protection");
  if (!el) return;
  try {
    const res = await f("/api/billing-protection");
    el.innerHTML = protectionRow(await res.json());
  } catch (e) {
    el.innerHTML = protectionRow({ data: { error: String(e) } });
  }
}

export function ageText(ageS) {
  if (ageS == null) return "未知时长";
  const v = Number(ageS);
  if (!Number.isFinite(v)) return "未知时长";
  const s = Math.max(0, v);
  if (s < 90) return `${Math.round(s)} 秒`;
  if (s < 5400) return `${Math.round(s / 60)} 分钟`;
  return `${(s / 3600).toFixed(1)} 小时`;
}

export function statusBanner(env) {
  const e = env && typeof env === "object" ? env : {};
  if (e.data == null) {
    return e.error
      ? { level: "error", ready: false, text: `本地快照不可读：${e.error}；点击「刷新账单（远端）」重建` }
      : { level: "warn", ready: false, text: "本地无状态快照：后台定时刷新，或点击「刷新账单（远端）」立即获取" };
  }
  const age = ageText(e.source?.age_s);
  const at = e.imported_at ? new Date(e.imported_at).toLocaleString() : "未知时间";
  return e.stale
    ? { level: "warn", ready: true, text: `本地快照陈旧（${age}前，${at}）：后台每 10 分钟刷新，或点击「刷新账单（远端）」立即更新` }
    : { level: "ok", ready: true, text: `本地快照 ${age}前（${at}）；后台每 10 分钟刷新，也可点击「刷新账单（远端）」` };
}

function renderSummary(d) {
  const catalog = d.catalog || {};
  const market = d.market || {};
  const routing = d.routing || {};
  const usage = d.usage || {};
  const routes = Object.values(routing.byModel || {});
  const counts = { optimal: 0, acceptable: 0, deviated: 0, unknown: 0 };
  for (const item of routes) counts[verdictOf(item.verdict)] += 1;
  const u6 = (usage.windows || {})["6h"] || {};
  const u6Coverage = usageCoverage(u6, 6 * 3600);
  const u6Spend = u6.costPartial ? `${fmtUsd(u6.costUsd)}（部分）` : fmtUsd(u6.costUsd);
  const u6Spend = u6.costPartial ? `${fmtUsd(u6.costUsd)}*` : fmtUsd(u6.costUsd);
  const cards = [
    card("模型目录", `${catalog.modelCount ?? "—"} 个模型`, catalog.error ? catalog.error : "GET /api/pricing"),
    card("市场", `${market.channelCount ?? "—"} 渠道 / ${market.modelCount ?? "—"} 模型`, market.updatedAt ? `抓取 ${new Date(market.updatedAt * 1000).toLocaleTimeString()}` : "channels/search"),
    card("路由", `${counts.optimal}/${routes.length || 0} 最优带`, `可接受 ${counts.acceptable} · 可优化 ${counts.deviated} · 未知 ${counts.unknown}`),
    card("近 6h 调用", `${u6.calls ?? "—"} 次 / ${u6Spend}`, `实测缓存 ${fmtPct(u6.cacheHitPct)} · 账单覆盖 ${u6Coverage.text}`),
    card("近 6h 调用", `${u6.calls ?? "—"} 次 / ${u6Spend}`, `实测缓存 ${fmtPct(u6.cacheHitPct)} · ${u6.costPartial ? "部分账单覆盖" : "账单覆盖"} ${u6Coverage.text}`),
    card("活跃账号余额", fmtUsd(d.wallet?.balanceUsd), `${d.accountId || "—"}${d.multiAccount?.label ? ` · ${d.multiAccount.label}` : ""}`),
  ];
  const el = document.getElementById("cards");
  if (el) el.innerHTML = cards.join("");
}

function priceBand(stats) {
  const low = num(stats?.ecMin);
  const med = num(stats?.ecMedian);
  if (low == null && med == null) return `<span class="muted">—</span>`;
  return `<span class="band">低 ${fmtScore(low)} · 中位 ${fmtScore(med)}</span>`;
}

function renderMarket(d) {
  const el = document.getElementById("market");
  if (!el) return;
  const market = d.market || {};
  const by = market.byModel || {};
  const routing = d.routing || {};
  const order = Object.keys(routing.byModel || {});
  const models = order.length ? order : Object.keys(by).slice(0, 30);
  if (!models.length) {
    el.innerHTML = `<div class="empty">暂无市场数据${market.error ? `：${esc(market.error)}` : ""}</div>`;
    return;
  }
  const rows = models.map((model) => {
    const b = by[model];
    if (!b) return `<tr><td>${esc(model)}</td><td colspan="6" class="muted">市场快照无该模型</td></tr>`;
    const bestCache = b.bestCache || {};
    const fastest = b.fastest || {};
    const cheapest = b.cheapest || {};
    return `<tr>
      <td class="model">${esc(model)}</td>
      <td class="num">${esc(b.count ?? "—")}<span class="muted">/${esc(b.eligibleCount ?? "—")}</span></td>
      <td>${priceBand(b.stats)}</td>
      <td>${bestCache.channel ? `#${esc(bestCache.channel)} ${fmtPct(bestCache.hit24)}` : "—"}</td>
      <td>${fastest.channel ? `#${esc(fastest.channel)} ${fmtMs(fastest.ttft)}` : "—"}</td>
      <td>${cheapest.channel ? `#${esc(cheapest.channel)} ${fmtScore(cheapest.in)}` : "—"}</td>
      <td class="muted">${fmtPct(b.stats?.medianSuccess)}</td>
      <td class="num">${fmtMs(b.stats?.medianTtft)}</td>
    </tr>`;
  }).join("");
  el.innerHTML = `<div class="market-meta">${esc(market.channelCount ?? "—")} 渠道 · ${esc(market.modelCount ?? "—")} 模型 · 可疑指纹 ${esc((market.suspicious || []).length)}</div>
    <table class="data-table compact">
      <thead><tr><th>模型</th><th class="num">渠道/合格</th><th>有效成本/工作负载</th><th>最高缓存</th><th>最快首字</th><th>最低输入价</th><th>成功率中位</th><th>P50 首字</th></tr></thead>
      <tbody>${rows}</tbody>
    </table>`;
}

function routeBar(dev) {
  const v = num(dev);
  if (v == null) return `<span class="devbar muted">—</span>`;
  const pct = Math.max(2, Math.min(100, ((v - 1) / 0.2) * 100));
  const gain = 1 - 1 / v;
  const cls = (v - 1) <= 0.05 ? "ok" : gain < 0.10 ? "warn" : "bad";
  return `<span class="devbar ${cls}"><span style="width:${pct.toFixed(1)}%"></span></span>`;
}

function channelRows(channels, poolSet = new Set()) {
  if (!Array.isArray(channels) || !channels.length) {
    return `<tr><td colspan="11" class="muted">市场快照无该模型渠道行</td></tr>`;
  }
  return channels.map((c) => {
    const eligible = c.eligible;
    const inPool = poolSet.has(c.channel);
    const status = eligible === false
      ? badge((c.reasons || []).join(",") || "淘汰", "bad")
      : eligible === true
        ? badge("合格", "ok")
        : badge((c.unknown || []).join(",") || "证据缺", "muted");
    const pool = inPool ? badge("池内", "ok") : "";
    return `<tr class="${eligible === false ? "row-out" : ""}">
      <td class="num">${esc(c.rank ?? "—")}</td>
      <td>#${esc(c.channel)}</td>
      <td class="supplier">${esc(c.supplier || "—")}</td>
      <td class="num">${fmtScore(c.in)}</td>
      <td class="num">${fmtScore(c.out)}</td>
      <td class="num">${fmtScore(c.cacheRead)}</td>
      <td class="num">${fmtPct(c.hit24)}</td>
      <td class="num">${fmtPct(c.succ)}</td>
      <td class="num">${fmtMs(c.ttft)}</td>
      <td class="num"${c.scoreSource === "display" ? ' title="展示分（非决策依据）"' : c.scoreSource === "decision" ? ' title="决策分"' : ""}><b>${fmtScore(c.score)}</b>${c.scoreSource === "display" ? '<span class="score-tag">展示</span>' : ""}</td>
      <td>${pool} ${status}</td>
    </tr>`;
  }).join("");
}

function renderRouting(d) {
  const el = document.getElementById("routing");
  const legend = document.getElementById("routing-legend");
  if (!el) return;
  const routing = d.routing || {};
  if (legend) {
    legend.innerHTML = `${badge("偏差 ≤5% 最优带", "ok")} ${badge("替换收益 <10% 可接受", "warn")} ${badge("替换收益 ≥10% 可优化", "bad")} ${badge("证据不足", "muted")}`;
  }
  if (routing.error) {
    el.innerHTML = `<div class="empty">路由面不可读：${esc(routing.error)}</div>`;
    return;
  }
  const entries = Object.entries(routing.byModel || {});
  if (!entries.length) {
    el.innerHTML = `<div class="empty">没有订阅池数据（检查控制台凭据与 /api/subscriptions）</div>`;
    return;
  }
  const rank = { deviated: 3, acceptable: 2, unknown: 1, optimal: 0 };
  entries.sort((a, b) => (rank[verdictOf(b[1].verdict)] - rank[verdictOf(a[1].verdict)])
    || (num(b[1].gapPct) ?? -1) - (num(a[1].gapPct) ?? -1));
  const rows = entries.map(([model, r]) => {
    const verdict = verdictOf(r.verdict);
    const current = r.poolBestScore == null ? "—" : fmtScore(r.poolBestScore);
    const optimal = r.optimalScore == null ? "—" : fmtScore(r.optimalScore);
    const dev = num(r.deviation);
    const reasons = (r.reasons || []).join(", ");
    const health = String(r.health || "ok");
    const healthCls = health === "ok" ? "ok" : health === "partial" ? "warn" : "muted";
    const poolSet = new Set((r.members || []).map((m) => m.channel));
    return `<details class="route ${VERDICT_CLASS[verdict]}">
      <summary>
        <span class="route-model">${esc(model)}</span>
        <span>${badge(`${health} · ${r.mode || "unknown"}`, healthCls)} ${r.memberCount ?? "—"} 成员</span>
        <span>池 #${esc(r.poolBestChannel ?? "—")} <b>${current}</b></span>
        <span>最优 #${esc(r.optimalChannel ?? "—")} <b>${optimal}</b></span>
        <span class="route-dev">${dev == null ? "—" : `${dev.toFixed(3)}×`} ${routeBar(dev)}</span>
        <span class="route-gap">收益 ${fmtGap(r.replacementGainPct)}</span>
        <span>${badge(VERDICT_LABEL[verdict], VERDICT_CLASS[verdict])}</span>
        <span class="muted route-reason">${esc(reasons)}</span>
      </summary>
      <div class="route-body">
        <div class="route-hint">池内成员：${(r.members || []).map((m) => `#${esc(m.channel)}${m.inMarket ? "" : "（不在市场快照）"}`).join(" · ") || "—"}</div>
        <table class="data-table channels">
          <thead><tr><th class="num">#</th><th>渠道</th><th>供应商</th><th class="num">输入</th><th class="num">输出</th><th class="num">缓存读</th><th class="num">命中</th><th class="num">成功率</th><th class="num">首字</th><th class="num">S</th><th>状态</th></tr></thead>
          <tbody>${channelRows((d.market?.byModel?.[model] || {}).channels, poolSet)}</tbody>
        </table>
      </div>
    </details>`;
  }).join("");
  el.innerHTML = `<div class="route-head"><span>模型</span><span>健康/池</span><span>池内最优</span><span>全市场最优</span><span>偏差</span><span>替换收益</span><span>判定</span><span>原因</span></div>${rows}`;
}

const SOURCE_LABEL = {
  local: "本地", local_only: "本地",
  console: "账单", billing: "账单", remote: "账单",
  mixed: "本地+账单", both: "本地+账单", hybrid: "本地+账单",
};

function epochSeconds(value) {
  const v = num(value);
  if (v == null || v <= 0) return null;
  return v > 1e12 ? v / 1000 : v;
}

function fmtDuration(seconds) {
  const s = num(seconds);
  if (s == null || s <= 0) return null;
  if (s < 90) return `${Math.round(s)}秒`;
  if (s < 3600) return `${Math.round(s / 60)}分钟`;
  if (s < 172800) {
    const h = s / 3600;
    const r = Math.round(h);
    return h >= 4 || Math.abs(h - r) < 0.1 ? `${r}小时` : `${h.toFixed(1)}小时`;
  }
  const d = s / 86400;
  const r = Math.round(d);
  return d >= 10 || Math.abs(d - r) < 0.1 ? `${r}天` : `${d.toFixed(1)}天`;
}

function fmtClock(value) {
  const sec = epochSeconds(value);
  if (sec == null) return null;
  const d = new Date(sec * 1000);
  if (!Number.isFinite(d.getTime())) return null;
  const pad = (n) => String(n).padStart(2, "0");
  const hm = `${pad(d.getHours())}:${pad(d.getMinutes())}`;
  return d.toDateString() === new Date().toDateString()
    ? hm
    : `${pad(d.getMonth() + 1)}-${pad(d.getDate())} ${hm}`;
}

function usageSource(u) {
  const raw = String(u.callsSource ?? "").trim();
  if (raw) {
    const mapped = SOURCE_LABEL[raw.toLowerCase().replace(/[\s-]+/g, "_")];
    if (mapped) return mapped;
    if (raw === "本地" || raw === "账单" || raw === "本地+账单") return raw;
  }
  const localCalls = num(u.callsLocal);
  const consoleCalls = num(u.callsConsole);
  if (localCalls != null && consoleCalls != null) {
    if (localCalls > 0 && consoleCalls > 0) return "本地+账单";
    if (consoleCalls > 0) return "账单";
    if (localCalls > 0) return "本地";
  }
  return null;
}

function usageCoverage(u, windowSeconds) {
  const partial = u.costPartial === true || u.costPartial === "true" || u.costPartial === 1;
  const from = epochSeconds(u.coverageFrom);
  const known = num(u.coverageSeconds);
  const fallback = !partial && u.costPartial === false ? num(windowSeconds) : null;
  const derived = from == null ? null : Math.max(0, Date.now() / 1000 - from);
  const seconds = derived ?? known ?? fallback;
  return { partial, from, text: fmtDuration(seconds) || (partial ? "部分" : "—") };
}

function usageMetaHtml(u, windowSeconds) {
  const cov = usageCoverage(u, windowSeconds);
  const source = usageSource(u);
  const title = (text) => (text ? ` title="${esc(text)}"` : "");
  const fromTitle = cov.from == null ? "" : new Date(cov.from * 1000).toLocaleString();
  const split = [
    num(u.callsLocal) == null ? null : `本地 ${num(u.callsLocal)}`,
    num(u.callsConsole) == null ? null : `账单 ${num(u.callsConsole)}`,
  ].filter(Boolean).join(" / ");
  return `<span class="usage-meta">${esc(u.calls ?? 0)} 次 · ${fmtUsd(u.costUsd)} · 缓存 ${fmtPct(u.cacheHitPct)}</span>
    <span class="usage-meta usage-coverage"${cov.partial ? ' data-partial="true"' : ""}${title(fromTitle)}>账单覆盖 ${esc(cov.text)} · <span${title(split)}>来源 ${esc(source ?? "—")}</span></span>`;
}

function lastChannelCell(item) {
  const channel = item.lastChannel;
  if (channel == null || channel === "") return `<td class="col-recent muted">—</td>`;
  const at = epochSeconds(item.lastAt);
  const clock = fmtClock(item.lastAt);
  const title = at == null ? "" : ` title="${esc(new Date(at * 1000).toLocaleString())}"`;
  return `<td class="col-recent"${title}>#${esc(channel)} · ${clock == null ? "—" : esc(clock)}</td>`;
}

function usageChannels(channels) {
  if (!Array.isArray(channels) || !channels.length) return `<span class="muted">—</span>`;
  return channels.map((c) => {
    const hit = c.cacheHitPct == null ? "" : ` · ${fmtPct(c.cacheHitPct)}`;
    return `<span class="chip">#${esc(c.channel)} ×${esc(c.calls)}${esc(hit)}</span>`;
  }).join(" ");
}

function usageTable(u) {
  const models = Object.entries(u.models || {});
  if (!models.length) return `<div class="empty">该窗口没有可读的 A6API 账单行</div>`;
  models.sort((a, b) => (b[1].calls || 0) - (a[1].calls || 0));
  const rows = models.map(([model, item]) => `<tr>
    <td class="model">${esc(model)}</td>
    <td class="num">${esc(item.calls ?? "—")}</td>
    <td class="num">${fmtUsd(item.costUsd)}</td>
    <td class="num">${fmtPct(item.cacheHitPct)}</td>
    <td class="num">${fmtMs(item.ttftP50)}</td>
    ${lastChannelCell(item)}
    <td>${usageChannels(item.channels)}</td>
  </tr>`).join("");
  return `<table class="data-table compact">
    <thead><tr><th>模型</th><th class="num">调用</th><th class="num">实付</th><th class="num">实测缓存</th><th class="num">P50 首字</th><th class="col-recent">最近渠道</th><th>渠道分流（按扣费行）</th></tr></thead>
    <tbody>${rows}</tbody>
  </table>`;
}

function renderUsage(d, preferredKey) {
  const el = document.getElementById("usage");
  if (!el) return;
  const usage = d.usage || {};
  if (usage.error) {
    el.innerHTML = `<div class="empty">调用面不可读：${esc(usage.error)}</div>`;
    return;
  }
  const windows = usage.windows || {};
  const key = windows[preferredKey] ? preferredKey : (windows["6h"] ? "6h" : (Object.keys(windows)[0] || "6h"));
  const selected = windows[key] || {};
  const windowSeconds = { "1h": 3600, "6h": 21600, "24h": 86400, "7d": 604800 }[key];
  const options = ["1h", "6h", "24h", "7d"].filter((w) => windows[w])
    .map((w) => `<option value="${w}"${w === key ? " selected" : ""}>${w}</option>`).join("");
  el.innerHTML = `<div class="usage-head">
      <label class="sub">时间窗 <select id="usage-window">${options}</select></label>
      ${usageMetaHtml(selected, windowSeconds)}
    </div>
    <div id="usage-table">${usageTable(selected)}</div>`;
  const sel = document.getElementById("usage-window");
  if (sel && typeof sel.addEventListener === "function") {
    sel.addEventListener("change", () => renderUsage(d, sel.value));
  }
}

function render(env, doc = document) {
  const view = statusBanner(env);
  const line = doc.getElementById("status-freshness");
  if (line) {
    line.textContent = view.text;
    line.dataset.level = view.level;
  }
  if (!view.ready) {
    const cards = doc.getElementById("cards");
    if (cards) {
      cards.innerHTML = `<div class="card"><div class="card-k">${view.level === "error" ? "本地快照不可读" : "本地无状态快照"}</div>` +
        `<div class="card-v">—</div><div class="card-s">${esc(view.text)}</div></div>`;
    }
    for (const id of ["market", "routing", "usage"]) {
      const el = doc.getElementById(id);
      if (el) el.innerHTML = `<div class="empty">${esc(view.text)}</div>`;
    }
    return;
  }
  const d = env.data || {};
  renderSummary(d);
  renderMarket(d);
  renderRouting(d);
  renderUsage(d);
}

export async function load(f = fetch) {
  void loadProtection(f);
  let env;
  try {
    const res = await f("/api/status");
    env = await res.json();
  } catch (e) {
    env = { ok: false, stale: true, data: null, source: { kind: "local-snapshot", age_s: null, stale: true }, error: String(e && e.message ? e.message : e) };
  }
  render(env);
}

export async function refreshBillingRemote(f = fetch) {
  const btn = document.getElementById("refresh-billing");
  if (!btn || btn.dataset.pending === "1") return;
  btn.dataset.pending = "1";
  const old = btn.textContent;
  btn.textContent = "刷新中…";
  try {
    const csrf = typeof document !== "undefined"
      ? document.querySelector?.('meta[name="magpie-csrf"]')?.getAttribute?.("content") || ""
      : "";
    const fetchOpts = csrf ? { method: "POST", headers: { "x-magpie-token": csrf } } : { method: "POST" };
    const res = await f("/api/status/refresh", fetchOpts);
    const body = await res.json().catch(() => null);
    if (!res.ok || body?.ok === false) throw new Error(body?.error || `HTTP ${res.status}`);
    await load(f);
  } catch (e) {
    const msg = String(e && e.message ? e.message : e);
    if (/^HTTP 40[45]/.test(msg)) {
      btn.textContent = "后端未就绪";
    } else {
      btn.textContent = old;
      console.error("refresh billing failed:", msg);
      const st = document.getElementById("billing-refresh-status");
      if (st) st.textContent = `刷新失败（保留旧快照）：${msg}`;
      else btn.title = `刷新失败：${msg}`;
    }
  } finally {
    btn.dataset.pending = "";
    if (btn.textContent === "刷新中…") btn.textContent = old;
  }
}

export function boot(f = fetch, timers = { setInterval }) {
  document.getElementById("refresh").addEventListener("click", () => void load(f));
  const rb = document.getElementById("refresh-billing");
  if (rb) rb.addEventListener("click", () => void refreshBillingRemote(f));
  void load(f);
  timers.setInterval(() => void load(f), 300000);
}

if (typeof document !== "undefined") boot();
