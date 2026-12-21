/* A6API Router dashboard: market, routing deviation, and real usage.
 * Local-only by default. The only remote read is the explicit refresh button. */
"use strict";

const defaultFetch = (...args) => fetch(...args);

const ESC_MAP = { "&": "&amp;", "<": "&lt;", ">": "&gt;", '"': "&quot;", "'": "&#39;" };

export function esc(value) {
  return String(value ?? "—").replace(/[&<>"']/g, (c) => ESC_MAP[c]);
}

/** Magpie 侧边栏把页面放进 iframe，origin 是 3430 的服务代理；API 必须走同一服务前缀。 */
const SERVICE_BASE = (() => {
  try {
    const fromQuery = typeof location !== "undefined"
      ? new URLSearchParams(location.search).get("service") || ""
      : "";
    const fromBridge = typeof window !== "undefined" ? window.magpie?.service : "";
    const s = fromQuery || fromBridge || "";
    if (typeof s === "string" && /^https?:\/\//.test(s)) {
      const url = new URL(s, location.href);
      // 只信同源 service；URL 查询参数可能被外部链接伪造，不能把本地快照发到外站。
      if (url.origin === location.origin) return s.replace(/\/$/, "");
    }
  } catch { /* 非浏览器测试 */ }
  return "";
})();

/** 没有 service 前缀时保持相对 URL（直接 3481 打开与单元测试）。 */
const apiPath = (path) => (SERVICE_BASE ? `${SERVICE_BASE}${path}` : path);
let optimizeInFlight = false;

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
const VERDICT_ICON = { optimal: "✓", acceptable: "!", deviated: "✕", unknown: "?" };
const VERDICT_CLASS = { optimal: "ok", acceptable: "warn", deviated: "bad", unknown: "muted" };
const HEALTH_LABEL = { ok: "正常", partial: "部分异常", empty: "空池", unknown: "不可读" };
const MODE_LABEL = { manual: "手动池", auto: "自动池" };

function badge(text, cls = "") {
  return `<span class="badge ${cls}">${esc(text)}</span>`;
}

function buttonIcon(kind) {
  if (kind === "manual") {
    return `<svg class="btn-icon" viewBox="0 0 24 24" aria-hidden="true" fill="none" stroke="currentColor" stroke-width="1.8" stroke-linecap="round"><path d="M4 7h7M15 7h5M4 17h5M13 17h7M4 12h16"/><circle cx="13" cy="7" r="2"/><circle cx="11" cy="17" r="2"/></svg>`;
  }
  return `<svg class="btn-icon" viewBox="0 0 24 24" aria-hidden="true" fill="none" stroke="currentColor" stroke-width="1.8" stroke-linejoin="round"><path d="M13 2 4 14h6l-1 8 9-12h-6z"/></svg>`;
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
  const rawGap = Array.isArray(topCov.unguarded) && topCov.unguarded.length ? topCov.unguarded
    : (Array.isArray(cov.unguarded) ? cov.unguarded : []);
  const gap = rawGap.map((u) => {
    if (u && typeof u === "object") {
      const c = typeof u.carrier === "string" ? u.carrier.trim() : "";
      const m = typeof u.model === "string" ? u.model.trim() : "";
      return c && m ? `${c}/${m}` : (m || c || "unknown");
    }
    return String(u);
  });
  const gapText = gap.length > 6 ? `${gap.slice(0, 6).join(", ")} …等 ${gap.length} 项` : gap.join(", ");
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
    ["覆盖", `${covered}${gap.length ? ` · 未覆盖 ${gapText}` : ""}`],
    ["请求", s.observed_requests ?? "—"],
    ["最后事件", s.last_event_at ?? "—"],
  ];
  return `<div class="protection-row"><h3>账单防护 <span class="tag">a6api</span>
      <span class="sub">${esc(flags.join(" · "))}</span></h3>
      <div class="prot-grid">${items
        .map(([k, v]) => `<div class="prot-item"><span class="prot-k">${esc(k)}</span><span class="prot-v">${esc(v)}</span></div>`)
        .join("")}</div></div>`;
}

function jsonp(path) {
  return new Promise((resolve, reject) => {
    const name = `__a6api_${Date.now()}_${Math.floor(Math.random() * 1e6)}`;
    const script = document.createElement("script");
    const done = (fn, value) => {
      delete window[name];
      script.remove();
      fn(value);
    };
    window[name] = (data) => done(resolve, data);
    script.onerror = () => done(reject, new Error(`script load failed: ${script.src}`));
    script.src = `${path}${path.includes("?") ? "&" : "?"}callback=${name}`;
    document.head.appendChild(script);
  });
}

async function loadProtection(f = defaultFetch) {
  const el = document.getElementById("protection");
  if (!el) return;
  try {
    const res = await f(apiPath("/api/billing-protection"));
    el.innerHTML = protectionRow(await res.json());
  } catch (e) {
    try {
      el.innerHTML = protectionRow(await jsonp(apiPath("/api/billing-protection")));
    } catch (e2) {
      el.innerHTML = protectionRow({ data: { error: String(e2 || e) } });
    }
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
  const u6Spend = u6.costPartial ? `${fmtUsd(u6.costUsd)}*` : fmtUsd(u6.costUsd);
  const cards = [
    card("模型目录", `${catalog.modelCount ?? "—"} 个模型`, catalog.error ? catalog.error : "GET /api/pricing"),
    card("市场", `${market.channelCount ?? "—"} 渠道 / ${market.modelCount ?? "—"} 模型`, market.updatedAt ? `抓取 ${new Date(market.updatedAt * 1000).toLocaleTimeString()}` : "channels/search"),
    card("路由", `${counts.optimal}/${routes.length || 0} 最优带`, `可接受 ${counts.acceptable} · 可优化 ${counts.deviated} · 未知 ${counts.unknown}`),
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
    <div class="table-scroll">
      <table class="data-table compact">
        <thead><tr><th>模型</th><th class="num">渠道/合格</th><th>有效成本/工作负载</th><th>最高缓存</th><th>最快首字</th><th>最低输入价</th><th>成功率中位</th><th>P50 首字</th></tr></thead>
        <tbody>${rows}</tbody>
      </table>
    </div>`;
}

function routeBar(dev) {
  const v = num(dev);
  if (v == null) return `<span class="devbar muted">—</span>`;
  const pct = Math.max(2, Math.min(100, ((v - 1) / 0.2) * 100));
  const gain = 1 - 1 / v;
  const cls = (v - 1) <= 0.05 ? "ok" : gain < 0.10 ? "warn" : "bad";
  return `<span class="devbar ${cls}"><span style="width:${pct.toFixed(1)}%"></span></span>`;
}

/** 去掉 `optimal_not_in_pool` 这类实现细节；把证据码翻成用户能读的短句。 */
function reasonLabel(reason) {
  const raw = String(reason ?? "").trim();
  if (!raw) return "";
  const fixed = {
    score_incomplete: "评分证据不足",
    pool_members_ineligible: "池内成员不合格",
    member_face_unreadable: "成员信息不可读",
    empty_pool: "池内暂无成员",
    optimal_not_in_pool: "市场最优渠道未入池",
    pool_order_gap: "池内最优仍落后于市场最优",
  };
  if (fixed[raw]) return fixed[raw];
  if (raw.startsWith("members_ineligible:")) {
    return `池内不合格 ${raw.slice(19).split(",").filter(Boolean).map((x) => `#${x}`).join(" ")}`;
  }
  if (raw.startsWith("members_not_in_market:")) {
    return `池内不在市场 ${raw.slice(22).split(",").filter(Boolean).map((x) => `#${x}`).join(" ")}`;
  }
  return "状态待确认";
}

function reasonsText(reasons) {
  const seen = new Set();
  return (reasons || []).map(reasonLabel).filter((text) => {
    if (!text || seen.has(text)) return false;
    seen.add(text);
    return true;
  }).join(" · ");
}

/** 同时最小化成本与首字延迟的 Pareto 前沿；返回值按成本升序，可直接连成曲线。 */
function paretoFrontier(points) {
  const ordered = [...points].sort((a, b) => a.x - b.x || a.y - b.y);
  let bestY = Infinity;
  const front = [];
  for (const p of ordered) {
    if (p.y < bestY) {
      front.push(p);
      bestY = p.y;
    }
  }
  return front;
}

/** 单模型 2D 证据图：x=有效成本（越左越便宜），y=首字延迟（越下越快）。
 *  只保留三种信息：报价分布、当前已选中、成本/首字最优边界。 */
function routeScatter(model, r, channels) {
  const pts = (channels || []).map((c) => ({
    ...c,
    x: num(c.effCost),
    y: num(c.ttft),
  })).filter((c) => c.x != null && c.x > 0 && c.y != null && c.y > 0);
  if (!pts.length) return `<div class="empty">该模型缺少「有效成本 / 首字延迟」二维证据，无法落点。</div>`;

  const W = 760, H = 320, L = 56, R = 18, T = 18, B = 40;
  const pw = W - L - R, ph = H - T - B;
  const xs = pts.map((c) => c.x), ys = pts.map((c) => c.y);
  let xMin = Math.min(...xs), xMax = Math.max(...xs);
  let yMin = Math.min(...ys), yMax = Math.max(...ys);
  if (xMax <= xMin) { xMin *= 0.8; xMax *= 1.2; }
  if (yMax <= yMin) { yMin = Math.max(1, yMin - 100); yMax += 100; }
  let lx0 = Math.log10(xMin), lx1 = Math.log10(xMax);
  let ly0 = Math.log10(yMin), ly1 = Math.log10(yMax);
  const xPad = Math.max(0.015, (lx1 - lx0) * 0.04);
  const yPad = Math.max(0.015, (ly1 - ly0) * 0.04);
  lx0 -= xPad; lx1 += xPad; ly0 -= yPad; ly1 += yPad;
  const xOf = (v) => L + ((Math.log10(v) - lx0) / (lx1 - lx0)) * pw;
  const yOf = (v) => T + ph - ((Math.log10(v) - ly0) / (ly1 - ly0)) * ph;

  const pool = new Set((r.members || []).map((m) => Number(m.channel)));
  const selected = pts.filter((c) => pool.has(Number(c.channel)));
  const notSelected = Math.max(0, pts.length - selected.length);
  const missing = Math.max(0, (r.members || []).length - selected.length);
  const badSelected = selected.filter((c) => c.eligible === false).length;
  const frontier = paretoFrontier(pts);
  const frontierPath = frontier.length > 1
    ? `M ${frontier.map((c) => `${xOf(c.x).toFixed(1)} ${yOf(c.y).toFixed(1)}`).join(" L ")}`
    : "";
  const frontierPoint = frontier.length === 1
    ? `<g class="plot-frontier-single"><circle class="plot-frontier-point" cx="${xOf(frontier[0].x).toFixed(1)}" cy="${yOf(frontier[0].y).toFixed(1)}" r="4" /><text class="plot-frontier-label" x="${(xOf(frontier[0].x) + 7).toFixed(1)}" y="${(yOf(frontier[0].y) - 6).toFixed(1)}">Pareto</text></g>`
    : "";
  const total = (channels || []).length;
  const ordered = [...pts].sort((a, b) => Number(pool.has(Number(a.channel))) - Number(pool.has(Number(b.channel))));
  const xTicks = [0, 1 / 3, 2 / 3, 1].map((t) => 10 ** (lx0 + (lx1 - lx0) * t));
  const yTicks = [0, 1 / 3, 2 / 3, 1].map((t) => 10 ** (ly0 + (ly1 - ly0) * t));
  const grid = [
    ...xTicks.map((v) => `<line x1="${xOf(v).toFixed(1)}" y1="${T}" x2="${xOf(v).toFixed(1)}" y2="${T + ph}" />`),
    ...yTicks.map((v) => `<line x1="${L}" y1="${yOf(v).toFixed(1)}" x2="${L + pw}" y2="${yOf(v).toFixed(1)}" />`),
  ].join("");

  const dots = ordered.map((c) => {
    const isPool = pool.has(Number(c.channel));
    const x = xOf(c.x).toFixed(1), y = yOf(c.y).toFixed(1);
    return `<g class="plot-p ${isPool ? "pool" : "base"}">
      ${isPool ? `<circle class="plot-halo" cx="${x}" cy="${y}" r="7" />` : ""}
      <circle class="plot-dot" cx="${x}" cy="${y}" r="${isPool ? 3.4 : 2.6}" />
    </g>`;
  }).join("");

  const chartSummary = `可报价 ${total} 个，可落点 ${pts.length} 个，已选中 ${selected.length}，未选中 ${notSelected}`
    + `${missing ? `，缺坐标 ${missing}` : ""}${badSelected ? `，混入不合格 ${badSelected}` : ""}`
    + `；金色折线为成本×首字 Pareto 边界，越靠左下越便宜越快。`;

  return `<div class="scatter-wrap">
    <div class="scatter-head"><b>${esc(model)}</b><span>可报价 ${total} 个 · 可落点 ${pts.length} · 已选中 ${selected.length} · 未选中 ${notSelected}${missing ? ` · 缺坐标 ${missing}` : ""}${badSelected ? ` · 混入不合格 ${badSelected}` : ""} · 前沿 = 成本×首字 Pareto（非综合分）</span>
      <span class="plot-legend"><i class="lg base"></i>报价 <i class="lg ring"></i>已选中 <i class="lg line best"></i>Pareto 边界</span>
    </div>
    <svg class="scatter" viewBox="0 0 ${W} ${H}" role="img" aria-label="${esc(chartSummary)}">
      <desc>${esc(chartSummary)}</desc>
      <g class="plot-grid">${grid}</g>
      <path class="plot-frontier best" d="${frontierPath}" />${frontierPoint}
      <g class="plot-axis">
        <line x1="${L}" y1="${T + ph}" x2="${L + pw}" y2="${T + ph}" />
        <line x1="${L}" y1="${T}" x2="${L}" y2="${T + ph}" />
      </g>
      ${xTicks.map((v) => `<text class="tick" x="${xOf(v).toFixed(1)}" y="${T + ph + 16}">${fmtScore(v)}</text>`).join("")}
      ${yTicks.map((v) => `<text class="tick y" x="${L - 8}" y="${(yOf(v) + 3).toFixed(1)}">${Math.round(v)}</text>`).join("")}
      <text class="axis-name" x="${L + pw / 2}" y="${H - 3}">有效成本（USD / 10万输入 + 4k输出）</text>
      <text class="axis-name y" x="12" y="${T + ph / 2}" transform="rotate(-90 12 ${T + ph / 2})">首字延迟 ms（对数，越下越快）</text>
      ${dots}
    </svg>
  </div>`;
}

function poolChips(r, channels) {
  const byChannel = new Map((channels || []).map((c) => [Number(c.channel), c]));
  const members = r.members || [];
  if (!members.length) return `<div class="route-hint">池内暂无成员。</div>`;
  return `<div class="pool-chips">${members.map((m) => {
    const c = byChannel.get(Number(m.channel));
    return `<span class="pool-chip">
      <b>#${esc(m.channel)}</b>
      ${c ? `<span>${fmtScore(c.effCost)} · ${fmtMs(c.ttft)}</span>` : `<span class="muted">无市场数据</span>`}
    </span>`;
  }).join("")}</div>`;
}

function renderRouting(d) {
  const el = document.getElementById("routing");
  const legend = document.getElementById("routing-legend");
  if (!el) return;
  const routing = d.routing || {};
  const opt = d.optimize || {};
  if (legend) {
    legend.innerHTML = `${badge("偏差 ≤5% 最优带", "ok")} ${badge("替换收益 <10% 可接受", "warn")} ${badge("替换收益 ≥10% 可优化", "bad")} ${badge("证据不足", "muted")}`;
  }
  if (routing.error) {
    el.innerHTML = `<div class="empty">路由面不可读：${esc(routing.error)}</div>`;
    return;
  }
  const entries = Object.entries(routing.byModel || {});
  const openModels = typeof el.querySelectorAll === "function"
    ? new Set([...el.querySelectorAll("details.route[open]")].map((node) => node.dataset.model))
    : new Set();
  const tokErrs = Array.isArray(routing.tokenErrors) ? routing.tokenErrors.filter((e) => e && e.error) : [];
  const tokErrBanner = tokErrs.length
    ? `<div class="banner warn">部分 token 订阅拉取失败：${esc(tokErrs.map((e) => `token#${e.tokenId ?? "?"} ${e.error}`).join("；"))}</div>`
    : "";
  if (!entries.length) {
    const detail = tokErrs.length
      ? `：${tokErrs.map((e) => `token#${e.tokenId ?? "?"} ${e.error}`).join("；")}`
      : "（检查控制台凭据与 /api/subscriptions）";
    el.innerHTML = `<div class="empty">没有订阅池数据${esc(detail)}</div>`;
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
    const reasons = reasonsText([...(r.reasons || []), ...(r.healthReasons || [])]);
    const health = String(r.health || "ok");
    const healthCls = health === "ok" ? "ok" : health === "partial" ? "warn" : "muted";
    const healthLabel = HEALTH_LABEL[health] || health;
    const remain = Number(opt.models?.[model] || 0);
    const busy = opt.busy === true;
    const cooling = remain > 0 || busy;
    const coolTitle = remain > 0
      ? `冷却中，${formatOptimizeCooldown(remain)}后可再试`
      : "正在优化，请等待完成";
    return `<details class="route ${VERDICT_CLASS[verdict]}" data-model="${esc(model)}">
      <summary>
        <span class="route-model">${esc(model)}</span>
        <span>${badge(`${healthLabel} · ${MODE_LABEL[r.mode] || r.mode || "未知"}`, healthCls)} ${r.memberCount ?? "—"} 成员</span>
        <span>池 #${esc(r.poolBestChannel ?? "—")} <b>${current}</b></span>
        <span>最优 #${esc(r.optimalChannel ?? "—")} <b>${optimal}</b></span>
        <span class="route-dev" title="池内最优分 / 市场最优分${dev == null ? "：当前证据不一致，不计算" : ""}">${dev == null ? "—" : `${dev.toFixed(3)}×`} ${routeBar(dev)}</span>
        <span class="route-gap">收益 ${fmtGap(r.replacementGainPct)}</span>
        <button class="route-status status-action" type="button" data-optimize="${esc(model)}"${cooling ? ` aria-disabled="true" data-cooldown="${remain}"` : ""}
          title="${cooling ? esc(coolTitle) : `点击手动优化 ${esc(model)}（10 分钟冷却）`}"
          aria-label="状态 ${VERDICT_LABEL[verdict]}${reasons ? `，${reasons}` : ""}；点击手动优化 ${esc(model)}">
          <span class="status-head">
            ${badge(`${VERDICT_ICON[verdict]} ${VERDICT_LABEL[verdict]}`, VERDICT_CLASS[verdict])}
            <span class="status-cue">${buttonIcon("manual")}<span class="cue-label">优化</span></span>
          </span>
          ${reasons ? `<span class="status-reason" title="${esc(reasons)}">${esc(reasons)}</span>` : ""}
        </button>
      </summary>
      <div class="route-body">
        ${routeScatter(model, r, (d.market?.byModel?.[model] || {}).channels)}
        ${poolChips(r, (d.market?.byModel?.[model] || {}).channels)}
      </div>
    </details>`;
  }).join("");
  el.innerHTML = `${tokErrBanner}<div class="route-head"><span>模型</span><span>健康/池</span><span>池内最优</span><span>全市场最优</span><span>偏差 = 池内 / 市场</span><span>替换收益</span><span>状态 / 原因 / 优化</span></div>${rows}`;
  if (typeof el.querySelectorAll === "function") {
    for (const node of el.querySelectorAll("details.route")) {
      if (openModels.has(node.dataset.model)) node.open = true;
    }
  }
}

const OPTIMIZE_BTN_TITLE = "冷/热模型全部收敛到市场最优；10 分钟冷却";
const OPTIMIZE_LABEL = "全部优化";
const OPTIMIZE_CONFIRM_LABEL = "确认全部优化";
const OPTIMIZE_CONFIRM_MS = 5000;

let optimizeModelTotal = 0;
let optimizeConfirmTimer = null;
let optimizeConfirmStatus = "";

/** 全部优化是写操作：第一次点击只武装 5 秒确认窗，第二次才发请求。 */
function resetOptimizeConfirm(trigger, statusEl) {
  if (optimizeConfirmTimer) {
    clearTimeout(optimizeConfirmTimer);
    optimizeConfirmTimer = null;
  }
  if (trigger) {
    if (trigger.dataset) delete trigger.dataset.confirm;
    const label = trigger.querySelector?.(".btn-label") || null;
    if (label) label.textContent = OPTIMIZE_LABEL;
  }
  if (statusEl) statusEl.textContent = optimizeConfirmStatus;
  optimizeConfirmStatus = "";
}

/** 待优化模型数：优先数页面上的手动按钮，回退到最近一次渲染的模型数。 */
function optimizeModelTotalCount() {
  const viaDom = typeof document !== "undefined" && typeof document.querySelectorAll === "function"
    ? document.querySelectorAll("button[data-optimize]").length
    : 0;
  return viaDom || optimizeModelTotal;
}

/** 全部优化按钮：冷却/进行中置灰，否则恢复可点；不改 label 文案。 */
function renderOptimizeButton(d) {
  optimizeModelTotal = Object.keys(d?.routing?.byModel || {}).length;
  const btn = typeof document !== "undefined" ? document.getElementById("optimize") : null;
  if (!btn) return;
  const opt = d.optimize || {};
  const left = num(opt.all_remaining_s) ?? 0;
  const busy = opt.busy === true;
  if (busy || left > 0) {
    btn.setAttribute("aria-disabled", "true");
    btn.dataset.cooldown = left > 0 ? String(left) : "";
    btn.title = left > 0 ? `冷却中，${formatOptimizeCooldown(left)}后可再试` : "正在优化，请等待完成";
  } else {
    btn.removeAttribute("aria-disabled");
    delete btn.dataset.cooldown;
    btn.title = OPTIMIZE_BTN_TITLE;
  }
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

/** 优化冷却剩余秒数 → 简短中文；无效或 ≤0 返回空串（不提示冷却）。 */
export function formatOptimizeCooldown(seconds) {
  const s = Number(seconds);
  if (!Number.isFinite(s) || s <= 0) return "";
  if (s < 60) return "不到 1 分钟";
  if (s < 3600) return `${Math.ceil(s / 60)} 分钟`;
  return `${Math.ceil(s / 3600)} 小时`;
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
  renderOptimizeButton(d);
  renderUsage(d);
}

export async function load(f = defaultFetch, force = false) {
  if (optimizeInFlight && !force) return;
  void loadProtection(f);
  let env;
  try {
    const res = await f(apiPath("/api/status"));
    env = await res.json();
  } catch (e) {
    try {
      env = await jsonp(apiPath("/api/status"));
    } catch (e2) {
      env = { ok: false, stale: true, data: null, source: { kind: "local-snapshot", age_s: null, stale: true }, error: String(e2 || e) };
    }
  }
  render(env);
}

export async function optimizeRoutes(models = [], f = defaultFetch, trigger = null) {
  const statusEl = typeof document !== "undefined" ? document.getElementById("optimize-status") : null;
  if (trigger && trigger.getAttribute?.("aria-disabled") === "true") {
    // 冷却中/进行中的按钮不再发请求：只把原因回显到 #optimize-status。
    const coolS = Number(trigger.dataset?.cooldown);
    const msg = Number.isFinite(coolS) && coolS > 0
      ? `冷却中，${formatOptimizeCooldown(coolS)}后可再试`
      : "正在优化，请等待完成";
    if (statusEl) statusEl.textContent = msg;
    return;
  }
  if (trigger && trigger.id === "optimize") {
    if (trigger.dataset?.confirm === "1") {
      // 确认窗内第二次点击：撤掉提示，走正常优化路径。
      resetOptimizeConfirm(trigger, statusEl);
    } else {
      // 重新武装前清掉旧计时器，但保留当前状态文案作为回滚值。
      if (optimizeConfirmTimer) {
        clearTimeout(optimizeConfirmTimer);
        optimizeConfirmTimer = null;
      }
      if (trigger.dataset) trigger.dataset.confirm = "1";
      const label = trigger.querySelector?.(".btn-label") || null;
      if (label) label.textContent = OPTIMIZE_CONFIRM_LABEL;
      if (statusEl) {
        optimizeConfirmStatus = statusEl.textContent || "";
        statusEl.textContent = `将优化全部 ${optimizeModelTotalCount()} 个模型；5 秒内再次点击确认`;
      }
      optimizeConfirmTimer = setTimeout(() => {
        optimizeConfirmTimer = null;
        if (trigger.dataset?.confirm !== "1") return;
        resetOptimizeConfirm(trigger, statusEl);
      }, OPTIMIZE_CONFIRM_MS);
      optimizeConfirmTimer?.unref?.();
      return;
    }
  }
  if (optimizeInFlight) return;
  optimizeInFlight = true;
  const buttons = typeof document !== "undefined" && typeof document.querySelectorAll === "function"
    ? [...document.querySelectorAll("button[data-optimize], #optimize")]
    : [];
  for (const b of buttons) {
    b.setAttribute("aria-disabled", "true");
    b.dataset.busy = "1";
  }
  const status = statusEl;
  const busyText = models.length ? `正在手动优化 ${models[0]}…` : "正在优化全部模型…";
  if (status) status.textContent = busyText;
  let cue = null;
  let cueLabel = null;
  let cueText = "";
  let btnLabel = null;
  let btnText = "";
  if (trigger) {
    trigger.classList.add("is-pending");
    trigger.setAttribute("aria-busy", "true");
    cue = trigger.querySelector(".status-cue");
    cueLabel = cue?.querySelector(".cue-label") || null;
    if (cueLabel) {
      cueText = cueLabel.textContent;
      cueLabel.textContent = "优化中…";
    }
    btnLabel = trigger.querySelector(".btn-label") || null;
    if (btnLabel) {
      btnText = btnLabel.textContent;
      btnLabel.textContent = "优化中…";
    }
  }
  const csrf = document.querySelector?.('meta[name="magpie-csrf"]')?.getAttribute?.("content") || "";
  const params = new URLSearchParams();
  if (csrf) params.set("t", csrf);
  if (models.length) params.set("models", models.join(","));
  try {
    let body;
    if (SERVICE_BASE && typeof document !== "undefined") {
      body = await jsonp(`${apiPath("/api/optimize")}?${params}`);
    } else {
      const res = await f(`${apiPath("/api/optimize")}?${params}`, {
        method: "POST",
        headers: csrf ? { "x-magpie-token": csrf } : {},
      });
      body = await res.json().catch(() => null);
      if (!res.ok) throw new Error(body?.error || `HTTP ${res.status}`);
    }
    if (body?.ok === false) {
      const err = new Error(body?.message || body?.error || "optimize failed");
      err.code = body?.error;
      err.retryAfterS = body?.retry_after_s;
      err.partial = Boolean(body?.partial);
      throw err;
    }
    if (status) status.textContent = models.length ? `已优化 ${models[0]}` : "已优化全部模型";
    if (body?.status) render(body.status);
    else await load(f, true);
  } catch (e) {
    const msg = String(e?.message || e).slice(0, 160);
    const cooling = e?.code === "cooldown" || e?.code === "busy" || /刚优化过|正在优化|冷却/.test(msg);
    if (status) status.textContent = cooling ? msg : `优化失败：${msg}`;
    if (e?.partial) await load(f, true);
  } finally {
    optimizeInFlight = false;
    for (const b of buttons) {
      // 冷却中的按钮保持置灰：finally 只清本轮的 busy 态。
      delete b.dataset.busy;
      const cool = Number(b.dataset.cooldown || b.getAttribute?.("data-cooldown") || 0);
      if (Number.isFinite(cool) && cool > 0) {
        b.setAttribute("aria-disabled", "true");
      } else {
        b.removeAttribute("aria-disabled");
        if (b.id === "optimize") b.title = OPTIMIZE_BTN_TITLE;
      }
    }
    if (trigger) {
      trigger.classList.remove("is-pending");
      trigger.removeAttribute("aria-busy");
      if (cueLabel) cueLabel.textContent = cueText || "优化";
      if (btnLabel) btnLabel.textContent = btnText || "全部优化";
    }
  }
}

export async function refreshBillingRemote(f = defaultFetch) {
  const btn = document.getElementById("refresh-billing");
  if (!btn || btn.dataset.pending === "1") return;
  btn.dataset.pending = "1";
  const old = btn.textContent;
  btn.textContent = "刷新中…";
  const csrf = typeof document !== "undefined"
    ? document.querySelector?.('meta[name="magpie-csrf"]')?.getAttribute?.("content") || ""
    : "";
  try {
    let body;
    if (SERVICE_BASE && typeof document !== "undefined") {
      // 侧边栏 iframe 是 opaque origin，POST 会被 CORS/预检拦住；用带 CSRF 的 JSONP。
      body = await jsonp(`${apiPath("/api/status/refresh")}?t=${encodeURIComponent(csrf)}`);
    } else {
      const fetchOpts = csrf ? { method: "POST", headers: { "x-magpie-token": csrf } } : { method: "POST" };
      const res = await f(apiPath("/api/status/refresh"), fetchOpts);
      body = await res.json().catch(() => null);
      if (!res.ok) throw new Error(body?.error || `HTTP ${res.status}`);
    }
    if (body?.ok === false) throw new Error(body?.error || "refresh failed");
    const st = document.getElementById("billing-refresh-status");
    if (st) st.textContent = "已刷新";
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

export function boot(f = defaultFetch, timers = { setInterval }) {
  document.getElementById("refresh").addEventListener("click", () => void load(f));
  const rb = document.getElementById("refresh-billing");
  if (rb) rb.addEventListener("click", () => void refreshBillingRemote(f));
  const ob = document.getElementById("optimize");
  if (ob) ob.addEventListener("click", () => void optimizeRoutes([], f, ob));
  const routing = document.getElementById("routing");
  if (routing) routing.addEventListener("click", (event) => {
    const btn = event.target?.closest?.("button[data-optimize]");
    if (!btn) return;
    event.preventDefault();
    event.stopPropagation();
    void optimizeRoutes([btn.dataset.optimize], f, btn);
  });
  void load(f);
  timers.setInterval(() => void load(f), 300000);
}

if (typeof document !== "undefined") boot();
