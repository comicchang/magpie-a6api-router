"use strict";

/**
 * Pure, framework-free A6API usage aggregation logic for A6API Router's Usage panel.
 *
 * Loaded directly as a classic `<script src="usage-panel-logic.js">` inside Magpie's
 * `sandbox allow-scripts` iframe (opaque origin, no CORS header) and re-exported as
 * pure ESM via `./usage-panel-logic.mjs` for Bun/Node unit tests.
 */
(function initA6apiUsageLogic(root) {
  const HTML_ESCAPE_MAP = {
    "&": "&amp;",
    "<": "&lt;",
    ">": "&gt;",
    "\"": "&quot;",
    "'": "&#39;",
  };

  function toFiniteNumber(v) {
    if (v === null || v === undefined || v === "") return 0;
    const n = Number(v);
    return Number.isFinite(n) ? n : 0;
  }

  function esc(v) {
    return String(v ?? "").replace(/[&<>"']/g, (c) => HTML_ESCAPE_MAP[c]);
  }

  function fmtTok(n) {
    const x = toFiniteNumber(n);
    if (x >= 1e6) return `${(x / 1e6).toFixed(2)}M`;
    if (x >= 1e3) return `${(x / 1e3).toFixed(1)}k`;
    return String(Math.round(x));
  }

  function fmtUsd(n) {
    const x = toFiniteNumber(n);
    if (x === 0) return "$0";
    return `$${x >= 10 ? x.toFixed(2) : x.toFixed(4)}`;
  }

  function stripA6apiPrefix(modelName) {
    const raw = String(modelName ?? "").trim();
    if (!raw) return "";
    if (/^a6api\//i.test(raw)) {
      return raw.slice(6).trim();
    }
    return raw;
  }

  function isA6apiEntry(m) {
    if (!m || typeof m !== "object") return false;
    const prov = String(m.provider ?? "").trim().toLowerCase();
    if (prov === "a6api") return true;
    const full = String(m.model || m.id || "").trim();
    return /^a6api\//i.test(full);
  }

  function aggregateA6apiDomainUsage(sidecar, period = "today") {
    if (!sidecar || typeof sidecar !== "object") return null;
    if (sidecar.source === "missing" || sidecar.source === "unreadable") return null;
    const periods = sidecar.periods;
    const bucket = periods && typeof periods === "object" ? periods[period] : null;
    if (!bucket || typeof bucket !== "object" || !Array.isArray(bucket.models)) return null;

    const models = [];
    let totalCalls = 0;
    let totalTok = 0;
    let totalCacheRead = 0;
    let totalCost = 0;

    for (const m of bucket.models) {
      if (!m || typeof m !== "object") continue;
      const model = String(m.bareModel || stripA6apiPrefix(m.model || m.id) || "").trim() || "unknown";
      const calls = toFiniteNumber(m.calls);
      const tokens = toFiniteNumber(
        m.tokens ?? (toFiniteNumber(m.input) + toFiniteNumber(m.output)),
      );
      const cacheRead = toFiniteNumber(m.cacheRead ?? m.cache_read);
      const cost = toFiniteNumber(m.cost);

      totalCalls += calls;
      totalTok += tokens;
      totalCacheRead += cacheRead;
      totalCost += cost;
      models.push({ model, calls, tokens, cacheRead, cost });
    }

    models.sort(
      (a, b) =>
        b.cost - a.cost ||
        b.tokens - a.tokens ||
        b.calls - a.calls ||
        a.model.localeCompare(b.model),
    );

    const accounts = [];
    if (Array.isArray(bucket.accounts)) {
      for (const a of bucket.accounts) {
        if (!a || typeof a !== "object") continue;
        const account = String(a.account ?? "default").trim() || "default";
        const calls = toFiniteNumber(a.calls);
        const tokens = toFiniteNumber(
          a.tokens ?? (toFiniteNumber(a.input) + toFiniteNumber(a.output)),
        );
        const cacheRead = toFiniteNumber(a.cacheRead ?? a.cache_read);
        const cost = toFiniteNumber(a.cost);
        accounts.push({ account, calls, tokens, cacheRead, cost });
      }
      accounts.sort(
        (a, b) =>
          b.cost - a.cost ||
          b.tokens - a.tokens ||
          b.calls - a.calls ||
          a.account.localeCompare(b.account),
      );
    }

    return {
      models,
      accounts,
      totalCalls,
      totalTok,
      totalCacheRead,
      totalCost,
      source: sidecar.source || "usage.jsonl",
    };
  }

  function aggregateA6apiSummaryFallback(usage) {
    const rawModels = Array.isArray(usage)
      ? usage
      : Array.isArray(usage?.models)
        ? usage.models
        : [];

    const byModel = new Map();
    let totalCalls = 0;
    let totalTok = 0;
    let totalCacheRead = 0;
    let totalCost = 0;

    for (const m of rawModels) {
      if (!isA6apiEntry(m)) continue;
      const model = stripA6apiPrefix(m.bareModel || m.model || m.id) || "unknown";
      const calls = toFiniteNumber(m.calls);
      const tokens = toFiniteNumber(
        m.tokens ??
          m.totalTokens ??
          ((toFiniteNumber(m.input) + toFiniteNumber(m.output)) ||
            (toFiniteNumber(m.inputTokens) + toFiniteNumber(m.outputTokens))),
      );
      const cacheRead = toFiniteNumber(m.cacheRead ?? m.cache_read);
      const cost = toFiniteNumber(m.cost ?? m.totalCost);

      totalCalls += calls;
      totalTok += tokens;
      totalCacheRead += cacheRead;
      totalCost += cost;

      const cur = byModel.get(model) || { model, calls: 0, tokens: 0, cacheRead: 0, cost: 0 };
      cur.calls += calls;
      cur.tokens += tokens;
      cur.cacheRead += cacheRead;
      cur.cost += cost;
      byModel.set(model, cur);
    }

    const models = [...byModel.values()].sort(
      (a, b) =>
        b.cost - a.cost ||
        b.tokens - a.tokens ||
        b.calls - a.calls ||
        a.model.localeCompare(b.model),
    );

    return {
      models,
      accounts: [],
      totalCalls,
      totalTok,
      totalCacheRead,
      totalCost,
      source: "usage:summary",
    };
  }

  function formatA6apiSummary({
    totalCalls = 0,
    totalTok = 0,
    totalCacheRead = 0,
    totalCost = 0,
  } = {}) {
    return `${toFiniteNumber(totalCalls)} 次 · ${fmtTok(totalTok)} tok · 缓存读 ${fmtTok(totalCacheRead)} · ${fmtUsd(totalCost)}`;
  }

  function renderA6apiAccountsHtml(accounts) {
    const list = Array.isArray(accounts) ? accounts : [];
    if (!list.length) return "";
    return list
      .map(
        (a) =>
          `<span class="acct-chip"><strong>${esc(a.account)}</strong><span class="mono muted">${toFiniteNumber(a.calls)} 次 · ${fmtTok(a.tokens)} tok · ${fmtUsd(a.cost)}</span></span>`,
      )
      .join("");
  }

  function renderA6apiModelsHtml(models) {
    const list = Array.isArray(models) ? models : [];
    if (!list.length) {
      return `<tr><td colspan="5" class="muted">今日暂无 A6API 调用</td></tr>`;
    }
    return list
      .map(
        (m) =>
          `<tr><td class="mono">${esc(m.model)}</td><td class="num">${toFiniteNumber(m.calls)}</td><td class="num">${fmtTok(m.tokens)}</td><td class="num">${fmtTok(m.cacheRead)}</td><td class="num">${fmtUsd(m.cost)}</td></tr>`,
      )
      .join("");
  }

  const api = Object.freeze({
    esc,
    fmtTok,
    fmtUsd,
    stripA6apiPrefix,
    isA6apiEntry,
    aggregateA6apiDomainUsage,
    aggregateA6apiSummaryFallback,
    formatA6apiSummary,
    renderA6apiAccountsHtml,
    renderA6apiModelsHtml,
  });

  if (root && typeof root === "object") {
    Object.defineProperty(root, "__A6API_USAGE_LOGIC__", {
      value: api,
      configurable: true,
      writable: false,
      enumerable: false,
    });
  }

  if (typeof module === "object" && module && typeof module.exports === "object") {
    module.exports = api;
  }
})(typeof globalThis !== "undefined" ? globalThis : window);
