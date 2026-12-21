import { describe, it, expect } from "bun:test";
import { readFileSync } from "node:fs";
import { join } from "node:path";
import {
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
} from "./usage-panel-logic.mjs";
import { boot, formatOptimizeCooldown, load, optimizeRoutes } from "./app.js";

describe("a6api-router/page/usage-panel-logic.mjs", () => {
  describe("sidecar domain usage (window.__MAGPIE_DOMAIN_USAGE__)", () => {
    it("renders multi-account split and all >20 models without Top-20 truncation", () => {
      const models = Array.from({ length: 25 }, (_, i) => ({
        provider: "a6api",
        model: `a6api/model-${String(i + 1).padStart(2, "0")}`,
        bareModel: `model-${String(i + 1).padStart(2, "0")}`,
        calls: i + 1,
        errors: 0,
        input: (i + 1) * 1000,
        output: (i + 1) * 250,
        cacheRead: (i + 1) * 500,
        cacheWrite: 0,
        tokens: (i + 1) * 1250,
        cost: Number(((i + 1) * 0.01).toFixed(4)),
      }));

      const sidecar = {
        version: 1,
        domain: "a6api",
        generatedAt: "2026-11-25T10:00:00.000Z",
        source: "usage.jsonl",
        periods: {
          today: {
            calls: 325,
            errors: 0,
            input: 325000,
            output: 81250,
            cacheRead: 162500,
            cacheWrite: 0,
            tokens: 406250,
            cost: 3.25,
            models,
            stations: [],
            accounts: [
              {
                provider: "a6api",
                account: "Backup",
                calls: 25,
                errors: 0,
                input: 25000,
                output: 6250,
                cacheRead: 12500,
                cacheWrite: 0,
                tokens: 31250,
                cost: 0.25,
              },
              {
                provider: "a6api",
                account: "Primary",
                calls: 300,
                errors: 0,
                input: 300000,
                output: 75000,
                cacheRead: 150000,
                cacheWrite: 0,
                tokens: 375000,
                cost: 3.0,
              },
            ],
          },
        },
      };

      const agg = aggregateA6apiDomainUsage(sidecar, "today");
      expect(agg).not.toBeNull();
      expect(agg.source).toBe("usage.jsonl");
      expect(agg.models).toHaveLength(25);
      expect(agg.models[0].model).toBe("model-25");
      expect(agg.models[24].model).toBe("model-01");
      expect(agg.totalCalls).toBe(325);
      expect(agg.totalTok).toBe(406250);
      expect(agg.totalCacheRead).toBe(162500);
      expect(agg.totalCost).toBeCloseTo(3.25, 6);

      expect(agg.accounts.map((a) => a.account)).toEqual(["Primary", "Backup"]);
      expect(formatA6apiSummary(agg)).toBe("325 次 · 406.3k tok · 缓存读 162.5k · $3.2500");

      const acctHtml = renderA6apiAccountsHtml(agg.accounts);
      expect(acctHtml).toContain("Primary");
      expect(acctHtml).toContain("Backup");
      expect(acctHtml).toContain("$3.0000");

      const rowsHtml = renderA6apiModelsHtml(agg.models);
      expect(rowsHtml.match(/<tr>/g)).toHaveLength(25);
      expect(rowsHtml).toContain("model-01");
      expect(rowsHtml).toContain("model-25");
    });

    it("returns null when sidecar is missing or unreadable so usage:summary fallback runs", () => {
      expect(aggregateA6apiDomainUsage(null)).toBeNull();
      expect(aggregateA6apiDomainUsage(undefined)).toBeNull();
      expect(
        aggregateA6apiDomainUsage({ source: "missing", periods: { today: { models: [] } } }),
      ).toBeNull();
      expect(
        aggregateA6apiDomainUsage({ source: "unreadable", periods: { today: { models: [] } } }),
      ).toBeNull();
      expect(aggregateA6apiDomainUsage({ source: "usage.jsonl", periods: {} })).toBeNull();
    });
  });

  describe("usage:summary fallback", () => {
    it("reads Magpie real { model, calls, input, output, cost } rows and filters strictly to a6api", () => {
      const summary = {
        models: [
          { model: "a6api/claude-opus-5-5", calls: 10, input: 80000, output: 20000, cacheRead: 40000, cost: 1.2 },
          { model: "A6API/gpt-6.2-sol", calls: 4, input: 15000, output: 5000, cost: 0.3 },
          { provider: "a6api", model: "glm-5.3", calls: 6, inputTokens: 9000, outputTokens: 1000, cost: 0.05 },
          // Non-a6api models must be ignored
          { model: "other-relay/deepseek-v4", calls: 50, input: 200000, output: 50000, cost: 2.0 },
          { model: "relay-alpha/model-x", calls: 20, input: 100000, output: 10000, cost: 1.0 },
          { model: "bare-without-provider", calls: 5, input: 5000, output: 500, cost: 0.1 },
        ],
      };

      const agg = aggregateA6apiSummaryFallback(summary);
      expect(agg.source).toBe("usage:summary");
      expect(agg.accounts).toEqual([]);
      expect(agg.totalCalls).toBe(20);
      expect(agg.totalTok).toBe(130000);
      expect(agg.totalCacheRead).toBe(40000);
      expect(agg.totalCost).toBeCloseTo(1.55, 6);
      expect(agg.models.map((m) => m.model)).toEqual([
        "claude-opus-5-5",
        "gpt-6.2-sol",
        "glm-5.3",
      ]);
      expect(isA6apiEntry({ provider: "a6api", model: "glm-5.3" })).toBe(true);
      expect(isA6apiEntry({ model: "other-relay/glm-5.3" })).toBe(false);
      expect(stripA6apiPrefix("A6API/gpt-6.2-sol")).toBe("gpt-6.2-sol");
    });
  });

  describe("XSS escaping, empty states, and WKWebView / CSS constraints", () => {
    it("escapes HTML in account chips and model rows", () => {
      const xss = `<img src=x onerror="alert('xss')">&`;
      expect(esc(xss)).toBe("&lt;img src=x onerror=&quot;alert(&#39;xss&#39;)&quot;&gt;&amp;");

      const acctHtml = renderA6apiAccountsHtml([
        { account: xss, calls: 2, tokens: 1200, cacheRead: 0, cost: 0.01 },
      ]);
      expect(acctHtml).not.toContain("<img");
      expect(acctHtml).toContain("&lt;img src=x onerror=&quot;alert(&#39;xss&#39;)&quot;&gt;&amp;");

      const modelHtml = renderA6apiModelsHtml([
        { model: xss, calls: 2, tokens: 1200, cacheRead: 300, cost: 0.01 },
      ]);
      expect(modelHtml).not.toContain("<img");
      expect(modelHtml).toContain("&lt;img src=x onerror=&quot;alert(&#39;xss&#39;)&quot;&gt;&amp;");
    });

    it("renders clean empty states for accounts and models", () => {
      expect(renderA6apiAccountsHtml([])).toBe("");
      const emptyRows = renderA6apiModelsHtml([]);
      expect(emptyRows).toContain(`colspan="5"`);
      expect(emptyRows).toContain("今日暂无 A6API 调用");
      expect(fmtTok(0)).toBe("0");
      expect(fmtUsd(0)).toBe("$0");
    });

    it("usage-panel.html uses classic scripts only (no type=module) and real Magpie theme tokens", () => {
      const html = readFileSync(join(import.meta.dir, "usage-panel.html"), "utf8");
      expect(html).not.toMatch(/type\s*=\s*["']module["']/i);
      expect(html).not.toContain("--magpie-surface");
      expect(html).not.toContain("--magpie-border");
      expect(html).toContain(`<script src="http://127.0.0.1:3481/usage-data.js?domain=a6api"></script>`);
      expect(html).toContain(`<script src="usage-panel-logic.js"></script>`);
    });
  });
});

describe("a6api-router/page/app.js optimize cooldown", () => {
  it("formats remaining seconds into a short label and clamps invalid input", () => {
    expect(formatOptimizeCooldown(0)).toBe("");
    expect(formatOptimizeCooldown(-5)).toBe("");
    expect(formatOptimizeCooldown(null)).toBe("");
    expect(formatOptimizeCooldown(undefined)).toBe("");
    expect(formatOptimizeCooldown("abc")).toBe("");
    expect(formatOptimizeCooldown(1)).toBe("不到 1 分钟");
    expect(formatOptimizeCooldown(59)).toBe("不到 1 分钟");
    expect(formatOptimizeCooldown(60)).toBe("1 分钟");
    expect(formatOptimizeCooldown(600)).toBe("10 分钟");
    expect(formatOptimizeCooldown(3600)).toBe("1 小时");
    expect(formatOptimizeCooldown(7200)).toBe("2 小时");
    expect(formatOptimizeCooldown(3660)).toBe("2 小时");
    expect(formatOptimizeCooldown(Infinity)).toBe("");
    expect(formatOptimizeCooldown("")).toBe("");
  });

  it("shows cooldown before click and a disabled click never calls fetch", async () => {
    const stubPage = () => {
      const els = new Map();
      const events = [];
      const get = (id) => {
        if (!els.has(id)) {
          const attrs = new Map();
          els.set(id, {
            id,
            textContent: "",
            innerHTML: "",
            title: "",
            dataset: {},
            classList: { add() {}, remove() {} },
            setAttribute: (k, v) => attrs.set(k, String(v)),
            getAttribute: (k) => (attrs.has(k) ? attrs.get(k) : null),
            removeAttribute: (k) => attrs.delete(k),
            addEventListener: (ev, fn) => events.push({ id, ev, fn }),
            querySelector: () => null,
            querySelectorAll: () => [],
          });
        }
        return els.get(id);
      };
      return {
        get,
        events,
        doc: {
          getElementById: get,
          querySelector: () => null,
          querySelectorAll: () => [],
        },
      };
    };

    const env = {
      ok: true,
      stale: false,
      imported_at: "2026-12-03T00:00:00.000Z",
      source: { kind: "local-snapshot", age_s: 3, stale: false },
      data: {
        routing: {
          byModel: {
            "model-a": { verdict: "optimal", health: "ok", mode: "pool", memberCount: 2 },
            "model-b": { verdict: "optimal", health: "ok", mode: "pool", memberCount: 2 },
          },
        },
        optimize: {
          cooldown_s: 600,
          busy: false,
          all_remaining_s: 240,
          models: { "model-a": 600 },
        },
      },
    };

    const calls = [];
    const f = async (url) => {
      calls.push(String(url));
      const body = String(url).includes("/api/status") ? env : { ok: true, data: {} };
      return { ok: true, status: 200, json: async () => body };
    };

    const stub = stubPage();
    const prev = globalThis.document;
    globalThis.document = stub.doc;
    try {
      boot(f, { setInterval: () => 0 });
      await new Promise((r) => setTimeout(r, 0));
      const routeHtml = stub.get("routing").innerHTML;
      expect(routeHtml).toContain('data-optimize="model-a"');
      expect(routeHtml).toContain('aria-disabled="true"');
      expect(routeHtml).toContain('data-cooldown="600"');
      expect(routeHtml).toContain("冷却中，10 分钟后可再试");
      // 未冷却的模型保持常规提示/动作
      expect(routeHtml).toContain("点击手动优化 model-b");

      const all = stub.get("optimize");
      expect(all.getAttribute("aria-disabled")).toBe("true");
      expect(all.title).toContain("4 分钟后可再试");

      // 点击冷却中的模型按钮：只回显原因，不发请求
      const btn = {
        dataset: { optimize: "model-a", cooldown: "600" },
        classList: { add() {}, remove() {} },
        getAttribute: (k) => (k === "aria-disabled" ? "true" : null),
        setAttribute() {},
        removeAttribute() {},
        querySelector: () => null,
      };
      const click = stub.events.find((e) => e.id === "routing" && e.ev === "click");
      const before = calls.filter((u) => u.includes("/api/optimize")).length;
      click.fn({
        target: { closest: (sel) => (sel === "button[data-optimize]" ? btn : null) },
        preventDefault() {},
        stopPropagation() {},
      });
      expect(calls.filter((u) => u.includes("/api/optimize"))).toHaveLength(before);
      expect(stub.get("optimize-status").textContent).toBe("冷却中，10 分钟后可再试");

      // 直接调用同样短路；#optimize-status 缺失时也不抛
      await optimizeRoutes(["model-a"], f, btn);
      expect(calls.filter((u) => u.includes("/api/optimize"))).toHaveLength(before);
      globalThis.document = { getElementById: () => null, querySelector: () => null, querySelectorAll: () => [] };
      await expect(optimizeRoutes(["model-a"], f, btn)).resolves.toBeUndefined();
      expect(calls.filter((u) => u.includes("/api/optimize"))).toHaveLength(before);
    } finally {
      if (prev === undefined) delete globalThis.document;
      else globalThis.document = prev;
    }
  });

  it("reflects busy state on the all-models button without touching its label", async () => {
    const els = new Map();
    const get = (id) => {
      if (!els.has(id)) {
        const attrs = new Map();
        els.set(id, {
          id,
          textContent: "全部优化",
          innerHTML: "",
          title: "",
          dataset: {},
          classList: { add() {}, remove() {} },
          setAttribute: (k, v) => attrs.set(k, String(v)),
          getAttribute: (k) => (attrs.has(k) ? attrs.get(k) : null),
          removeAttribute: (k) => attrs.delete(k),
          addEventListener() {},
          querySelector: () => null,
          querySelectorAll: () => [],
        });
      }
      return els.get(id);
    };
    const prev = globalThis.document;
    globalThis.document = { getElementById: get, querySelector: () => null, querySelectorAll: () => [] };
    try {
      const f = async (url) => ({
        ok: true,
        status: 200,
        json: async () => (String(url).includes("/api/status")
          ? {
            ok: true,
            imported_at: "2026-12-03T00:00:00.000Z",
            source: { age_s: 1, stale: false },
            data: { optimize: { cooldown_s: 600, busy: true, all_remaining_s: 0, models: {} } },
          }
          : { ok: true, data: {} }),
      });
      await load(f);
      const all = get("optimize");
      expect(all.getAttribute("aria-disabled")).toBe("true");
      expect(all.title).toContain("正在优化");
      expect(all.textContent).toBe("全部优化");
    } finally {
      if (prev === undefined) delete globalThis.document;
      else globalThis.document = prev;
    }
  });
});

describe("a6api-router/page/app.js all-optimize confirmation", () => {
  const stubPage = (models = ["model-a", "model-b"]) => {
    const els = new Map();
    const events = [];
    const get = (id) => {
      if (!els.has(id)) {
        const attrs = new Map();
        const label = { textContent: "全部优化" };
        const el = {
          id,
          textContent: "",
          innerHTML: "",
          title: "",
          dataset: {},
          classList: { add() {}, remove() {} },
          setAttribute: (k, v) => attrs.set(k, String(v)),
          getAttribute: (k) => (attrs.has(k) ? attrs.get(k) : null),
          removeAttribute: (k) => attrs.delete(k),
          addEventListener: (ev, fn) => events.push({ id, ev, fn }),
          querySelector: (sel) => (id === "optimize" && sel === ".btn-label" ? label : null),
          querySelectorAll: () => [],
        };
        el.label = label;
        els.set(id, el);
      }
      return els.get(id);
    };
    const routingButtons = models.map((m) => ({ dataset: { optimize: m } }));
    return {
      get,
      events,
      doc: {
        getElementById: get,
        querySelector: () => null,
        querySelectorAll: (sel) => (sel === "button[data-optimize]" ? routingButtons : []),
      },
    };
  };

  const makeFetch = () => {
    const calls = [];
    const env = {
      ok: true,
      stale: false,
      imported_at: "2026-12-03T00:00:00.000Z",
      source: { kind: "local-snapshot", age_s: 3, stale: false },
      data: {
        routing: {
          byModel: {
            "model-a": { verdict: "optimal", health: "ok", mode: "pool", memberCount: 2 },
            "model-b": { verdict: "optimal", health: "ok", mode: "pool", memberCount: 2 },
          },
        },
        optimize: { cooldown_s: 600, busy: false, all_remaining_s: 0, models: {} },
      },
    };
    const f = async (url) => {
      calls.push(String(url));
      const body = String(url).includes("/api/status") ? env : { ok: true, data: {} };
      return { ok: true, status: 200, json: async () => body };
    };
    return { calls, f, optimizeCalls: () => calls.filter((u) => u.includes("/api/optimize")) };
  };

  const flush = () => new Promise((r) => setTimeout(r, 0));

  it("arms on the first all-models click and sends exactly one request on the second", async () => {
    const stub = stubPage();
    const { f, optimizeCalls } = makeFetch();
    const prev = globalThis.document;
    globalThis.document = stub.doc;
    try {
      boot(f, { setInterval: () => 0 });
      await flush();
      const click = stub.events.find((e) => e.id === "optimize" && e.ev === "click");
      const all = stub.get("optimize");
      const status = stub.get("optimize-status");

      click.fn();
      expect(optimizeCalls()).toHaveLength(0);
      expect(all.dataset.confirm).toBe("1");
      expect(all.label.textContent).toBe("确认全部优化");
      expect(status.textContent).toBe("将优化全部 2 个模型；5 秒内再次点击确认");

      click.fn();
      await flush();
      expect(optimizeCalls()).toHaveLength(1);
      expect(all.dataset.confirm).toBeUndefined();
      expect(all.label.textContent).toBe("全部优化");
    } finally {
      if (prev === undefined) delete globalThis.document;
      else globalThis.document = prev;
    }
  });

  it("resets the armed label and status when the 5s window lapses without a request", async () => {
    const stub = stubPage();
    const { f, optimizeCalls } = makeFetch();
    const prev = globalThis.document;
    const realSetTimeout = globalThis.setTimeout;
    let armed = null;
    globalThis.setTimeout = (fn, ms, ...rest) => {
      if (ms === 5000) {
        armed = fn;
        const handle = realSetTimeout(() => {}, 60000);
        handle.unref?.();
        return handle;
      }
      return realSetTimeout(fn, ms, ...rest);
    };
    globalThis.document = stub.doc;
    try {
      boot(f, { setInterval: () => 0 });
      await new Promise((r) => realSetTimeout(r, 0));
      const click = stub.events.find((e) => e.id === "optimize" && e.ev === "click");
      const all = stub.get("optimize");
      click.fn();
      expect(typeof armed).toBe("function");
      expect(all.dataset.confirm).toBe("1");

      armed();
      expect(all.dataset.confirm).toBeUndefined();
      expect(all.label.textContent).toBe("全部优化");
      expect(stub.get("optimize-status").textContent).toBe("");
      expect(optimizeCalls()).toHaveLength(0);
    } finally {
      globalThis.setTimeout = realSetTimeout;
      if (prev === undefined) delete globalThis.document;
      else globalThis.document = prev;
    }
  });

  it("cooldown guard wins: a disabled all-models click never arms confirmation", async () => {
    const stub = stubPage();
    const { f, optimizeCalls } = makeFetch();
    const prev = globalThis.document;
    globalThis.document = stub.doc;
    try {
      boot(f, { setInterval: () => 0 });
      await flush();
      const all = stub.get("optimize");
      all.setAttribute("aria-disabled", "true");
      all.dataset.cooldown = "240";
      const click = stub.events.find((e) => e.id === "optimize" && e.ev === "click");

      click.fn();
      await flush();
      expect(optimizeCalls()).toHaveLength(0);
      expect(all.dataset.confirm).toBeUndefined();
      expect(all.label.textContent).toBe("全部优化");
      expect(stub.get("optimize-status").textContent).toBe("冷却中，4 分钟后可再试");
    } finally {
      if (prev === undefined) delete globalThis.document;
      else globalThis.document = prev;
    }
  });

  it("per-model click still sends immediately", async () => {
    const stub = stubPage();
    const { f, optimizeCalls } = makeFetch();
    const prev = globalThis.document;
    globalThis.document = stub.doc;
    try {
      boot(f, { setInterval: () => 0 });
      await flush();
      const click = stub.events.find((e) => e.id === "routing" && e.ev === "click");
      const btn = {
        dataset: { optimize: "model-b" },
        classList: { add() {}, remove() {} },
        getAttribute: () => null,
        setAttribute() {},
        removeAttribute() {},
        querySelector: () => null,
      };
      click.fn({
        target: { closest: (sel) => (sel === "button[data-optimize]" ? btn : null) },
        preventDefault() {},
        stopPropagation() {},
      });
      await flush();
      expect(optimizeCalls()).toHaveLength(1);
      expect(optimizeCalls()[0]).toContain("models=model-b");
    } finally {
      if (prev === undefined) delete globalThis.document;
      else globalThis.document = prev;
    }
  });
});

describe("a6api-router/page/app.js cooldown source contract", () => {
  const src = readFileSync(join(import.meta.dir, "app.js"), "utf8");

  it("renderRouting marks cooled models with aria-disabled/data-cooldown, and optimizeRoutes short-circuits on it", () => {
    const routing = src.slice(src.indexOf("function renderRouting(d)"), src.indexOf("const OPTIMIZE_BTN_TITLE"));
    expect(routing).toContain('aria-disabled="true"');
    expect(routing).toContain("data-cooldown");
    expect(src).toContain("renderOptimizeButton(d)");
    expect(src).toContain('btn.title = OPTIMIZE_BTN_TITLE');

    const optimize = src.slice(src.indexOf("export async function optimizeRoutes"), src.indexOf("export async function refreshBillingRemote"));
    const guard = optimize.indexOf('getAttribute?.("aria-disabled")');
    expect(guard).toBeGreaterThan(-1);
    expect(guard).toBeLessThan(optimize.indexOf("optimizeInFlight = true"));
  });
});

describe("a6api-router/page/app.js route chart aggregate contract", () => {
  const src = readFileSync(join(import.meta.dir, "app.js"), "utf8");

  it("routeScatter aggregates selected/not-selected/ineligible counts and carries them in <desc>", () => {
    const scatter = src.slice(src.indexOf("function routeScatter("), src.indexOf("function poolChips("));
    expect(scatter).toContain("notSelected");
    expect(scatter).toContain("badSelected");
    expect(scatter).toContain("<desc>");
    expect(scatter).toContain("aria-label=\"${esc(chartSummary)}\"");
  });

  it("routeScatter base points and selected rings carry no per-channel title or label", () => {
    const scatter = src.slice(src.indexOf("function routeScatter("), src.indexOf("function poolChips("));
    const dots = scatter.slice(scatter.indexOf("const dots = ordered.map"), scatter.indexOf('}).join("");'));
    expect(dots).not.toContain("<title>");
    expect(dots).not.toContain("plot-label");
    expect(scatter).not.toContain("<title>");
  });

  it("poolChips keeps only the selected channel id and cost/TTFT", () => {
    const chips = src.slice(src.indexOf("function poolChips("), src.indexOf("function renderRouting("));
    expect(chips).toContain("<b>#${esc(m.channel)}</b>");
    expect(chips).not.toContain("<title>");
    expect(chips).not.toContain("supplierShort");
  });
});
