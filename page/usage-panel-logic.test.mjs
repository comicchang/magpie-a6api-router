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
          { model: "mify/deepseek-v4", calls: 50, input: 200000, output: 50000, cost: 2.0 },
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
      expect(isA6apiEntry({ model: "mify/glm-5.3" })).toBe(false);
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
