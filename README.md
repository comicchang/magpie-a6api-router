![A6API Router](docs/assets/a6api-router-banner.png)

# A6API Router

[中文](README.zh-CN.md) · [Install](docs/INSTALL.md) · [Configuration](docs/CONFIGURATION.md) · [Features](docs/FEATURES.md) · [Algorithms](docs/ALGORITHMS.md) · [Architecture](docs/ARCHITECTURE.md) · [Operations](docs/OPERATIONS.md) · [Troubleshooting](docs/TROUBLESHOOTING.md) · [Glossary](docs/GLOSSARY.md) · [Agent install](docs/AGENT-INSTALL.md)

A **Magpie** plugin for A6API: market intelligence, route-deviation analysis, and real usage evidence in one local dashboard.

> **Magpie** is the macOS app (CLI: `magpie`) that puts every coding agent behind one local OpenAI-compatible gateway. It hosts providers and plugins, keeps accounts signed in, records usage, and selects models per agent. Magpie is installed separately. This repository is a plugin, not a Magpie installer.

---

## Screenshots

*All screenshots use synthetic demo data.*

| Dashboard overview | Routing deviation & Pareto frontier | Usage & billing evidence |
|---|---|---|
| ![A6API Router dashboard](docs/assets/dashboard.png) | ![A6API Router routing view](docs/assets/routing.png) | ![A6API Router usage view](docs/assets/usage.png) |

---

## The three questions

The dashboard is organized around what you actually need to decide:

### 1. What does the market look like?

- channels in market, eligible channels, price band and effective-cost band per model;
- best cache, fastest first token, cheapest input, median success, median TTFT;
- suspicious fingerprints as a count, not a full-screen leaderboard;
- evidence freshness and unknown values kept as unknown, not zero.

### 2. How far is our routing from the market optimum?

- every channel gets the engine's final score `S` (lower is better);
- current pool's best channel vs the best eligible channel in the whole market;
- deviation ratio `S_pool / S_opt` (shown as ×), gap `g = ratio - 1`, `gapPct = g × 100`, replacement gain `R = 1 - S_opt / S_pool`;
- verdict: `g ≤ 5%` optimal, `R < 10%` acceptable, `R ≥ 10%` deviated (shown as “optimizable”), missing evidence unknown;
- expand a model for an aggregate 2D view: grey dots = quotable channels, blue rings = current pool selections, gold curve = cost/TTFT Pareto frontier. The chart header and `<desc>` report only totals: quotable quotes, selected, not selected, members missing coordinates, and ineligible channels that slipped into the pool. Per-channel tooltips and labels are omitted; chips carry only the selected channel id, cost, and TTFT.

### 3. What did we actually call?

- calls, settled cost, measured cache hit, P50 TTFT per model;
- channel split from charge rows (`#channel ×calls`);
- account wallet balance, billing protection, runway, circuits;
- time windows `1h / 6h / 24h / 7d`, default `6h`.

The supporting design is in [docs/FEATURES.md](docs/FEATURES.md) and [docs/ALGORITHMS.md](docs/ALGORITHMS.md).

---

## What Magpie gives you

- one local gateway (`127.0.0.1:3425/v1`) for every agent;
- a provider and account registry;
- a plugin host with pages, panels, options, and scheduled work;
- a local `usage.jsonl` ledger;
- per-agent model and routing configuration.

## What this plugin adds

- **Market view** — current channels, price/effective-cost bands, cache, success, latency.
- **Routing view** — pool membership, current pool best, market optimum, deviation, replacement gain, per-channel scores.
- **Usage view** — real calls, cache hit, TTFT, settled cost, channel split, account balance.
- **Automatic refresh** — the scheduler refreshes the dashboard snapshot and account cards every 10 minutes; the page reads local state only.
- **Automatic optimization** — market refresh, pool membership, slow-channel quarantine, bait quarantine.
- **Multi-account fail-over** — ordered accounts, cooldowns, strict credential isolation.
- **Billing protection** — passive event ledger, budget gates, circuits, runway alerts.

The plugin does not proxy inference traffic. Magpie or your relay plugin remains the data plane.

---

## Quick start

Prerequisites: macOS, Magpie installed, Python 3.10+, Node.js 20+ (Bun only for tests).

```bash
git clone https://github.com/comicchang/magpie-a6api-router.git
cd magpie-a6api-router

# 1. Install the plugin into Magpie
magpie plugin add "$PWD"

# 2. Create a private env file
install -m 600 .env.example ~/.config/magpie/a6api.env
$EDITOR ~/.config/magpie/a6api.env          # fill A6API_API_KEY and console auth

# 3. Point the plugin at it
magpie plugin options "A6API Router" '{"port":3481,"envFile":"'"$HOME"'/.config/magpie/a6api.env"}'

# 4. Open Magpie and reload the plugin
```

Open the **A6API Router** page in Magpie, or <http://127.0.0.1:3481/>. The page shows local state immediately; the scheduler refreshes the snapshot in the background. The refresh button runs the same read-only snapshot job immediately.

Full instructions: [docs/INSTALL.md](docs/INSTALL.md).

### Let an agent do it

Copy the prompt in [docs/AGENT-INSTALL.md](docs/AGENT-INSTALL.md) to a coding agent. It inspects the host, installs the plugin, creates a private env file, verifies the configuration, and stops before any write-side optimization.

---

## Configuration at a glance

```bash
A6API_API_KEY=sk-...
A6API_CONSOLE_API_KEY=...            # Bearer console key
A6API_MODELS=model-a,model-b         # optional; otherwise profiles/omp/models.yml
A6API_ACTIVE_MODEL_WINDOW_S=21600
```

Plugin options:

```json
{
  "port": 3481,
  "envFile": "~/.config/magpie/a6api.env",
  "models": "model-a,model-b",
  "scheduleOff": false,
  "statusStaleAfterSec": 1800
}
```

Full reference: [docs/CONFIGURATION.md](docs/CONFIGURATION.md).

---

## How it works

![A6API Router architecture overview](docs/assets/architecture-overview.svg)

```text
Magpie host
  └─ A6API Router plugin (index.mjs)
       ├─ local HTTP server 127.0.0.1:3481
       │    ├─ GET  /api/status              local snapshot only
       │    ├─ POST /api/status/refresh      explicit snapshot job
       │    ├─ GET  /api/billing-protection  local billing state only
       │    └─ GET  /usage-data.js           local usage.jsonl projection
       ├─ scheduler ──> a6api_maintenance.py
       │    └─ a6api-status every 10 min     snapshot + account cards
       └─ Python engine (engine/)
            ├─ account registry and fail-over
            ├─ market refresh and channel scoring
            ├─ pool planning and quarantine
            └─ passive billing guard
```

The page reads local state and never auto-fetches A6API. Background work is the scheduler's job; the UI stays cheap.

Details: [docs/ARCHITECTURE.md](docs/ARCHITECTURE.md).

---

## Scoring and deviation

Every channel gets one final score:

```text
S = (eff_cost × cache_bonus) / success × ttft_factor × tps_factor × recent_multiplier
cache_bonus = 1 - 0.15 × h
```

lower is better. `eff_cost` is the cache-adjusted effective cost for a standard workload (100k input, 4k output, 80% reusable, 100% cache discount); `h` is the cache-hit rate used for scoring, so a high-hit channel is cheaper at the same list price. `success` is the reliability posterior mean. Both latency factors are bounded. `recent_multiplier` is optional: a local recent-performance penalty between `1.0` and `1.30`, amplified by `1.35` around `1.0`, and it only lowers the score.

Routing deviation:

```text
deviation = S_pool / S_opt              # ratio, shown as ×
g = deviation - 1                       # gapPct = g × 100
R = 1 - S_opt / S_pool = g / (1 + g)    # replacement gain
```

`g ≤ 5%` is the optimal band. A 10% replacement gain corresponds to `g ≥ 11.11%`, not 10%.

Full formulas and thresholds: [docs/ALGORITHMS.md](docs/ALGORITHMS.md).

---

## Safety model

- HTTP server binds `127.0.0.1`, checks `Host` and `Origin`, requires CSRF on writes.
- Secrets stay in the env file or Magpie's account store; never in market caches, score caches, or logs.
- State and cache files are atomic and `0600`.
- `MAGPIE_A6_ROUTE_APPLY=0` keeps route-members/quarantine writes read-only; billing-guard has its own executor gate (`--apply --enable-executors` plus `~/.cache/magpie/billing-guard.executors-on`). `scheduleOff` stops the scheduler; `~/.cache/magpie/billing-guard.disabled` stops billing actions.
- Kill switches: `~/.cache/magpie/a6api-maintenance.disabled`, `~/.cache/magpie/billing-guard.disabled` (legacy `~/.cache/dotai/*.disabled` and `~/.local/share/dotai/...` paths are also respected automatically when no explicit override is set).
- Custom stations and compatibility settings live outside the repo in `~/.config/magpie/stations.json` (or `MAGPIE_STATIONS_FILE`); see [docs/CONFIGURATION.md](docs/CONFIGURATION.md#9-backward-compatibility), [docs/stations.schema.json](docs/stations.schema.json), and [stations.example.json](stations.example.json).

See [SECURITY.md](SECURITY.md).

---

## Development

```bash
bun test index.test.mjs page/usage-panel-logic.test.mjs
python3 -m pytest tests -q
python3 -m compileall -q engine scripts
```

The Python engine is a strict three-layer DAG. See [CONTRIBUTING.md](CONTRIBUTING.md).

---

## License

MIT. See [LICENSE](LICENSE) and [NOTICE](NOTICE). A6API is a third-party service; this project is an independent client and is not affiliated with A6API.

<!--
  Routing Fortune (run `make fortune` for more):
  Favor low-latency direct lanes, keep a safe backup pool width,
  and never fight a 429 head-on.
-->
