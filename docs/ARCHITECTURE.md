# Architecture

The plugin is a Magpie host module plus a Python engine. The host owns the page, the local HTTP server, and the scheduler; the engine owns accounts, market data, ranking, pool writes, and billing evidence.

## 1. Components

```text
Magpie host
  └─ index.mjs                         plugin entry
       ├─ local HTTP server            127.0.0.1:3481
       ├─ page/                        dashboard and usage panel
       ├─ scheduler                   60s tick → a6api_maintenance.py
       └─ child process runner         python3 scripts/<cli>.py

Python engine
  ├─ engine/                          library modules
  ├─ engine/cli/                      CLI entrypoints
  ├─ scripts/                         compatibility entrypoints
  ├─ vendor/magpie-shared/            vendored runtime primitives
  └─ profiles/                        minimal standalone workspace marker
```

`scripts/` exists so the same command paths work inside a larger workspace and in this standalone repository. Each file is a thin loader; the implementation lives in `engine/`.

## 2. Host layer (`index.mjs`)

Responsibilities:

- start the local HTTP server with `listenWithRetry` and background port takeover;
- serve static assets from a fixed allowlist;
- inject a CSRF token into the dashboard page;
- run the scheduler and validate completion packets;
- spawn Python CLIs with `MAGPIE_PYTHON` resolution;
- shut down child processes and timers when the host unloads.

Runtime options are handed to the Python layer through environment variables (`envFile`, `models`). A GUI app launched from Finder does not inherit a shell profile, so the plugin option is the portable path.

## 3. Local API

| Route | Method | Behavior |
|---|---|---|
| `/` `/app` `/app.html` | GET | Dashboard HTML with CSRF meta. |
| `/index.html` | GET | Landing page. |
| `/app.js` `/boot.js` `/style.css` `/icon.svg` | GET | Static assets. |
| `/usage-panel.html` `/usage-panel.js` `/usage-panel-logic.js` | GET | Usage panel assets. |
| `/api/billing-protection` | GET | Local billing state, filtered to A6API and global circuits. |
| `/api/status` | GET | Local snapshot, `no-store`. |
| `/api/status/refresh` | POST | Runs `a6api_status.py --json --write-snapshot`, then returns the new snapshot. |
| `/api/optimize` | GET/POST | Pool convergence for every model or `models=a,b`; CSRF token required. Returns `status` plus the shared `optimize` field. |
| `/usage-data.js` | GET | Local `usage.jsonl` projection. `domain=all` requires a CSRF token. |

Security rules:

- listener binds `127.0.0.1`;
- `Host` must be loopback;
- `Origin`, when present, must be loopback;
- state-changing requests require `x-magpie-token`;
- responses are `no-store` and `nosniff`.

The refresh path is the only route that performs remote reads. The page and its timers never fetch A6API directly.

### Status response envelope and `optimize`

`/api/status`, `/api/status/refresh`, and every `/api/optimize` response that carries a `status` object share one envelope:

```text
{ ok, stale, imported_at, source: { kind: "local-snapshot", age_s, stale }, data }
```

Each such response also carries a response-only `optimize` object. The host composes it at read time from the cooldown ledger `optimize.json` (next to `status.json`) and its own in-flight marker; it is never written into `status.json`.

| Field | Meaning |
|---|---|
| `cooldown_s` | Fixed all-models cooldown (`OPTIMIZE_COOLDOWN_S`, `600`). |
| `busy` | An optimize run is in flight on this host. |
| `all_remaining_s` | Seconds left on the all-models cooldown, from the ledger's `last_at`; `0` when free. |
| `models` | Map of model to remaining per-model seconds, from the ledger's `by_model`; `0` (or omitted) when free. |

The field is account-scoped against the snapshot's `data.accountId`. For account `acct`, `models` contains bare `model` keys plus `"acct:model"` entries belonging to that account; keys prefixed with other accounts are dropped. With no `accountId`, only bare keys appear. The page uses the field to pre-disable optimize buttons while a cooldown or run is active; the authoritative gate remains the `/api/optimize` check, which answers `cooldown` (with `retry_after_s`) or `busy`.

## 4. Engine layers

The Python engine is a strict three-layer DAG.

**Layer 1 — pure policy and math**

`routing_policy`, `channel_ranker`, `latency_gate`, `pool_preview`, `cache_hit_rate`, `cache_hit_stats`, `budget_eval`, `quality_signals`, `a6api_pool_ops`, `a6api_pool_gates`, `billing_event_norm`, `billing_tariff`, `a6api_recent_perf`.

No network, no CLI imports, no platform writes.

**Layer 2 — protocol and market adapters**

`a6api_http`, `station_adapters`, `billing_adapter`, `billing_adapters`, `a6api_channel_refresh`, `model_probe`, `probe_evidence`.

They translate HTTP and vendor payloads into the engine's data shapes.

**Layer 3 — state, orchestration, and CLIs**

`a6api_accounts`, `a6api_scope`, `a6api_score_cache`, `a6api_write_state`, `a6api_apply_exec`, `a6api_apply_helpers`, `a6api_measured_hits`, `a6api_migration`, `price_sink`, `catalog_publish`, `route_catalog`, `route_dispatch`, `route_alerts`, `switch_roles`, `hot_route`, `billing_*`, `engine/cli/*`.

They read and write local state, call the adapters, and expose commands.

The direction is one-way: no Layer 1 module imports a Layer 3 module. `CONTRIBUTING.md` keeps this rule in review.

## 5. Data flow

### Dashboard refresh

1. The scheduler's `a6api-status` stage runs every 10 minutes, or the user presses **Refresh**.
2. The CLI resolves the active account and reads catalog (`/api/pricing`), token quota (`/api/token/`), wallet (`/api/user/self`), channel market (`/api/marketplace/channels/search`), and subscriptions (`/api/subscriptions`).
3. It merges the local `a6api.channels.json` snapshot for pool members that the live listing does not return.
4. It computes per-channel final scores and per-model deviation against the market optimum.
5. It reads local `usage.jsonl` and charge rows for the usage windows.
6. `--write-status-snapshot` atomically writes `<cache>/a6api-router/status.json` (`0600`); `--write-snapshot` writes balance/charge/usage cards.
7. `GET /api/status` serves the snapshot; the page refreshes its local read every 5 minutes.

Per-surface failures degrade only that surface. The generic `provider-status` stage skips A6API; `a6api_status` is the sole writer for A6API snapshots and account cards.

### Market refresh and pool planning

1. `a6api_scope` resolves this machine's models.
2. `a6api_route_pin.py refresh-channels` pulls the cheap end of the market per model and merges the snapshot.
3. `channel_ranker` scores channels; `a6api_pool_gates` derives gates and candidates.
4. `a6api_pool_ops` plans member additions and removals.
5. `a6api_apply_exec` writes add-before-remove, reads back, and records state.
6. The score cache is shared by every account on the machine.

### Billing guard

1. `billing_events` tails local routing logs, price-observation files, and charge snapshots.
2. It normalizes events into `route_event`, `charge_event`, and `price_observation`.
3. `billing_guard.gate()` is a pure function over evidence and injected context.
4. `billing_autopilot` plans L1 actions and enforces budget and idempotency.
5. `billing_switch` executes route or circuit changes.
6. `record_switch_applied()` is the only writer of the switch journal.

No decision step sends a probe.

## 6. Scheduler

`index.mjs` exposes one job, `a6api-maintenance`, with a 60-second tick and a 45-minute timeout. The Python orchestrator decides which stages are due.

Each stage:

- runs in a child process with a hard timeout;
- has its own interval, timeout, and kill switch;
- records `last_run_ts`, `last_error`, `fail_streak`, and `last_ok_ts`;
- retries failed stages with bounded backoff `120s / 300s / 600s`;
- reports a completion packet with `status` and an exit code that the host validates.

The standalone build only includes stages whose scripts are present in this repository. `a6api-status` is the only stage that writes the dashboard snapshot; it runs every 600 seconds and has a 180-second timeout.

## 7. State layout

| Layer | Path | Writer |
|---|---|---|
| Market snapshot | `<state>/pricing-evidence/a6api.channels.json` | `a6api_channel_refresh` |
| Score cache | `<state>/pricing-evidence/a6api.channel-scores.json` | `a6api_score_cache` |
| Account state | `<state>/billing-guard/a6api-accounts-state.json` | `a6api_accounts` |
| Write gate | `<state>/billing-guard/route_write_state*.json` | `a6api_write_state` |
| Events | `<state>/billing-guard/events-*.jsonl` | `billing_events` |
| Charges | `<state>/billing-guard/charge_snapshot.json` | `a6api_status` |
| Status snapshot | `<cache>/a6api-router/status.json` | `a6api_status` (stage or explicit refresh) |
| Usage cards | `<state>/billing-guard/usage-snapshots.json` | `a6api_status` |
| Maintenance state | `<cache>/a6api-maintenance/state.json` | `a6api_maintenance` |
| Completions | `<cache>/a6api-sched/completions.jsonl` | `index.mjs` |

Atomic write pattern: temp file in the same directory, `fsync`, `chmod 0600`, `os.replace`.

## 8. Standalone compatibility

`profiles/components.json` marks this repository as a minimal workspace. That lets `find_repo_root()` succeed without a larger host checkout. `profiles/omp/models.yml.example` documents the optional model catalog.

The `scripts/` tree maps the historical entrypoint names (`scripts/a6api_status.py`, `scripts/provider_status.py`, and so on) onto `engine/cli/*`. This keeps documentation, scheduler argv, and operator muscle memory stable.

`scripts/libs/*` are shims for engine modules (including `yaml_compat` → `engine/_yaml_compat.py`). A few pure helpers (`env_names`, `role_routes`, `native_providers`, `setup_env`, `usage_snapshot`) are vendored because they are small and stdlib-only. `magpie_projection` is a minimal compatibility surface; full OMP route projection belongs to a larger workspace and is not required for the dashboard, accounts, market refresh, or pool planning.
