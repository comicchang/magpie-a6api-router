# Configuration

All configuration is local. Secrets belong in an env file outside the repository or in Magpie's account store, never in this repository.

## 1. Plugin options

Set them with `magpie plugin options "<plugin name>" '<json>'`.

| Option | Default | Purpose |
|---|---|---|
| `port` | `3481` | Local HTTP port, bound to `127.0.0.1`. |
| `envFile` | — | Absolute path to the env file. Exported as `MAGPIE_ENV_FILE` before the Python engine runs. |
| `models` | — | Comma-separated model IDs. Exported as `A6API_MODELS`. |
| `scheduleOff` | `false` | Stop the background scheduler. Same as `MAGPIE_A6_JOBS=0`. |
| `statusSnapshotPath` | `<cache>/a6api-router/status.json` | Override the status snapshot path. |
| `statusStaleAfterSec` | `1800` (30m) | Age after which `/api/status` marks the snapshot stale. |
| `billingStateDir` | `MAGPIE_BILLING_STATE_DIR` or shared default | Override the billing-guard state directory. |
| `requireCsrf` | `true` | Require a CSRF token for state-changing requests. Only disable for tests. |
| `csrfToken` | generated | Explicit CSRF token. |
| `listenRetryMs` | `250` | Retry interval while the port is busy. |
| `listenRetryWindowMs` | `5000` | Initial retry window. |
| `takeoverRetryMs` | `500` | Background port-takeover interval; `0` disables takeover. |

Example:

```json
{
  "port": 3481,
  "envFile": "~/.config/magpie/a6api.env",
  "models": "deepseek-v4.1-flash-1017,glm-5.3",
  "scheduleOff": false,
  "statusStaleAfterSec": 1800
}
```

## 2. Credentials

### Single account

| Variable | Meaning |
|---|---|
| `A6API_API_KEY` | Inference key for `/v1/*` and `/api/pricing`. |
| `A6API_CONSOLE_API_KEY` | Console Bearer key. Accepts `<token>` or `<uid>:<token>`. |
| `A6API_CONSOLE_TOKEN` | Alias for `A6API_CONSOLE_API_KEY`. |
| `A6API_CONSOLE_UID` | Numeric `New-Api-User` UID for cookie auth. |
| `A6API_TOKEN_NAME` | Token name hint for `/api/token/`. |
| `A6API_DEFAULT_TOKEN_NAME` | Default token name hint. Takes precedence over `MAGPIE_DEFAULT_TOKEN_NAME` / `DOTAI_DEFAULT_TOKEN_NAME` (fallback `dotai`; `find_token_id` also auto-matches `model_token` and sole enabled token). |

`auto` resolves a token in this order: exact token name, match the account's inference key with the `sk-` prefix stripped, then the sole enabled token. You normally do not need to set a name.

### Multiple accounts

| Variable | Meaning |
|---|---|
| `A6API_ACCOUNTS` | Ordered comma-separated account IDs. Default single account `default`. |
| `A6API_ACTIVE_ACCOUNT` | Explicit active account override. |
| `A6API_ACCOUNT_<ID>_MODEL_TOKEN` | Inference key for that account. |
| `A6API_ACCOUNT_<ID>_API_KEY` | Alias for `MODEL_TOKEN`. |
| `A6API_ACCOUNT_<ID>_CONSOLE_API_KEY` | Console Bearer key. |
| `A6API_ACCOUNT_<ID>_CONSOLE_UID` | Console UID. |
| `A6API_ACCOUNT_<ID>_TOKEN_NAME` | Token name hint. |
| `A6API_ACCOUNT_<ID>_LABEL` | Human label. |
| `A6API_ACCOUNT_<ID>_DISABLED` | `1` excludes the account. |

`<ID>` is uppercased with non-alphanumerics replaced by `_`.

Credential isolation is strict: a non-primary account never falls back to the legacy single-account variables.

### Magpie account store

The plugin can also read `~/.config/magpie/plugin-auth.json`:

```json
{
  "a6api": {
    "type": "api",
    "accountId": "Primary",
    "key": "sk-...",
    "consoleKey": "10001:<console-token>"
  },
  "a6api#backup": {
    "type": "api",
    "accountId": "Backup",
    "key": "sk-...",
    "consoleKey": "10002:session=<cookie>"
  }
}
```

Override the path with `MAGPIE_A6API_PLUGIN_AUTH_FILE`; disable merging with `MAGPIE_A6API_DISABLE_PLUGIN_AUTH=1`.

## 3. Model scope

| Variable | Default | Meaning |
|---|---|---|
| `A6API_MODELS` | — | Comma-separated model IDs. Takes precedence over `models.yml`. |
| `A6API_ACTIVE_MODEL_WINDOW_S` | `21600` (6h) | Local `usage.jsonl` activity window. Scopes crawling and pool optimization. |
| `MAGPIE_A6_OPTIMIZE_ALL_MODELS` | `0` | `1` ignores the active-model window and covers every configured model. |
| `MAGPIE_A6API_SCOPE_NO_MAGPIE` | `0` | `1` skips Magpie provider picks when resolving models. |

If `A6API_MODELS` is unset, the engine reads `profiles/omp/models.yml` and takes `providers.A6API.models[].id`. If that file is absent, it falls back to Magpie's provider picks.

## 4. Endpoints and paths

| Variable | Default | Meaning |
|---|---|---|
| `A6API_BASE_URL` | `https://cf.a6api.net` | Console and API base. Falls back to `https://api.a6api.vip` on transport errors. |
| `A6API_ROUTING_POLICY` | `./routing-policy.json` | Policy JSON: short-context exclusions, cache floors, per-model overrides. Start from `routing-policy.example.json`. |
| `A6API_ROUTER_STATUS_SNAPSHOT` | `<cache>/a6api-router/status.json` | Status snapshot path. |
| `MAGPIE_STATE_DIR` | `~/.local/share/magpie` (falls back to existing `~/.local/share/dotai`) | Shared state root. |
| `MAGPIE_CACHE_DIR` | `~/.cache/magpie` (falls back to existing `~/.cache/dotai`) | Shared cache root. |
| `MAGPIE_BILLING_STATE_DIR` | `<state>/billing-guard` | Billing state directory. Takes precedence over `DOTAI_BILLING_STATE_DIR` and `BILLING_GUARD_STATE_DIR`. |
| `MAGPIE_STATIONS_FILE` | `~/.config/magpie/stations.json` (auto-detected if present) | External station overlay JSON (non-secret metadata and env var names only). Schema: [`docs/stations.schema.json`](stations.schema.json); template: [`../stations.example.json`](../stations.example.json). |
| `MAGPIE_ENV_FILE` | *(none)* | Optional explicit env file. By default plugins read keys from Magpie `plugin-auth.json` / `providers.json`. |
| `MAGPIE_PYTHON` | `python3` on `PATH` | Python interpreter. |
| `MAGPIE_WORKSPACE` | auto-detected | Workspace root override. Standalone installs do not need it. |

Set `MAGPIE_STATE_DIR`, `MAGPIE_CACHE_DIR`, and `MAGPIE_BILLING_STATE_DIR` to isolate a new installation.

## 5. Routing policy

`routing-policy.json` is the external policy file. Keep secrets out of it.

```json
{
  "schema_version": 1,
  "short_context_channels": {
    "model-id": [1234, 5678]
  },
  "cache_floors": {
    "*": {
      "canonical_floor_bps": 3000,
      "override_bps": null,
      "alert_floor_bps": 5000
    }
  },
  "model_config_overrides": {}
}
```

| Field | Meaning |
|---|---|
| `short_context_channels` | Known short-context channel IDs to exclude per model. |
| `cache_floors.*.canonical_floor_bps` | Normal cache-hit floor in basis points (`10000` = 100%). |
| `cache_floors.*.override_bps` | Explicit override; `null` uses the canonical floor. |
| `cache_floors.*.alert_floor_bps` | Alert threshold without changing admission. |
| `model_config_overrides` | Per-model config overrides used by pool planning. |

Start from `routing-policy.example.json`. An empty `short_context_channels` map and the default cache floors are safe.

## 6. Write-side and scheduler controls

| Variable | Default | Meaning |
|---|---|---|
| `MAGPIE_A6_ROUTE_APPLY` | `1` | `0` keeps pool membership and quarantine stages read-only. |
| `MAGPIE_A6_JOBS` | `1` | `0` disables the scheduler. |
| `MAGPIE_A6_MAINT_BUDGET_S` | `1050` | Per-round maintenance budget. |
| `MAGPIE_A6API_DISABLE_PLUGIN_AUTH` | `0` | `1` ignores Magpie's `plugin-auth.json`. |

Kill switches:

| File | Effect |
|---|---|
| `~/.cache/magpie/a6api-maintenance.disabled` | Scheduler runs nothing. |
| `~/.cache/magpie/billing-guard.disabled` | Billing guard disabled. |
| `~/.cache/magpie/billing-protection.disabled` | Protection overlay disabled. |
| `~/.cache/magpie/a6api-spend-watch.disabled` | Spend watch disabled. |

Delete the file to re-enable.

## 7. State and cache

| Artifact | Default | Contains credentials? |
|---|---|---|
| Market snapshot | `<state>/pricing-evidence/a6api.channels.json` | Never |
| Channel score cache | `<state>/pricing-evidence/a6api.channel-scores.json` | Never |
| Account fail-over state | `<state>/billing-guard/a6api-accounts-state.json` (`0600`) | Never |
| Write gate | `<state>/billing-guard/route_write_state[.<account>].json` (`0600`) | Never |
| Status snapshot | `<cache>/a6api-router/status.json` (`0600`) | Never |
| Optimize cooldown ledger | `<cache>/a6api-router/optimize.json` (`0600`) | Never |
| Maintenance state | `<cache>/a6api-maintenance/state.json` (`0600`) | Never |
| Scheduler completions | `<cache>/a6api-sched/completions.jsonl` (`0600`) | Never |

`<state>` follows `MAGPIE_BILLING_STATE_DIR` / `MAGPIE_STATE_DIR`; `<cache>` follows `MAGPIE_CACHE_DIR`. The billing guard may take precedence from `MAGPIE_BILLING_STATE_DIR` or `BILLING_GUARD_STATE_DIR`.

`optimize.json` is the cooldown ledger, written by the local HTTP host when `/api/optimize` runs: `last_at` for all-models runs, `by_model["<account>:<model>"]` for single-model runs, plus the last result metadata. It sits next to the status snapshot, so overriding `statusSnapshotPath` or `A6API_ROUTER_STATUS_SNAPSHOT` moves both. It is deliberately separate from `status.json`. Status-bearing responses (`/api/status`, `/api/status/refresh`, and `/api/optimize` responses with `status`) compose a response-only `optimize` field from it — `cooldown_s`, `busy`, `all_remaining_s`, and per-model `models` — scoped to the snapshot's `data.accountId` so the page can pre-disable buttons without reading the ledger. The ledger is never merged into the snapshot, and the server-side `/api/optimize` gate remains authoritative.

## 8. Advanced tuning

These exist for operations and tests; the defaults are deliberate.

| Variable | Meaning |
|---|---|
| `MAGPIE_A6_ROUTER_STATE_DIR` | Router runtime state override. |
| `MAGPIE_A6_SCORE_CACHE_PATH` | Channel score cache override. |
| `MAGPIE_A6API_ACCOUNTS_STATE_FILE` | Account fail-over state override. |
| `MAGPIE_ROUTE_CANDIDATES_PATH` | Candidate catalog snapshot override. |

Do not add new environment switches to solve a single incident. Prefer the documented policy file or a code fix.

## 9. Backward compatibility

Existing installations migrating from earlier releases continue to work without losing state or rewriting scripts:

### Environment variable aliases

`MAGPIE_*` variables always take precedence; legacy `DOTAI_*` names act as automatic fallbacks when the corresponding `MAGPIE_*` variable is unset or empty.

| Primary | Legacy fallback |
|---|---|
| `MAGPIE_WORKSPACE` | `DOTAI_REPO` |
| `MAGPIE_PYTHON` | `DOTAI_PYTHON` |
| `MAGPIE_STATE_DIR` | `DOTAI_STATE_DIR` |
| `MAGPIE_CACHE_DIR` | `DOTAI_CACHE_DIR` |
| `MAGPIE_BILLING_STATE_DIR` | `DOTAI_BILLING_STATE_DIR` (then `BILLING_GUARD_STATE_DIR`) |
| `MAGPIE_STATIONS_FILE` | `DOTAI_STATIONS_FILE` |
| `MAGPIE_A6_ROUTE_APPLY` | `DOTAI_A6_ROUTE_APPLY` |
| `MAGPIE_A6_JOBS` | `DOTAI_A6_JOBS` |
| `MAGPIE_A6_NO_NOTIFY` | `DOTAI_A6_NO_NOTIFY` |
| `MAGPIE_A6_MAINT_BUDGET_S` | `DOTAI_A6_MAINT_BUDGET_S` |
| `MAGPIE_A6_ROUTER_STATE_DIR` | `DOTAI_A6_ROUTER_STATE_DIR` |
| `MAGPIE_A6_SCORE_CACHE_PATH` | `DOTAI_A6_SCORE_CACHE_PATH` |
| `MAGPIE_A6_SCORE_CACHE_DISABLE` | `DOTAI_A6_SCORE_CACHE_DISABLE` |
| `MAGPIE_A6_ACTIVE_MODEL_WINDOW_S` | `DOTAI_A6_ACTIVE_MODEL_WINDOW_S` |
| `MAGPIE_A6_OPTIMIZE_ALL_MODELS` | `DOTAI_A6_OPTIMIZE_ALL_MODELS` |
| `MAGPIE_A6_SYNC_OPT_COOLDOWN_S` | `DOTAI_A6_SYNC_OPT_COOLDOWN_S` |
| `MAGPIE_A6API_PLUGIN_AUTH_FILE` | `DOTAI_A6API_PLUGIN_AUTH_FILE` |
| `MAGPIE_A6API_DISABLE_PLUGIN_AUTH` | `DOTAI_A6API_DISABLE_PLUGIN_AUTH` |
| `MAGPIE_A6API_ACCOUNTS_STATE_FILE` | `DOTAI_A6API_ACCOUNTS_STATE_FILE` |
| `MAGPIE_A6API_SCOPE_NO_MAGPIE` | `DOTAI_A6API_SCOPE_NO_MAGPIE` |
| `MAGPIE_ROUTE_CANDIDATES_PATH` | `DOTAI_ROUTE_CANDIDATES_PATH` |
| `MAGPIE_ROUTE_WRITE_STATE_DIR` | `DOTAI_ROUTE_WRITE_STATE_DIR` |
| `MAGPIE_REPO_ROOT_MARKER` | `DOTAI_REPO_ROOT_MARKER` |
| `MAGPIE_USAGE_JSONL` | `DOTAI_MAGPIE_USAGE_JSONL` |
| `MAGPIE_USAGE_SIDECAR` | `DOTAI_USAGE_SIDECAR` |
| `MAGPIE_INTERNAL_STATIONS` | `DOTAI_INTERNAL_STATIONS` |
| `MAGPIE_PRIVATE_STATIONS` | `DOTAI_PRIVATE_STATIONS` |
| `MAGPIE_PRIVATE_MODEL_PREFIX` | `DOTAI_PRIVATE_MODEL_PREFIX` |
| `MAGPIE_STATION_PRIORITY` | `DOTAI_STATION_PRIORITY` |
| `MAGPIE_STATION_RECHARGE_K` | `DOTAI_STATION_RECHARGE_K` |
| `MAGPIE_BALANCE_STATION_ALIASES` | `DOTAI_BALANCE_STATION_ALIASES` |
| `MAGPIE_DEFAULT_TOKEN_NAME` | `DOTAI_DEFAULT_TOKEN_NAME` |
| `MAGPIE_EXTRA_TARGET_MODELS` | `DOTAI_EXTRA_TARGET_MODELS` |
| `MAGPIE_SETUP_ENV_PATH` | `DOTAI_SETUP_ENV_PATH` |
| `MAGPIE_TELEGRAM_RELAY_URL` | `DOTAI_TELEGRAM_RELAY_URL` |
| `MAGPIE_TELEGRAM_BOT_TOKEN` | `DOTAI_TELEGRAM_BOT_TOKEN` |
| `MAGPIE_TELEGRAM_CHAT_ID` | `DOTAI_TELEGRAM_CHAT_ID` |

### Location name aliases

Both canonical and legacy location identifiers are accepted in `scripts/libs/env_names.py`, `scripts/libs/role_routes.py`, `engine/route_catalog.py`, and `stations.json#scenario_priority`:

- `work` → `primary`
- `worklite` → `secondary`
- `wfh` → `remote`
- `home` → `home`

### State and cache directories

When `MAGPIE_STATE_DIR` / `DOTAI_STATE_DIR` (or `MAGPIE_CACHE_DIR` / `DOTAI_CACHE_DIR`) are unset, each subpath resolves to `~/.local/share/magpie/...` (or `~/.cache/magpie/...`) if present, otherwise automatically falls back to an existing `~/.local/share/dotai/...` (or `~/.cache/dotai/...`) entry so existing ledgers and caches are never silently lost. Kill switches (`*.disabled`) are checked dynamically under both cache roots at runtime when no explicit cache env override is set.

For `setup-env.json`, `scripts/libs/setup_env.py` and `engine/_host_bridge.py:last_setup_env()` honor `MAGPIE_SETUP_ENV_PATH` / `DOTAI_SETUP_ENV_PATH` first, then fall back in order: `~/.local/share/magpie/setup-env.json` → `~/.local/share/aigateway/setup-env.json` → `~/.local/share/dotai/setup-env.json`.

### External stations overlay (`MAGPIE_STATIONS_FILE`)

Custom relay stations, internal fixed-scenario stations, FX/recharge ratios, aliases, scenario priority orders, and usage-panel domain mappings live outside the repository in a user-local JSON file:

- Resolution order: `MAGPIE_STATIONS_FILE` → `DOTAI_STATIONS_FILE` → `$MAGPIE_CONFIG_DIR/stations.json` → `$XDG_CONFIG_HOME/magpie/stations.json` → `~/.config/magpie/stations.json`.
- Both the full object schema (see [`stations.schema.json`](stations.schema.json)) and legacy bare arrays of station objects are accepted.
- Store only metadata and environment variable names (e.g. `key_envs`, `usage_key_envs`) in `stations.json`—never real API keys or cookies.
- Explicit env overrides (`MAGPIE_INTERNAL_STATIONS`, `MAGPIE_STATION_PRIORITY`, `MAGPIE_BALANCE_STATION_ALIASES`, `MAGPIE_STATION_RECHARGE_K`, etc.) take precedence over the overlay file.
- Start from [`../stations.example.json`](../stations.example.json). When no overlay file exists, all loaders return safe empty defaults.
