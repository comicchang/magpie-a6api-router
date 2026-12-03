# Configuration

All configuration is local. Secrets belong in an env file outside the repository or in Magpie's account store, never in this repository.

## 1. Plugin options

Set them with `magpie plugin options "<plugin name>" '<json>'`.

| Option | Default | Purpose |
|---|---|---|
| `port` | `3481` | Local HTTP port, bound to `127.0.0.1`. |
| `envFile` | — | Absolute path to the env file. Exported as `MAGPIE_ENV_FILE` before the Python engine runs. |
| `models` | — | Comma-separated model IDs. Exported as `A6API_MODELS`. |
| `scheduleOff` | `false` | Stop the background scheduler. Same as `DOTAI_A6_JOBS=0`. |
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
| `A6API_CONSOLE_SESSION` | Browser `session` cookie value, used with `A6API_CONSOLE_UID`. |
| `A6API_CONSOLE_UID` | Numeric `New-Api-User` UID for cookie auth. |
| `A6API_TOKEN_NAME` | Token name hint for `/api/token/`. |
| `A6API_DEFAULT_TOKEN_NAME` | Default token name hint. Default `auto`. |

`auto` resolves a token in this order: exact token name, match the account's inference key with the `sk-` prefix stripped, then the sole enabled token. You normally do not need to set a name.

### Multiple accounts

| Variable | Meaning |
|---|---|
| `A6API_ACCOUNTS` | Ordered comma-separated account IDs. Default single account `default`. |
| `A6API_ACTIVE_ACCOUNT` | Explicit active account override. |
| `A6API_ACCOUNT_<ID>_MODEL_TOKEN` | Inference key for that account. |
| `A6API_ACCOUNT_<ID>_API_KEY` | Alias for `MODEL_TOKEN`. |
| `A6API_ACCOUNT_<ID>_CONSOLE_API_KEY` | Console Bearer key. |
| `A6API_ACCOUNT_<ID>_CONSOLE_SESSION` | Console session cookie. |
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

Override the path with `DOTAI_A6API_PLUGIN_AUTH_FILE`; disable merging with `DOTAI_A6API_DISABLE_PLUGIN_AUTH=1`.

## 3. Model scope

| Variable | Default | Meaning |
|---|---|---|
| `A6API_MODELS` | — | Comma-separated model IDs. Takes precedence over `models.yml`. |
| `A6API_ACTIVE_MODEL_WINDOW_S` | `21600` (6h) | Local `usage.jsonl` activity window. Scopes crawling and pool optimization. |
| `DOTAI_A6_OPTIMIZE_ALL_MODELS` | `0` | `1` ignores the active-model window and covers every configured model. |
| `DOTAI_A6API_SCOPE_NO_MAGPIE` | `0` | `1` skips Magpie provider picks when resolving models. |

If `A6API_MODELS` is unset, the engine reads `profiles/omp/models.yml` and takes `providers.A6API.models[].id`. If that file is absent, it falls back to Magpie's provider picks.

## 4. Endpoints and paths

| Variable | Default | Meaning |
|---|---|---|
| `A6API_BASE_URL` | `https://cf.a6api.net` | Console and API base. Falls back to `https://api.a6api.vip` on transport errors. |
| `A6API_ROUTING_POLICY` | `./routing-policy.json` | Policy JSON: short-context exclusions, cache floors, per-model overrides. Start from `routing-policy.example.json`. |
| `A6API_ROUTER_STATUS_SNAPSHOT` | `<cache>/a6api-router/status.json` | Status snapshot path. |
| `MAGPIE_STATE_DIR` | `~/.local/share/dotai` | Shared state root. |
| `MAGPIE_CACHE_DIR` | `~/.cache/dotai` | Shared cache root. |
| `MAGPIE_BILLING_STATE_DIR` | `<state>/billing-guard` | Billing state directory. Takes precedence over `BILLING_GUARD_STATE_DIR`. |
| `MAGPIE_ENV_FILE` | `<repo>/profiles/common/common.sh` | Optional env file. Prefer the plugin `envFile` option. |
| `MAGPIE_PYTHON` | `python3` on `PATH` | Python interpreter. |
| `MAGPIE_WORKSPACE` / `DOTAI_REPO` | auto-detected | Workspace root override. Standalone installs do not need it. |

The historical `dotai` directory names are kept for compatibility with existing installs. Set `MAGPIE_STATE_DIR`, `MAGPIE_CACHE_DIR`, and `MAGPIE_BILLING_STATE_DIR` to isolate a new installation.

## 5. Routing policy

`routing-policy.json` is the external policy file. Keep secrets out of it.

```json
{
  "schema_version": 1,
  "short_context_channels": {
    "model-id": [5276, 5343]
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
| `DOTAI_A6_ROUTE_APPLY` | `1` | `0` keeps pool membership and quarantine stages read-only. |
| `DOTAI_A6_JOBS` | `1` | `0` disables the scheduler. |
| `DOTAI_A6_MAINT_BUDGET_S` | `1050` | Per-round maintenance budget. |
| `DOTAI_A6API_DISABLE_PLUGIN_AUTH` | `0` | `1` ignores Magpie's `plugin-auth.json`. |

Kill switches:

| File | Effect |
|---|---|
| `~/.cache/dotai/a6api-maintenance.disabled` | Scheduler runs nothing. |
| `~/.cache/dotai/billing-guard.disabled` | Billing guard disabled. |
| `~/.cache/dotai/billing-protection.disabled` | Protection overlay disabled. |
| `~/.cache/dotai/a6api-spend-watch.disabled` | Spend watch disabled. |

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
| `DOTAI_A6_ROUTER_STATE_DIR` | Router runtime state override. |
| `DOTAI_A6_SCORE_CACHE_PATH` | Channel score cache override. |
| `DOTAI_A6API_ACCOUNTS_STATE_FILE` | Account fail-over state override. |
| `DOTAI_ROUTE_CANDIDATES_PATH` | Candidate catalog snapshot override. |

Do not add new environment switches to solve a single incident. Prefer the documented policy file or a code fix.
