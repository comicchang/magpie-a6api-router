# Changelog

## [Unreleased] - 2026-12-22

### Added

- **Multi-host Dropbox shard peer sync (`engine/peer_sync.py`, `peer_dropbox_sync_v2`)**: per-host atomic shard publishing (`peers/<host>.json`) and read-only cross-node merge of temporary blacklists, strike counters, remediation stamps, pool metadata, measured hits, and recent performance. Surfacing `algo_digest` / `algo_drift_peers` in `GET /api/status` (`data.peerSync`), with real-home fallback (`pwd.getpwuid`) for isolated `service-home` deployments and secret/JWT scrubbing.
- **Tiered temporary blacklist TTL (`tiered_blacklist_ttl_v1`)**: progressive `5m (300s) -> 10m (600s) -> 30m (1800s)` isolation with a 2-hour quiet strike reset window, non-sliding active-ban protection (prevents 60s drain write churn), and per-billing-row `price_spike` deduplication.
- **Multi-channel circuit breaker + pool-width guard (`multi_channel_circuit_v1`, `pool_width_guard_v2`)**: isolates repeated failing channels in `a6api_route_alert.py` while preserving minimum healthy pool width.
- **Daily `ephemera-gc` maintenance stage (`engine/cli/a6api_maintenance.py`)**: schedules optional host cleanup (`scripts/cleanup.py --ephemera-only`) once per day and gracefully skips when the script is absent (standalone mode) or `MAGPIE_EPHEMERA_GC=0/false/no/off`.
- **Repository hygiene guardrails (`tests/test_repo_hygiene.py`, `.github/CODEOWNERS`, `.github/ISSUE_TEMPLATE/config.yml`)**: enforces the tracked binary allowlist, standalone `.gitignore` self-sufficiency (`core.excludesFile=/dev/null`), secret/path/private-IP hygiene, and valid SVG XML.
- **Architecture diagram & bilingual README gallery**: added dark-card vector DAG `docs/assets/architecture-overview.svg`, banner header, and synthetic screenshot gallery in `README.md` / `README.zh-CN.md`.

### Changed

- **Modular DAG splits with full compat facades**: split `engine/billing_autopilot.py` (`_core`, `_planner`, `_executor`), `engine/cli/a6api_billing_guard.py` (`_inputs`, `_circuits`, `_cycle`), `engine/cli/a6api_route_alert.py` (`_ops`, `_passive`, `_remediation`), and `engine/cli/a6api_route_pin.py` (`_config`, `_targeting`, `_commands`) into cohesive submodules without breaking public imports.
- **Deduplicated `scripts/libs/yaml_compat.py`**: replaced the 823-line duplicate copy with a thin compat shim loading `engine/_yaml_compat.py` (matches sibling `scripts/libs/*.py` shims).
- **Package & CI metadata**: synced `package.json` version `0.3.5` → `0.3.6`, removed legacy `"macpi"` keyword, hardened `.gitignore` for local state/runtime artifacts, and pinned `.github/workflows/check.yml` to valid `actions/checkout@v4` / `actions/setup-python@v5` tags with an explicit hygiene check step.

### Fixed

- Resolved Layer 1 -> Layer 3 import in `engine/a6api_recent_perf.py` (uses `_compat.resolve_billing_state_dir` directly) and added explicit `stderr` logging for temporary blacklist write errors in `engine/cli/a6api_route_alert.py`.
- Avoided shadowing plugin `scripts/` when `engine/a6api_scope.py` discovers an enclosing host repository (`sys.path.append` instead of `insert(0)`).
- Isolated `pytest` peer-sync lock files under test temp directories (`PYTEST_CURRENT_TEST`) so production `~/.cache/a6api-router/` keeps exactly one lock file per host.

## [0.3.6] - 2026-12-13

### Removed

- **Self-imposed rate limits, deleted at the mechanism level (not re-tuned).** Constants that were previously retuned to `999`/`0` are gone, together with their plumbing:
  - Daily action budget and the 24h success cooldown in `billing_autopilot` (`BUDGET_PER_MODEL_PER_DAY`, `BUDGET_GLOBAL_PER_DAY`, `SWITCH_SUCCESS_COOLDOWN_S`, the counters behind them, and the `budget=` argument of `execute_l1` / `execute_switches`).
  - Layered-policy keys `ordinary_per_route_day` / `ordinary_global_day` (defaults, registration list, parser, fallback profile JSON).
  - Canary quotas: `DEFAULT_CANARY_*`, `BudgetLedger.canary_available()` / `canary_failed()` (only `record_canary()` evidence recording remains).
  - Write throttle: `HARD_WRITE_MIN_INTERVAL_S`, `write_gate(hard=)`, `mark_hard_write()`, and the maintenance fast-repair gate `FAST_REPAIR_MIN_S` / `fast_repair_gate()`.
  - Per-round member mutation caps: `plan_member_ops(max_add, max_remove)`, `reconcile_plan`'s cap arguments, the `--max-add` / `--max-remove` CLI flags, and the cold-pool `COLD_MAX_ADD` / `COLD_MAX_REMOVE`.
  - Prompt-injection blast-radius cap: `PROMPT_INJECT_MAX_BLOCKS` and `--max-blocks`.
  - Pool-shape caps: `POOL_TARGET_MAX` (catalog width hard cap), and the stale duplicate `POOL_TARGET_MIN = 5` in `cli/a6api_route_pin.py`. (`POOL_FUSE_MAX = 1` anti-sticky-bill fuse slot and `DEFAULT_MAX_PER_SUPPLIER = 2` multi-supplier soft resilience are kept as structural/HA protections, not rate limits.)
  - `attempt_bound` evidence chain in `route_catalog` / `catalog_publish`: `A6API_ATTEMPT_*`, `_a6api_attempt_evidence`, `_opaque_bound_proven`, the published `attempt_bound` field, and the `opaque_bound_unproven` gap.

### Changed

- Pool width now has one source of truth (`channel_ranker.DEFAULT_TARGET_MIN/MAX`, floor 3 per the 2026-12-13 ruling) and no upper hard cap.
- `reconcile_plan(allow_remove=...)` replaces the old `max_remove=0` way of disabling removals (per-model local scope, no cross-model bleed in batches).
- `fast_repair` uses same-evidence deduplication instead of a fixed cooldown; L4 fallback circuit on overlay publish failure requires `consecutive_failures >= 2` to avoid single-transient trips.
- Pure-stdlib Python 3.9+ compatibility: engine ships built-in `_yaml_compat` / `_toml_compat` fallback and Python 3.9 ISO-8601 `Z`-suffix handling, removing runtime dependency on PyYAML / `tomli` / Python 3.11+ `tomllib`.

### Kept (platform-driven, not quotas)

- 429/503 `Retry-After`, bounded short failure backoff, circuit publish backoff, same-tick idempotency/dedup, and the paid-route USD ledger.


## [0.3.5] - 2026-12-03

### Changed

- Refreshed dashboard, routing, and usage screenshots from synthetic demo data; no real channel IDs, prices, or account labels.
- Verified first install from a clean clone in an isolated Magpie home: `magpie plugin add` loads the page and starts the local service.

## [0.3.4] - 2026-12-03

### Added

- Two-step confirmation for **全部优化**: the first click arms a 5-second confirmation and estimates the model count; the second click performs the write. Per-model optimization stays immediate.
- `docs/GLOSSARY.md`: `S`, pool vs market, deviation/replacement gain, Pareto boundary, snapshot freshness, and optimize cooldown.
- Host documentation now points product documentation to the public plugin docs and marks internal engineering records separately.

### Changed

- README and FEATURES chart description now states aggregate counts only; selected chips keep the only per-channel identity.

## [0.3.3] - 2026-12-03

Release theme: the routing chart now reports aggregate counts instead of per-channel identity, optimize cooldowns are visible before a click, and a partial optimize write is reported as a failure rather than a success.

### Added

- Routing chart summary counts: market channels, selected channels, channels not selected or missing coordinates, and any ineligible channel found in the pool. Channel IDs and per-point hover tooltips are gone; the chart is read at a glance.
- `/api/status.optimize`: account-scoped cooldown state (`cooldown_s`, `busy`, `all_remaining_s`, per-model remaining) on status-bearing responses. The page now disables per-model and all-model optimize buttons during cooldown/busy instead of discovering the state after a click.
- Documented the `optimize` response contract and the `optimize.json` ledger in `docs/ARCHITECTURE.md` and `docs/CONFIGURATION.md`.

### Changed

- Routing detail is one distribution: grey market quotes, blue selected channels, and one gold cost/TTFT Pareto boundary. Eligibility colors, dual frontiers, pool-best stars, and quadrant shading are removed.
- Status, reasons, and the optimize action are one block; routing and health reasons are merged into readable Chinese text.
- Branding is unified to **Magpie** everywhere; earlier spellings were input-method artifacts.

### Fixed

- An optimize apply that exits non-zero no longer reports success. Partial writes return `partial: true`, refresh the snapshot, and do not consume the success cooldown.
- Optimize runs are single-flight across the plugin process and bound to the snapshot's account to avoid cross-account writes.

## [0.3.2] - 2026-12-03

### Fixed

- A channel-only downgrade can no longer open a model-scope 429 while the pool still has a healthy channel.
- `honest_expensive` joins the pool-only reasons: it is repaired at L1 and never opens a model circuit.
- Pool-only reasons are matched by exact reason, not by a `"cache"` substring.
- Existing A6API model-scope `honest_expensive` circuits are released with `released_by=scope_correction`.

## [0.3.1] - 2026-12-03

### Fixed

- Channel cache evidence (`cache_collapse`, `cache_degradation`, `cache_breach`) no longer opens a model-scope 429. It is repaired at L1: demote or remove the channel from the pool; if no healthy channel remains, keep the degraded route and emit a `channel_pool_exhausted` alert.
- Existing A6API model-scope cache circuits are released with `released_by=scope_correction`.
- Model-scope breakers are rejected at the action contract when their reason is channel cache evidence.
- Python 3.10 compatibility: the ordinal charge-id regex uses `\Z` instead of the 3.14+ `\z`.

## [0.3.0] - 2026-12-03

### Added

- Dashboard reorganized around three questions: market, routing deviation, real usage.
- Decision-aligned scores: the dashboard uses the same `member_target` path as pool writes (`denylist`, channel-health deny, measured cache hits, recent slow multipliers); each channel row carries `scoreSource`.
- Routing subscription merge across every readable token, deduped by `(model, subscription id)` and canonicalized by lowest id.
- Usage evidence split: local `usage.jsonl` calls/cache/TTFT vs console charge rows for cost/channel; windows expose `callsLocal`, `callsConsole`, `callsSource`, `costPartial`, `coverageFrom`, `lastChannel`, `lastAt`.
- `docs/TROUBLESHOOTING.md`; install/agent guides now cover `MAGPIE_ENV_FILE` and model scope.
- Per-channel final score, rank, eligibility, reasons, and pool badge.
- Per-model deviation ratio `S_pool / S_opt` (shown ×), `gapPct`, replacement gain `R = 1 - S_opt / S_pool`, and verdict bands.
- Usage windows `1h / 6h / 24h / 7d` with local `usage.jsonl` cache/TTFT and charge-row channel split.
- Active account wallet balance card.
- Automatic `a6api-status` stage every 10 minutes; writes `status.json` and account cards.
- Synthetic demo screenshots in `docs/assets/`.

### Fixed

- Dashboard snapshot no longer depends on a manual button; the maintenance stage writes it.
- A6API snapshot ownership: `provider-status` skips A6API so the active-account writer cannot be overwritten by the default env key.
- Unknown prices/rates stay `null` instead of becoming zero.
- Cache/success rates are capped at 100%.
- Route summary columns no longer overlap on narrow rows.
- Ranking rejects zero/nonpositive scores and implausibly low listing prices instead of treating them as "free optimum".
- Console billing history shorter than the selected window is marked partial; cost is no longer presented as full-window spend.

### Changed

- `statusStaleAfterSec` default is 1800 seconds (30 minutes), matching the 10-minute background refresh.
- Default token name hint is `auto`, so users do not need a specific pre-named token.

## [0.2.x]

- Multi-account fail-over, shared market/score cache, six-hour active-model window.
- Pool planning, latency gate, bait guard, billing protection, usage panel.
