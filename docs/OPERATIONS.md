# Operations

## 1. Dashboard data

The page reads local state only. It never calls A6API on its own.

| Endpoint | Source | Remote |
|---|---|---|
| `GET /api/status` | `<cache>/a6api-router/status.json` | 0 |
| `POST /api/status/refresh` | runs `a6api_status.py --json --write-snapshot` | yes |
| `GET /api/billing-protection` | billing state files | 0 |
| `GET /usage-data.js` | local `usage.jsonl` | 0 |

The scheduler's `a6api-status` stage writes the same `status.json` every 10 minutes. A stale snapshot is visible in the page header; the default stale threshold is 30 minutes.

## 2. CLI reference

Run from the repository root.

```bash
python3 scripts/a6api_status.py --json                       # read-only report
python3 scripts/a6api_status.py --help
python3 scripts/a6api_status.py --json --write-snapshot \
  --write-status-snapshot                                    # dashboard + cards
python3 scripts/a6api_status.py --json --write-snapshot \
  --write-status-snapshot --status-snapshot /tmp/status.json # explicit path

python3 scripts/a6api_accounts.py status --json
python3 scripts/a6api_accounts.py active
python3 scripts/a6api_accounts.py switch backup --reason manual_switch
python3 scripts/a6api_accounts.py failover --reason http_402_balance --cooldown 1800
python3 scripts/a6api_accounts.py reset primary

python3 scripts/a6api_route_pin.py plan
python3 scripts/a6api_route_pin.py doctor
python3 scripts/a6api_route_pin.py apply --allow-create
python3 scripts/a6api_route_pin.py refresh-channels

python3 scripts/a6api_quarantine.py latency-guard
python3 scripts/a6api_quarantine.py bait-guard
python3 scripts/a6api_maintenance.py --json --force
python3 scripts/a6api_maintenance.py --stage a6api-status --force --json
```

`a6api_status.py` fetches catalog, token quota, wallet, market, subscriptions, and recent charge rows. Per-surface failures are reported in place.

## 3. Scheduler

The host runs one job, `a6api-maintenance`, every 60 seconds. The orchestrator runs due stages.

| Stage | Interval | Read/write | Purpose |
|---|---:|---|---|
| `billing-guard` | 600s | writes ledger/actions | passive billing protection |
| `spend-watch` | 900s | read-only | account spend/balance read |
| `provider-status` | 900s | read-only + snapshots | non-A6API station snapshots; skips A6API |
| `a6api-status` | 600s | read-only + snapshots | dashboard snapshot + A6API account cards |
| `route-plan` | 900s | read-only | pool plan and deviation report |
| `route-members` | 3600s | **writes membership** | only pool membership writer |
| `route-alerts` | 60s | **writes temp-blacklist & evictions** | error-event drain, multi-channel circuit breaker + pool-width guard, tiered `5m→10m→30m` blacklist TTL, Telegram alerts |
| `route-health` | 900s | read-only | pool health readback |
| `route-log-health` | 900s | read-only | error logs and measured slow channels |
| `route-latency` | 1800s | **writes blocks** | slow-channel quarantine |
| `route-bait` | 1800s | **writes blocks** | bait / price-bait quarantine |
| `peak-profile` | 3600s | writes local profile | hourly peak/off-peak latency & price profile |
| `route-prompt-inject` | 3600s | read-only + local cache | prompt-injection risk scan |
| `test-guard` | 1800s | read-only | route/billing guard regression self-check |
| `a6api-channels` | 7200s | writes local market snapshot | incremental market refresh |

Route membership and quarantine stages honor `MAGPIE_A6_ROUTE_APPLY=0`; billing-guard uses `--apply --enable-executors` plus `billing-guard.executors-on`.

## 4. State and permissions

| Artifact | Path | Mode |
|---|---|---|
| Status snapshot | `<cache>/a6api-router/status.json` | `0600` |
| Balance snapshot | `<state>/billing-guard/balance_snapshot.json` | `0600` |
| Charge snapshot | `<state>/billing-guard/charge_snapshot.json` | `0600` |
| Usage cards | `<state>/billing-guard/usage-snapshots.json` | `0600` |
| Account state | `<state>/billing-guard/a6api-accounts-state.json` | `0600` |
| Maintenance state | `<cache>/a6api-maintenance/state.json` | `0600` |
| Completions | `<cache>/a6api-sched/completions.jsonl` | `0600` |

`<state>` follows `MAGPIE_BILLING_STATE_DIR` / `MAGPIE_STATE_DIR`; `<cache>` follows `MAGPIE_CACHE_DIR`.

## 5. Kill switches and controls

```bash
# route membership/quarantine write stop
MAGPIE_A6_ROUTE_APPLY=0

# stop the scheduler
MAGPIE_A6_JOBS=0
# or plugin option
{"scheduleOff": true}

# stop only the maintenance job
touch ~/.cache/magpie/a6api-maintenance.disabled

# stop billing protection
touch ~/.cache/magpie/billing-guard.disabled
```

Delete the file to re-enable.

## 6. Multi-host peer sync & tiered circuit breaker

- **Tiered temporary blacklist TTL** (`engine/a6api_pool_ops_channel_health.py`, feature `tiered_blacklist_ttl_v1`): progressive escalation `300s (5m) -> 600s (10m) -> 1800s (30m)` within a 2h strike reset window. Active unexpired bans do not slide/extend on repeated drain ticks. Listed price changes (`price_change`) never blacklist channels; they trigger a cooled, billing-timestamp-deduplicated refresh + re-ranking (`channel_ranker`) using live peak/off-peak prices.
- **Multi-channel circuit breaker + pool-width guard** (`engine/cli/a6api_route_alert.py`, features `multi_channel_circuit_v1`, `pool_width_guard_v2`): isolates failing channels while ensuring the pool keeps at least the configured minimum surviving width.
- **Per-host Dropbox shard sync** (`engine/peer_sync.py`, feature `peer_dropbox_sync_v2`): each gateway node atomically publishes only its own shard `<sync_dir>/peers/<host>.json` and merges read-only peer shards (unavailable channels, strikes, remediation stamps, pool meta, recent perf, measured hits). Algorithm parity across nodes is surfaced via `algo_digest` and `algo_drift_peers` in `GET /api/status` (`data.peerSync`).
  - **Periodic cold-pool optimization** (`cold_pool_periodic_opt_v1`): idle models with `< 2` schedulable members repair immediately; healthy idle models (`>= 2` schedulable) run staggered Lazy optimization (up to `MAX_COLD_OPT_PER_RUN=3` per scheduled tick, oldest-checked first) once every `COLD_OPT_INTERVAL_S=6h` coordinated via cluster-wide `last_applied_at`/`last_cold_opt_at` in `peer_sync`, preventing cold-pool churn and duplicate writes on failover. Override via `MAGPIE_A6_COLD_OPT_INTERVAL_S` (`0` disables) and `MAGPIE_A6_COLD_OPT_MAX_PER_RUN`.
  - Override directory: `MAGPIE_PEER_SYNC_DIR=/path/to/sync` (default: `<real_home>/Dropbox/Config/a6api-sync`, resolving real user home even under `service-home`).
  - Disable peer sync: `MAGPIE_PEER_SYNC_OFF=1`.

## 7. Troubleshooting

See [TROUBLESHOOTING.md](TROUBLESHOOTING.md) for the consolidated install and runtime table.

## 8. Verification

```bash
python3 -m compileall -q engine scripts
python3 -m pytest tests -q
bun test index.test.mjs page/usage-panel-logic.test.mjs
```
