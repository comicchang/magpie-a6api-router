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
python3 scripts/a6api_route_pin.py apply --allow-create --max-add 1 --max-remove 1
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
| `route-alerts` | 60s | read-only | error-event drain |
| `route-health` | 900s | read-only | pool health readback |
| `route-log-health` | 900s | read-only | error logs and measured slow channels |
| `route-latency` | 1800s | **writes blocks** | slow-channel quarantine |
| `route-bait` | 1800s | **writes blocks** | bait / price-bait quarantine |
| `a6api-channels` | 7200s | writes local market snapshot | incremental market refresh |

Write stages honor `DOTAI_A6_ROUTE_APPLY=0`.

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
# network-wide write stop
DOTAI_A6_ROUTE_APPLY=0

# stop the scheduler
DOTAI_A6_JOBS=0
# or plugin option
{"scheduleOff": true}

# stop only the maintenance job
touch ~/.cache/dotai/a6api-maintenance.disabled

# stop billing protection
touch ~/.cache/dotai/billing-guard.disabled
```

Delete the file to re-enable.

## 6. Troubleshooting

| Symptom | Check |
|---|---|
| Page says no snapshot | `curl 127.0.0.1:3481/api/status`; run `a6api_status.py --json --write-snapshot --write-status-snapshot` |
| Snapshot stays stale | `a6api_maintenance.py --stage a6api-status --force --json`; check `state.json` `last_error` |
| Routing table says token id missing | `/api/token/` did not return an `id`; refresh the console token |
| Pool scores unknown | member channels absent from both live market and local `a6api.channels.json`; run `refresh-channels` |
| Balance card wrong | account card isolation: default account is `a6api`, others are `a6api#<id>`; check `usage-snapshots.json` |
| Usage cache below expectation | local `usage.jsonl` is the cache source; charge rows only provide channel attribution |
| Port 3481 busy | change plugin `port`; the plugin retries takeover |
| Python missing | set `MAGPIE_PYTHON` to an absolute path |

## 7. Verification

```bash
python3 -m compileall -q engine scripts
python3 -m pytest tests -q
bun test index.test.mjs page/usage-panel-logic.test.mjs
```
