# Troubleshooting

One page for install and runtime symptoms. Commands run from the repository root; `<cache>` is `~/.cache/magpie` and `<state>` is `~/.local/share/magpie` unless overridden (see [CONFIGURATION.md](CONFIGURATION.md)).

## Install

| Symptom | Check |
|---|---|
| Plugin not listed | `magpie plugin list`; confirm `package.json` exists in the directory you added. |
| Page shows “could not start” | Port 3481 is in use. Change `port` in plugin options; the plugin also retries takeover. |
| `python3` missing | Set `MAGPIE_PYTHON` to an absolute interpreter path. |
| HTTP 401/403 from A6API | Console credentials are missing or expired. Refresh `A6API_CONSOLE_API_KEY`, or the session cookie + UID. |
| “no models” / empty scope | Set `A6API_MODELS`, or run `cp profiles/omp/models.yml.example profiles/omp/models.yml`. |
| Status stays stale | Click refresh once. The page will not auto-fetch. |
| Scheduler does nothing | Check `scheduleOff`, `MAGPIE_A6_JOBS=0`, and `~/.cache/magpie/a6api-maintenance.disabled`. |
| Route write stages never act | Check `MAGPIE_A6_ROUTE_APPLY`, pool mode, and the route stage’s `last_error` in the maintenance state file. Billing actions use a separate executor gate. |

## Operations

| Symptom | Check |
|---|---|
| Page says no snapshot | `curl 127.0.0.1:3481/api/status`; run `python3 scripts/a6api_status.py --json --write-snapshot --write-status-snapshot`. |
| Snapshot stays stale | `python3 scripts/a6api_maintenance.py --stage a6api-status --force --json`; check `state.json` `last_error`. |
| Routing table says token id is missing | `/api/token/` did not return an `id`; refresh the console token. |
| Pool scores are unknown | Member channels are absent from both the live market and local `a6api.channels.json`; run `python3 scripts/a6api_route_pin.py refresh-channels`. |
| Balance card is wrong | Account card isolation: the default account is `a6api`, others are `a6api#<id>`; check `usage-snapshots.json`. |
| Usage cache is below expectation | Local `usage.jsonl` is the cache source; charge rows only provide channel attribution. |
| Local POST returns 403 | The `x-magpie-token` CSRF header is missing. Reload the page so it picks up the injected token. |
| All accounts are in cooldown | Wait for the earliest `cooldown_until`, or reset one with `python3 scripts/a6api_accounts.py switch <id>`. |

More: [INSTALL.md](INSTALL.md) · [OPERATIONS.md](OPERATIONS.md) · [CONFIGURATION.md](CONFIGURATION.md).
