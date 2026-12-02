# Install

This guide installs the A6API Router plugin into **MacPi**. It does not install MacPi.

## 1. What MacPi is, and what it gives you

MacPi is the macOS app (CLI: `magpie`) that sits in front of your coding agents. It provides:

- **A local gateway** — one OpenAI-compatible endpoint (`127.0.0.1:3425/v1`) shared by every agent.
- **A provider and account registry** — one place to sign in to model services and keep their keys.
- **A plugin host** — pages, panels, plugin options, and scheduled background work.
- **A usage ledger** — local `usage.jsonl` records for every request.
- **Per-agent model selection** — different models and effort levels per agent.
- **A model catalog** — what each agent can see and choose.

MacPi is a separate product. Install it from its own release channel and finish its first-run setup before continuing. This repository only adds an A6API page, a usage panel, and A6API automation to that host.

## 2. What this plugin adds

After the plugin is enabled, MacPi gains:

- an **A6API Router** page: catalog, quota, balances, channel market, cache/latency leaders, billing protection;
- an **A6API Usage** panel: full per-model and per-account breakdown;
- **scheduled price refresh** for the models this machine actually uses;
- **scheduled route optimization**: channel scoring, pool membership, slow-channel quarantine, bait quarantine;
- **multi-account fail-over** with cooldowns and strict credential isolation;
- **a passive billing guard** with budget gates and circuit breakers.

The plugin does not carry inference traffic. MacPi or a relay plugin remains the data plane.

## 3. Prerequisites

| Requirement | Notes |
|---|---|
| macOS | The plugin is developed and tested on macOS. |
| MacPi | Installed and signed in. The `magpie` CLI must be on `PATH`. |
| Python | 3.10 or newer. `python3 --version` must work. Set `MAGPIE_PYTHON` if you use a non-default interpreter. |
| Node.js | 20 or newer for the plugin host. Bun is optional and only used for tests. |
| A6API account | An inference key (`sk-...`) and one console credential (Bearer key, or session cookie + UID). |

## 4. Install the plugin

```bash
git clone https://github.com/comicchang/magpie-a6api-router.git
cd magpie-a6api-router
magpie plugin add "$PWD"
```

Check that MacPi sees it:

```bash
magpie plugin list
```

The display name comes from `package.json` → `magpie.name`, which is **A6API Router**. If your MacPi version shows the package name instead, use `magpie-a6api-router` in the commands below.

## 5. Configure credentials

Create a private env file outside the repository:

```bash
install -m 600 .env.example ~/.config/magpie/a6api.env
$EDITOR ~/.config/magpie/a6api.env
```

Minimum single-account configuration:

```bash
A6API_API_KEY=sk-your-inference-key
A6API_CONSOLE_API_KEY=your-console-bearer-key
```

If your A6API console uses browser session cookies instead of a Bearer key:

```bash
A6API_CONSOLE_SESSION=your-session-cookie
A6API_CONSOLE_UID=10001
```

For multiple accounts:

```bash
A6API_ACCOUNTS=primary,backup

A6API_ACCOUNT_PRIMARY_MODEL_TOKEN=sk-primary
A6API_ACCOUNT_PRIMARY_CONSOLE_API_KEY=primary-console-key
A6API_ACCOUNT_PRIMARY_CONSOLE_UID=10001

A6API_ACCOUNT_BACKUP_MODEL_TOKEN=sk-backup
A6API_ACCOUNT_BACKUP_CONSOLE_API_KEY=backup-console-key
A6API_ACCOUNT_BACKUP_CONSOLE_UID=10002
```

Standby accounts never inherit credentials from the primary account. See [CONFIGURATION.md](CONFIGURATION.md) for every variable.

## 6. Point the plugin at the env file

A GUI app launched from Finder does not inherit your shell environment. Pass the path as a plugin option:

```bash
magpie plugin options "A6API Router" '{"port":3481,"envFile":"'"$HOME"'/.config/magpie/a6api.env"}'
```

Optional model scope:

```bash
magpie plugin options "A6API Router" '{
  "port": 3481,
  "envFile": "'"$HOME"'/.config/magpie/a6api.env",
  "models": "model-a,model-b",
  "scheduleOff": false,
  "statusStaleAfterSec": 1800
}'
```

If `models` is omitted, the plugin reads `profiles/omp/models.yml` inside the plugin directory. For a standalone install, prefer `models` or the `A6API_MODELS` env variable.

## 7. Start and verify

1. Open MacPi.
2. Reload or re-enable the plugin (`magpie plugin on "A6API Router"` is idempotent).
3. Open the **A6API Router** page in the sidebar, or visit <http://127.0.0.1:3481/>.

Verify local endpoints:

```bash
curl -s http://127.0.0.1:3481/api/status | jq
curl -s http://127.0.0.1:3481/api/billing-protection | jq
```

`/api/status` returns `data: null` and `stale: true` until the first snapshot exists. The scheduler's `a6api-status` stage writes it every 10 minutes; click **刷新账单（远端）** to populate it immediately. The page itself never fetches A6API.

Verify the Python engine separately:

```bash
export MAGPIE_ENV_FILE="$HOME/.config/magpie/a6api.env"
python3 scripts/a6api_accounts.py status --json
python3 scripts/a6api_status.py --json
```

The first command must show your accounts with masked keys. The second performs network reads; if it returns per-surface errors, the rest of the dashboard still works and the errors are reported in place.

## 8. Optional: run the scheduler

The scheduler is hosted by the plugin process. It wakes every 60 seconds and runs `a6api_maintenance.py`; each stage inside has its own due time.

By default, write-side stages are enabled. To keep everything read-only during the first days:

```bash
# in the env file
DOTAI_A6_ROUTE_APPLY=0
```

To stop the scheduler entirely:

```json
{"scheduleOff": true}
```

Stage list and intervals: [OPERATIONS.md](OPERATIONS.md).

## 9. Upgrade

```bash
cd /path/to/magpie-a6api-router
git pull --ff-only
magpie plugin update
```

Restart or reload MacPi if the plugin host does not hot-reload. Your env file is outside the repository and is not touched.

## 10. Uninstall

```bash
magpie plugin rm "A6API Router"
```

Remove the env file if you no longer need it:

```bash
rm ~/.config/magpie/a6api.env
```

Runtime state and caches stay under the history state directory. Remove them only if you want to discard account fail-over state, billing ledgers, and market snapshots.

## Troubleshooting

| Symptom | Check |
|---|---|
| Plugin not listed | `magpie plugin list`; confirm `package.json` exists in the directory you added. |
| Page shows “could not start” | Port 3481 is in use. Change `port` in plugin options; the plugin also retries takeover. |
| `python3` missing | Set `MAGPIE_PYTHON` to an absolute interpreter path. |
| HTTP 401/403 from A6API | Console credentials are missing or expired. Refresh `A6API_CONSOLE_API_KEY`, or the session cookie + UID. |
| “no models” / empty scope | Set `A6API_MODELS`, or create `profiles/omp/models.yml`. |
| Status stays stale | Click refresh once. The page will not auto-fetch. |
| Scheduler does nothing | Check `scheduleOff`, `DOTAI_A6_JOBS=0`, and `~/.cache/dotai/a6api-maintenance.disabled`. |
| Write stages never act | Check `DOTAI_A6_ROUTE_APPLY`, pool mode, and the stage’s `last_error` in the maintenance state file. |

More: [OPERATIONS.md](OPERATIONS.md).
