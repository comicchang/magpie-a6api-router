# `magpie-shared-lib`

Zero-dependency shared ESM library for [Magpie](https://github.com/yetone/magpie) extensions and local companion services.

## Modules

- `runtime.mjs` — Portable path resolution (`MAGPIE_STATE_DIR`, `MAGPIE_CACHE_DIR`, `MAGPIE_WORKSPACE`, `MAGPIE_ENV_FILE`, `MAGPIE_PYTHON`), secret lookup with sentinel filtering, safe Python CLI command builder, and `EADDRINUSE` retry listener (`listenWithRetry`).
- `billing-protection.mjs` — Local-only read projection for slow-layer billing guard ledgers (`stations.json`, `circuits.json`) and fast-layer cache-breaker snapshots (zero network I/O, zero subprocess spawn).
- `station-probe.mjs` — Vendor-agnostic HTTP balance/usage prober supporting generic JSON dot-paths (`balancePath`) and standard New-API / One-API console responses, with automatic secret redaction.
- `usage-jsonl.mjs` — Fast backward-tail reader and domain aggregator for `~/.config/magpie/usage.jsonl` (`today` / `7d` / `30d`), with configurable `providers` / `excludedProviders` / `matcher` filters and atomic classic-JS sidecar writer.

## Environment Variables

| Variable | Default | Purpose |
|---|---|---|
| `MAGPIE_STATE_DIR` | `~/.local/share/magpie` (falls back to existing `~/.local/share/dotai`, also reads `DOTAI_STATE_DIR`) | Base directory for persistent state ledgers |
| `MAGPIE_CACHE_DIR` | `~/.cache/magpie` (falls back to existing `~/.cache/dotai`, also reads `DOTAI_CACHE_DIR`) | Base directory for local snapshots & kill switches |
| `MAGPIE_STATIONS_FILE` | `~/.config/magpie/stations.json` *(if present; also reads `DOTAI_STATIONS_FILE`)* | Optional external station overlay JSON for custom provider domains & station metadata |
| `MAGPIE_WORKSPACE` | *(auto-detect; also reads `DOTAI_REPO`)* | Optional workspace root containing CLI adapters |
| `MAGPIE_ENV_FILE` | *(none; also reads `DOTAI_ENV_FILE`)* | Optional explicit env file (credentials are passed by Magpie via plugin `options.env` / `auth` hooks) |
| `MAGPIE_PYTHON` | `command -v python3` *(also reads `DOTAI_PYTHON`)* | Runtime Python 3 executable override |
| `MAGPIE_USAGE_SIDECAR` | `1` *(also reads `DOTAI_USAGE_SIDECAR`)* | Set to `0` to disable background usage sidecar polling |
| `MAGPIE_BILLING_STATE_DIR` | `<state>/billing-guard` *(also reads `DOTAI_BILLING_STATE_DIR` / `BILLING_GUARD_STATE_DIR`)* | Billing protection state directory |

## Testing

```bash
bun test
```

## License

MIT
