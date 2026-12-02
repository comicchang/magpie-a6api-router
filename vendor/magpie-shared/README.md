# `@magpie-station/runtime`

Zero-dependency shared ESM runtime primitives for Magpie third-party station aggregation plugins (`station-hub`, `relay-usage`, and compatible plugins).

## Modules

- `runtime.mjs` — Portable path resolution (`MAGPIE_STATE_DIR`, `MAGPIE_CACHE_DIR`, `MAGPIE_WORKSPACE`, `MAGPIE_ENV_FILE`, `MAGPIE_PYTHON`), secret lookup, safe Python CLI command builder (runtime `command -v python3` resolution, explicit exit `127` when absent), and `EADDRINUSE` retry listener (`listenWithRetry`).
- `billing-protection.mjs` — Local-only read projection for slow-layer billing guard (`stations.json`, `circuits.json`) and fast-layer cache breaker snapshots (zero network I/O, zero subprocess spawn).
- `station-probe.mjs` — Vendor-agnostic HTTP balance/usage prober supporting generic JSON dot-paths (`balancePath`) and standard New-API / One-API console responses, with automatic secret redaction.

## Environment Variables

| Variable | Fallback | Purpose |
|---|---|---|
| `MAGPIE_STATE_DIR` | `~/.local/share/dotai` | Base directory for persistent state ledgers |
| `MAGPIE_CACHE_DIR` | `~/.cache/dotai` | Base directory for local snapshots & kill switches |
| `MAGPIE_WORKSPACE` | `DOTAI_REPO` | Optional workspace root containing CLI adapters |
| `MAGPIE_ENV_FILE` | `<workspace>/profiles/common/common.sh` | Optional shell env file for `${ENV}` secret resolution |
| `MAGPIE_PYTHON` | `DOTAI_PYTHON` -> `command -v python3` | Runtime Python 3 executable override |
| `MAGPIE_BILLING_STATE_DIR` | `BILLING_GUARD_STATE_DIR` -> `<state>/billing-guard` | Billing protection state directory |

## Testing

```bash
bun test runtime.test.mjs
```
