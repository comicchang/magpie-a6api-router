# Contributing

Thank you for improving A6API Router.

## Architecture

Three layers, one direction:

1. **Layer 1 — pure policy and math**: `routing_policy`, `channel_ranker`, `latency_gate`, `pool_preview`, `cache_hit_rate`, `cache_hit_stats`, `budget_eval`, `quality_signals`, `a6api_pool_ops`, `a6api_pool_gates`, `billing_event_norm`, `billing_tariff`, `a6api_recent_perf`.
2. **Layer 2 — protocol and market adapters**: `a6api_http`, `station_adapters`, `billing_adapter`, `billing_adapters`, `a6api_channel_refresh`, `model_probe`, `probe_evidence`.
3. **Layer 3 — state, orchestration, and CLIs**: `a6api_accounts`, `a6api_scope`, `a6api_score_cache`, `a6api_write_state`, `a6api_apply_exec`, `a6api_apply_helpers`, `a6api_measured_hits`, `a6api_migration`, `price_sink`, `catalog_publish`, `route_catalog`, `route_dispatch`, `route_alerts`, `switch_roles`, `hot_route`, `billing_*`, `engine/cli/*`.

No Layer 1 module may import a Layer 3 module. The dashboard consumes engine output; it does not reimplement scoring.

## Tests

```bash
python3 -m compileall -q engine scripts
python3 -m pytest tests -q
bun test index.test.mjs page/usage-panel-logic.test.mjs
```

Add a regression test when fixing a bug that could return. Keep tests network-free: mock the JSON getter or use a temp directory.

The standalone test suite includes a secret/PII guard. If you add a fixture, use synthetic values.

## Rules

- Never commit keys, cookies, account IDs, private hostnames, or real balances.
- Keep unknown values `None` / `—`; never coerce missing data to `0`.
- Keep write-side behavior explicit: add before remove, read back after write, honor `MAGPIE_A6_ROUTE_APPLY`.
- Do not add a new framework for a small UI change. The page is native HTML/CSS/JS.
- Do not add a second source of truth for scores, pool mode, or account state.

## Pull requests

Use the template. Describe the user-visible problem, the change, and the checks you ran.
