# Changelog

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
- Default token name hint is `auto`, so users do not need a token named `dotai`.

## [0.2.x]

- Multi-account fail-over, shared market/score cache, six-hour active-model window.
- Pool planning, latency gate, bait guard, billing protection, usage panel.
