# Algorithms

This document describes what the engine computes, which constants it uses, and where the code lives. Prices are `USD / 1M tokens`; rates are basis points (`10000` = 100%) unless a field name says otherwise.

## 1. Evidence model

Three evidence families never mix:

| Family | Source | Used for |
|---|---|---|
| `route_event` | Magpie routing logs | request counts, latency, failures, served-model identity |
| `charge_event` | A6API charge snapshot | settled spend, request charges, price evidence |
| `price_observation` | relay observations and market snapshots | listed prices only |

A decision may consume all three, but the counters stay separate. Settled spend never comes from request counts; request counts never come from charges.

## 2. Cache-adjusted effective cost

A workload has `input`, `output`, reusable fraction `r`, cache discount `d`, and a conditional cache-hit rate `h`.

```
C(h) = a - b*h
a = input * ((1-r)*P_in + r*P_write) + output*P_out
b = input * r * d * (P_write - P_read)
```

All prices are per million tokens. A miss pays full input; a reusable hit pays the write tariff and earns the read discount. The result is the effective cost used by both ranking paths.

Code: `engine/channel_ranker.py::cost_line`, `effective_cost`.

## 3. Diagnostic composite (`rank_channels`, algorithm v4)

The diagnostic ranking uses four pillars. It explains why a channel is expensive or slow and powers plan/pin suggestions (`rank_pin_candidates`); it is not the dashboard score, which is the unified `S` in §4.

| Pillar | Weight | Definition |
|---|---:|---|
| Cost | 0.50 | `100 / (1 + exp(z))`, where `z` is the robust log-cost z-score |
| Stability | 0.35 | Wilson lower bound of the Bayesian reliability posterior |
| Cache | 0.10 | claimed hit rate divided by the model's best observed hit rate |
| Speed | 0.05 | TTFT score derived from the same model's distribution |

```
score = 0.50*cost + 0.35*stability + 0.10*cache + 0.05*speed
```

Cost normalization uses the median and IQR of log cost, with a floor of `log(2)`. It is a robust z, not a mean/σ z.

### Reliability posterior

Three overlapping windows are combined: recent (50%), 24h (30%), 7d (20%). Each gets a Beta prior `Beta(19, 1)` and a Wilson lower bound. The lower bound is the stability input, so thin samples cannot win by luck. Windows are not pooled as independent evidence.

### Cost-dominance guard

If the score leader is not the cheapest success-adjusted channel and costs more than `1.30×` that channel, the cheaper channel is promoted. The guard is skipped when the cheap channel has an unresolved failure.

Code: `engine/channel_ranker.py::rank_channels`, `COST_DOMINANCE_RATIO = 1.30`.

## 4. Pool score (the write-side ranking)

Pool membership uses one scalar, lower is better:

```
S = (eff_cost * cache_bonus) / success * ttft_factor * tps_factor * recent_multiplier
cache_bonus = 1 - 0.15 * h
```

- `eff_cost`: cache-adjusted effective cost at current listed prices.
- `success`: reliability posterior mean (recent/24h/7d weighted).
- `ttft_factor`: bounded penalty, capped at `2.0`.
- `tps_factor`: bounded penalty, capped at `1.15`.
- `h`: cache-hit rate used for scoring.
- `recent_multiplier`: optional local recent-performance penalty (`1.0..1.30`, then amplified by `1.35` around 1.0).

Unknown evidence is marked `unknown`, not treated as good or bad. TTFT is the only latency signal, and only pathological TTFT (the latency gate below) removes a channel for latency. Listing, price, short-context, identity/bait, and hard-failure gates also remove a channel outright.

### Dashboard deviation

The dashboard consumes the engine's final `S`; it never recomputes the score in JavaScript.
The route-detail chart is a descriptive view, not another score: x = effective cost under the standard 100k-input + 4k-output workload, y = first-token latency (log scale), grey dots = all quotable channels, blue rings = current pool selections, and the gold curve = cost/TTFT Pareto frontier. The frontier does not include the composite `S`; use the routing table for `S`-based decisions.

```
deviation = S_pool / S_opt              # ratio, compared with 1 and shown as ×
g = deviation - 1
gapPct = (deviation - 1) * 100
R = 1 - S_opt / S_pool = g / (1 + g)    # replacement gain
```

`S_pool` is the min `S` over current pool members with usable evidence; `S_opt` is the min `S` over all eligible channels in the market. In the status snapshot, `deviation` is this ratio (not `g`), `gapPct = g × 100`, and `replacementGain` is `R`.

| Verdict | Rule | Meaning |
|---|---|---|
| `optimal` | `g ≤ 5%` | current pool contains a near-optimal channel |
| `acceptable` | `R < 10%` | replacement gain is below the engine's 10% gate |
| `deviated` | `R ≥ 10%` | a replacement clears the gate; show it, do not auto-write (page label: optimizable) |
| `unknown` | any score missing | evidence incomplete; never colored red |

Verdict values are exactly `optimal`, `acceptable`, `deviated`, and `unknown`.

A 10% replacement gain equals `g ≥ 11.11%`, not 10%. The page shows the ratio and the gain so the threshold is readable.

Health and optimality are separate:

- health `ok`: all pool members have market evidence;
- health `partial`: some members are absent from the market snapshot, or a member is currently ineligible; those members can still be scheduled, so optimality uses only eligible members;
- health `empty` / `unknown`: no members, or member face unreadable.

A channel can be in the pool and still unhealthy; do not hide that behind a green deviation badge.

### Pool width

| Constant | Value | Meaning |
|---|---:|---|
| `POOL_MIN_KEEP` | 2 | Never shrink below two healthy members. |
| `POOL_SOFT_MAX` | 5 | Normal target. |
| `POOL_HARD_MAX` | 8 | Absolute cap. |
| `DEFAULT_REPLACE_GAIN` | 0.10 | A replacement must be 10% better than the member it replaces. |
| `DEFAULT_MAX_PER_SUPPLIER` | 2 | Diversity cap when at least two suppliers exist. |

The selector is not obliged to fill the soft maximum. If only one or two channels are clearly usable, it keeps them instead of adding a visibly worse channel. Consecutive score cliffs (`≥1.5×`), cumulative spread (`≥1.6×`), and a promo gap (`≥10×`) truncate the tail.

Code: `engine/channel_ranker.py::rank_candidates`, `select_pool`, `member_target`; `engine/a6api_pool_ops.py::plan_member_ops`.

## 5. Local recent-performance adjustment

Platform scores are the main signal. A bounded local penalty only moves a channel down when our own recent traffic measured it as slow:

- window: 2 hours;
- half-life: 1 hour;
- minimum samples: 8;
- penalty: `clamp((channel_median / model_median)^0.5, 1.0, 1.30)`;
- absolute removal: median first-token `≥25s` with enough samples.

The penalty never raises a channel and decays to `1.0` when evidence ages out. It is a pure function over `charge_snapshot.json`; it sends no probes.

Code: `engine/a6api_recent_perf.py`.

## 6. Cache evidence

- Claimed rate comes from the market row (`cache_hit_rate_24h`).
- Unknown rate uses the same-model median prior, capped at 50%, not zero.
- Thin samples (`n < 30`) shrink toward the prior with `n_prior = 12`.
- Measured cache hits from local charge rows can override a channel's `no_data`/`zero` claim (`a6api_measured_hits`).
- A structurally collapsed channel (enough samples, hit rate below the floor) is excluded from member candidates.

Cache floors live in `routing-policy.json`; defaults are `canonical_floor_bps = 3000` and `alert_floor_bps = 5000`.

## 7. Latency gate

The gate compares each channel only with its own model's competitive circle.

1. **Circle**: the cheapest `N` channels by cache-adjusted effective cost (`N = 30` by default, with Top 10/20/30/50 shown).
2. **Robust σ**: `IQR / 1.349`. If `IQR = 0`, fall back to `max(0.1 × median, 100ms)` and mark `degenerate`.
3. **Block**: `z ≥ 5` **and** `ttft ≥ 2.5 × median`.
4. **Release**: `z ≤ 2` **and** `ttft ≤ 1.5 × median`.
5. **TPS arm**: block only when `z_tps ≤ -5` and `tps ≤ median / 1.5`, with a reliable baseline (`n ≥ 8`, coverage `≥ 20%`).
6. **Suspicion**: `z ≤ -3` and faster than `1.5 × median` is recorded as `suspect`, never blocked.
7. **Confirmation**: a boundary case needs a new platform measurement (`last_sample_at` advances). A single extreme `z ≥ 10` may block immediately.
8. **Blast radius**: pool minimum keep is 4 for this gate; if a model would lose more than 60% of its members in one run, the run stops writing. At most 2 blocks per run per account.
9. **Release evidence**: use the anonymous market row (`public/channels/search`), which keeps disabled channels visible. No self-probe, no paid request.

Evidence freshness: sample age `≤12h`; snapshot age `≤6h` for writes; minimum 20 samples and at least 8 model rows.

Code: `engine/latency_gate.py`; thresholds `Z_BLOCK`, `Z_RELEASE`, `MEDIAN_BLOCK_MULT`.

## 8. Bait and identity gates

Four independent detectors:

| Detector | Rule | Action |
|---|---|---|
| Self-declared degradation | Text matches `非满血 / 量化 / 报错自动切模型 / 速度奇慢 / 以次充好`, after masking negated claims | Block |
| Cross-model mismatch | Observed `served` model differs from the requested model, or the identity evidence says so | Block after confirmation |
| Extreme price bait | Listed-vs-settled ratio `≥100×` with at least 2 requests | Block |
| Listing overcharge | Ratio `≥4×`, at least 2 comparable requests, at least 2 independent drift frames, settled `≥2×` listed | Block |

Negated marketing phrases such as `不降智`, `不掺假`, `不缩水` are masked before the risk regex runs, which removes the largest false-positive class.

Bait blocks use a separate reason namespace (`auto-bait:v1`) so latency recovery cannot accidentally release them. They are cleared when the channel is delisted.

Code: `engine/channel_ranker.py::detect_bait_channels`, `engine/cli/a6api_quarantine.py`.

## 9. Active-model window

Default: 6 hours (`A6API_ACTIVE_MODEL_WINDOW_S = 21600`).

1. Read local `usage.jsonl` for A6API requests inside the window.
2. If models exist:
   - crawl only those models and merge rows into the shared market snapshot;
   - run plan/health/latency/bait only for those models.
3. If no models exist:
   - crawling and optimization are skipped with `skip_reason = no_active_models`;
   - zero market requests, zero platform writes.
4. Standby accounts are never crawled or mutated until promoted.

Set `MAGPIE_A6_OPTIMIZE_ALL_MODELS=1` to cover every configured model.

## 10. Multi-account fail-over

Accounts have an ordered priority. Scheduled work selects the active account by:

1. explicit `A6API_ACTIVE_ACCOUNT`, if set and not in cooldown;
2. the sticky `active_account`, if still eligible and not in cooldown;
3. the first enabled account in `A6API_ACCOUNTS` order not in cooldown;
4. if every eligible account is in cooldown, the one whose cooldown ends first, reported as `all_accounts_in_cooldown`.

Cooldowns:

| Control | Value |
|---|---:|
| `DEFAULT_COOLDOWN_S` | 1800s |
| `--cooldown <seconds>` (`scripts/a6api_accounts.py failover`) | overrides the default for that failure |

A failure records one of `exhausted`, `auth_failed`, or `cooldown`; all use the same default length unless the caller passes an explicit cooldown. There is no per-HTTP-status cooldown table.

State is written atomically with `0600`. Secrets never enter the state file.

Code: `engine/a6api_accounts.py`.

## 11. Billing guard

The guard is passive: it consumes evidence that already exists.

### Layers

| Layer | Scope | Typical action |
|---|---|---|
| L0 | observe | findings only |
| L1 | pool | rebuild or shrink the A6API member pool |
| L2 | same model, other station | switch station |
| L3 | other model | switch only when policy allows it |
| L4 | exact circuit | open a precise breaker |
| L5 | structured refusal | no safe action; report why |

One route gets at most one lowest-feasible action per tick. Urgent funding cases try a route switch first; a circuit is the last resort when no qualified target exists. Pool-only channel evidence never opens a model circuit.

### Circuit boundary

The relay only sees `provider/model`; it cannot identify the A6API channel that served a request. A model-scope breaker therefore stops every agent session for that model, not one upstream channel.

- **Pool-only reasons** (`cache_collapse`, `cache_degradation`, `cache_breach`, `honest_expensive`) are repaired at L1: demote or remove that channel from the pool. They never open a model-scope breaker. If the pool is exhausted, the guard keeps serving the degraded route and emits a `channel_pool_exhausted` L0 alert.
- **Condemned channel reasons** (`state_blacklist`, `unlisted_no_quote`, price/identity quarantine) may open a model-scope breaker only after L1-L3 have no qualified target and no healthy channel remains. They never open one while a healthy channel is serving.
- **Account/station reasons** (`debt_*`, quota, balance, runway) remain valid model/station/global circuit reasons.
- Existing A6API model-scope pool-only circuits are released with `released_by=scope_correction`.

### Price evidence

Only comparable evidence counts: same token partitions, same workload, both listed and settled prices, sufficient volume (`≥20` requests, `≥$0.05`), and two distinct 60-minute frames. A single frame never triggers a price action.

Input-only ratios remain explanatory signals; they cannot trigger a switch or breaker.

### Budget

The daily budget ledger uses a Beijing-day boundary. Reservations are written before an action and are idempotent by `action_id`. The default guard is conservative: one L1 action per model per day, three globally.

### Identity

Identity evidence is scoped to `(station, model)`. A served-model mismatch needs a registered alias table for that model; an unregistered model produces a finding, not a block. Release requires a clean replay, zero residual mismatches, and a number of distinct clean frames.

Code: `engine/billing_guard.py`, `billing_events.py`, `billing_autopilot.py`, `billing_switch.py`, `billing_budget.py`.

## 12. Write safety

- Add before remove.
- Read back every write.
- `expected_config_version` guards platform writes.
- A write with unknown outcome is read back next round before another write.
- `429`/`503` honor `Retry-After`.
- `MAGPIE_A6_ROUTE_APPLY=0` turns route membership/quarantine write stages into read-only runs. Billing-guard actions have a separate executor gate.

## 13. Verification status

The ranking, cache, and pool paths are covered by unit tests. Platform behavior is treated as `UNVERIFIED` until a real request proves it. The dashboard labels evidence accordingly; do not read a score as a guarantee of model quality.
