# Features

The dashboard answers three questions: **market**, **routing deviation**, and **actual usage**. Everything else is secondary.

![Routing section](assets/routing.png)

*Synthetic demo data.*

## 1. Market

**Answers:** what channels are on sale, what do they cost, and what evidence do we have?

Per model:

- channel count and eligible count;
- effective-cost band (`ecMin` / `ecMedian`) for the standard workload;
- best cache channel and hit rate;
- fastest first-token channel and P50;
- lowest input price;
- median success rate and median first-token latency;
- suspicious-fingerprint count.

Unknown prices, hit rates, and success rates stay `null` / `—`. They are never turned into `0`, which would make a missing price look free.

Data comes from the marketplace listing plus the local `a6api.channels.json` snapshot, so pool members that are no longer in the live listing still get a score when the local snapshot has them.

## 2. Routing deviation

**Answers:** what is our current pool's best channel, what is the market's best eligible channel, and how far apart are they?

Per model:

- pool mode (`auto` / `manual`) and member count;
- current pool best channel and score;
- market optimal channel and score;
- deviation ratio `S_pool / S_opt` (shown as ×) and `gapPct = (ratio - 1) × 100`;
- replacement gain `R = 1 - S_opt / S_pool`;
- verdict: `g ≤ 5%` optimal, `R < 10%` acceptable, `R ≥ 10%` `deviated` (displayed as optimizable), missing evidence unknown;
- health: `ok`, `partial` (a member is absent from the market snapshot or currently ineligible), `empty`, `unknown`;
- reasons include health evidence (member missing from market, ineligible member, empty pool, unreadable member face) and routing evidence (market-best channel not in pool, pool order not converged, score incomplete); the page merges them into one readable status line.
- expand a model for an aggregate 2D distribution: grey dots = all quotable channels, blue rings = current pool selections, gold curve = cost/TTFT Pareto frontier. The chart answers only four aggregate questions — how many quotes have coordinates, how many are selected, how many are not selected or missing coordinates, and whether any ineligible channel slipped into the pool — via the header line and SVG `<desc>`/`aria-label`. Eligibility colors, per-channel tooltips or labels, pool-best stars, and separate eligible/pool frontiers are intentionally omitted. Chips list only the selected channel id, cost, and TTFT.

The score is the unified composite `S` from `rank_candidates`, the same function that drives pool decisions. The four-pillar `rank_channels` diagnostic is a separate plan/pin view and does not set the dashboard score. The page formats `S`; it does not recompute it.

## 3. Actual usage

**Answers:** what did we actually call, how did it perform, and which channels did it use?

Per model, in `1h / 6h / 24h / 7d` windows:

- calls;
- settled cost from charge rows;
- measured cache hit from local `usage.jsonl`;
- P50 first-token latency from local requests;
- channel split from charge rows (`#channel ×calls`).

Also shown:

- active account wallet balance;
- billing-protection state: armed, degraded, coverage, open circuits, runway.

`usage.jsonl` has no channel id. Channel attribution comes only from charge rows. The page does not guess a channel from `route_id` or time proximity.

## 4. Automatic refresh

The plugin's scheduler runs `a6api-status` every 10 minutes. That stage:

- resolves the active account;
- refreshes catalog, token quota, and channel market;
- writes `status.json`, `balance_snapshot.json`, `charge_snapshot.json`, and the per-account usage card;
- never writes the primary `a6api` card from a non-default account.

The page reads local state every 5 minutes. The explicit **Refresh** button runs the same read-only job immediately.

## 5. Automatic optimization

Scheduled stages:

- `a6api-channels` — incremental market refresh for active models;
- `route-plan` — read-only plan and deviation report;
- `route-members` — the only pool membership writer;
- `route-health` — pool health readback;
- `route-latency` — slow-channel block and anonymous-market release;
- `route-bait` — bait and price-bait quarantine;
- `billing-guard` — passive billing evidence and layered actions.

`MAGPIE_A6_ROUTE_APPLY=0` turns route membership/quarantine write stages into read-only runs; billing-guard has its own executor gate.

## 6. Multi-account and billing

- ordered accounts, cooldowns, automatic promotion;
- strict credential isolation;
- per-account usage cards (`a6api#<id>`); the default account keeps the `a6api` slot;
- passive billing event ledger, budget ledger, circuit breakers, runway alerts.

## 7. Scope

The plugin observes, ranks, and configures A6API. It does not proxy inference traffic, store prompts, or replace Magpie's gateway.
