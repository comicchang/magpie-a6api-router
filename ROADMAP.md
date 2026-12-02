# Roadmap

## P0 — operational truth

- [x] Market rows per model with final channel score.
- [x] Current pool best vs market optimum, deviation and replacement gain.
- [x] Usage windows `1h / 6h / 24h / 7d`, measured cache hit, channel split.
- [x] Background snapshot every 10 minutes.
- [x] Per-account usage cards; default account keeps `a6api`, others use `a6api#<id>`.
- [ ] Target pool vs live pool diff.
- [ ] Per-request channel attribution when the production side records a stable request id.

## P1 — diagnosis

- [ ] 15-minute buckets for calls, errors, cache hit, and TTFT.
- [ ] Price/effective-cost distribution per model (inline chart).
- [ ] Model/channel/agent/route filters and saved views.
- [ ] Market-declared vs locally measured cache deviation.
- [ ] Replacement suggestions with the 10% gain threshold.

## P2 — history and counterfactuals

- [ ] Historical score and deviation trend.
- [ ] Route-change before/after comparison.
- [ ] Cache-baseline drift.
- [ ] Same-workload counterfactual cost simulation.
- [ ] Estimated savings with confidence, kept separate from settled cost.
