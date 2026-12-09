#!/usr/bin/env python3
"""Rank channel JSON, generate the 16-model report, or solve cache break-even."""
from __future__ import annotations

if not __package__:
    import importlib as _importlib
    import sys as _sys
    from pathlib import Path as _BootstrapPath
    _plugin_root = str(_BootstrapPath(__file__).resolve().parents[2])
    if _plugin_root not in _sys.path:
        _sys.path.insert(0, _plugin_root)
    _importlib.import_module("engine.cli")
    __package__ = "engine.cli"


import argparse
import json
import sys
from pathlib import Path

try:
    from .. import find_repo_root as _find_repo_root
except ImportError:
    def _find_repo_root(start: str | Path | None = None) -> Path:
        cur = Path(start or __file__).resolve()
        cur = cur.parent if cur.is_file() else cur
        for cand in (cur, *cur.parents):
            if (cand / "profiles" / "components.json").is_file():
                return cand
        raise FileNotFoundError(f"未找到仓库根目录（缺少 profiles/components.json），起点: {cur}")

REPO = _find_repo_root(__file__)
if str(REPO) not in sys.path:
    sys.path.insert(0, str(REPO))
from ..channel_ranker import (Workload, break_even, load_channels,
                                       rank_channels, recommendation_markdown)


def add_workload(parser: argparse.ArgumentParser) -> None:
    parser.add_argument("--input-tokens", type=int, default=100_000)
    parser.add_argument("--output-tokens", type=int, default=4_000)
    parser.add_argument("--reusable-fraction", type=float, default=.8,
                        help="fraction of input eligible for caching, 0..1")
    parser.add_argument("--cache-discount", type=float, default=1,
                        help="multiply platform hit rate by this trust/scenario discount, 0..1")


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    sub = parser.add_subparsers(dest="command", required=True)
    rank = sub.add_parser("rank", help="rank all channels of one exact model name")
    rank.add_argument("channels", type=Path)
    rank.add_argument("model")
    rank.add_argument("--weights", type=json.loads, help="JSON object with the four weights")
    rank.add_argument("--top", type=int, default=0, help="0 means all; recommendation always uses full cohort")
    rank.add_argument("--format", choices=["json", "table"], default="json")
    report = sub.add_parser("report", help="generate the deterministic 16-model Markdown report")
    report.add_argument("channels", type=Path)
    report.add_argument("--weights", type=json.loads)
    report.add_argument("--output", type=Path)
    report.add_argument("--check", action="store_true", help="compare --output without writing; drift exits 1")
    be = sub.add_parser("break-even", help="compare two channels and solve channel A's critical hit rate")
    be.add_argument("channels", type=Path)
    be.add_argument("model")
    be.add_argument("channel_a")
    be.add_argument("channel_b")
    be.add_argument("--hit-a", type=float, help="override claimed hit rate, fraction 0..1")
    be.add_argument("--hit-b", type=float)
    be.add_argument("--success-adjusted", action="store_true",
                    help="scenario: every failed attempt costs as much as a successful attempt")
    for p in (rank, report, be):
        add_workload(p)
    args = parser.parse_args(argv)
    try:
        w = Workload(args.input_tokens, args.output_tokens, args.reusable_fraction, args.cache_discount)
        rows = load_channels(args.channels)
        if args.command == "report":
            if args.check and not args.output:
                raise ValueError("--check requires --output")
            text = recommendation_markdown(rows, args.channels, w, args.weights)
            if args.check:
                if not args.output.exists() or args.output.read_text(encoding="utf-8") != text:
                    print(f"UNVERIFIED report drift: {args.output}", file=sys.stderr)
                    return 1
                print(f"UNVERIFIED report is current: {args.output}")
            elif args.output:
                args.output.write_text(text, encoding="utf-8")
                print(f"UNVERIFIED report written: {args.output}")
            else:
                print(text, end="")
        elif args.command == "rank":
            if args.top < 0:
                raise ValueError("--top must be >= 0")
            result = rank_channels(rows, args.model, w, args.weights)
            if args.top:
                result["ranking"] = result["ranking"][:args.top]
            if args.format == "json":
                print(json.dumps(result, ensure_ascii=False, indent=2, allow_nan=False))
            else:
                print(f"UNVERIFIED {args.model}; recommendation #{result['recommendation']}")
                print("rank channel score cost_USD cost/cache/stability/speed flags")
                for r in result["ranking"]:
                    parts = "/".join(f"{v:.2f}" for v in r["components"].values())
                    print(f"{r['rank']} #{r['channel_id']} {r['score']:.2f} {r['cost_usd']:.8f} {parts} "
                          + ",".join(r["flags"]))
                for r in result["excluded"]:
                    print(f"excluded #{r['channel_id']}: {r['reason']}")
        else:
            def lookup(cid: str) -> dict:
                matches = [r for r in rows if r["model_name"] == args.model and str(r["channel_id"]) == cid]
                if len(matches) != 1:
                    raise ValueError(f"expected one {args.model}/{cid}, found {len(matches)}")
                return matches[0]
            result = break_even(lookup(args.channel_a), lookup(args.channel_b), w,
                                args.hit_a, args.hit_b, args.success_adjusted)
            print(json.dumps(result, ensure_ascii=False, indent=2, allow_nan=False))
    except (OSError, ValueError, TypeError, KeyError) as exc:
        print(f"error: {exc}", file=sys.stderr)
        return 2
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
