#!/usr/bin/env python3
"""route_candidates — 候选路由目录 CLI（统一账单控制 · 契约一）。

两个子命令，同一份数据源（本地只读证据 → `scripts.libs.route_catalog`）：

    build    立即构建并**原子发布** `<state-dir>/route-candidates.json`
             （同目录 flock 内重读 previous ⇒ revision 严格递增；`route_id` 重复 ⇒
             中止并保留上一份；对可读档降 revision 需 --allow-revision-drop 显式确认）
    report   只出清单报告，不发布、不写盘

`--state-dir` 缺省走预算账本目录（`MAGPIE_BILLING_STATE_DIR` >
`BILLING_GUARD_STATE_DIR` > `~/.local/share/magpie/billing-guard`）——候选目录与预算账本
必须同目录。`--env` 缺省取上次 setup 的记录值（`setup_env.last_setup_env()`）。

数据面全部本地：事件账本（`billing_events.EventLedger`，`lock=False` 不取锁）、余额快照
（`balance_snapshot.json`）、实测渠道命中（`a6api_route_pin.load_measured_hits`）、A6API
渠道快照（`docs/pricing-evidence/a6api.channels.json`）、注册价目/回退表/生成路由。
零网络、零凭据、零平台写入。

用法：
    python3 scripts/route_candidates.py build [--state-dir DIR] [--env ENV] [--json]
    python3 scripts/route_candidates.py report [--state-dir DIR] [--env ENV] [--json]

退出码：0 成功；2 参数/发布失败（含 revision 非递增的来源不可读），以及非法离线组合
（env 名显式 offline 而 location 不是 work，如 `home-offline-gui`——不读证据、不写盘即退出）。
"""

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
import time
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

REPO_ROOT = _find_repo_root(__file__)
if str(REPO_ROOT) not in sys.path:      # 支持直接 `python3 scripts/route_candidates.py`
    sys.path.insert(0, str(REPO_ROOT))

from .. import route_catalog  # noqa: E402  （路径注入后再导入，仓库惯例）


def _load_json(path: Path):
    try:
        return json.loads(path.read_text(encoding="utf-8"))
    except (OSError, json.JSONDecodeError, ValueError):
        return None


def ledger_inputs(state_dir, *, now: float) -> dict:
    """本地只读证据：事件账本 + 余额快照 + 实测渠道命中（缺一项就降级为 unknown）。"""
    from . import a6api_route_pin as route_pin
    from ..billing_events import EventLedger, state_dir as resolve_state_dir

    root = resolve_state_dir(state_dir)
    notes: list[str] = []
    events: list[dict] = []
    try:
        events = EventLedger(root=root, lock=False).recent(now - route_catalog.TARIFF_TTL_S)
    except (OSError, ValueError, RuntimeError) as exc:
        # 账本读不动 = 价格/质量证据缺失（不是零），候选目录照常出、但只会是 observable。
        notes.append("events_unreadable:{0}".format(type(exc).__name__))
    balances = _load_json(Path(root) / "balance_snapshot.json")
    measured = route_pin.load_measured_hits(state_dir=root, now=now)
    if measured.get("notes"):
        notes.extend(str(n) for n in measured["notes"])
    return {"events": events, "balances": balances, "measured_hits": measured,
            "repo_root": REPO_ROOT, "_notes": notes}


def _env_name(explicit: str | None) -> str:
    if explicit:
        return explicit
    from .._host_bridge import last_setup_env

    return last_setup_env()


def _summary(report: dict, *, published: dict | None = None) -> dict:
    """人读摘要（`--json` 之外的精简面；完整清单用 `--json`）。"""
    counts = report.get("counts") or {}
    a6api = report.get("a6api") or {}
    thin = [p for p in (report.get("pools") or [])
            if p.get("selectable", 0) < route_catalog.POOL_TARGET_MIN]
    return {
        "snapshot": published,
        "generated_at": report.get("generated_at"),
        "counts": counts,
        "inventory": len(report.get("inventory") or []),
        "coverage": {key: len((report.get("coverage") or {}).get(key) or [])
                     for key in ("managed", "bypass", "unknown")},
        "drift": len(report.get("drift") or []),
        "pools_thin": [{"model": p["canonical_model"], "selectable": p["selectable"],
                        "class": p["request_class"]} for p in thin],
        "a6api": {model: {"recommended": d.get("recommended_width"),
                          "platform": d.get("platform_width"),
                          "local_selectable": d.get("local_selectable")}
                  for model, d in sorted(a6api.items())},
        "notes": report.get("notes") or [],
    }


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(
        description="候选路由目录（契约一）：build 发布 / report 清单（本地只读）")
    parser.add_argument("command", choices=("build", "report"))
    parser.add_argument("--state-dir", default=None,
                        help="状态目录（缺省 = 预算账本目录；与 route-candidates.json 同目录）")
    parser.add_argument("--env", default=None, help="投影 env（缺省 = 上次 setup 记录）")
    parser.add_argument("--json", action="store_true", help="输出完整 JSON（清单/快照同面）")
    parser.add_argument("--reset-revision", action="store_true",
                        help="仅 build：目标档缺失/不可读时重建 revision（默认中止保留上一份）；"
                             "对可读档降 revision 还需 --allow-revision-drop")
    parser.add_argument("--allow-revision-drop", action="store_true",
                        help="仅 build：显式确认允许把可读快照的 revision 降回 1"
                             "（结果带 revision_drop + previous_revision；默认拒绝）")
    args = parser.parse_args(argv)

    try:
        env = _env_name(args.env)
    except (RuntimeError, ValueError) as exc:
        print(f"route_candidates: 无法确定投影 env（{type(exc).__name__}: {exc}）；"
              "用 --env 显式指定", file=sys.stderr)
        return 2
    # 非法离线组合（显式 offline + 非 work）在**读证据/发布之前**就退出 2：组合闸与
    # `route_catalog.collect_inputs` 是同一实现（`refuse_offline_env`），不新写解析，
    # 也不探测连通性（本 CLI 契约是零网络只读）。`work-offline-gui` 与非 offline 名照常。
    # 库面抛普通异常（常驻 runner 要能 `except Exception` 兜住），退出码只在这里定。
    try:
        route_catalog.refuse_offline_env(env)
    except route_catalog.OfflineEnvRejected:
        raise SystemExit(2)      # stderr 的拒绝文案已由 reject_offline_env 打出
    now = time.time()
    # 账本/候选目录同一个 state dir：缺省时显式解析成预算账本目录（与 guard 发布面一致），
    # 这样 CLI 与常驻 guard 走同一条「余额拒绝账本 → 站摘除」路径，不会一边生效一边失效。
    state_dir = args.state_dir or str(route_catalog.ledger_state_dir(None))
    inputs = ledger_inputs(state_dir, now=now)
    notes = inputs.pop("_notes", [])
    payload = dict(inputs, env=env)

    if args.command == "report":
        # 与 build 同一口径：诊断面也必须读余额拒绝账本（否则 report 报 selectable、
        # 发布快照是 unavailable，两个面长期互相打脸）。
        catalog = route_catalog.build_catalog(**payload, state_dir=state_dir)
        report = catalog["report"]
        report["notes"] = list(notes) + list(report.get("notes") or [])
        print(json.dumps(report if args.json else _summary(report),
                         ensure_ascii=False, indent=1))
        return 0

    result = route_catalog.build_and_publish(state_dir=state_dir, now=now,
                                             reset_revision=args.reset_revision,
                                             allow_revision_drop=args.allow_revision_drop,
                                             **payload)
    report = result["report"]
    report["notes"] = list(notes) + list(report.get("notes") or [])
    published = {k: result.get(k) for k in ("status", "revision", "path", "published")}
    ok = result.get("status") == "published"
    print(json.dumps({"published": published,
                      "report": report if args.json else _summary(report, published=published)},
                     ensure_ascii=False, indent=1))
    if not ok:
        detail = result.get("published") or {}
        print(f"route_candidates build: 未发布（{detail.get('reason') or result.get('status')}）",
              file=sys.stderr)
        return 2
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
