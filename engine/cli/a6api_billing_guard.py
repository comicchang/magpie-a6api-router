#!/usr/bin/env python3
"""a6api_billing_guard — 统一被动账单防护 runner（事件账本 → gate → L0-L5 → 卡片）。

被动输入：EventLedger（routing/price/charge）+ 用户显式导入快照 + 生成物 routes/plugins；
不发起任何检测用 HTTP 请求；站身份不猜（裸行须显式 --import-station，冲突 → exit 2）。
决策面单一：每轮只调一次 plan_layers（内部唯一 gate 调用），执行面只吃 plan["actions"]；
远端写受 --apply ∧ --enable-executors ∧ executors-on 三重门，本地 circuits.json 由 local
三重门放行（offline 只锁远端，不锁本地止付）。
状态面（0600 原子写，append-only）：runner.lock 排他锁（拿不到=本轮不做事；不读事件、
不写状态）、verdicts.json、runner-state.json 游标（先事件后 offset，崩溃只重读不丢）、
route_budget.jsonl（按事件 occurred_at 归北京日；站级 max(settled, unbilled) 不相加）、
stations.json（settled 与 estimated 永不相加）；退出码 healthy 0/findings 1/error 2。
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
import contextlib
import datetime
import fcntl
import hashlib
import json
import os
import re
import socket
import sys
import tempfile
import uuid
from pathlib import Path
from typing import Iterator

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
if str(REPO_ROOT) not in sys.path:
    sys.path.insert(0, str(REPO_ROOT))

from . import a6api_spend_watch as spend_watch
from . import a6api_route_pin as route_pin
from .. import billing_adapter
from .. import billing_budget
from .. import billing_guard as bg
# 池模式/成员身份的唯一真源（`pool_mode` / `manual_member_ids`）：守卫不得自带第二套
# 口径，否则「历史 removed_at 记录算不算成员」「极严门算不算手动」两处会分叉。
from .. import pool_preview
from .. import quality_signals
from .. import route_catalog as route_catalog_lib
from .._host_bridge import get_yaml_compat as _get_yaml_compat

yaml = _get_yaml_compat()
from .. import cache_hit_rate as cache_analyzer
# 渠道快照的形状/去重口径唯一真源（守卫不得自带第二套宽容度，见 load_channel_rows）。
from ..channel_ranker import DuplicateChannelRows, load_channel_rows
# 状态目录 env 覆盖顺序的唯一真源（账本/relay circuits/billing_switch/station-hub 同序）
from ..billing_events import STATE_DIR_ENV_VARS

SCHEMA_VERSION = 1
JOB_NAME = "billing-guard"
DEFAULT_BASE = spend_watch.DEFAULT_BASE

from .._compat import (
    env_get,
    kill_switch_candidates,
    resolve_billing_state_dir,
    resolve_cache_path,
    resolve_state_path,
)

STATE_DIR = resolve_billing_state_dir()
ROUTING_DIR = Path.home() / ".config" / "magpie" / "routing"
KILL_SWITCH_PATH = resolve_cache_path("billing-guard.disabled")
_DEFAULT_KILL_SWITCH_PATH = KILL_SWITCH_PATH
# 计划 §5.7：新统一开关（优先级最高：runner 退出 + 新旧电路一起旁路）。
PROTECTION_DISABLED_PATH = resolve_cache_path("billing-protection.disabled")
_DEFAULT_PROTECTION_DISABLED_PATH = PROTECTION_DISABLED_PATH
# relay（circuits.mjs / cache_breaker）与 station-hub 同款的**状态目录内**开关文件名：
# 卡片/拒绝者看 `<state>/billing-protection.disabled`，runner 必须看同一处，否则
# 「界面显示已旁路、runner 照旧动作」。
PROTECTION_DISABLED_NAME = "billing-protection.disabled"
GUARD_DISABLED_NAME = "billing-guard.disabled"
EXECUTORS_ON_PATH = resolve_cache_path("billing-guard.executors-on")
# 名单门读点（scripts/a6api_route_pin.GUARD_VERDICTS_PATH）：verdicts 的派生投影。
DENYLIST_VERDICTS_PATH = resolve_cache_path("billing-guard", "verdicts.json")
MODELS_YML = REPO_ROOT / "profiles" / "omp" / "models.yml"
TRACKED_QUOTES_PATH = REPO_ROOT / "data" / "pricing-evidence" / "a6api.channels.json"
QUOTES_PATH = resolve_state_path("pricing-evidence", "a6api.channels.json")
FALLBACK_PATH = REPO_ROOT / "profiles" / "omp" / "billing-route-fallback.json"
GENERATED_DIR = REPO_ROOT / "magpie" / "generated"
# 价目白名单（报价快照/合同锚只用这四个数字键：无价即 unknown，绝不补 0）
PRICE_FIELDS = ("input_price_micros", "output_price_micros",
                "cache_read_price_micros", "cache_write_price_micros")
# 倍率证据随市场行下发（诊断/审计面）：渠道价相对官方价的倍率，与价目同一份
# **本轮已消费**的渠道快照行。缺证据 = unknown（绝不补默认值）。
RATIO_EVIDENCE_FIELDS = ("ratio", "realtime_ratio_usd", "realtime_ratio_unavailable")
# 价目**计费语义**元数据（§2.2/§3）：非 token 计费 / 非 USD / 档位或倍率不符时
# price_evidence 必须能判 comparable=False。只留下单价数字会被默认成
# USD/per_1m_tokens/tier=None → 生产可把不适用的价目当可比并累计 price_deviation。
PRICE_META_FIELDS = ("charge_type", "pricing_currency", "pricing_unit", "tier", "multiplier")

A6API_STATION = "a6api"
RELAY_PLUGIN_MARKER = "relay-plugin/provider.mjs"  # 兼容旧路径（relay-plugin/provider.mjs）
RELAY_PLUGIN_MARKERS = (
    RELAY_PLUGIN_MARKER,
    "relay/provider.mjs",  # relay-hub 拆分后的新路径（relay-hub/relay/provider.mjs）
)
_JS_LEX_RE = re.compile(
    r"(?P<comment>/\*[\s\S]*?\*/|//[^\n]*)"
    r"|(?P<regex_bol>\A\s*/(?:\\.|\[(?:\\.|[^\]\\\n])*\]|[^/\\\n])+/[gimsuy]*)"
    r"|(?P<regex_kw>\b(?:return|throw|case|typeof|void|delete|in|of|yield|await)\s+/(?:\\.|\[(?:\\.|[^\]\\\n])*\]|[^/\\\n])+/[gimsuy]*)"
    r"|(?P<regex>(?<=[=(:,;!?\[{&|\n])\s*/(?:\\.|\[(?:\\.|[^\]\\\n])*\]|[^/\\\n])+/[gimsuy]*)"
    r"|(?P<str>\"(?:\\.|[^\"\\])*\"|'(?:\\.|[^'\\])*')"
    r"|(?P<tpl>`(?:\\.|[^`\\])*`)"
    r"|(?P<id>[A-Za-z_$][\w$]*)"
    r"|(?P<sym>[;:.,={}()*\[\]])"
)



# Modularized into _billing_guard_{inputs,circuits,cycle}.py with full compatibility re-exports.
from ._billing_guard_inputs import *  # noqa: F401,F403
from ._billing_guard_inputs import (
    _DEFAULT_KILL_SWITCH_PATH,
    _DEFAULT_PROTECTION_DISABLED_PATH,
    _JS_LEX_RE,
    _imports_relay_provider,
    _HOST,
    _iso,
    _parse_iso,
    _num,
    _same_dir,
    _backup_corrupt,
    _read_runner_state,
    _projection_failed_alert,
    _cost_rows_equal,
    _market_rows_equal,
    _routes_provider_index,
    _station_cost_index,
    _observed_ts,
    _market_key,
    _market_channel,
    _is_configured_price_row,
    _event_channel_id,
    _row_tie_key,
    _market_row_sort_key,
    _wire_index,
    _runway_alert,
)
from ._billing_guard_circuits import *  # noqa: F401,F403
from ._billing_guard_circuits import (
    _existing_pins,
    _route_pin_auth_context,
    _switch_applied_row,
    _l1_applied_row,
    _l1_identity,
    _price_reason_hints,
    _failed_event,
    _overlay_source_route,
    _overlay_target_route,
    _overlay_publication_verdict,
    _invalid_event_alert,
    _finding_detail_counts,
    _load_balance_aliases,
    _build_console_to_route_aliases,
    _load_protected_alias_stations,
    _PROTECTED_ALIAS_STATIONS,
    _CONSOLE_TO_ROUTE_ALIASES,
    _route_evidence,
    _circuit_station_decl,
    _PROTECTION_REJECTION_MARKS,
    _is_protection_rejection,
    _circuit_token,
    _block_tokens,
    _default_cache_paths,
    _degradation_value,
    _cache_degradation,
    _breaker_pairs,
    _breaker_carrier,
    _cache_python_view,
    _evidence_ref,
)
from ._billing_guard_cycle import *  # noqa: F401,F403
from ._billing_guard_cycle import (
    _unguarded_belongs_to_station,
    _row_station,
    _strip_station_keys,
    _charge_rows,
    _whitelist_charge_rows,
    _snapshot_target,
    _write_snapshot,
    _locked_packet,
    _error_packet,
    _run_cycle,
)




def render_table(pkt: dict) -> str:
    cov = pkt.get("guard_coverage") or {}
    lines = [
        f"BILLGUARD {pkt['status']}  渠道 {pkt.get('channels', 0)}  供应商 {pkt.get('suppliers', 0)}"
        f"  新事件 {pkt.get('new_events', 0)}  余额 {pkt.get('balance_usd')!r}"
        f"  runway {pkt.get('runway_h')!r}h  {'dry_run' if pkt.get('dry_run') else 'APPLY'}",
        f"  覆盖 {cov.get('protected')}/{cov.get('total')}"
        f"  未覆盖 {len(cov.get('unguarded') or [])}  armed={pkt.get('armed')}"
        f"  degraded={pkt.get('degraded')}  站 {pkt.get('stations', 0)}",
        f"  告警 {len(pkt['alerts'])}  执行 {len(pkt.get('l1') or [])} L1 / "
        f"{len(pkt.get('switches') or [])} 切换",
    ]
    if pkt.get("executor_gate"):
        lines.insert(2, f"  执行闸: {pkt['executor_gate']}")
    layers = pkt.get("layers") or {}
    if layers:
        lines.append("  层序 " + " ".join(f"{name}={layers[name]}"
                                         for name in sorted(layers)))
    for a in pkt["alerts"]:
        lines.append(f"  [!] {a.get('kind')} {a.get('evidence_ref') or a.get('supplier') or ''} "
                     f"{a.get('reason') or a.get('msg') or ''}")
    for r in pkt.get("l1") or []:
        lines.append(f"  [L1] {r.get('action')} {r.get('kind')} {r.get('model')} "
                     f"pins={r.get('pins_after')} ok={r.get('ok')}")
    for r in pkt.get("switches") or []:
        lines.append(f"  [SW] {r.get('action')} {r.get('kind')} {r.get('model') or ''} "
                     f"{r.get('channel') or ''} ok={r.get('ok')}")
    for p in pkt.get("proposed") or []:
        lines.append(f"  [提案] {p.get('kind')} {p.get('model') or ''} "
                     f"{p.get('reason') or ''}（待人工确认）")
    for d in pkt.get("deferred") or []:
        lines.append(f"  [..] {d.get('status')} {d.get('route_key') or ''} "
                     f"{d.get('note') or ''}")
    for r in pkt.get("refusals") or []:
        lines.append(f"  [L5] refuse {r.get('scope')} {r.get('model') or ''} "
                     f"retry_after={r.get('retry_after')}s reason={r.get('reason') or ''}")
    if pkt.get("error"):
        lines.append(f"  error: {pkt['error']}")
    return "\n".join(lines)


def _confirm_alias_change(spec: str, state_dir) -> int:
    """人工核对 WIRE==MODEL 别名后写入可审计确认（只追加 confirmations，不动其他判定数据）。

    2026-11-27 会诊决议 A6：replay 逐字锚重判的**人工门**——历史帧无样本或观测含
    别的 wire 时，只有经人工核对（平台真实 served=WIRE）确认后才能解锁错账。
    """
    parts = [p.strip() for p in spec.split(":")]
    if len(parts) != 3 or not all(parts):
        print("--confirm-alias-change 须为 STATION:MODEL:WIRE（三项均非空）",
              file=sys.stderr)
        return 2
    station, model, wire = parts
    path = Path(state_dir) / "verdicts.json"
    try:
        data = json.loads(path.read_text(encoding="utf-8"))
    except (OSError, ValueError) as exc:
        print(f"verdicts.json 不可读（{path}）：{exc}", file=sys.stderr)
        return 2
    entries = data.get("models") if isinstance(data, dict) else None
    key = f"{station}|{model}"
    entry = (entries or {}).get(key)
    if entry is None:
        print(f"verdicts.json 未找到条目 {key}（键形 station|model）", file=sys.stderr)
        return 2
    ev = entry.get("evidence") if isinstance(entry.get("evidence"), dict) else None
    if not isinstance(ev, dict) or not isinstance(ev.get("identity"), dict):
        print(f"条目 {key} 无 identity 证据", file=sys.stderr)
        return 2
    ident = ev["identity"]
    confirms = ident.get("confirmations")
    if not isinstance(confirms, list):
        confirms = ident["confirmations"] = []
    now_s = datetime.datetime.now(datetime.timezone.utc).isoformat()
    operator = os.environ.get("USER") or os.environ.get("LOGNAME") or "?"
    confirms.append({"at": now_s, "operator": operator,
                     "wire": wire, "model": model})
    tmp = path.with_name(path.name + ".tmp")
    tmp.write_text(json.dumps(data, ensure_ascii=False, indent=2), encoding="utf-8")
    tmp.replace(path)
    print(f"已登记确认：{key} wire={wire}（{now_s}，operator={operator}）")
    return 0


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(
        description="BILLGUARD 决策+执行 runner（事件账本→plan_layers→执行腿）")
    parser.add_argument("--json", action="store_true", help="输出完成包（schema v1）")
    parser.add_argument("--table", action="store_true", help="人读表格")
    parser.add_argument("--apply", action="store_true",
                        help="请求执行（仍需 --enable-executors + executors-on 文件）")
    parser.add_argument("--enable-executors", action="store_true",
                        help="执行器显式授权（三重门之一）")
    parser.add_argument("--offline", action="store_true",
                        help="严格 offline：remote_control 锁 0、禁 setup 联网（只产提案；"
                             "本地 breaker/circuits.json 仍可在三重门全开时发布）")
    parser.add_argument("--state-dir", default=None,
                        help="状态目录（缺省 MAGPIE_BILLING_STATE_DIR > BILLING_GUARD_STATE_DIR > "
                             "~/.local/share/magpie/billing-guard）")
    parser.add_argument("--routing-dir", default=None, help="Magpie routing 日志目录")
    parser.add_argument("--import-charge", default=None, metavar="PATH",
                        help="导入本地账单源 → 白名单校验 → 逐站合并原子快照（非法/站身份不明 "
                             "exit 2 且原快照不变）")
    parser.add_argument("--import-balance", default=None, metavar="PATH",
                        help="导入本地余额源 → 校验 → 按站合并原子快照（标量形态须 --import-station）")
    parser.add_argument("--import-station", default=None, metavar="SID",
                        help="导入源的站身份（无站身份的裸行/标量余额必填；快照形态自带站键时"
                             "只允许重复声明同一站）")
    parser.add_argument("--replay", default=None, metavar="PATH",
                        help="回放事件文件（禁用生产 applier/setup，只走注入依赖；"
                             "未给 --state-dir 时写临时状态目录）")
    parser.add_argument("--confirm-alias-change", default=None, metavar="STATION:MODEL:WIRE",
                        help="人工核对后把 WIRE 声明为 MODEL 在该站的别名（可审计写入 "
                             "verdicts.json 条目 identity.confirmations，含 operator/at/wire），"
                             "供 replay 逐字锚重判解锁历史错账（2026-11-27 会诊决议 A6）")
    parser.add_argument("--base", default=DEFAULT_BASE)
    args = parser.parse_args(argv)

    explicit_dir = Path(args.state_dir).expanduser() if args.state_dir else None
    if args.confirm_alias_change:
        return _confirm_alias_change(args.confirm_alias_change, explicit_dir or STATE_DIR)
    replay_events = None
    if args.replay:
        try:
            replay_events = load_replay(Path(args.replay).expanduser())
        except ImportInvalid as exc:
            print(f"billing-guard 回放失败：{exc}", file=sys.stderr)
            return 2
    # 回放且未显式给目录：强制临时状态目录（绝不写生产）——导入也落同一目录，事后提示路径
    isolated_dir: Path | None = None
    if replay_events is not None and explicit_dir is None:
        isolated_dir = Path(tempfile.mkdtemp(prefix="billing-guard-replay-"))
        sdir = isolated_dir
    else:
        sdir = resolve_state_dir(explicit_dir)

    imported: list[tuple[Path, dict]] = []
    for flag, fn, filename in (("import_charge", import_charge, "charge_snapshot.json"),
                               ("import_balance", import_balance, "balance_snapshot.json")):
        source = getattr(args, flag)
        if not source:
            continue
        target = sdir / filename
        try:
            doc = fn(Path(source).expanduser(), target,
                     station_id=args.import_station)
        except ImportInvalid as exc:
            print(f"billing-guard 导入失败：{exc}", file=sys.stderr)
            return 2
        imported.append((target, doc if isinstance(doc, dict) else {}))
    # import-only 调用到此为止：快照写入即完成本次命令，不顺手跑一轮检测
    # （要「导入 + 出报告」就同时给 --json/--table/--apply/--replay）。
    if imported and not (args.json or args.table or args.apply or args.replay):
        for target, doc in imported:
            print(f"billing-guard 快照已导入：{target}")
            skipped = import_skipped_keys(doc)
            if skipped:
                print(f"  白名单丢弃键（非账单字段，不落盘）：{', '.join(skipped)}")
        return 0

    result = run_cycle(base=args.base, apply_changes=args.apply,
                       enable_executors=args.enable_executors, offline=args.offline,
                       state_dir=sdir,
                       routing_dir=Path(args.routing_dir).expanduser() if args.routing_dir else None,
                       replay=replay_events)
    pkt = result["packet"]
    if isolated_dir is not None:
        pkt["replay_isolated"] = True
        pkt["state_dir"] = str(isolated_dir)
        print(f"billing-guard 回放隔离：未给 --state-dir，使用临时状态目录 {isolated_dir}",
              file=sys.stderr)
    if args.json:
        print(json.dumps(pkt, ensure_ascii=False, indent=1))
    else:
        print(render_table(pkt))
    if pkt["status"] == "error":
        print(f"billing-guard 失败：{pkt.get('error') or 'unknown'}", file=sys.stderr)
    return EXIT_BY_STATUS.get(pkt["status"], 2)


if __name__ == "__main__":
    raise SystemExit(main())
