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


def _imports_relay_provider(index_text: str) -> bool:
    """基于 JS 词法扫描严格判定 index.mjs 是否通过真实 ESM import 接入 relay provider。

    字符串字面量、模板字符串与正则字面量作为原子 token 处理，绝不把注释、正则内引号、
    裸字符串或字符串内 `; import ... from "..."` 误判为真实 import；支持单行、多行、命名空间及副作用 import。
    """
    tokens: list[tuple[str, str]] = []
    for m in _JS_LEX_RE.finditer(index_text):
        kind = m.lastgroup
        if kind in ("comment", "regex", "regex_bol", "regex_kw"):
            continue
        if kind == "str":
            tokens.append(("STR", m.group(0)[1:-1].strip()))
        elif kind == "tpl":
            tokens.append(("TPL", ""))
        elif kind == "id":
            tokens.append(("ID", m.group(0)))
        elif kind == "sym":
            tokens.append(("SYM", m.group(0)))

    n = len(tokens)
    i = 0
    while i < n:
        kind, val = tokens[i]
        # 仅识别语句级 import（排除属性访问 `obj.import` 与动态调用 `import(...)`）
        prev_sym = tokens[i - 1] if i > 0 else (None, None)
        if kind == "ID" and val == "import" and prev_sym != ("SYM", "."):
            j = i + 1
            if j < n and tokens[j] in (("SYM", "("), ("SYM", ":"), ("SYM", "="), ("SYM", ".")):
                i = j + 1
                continue
            # 副作用导入：import "spec"
            if j < n and tokens[j][0] == "STR":
                spec = tokens[j][1]
                if any(spec == mk or spec.endswith("/" + mk) for mk in RELAY_PLUGIN_MARKERS):
                    return True
                i = j + 1
                continue
            # 常规导入：import ... from "spec"（支持多行花括号与 `* as x`）
            while j < n and tokens[j] != ("SYM", ";"):
                if tokens[j] == ("ID", "from") and j + 1 < n and tokens[j + 1][0] == "STR":
                    spec = tokens[j + 1][1]
                    if any(spec == mk or spec.endswith("/" + mk) for mk in RELAY_PLUGIN_MARKERS):
                        return True
                    j += 2
                    break
                if tokens[j] == ("ID", "import"):
                    break
                j += 1
            i = j
            continue
        i += 1
    return False
# breaker 是唯一**本地**写面动作（只改 circuits.json）：offline 也允许发布
BREAKER_KIND = "breaker"
# 账单源的行内站身份键（导入时消费，不落盘成账单字段）
STATION_ROW_KEYS = ("station_id", "station")

EVENT_WINDOW_S = 86400.0    # 卡片站级聚合窗（24h）
# 事件应用幂等记录的保留窗：24h 事件窗 + 一天崩溃重放余量（见 prune_applied）
APPLIED_ID_RETAIN_S = 2 * EVENT_WINDOW_S
# 重放窗 == 去重集保留窗：能重放的事件必然仍有 applied id 记录，停摆 >48h 恢复不双计
REPLAY_WINDOW_S = APPLIED_ID_RETAIN_S
RUNNER_LOCK_NAME = "runner.lock"   # <state>/runner.lock：整轮单进程排他锁
# 账单覆盖率门：charge 行数/路由请求数低于此值 → 该站 runway 未知（不拿账单小样本放大）
SETTLED_COVERAGE_MIN = 0.5
# 缺证据类告警（只进 detail/partial_reasons，不单独把 status 推成 findings）
NON_FINDING_ALERT_KEYS = (
    "runway:unknown",
    # plan_layers 的「缺证据」findings：证据不存在 ≠ 站点有问题（外显但降噪）
    "cache_evidence_unavailable", "cache_evidence_stale", "capabilities_unavailable",
    # `--apply` 请求了但 executors-on 未装/未授权：执行闸锁着是**稳态**（激活前一直如此），
    # 已由 packet.executor_gate / dry_run / local_exec_ok 外显——不是站级/逻辑 finding。
    # 否则每 5 分钟的调度 tick 都会 status=findings/exit 1（323 次/日纯噪声，0 动作）。
    "apply_forced_dry_run",
    # §4.4 观察预览：写面闸未开时 release/rearm 只预览不写（观察留在账本里等授权）。
    # 与 apply_forced_dry_run 同性质——门锁着是稳态，不是站级/逻辑 finding。
    "circuit_observation_preview",
    # §2.4 预算缺证据：有真实请求缺 usage/锚价 → 不按 0 计（incomplete 外显）。
    # 缺证据 ≠ 站点有问题，也不该每个 tick 把 status 翻成 findings。
    "route_budget_unpriced",
    # §4.1 身份隔离的「证据已够、下一轮回放应解除」：回放跑在事件消费之前，这一轮看到
    # eligible 是时序常态（不是站级 finding）；持续出现才需要人看，但它自己不改状态。
    "identity_admission_ready", "identity_admission_failed",
    # 计划 §P0：自管池（manual）的成员/config 只由 route_pin 成员调整逻辑单写，守卫 L1
    # 让出零写是**稳态**（每轮报 findings 会把真告警淹掉）；外显在 packet.alerts 即可。
    "pool_l1_write_held",
)
BURN_WINDOW_FRAMES = 24     # runway 24h 烧速窗（帧=60min）
BALANCE_TTL_S = 7200.0      # §4.1 balance_ttl_s：>2h 余额视为陈旧 → null（不当 0）
# §2.5/§4.4 价格证据 ≤24h：报价快照超龄 → 不进 market 面、contract 标 expected_stale
PRICE_EVIDENCE_TTL_S = 86400.0
# 价目来源里**唯一**的「配置族」标记（与 `billing_autopilot.PRICE_SOURCE_CONFIGURED`
# 同值）：`configured_price_rows()` 的 models.yml 锚价与 relay `price_observation`
# （`billing_adapter.PRICE_SOURCES` 允许 `source=configured`，response/request 都没带
# 价格时按 manifest cost 落一行）共用这个字面量。它只解释/提案，绝不进实测时间轴。
PRICE_SOURCE_CONFIGURED = "configured"
# §4.4 真实负载画像窗：近 2h 的 route_event（plan_layers usage 面）
PLAN_USAGE_WINDOW_S = 7200.0
# §3.5 切换后观察：每 60min 一个桶，≥2 个不同桶才允许升级（判定在 plan_layers）
POST_SWITCH_BUCKET_S = 3600.0
# §2.4/§4.6 缓存慢层输入：v5 断路快照 >24h（或帧不可解析）即 stale → 不参与自动换路
CACHE_EVIDENCE_TTL_S = 86400.0
CACHE_BREAKER_GLOB = "cache-breaker-*.json"
CACHE_PYTHON_STATES = ("ok", "incident", "chronic")
# 快照 writtenAt 允许的未来偏移（时钟漂移容差；超出=帧不可信，按 stale 处理）
CACHE_CLOCK_SKEW_S = 300.0
# §6 runway 分级告警阈值（小时；policy 键同名可覆盖，见 resolve_policy）
RUNWAY_P1_H = 24.0        # runway < 24h → P1（一天内将耗尽）
RUNWAY_P0_H = 6.0         # runway < 6h → P0（半天内将耗尽）
RUNWAY_CRITICAL_H = 1.0   # runway < 1h → 满级（与 gate 的 breaker_runway_h 同口径）
EXIT_BY_STATUS = {"healthy": 0, "findings": 1, "error": 2, "disabled": 0, "busy": 0}
SWITCH_KINDS = ("station_swap", "breaker")  # gate 的 L2/L4 动作
CACHE_ALERT_STATES = ("collapse", "incident", "chronic", "firing", "degraded")

# §4.4 电路恢复闭环：relay（circuits.mjs）在 <stateDir> 下追加的真实请求观察账本。
# 每条 = 一次「TTL 到期后放行的那一次真实请求」；runner 是唯一消费方。
OBSERVATION_LEDGER_NAME = "circuit-observations.jsonl"
OBSERVATION_PHASE = "seam_observe"          # relay 写观察记录时固定 phase
OBSERVATION_START_SKEW_S = 2.0              # Magpie routing.time 记在请求入口，常比 relay 写 seam_observe 早数十~数百 ms
OBSERVATION_RESULT_WINDOW_S = 3600.0        # 观察后 1h 内的同目标结果才算「这次观察」
OBSERVATION_REARM_BASE_S = 300.0            # 重新武装退避基数（×2^attempts）
OBSERVATION_REARM_MAX_S = 1800.0            # 退避上限（30min）
OBSERVATION_KEEP = 500                      # 已消费标记保留条数（runner-state 有界）
OBSERVATION_OK = ("ok",)                    # 可判「恢复」的结论
OBSERVATION_FAILURES = ("failed", "auth_error", "rate_limited", "partial_failure",
                        "client_error")     # 失败证据（可重新武装，不解封）
# §4.4 解封的**反向证据门**：观察窗内一次请求成功只证明「此刻这条路由能跑通」，绝不证明
# 价格/资金/身份事故已消除。下面这些理由前缀（`billing_guard` 的 `state_reason` 与未确认
# 提案口径）仍活跃时不得 release——解封只会让下一次请求再撞同一事故。缓存类（cache_*）
# 不在此列：缓存命中退化是费用信号，不是解封禁令。
CIRCUIT_RELEASE_BLOCK_REASONS = (
    "identity", "price_deviation", "price_drift", "unlisted", "eff_above", "eff_gt_",
    "debt", "quota", "integrity",
)
# 北京日自动付费路由预算（§2.4）：账本缺省上限/告警线（policy 同名键可覆盖）
ROUTE_BUDGET_LIMIT_USD = billing_budget.DEFAULT_LIMIT_USD
ROUTE_BUDGET_WARN_USD = billing_budget.DEFAULT_WARN_USD

_HOST = socket.gethostname()



def _iso(ts: float | None = None) -> str:
    t = datetime.datetime.now().astimezone() if ts is None else \
        datetime.datetime.fromtimestamp(float(ts)).astimezone()
    return t.isoformat(timespec="seconds")


def _parse_iso(value) -> float | None:
    """ISO8601 → epoch 秒；缺失/非法 → None（不猜时间）。"""
    if not isinstance(value, str) or not value.strip():
        return None
    text = value.strip()
    if text.endswith("Z"):
        text = text[:-1] + "+00:00"
    try:
        dt = datetime.datetime.fromisoformat(text)
    except ValueError:
        return None
    if dt.tzinfo is None:
        dt = dt.astimezone()  # naive → 本机时区（与 _iso 同源）
    return dt.timestamp()


def _num(v) -> float | None:
    if isinstance(v, bool):
        return None
    if isinstance(v, (int, float)):
        return float(v)
    if isinstance(v, str):
        try:
            return float(v)
        except ValueError:
            return None
    return None


def load_json(path: Path, default=None):
    """容错读：缺失/损坏/类型不符 → default（状态面不是决策证据，坏了就从头记账）。"""
    try:
        data = json.loads(Path(path).read_text(encoding="utf-8"))
    except (OSError, json.JSONDecodeError):
        return {} if default is None else default
    return data


def load_json_status(path: Path) -> tuple[dict, str]:
    """读状态面 → (data, "ok" | "missing" | "corrupt")；损坏不得静默当空档洗掉证据。"""
    try:
        text = Path(path).read_text(encoding="utf-8")
    except FileNotFoundError:
        return {}, "missing"
    except OSError:
        return {}, "corrupt"
    try:
        data = json.loads(text)
    except json.JSONDecodeError:
        return {}, "corrupt"
    if not isinstance(data, dict):
        return {}, "corrupt"
    return data, "ok"


def save_atomic(path: Path, text: str, *, mode: int | None = None) -> None:
    """原子写：同目录 tmp → os.replace（读者永远看到完整旧档或完整新档）。"""
    path = Path(path)
    path.parent.mkdir(parents=True, exist_ok=True)
    tmp = path.with_suffix(path.suffix + ".tmp")
    tmp.write_text(text, encoding="utf-8")
    if mode is not None:
        os.chmod(tmp, mode)
    os.replace(tmp, path)


def dump_json(data) -> str:
    return json.dumps(data, ensure_ascii=False, indent=1)



def resolve_state_dir(override=None) -> Path:
    """状态目录单一口径：显式 override > MAGPIE_BILLING_STATE_DIR > BILLING_GUARD_STATE_DIR > 默认。

    与 billing_events.state_dir / relay circuits.mjs 同序：写一处读另一处等于电路永不生效。
    """
    text = str(override).strip() if override is not None else ""
    if text:
        return Path(text).expanduser()
    for name in STATE_DIR_ENV_VARS:
        value = (os.environ.get(name) or "").strip()
        if value:
            return Path(value).expanduser()
    return STATE_DIR


class ReplayStateDirError(ValueError):
    """回放被指向生产状态目录：拒绝执行（回放注入不得写生产证据/预算/电路面）。"""


def _same_dir(left, right) -> bool:
    """两个路径是否同一目录（symlink/相对路径归一后比较；解析失败按不相等处理）。"""
    try:
        return Path(left).expanduser().resolve() == Path(right).expanduser().resolve()
    except OSError:
        return False


def resolve_run_state_dir(override=None, replay=None) -> tuple[Path, bool]:
    """→ (状态目录, 是否因 replay 强制隔离)。

    replay 不得指向生产状态目录 → ReplayStateDirError（绝不静默改道）；未显式给目录时
    强制临时目录（回放事件只是夹具，写进生产面会污染 verdicts/预算/circuits）。
    """
    text = str(override).strip() if override is not None else ""
    if text:
        chosen = Path(text).expanduser()
        if replay is not None:
            prod = resolve_state_dir(None)
            if _same_dir(chosen, prod):
                raise ReplayStateDirError(
                    "replay 不得写入生产状态目录："
                    f"{chosen}（= 环境/默认解析结果）。请给隔离的 --state-dir，"
                    "或省略 --state-dir 让 runner 用临时目录")
        return chosen, False
    if replay is not None:
        return Path(tempfile.mkdtemp(prefix="billing-guard-replay-")), True
    return resolve_state_dir(None), False


@contextlib.contextmanager
def runner_lock(lock_path: Path) -> Iterator[bool]:
    """整轮排他锁（flock LOCK_EX|LOCK_NB；与 cache_hit_rate.file_lock 同一协议）。

    yield True = 本进程持锁；False = 另一进程在跑 → 调用方什么都不做，不能阻塞等锁。
    """
    lock_path = Path(lock_path)
    lock_path.parent.mkdir(parents=True, exist_ok=True)
    fd = os.open(lock_path, os.O_WRONLY | os.O_CREAT | os.O_APPEND, 0o600)
    with os.fdopen(fd, "a") as fh:
        try:
            fcntl.flock(fh.fileno(), fcntl.LOCK_EX | fcntl.LOCK_NB)
        except OSError:  # EWOULDBLOCK：别的进程持锁
            yield False
            return
        try:
            yield True
        finally:
            fcntl.flock(fh.fileno(), fcntl.LOCK_UN)


def _backup_corrupt(path: Path, now: float | None = None) -> Path | None:
    """损坏状态面留档为 `<name>.corrupt-<utc ts>`（同目录改名，不删除、不覆盖丢证据）。"""
    path = Path(path)
    ts = float(now if now is not None else datetime.datetime.now().timestamp())
    stamp = datetime.datetime.fromtimestamp(ts, datetime.timezone.utc).strftime("%Y%m%dT%H%M%SZ")
    dest = path.with_name(f"{path.name}.corrupt-{stamp}")
    try:
        os.replace(path, dest)
    except OSError:
        return None
    return dest


def _read_runner_state(path: Path, now: float | None = None) -> tuple[dict, str]:
    """runner-state 容错读 → (data, "ok"|"missing"|"corrupt")。

    损坏时先留档 .corrupt-<ts>：否则整档重写会抹掉 applied_event_ids 等唯一证据。
    """
    data, status = load_json_status(path)
    if status == "corrupt":
        _backup_corrupt(path, now)
    return data, status


def alert_is_finding(alert) -> bool:
    """该告警是否单独构成 finding（缺证据类只进 partial_reasons/明细，不改 status）。"""
    return not (isinstance(alert, dict) and alert.get("key") in NON_FINDING_ALERT_KEYS)


def load_verdicts(path: Path) -> tuple[dict, str]:
    """verdicts.json → (verdicts, "ok"|"missing"|"corrupt")。损坏=外显 finding，不静默重建。"""
    try:
        text = Path(path).read_text(encoding="utf-8")
    except FileNotFoundError:
        return bg.new_verdicts(), "missing"
    except OSError:
        return bg.new_verdicts(), "corrupt"
    try:
        return bg.from_json(text), "ok"
    except (ValueError, TypeError):
        return bg.new_verdicts(), "corrupt"


def verdicts_projection(verdicts_text: str) -> dict:
    """整档 verdicts JSON 文本 → 名单门投影（只保 route_pin.load_denylist 读的三面）。

    真源是 <state>/verdicts.json；~/.cache 投影越小越不会把账本细节抄到缓存目录。
    """
    empty = {"channels": {}, "suppliers": {}, "whitelist": {}}
    try:
        doc = json.loads(verdicts_text)
    except (TypeError, ValueError):
        return empty
    if not isinstance(doc, dict):
        return empty
    return {key: doc.get(key) if isinstance(doc.get(key), dict) else {}
            for key in ("channels", "suppliers", "whitelist")}


def write_verdicts(verdicts_text: str, path: Path, mirror: Path | None) -> str | None:
    """写真源（失败抛 OSError）+ 名单门投影（0600 原子写）；返回投影失败原因或 None。"""
    path = Path(path)
    save_atomic(path, verdicts_text, mode=0o600)
    if mirror is None:
        return None
    mirror = Path(mirror)
    if mirror == path:
        return None
    try:
        save_atomic(mirror,
                    json.dumps(verdicts_projection(verdicts_text),
                               ensure_ascii=False, sort_keys=True, indent=1),
                    mode=0o600)
    except OSError as exc:
        return f"{type(exc).__name__}: {exc}"
    return None


def _projection_failed_alert(mirror: Path, detail: str) -> dict:
    """名单门投影写失败 → degraded finding（route_pin 名单门本轮不生效，必须外显）。"""
    return {
        "kind": "alert", "key": "verdicts_projection_failed", "severity": "P1",
        "scope": "state", "reason": "verdicts_projection_failed",
        "model": None, "channel": None, "supplier": None,
        "evidence_ref": f"state:{mirror}", "requires_human_confirm": False,
        "msg": f"名单门投影写失败（a6api_route_pin 名单门不生效）：{mirror}: {detail}",
    }


def read_models_doc(models_yml: Path | None = None) -> dict:
    """models.yml 顶层 doc（缺失/损坏/非对象/解析失败 → {}）；价目与能力表共用一次解析。"""
    path = Path(MODELS_YML if models_yml is None else models_yml)
    try:
        doc = yaml.safe_load(path.read_text(encoding="utf-8")) or {}
    except (OSError, ValueError):
        return {}
    return doc if isinstance(doc, dict) else {}


def load_model_registry(models_yml: Path | None = None) -> tuple[dict, dict]:
    """models.yml → ({provider: {model: cost 行}}, provider→{model id})。

    按 provider 分桶：同名模型跨站价差数倍，合并成一张表会把实付算错。
    """
    return registry_from_doc(read_models_doc(models_yml))


def registry_from_doc(doc: dict) -> tuple[dict, dict]:
    """已解析的 models.yml doc → 价目表/库存（与 read_models_doc 共用一次解析）。"""
    if not isinstance(doc, dict) or not doc:
        return {}, {}
    providers = doc.get("providers")
    if not isinstance(providers, dict):
        return {}, {}
    cost: dict[str, dict] = {}
    inventory: dict[str, set] = {}
    for name, block in providers.items():
        models = block.get("models") if isinstance(block, dict) else None
        ids = {str(m["id"]) for m in models or [] if isinstance(m, dict) and m.get("id")}
        inventory[str(name)] = ids
        for item in models or []:
            if not isinstance(item, dict) or not item.get("id"):
                continue
            row: dict[str, float] = {}
            # models.yml 是 OMP schema：cacheRead/cacheWrite 为驼峰，input/output 同义；
            # 两套写法都认（同一语义，不做第二份解析器）。
            for key, aliases in (("input", ("input",)), ("output", ("output",)),
                                 ("cache_read", ("cache_read", "cacheRead")),
                                 ("cache_write", ("cache_write", "cacheWrite"))):
                for alias in aliases:
                    val = (item.get("cost") or {}).get(alias)
                    if isinstance(val, (int, float)) and not isinstance(val, bool):
                        row[key] = float(val) * 1e6
                        break
            if row:
                cost.setdefault(str(name), {})[str(item["id"])] = row
    return cost, inventory


def anchors_from(cost_table: dict) -> dict:
    """gate 的合同锚面：{model: input_micros}（缺 input 的模型不入表）。"""
    return {str(m): int(round(row["input"])) for m, row in (cost_table or {}).items()
            if isinstance(row, dict) and row.get("input") is not None}


# cost 行的四个数字键（models.yml 只有这四档；1h 缓存写价缺失时按分区判 unknown）
COST_ROW_FIELDS = ("input", "output", "cache_read", "cache_write")
# route_event 的 token 分区键（与 billing_adapter._PARTITION_KEYS 同契约；此处只读不重算）
USAGE_PARTITION_KEYS = ("prompt", "completion", "cache_read", "cache_write", "cache_write_1h")


def _cost_rows_equal(left, right) -> bool:
    """两行价目是否同一份价（缺键 ≠ 有键；数字按原值比，不做四舍五入）。"""
    if not isinstance(left, dict) or not isinstance(right, dict):
        return left == right
    for field in COST_ROW_FIELDS:
        a, b = left.get(field), right.get(field)
        if a is None or b is None:
            if a is not b:
                return False
            continue
        if isinstance(a, (int, float)) and isinstance(b, (int, float)) \
                and not isinstance(a, bool) and not isinstance(b, bool):
            if float(a) != float(b):
                return False
            continue
        if a != b:
            return False
    return True


def _market_rows_equal(left, right) -> bool:
    """两行市场价目是否同一份价（比 µUSD 字段；缺键 ≠ 有键，不做四舍五入）。

    只比 input_price_micros 一族；provider/observed_at 不参与（同一份价就是同一份价）。
    """
    if not isinstance(left, dict) or not isinstance(right, dict):
        return left == right
    for field in PRICE_FIELDS:
        a, b = left.get(field), right.get(field)
        if a is None or b is None:
            if a is not b:
                return False
            continue
        if isinstance(a, (int, float)) and isinstance(b, (int, float)) \
                and not isinstance(a, bool) and not isinstance(b, bool):
            if float(a) != float(b):
                return False
            continue
        if a != b:
            return False
    return True


def _routes_provider_index(routes: list | None) -> dict:
    """生成物 routes.json → {(upstream, model): set(provider 块名)}（消歧义唯一真源）。

    source_ref 第一段即 provider 块名；同一 (站,模型) 只被一个块承载时用它消解价目歧义。
    """
    idx: dict = {}
    for route in routes if isinstance(routes, list) else []:
        if not isinstance(route, dict):
            continue
        station = route.get("upstream")
        model = route.get("model")
        ref = route.get("source_ref")
        if not isinstance(station, str) or not station or not isinstance(model, str) or not model:
            continue
        provider = str(ref).split("/", 1)[0].strip() if isinstance(ref, str) else ""
        if not provider:
            continue
        idx.setdefault((station, model), set()).add(provider)
    return idx


def _station_cost_index(cost_by_provider: dict, fallback: dict,
                        routes: list | None = None) -> tuple[dict, dict]:
    """站内价目索引 → ({station: {model|wire: cost 行}}, {station: {model: 冲突原因}})。

    只站内取价（provider 块→站只认 provider_ids）；同名不同价 = 歧义 = unknown（绝不按
    顺序取第一个，只有 routes.json 证明唯一承载者才取价）；别名只认已登记且不覆盖已有价。
    """
    stations = fallback.get("stations") if isinstance(fallback, dict) else None
    providers = cost_by_provider if isinstance(cost_by_provider, dict) else {}
    route_idx = _routes_provider_index(routes)
    tables: dict = {}
    ambiguities: dict = {}
    for sid, spec in (stations or {}).items():
        station = str(sid)
        pids = (spec.get("provider_ids") if isinstance(spec, dict) else []) or []
        pids = [str(pid) for pid in pids]
        # 逐 model 收集所有承载块的行（供歧义判定与路由消歧）
        per_model: dict = {}
        for pid in pids:
            block = providers.get(pid)
            if not isinstance(block, dict):
                continue
            for model, row in block.items():
                if isinstance(row, dict) and row:
                    per_model.setdefault(str(model), {})[pid] = row
        table: dict = {}
        conflicts: dict = {}
        for model, by_pid in per_model.items():
            rows = list(by_pid.values())
            first = rows[0]
            if all(_cost_rows_equal(first, row) for row in rows[1:]):
                table[model] = first
                continue
            allowed = route_idx.get((station, model))
            picked = [pid for pid in by_pid if allowed and pid in allowed]
            if len(picked) == 1:
                # 生成物证明该 (站, 模型) 只由一个 provider 块承载 → 按那个块取价
                table[model] = by_pid[picked[0]]
                continue
            # 多块不同价且无路由证据可消歧：不计价（unknown，绝不任选一个当价目）
            conflicts[model] = {"providers": sorted(by_pid), "reason": "ambiguous_price_rows"}
        # 别名双向补齐（只补缺键，不覆盖真实价目；与已有不同价 = 冲突，剔除该 wire）
        aliases = (spec.get("aliases") if isinstance(spec, dict) else None) or {}
        if isinstance(aliases, dict):
            for canonical, wires in aliases.items():
                canonical = str(canonical)
                wire_list = [wires] if isinstance(wires, str) else list(wires or [])
                wire_list = [str(w).strip() for w in wire_list if str(w).strip()]
                keys = [canonical] + wire_list
                have = [k for k in keys if k in table]
                if not have:
                    continue          # 既无 canonical 行也无 wire 行 = 未登记价目（unknown）
                row = table[have[0]]
                for key in keys:
                    if key in table:
                        if not _cost_rows_equal(table[key], row):
                            conflicts.setdefault(key, {
                                "providers": sorted(per_model.get(key) or {}),
                                "reason": "alias_price_conflict"})
                            table.pop(key, None)
                        continue
                    table[key] = row
        tables[station] = table
        if conflicts:
            ambiguities[station] = conflicts
    return tables, ambiguities


def subscription_models(routes: list | None) -> dict:
    """生成物 routes.json → {站 uid: set(模型)}，只收 subscription is True 的条目。

    订阅面缺价不是「未知付费」，绝不得据此把预算视图标成不完整；也不从缺价反推免费。
    """
    out: dict = {}
    for route in routes if isinstance(routes, list) else []:
        if not isinstance(route, dict) or route.get("subscription") is not True:
            continue
        station = route.get("upstream")
        model = route.get("model")
        if isinstance(station, str) and station and isinstance(model, str) and model:
            out.setdefault(station, set()).add(model)
    return out


# models.yml 里真实存在的能力字段（OMP schema）→ plan_layers 能力面键；
# 表里没有的字段（tools/privacy）不编造——「未知」不等于「兼容」也不等于「冲突」。
CAPABILITY_NUMERIC_FIELDS = (("context_window", "contextWindow"),
                             ("max_output", "maxTokens"))


def capabilities_from(models_yml: Path | None = None, fallback: dict | None = None,
                      *, doc: dict | None = None) -> dict:
    """models.yml → plan_layers 的 capabilities 面（{station/provider/model: 能力}）。

    只映射 schema 真实字段（api/images/thinking.mode/context_window/max_output）；站→provider
    取 provider_ids。空表 = 未声明（finding capabilities_unavailable，不当无冲突）。
    """
    doc = read_models_doc(models_yml) if doc is None else doc
    providers = doc.get("providers")
    if not isinstance(providers, dict):
        return {}
    stations = (fallback or {}).get("stations") if isinstance(fallback, dict) else None
    out: dict = {}
    for sid, decl in (stations or {}).items():
        ids = (decl.get("provider_ids") if isinstance(decl, dict) else None) or []
        for pid in ids:
            block = providers.get(str(pid))
            if not isinstance(block, dict):
                continue
            api = block.get("api")
            for item in block.get("models") or []:
                if not isinstance(item, dict) or not item.get("id"):
                    continue
                caps: dict = {}
                if isinstance(api, str) and api:
                    caps["protocol"] = api
                inputs = item.get("input")
                if isinstance(inputs, list) and inputs:
                    kinds = {str(x) for x in inputs}
                    caps["images"] = "image" if "image" in kinds else "text"
                thinking = item.get("thinking")
                mode = thinking.get("mode") if isinstance(thinking, dict) else None
                if isinstance(mode, str) and mode:
                    caps["effort"] = mode
                for field, key in CAPABILITY_NUMERIC_FIELDS:
                    val = item.get(key)
                    if isinstance(val, (int, float)) and not isinstance(val, bool):
                        caps[field] = int(val)
                if caps:
                    out[f"{sid}/{pid}/{item['id']}"] = caps
    return out


def contract_from(cost_table: dict, *, observed_at: float | None = None,
                  price_evidence_ttl_s: float | None = None) -> dict | None:
    """cost 表 → apply_events 的 contract 面（{"models": {model: 四项 µUSD/1M}}）。

    配置锚不是实付；空表 → None。observed_at/ttl 必须逐行下发，过期落 expected_stale
    （comparable=False，不按旧价指控）；无 observed_at 只标 expected_age_unknown。
    """
    models = {}
    freshness = {}
    if observed_at is not None:
        freshness["observed_at"] = float(observed_at)
    if price_evidence_ttl_s is not None:
        freshness["price_evidence_ttl_s"] = float(price_evidence_ttl_s)
    for model, row in (cost_table or {}).items():
        if not isinstance(row, dict):
            continue
        entry = {field: row.get(key) for field, key in (
            ("input_price_micros", "input"), ("output_price_micros", "output"),
            ("cache_read_price_micros", "cache_read"),
            ("cache_write_price_micros", "cache_write"))}
        entry.update(freshness)
        models[str(model)] = entry
    if not models:
        return None
    out = {"models": models}
    out.update(freshness)
    return out


def _observed_ts(value) -> float | None:
    """observed_at 归一：ISO8601 / epoch 秒 / 毫秒 → epoch 秒；缺失/非法 → None。"""
    if value is None or isinstance(value, bool):
        return None
    if isinstance(value, (int, float)):
        num = float(value)
        return num / 1000.0 if num > 1e12 else num
    return _parse_iso(value)


def quote_rows(path: Path | None = None) -> tuple[list[dict], float | None]:
    """渠道报价快照 → (行 list, 观测时刻 epoch 秒 | None)。

    只认行内 observed_at；未盖章行显式 observed_at=None（绝不拿文件 mtime 伪造新鲜），
    第二项只是快照级已盖章行最晚时刻。形状与去重口径以 channel_ranker.load_channel_rows
    为准；重复 (model_name, channel_id) → DuplicateChannelRows，快照整体不可用 → ([], None)。
    """
    src = Path(QUOTES_PATH if path is None else path)
    if path is None and not src.exists():
        src = TRACKED_QUOTES_PATH
    try:
        doc = json.loads(src.read_text(encoding="utf-8"))
    except (OSError, json.JSONDecodeError):
        return [], None
    try:
        loaded, _skipped = load_channel_rows(doc)
    except DuplicateChannelRows:
        raise                      # 矛盾快照是错误，不是「无快照」
    except ValueError:
        return [], None
    clean = []
    for row in loaded:
        # 逐行外显：没盖章的行把 `observed_at` 置成**显式的 None**（不是缺键）。缺键才
        # 允许消费面按调用方注入的整批时刻兜底，显式 None = 本行「无观测证据」的断言，
        # 任何快照级 max 都不得把它洗成新鲜（混合快照的主要泄漏面）。
        row = dict(row)
        if _observed_ts(row.get("observed_at")) is None:
            row["observed_at"] = None
        clean.append(row)
    stated = [ts for ts in (_observed_ts(r.get("observed_at")) for r in clean)
              if ts is not None]
    return clean, (max(stated) if stated else None)


def quotes_from_rows(rows: list[dict], *, observed_at: float | None = None,
                     price_evidence_ttl_s: float | None = None) -> dict | None:
    """"model:channel" 扁平价目表（_quote_for 契约）；无有效价目行 → None（不造 0）。

    新鲜度与 PRICE_META_FIELDS 必须逐条随行下发（否则过期/非 token 计费的价目被当可比）。
    observed_at 只对缺键的注入行生效；显式 None = 无证据，绝不按整批时刻洗成新鲜。
    """
    quotes: dict = {}
    for row in rows or []:
        if not isinstance(row, dict):
            continue
        model, channel = row.get("model_name"), row.get("channel_id")
        if model is None or channel is None:
            continue
        entry = {f: row.get(f) for f in PRICE_FIELDS if row.get(f) is not None}
        if entry:
            # 元数据缺失保持 None（price_evidence 按 unknown 处理，不补默认值）
            for field in PRICE_META_FIELDS:
                entry[field] = row.get(field)
            row_ts = _observed_ts(row.get("observed_at"))
            # 兜底只对**缺键**的注入行生效（调用方整批断言）；显式 None = 本行无证据，
            # 绝不按整批时刻洗成新鲜（quote_rows 对未盖章行就是这样标注的）。
            ts = row_ts if row_ts is not None else (
                observed_at if "observed_at" not in row else None)
            if ts is not None:
                entry["observed_at"] = float(ts)
            if price_evidence_ttl_s is not None:
                entry["price_evidence_ttl_s"] = float(price_evidence_ttl_s)
            quotes[f"{model}:{channel}"] = entry
    return quotes or None


def load_quotes(path: Path | None = None) -> dict | None:
    """渠道报价快照 → apply_events 的 quotes 面（"model:channel" 扁平键）。

    缺失/损坏/无有效行 → None；重复 (model, channel_id) → DuplicateChannelRows。
    新鲜度逐行只认 observed_at，快照级时刻绝不回灌成未盖章行。
    """
    rows, _snapshot_stamped_at = quote_rows(path)
    return quotes_from_rows(rows)


def price_evidence_ttl(policy: dict | None, fallback: dict | None) -> float:
    """价目证据 TTL 秒（真源 billing_autopilot.layer_policy）；非法/缺失 → 默认 24h。"""
    try:
        from ..billing_autopilot import layer_policy

        merged = layer_policy(policy, (fallback or {}).get("policy"))
        value = _num(merged.get("price_evidence_ttl_s"))
        return float(value) if value and value > 0 else PRICE_EVIDENCE_TTL_S
    except Exception:  # noqa: BLE001 — 依赖缺失/非法策略：TTL 回默认，判据仍按 unknown 走
        return PRICE_EVIDENCE_TTL_S


def market_rows(rows: list[dict], *, observed_at: float | None, now: float,
                ttl_s: float = PRICE_EVIDENCE_TTL_S,
                station_id: str = A6API_STATION) -> list[dict]:
    """报价快照行 → plan_layers 的 market 面（补站归属/观测时刻，超 ttl 整行剔除）。

    只复制价目白名单四键与渠道/供应商身份（0/缺=unknown 不补价）；无法证明新鲜的行不进
    market（过期价目不得成为自动换路候选）。
    """
    out: list[dict] = []
    for row in rows or []:
        if not isinstance(row, dict):
            continue
        model = row.get("model_name") or row.get("model")
        if model is None:
            continue
        stamp = _observed_ts(row.get("observed_at"))
        # 兜底只对**缺键**的注入行生效；显式 None = 本行无证据（quote_rows 的标注），
        # 整批时刻不得把它洗成新鲜。
        if stamp is None and "observed_at" not in row:
            stamp = observed_at
        if stamp is None or float(now) - float(stamp) > float(ttl_s):
            continue
        entry = {
            "station_id": row.get("station_id") or station_id,
            "model": str(model),
            "observed_at": float(stamp),
            # 来源标注（诊断用）：渠道快照的挂牌价不是实付，也不是配置锚
            "price_source": "listing",
        }
        channel = row.get("channel", row.get("channel_id"))
        if channel is not None:
            entry["channel"] = channel
        supplier = row.get("supplier") or row.get("supplier_id")
        if supplier is not None:
            entry["supplier"] = str(supplier)
        for field in PRICE_FIELDS:
            if row.get(field) is not None:
                entry[field] = row.get(field)
        # 倍率证据随行下发（诊断面）：与价目同一份已消费市场行，缺键 = 无证据。
        for field in RATIO_EVIDENCE_FIELDS:
            if row.get(field) is not None:
                entry[field] = row.get(field)
        if "tariff" in row:
            entry["tariff"] = row["tariff"]
        # 健康资格门（与 a6api_route_pin.rank_pin_candidates 同口径）：下架/成功率不
        # 达标的低价渠道不得作为候选（复核 P1：此前这些字段在 market_rows 被丢弃）。
        for field in ("recent_success_rate", "listing_availability", "status"):
            if row.get(field) is not None:
                entry[field] = row.get(field)
        out.append(entry)
    return out


def configured_price_rows(cost_by_provider: dict, fallback: dict, *,
                          observed_at: float | None) -> list[dict]:
    """models.yml 各 provider 块 cost → market 行（price_source=configured）。

    站归属取 provider_ids；observed_at 只登记 mtime（来源指纹，不是观测时刻），故本族恒为
    提案/解释面、不做整表 TTL；缺 input/output 的行跳过（算不出同负载费用）。
    """
    if observed_at is None or not isinstance(fallback, dict):
        return []
    out: list[dict] = []
    for sid, decl in (fallback.get("stations") or {}).items():
        if not isinstance(decl, dict):
            continue
        for pid in decl.get("provider_ids") or []:
            table = (cost_by_provider or {}).get(str(pid)) or {}
            for model, row in table.items():
                if not isinstance(row, dict):
                    continue
                entry = {"station_id": str(sid), "model": str(model),
                         "observed_at": float(observed_at),
                         "price_source": PRICE_SOURCE_CONFIGURED, "provider": str(pid)}
                for field, key in (("input_price_micros", "input"),
                                   ("output_price_micros", "output"),
                                   ("cache_read_price_micros", "cache_read"),
                                   ("cache_write_price_micros", "cache_write")):
                    if row.get(key) is not None:
                        entry[field] = row.get(key)
                for canonical, declaration in (fallback.get("models") or {}).items():
                    tariffs = declaration.get("tariffs") if isinstance(declaration, dict) else None
                    tariff = tariffs.get(str(pid)) if isinstance(tariffs, dict) else None
                    aliases = (decl.get("aliases") or {}).get(canonical) or []
                    if (isinstance(tariff, dict)
                            and model in (canonical, tariff.get("model"), *aliases)):
                        entry["tariff"] = {key: value for key, value in tariff.items()
                                           if key != "model"}
                if "input_price_micros" not in entry or "output_price_micros" not in entry:
                    continue
                out.append(entry)
    return out


def _market_key(row: dict) -> tuple:
    """市场行合并键：`(station_id, model)`（与 `_market_row`/`_market_rows_equal` 同口径）。"""
    return (str(row.get("station_id")), str(row.get("model")))


def _market_channel(row: dict) -> object:
    """市场行的渠道身份（`channel`，兼容 `channel_id`）；None = 无渠道归属的粗行。"""
    channel = row.get("channel", row.get("channel_id"))
    return channel


def _is_configured_price_row(row) -> bool:
    """该市场行是否属配置价族（models.yml 锚价 + relay source=configured 观察行）。

    只有显式 price_source=configured 才算（缺键按实测）；与决策面 _row_price_state 同口径。
    """
    source = row.get("price_source") if isinstance(row, dict) else None
    return isinstance(source, str) and source.strip().lower() == PRICE_SOURCE_CONFIGURED


def _event_channel_id(event: dict) -> object:
    """事件里的显式渠道身份（channel_id）；缺失/空/非法 → None（粗行，绝不反推）。

    值原样保留（int）：字符串化会把同一渠道拆成两个身份，也让同价不同型看起来像歧义。
    """
    channel = event.get("channel_id") if isinstance(event, dict) else None
    if channel is None or isinstance(channel, bool):
        return None
    if isinstance(channel, int):
        return channel
    if isinstance(channel, str):
        text = channel.strip()
        return text or None
    return None


def observation_price_rows(events: list[dict]) -> list[dict]:
    """已入库价目事件 → market 行（同 station/model/渠道/来源类各留最新一行）。

    吃 price_observation 与 charge_event.reported_prices（bill）；只补价格证据，不带
    usage/settled，实付只有 charge_event 一条来源。observed_at 取事件发生时刻，不取入库
    时刻；缺价/时间不可解析的行不出。实测按渠道分槽，配置价族（模型级粗行）与实测互不
    淘汰；淘汰/降级统一由 merged_market_rows 裁决。
    """
    best: dict = {}
    for event in events or []:
        if not isinstance(event, dict):
            continue
        if event.get("source") == "price_observation":
            price_source = str(event.get("price_source") or "observation")
        elif event.get("source") == "charge_event":
            price_source = "bill"
        else:
            continue
        prices = event.get("reported_prices")
        if not isinstance(prices, dict):
            continue
        ts = _parse_iso(event.get("occurred_at"))
        station = event.get("station_id") or event.get("provider_id")
        model = event.get("model")
        if ts is None or not isinstance(station, str) or not station.strip():
            continue
        if not isinstance(model, str) or not model.strip():
            continue
        # 全价门：input 与 output 都必须可读——只有半价算不出一单负载的费用，
        # 非法值既不补 0 也不猜，整行不出（半价行不是更弱的证据，是错误的证据）。
        inp = _num(prices.get("input_price_micros"))
        out = _num(prices.get("output_price_micros"))
        if inp is None or out is None:
            continue
        configured = _is_configured_price_row({"price_source": price_source})
        channel = None if configured else _event_channel_id(event)
        slot = ((station.strip(), model.strip()), configured, channel)
        current = best.get(slot)
        if current is not None and current[0] >= ts:
            continue
        entry = {"station_id": slot[0][0], "model": slot[0][1], "observed_at": float(ts),
                 "price_source": price_source,
                 "input_price_micros": inp, "output_price_micros": out}
        if isinstance(event.get("provider_id"), str) and event["provider_id"]:
            entry["provider"] = event["provider_id"]
        if channel is not None:
            entry["channel"] = channel
        for field in PRICE_FIELDS:
            if field in ("input_price_micros", "output_price_micros"):
                continue
            value = _num(prices.get(field))
            if value is not None:
                entry[field] = value
        if "tariff" in event:
            entry["tariff"] = event["tariff"]
        best[slot] = (float(ts), entry)
    # 渠道身份可能是 int（账单/快照）或 str（旧档），排序键统一字符串化：只为输出确定性，
    # 不改行内容（下游挑选靠 observed_at/`_row_tie_key`，不靠列表顺序）。
    return [best[slot][1] for slot in
            sorted(best, key=lambda key: (key[0], key[1], str(key[2] or "")))]


def _row_tie_key(row: dict) -> tuple:
    """实测行的确定性同刻比较键（越小越先）：输入价 → 输出价 → 来源 → 渠道。

    同刻并列绝不按读盘顺序选行；价格缺失按 inf 排，来源/渠道字符串兜底成全序。
    """
    def _price(field):
        value = _num(row.get(field))
        return float("inf") if value is None else float(value)

    return (_price("input_price_micros"), _price("output_price_micros"),
            str(row.get("price_source") or ""), str(_market_channel(row) or ""))


def _market_row_sort_key(row: dict) -> tuple:
    """market 行输出顺序（确定性）：站/模型 → 观测时刻 → 倒序价目 → 渠道身份。

    下游并列取「后来的行」，故顺序必须稳定：升序键末位即胜者（更新/更便宜/身份更富）。
    """
    channel = _market_channel(row)
    inp, out, _source, _channel_text = _row_tie_key(row)
    return (_market_key(row),
            float(_num(row.get("observed_at")) or 0.0),
            -inp, -out,
            (1, str(channel)) if channel is not None else (0, ""),
            str(row.get("price_source") or ""))


def merged_market_rows(quote_list: list[dict], *, quotes_observed_at: float | None,
                       configured: list[dict], observations: list[dict],
                       now: float, ttl_s: float = PRICE_EVIDENCE_TTL_S,
                       ambiguities: set | None = None) -> list[dict]:
    """多源价目合并：①渠道快照 ②配置价族（只补缺/只提案）③relay 真实实测。

    合并键 (station_id, model)；优先级只在实测之间比较，配置价族绝不覆盖渠道行、也不进
    实测时间轴。实测按渠道身份分槽替换与推进时间轴，配置族只补缺。实测仍按 ttl 过滤；
    同刻并列取 _row_tie_key 更小者，输出按 _market_row_sort_key 全序（与读盘顺序无关）。
    同站多块不同价 = 歧义 = unknown。
    """
    rows = market_rows(quote_list, observed_at=quotes_observed_at, now=now, ttl_s=ttl_s)
    # 实测时间轴按**渠道身份**推进，配置族抑制另用一个 key 集合：
    # · measured_keys：该 (station, model) 是否已有实测行——只用于「②配置价族只补缺」；
    # · channel_stamp：{(key, 渠道身份): 最新实测时刻}——实测之间只与**同渠道**比较/替换。
    #   按 key 单轴比较会让某渠道的最新实测把其它渠道更旧的实测整条吞掉（多渠道站/多渠道
    #   账单价目直接消失），与「③替换只作用于同渠道身份」的判据自相矛盾；同时它还会让
    #   结果依赖观测行的到达顺序（先新后旧就丢行），实测面绝不能有这种不确定性。
    measured_keys: set = set()
    channel_stamp: dict = {}
    for row in rows:
        key = _market_key(row)
        measured_keys.add(key)
        stamp = _num(row.get("observed_at")) or 0.0
        channel_key = (key, _market_channel(row))
        if channel_key not in channel_stamp or stamp > channel_stamp[channel_key]:
            channel_stamp[channel_key] = stamp
    for row in observations or []:
        if not isinstance(row, dict) or _is_configured_price_row(row):
            continue        # 配置族走下面的提案面，绝不替换实测行/推进实测时间轴
        stamp = _num(row.get("observed_at"))
        if stamp is None or float(now) - stamp > float(ttl_s):
            continue
        key = _market_key(row)
        channel = _market_channel(row)
        channel_key = (key, channel)
        previous = channel_stamp.get(channel_key)
        if previous is not None and previous > stamp:
            continue  # 更旧的实测不得倒灌（同刻走下面的确定性 tie-break）
        same = [r for r in rows
                if _market_key(r) == key and _market_channel(r) == channel]
        if previous is not None and previous == stamp and same \
                and all(_row_tie_key(r) <= _row_tie_key(row) for r in same):
            continue  # 同刻并列：确定性取更便宜的一行（绝不按输入顺序选）
        rows = [r for r in rows
                if _market_key(r) != key or _market_channel(r) != channel]
        rows.append(dict(row))
        channel_stamp[channel_key] = stamp
        measured_keys.add(key)
    # ②配置价族只补缺：无实测行时整族带出（不设 TTL，标 source=configured 交给决策面降级）。
    # 同站多个 provider 块/多来源对同一模型给出不同价 = 歧义 = unknown（与
    # `_station_cost_index` 同口径）：绝不按 provider_ids 顺序任选一行当价目；完全相同的
    # 行折叠成一行。
    configured_only: dict = {}
    configured_conflict: set = set()
    family = list(configured or []) + [r for r in (observations or [])
                                       if isinstance(r, dict)
                                       and _is_configured_price_row(r)]
    for row in family:
        key = _market_key(row)
        if key in measured_keys or key in configured_conflict:
            continue
        prior = configured_only.get(key)
        if prior is None:
            configured_only[key] = dict(row)
            continue
        if not _market_rows_equal(prior, row):
            configured_only.pop(key, None)
            configured_conflict.add(key)
    if ambiguities is not None:
        # 歧义外显：同站多块同模型不同价 → 该模型在 market 里整条消失（unknown，不是 0）。
        # 调用方据此在完成包/决策面上显式标出，绝不静默变成「没有这一路候选」。
        ambiguities.update(configured_conflict)
    rows.extend(configured_only.values())
    # 输出顺序确定性（同刻并列由下游「后来的行」胜出，必须与读盘顺序解耦）
    rows.sort(key=_market_row_sort_key)
    return rows


def load_fallback(path: Path | None = None) -> dict:
    """换路候选真源（billing-route-fallback.json）；缺失/坏 → {}（候选无 → swap_unavailable）。"""
    data = load_json(Path(FALLBACK_PATH if path is None else path), {})
    return data if isinstance(data, dict) else {}


def _wire_index(fallback: dict) -> dict:
    """回退表 stations[*].aliases → {wire(小写): canonical}（别名归一唯一索引）。

    只认已登记别名；未登记前缀/日期不盲剥。
    """
    idx: dict = {}
    for decl in (fallback.get("stations") or {}).values():
        aliases = (decl or {}).get("aliases") if isinstance(decl, dict) else None
        if not isinstance(aliases, dict):
            continue
        for model, wires in aliases.items():
            for wire in ([wires] if isinstance(wires, str) else wires or []):
                if isinstance(wire, str) and wire.strip():
                    idx.setdefault(wire.strip().lower(), str(model))
    return idx


def binding_roles(repo_root: Path, env: str | None, fallback: dict | None = None) -> dict:
    """当前 env roles.yml 的只读绑定投影 → {model: [{role,parent,provider,locator}]}。

    只读投影（roles.yml common + envs.<base>，不写文件不跑 setup）；键按已登记别名归一，
    同一绑定只登记一次；gate/autopilot 仅用于归属模型与选择热 overlay 定位。
    """
    from .. import billing_switch

    if not env:
        return {}
    wires = _wire_index(fallback or {})
    out: dict = {}
    seen: dict = {}
    for _path, _rel, binding in billing_switch._iter_bindings(Path(repo_root), str(env)):
        model = binding.get("model")
        provider = binding.get("provider")
        if not isinstance(model, str) or not model.strip() or not isinstance(provider, str):
            continue
        kind, name = binding.get("kind"), binding.get("name")
        parent = binding.get("parent")
        if kind == "agent":
            locator = {"path": "{0}.agentModelOverrides.{1}".format(parent, name),
                       "kind": "agent", "name": name, "parent": parent}
        else:
            locator = {"path": "modelRoles.{0}".format(name), "kind": "role",
                       "name": name, "parent": None}
        entry = {"role": name, "parent": parent, "provider": provider.strip(),
                 "locator": locator}
        wire = model.strip()
        for key in {wire, wires.get(wire.lower(), wire)}:
            rows = out.setdefault(key, [])
            stamp = (kind, name, parent or "")
            if stamp in seen.setdefault(key, set()):
                continue
            seen[key].add(stamp)
            rows.append(entry)
    return out


def model_providers(bindings: dict) -> dict:
    """{model: provider 块名}：绑定里该模型当前所在的块（与 gate 同一选择逻辑）。

    多块站靠它把 provider_id 收窄到真实块；没有绑定的模型不出现（绝不取首块充数）。
    """
    out: dict = {}
    for model in bindings or {}:
        choice = bg.select_binding(bindings, model) if hasattr(bg, "select_binding") else None
        provider = (choice or {}).get("provider")
        if isinstance(provider, str) and provider:
            out[str(model)] = provider
    return out


def load_binding_roles(repo_root: Path, env: str | None, fallback: dict | None = None
                       ) -> tuple[dict, str | None]:
    """binding_roles 的故障出口：不可读 = 无绑定（动作全降级 swap_unavailable）+ 外显原因。"""
    try:
        return binding_roles(repo_root, env, fallback), None
    except Exception as exc:  # noqa: BLE001 — 绑定面不可读=监控面故障，不能静默当「没有绑定」
        return {}, "{0}: {1}".format(type(exc).__name__, exc)


def build_targets(fallback: dict, *, policy: dict, provider_models: dict,
                  binding_roles_tbl: dict | None = None) -> dict:
    """换路目标注入面：薄封装 billing_autopilot.resolve_targets（解析单一真源）。

    runner 只补本机可路由性校验（provider 块存在且真实提供该模型），任一关不过不注入。
    """
    from ..billing_autopilot import resolve_targets

    resolved = resolve_targets(fallback, policy, binding_roles=binding_roles_tbl,
                               provider_models=provider_models)
    if not isinstance(resolved, dict):
        return {}
    out: dict = {}
    for key, node in resolved.items():
        if not isinstance(node, dict):
            continue
        provider_id = str(node.get("provider_id") or "")
        model = str(node.get("model") or "")
        if not provider_id or not model:
            continue
        if model not in (provider_models.get(provider_id) or ()):
            continue  # 本机路由表（models.yml）里没有这对 provider/model：不能当目标
        entry = {"provider_id": provider_id, "model": model, "role": node.get("role")}
        locator = node.get("locator")
        if isinstance(locator, dict):
            entry["locator"] = locator
        out[str(key)] = entry
    return out


def spend_window_usd(verdicts: dict, frame_lo: int, frame_hi: int, *,
                     station_id: str | None = None) -> float:
    """verdicts 滚动账本在 [frame_lo, frame_hi] 帧窗内的账面花费（USD）。

    station_id 给定时只汇总该站实扣：分母必须与分子同站，否则会误触资金电路。
    """
    total = 0.0
    for e in (verdicts.get("channels") or {}).values():
        st = e.get("station")
        # 旧账本条目没有 station 字段（A6API 单站时代）→ 视为该站；有站归属才严格过滤。
        if station_id is not None and st is not None and str(st) != str(station_id):
            continue
        for f, fb in (e.get("frames") or {}).items():
            try:
                fidx = int(f)
            except (TypeError, ValueError):
                continue
            if frame_lo <= fidx <= frame_hi:
                total += float(fb.get("spend_usd") or 0.0)
    return total


def build_context(verdicts: dict, balance_usd: float | None, anchors: dict,
                  frame_now: int, *, station_id: str | None = None) -> tuple[dict, float]:
    """gate 的慢属性注入面：runway_h（余额/24h 烧速）+ 合同锚（µUSD/1M input）。

    余额缺失/烧速为 0 → runway_h=None（缺证据≠低 runway）。
    """
    burn = spend_window_usd(verdicts, frame_now - (BURN_WINDOW_FRAMES - 1), frame_now,
                            station_id=station_id)
    runway_h = None
    if balance_usd is not None and burn > 0:
        runway_h = float(balance_usd) / (burn / float(BURN_WINDOW_FRAMES))
    context = {
        "runway_h": runway_h,
        "balance_usd": balance_usd,
        "burn_24h_usd": burn,
        "anchor_micros_by_model": dict(anchors or {}),
    }
    return context, burn


RUNWAY_SCOPE = "runway"


def runway_evidence_missing(context: dict) -> bool:
    """runway 不可算：余额缺失，或 24h 烧速为 0/缺失（缺证据≠低 runway）。"""
    burn = _num(context.get("burn_24h_usd"))
    if context.get("balance_usd") is None or _num(context.get("runway_h")) is None:
        return True
    return burn is None or burn <= 0.0


def _runway_alert(key: str, severity: str, msg: str) -> dict:
    """分级告警条目（与 gate 动作同形态：kind/reason/evidence_ref 齐备，key/severity 供外显分级）。"""
    return {
        "kind": "alert", "key": key, "severity": severity, "scope": RUNWAY_SCOPE,
        "reason": key, "model": None, "channel": None, "supplier": None,
        "evidence_ref": key, "requires_human_confirm": False, "msg": msg,
    }


def runway_alerts(policy: dict, context: dict) -> list[dict]:
    """runway 分级告警：每轮只出最高一级（<1h critical / <6h P0 / <24h P1）。

    critical 与 gate 的 breaker 并存（它是执行动作，本条是外显）；不可算只记 unknown。
    """
    if runway_evidence_missing(context):
        return [_runway_alert(
            "runway:unknown", "P2",
            "runway 不可算（余额缺失或 24h 烧速为 0/不可读）：缺证据≠低 runway，本轮不判分级")]
    runway = float(context["runway_h"])
    burn = float(context["burn_24h_usd"])
    balance = float(context["balance_usd"])
    p1 = float(policy["runway_p1_h"])
    p0 = float(policy["runway_p0_h"])
    critical = float(policy["breaker_runway_h"])
    detail = f"余额 ${balance:.4f} / 24h 烧 ${burn:.4f} → runway {runway:.2f}h（≈{runway:.1f} 小时）"
    if runway < critical:
        return [_runway_alert(
            "runway:critical", "P0",
            f"{detail}，低于满级线 {critical:g}h：gate 同时发 global breaker，账单爆炸在即")]
    if runway < p0:
        return [_runway_alert("runway:p0", "P0", f"{detail}，低于 P0 线 {p0:g}h")]
    if runway < p1:
        return [_runway_alert("runway:p1", "P1", f"{detail}，低于 P1 线 {p1:g}h")]
    return []


def resolve_policy(policy: dict | None = None) -> dict:
    """默认策略合并 + switch_cooldown_frames / runway 阈值落地（缺省用模块常量）。"""
    p = dict(bg.DEFAULT_POLICY)
    if policy:
        p.update(policy)
    if p.get("switch_cooldown_frames") is None:
        p["switch_cooldown_frames"] = int(24 * 60 / max(int(p.get("frame_minutes") or 60), 1))
    if p.get("runway_p1_h") is None:
        p["runway_p1_h"] = RUNWAY_P1_H
    if p.get("runway_p0_h") is None:
        p["runway_p0_h"] = RUNWAY_P0_H
    if p.get("breaker_runway_h") is None:
        p["breaker_runway_h"] = RUNWAY_CRITICAL_H
    return p
