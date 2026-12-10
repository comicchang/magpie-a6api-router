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

STATE_DIR = Path.home() / ".local" / "share" / "dotai" / "billing-guard"
ROUTING_DIR = Path.home() / ".config" / "magpie" / "routing"
KILL_SWITCH_PATH = Path.home() / ".cache" / "dotai" / "billing-guard.disabled"
# 计划 §5.7：新统一开关（优先级最高：runner 退出 + 新旧电路一起旁路）。
PROTECTION_DISABLED_PATH = Path.home() / ".cache" / "dotai" / "billing-protection.disabled"
# relay（circuits.mjs / cache_breaker）与 station-hub 同款的**状态目录内**开关文件名：
# 卡片/拒绝者看 `<state>/billing-protection.disabled`，runner 必须看同一处，否则
# 「界面显示已旁路、runner 照旧动作」。
PROTECTION_DISABLED_NAME = "billing-protection.disabled"
GUARD_DISABLED_NAME = "billing-guard.disabled"
EXECUTORS_ON_PATH = Path.home() / ".cache" / "dotai" / "billing-guard.executors-on"
# 名单门读点（scripts/a6api_route_pin.GUARD_VERDICTS_PATH）：verdicts 的派生投影。
DENYLIST_VERDICTS_PATH = Path.home() / ".cache" / "dotai" / "billing-guard" / "verdicts.json"
MODELS_YML = REPO_ROOT / "profiles" / "omp" / "models.yml"
TRACKED_QUOTES_PATH = REPO_ROOT / "docs" / "pricing-evidence" / "a6api.channels.json"
QUOTES_PATH = Path.home() / ".local" / "share" / "dotai" / "pricing-evidence" / "a6api.channels.json"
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
SWITCH_KINDS = ("role_swap", "station_swap", "breaker")  # gate 的 L2/L3/L4 动作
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
    """当前 env 可写 config 的真实绑定 → {model: [{role,parent,provider,locator}]}。

    只读投影（roles.yml common + envs.<base>，不写文件不跑 setup）；键按已登记别名归一，
    同一绑定只登记一次；gate/autopilot 只从这里选 locator。
    """
    from .. import billing_switch

    if not env:
        return {}
    wires = _wire_index(fallback or {})
    out: dict = {}
    seen: dict = {}
    for _path, _rel, binding in billing_switch._iter_bindings(Path(repo_root), str(env)):
        if not binding.get("writable"):
            continue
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


def policy_revision(policy: dict | None) -> str:
    """策略指纹（sha8）；无策略=unknown，不编造。"""
    if not policy:
        return "unknown"
    blob = json.dumps(policy, sort_keys=True, ensure_ascii=False, default=str)
    return hashlib.sha256(blob.encode("utf-8")).hexdigest()[:8]


def merged_layer_policy(policy: dict | None, fallback: dict | None) -> dict:
    """guard policy ← 回退表 policy → 执行面合成策略（真源 billing_autopilot.layer_policy）。

    execute_l1 的 per_model_per_day/global_per_day 与分层键同值下发，同一份预算不允两套数字。
    """
    from ..billing_autopilot import layer_policy

    pol = resolve_policy(policy)
    merged = dict(pol)
    merged.update(layer_policy(pol, (fallback or {}).get("policy")))
    merged["per_model_per_day"] = merged["ordinary_per_route_day"]
    merged["global_per_day"] = merged["ordinary_global_day"]
    return merged


def reads(local: int, remote_control: int = 0) -> dict:
    """§7.3 reads 面：自动检测零远端读取（remote_detection 恒 0）。"""
    return {"local": int(local), "remote_detection": 0, "remote_control": int(remote_control)}


def normalize_coverage(coverage) -> dict:
    """guard_coverage 归一（非法输入不猜：全 0 + unguarded/disabled 空）。

    disabled 是审计面：既不进 protected 也不进 total（已停用 ≠ 保护缺口）。
    """
    if not isinstance(coverage, dict):
        return {"protected": 0, "total": 0, "unguarded": [], "disabled": []}
    unguarded = coverage.get("unguarded")
    disabled = coverage.get("disabled")
    return {
        "protected": int(coverage.get("protected") or 0),
        "total": int(coverage.get("total") or 0),
        "unguarded": list(unguarded) if isinstance(unguarded, list) else [],
        "disabled": list(disabled) if isinstance(disabled, list) else [],
    }


def packet(*, run_id: str, started_at: str, status: str, alerts: list[dict],
           completeness: str, policy_rev: str, armed: bool, dry_run: bool,
           executor_gate: str, guard_coverage: dict, degraded: bool,
           new_events: int, actions: list[dict], reads_view: dict,
           error: str | None = None, **extra) -> dict:
    """完成包（schema v1）：基础字段 + 统一防护字段（index.mjs::validatePacket 契约）。"""
    out = {
        "schema_version": SCHEMA_VERSION,
        "job": JOB_NAME,
        "run_id": run_id,
        "owner_host": _HOST,
        "policy_revision": policy_rev,
        "started_at": started_at,
        "finished_at": _iso(),
        "status": status,
        "alerts": list(alerts or []),
        "completeness": completeness,
        # —— 统一防护必需字段（§7.3）——
        "armed": bool(armed),
        "dry_run": bool(dry_run),
        "executor_gate": str(executor_gate),
        "guard_coverage": normalize_coverage(guard_coverage),
        "degraded": bool(degraded),
        "new_events": int(new_events),
        "actions": list(actions or []),
        "reads": dict(reads_view),
    }
    if error is not None:
        out["error"] = error
    out.update(extra)
    return out



SWITCH_APPLIED = "apply_switch"
# 热 overlay 与模板面**共用同一本执行账**（契约 §3.3）：冷切换写 "apply_switch"，热改
# hot-route.json 写 "route_overlay_applied"。读取侧只认前者会让 overlay 生效后的
# 冷却/双桶观察/记账全部失明（升级瞬间在途事实也会丢）。单一真源是
# `billing_autopilot.SWITCH_APPLIED_ACTIONS`；兄弟模块缺 API 时退回两个字面量，
# 绝不因为依赖面不完整丢掉已经发生的事实。
SWITCH_APPLIED_FALLBACK = ("apply_switch", "route_overlay_applied")


def switch_applied_actions() -> tuple[str, ...]:
    """成功切换结果行名（冷切换 + 热 overlay）→ 读取侧统一判据。

    函数内 import 与 execute_switches 同款（防循环依赖）；不缓存，真源变更即刻生效。
    """
    try:
        from .. import billing_autopilot as autopilot

        names = getattr(autopilot, "SWITCH_APPLIED_ACTIONS", None)
    except Exception:  # noqa: BLE001 — 依赖缺失只影响名字面，绝不冒泡到保护逻辑
        names = None
    return tuple(names) if names else SWITCH_APPLIED_FALLBACK


def execute_switches(actions: list[dict], switch_fn, journal,
                     dry_run: bool = False, now: float | None = None,
                     verdicts: dict | None = None,
                     policy: dict | None = None) -> list[dict]:
    """L2/L3/L4 切换腿（billing_autopilot.execute_switches，函数内 import）。

    模块缺失 → ImportError 冒泡转 status=error（禁止假成功）；verdicts 传入时由腿经
    billing_guard 单写者记账，runner 不二次记。
    """
    from ..billing_autopilot import execute_switches as _exec

    return _exec(actions, switch_fn, journal, dry_run=dry_run, now=now,
                 verdicts=verdicts, policy=policy)


def make_switch_fn(state_dir=None):
    """生产切换执行器（billing_switch.make_switch_fn：改 repo 模板 + setup --quick）。

    state_dir 必须与 runner 解析的一致，否则电路写去默认 HOME 路径、relay 读不到。
    """
    from .. import billing_switch as billing_switch

    return billing_switch.make_switch_fn(
        repo_root=REPO_ROOT, state_dir=str(state_dir) if state_dir else None)


#: 守卫 L1 写面让出的两类原因（计划 §P0「目标令牌与模型只从一条成员调整逻辑写入」）。
POOL_MODE_MANUAL_HOLD = "pool_manual_member_ops"
POOL_MODE_UNKNOWN_HOLD = "pool_mode_unknown"
#: manual 让出的**非 finding** 外显键（同值同时进 `NON_FINDING_ALERT_KEYS`）。
POOL_L1_WRITE_HELD_ALERT = "pool_l1_write_held"


def _existing_pins(sub: dict | None) -> list[int] | None:
    """live subscription 的在册成员 channel id（removed_at 过滤；未知 → None）。

    成员身份唯一口径 = pool_preview.manual_member_ids（历史记录 removed_at != 0 必须过滤）。
    None = 身份不可判定 → 调用方按未知处理，绝不猜某条历史记录算不算成员。
    """
    return pool_preview.manual_member_ids(sub)


def pool_l1_write_gate(subs: list[dict] | None) -> dict | None:
    """L1 applier 的池模式写闸：None = 允许写；非 None = 本轮让出写面（原因外显）。

    自管池成员与 config 由 a6api_route_pin 单写，守卫再写 = 双写事故。manual（含极严门
    签名）→ 让出零写；unknown → fail-closed 让出并外显；auto（迁移遗留）→ 走既有 CLI
    同源收敛（缺省 target=current 不删成员）。breaker 与 disable_channel 不走这条闸。
    """
    sub = pool_preview.canonical_subscription(subs)
    if sub is None:
        return None
    try:
        mode = pool_preview.pool_mode(sub)
    except Exception as exc:  # noqa: BLE001 —— 判据异常按未知处理，不猜
        return {"mode": route_pin.UNKNOWN_MODE, "reason": POOL_MODE_UNKNOWN_HOLD,
                "detail": f"pool_mode 判据异常: {type(exc).__name__}: {exc}"}
    if mode == route_pin.MANUAL_MODE:
        return {"mode": mode, "reason": POOL_MODE_MANUAL_HOLD,
                "detail": "成员与 config 由 add/remove 成员调整逻辑单写，守卫 L1 不写平台"}
    if mode != route_pin.AUTO_MODE:
        return {"mode": route_pin.UNKNOWN_MODE, "reason": POOL_MODE_UNKNOWN_HOLD,
                "detail": "pool_preview.pool_mode 不可判定（字段残缺）"}
    return None


def pool_hold_alerts(events) -> list[dict]:
    """L1 模式闸的让出事件 → 告警行。

    manual（稳态）→ 非 finding 汇总行；unknown → 每模型一条 P1 finding（保护面失明）。
    """
    out: list[dict] = []
    manual_models: list[str] = []
    for ev in events or ():
        if not isinstance(ev, dict):
            continue
        if ev.get("mode") == route_pin.UNKNOWN_MODE:
            out.append({
                "kind": "alert", "key": POOL_MODE_UNKNOWN_HOLD, "severity": "P1",
                "scope": "executors", "reason": POOL_MODE_UNKNOWN_HOLD,
                "model": ev.get("model"), "channel": ev.get("channel"),
                "supplier": None, "evidence_ref": "executors:pool-mode",
                "requires_human_confirm": True,
                "msg": ("池模式不可判定（" + str(ev.get("detail") or "字段残缺") +
                        "）：L1 写面 fail-closed 零写，池成员/config 保持现状；请核对订阅的"
                        " auto_pool_enabled / max_ratio / min_cache_hit_rate_bps"),
            })
        elif ev.get("mode") == route_pin.MANUAL_MODE:
            manual_models.append(str(ev.get("model")))
    if manual_models:
        out.append({
            "kind": "alert", "key": POOL_L1_WRITE_HELD_ALERT, "severity": "P3",
            "scope": "executors", "reason": POOL_MODE_MANUAL_HOLD,
            "model": None, "channel": None, "supplier": None,
            "evidence_ref": "executors:pool-mode", "requires_human_confirm": False,
            "msg": ("自管池（manual）L1 写面让出：成员/config 由 add/remove 成员调整逻辑"
                    "单写，守卫本轮零写（models: " +
                    ", ".join(sorted(set(manual_models))) + "）"),
        })
    return out


def _route_pin_auth_context(route_pin, sess: str, uid: str, token: str,
                            console_token: str = "", model_token: str = ""):
    if not console_token and not model_token:
        return contextlib.nullcontext()
    http_mod = getattr(route_pin, "_http_mod", None)
    scope_fn = getattr(route_pin, "_account_context", None)
    if http_mod is None or not callable(scope_fn):
        return contextlib.nullcontext()
    auth = http_mod.ConsoleAuth(
        mode="bearer",
        token=console_token or sess,
        uid=uid,
        account_id="default",
        token_name=token,
        model_token=model_token,
    )
    return scope_fn(auth)


def make_applier(base: str, sess: str, uid: str, *, token_name: str | None = None,
                 market_evidence: list[dict] | None = None,
                 snapshot_rows: list[dict] | None = None,
                 stale_gates: bool = False,
                 pool_hold_events: list | None = None,
                 console_token: str = "",
                 model_token: str = ""):
    """L1 生产 applier：fn(model, channels, prune) → {ok, steps, error}。

    动手前按 pool_l1_write_gate 判池模式：manual → 让出零写（ok=True/writes=0，结算
    l1_attempt 不占预算）；unknown → fail-closed 零写并写 pool_hold_events（P1 外显）；
    auto（迁移遗留）→ CLI 同源收敛，缺省 target=current 不删成员、config 带版本号。
    channels/market_evidence 只做只读判读；token_id 首用才解析（dry_run 永不触网）。
    """
    token = token_name or route_pin.DEFAULT_TOKEN_NAME
    cache: dict = {}

    def _subs_for(model: str) -> list[dict]:
        """该模型的 live 订阅（token_id 首用解析+缓存；订阅每次现读，不缓存池状态）。"""
        with _route_pin_auth_context(route_pin, sess, uid, token, console_token, model_token):
            if "token_id" not in cache:
                cache["token_id"] = route_pin.find_token_id(base, sess, uid, token)
            subs = route_pin.fetch_subscriptions(base, sess, uid, cache["token_id"])
        return [s for s in subs if isinstance(s, dict) and s.get("model_name") == model]

    def _write_yielded(model: str, hold: dict) -> dict:
        """让出写面的统一出口：**零写**、不占预算、不进货真台账。

        故意**不**返回 `held=True`：`execute_l1` 的 held 分支不结算先行的 `l1_attempt`
        行，下一轮 `_ordinary_budget_state` 会把孤儿 attempt 当成一次真实执行（per-model
        日额度被空动作吃掉，随后每轮都出 `ok=False` 的预算拒绝行 → 假 findings）。
        `ok=True / writes=0` 走 converged_noop 分支（结算 attempt、零写、不入 applied
        台账，语义 = 守卫这条写面没有待收敛动作）；让出原因经 `pool_hold_events` →
        `pool_hold_alerts` 进 packet.alerts 外显（manual 非 finding / unknown 为 P1）。
        """
        event = dict(hold)
        event["model"] = model
        if isinstance(pool_hold_events, list):
            pool_hold_events.append(event)
        return {"ok": True, "writes": 0, "steps": [], "error": None,
                "pool_mode": event["mode"], "pool_hold": event["reason"],
                "note": f"{event['reason']}: {event['detail']}"}

    def applier(model: str, pins, prune: bool) -> dict:
        # 先做**只读**模式预判：manual/unknown 的让出路径根本不碰 route_write.lock，
        # 因此绝不会因为成员调整逻辑正在写（抢锁 BlockingIOError）被记成 ok=False 的
        # 假故障（那会吃预算、把 status 翻成 findings，并掩盖真实失败）。
        hold = pool_l1_write_gate(_subs_for(model))
        if hold is not None:
            return _write_yielded(model, hold)
        # 写面短临界区：覆盖「读 live 订阅 → reconcile → 写 → 记账」，与 CLI apply 共用
        # 同一把 route_write.lock；只在 apply_model 内加锁时两腿仍能先后读到「无订阅」
        # 再各自 POST（create 是 hard bypass，冷却拦不住）。
        with route_pin._WriteLock():
            return _applier_locked(model, pins, prune)

    def _applier_locked(model: str, pins, prune: bool) -> dict:
        # 与 CLI 完全同源：平台 preview -> TOP 3~5 决策 -> reconcile -> apply。
        # 守卫 L1 也使用同一份需求语义（事件本身就是真实需求，active=True），
        # 不再从本地快照派生门槛，否则单机两条腿就会互相覆盖。
        subs = _subs_for(model)
        if not subs:
            return {"ok": False, "writes": 0, "steps": [],
                    "error": "needs_provisioning：共享 token 下不自动创建订阅"}
        token_id = cache["token_id"]
        # 池模式闸（锁内复核：预判到取锁之间迁移可能已把模式改成 manual）：
        # manual/unknown 一律让出写面（见 docstring），绝不凭本地快照猜模式。
        hold = pool_l1_write_gate(subs)
        if hold is not None:
            return _write_yielded(model, hold)
        by_model = {model: subs}
        live_sub = pool_preview.canonical_subscription(subs)
        gates, decisions = route_pin._preview_gate_plan(
            [model], by_model, {model})
        decision = decisions.get(model)
        if decision in {"unknown_gate", "needs_provisioning"}:
            return {"ok": True, "writes": 0, "steps": [], "held": True,
                    "error": None, "note": f"held:{decision}"}
        # 遗留 auto 模式安全边界（计划 §P0 + FixBillingGuardBridge #2）：
        # 守卫 L1 绝不把 auto 订阅静默翻成严格门槛（max_ratio=0.0001）——模式切换
        # 只能由 route_pin 迁移/成员流程在确认 ≥2 条可调度手动成员后完成。
        # 无可校准 preview（unknown/uncalibrated/hold/converged/idle）时，除非
        # MODEL_CONFIG_OVERRIDES 显式声明了与 live 偏离的人工政策，否则零写。
        overrides = dict(route_pin.model_overrides(model))
        gate = gates.get(model)
        auto_write_decisions = ("recover_top", "widen_top", "tighten_top")
        preview_actionable = bool(
            gate and decision and any(decision.startswith(p) for p in auto_write_decisions)
        )
        override_drift = {
            k: v for k, v in overrides.items()
            if k in billing_adapter.POOL_SWITCH_FIELDS and live_sub.get(k) != v
        }
        target_pins = {
            int(c) for c in (pins or ())
            if isinstance(c, int) and not isinstance(c, bool) and c > 0
        }
        live_cids = _existing_pins(live_sub)
        # 仅当目标 pin 集非空、存在被剔除的现网成员、且剔除后仍保留 ≥1 条在册成员时执行真删，
        # 避免 write_config 原样回传旧成员导致 cache_collapse 坏渠道永不出池。
        to_remove = (
            [cid for cid in live_cids if cid not in target_pins]
            if (prune and target_pins and len(live_cids) > 1)
            else []
        )
        if len(live_cids) - len(to_remove) < 1:
            to_remove = []
        if not preview_actionable and not override_drift and not to_remove:
            return {"ok": True, "writes": 0, "steps": [], "error": None,
                    "note": f"auto_noop:{decision or 'no_preview'}"}
        writer_kwargs: dict = {"base": base, "sess": sess, "uid": uid}
        if console_token:
            writer_kwargs["console_token"] = console_token
        if model_token:
            writer_kwargs["model_token"] = model_token
        writer = billing_adapter.ManualPoolWriter(**writer_kwargs)
        all_steps: list[str] = []
        total_writes = 0
        if to_remove:
            for cid in to_remove:
                rm_rb = writer.remove_member(model, cid)
                all_steps.extend(rm_rb.steps)
                if not rm_rb.ok:
                    return {"ok": False, "writes": total_writes, "steps": all_steps,
                            "error": rm_rb.error}
                total_writes += 1
        if not preview_actionable and not override_drift:
            return {"ok": True, "writes": total_writes, "steps": all_steps,
                    "readback_ok": True, "error": None}
        desired_switches: dict = {}
        for key in billing_adapter.POOL_SWITCH_FIELDS:
            if key in live_sub:
                desired_switches[key] = live_sub[key]
        if preview_actionable and isinstance(gate, dict):
            for key in ("max_ratio", "min_cache_hit_rate_bps"):
                if key in gate:
                    desired_switches[key] = gate[key]
        for key, val in overrides.items():
            if key in billing_adapter.POOL_SWITCH_FIELDS:
                desired_switches[key] = val
        try:
            pool = writer.read_pool(model)
        except (billing_adapter.ManualPoolApiError, billing_adapter.ReadbackError,
                route_pin.ApiError, OSError, ValueError) as exc:
            if total_writes > 0:
                return {"ok": False, "writes": total_writes, "steps": all_steps,
                        "error": f"read_failed:{type(exc).__name__}"}
            return {"ok": True, "held": True, "writes": 0, "steps": all_steps,
                    "error": None, "note": f"read_failed:{type(exc).__name__}"}
        try:
            rb = writer.write_config(
                model, switches=desired_switches,
                expected_config_version=pool.get("config_version"))
        except billing_adapter.ConfigVersionConflict as exc:
            if total_writes > 0:
                return {"ok": True, "writes": total_writes, "steps": all_steps,
                        "readback_ok": True, "error": None,
                        "note": "members_pruned_config_version_conflict"}
            return {"ok": True, "held": True, "writes": 0, "steps": all_steps,
                    "error": None, "note": "config_version_conflict"}
        all_steps.extend(rb.steps)
        if not rb.ok:
            return {"ok": False, "writes": total_writes, "steps": all_steps,
                    "error": rb.error}
        return {"ok": True, "writes": total_writes + 1, "steps": all_steps,
                "readback_ok": True, "error": None}

    return applier


def make_current_pins(base: str, sess: str, uid: str, *, token_name: str | None = None,
                      console_token: str = "", model_token: str = ""):
    """L1 幂等判定的当前在册成员读取器：fn(model) -> list[int] | None。

    单轮只建一次凭据/订阅视图，逐模型复用；身份走 _existing_pins（removed_at 过滤）。
    读取失败/身份不可判定 → None（execute_l1 跳过幂等判定）；dry_run 永不调用。
    """
    from . import a6api_route_pin as route_pin

    token = token_name or route_pin.DEFAULT_TOKEN_NAME
    cache: dict = {}

    def current_pins(model: str) -> list[int] | None:
        if "by_model" not in cache:
            with _route_pin_auth_context(route_pin, sess, uid, token, console_token, model_token):
                token_id = route_pin.find_token_id(base, sess, uid, token)
                subs = route_pin.fetch_subscriptions(base, sess, uid, token_id)
            by_model: dict = {}
            for sub in subs or []:
                if isinstance(sub, dict) and sub.get("model_name") is not None:
                    by_model[str(sub["model_name"])] = _existing_pins(sub)
            cache["by_model"] = by_model
        return cache["by_model"].get(str(model))

    return current_pins


def make_pins_snapshot(base: str, sess: str, uid: str, *, token_name: str | None = None,
                       console_token: str = "", model_token: str = ""):
    """计划面的当前在册成员快照：fn() -> {model: [channel_id] | None}（单轮一次拉取）。

    与 make_current_pins 同一控制面授权。计划面必须看到真实成员集，否则 L1 永远提案、
    升级不可达。身份 = manual_member_ids（removed_at 过滤）；None = 不可判定。
    """
    from . import a6api_route_pin as route_pin

    token = token_name or route_pin.DEFAULT_TOKEN_NAME
    cache: dict = {}

    def snapshot() -> dict:
        if "by_model" not in cache:
            with _route_pin_auth_context(route_pin, sess, uid, token, console_token, model_token):
                token_id = route_pin.find_token_id(base, sess, uid, token)
                subs = route_pin.fetch_subscriptions(base, sess, uid, token_id)
            by_model: dict = {}
            for sub in subs or []:
                if isinstance(sub, dict) and sub.get("model_name") is not None:
                    by_model[str(sub["model_name"])] = _existing_pins(sub)
            cache["by_model"] = by_model
        return dict(cache["by_model"])

    return snapshot


def executors_gate(enable_executors: bool, on_path: Path, *,
                   offline: bool = False, replay: bool = False) -> tuple[bool, str]:
    """远端控制面执行三重门（缺一 → 强制 dry_run）：--apply / --enable-executors / executors-on。

    --offline 与 --replay 额外关门，理由逐条可追溯；本地电路见 local_executors_gate。
    """
    if replay:
        return False, "gate: --replay 只走注入依赖（禁生产 applier/setup/切换）"
    if offline:
        return False, "gate: --offline 锁定 remote_control=0（禁 setup 联网与控制面事务）"
    if not enable_executors:
        return False, "gate: --enable-executors 未给（缺执行器显式授权）"
    if not Path(on_path).exists():
        return False, f"gate: executors-on 状态文件缺失 {on_path}"
    return True, "all gates open"


def local_executors_gate(apply_changes: bool, enable_executors: bool, on_path: Path, *,
                         replay: bool = False) -> tuple[bool, str]:
    """本地写面闸（只覆盖 breaker 的 circuits.json 发布）。

    offline 只锁远端控制，本地原子写仍须放行（否则等于关掉 429 止付）；--replay 零写面。
    """
    if replay:
        return False, "local: --replay 零写面（本地电路也不发布）"
    if not apply_changes:
        return False, "local: --apply 未给（默认 dry_run）"
    if not enable_executors:
        return False, "local: --enable-executors 未给（缺执行器显式授权）"
    if not Path(on_path).exists():
        return False, f"local: executors-on 状态文件缺失 {on_path}"
    return True, "local: all gates open"



def apply_events(verdicts: dict, events: list[dict], frame: int = 0, *,
                 quotes: dict | None = None, contract: dict | None = None,
                 aliases: dict | None = None) -> dict:
    """billing_guard.apply_events 接线壳（事件 → 账本证据；依赖未就绪 → 显式失败）。

    quotes/contract 是价格可比证据的唯一来源，缺失即 None（绝不补 0）；aliases 只认
    已登记别名与大小写，未登记前缀/日期不盲剥。
    """
    fn = getattr(bg, "apply_events", None)
    if fn is None:
        raise RuntimeError("billing_guard.apply_events 未就绪（统一事件消费依赖缺失）")
    return fn(verdicts, events, frame=frame, quotes=quotes, contract=contract,
              aliases=aliases)


def load_aliases(fallback: dict) -> dict:
    """回退表 → 按站作用域的已登记 wire 别名（{station_id: {model: set(wire)}}）。

    作用域是 (station, model)：A 站别名不能证伪 B 站 served。缺失/异常 → {}（只认大小写）。
    """
    fn = getattr(bg, "station_aliases", None)
    try:
        if fn is not None:
            out = fn(fallback)
        else:  # 旧依赖面：逐站抽表（billing_guard.aliases_from_fallback(doc, sid))
            flat = getattr(bg, "aliases_from_fallback", None)
            if flat is None or not isinstance(fallback, dict):
                return {}
            out = {}
            for sid in (fallback.get("stations") or {}):
                table = flat(fallback, sid)
                if isinstance(table, dict) and table:
                    out[str(sid).lower()] = table
    except Exception:  # noqa: BLE001 — 别名只是身份证据的辅助面，坏表不阻断主流程
        return {}
    return out if isinstance(out, dict) else {}


def migrate_legacy_switches(verdicts: dict, journal_rows: list[dict]) -> dict | None:
    """billing_guard.migrate_legacy_switches 接线壳（幂等；缺失 → None=调用方外显降级）。"""
    fn = getattr(bg, "migrate_legacy_switches", None)
    if fn is None:
        return None
    return fn(verdicts, list(journal_rows or []))


def replay_identity_evidence(verdicts: dict, aliases: dict, *,
                             clean_frames: int = 2, now: int | None = None) -> dict | None:
    """billing_guard.replay_identity_evidence 接线壳（别名迁移回放；缺失 → None=不迁移）。

    只转交：缺失依赖时按「未迁移」外显，绝不自己重算。
    """
    fn = getattr(bg, "replay_identity_evidence", None)
    if fn is None:
        return None
    return fn(verdicts, aliases, clean_frames=clean_frames, now=now)


def identity_admission_report(verdicts: dict, events: list[dict], aliases: dict, *,
                              limit: int = 8) -> dict:
    """身份隔离的证据充分性外显（只读，不改任何状态）。

    把已登记别名 + 真实 route_event 按 60min 帧重算（billing_events.identity_evidence_frames
    + alias_admission），作用域限定在当前仍被身份阻断的 (station, model)。不写 verdicts、
    不改 state、不发请求；解除仍只由 replay_identity_evidence 做。只认显式 state_reason
    以 identity 开头的条目；返回 {blocked, eligible, insufficient, routes}（routes 有界）。
    """
    from .. import billing_events as billing_events

    out: dict = {"blocked": 0, "eligible": 0, "insufficient": 0, "routes": []}
    if not isinstance(verdicts, dict):
        return out
    seen: set[tuple[str | None, str]] = set()
    for holder in ("channels", "models"):
        bucket = verdicts.get(holder)
        if not isinstance(bucket, dict):
            continue
        for entry in bucket.values():
            if not isinstance(entry, dict):
                continue
            state = str(entry.get("state") or "allow")
            if state not in bg.CHANNEL_BLOCK_STATES:
                continue
            reason = entry.get("state_reason")
            if not isinstance(reason, str) or not reason.startswith("identity"):
                continue      # 归属不明/非身份判据：解除不归身份证据，本报告不列
            station = entry.get("station") or entry.get("provider")
            station = str(station) if station else None
            model = entry.get("model")
            if not isinstance(model, str) or not model:
                continue
            key = (station, model)
            if key in seen:
                continue
            seen.add(key)
            out["blocked"] += 1
            report = billing_events.identity_evidence_frames(
                events, aliases=aliases, station_id=station, model=model)
            pending = entry.get("pending") if isinstance(entry.get("pending"), dict) else {}
            blockers = [value for value in (reason, pending.get("reason"))
                        if isinstance(value, str) and not value.startswith("identity")]
            verdict = billing_events.alias_admission(report, blockers=blockers)
            if verdict["eligible"]:
                out["eligible"] += 1
            else:
                out["insufficient"] += 1
            if len(out["routes"]) < max(int(limit or 0), 0):
                out["routes"].append({
                    "station_id": station,
                    "model": model,
                    "reason": reason,
                    "eligible": verdict["eligible"],
                    "reasons": list(verdict["reasons"]),
                    "clean_frame_count": verdict["clean_frame_count"],
                    "required_clean_frames": verdict["required_clean_frames"],
                    "served_mismatch": verdict["served_mismatch"],
                    "unregistered_wires": list(verdict["unregistered_wires"]),
                    "evidence_ref": verdict["evidence_ref"],
                })
    return out


def validate_action(action: dict, policy_revision_str: str = "") -> dict | None:
    """billing_guard.validate_action 接线壳；缺失 → None（调用方按未校验处理并外显）。"""
    fn = getattr(bg, "validate_action", None)
    if fn is None:
        return None
    return fn(action, policy_revision=policy_revision_str)


def record_switch_applied(verdicts: dict, action: dict, *, applied_at: str,
                          evidence_cursor: str) -> dict | None:
    """billing_guard.record_switch_applied 接线壳（只收真实 apply+读回通过；缺失 → None）。

    生产路径由 autopilot 直调 billing_guard；本壳给直接调用方与测试（不复制台账逻辑）。
    """
    fn = getattr(bg, "record_switch_applied", None)
    if fn is None:
        return None
    return fn(verdicts, action, applied_at=applied_at, evidence_cursor=evidence_cursor)


def make_ledger(root: Path, routing_dir: Path | None, *, charge_snapshot: Path,
                balance_snapshot: Path):
    """事件账本工厂（billing_events.EventLedger；缺失 → RuntimeError=监控故障）。"""
    from ..billing_events import EventLedger

    return EventLedger(root, routing_dir=routing_dir, charge_snapshot=charge_snapshot,
                       balance_snapshot=balance_snapshot)



def denylist_context(fallback: dict) -> dict:
    """plan_layers 的 denylist 面：只认策略排除，绝不搬观测态。

    观测态（blacklist/hold/quarantine）由 layer1_pool 消费，塞进 denylist 会绕掉白名单
    免疫并二次判罚。只取回退表显式声明；缺声明 = 空集，绝不按「最近失败过」猜。
    """
    raw = (fallback or {}).get("denylist")
    if not isinstance(raw, dict):
        return {"stations": [], "channels": [], "suppliers": []}
    out: dict = {}
    for key in ("stations", "channels", "suppliers"):
        vals = raw.get(key)
        out[key] = [str(v) for v in vals
                    if isinstance(v, (str, int)) and not isinstance(v, bool)] \
            if isinstance(vals, list) else []
    return out


def plan_usage_rows(events: list[dict], *, now: float,
                    window_s: float = PLAN_USAGE_WINDOW_S) -> list[dict]:
    """近 2h route_event → plan_layers 的 usage 面（真实负载/命中/成功率画像输入）。

    只取 route_event（账单行是实付视图，绝不相加）；站归属用 event_station_id。
    分区语义必须随行透传 usage_protocol（anthropic 的 in 不含 cache），缺失保持 None。
    """
    floor = float(now) - float(window_s)
    out: list[dict] = []
    for event in events or []:
        if not isinstance(event, dict) or event.get("source") != "route_event":
            continue
        if event.get("dispatch_only") is True:
            # 决策行派生的债务证据（无 usage）：只给债务/状态面，不参与负载/质量画像。
            continue
        ts = _parse_iso(event.get("occurred_at"))
        model = event.get("model")
        if ts is None or ts < floor or ts > float(now) or model is None:
            continue
        ref = event.get("evidence_ref")
        evidence_ref = dict(ref) if isinstance(ref, dict) else {}
        protocol = evidence_ref.get("usage_protocol")
        if not isinstance(protocol, str) or not protocol.strip():
            # 兼容显式顶层声明（normalizer 契约写在 evidence_ref；两者同义）
            protocol = event.get("usage_protocol")
        protocol = protocol.strip() if isinstance(protocol, str) and protocol.strip() else None
        if protocol is not None:
            evidence_ref["usage_protocol"] = protocol
        explicit_station = event.get("station_id")
        out.append({
            "ts": ts,
            "occurred_at": event.get("occurred_at"),
            # 站推断标记随行透传：消费方（质量/债务）不得把 carrier 兜底当真实站。
            "station_inferred": not (isinstance(explicit_station, str) and explicit_station.strip()),
            "source": "route_event",
            "station_id": event_station_id(event),
            "provider_id": event.get("provider_id"),
            "model": str(model),
            # usage 分区（cache_read/cache_write/cache_write_1h）随 usage 原样透传
            "usage": event.get("usage"),
            "usage_protocol": protocol,
            "evidence_ref": evidence_ref,
            "route": event.get("route"),
        })
    return out


def switch_target_identity(row: dict, fallback: dict | None = None) -> dict:
    """switch 行/台账项 → 目标身份 {stations, providers, model}（只认已声明值）。

    station_id/provider_id 在动作里是源身份，观察面只认 target（目的地），否则会把「旧站
    还在失败」误读成「新目标仍命中」。provider→站取 provider_ids。
    """
    target = row.get("target") if isinstance(row.get("target"), dict) else {}
    model = target.get("model") or row.get("model")
    providers = set()
    for value in (target.get("provider_id"), target.get("provider"),
                  target.get("station_id"), target.get("station")):
        text = str(value).strip() if value is not None else ""
        if text:
            providers.add(text)
    stations = set(providers)  # 事件里 provider_id 常直接是 carrier uid（=站 uid）
    for sid, decl in ((fallback or {}).get("stations") or {}).items():
        ids = {str(p) for p in ((decl or {}).get("provider_ids") or [])}
        if ids & providers:
            stations.add(str(sid))
    return {"stations": stations, "providers": providers,
            "model": str(model) if model is not None else None}


def _switch_applied_row(row: dict) -> bool:
    """journal 行是否证明「真的执行了」：结果行 ∧ (applied ∨ ok 且读回未失败)。

    动作名同时认 apply_switch 与 route_overlay_applied（真源 switch_applied_actions），
    漏认会让 post_switch/冷却/升级对 overlay 失明。
    """
    if str(row.get("action") or "") not in switch_applied_actions():
        return False
    if row.get("applied") is True:
        return True
    return row.get("ok") is True and row.get("readback_ok") is not False


def _l1_applied_row(row: dict) -> bool:
    """L1 行是否证明「真的执行了」：action=="apply" ∧ (applied ∨ ok 且读回未失败)。

    L1 不产 apply_switch 行；不认它观察面会永远停在 awaiting_evidence。
    """
    if str(row.get("action") or "") != "apply":
        return False
    if row.get("applied") is True:
        return True
    return row.get("ok") is True and row.get("readback_ok") is not False


def _l1_identity(row: dict, fallback: dict | None = None) -> dict:
    """L1 成功动作的观察身份 = 源路由本身（pin 池重建不换站、不换模型）。

    L1 的目的地就是源路由，故 station_id/provider_id/model 都是观察对象。
    """
    model = row.get("model")
    providers = set()
    for value in (row.get("provider_id"), row.get("station_id")):
        text = str(value).strip() if value is not None else ""
        if text:
            providers.add(text)
    stations = set(providers)  # 事件里 provider_id 常直接是 carrier uid（=站 uid）
    for sid, decl in ((fallback or {}).get("stations") or {}).items():
        ids = {str(p) for p in ((decl or {}).get("provider_ids") or [])}
        if ids & providers:
            stations.add(str(sid))
    return {"stations": stations, "providers": providers,
            "model": str(model) if model is not None else None}


def route_key_of(station_id, provider_id, model) -> str:
    """路由键（与 billing_autopilot._route_key 同形：station|provider|model）。"""
    return f"{station_id or '*'}|{provider_id or '*'}|{model or '*'}"


def build_applied_switches(verdicts: dict, journal_rows: list[dict]) -> list[dict]:
    """verdicts["switches"]（真实 apply 台账）→ plan_layers 的 applied_switches 面。

    route_key 由同 action_id 的 journal 行补全（switch 认 apply_switch，L1 认 apply）；
    补不出源身份就不带 route_key。key 保留台账键供审计；predicate 不下发。
    """
    switches = (verdicts or {}).get("switches")
    if not isinstance(switches, dict) or not switches:
        return []
    by_id = {}
    for row in journal_rows or []:
        if not isinstance(row, dict):
            continue
        if not _switch_applied_row(row) and not _l1_applied_row(row):
            continue
        ident = row.get("action_id")
        if ident:
            by_id.setdefault(str(ident), row)
    out: list[dict] = []
    for key, rec in switches.items():
        if not isinstance(rec, dict):
            continue
        action_id = rec.get("action_id")
        row = by_id.get(str(action_id)) if action_id else None
        entry = {
            "key": str(key),
            "action_id": action_id,
            "level": rec.get("level"),
            "applied_at": rec.get("applied_at"),
            "applied_frame": rec.get("applied_frame"),
            "target": rec.get("target"),
        }
        if isinstance(row, dict):
            entry["route_key"] = route_key_of(row.get("station_id"),
                                             row.get("provider_id"), row.get("model"))
        out.append(entry)
    return out


def _price_reason_hints() -> tuple[str, ...]:
    """价格族理由线索词（真源 billing_autopilot.PRICE_REASON_HINTS）；缺失 → 空元组。"""
    try:
        from ..billing_autopilot import PRICE_REASON_HINTS
    except Exception:  # noqa: BLE001 — 依赖缺失不得让观察面崩
        return ()
    return tuple(str(hint) for hint in PRICE_REASON_HINTS or ())


def _failed_event(event: dict) -> bool:
    """该路由事件是否真实失败（失败闭集：client/429/auth/未知都不算站点失败）。

    真源 billing_autopilot._event_outcome；依赖缺失/异常 → False（宁可不升级）。
    """
    try:
        from ..billing_autopilot import _event_outcome
    except Exception:  # noqa: BLE001
        return False
    try:
        return _event_outcome(event) == "fail"
    except Exception:  # noqa: BLE001
        return False


def derive_post_switch(journal_rows: list[dict], events: list[dict], *,
                       fallback: dict | None = None, now: float) -> dict:
    """journal 执行行 + 动作后事件 → {action_id|route_key: {buckets, still_matching}}。

    只看新目标自己在动作之后的真实流量（60min 归桶）；升级判定由 plan_layers/gate 做。
    只认真实执行行，没流量不产桶（绝不凭空升级）；still_matching 只对故障族成立。
    """
    price_hints = _price_reason_hints()
    out: dict = {}
    for row in journal_rows or []:
        if not isinstance(row, dict):
            continue
        l1 = _l1_applied_row(row)
        if not l1 and not _switch_applied_row(row):
            continue
        ts = _num(row.get("ts"))
        if ts is None:
            ts = _parse_iso(row.get("at"))
        if ts is None or float(ts) > float(now):
            continue
        ident = _l1_identity(row, fallback) if l1 else switch_target_identity(row, fallback)
        reason = str(row.get("reason") or "").lower()
        family = "cache" if "cache" in reason else (
            "price" if any(h in reason for h in price_hints) else "failure")
        model = ident["model"]
        idents = ident["stations"] | ident["providers"]
        if model is None or not idents:
            continue  # 身份不全：不产观察桶（宁缺勿猜）
        # L1 没有目的地：键用真执行行的 action_id；缺 id 时退到源路由键（observe_state 的
        # route_key 查找路径），绝不伪造 id。
        key = row.get("action_id")
        key = str(key) if key else (
            route_key_of(row.get("station_id"), row.get("provider_id"), row.get("model"))
            if l1 else None)
        if not key:
            continue
        current = out.get(key)
        if isinstance(current, dict) and float(
                _parse_iso(current.get("applied_at")) or 0.0) >= float(ts):
            continue   # 同键已有更晚的执行：观察窗从**最近一次**动作起算
        buckets: dict[int, dict] = {}
        for event in events or []:
            if not isinstance(event, dict):
                continue
            if event.get("source") == "charge_event":
                continue  # 账单行不是流量视图（滞后且无路由状态）：观察桶只数真实流量
            ev_ts = _parse_iso(event.get("occurred_at"))
            if ev_ts is None or ev_ts <= float(ts) or ev_ts > float(now):
                continue
            if str(event.get("model") or "") != model:
                continue
            if event_station_id(event) not in idents and \
                    event.get("provider_id") not in idents:
                continue
            slot = buckets.setdefault(int(ev_ts // POST_SWITCH_BUCKET_S),
                                      {"events": 0, "failed": 0})
            slot["events"] += 1
            if _failed_event(event):
                slot["failed"] += 1
        if not buckets:
            continue  # 动作后无目标流量：awaiting_evidence（不在本面造桶）
        rows = [{"bucket": str(idx), "events": slot["events"],
                 "still_matching": bool(slot["failed"]) if family == "failure" else False}
                for idx, slot in sorted(buckets.items())]
        out[key] = {
            "buckets": rows,
            "still_matching": all(r["still_matching"] for r in rows),
            "predicate_family": family,
            "applied_at": _iso(float(ts)),
            "events": sum(r["events"] for r in rows),
            # L1 的观察层就是它自己（rebuild_pool）；switch 行按 kind 原样外显
            "level": "rebuild_pool" if l1 else str(row.get("kind") or "") or None,
        }
    return out


OVERLAY_FAILURE_ACTION = "route_overlay_applied"   # 热 overlay 完成结果行（attempt 不算）


def _overlay_source_route(row: dict) -> dict | None:
    """热 overlay journal 行 → **精确**源路由身份；缺任一分量 → None（绝不按 `*` 归并）。"""
    if not isinstance(row, dict):
        return None
    station = row.get("station_id")
    provider = row.get("provider_id")
    model = row.get("model")
    parts = []
    for value in (station, provider, model):
        if not isinstance(value, str) or not value.strip():
            return None
        parts.append(value.strip())
    return {"station_id": parts[0], "provider_id": parts[1], "model": parts[2]}


def _overlay_target_route(row: dict) -> dict | None:
    """热 overlay 完成行的目标身份 `{provider_id, model}`；不完整 → None（不猜）。"""
    target = row.get("target")
    if not isinstance(target, dict):
        return None
    provider = target.get("provider_id") or target.get("provider")
    model = target.get("model")
    if not (isinstance(provider, str) and provider.strip()
            and isinstance(model, str) and model.strip()):
        return None
    return {"provider_id": provider.strip(), "model": model.strip()}


def _overlay_publication_verdict(row: dict) -> str | None:
    """route_overlay_applied 完成行 → "failed" / "resolved" / None（不可证=跳过）。

    只认完成结果真值：resolved = 发布且读回通过，或 no_change；failed = ok=false 或成功
    标记缺失/读回未过；None = ok 非布尔（既不立失败也不清除）。
    """
    ok = row.get("ok")
    if not isinstance(ok, bool):
        return None
    applied = row.get("applied")
    readback = row.get("readback_ok")
    changed = row.get("changed")
    if ok and applied is True and readback is True:
        return "resolved"
    if ok and changed is False and applied is not True:
        return "resolved"
    if not ok:
        return "failed"
    if applied is False or readback is False:
        return "failed"
    return None


def _ordinary_attempt_caps(policy: dict | None) -> tuple[int, int]:
    """当日常规尝试上限 (per_route, global)：与 execute_switches 同一取值口径。

    缺 per_model_per_day/global_per_day 时退回 ordinary_* 再退回默认常量（绝不读成 0）。
    """
    pol = policy if isinstance(policy, dict) else {}
    try:
        from .. import billing_autopilot as autopilot

        per_route_default = int(getattr(autopilot, "BUDGET_PER_MODEL_PER_DAY", 1))
        global_default = int(getattr(autopilot, "BUDGET_GLOBAL_PER_DAY", 3))
    except Exception:  # noqa: BLE001 — 依赖缺失退回计划 §3.4 的常量
        per_route_default, global_default = 1, 3
    per_route = pol.get("per_model_per_day", pol.get("ordinary_per_route_day"))
    global_cap = pol.get("global_per_day", pol.get("ordinary_global_day"))
    try:
        per_route_cap = int(per_route) if per_route is not None else per_route_default
    except (TypeError, ValueError):
        per_route_cap = per_route_default
    try:
        global_cap_value = int(global_cap) if global_cap is not None else global_default
    except (TypeError, ValueError):
        global_cap_value = global_default
    return per_route_cap, global_cap_value


def build_overlay_publish_failures(journal_rows: list[dict], *,
                                   policy: dict | None = None,
                                   now: float) -> dict[str, dict]:
    """已读 journal 行 → {源路由键: 最近一次热 overlay 发布失败}（零 IO）。

    只认 route_overlay_applied 完成行、当前北京日、源/目标身份精确齐全；同一源路由取最近
    一条（后来的成功/no_change 即已解决）。attempt_budget_exhausted 复用 autopilot 的
    计数语义，调用方只认显式 True。条目含 planner 冻结形状 + source/day 审计字段。
    """
    now_ts = float(now)
    day, day_start = beijing_day(now_ts)
    latest: dict[str, dict] = {}
    for row in journal_rows or []:
        if not isinstance(row, dict) or row.get("action") != OVERLAY_FAILURE_ACTION:
            continue
        ts = _num(row.get("ts"))
        if ts is None:
            ts = _parse_iso(row.get("at"))
        if ts is None or ts < day_start or ts > now_ts:
            continue   # 不可定日/上一北京日/未来行：不参与当日发布面
        source = _overlay_source_route(row)
        target = _overlay_target_route(row)
        verdict = _overlay_publication_verdict(row)
        if source is None or target is None or verdict is None:
            continue   # 身份/结论不可证：不立失败，也不清除（坏行不触发保护）
        route_key = route_key_of(source["station_id"], source["provider_id"],
                                 source["model"])
        prev = latest.get(route_key)
        if prev is not None and prev["ts"] > float(ts):
            continue   # 已有更晚的完成结果：最近一次为准
        latest[route_key] = {"ts": float(ts), "verdict": verdict, "row": row,
                             "source": source, "target": target}

    failed = {key: slot for key, slot in latest.items()
              if slot["verdict"] == "failed"}
    if not failed:
        return {}
    per_route_cap, global_cap = _ordinary_attempt_caps(policy)
    try:
        from .. import billing_autopilot as autopilot

        l1_per_model, per_key, _switched, total = autopilot._ordinary_budget_state(
            journal_rows, now_ts)
        switch_key = autopilot._switch_key
        overlay_identities = autopilot._overlay_identities_of
        budget_available = True
    except Exception:  # noqa: BLE001 — 计数不可用：只外显失败，不给「已耗尽」结论
        l1_per_model, per_key, total = {}, {}, 0
        switch_key = overlay_identities = None
        budget_available = False

    out: dict[str, dict] = {}
    for route_key, slot in failed.items():
        row = slot["row"]
        model = slot["source"]["model"]
        budget_key = None
        if budget_available:
            budget_key = switch_key(row.get("kind"), row.get("model"),
                                    row.get("station_id"), row.get("supplier"),
                                    row.get("scope"))
        used = 0
        if budget_key is not None:
            used = int(per_key.get(budget_key, 0)) + (
                1 if model and l1_per_model.get(model) else 0)
        raw_entries = row.get("overlay_entries")
        entries = ([dict(entry) for entry in raw_entries if isinstance(entry, dict)]
                   if isinstance(raw_entries, list) else [])
        identities: list = []
        if overlay_identities is not None:
            try:
                identities = [list(ident) for ident in overlay_identities(entries)]
            except Exception:  # noqa: BLE001 — 审计面缺条目身份不影响失败判定
                identities = []
        out[route_key] = {
            # —— planner 冻结形状（`_overlay_publish_failure` 只读 ts/target/
            #    attempt_budget_exhausted；其余字段供卡片/审计与后续消费者共用一份真源）
            "route_key": route_key,
            "station_id": slot["source"]["station_id"],
            "provider_id": slot["source"]["provider_id"],
            "model": model,
            "kind": row.get("kind"),
            "scope": row.get("scope"),
            "supplier": row.get("supplier"),
            "action_id": row.get("action_id"),
            "ts": slot["ts"],
            "ok": row.get("ok"),
            "readback_ok": row.get("readback_ok"),
            "changed": row.get("changed"),
            "target": dict(slot["target"]),
            "identities": identities,
            "budget_key": budget_key,
            "error": row.get("error"),
            "attempts": used,
            "per_route_cap": per_route_cap,
            "global_attempts": int(total),
            "global_cap": global_cap,
            # 只有当日真实尝试数达 per-route 或全局上限才是 True（调用方只认显式 True）
            "attempt_budget_exhausted": bool(budget_available and
                                             (used >= per_route_cap
                                              or int(total) >= global_cap)),
            # —— 本面附加审计字段（Main 冻结：reason/overlay_entries 原样透传）
            "reason": row.get("reason"),
            "overlay_entries": entries,
            "source": dict(slot["source"]),
            "day": day,
        }
    return out


QUALITY_REEMIT_S = 6 * 3600  # 同一质量 finding 的重发间隔（避免每 tick 刷同一结论）


def quality_alerts(events, *, now: float, state: dict | None = None,
                   reemit_s: float = QUALITY_REEMIT_S):
    """被动质量代理 → P2 告警（finding-only，永不产动作/电路）。

    只消费已发生 route_event；同一身份在 reemit_s 内只报一次。返回 (alerts, 新 state)。
    """
    prev = state if isinstance(state, dict) else {}
    try:
        summary = quality_signals.summarize(events, now=now)
        # 基线来自同窗其他站的 p50（被动证据）；无同模型其他站时按同站历史窗回落。
        findings = quality_signals.quality_findings(
            summary, baseline=summary.get("groups") or [])
    except (TypeError, ValueError):  # 坏事件不应打断主链：质量面只是观察
        return [], dict(prev)
    out: list[dict] = []
    kept: dict = {}
    for f in findings:
        if not isinstance(f, dict):
            continue
        key = "|".join(str(f.get(k) or "") for k in
                       ("station_id", "provider_id", "model", "reason"))
        last = prev.get(key)
        if last is not None and now - float(last) < float(reemit_s):
            kept[key] = last
            continue
        kept[key] = now
        out.append({
            "kind": "alert", "key": "quality_{0}".format(f.get("reason")),
            "severity": "P2", "scope": "quality", "reason": f.get("reason"),
            "model": f.get("model"), "channel": None, "supplier": None,
            "evidence_ref": "quality:{0}/{1}/{2}".format(
                f.get("station_id") or "-", f.get("provider_id") or "-",
                f.get("model") or "-"),
            "requires_human_confirm": False,
            "msg": f.get("note") or "质量代理信号（被动观察，不执行动作）",
        })
    return out, kept


def plan_alerts(plan: dict) -> list[dict]:
    """plan_layers 的 findings → 告警面（只外显，不执行）。

    deferred/proposed/refusals 留在各自字段；缺证据类 findings 用 NON_FINDING_ALERT_KEYS
    降噪（证据不存在 ≠ 站点有问题）。
    """
    out: list[dict] = []
    for item in (plan or {}).get("findings") or []:
        if not isinstance(item, dict):
            continue
        reason = str(item.get("reason") or item.get("kind") or "finding")
        alert = {
            "kind": "alert", "key": reason, "severity": "P2",
            "scope": str(item.get("scope") or item.get("layer") or "plan"),
            "reason": reason, "model": item.get("model"), "channel": None,
            "supplier": None,
            "evidence_ref": item.get("evidence_ref") or f"plan:{item.get('layer') or '?'}",
            "requires_human_confirm": False, "layer": item.get("layer"),
            "note": item.get("note"),
        }
        if item.get("blocked_by"):
            alert["blocked_by"] = item["blocked_by"]
        out.append(alert)
    return out


def plan_summary(plan: dict) -> dict:
    """plan_layers → 完成包的三个摘要面（layers/routes/cache），缺项给空壳不造数。"""
    plan = plan if isinstance(plan, dict) else {}
    layers = plan.get("layers")
    routes = plan.get("routes")
    cache = plan.get("cache")
    return {
        "layers": dict(layers) if isinstance(layers, dict) else {},
        "routes": routes if isinstance(routes, dict) else {},
        "cache": dict(cache) if isinstance(cache, dict) else {},
    }



def event_frame(event: dict) -> int | None:
    """事件帧号（occurred_at // 3600）；缺时间=不可归帧。"""
    ts = _parse_iso((event or {}).get("occurred_at"))
    return None if ts is None else int(ts) // 3600


def new_events(events: list[dict], applied_ids: dict) -> list[dict]:
    """事件去重：按 event_id 排除已应用项，同批重复只留首条。"""
    out: list[dict] = []
    seen: set[str] = set()
    for ev in events or []:
        if not isinstance(ev, dict):
            continue
        eid = ev.get("event_id")
        if not isinstance(eid, str) or not eid:
            continue
        if eid in applied_ids or eid in seen:
            continue
        seen.add(eid)
        out.append(ev)
    return out


def prune_applied(applied: dict, now: float) -> dict:
    """applied_event_ids 只留 APPLIED_ID_RETAIN_S（48h）内。

    48h 覆盖「24h 事件窗 + 一次崩溃重放」，更长只会让 runner-state.json 线性膨胀。
    """
    cutoff = now - APPLIED_ID_RETAIN_S
    out = {}
    for eid, at in (applied or {}).items():
        ts = _parse_iso(at)
        if ts is None or ts >= cutoff:
            out[eid] = at if isinstance(at, str) else _iso(now)
    return out


def _invalid_event_alert(item: dict) -> dict:
    """坏事件 → invalid_event finding（带 file:line/reason，不造空模型条目）。"""
    file = str(item.get("file") or "?")
    line = item.get("line")
    reason = str(item.get("reason") or "invalid_event")
    return {
        "kind": "alert", "key": "invalid_event", "severity": "P2",
        "scope": "events", "reason": "invalid_event",
        "model": None, "channel": None, "supplier": None,
        "evidence_ref": f"{file}:{line}",
        "requires_human_confirm": False,
        "msg": f"事件非法（已跳过，不计请求/实付）：{file}:{line} {reason}",
    }



class CoverageError(RuntimeError):
    """coverage 输入不可读/非法：覆盖不可证 = 部署失败（不得报 healthy）。"""


def env_base(env: str) -> str:
    """三段式 env → base（与 drivers 同口径：work-online-gui → work）。"""
    return str(env or "").split("-")[0].split("[")[0]


def current_env(env: str | None = None, *, env_fn=None) -> tuple[str, str]:
    """(上次 setup 的记录值, base)。记录缺失或返回空值 → RuntimeError（fail-closed，不把 None 转成 'None'）。"""
    if env is not None:
        val = str(env).strip()
        if not val:
            raise RuntimeError("env 参数为空，无法确定投影环境")
        return val, env_base(val)
    fn = env_fn
    if fn is None:
        from .._host_bridge import last_setup_env

        fn = last_setup_env
    raw = fn()
    if raw is None or not str(raw).strip():
        raise RuntimeError("无 setup env 记录（aigateway/dotai setup-env.json 均缺失或无效）")
    name = str(raw).strip()
    return name, env_base(name)


def projection_envs(env_name: str) -> list[str]:
    """生成物候选 env 目录：完整 env 优先，其次 base（三段式 work-online-gui → work）。

    用 base 顶替 live 会把已停用站与另一套投影算成覆盖缺口；都没有 = 覆盖不可证。
    """
    name = str(env_name or "").strip()
    base = env_base(name)
    out: list[str] = []
    if name and name != base:
        out.append(name)
    if base and base not in out:
        out.append(base)
    return out


def resolve_projection(env_name: str, *, generated_dir: Path | None = None
                       ) -> tuple[Path, Path, str]:
    """→ (routes.json, plugins.json, 命中的 env 目录名)；缺生成物=覆盖不可证（CoverageError）。"""
    root = Path(GENERATED_DIR if generated_dir is None else generated_dir)
    candidates = projection_envs(env_name)
    for candidate in candidates:
        routes = root / candidate / "routes.json"
        plugins = root / candidate / "plugins.json"
        if routes.exists() and plugins.exists():
            return routes, plugins, candidate
    raise CoverageError(
        f"generated_projection_missing: {root}/{{{','.join(candidates)}}} "
        f"缺 routes.json 或 plugins.json")


def load_plugins(plugins_path: Path) -> tuple[set[str], dict, set[str]]:
    """plugins.json → (relay guard 承载者 uid, {station_uid: 展示名}, 已停用 uid)。

    guard 证据 = 生成插件目录 index.mjs 是否 import relay-plugin/provider.mjs；off:true 的
    插件单列 disabled（既不算 protected 也不算 total）；非本地路径插件不算覆盖。
    """
    try:
        data = json.loads(Path(plugins_path).read_text(encoding="utf-8"))
    except OSError as exc:
        raise CoverageError(f"plugins_unreadable: {plugins_path}: {exc}") from exc
    except json.JSONDecodeError as exc:
        raise CoverageError(f"plugins_invalid: {plugins_path}: {exc}") from exc
    entries = data.get("plugins") if isinstance(data, dict) else None
    if not isinstance(entries, list):
        raise CoverageError(f"plugins_invalid: {plugins_path} 缺 plugins 数组")
    guarded: set[str] = set()
    disabled: set[str] = set()
    names: dict = {}
    for entry in entries:
        if not isinstance(entry, dict):
            continue
        spec = entry.get("spec")
        if not isinstance(spec, str) or not spec.startswith("/"):
            continue
        plugin_dir = Path(spec)
        if entry.get("off"):
            disabled.add(plugin_dir.name)  # 已停用：请求到不了 relay，不计覆盖分母
            continue
        options = entry.get("options") if isinstance(entry.get("options"), dict) else {}
        station = options.get("station")
        if isinstance(station, str) and station:
            name = options.get("name")
            if isinstance(name, str) and name:
                names[station] = name
        try:
            index_text = (plugin_dir / "index.mjs").read_text(encoding="utf-8")
        except OSError:
            continue
        if _imports_relay_provider(index_text):
            guarded.add(plugin_dir.name)
    return guarded, names, disabled


def guard_coverage(routes_path: Path, plugins_path: Path) -> dict:
    """覆盖明细：{coverage:{protected,total,unguarded,disabled}, stations:{...}, names}。

    订阅/私有按量/off:true 都不计入 total（单列 disabled 供审计）；其余按量路由的 upstream
    必须是 relay 承载者，缺即 unguarded（fail-closed）。
    """
    guarded, names, disabled_carriers = load_plugins(plugins_path)
    try:
        raw = json.loads(Path(routes_path).read_text(encoding="utf-8"))
    except OSError as exc:
        raise CoverageError(f"routes_unreadable: {routes_path}: {exc}") from exc
    except json.JSONDecodeError as exc:
        raise CoverageError(f"routes_invalid: {routes_path}: {exc}") from exc
    if not isinstance(raw, list):
        raise CoverageError(f"routes_invalid: {routes_path} 顶层非数组")
    total = 0
    protected = 0
    stations: dict = {}
    unguarded: list[dict] = []
    disabled: list[dict] = []
    seen_unguarded: set[tuple] = set()
    seen_disabled: set[tuple] = set()
    for route in raw:
        if not isinstance(route, dict):
            continue
        if route.get("subscription") or route.get("private") or route.get("native_provider"):
            continue
        carrier = str(route.get("upstream") or "")
        model = route.get("model")
        if carrier in disabled_carriers:
            key = (carrier, model)
            if key not in seen_disabled:
                seen_disabled.add(key)
                disabled.append({"carrier": carrier, "model": model})
            continue  # 已停用：既不算 protected 也不算 total
        total += 1
        slot = stations.setdefault(carrier, {"protected": 0, "total": 0})
        slot["total"] += 1
        if carrier in guarded:
            protected += 1
            slot["protected"] += 1
            continue
        key = (carrier, model)
        if key in seen_unguarded:
            continue
        seen_unguarded.add(key)
        unguarded.append({"carrier": carrier, "model": model})
    return {
        "coverage": {"protected": protected, "total": total,
                     "unguarded": unguarded, "disabled": disabled},
        "stations": stations,
        "names": names,
        # 已解析的生成物行：价目别名/订阅面判定要用同一份（不二次解析同一文件）
        "routes": [route for route in raw if isinstance(route, dict)],
    }


def relay_coverage_from(coverage_detail: dict | None, fallback: dict | None = None) -> dict:
    """覆盖明细 → {站 uid: {模型: bool}}：relay 是否真的承载这条生成路由。

    只投影生成物里真实存在的按量路由：键 = routes.json 的 upstream + wire 名（模型侧认
    已登记别名）。值 true 仅当该站在岗（protected == total）；unguarded/disabled → false。
    订阅/私有/矛盾/冲突读数一律缺键（unknown），绝不返回「整站可承载」。
    """
    detail = coverage_detail if isinstance(coverage_detail, dict) else {}
    routes = detail.get("routes")
    if not isinstance(routes, list):
        return {}
    summary = detail.get("coverage") if isinstance(detail.get("coverage"), dict) else {}
    stations = detail.get("stations") if isinstance(detail.get("stations"), dict) else {}

    def _pairs(key: str) -> set[tuple[str, str]]:
        pairs: set[tuple[str, str]] = set()
        for item in summary.get(key) or []:
            if not isinstance(item, dict):
                continue
            carrier, model = item.get("carrier"), item.get("model")
            if isinstance(carrier, str) and carrier \
                    and isinstance(model, str) and model:
                pairs.add((carrier, model))
        return pairs

    unguarded = _pairs("unguarded")
    disabled = _pairs("disabled")
    # 站在岗证据（不读插件）：protected == total（>0）⇔ 该站所有按量路由都被 relay 承载。
    guarded_station: dict[str, bool] = {}
    for sid, slot in stations.items():
        if not isinstance(slot, dict):
            continue
        total = _num(slot.get("total"))
        protected = _num(slot.get("protected"))
        guarded_station[str(sid)] = bool(total) and protected == total
    # 站内已注册别名（canonical → [wire...]）；未登记的绝不进索引。
    aliases_by_station: dict[str, dict[str, list[str]]] = {}
    decls = (fallback or {}).get("stations") if isinstance(fallback, dict) else None
    for sid, decl in (decls or {}).items():
        aliases = decl.get("aliases") if isinstance(decl, dict) else None
        if not isinstance(aliases, dict):
            continue
        for canonical, wires in aliases.items():
            if not isinstance(canonical, str) or not canonical:
                continue
            names = [wires] if isinstance(wires, str) else list(wires or [])
            aliases_by_station.setdefault(str(sid), {})[canonical] = [
                str(wire) for wire in names if isinstance(wire, str) and wire.strip()]
    claims: dict[str, dict[str, set]] = {}
    for route in routes:
        if not isinstance(route, dict):
            continue
        # 跳过判据必须与 `guard_coverage` **逐字同源**（truthy，不是 `is True`）：标记为
        # 订阅/私有的路由根本不经 relay 按量面——即便同站插件在岗也不能投影成 true，
        # 否则 `subscription: 1`/`private: "true"` 这类非 bool/宽松标记会被伪造成
        # 「已被 relay 承载」（gate 侧把订阅/私有当可自动目标，绕过隐私/计费约束）。
        if route.get("subscription") or route.get("private"):
            continue
        station, model = route.get("upstream"), route.get("model")
        if not isinstance(station, str) or not station.strip() \
                or not isinstance(model, str) or not model.strip():
            continue
        station, model = str(station), str(model)
        key = (station, model)
        if key in disabled or key in unguarded:
            value: bool | None = False
        elif guarded_station.get(station) is True:
            value = True
        else:
            value = None        # 明细自相矛盾 = 未知（不猜承载/不载）
        if value is None:
            continue
        names = {model}
        for canonical, wires in (aliases_by_station.get(station) or {}).items():
            if model == canonical or model in wires:
                names.add(canonical)
                names.update(wires)
        slot = claims.setdefault(station, {})
        for name in names:
            slot.setdefault(name, set()).add(value)
    out: dict = {}
    for sid, slot in claims.items():
        known = {name: next(iter(values))
                 for name, values in slot.items() if len(values) == 1}
        if known:               # 冲突（既 true 又 false）= 未知 → 缺键
            out[sid] = known
    return out



OVERLAY_FINDINGS_NAME = "overlay-findings.jsonl"
# 只读尾部：relay 逐请求追加，长期运行的文件会很长；冷却只关心「最近还在失败」。
OVERLAY_FINDINGS_TAIL_BYTES = 256 * 1024
OVERLAY_FINDINGS_TAIL_LINES = 400
# relay 写的 finding kind（与 provider.mjs 同名字面量一一对应）。
#   ① `overlay_target_unavailable` = **目标本身不可用**（manifest 缺失/模型不在档/无自带
#      凭据/协议或能力不符/canonical 不符）——这才是「该目标上游不可用」，进冷却。
OVERLAY_TARGET_FINDING_KIND = "overlay_target_unavailable"
#   ② `overlay_guard_blocked` = **本地闸门**（缓存 v5 闩锁 / 慢层电路）拒绝的目标。它不是
#      上游不可用：计划 §4.3 只允许缓存信号进排序，绝不允许它变成目标硬冷却（否则一次闩锁
#      就把多渠道站上的同模型目标永久打出局——正是 2026-11-15 缓存策略要避免的误报形态）。
OVERLAY_GUARD_FINDING_KIND = "overlay_guard_blocked"
#   ③ `overlay_guard_peek_error` = peek（breaker.inspect）自身抛异常：预筛能力失效的诊断
#      证据（必须外显，不许静默退化成「不预筛」），同样不产冷却。
OVERLAY_PEEK_FINDING_KIND = "overlay_guard_peek_error"
# 旧版 relay 把闸门拒绝写成 ① + detail 前缀：升级瞬间的历史行仍必须按闸门拒绝分类，
# 否则跨版本边界上一次缓存闩锁就会被读成「上游不可用」。只做读侧兼容，不新增写入口。
OVERLAY_GUARD_DETAIL_PREFIX = "guard_blocked:"


def overlay_findings_path(state_dir: Path | str) -> Path:
    """relay 写的失败 finding 档（与 hot-route.json 同目录，同一 state-dir 解析）。"""
    return Path(state_dir) / OVERLAY_FINDINGS_NAME


def read_overlay_findings(state_dir: Path | str) -> dict:
    """读 <state>/overlay-findings.jsonl 尾部 → 按 kind 分类的近期 finding。

    只解析尾部（relay 每退源请求追加一行）。缺档 → missing/stale；读不动 → unreadable；
    坏行计数但其余照常解析。records 只收 overlay_target_unavailable（唯一冷却证据）；
    guard_blocked/peek_errors 只作分类审计，绝不进冷却。未知键丢弃。
    """
    path = overlay_findings_path(state_dir)
    out: dict = {"source": "missing", "stale": True, "truncated": False,
                 "bad_lines": 0, "records": [], "guard_blocked": [],
                 "peek_errors": [], "path": str(path)}
    try:
        with path.open("rb") as fh:
            fh.seek(0, os.SEEK_END)
            size = fh.tell()
            back = min(size, OVERLAY_FINDINGS_TAIL_BYTES)
            fh.seek(size - back)
            chunk = fh.read()
    except FileNotFoundError:
        return out
    except OSError:
        out["source"] = "unreadable"
        return out
    out["source"] = "file"
    out["stale"] = False
    out["truncated"] = size > back
    lines = chunk.decode("utf-8", "replace").splitlines()
    if out["truncated"] and lines:
        lines = lines[1:]        # 截断处的半行（可能是任何位置）不解析
    for line in lines[-OVERLAY_FINDINGS_TAIL_LINES:]:
        text = line.strip()
        if not text:
            continue
        try:
            row = json.loads(text)
        except json.JSONDecodeError:
            out["bad_lines"] += 1
            continue
        if not isinstance(row, dict):
            continue
        record = {
            "ts": row.get("ts"),
            "carrier": row.get("carrier"),
            "source_model": row.get("source_model"),
            "target_station": row.get("target_station"),
            "target_provider": row.get("target_provider"),
            "target_model": row.get("target_model"),
            "target_wire": row.get("target_wire"),
            "overlay_revision": row.get("overlay_revision"),
            "overlay_opened_at": row.get("overlay_opened_at"),
            "detail": row.get("detail"),
        }
        kind = row.get("kind")
        if kind == OVERLAY_GUARD_FINDING_KIND or (
                kind == OVERLAY_TARGET_FINDING_KIND
                and str(record.get("detail") or "").startswith(OVERLAY_GUARD_DETAIL_PREFIX)):
            # 本地闸门拒绝（含旧版前缀写法的历史行）：分类归闸门，绝不进冷却。
            out["guard_blocked"].append(record)
            continue
        if kind == OVERLAY_PEEK_FINDING_KIND:
            out["peek_errors"].append(record)
            continue
        if kind != OVERLAY_TARGET_FINDING_KIND:
            continue
        out["records"].append(record)
    return out


OVERLAY_TARGET_FIELDS = ("target_station", "target_provider", "target_model")
OVERLAY_FALLBACK_FIELD = "fallback_targets"


def overlay_entry_targets(entry: dict) -> list[dict]:
    """active overlay 条目 → 该条目承载的全部目标身份（主目标在前 + 冷备目标）。

    relay 的退源 finding 写实际尝试的那个目标，故必须摊平主目标 + 合法备目标（≤1 条）。
    只用三个字符串身份字段（target_wire 不参与）；坏形态只跳过该目标，不猜不编。
    """
    if not isinstance(entry, dict):
        return []
    raw_targets = [entry]
    fallbacks = entry.get(OVERLAY_FALLBACK_FIELD)
    if isinstance(fallbacks, list):
        raw_targets.extend(fallbacks)
    out: list[dict] = []
    for raw in raw_targets:
        if not isinstance(raw, dict):
            continue
        values: dict = {}
        for name in OVERLAY_TARGET_FIELDS:
            value = raw.get(name)
            if not isinstance(value, str) or not value.strip():
                values = {}
                break
            values[name] = value.strip()
        if values:
            out.append(values)
    return out


def _finding_detail_counts(records: list[dict] | None) -> dict:
    """finding 记录 → `{"count", "details": {detail: n}, "last_ts"}`（分类外显，不含身份）。"""
    rows = [r for r in (records or ()) if isinstance(r, dict)]
    details: dict = {}
    for row in rows:
        detail = str(row.get("detail") or "unknown")
        details[detail] = int(details.get(detail) or 0) + 1
    return {"count": len(rows), "details": details,
            "last_ts": rows[-1].get("ts") if rows else None}


def overlay_target_findings(state_dir: Path | str, doc: dict | None,
                            *, now: float) -> dict:
    """失败 finding → context["overlay_findings"]（失效目标的冷却证据）。

    只对当前仍生效的同一条 overlay 条目成立：身份逐字相同 + finding.revision 等于档
    revision + opened_at 等于父条目。冷却键是被尝试的那个目标（主/备各自独立）。
    stale=True = 无可靠证据（按「无冷却」处理）；只有 overlay_target_unavailable 进冷却。
    """
    collected = read_overlay_findings(state_dir)
    revision = doc.get("revision") if isinstance(doc, dict) else None
    entries = []
    try:
        from .. import hot_route
        entries = hot_route.active_entries(doc, now=now)
    except Exception:  # noqa: BLE001 — 坏档/依赖缺失 = 无 active 条目（不产冷却）
        entries = []
    keyed: dict = {}
    for entry in entries:
        carrier, source_model = entry.get("carrier"), entry.get("source_model")
        for target in overlay_entry_targets(entry):
            # 同一目标身份可能同时是 A 条目主目标与 B 条目备目标：全部保留，任一
            # revision/opened_at 对得上就构成冷却证据（不能只认最后一条条目）。
            keyed.setdefault((carrier, source_model, target["target_station"],
                              target["target_provider"], target["target_model"]),
                             []).append((entry, target))
    targets: dict = {}
    for record in collected.get("records") or []:
        key = (record.get("carrier"), record.get("source_model"),
               record.get("target_station"), record.get("target_provider"),
               record.get("target_model"))
        candidates = keyed.get(key)
        if not candidates:
            continue
        revision_ok = [item for item in candidates
                       if record.get("overlay_revision") == revision
                       and record.get("overlay_opened_at") == item[0].get("opened_at")]
        if not revision_ok:
            continue
        target = revision_ok[0][1]
        station = target["target_station"]
        provider = target["target_provider"]
        model = target["target_model"]
        route_key = route_key_of(station, provider, model)
        stamp = _parse_iso(record.get("ts"))
        previous = targets.get(route_key)
        record_ts = stamp if stamp is not None else -1.0
        if previous is not None and previous.get("_ts", -1.0) >= record_ts:
            previous["count"] = int(previous.get("count") or 0) + 1
            continue
        targets[route_key] = {
            "station_id": station, "provider_id": provider, "model": model,
            "carrier": record.get("carrier"), "source_model": record.get("source_model"),
            "overlay_revision": record.get("overlay_revision"),
            "opened_at": record.get("overlay_opened_at"),
            "reason": "overlay_target_unavailable",
            "detail": record.get("detail"),
            "last_ts": record.get("ts"),
            "count": int((previous or {}).get("count") or 0) + 1,
            "_ts": record_ts,
        }
    for value in targets.values():
        value.pop("_ts", None)
    return {
        "source": collected.get("source"),
        "stale": bool(collected.get("stale")),
        "truncated": bool(collected.get("truncated")),
        "bad_lines": int(collected.get("bad_lines") or 0),
        "targets": targets,
        # 非冷却分类（审计/诊断面）：本地闸门拒绝与 peek 异常都在这里计数外显，绝不进
        # `targets`——同一份证据不能既当「上游不可用」又当「本地保护生效」。
        "guard_blocked": _finding_detail_counts(collected.get("guard_blocked")),
        "peek_errors": _finding_detail_counts(collected.get("peek_errors")),
    }



class ImportInvalid(ValueError):
    """快照导入源非法（exit 2 且原快照不变）。"""


# console 站名 ↔ 路由站 id（与 route_catalog.BALANCE_STATION_ALIASES 同一关系）。
BALANCE_STATION_ALIASES = {"chuanapi": "chuanan", "yan+": "yanplus"}
_CONSOLE_TO_ROUTE_ALIASES = {
    console_sid: route_sid
    for route_sid, console_sid in BALANCE_STATION_ALIASES.items()
}


def canonical_station_id(station_id: str | None) -> str | None:
    """将 console 别名站 id（chuanan/yanplus）归一到路由规范站 id（chuanapi/yan+）。"""
    if not isinstance(station_id, str):
        return None
    key = station_id.strip().lower()
    if not key:
        return None
    return _CONSOLE_TO_ROUTE_ALIASES.get(key, key)


def snapshot_stations(path: Path) -> dict:
    """快照 → {station_id: entry}；坏档 → {}（未知≠0，绝不当成余额为零）。

    同一站在两个命名面出现（console vs 路由）：读侧归一，否则资金门看不到读数。
    """
    data = load_json(path, {})
    stations = data.get("stations") if isinstance(data, dict) else None
    if not isinstance(stations, dict):
        return {}
    out = dict(stations)
    for route_sid, console_sid in BALANCE_STATION_ALIASES.items():
        if route_sid not in out and console_sid in out:
            out[route_sid] = out[console_sid]
    return out


def fresh_balance(snapshot: dict, station_id: str, now: float) -> float | None:
    """同站新鲜余额（>BALANCE_TTL_S 陈旧 → None，不拿旧读数当钱）。"""
    entry = (snapshot or {}).get(station_id)
    if not isinstance(entry, dict):
        return None
    balance = _num(entry.get("balance_usd"))
    at = _parse_iso(entry.get("imported_at"))
    if balance is None or at is None:
        return None
    if now - at > BALANCE_TTL_S:
        return None
    return balance


def active_circuits(circuits: dict, *, station_id: str | None = None,
                    now: float | None = None) -> list[dict]:
    """circuits.json → 仍生效的 open 电路（过期即不计；只读，不发布）。"""
    entries = circuits.get("entries") if isinstance(circuits, dict) else None
    out: list[dict] = []
    for entry in entries or []:
        if not isinstance(entry, dict) or entry.get("state") != "open":
            continue
        expires = entry.get("expires_at")
        if isinstance(expires, str):
            ts = _parse_iso(expires)
            if ts is not None and now is not None and ts <= now:
                continue
        if station_id is not None and entry.get("station_id") != station_id:
            continue
        out.append({
            "scope": entry.get("scope"),
            "station_id": entry.get("station_id"),
            "provider_id": entry.get("provider_id"),
            "model": entry.get("model"),
            "reason": entry.get("reason"),
            "evidence_ref": entry.get("evidence_ref"),
        })
    return out



def observations_path_of(circuits_file: Path) -> Path:
    """观察账本与 circuits.json **同目录**（relay 的 stateDir 是两者唯一真源）。"""
    return Path(circuits_file).parent / OBSERVATION_LEDGER_NAME


def observation_epoch_of(value) -> int:
    """观察 epoch 归一（与 relay epochOf 同口径）：只有非负整数有效，其余归 0。"""
    if isinstance(value, bool) or not isinstance(value, int) or value < 0:
        return 0
    return int(value)


def observation_key(record: dict) -> str | None:
    """观察记录消费键 = `(entry_key, observation_epoch, ts)`；缺项/非字符串 → None（不可消费）。"""
    if not isinstance(record, dict):
        return None
    entry_key = record.get("entry_key")
    ts = record.get("ts")
    if not isinstance(entry_key, str) or not entry_key.strip():
        return None
    if not isinstance(ts, str) or not ts.strip():
        return None
    epoch = observation_epoch_of(record.get("observation_epoch"))
    return f"{entry_key.strip()}#epoch:{epoch}#{ts.strip()}"


def load_circuit_observations(path: Path) -> tuple[list[dict], list[dict]]:
    """circuit-observations.jsonl → (phase=seam_observe 记录, 坏行明细)。

    坏行只进明细不作废整份账本；文件不存在 = 空表。OSError 上抛（读不到 ≠ 没观察过）。
    """
    try:
        text = Path(path).read_text(encoding="utf-8", errors="replace")
    except FileNotFoundError:
        return [], []
    records: list[dict] = []
    errors: list[dict] = []
    for lineno, line in enumerate(text.split("\n"), 1):
        stripped = line.strip()
        if not stripped:
            continue
        try:
            record = json.loads(stripped)
        except ValueError:
            errors.append({"line": lineno, "reason": "bad_json"})
            continue
        if not isinstance(record, dict):
            errors.append({"line": lineno, "reason": "not_object"})
            continue
        if record.get("phase") != OBSERVATION_PHASE:
            continue   # 别的 phase 不属于本消费面（不是坏行）
        records.append(record)
    return records, errors


def route_outcome_class(event: dict) -> str:
    """route_event → 恢复口径结论（闭集）。判据单一真源 = billing_autopilot._quality_outcome。"""
    if not isinstance(event, dict):
        return "unknown"
    try:
        from ..billing_autopilot import _quality_outcome

        return str(_quality_outcome(event) or "unknown")
    except Exception:  # noqa: BLE001 — 依赖缺失/坏行：unknown（绝不猜恢复）
        route = event.get("route")
        outcome = route.get("outcome_class") if isinstance(route, dict) else None
        return outcome.strip().lower() if isinstance(outcome, str) and outcome.strip() \
            else "unknown"


def _route_evidence(event: dict) -> str | None:
    """route 事件的稳定证据引用：优先 `route:<event_id>`（与动作/台账同口径）。"""
    eid = (event or {}).get("event_id")
    if isinstance(eid, str) and eid.strip():
        return f"route:{eid.strip()}"
    return _evidence_ref(event)


def _circuit_station_decl(fallback: dict | None, entry: dict) -> dict | None:
    """电路条目自身的站声明（回退表 stations.<sid>）；定位不唯一/没有 → None。

    只按条目身份定位；绝不用事件的站查别名表（跨站别名互借会伪造恢复证明）。
    """
    stations = fallback.get("stations") if isinstance(fallback, dict) else None
    if not isinstance(stations, dict):
        return None
    want_sid = _circuit_token(entry.get("station_id"))
    want_pid = _circuit_token(entry.get("provider_id"))
    hits: list[dict] = []
    for sid, decl in stations.items():
        if not isinstance(decl, dict):
            continue
        keys = {_circuit_token(sid)}
        pids = {_circuit_token(p) for p in (decl.get("provider_ids") or [])}
        pids.discard(None)
        matched = (want_sid is not None and want_sid in keys) \
            or (want_pid is not None and want_pid in (pids | keys))
        if matched:
            hits.append(decl)
    return hits[0] if len(hits) == 1 else None


def observation_model_group(entry: dict, fallback: dict | None = None) -> set[str]:
    """该电路条目可接受的模型身份集合（canonical + 已登记 wire 别名；小写）。

    只取条目自身站的别名表；未登记前缀/日期不剥不猜。空集 = 条目没有模型身份。
    """
    model = _circuit_token(entry.get("model"))
    if model is None:
        return set()
    group = {model}
    decl = _circuit_station_decl(fallback, entry)
    aliases = (decl or {}).get("aliases") if isinstance(decl, dict) else None
    if not isinstance(aliases, dict):
        return group
    for canonical, wires in aliases.items():
        names = {_circuit_token(canonical)}
        for wire in ([wires] if isinstance(wires, str) else list(wires or [])):
            names.add(_circuit_token(wire))
        names.discard(None)
        if model in names:
            group |= names
    return group


# 观察判定排除「保护自拒」行（2026-11-27 实证 a6api/deepseek-v4.1-flash-1017 六轮
# 重武装死锁）：电路到期后 relay 放行一次观察请求的同时，会把其它请求按
# unverified_release/熔断拒成 429——这些 429 是**保护层自己的拒绝**，不是上游真实
# 结果；把它们记成失败证据会让「观察请求成功 → 电路必重开」永远锁死。
_PROTECTION_REJECTION_MARKS = (
    "账单防护熔断",
    "账单防护未验证释放",
    "账单防护状态不可读",
    "缓存命中已结构性坍缩",
)


def _is_protection_rejection(event: dict) -> bool:
    """route 事件是否只是保护层（慢层电路 / v5 缓存闸）的自拒，而非上游真实结果。

    只认错误文本标记（按文本不按状态码，避免把上游真 rate_limit 当自拒洗掉）。
    """
    route = event.get("route")
    if not isinstance(route, dict):
        return False
    texts: list[str] = []
    err = route.get("error")
    if isinstance(err, str) and err:
        texts.append(err)
    for attempt in route.get("attempts") or []:
        if not isinstance(attempt, dict):
            continue
        e = attempt.get("error")
        if isinstance(e, str) and e:
            texts.append(e)
    if not texts:
        return False
    joined = "\n".join(texts)
    return any(mark in joined for mark in _PROTECTION_REJECTION_MARKS)


def observation_result_events(events: list[dict], *, entry: dict, since: float,
                              window_s: float = OBSERVATION_RESULT_WINDOW_S,
                              models: set[str] | None = None) -> list[dict]:
    """观察时刻后 window_s 内、同一 (站, provider, 模型) 的 route_event（按时间升序）。

    身份认 provider 块名或站 uid；模型只认 canonical + 该站已登记 wire 别名（或逐字相等），
    事件侧多认 route.served——必须与 relay 的 seam 同口径。全局条目只按模型匹配。
    """
    wanted = {str(v).strip().lower() for v in
              (entry.get("provider_id"), entry.get("station_id"))
              if isinstance(v, str) and v.strip()}
    allowed = {m for m in (models or set()) if m}
    if not allowed:
        model = _circuit_token(entry.get("model"))
        allowed = {model} if model is not None else set()
    floor = float(since) - OBSERVATION_START_SKEW_S
    opened = _parse_iso(entry.get("opened_at"))
    if opened is not None and opened > floor:
        floor = opened
    rows: list[dict] = []
    for event in events or []:
        if not isinstance(event, dict) or event.get("source") != "route_event":
            continue
        # 保护自拒不算上游结果：观察请求的**真实**结果才有恢复/失败意义
        # （自拒会把成功观察覆盖成失败证据 → 无限重武装，2026-11-27 实证）。
        if _is_protection_rejection(event):
            continue
        ts = _parse_iso(event.get("occurred_at"))
        if ts is None or ts < floor or ts > float(since) + float(window_s):
            continue
        if allowed:
            route = event.get("route")
            served = route.get("served") if isinstance(route, dict) else None
            got = {_circuit_token(event.get("model")), _circuit_token(served)}
            got.discard(None)
            if not (allowed & got):
                continue
        # 显式站矛盾 = 这条事件不属于该电路：`provider_id=a6api, station_id=bytecat`
        # 不能因为 provider 相交就被当成 A6API 的恢复证据（2026-11-21 复核 P1）。
        explicit = event.get("station_id")
        if isinstance(explicit, str) and explicit.strip():
            target_station = str(entry.get("station_id") or "").strip().lower()
            if target_station:
                allowed_stations = {target_station}
                counter = BALANCE_STATION_ALIASES.get(target_station)
                if counter:
                    allowed_stations.add(counter)
                for route_sid, console_sid in BALANCE_STATION_ALIASES.items():
                    if console_sid == target_station:
                        allowed_stations.add(route_sid)
                if explicit.strip().lower() not in allowed_stations:
                    continue
        idents = {str(v).strip().lower() for v in
                  (event.get("provider_id"), event_station_id(event))
                  if isinstance(v, str) and v.strip()}
        if wanted and not (wanted & idents):
            continue
        rows.append({"ts": ts, "event": event, "outcome": route_outcome_class(event)})
    rows.sort(key=lambda row: row["ts"])
    return rows


def observation_verdict(rows: list[dict]) -> dict | None:
    """观察窗内的 route 结果 → release / rearm / inconclusive（None = 还没有任何结果）。

    rows 必须按时间升序。最近可判结论 ok 且其后无失败 → release；有失败证据 → rearm；
    只有 client_cancel/unknown → inconclusive；无结果 → None（awaiting，不消费）。
    """
    if not rows:
        return None
    ok_rows = [row for row in rows if row["outcome"] in OBSERVATION_OK]
    fail_rows = [row for row in rows if row["outcome"] in OBSERVATION_FAILURES]
    last_ok = ok_rows[-1] if ok_rows else None
    last_fail = fail_rows[-1] if fail_rows else None
    if last_ok is not None and (last_fail is None or last_ok["ts"] > last_fail["ts"]):
        return {"action": "release", "outcome": "ok",
                "evidence_ref": _route_evidence(last_ok["event"]),
                "at": _iso(last_ok["ts"])}
    if last_fail is not None:
        return {"action": "rearm", "outcome": last_fail["outcome"],
                "evidence_ref": _route_evidence(last_fail["event"]),
                "at": _iso(last_fail["ts"])}
    last = rows[-1]
    return {"action": "inconclusive", "outcome": last["outcome"],
            "evidence_ref": _route_evidence(last["event"]),
            "at": _iso(last["ts"]), "note": last["outcome"]}


def prune_observation_marks(marks: dict, keep: int = OBSERVATION_KEEP) -> dict:
    """已消费观察标记有界化（保留最近 `keep` 条；状态文件不得随观察次数无界增长）。"""
    if not isinstance(marks, dict) or len(marks) <= int(keep):
        return dict(marks or {})
    ordered = sorted(marks.items(),
                     key=lambda kv: str((kv[1] or {}).get("at") or ""), reverse=True)
    return dict(ordered[:int(keep)])


def _circuit_token(value) -> str | None:
    """身份/理由字段归一（大小写与空白不敏感）；缺失 → None（未知不等于匹配）。"""
    if value is None:
        return None
    text = str(value).strip().lower()
    return text or None


def _block_tokens(entry: dict, blocked_states) -> list[str]:
    """条目上的活跃阻断裁决/价格资金身份理由（去重保序；空 = 不是反向证据）。

    state=="allow" 时 state_reason 是解封原因，绝不是阻断理由；pending.reason 照常检查。
    """
    tokens: list[str] = []
    state = _circuit_token(entry.get("state"))
    if state in blocked_states:
        tokens.append(f"state:{state}")
    pending = entry.get("pending") if isinstance(entry.get("pending"), dict) else {}
    reasons = [pending.get("reason")]
    if state != "allow":
        reasons.insert(0, entry.get("state_reason"))
    for reason in reasons:
        text = _circuit_token(reason)
        if not text or not any(text.startswith(p) for p in CIRCUIT_RELEASE_BLOCK_REASONS):
            continue
        token = f"reason:{text}"
        if token not in tokens:
            tokens.append(token)
    return tokens


def circuit_release_blockers(verdicts: dict | None, entry: dict) -> list[dict]:
    """该电路身份下仍然活跃的价格/资金/身份 finding 或阻断裁决（release 的反向证据门）。

    一次成功不等于可解封：同名目标还有活跃 finding 时解封会立刻再撞同一事故。作用域按
    条目身份收窄（station/provider/model/channel_ids）。verdicts 不可读 → fail-closed
    verdicts_unavailable，绝不放行。
    """
    blocked_states = set(getattr(bg, "BLOCK_STATES", ("blacklist", "quarantine", "hold")))
    entry = entry if isinstance(entry, dict) else {}
    if not isinstance(verdicts, dict):
        return [{"source": "verdicts", "state": None, "channel": None, "model": None,
                 "reasons": ["verdicts_unavailable"]}]
    want_scope = _circuit_token(entry.get("scope"))
    want_station = _circuit_token(entry.get("station_id") or entry.get("supplier_id"))
    want_provider = _circuit_token(entry.get("provider_id"))
    want_model = _circuit_token(entry.get("model"))
    want_channels = {str(c).strip() for c in (entry.get("channel_ids") or [])
                     if str(c).strip()}
    # model 级电路（未指定 channel_ids）只看模型级裁决，不被单个历史/退市渠道的
    # unlisted_no_quote / 单渠道 hold 锁死整条模型电路 7 天（2026-11-27 生产实证：
    # 渠道 6621/7085 离场无报价导致 model 级 cache_collapse 熔断无法解封）。
    containers = ("models",) if (want_scope == "model" and not want_channels) else ("channels", "models")
    out: list[dict] = []
    for container in containers:
        for key, item in (verdicts.get(container) or {}).items():
            if not isinstance(item, dict):
                continue
            got_station = _circuit_token(item.get("station") or item.get("supplier"))
            if want_station and got_station and want_station != got_station:
                continue
            got_provider = _circuit_token(item.get("provider"))
            if want_provider and got_provider and want_provider != got_provider:
                continue
            got_model = _circuit_token(item.get("model"))
            if want_model and got_model and want_model != got_model:
                continue
            channel = item.get("channel")
            if want_channels and channel is not None \
                    and str(channel).strip() not in want_channels:
                continue
            tokens = _block_tokens(item, blocked_states)
            if tokens:
                out.append({"source": f"{container}:{key}", "state": item.get("state"),
                            "channel": channel, "model": item.get("model"),
                            "reasons": tokens})
    sup_id = _circuit_token(entry.get("supplier_id"))
    if sup_id:
        for key, item in (verdicts.get("suppliers") or {}).items():
            if not isinstance(item, dict) or _circuit_token(key) != sup_id:
                continue
            state = _circuit_token(item.get("state"))
            if state in blocked_states or state == "blocked":
                out.append({"source": f"suppliers:{key}", "state": state,
                            "channel": None, "model": None,
                            "reasons": [f"state:{state}"]})
    return out


def release_fund_circuits_on_fresh_balance(circuits_file: Path, balance_snapshot: dict,
                                           *, now: float, local_open: bool,
                                           local_why: str = "") -> dict:
    """资金类永久电路（expires_at=null）的新鲜余额释放闭环。

    expires_at=null 的条目永不过期 → relay 永不观察 → 永无恢复证据。只对 open ∧ 无
    expires_at ∧ 资金类 reason 的条目，用同站新鲜余额 > 0 释放（released_by=fresh_balance）。
    余额缺失/陈旧/为 0 保持原状；写面受 local_executors_gate（未授权只出 preview）。
    """
    from .. import billing_switch as switch_mod

    out: dict = {"released": [], "preview": [], "skipped": [], "findings": [],
                 "changed": False, "revision": None, "gate": local_why or None}
    try:
        doc = switch_mod._load_circuits(Path(circuits_file))
    except switch_mod.SwitchError as exc:
        out["findings"].append({"kind": "alert", "key": "circuits_unreadable_fund_release",
                                "severity": "P1", "scope": "state",
                                "reason": "circuits_unreadable_fund_release",
                                "msg": f"资金电路释放被跳过（circuits 不可读）：{exc}"})
        return out
    if doc is None:
        return out
    targets: list[dict] = []
    for entry in doc.get("entries") or []:
        if not isinstance(entry, dict):
            continue
        if str(entry.get("state") or "").lower() != "open":
            continue
        reason = str(entry.get("reason") or "")
        if not switch_mod._is_fund_reason(reason):
            continue
        # 资金类即使带到期时间也可被「同站新鲜正余额」提前释放：充值成功是比等待
        # F11 观察更强的恢复证据（2026-11-21 复核 P1：此前有到期时间一律跳过，
        # 充值后仍要等 6h）。非资金类有到期时间 ⇒ 交给 F11，不在这里抢。
        station = str(entry.get("station_id") or "")
        balance = fresh_balance(balance_snapshot, station, now)
        if balance is None or balance <= 0:
            out["skipped"].append({"station_id": station, "model": entry.get("model"),
                                   "reason": reason, "balance": balance})
            continue
        targets.append({k: entry.get(k) for k in
                        ("scope", "station_id", "provider_id", "model", "supplier_id",
                         "channel_ids") if entry.get(k) is not None})
    if not targets:
        return out
    plan = switch_mod._plan_circuit_release(Path(circuits_file), targets, now_ts=now)
    for note in plan.get("notes") or []:
        if "无对应" in note:
            out["skipped"].append({"note": note})
    if not plan.get("changed"):
        return out
    out["revision"] = plan["revision"]
    if not local_open:
        out["preview"] = [{"station_id": t.get("station_id"), "model": t.get("model")}
                          for t in targets]
        return out
    for entry in plan.get("entries") or []:
        if isinstance(entry, dict) and str(entry.get("state") or "").lower() == "released" \
                and str(entry.get("released_at") or "") == switch_mod._iso(now):
            entry["released_by"] = "fresh_balance"     # 证据来源可审计
    switch_mod._apply_circuits(plan, now)
    out["changed"] = True
    out["released"] = [{"station_id": e.get("station_id"), "model": e.get("model"),
                        "reason": e.get("reason")} for e in plan.get("released") or []]
    return out


def release_channel_scoped_model_circuits(circuits_file: Path, *, now: float,
                                          local_open: bool,
                                          local_why: str = "") -> dict:
    """存量纠偏：把 A6API 的 model 级渠道证据电路标为 released。

    cache_collapse 是单渠道证据，旧 planner 曾升级成 scope=model 的 429。只迁移存量条目
    （保留 evidence/opened_at，released_by=scope_correction），不动资金/站级/真硬故障。
    """
    from .. import billing_switch as switch_mod

    out: dict = {"released": [], "preview": [], "changed": False,
                 "revision": None, "gate": local_why or None}
    try:
        doc = switch_mod._load_circuits(Path(circuits_file))
    except switch_mod.SwitchError:
        return out
    if doc is None:
        return out
    targets: list[dict] = []
    for entry in doc.get("entries") or []:
        if not isinstance(entry, dict):
            continue
        if str(entry.get("state") or "").lower() != "open":
            continue
        if str(entry.get("scope") or "").lower() != "model":
            continue
        if str(entry.get("station_id") or "").lower() != bg.A6API_STATION:
            continue
        if str(entry.get("reason") or "").strip() not in bg.CHANNEL_EVIDENCE_REASONS:
            continue
        targets.append({k: entry.get(k) for k in
                        ("scope", "station_id", "provider_id", "model", "supplier_id",
                         "channel_ids") if entry.get(k) is not None})
    if not targets:
        return out
    plan = switch_mod._plan_circuit_release(Path(circuits_file), targets, now_ts=now)
    if not plan.get("changed"):
        return out
    out["revision"] = plan["revision"]
    if not local_open:
        out["preview"] = [{"station_id": t.get("station_id"), "model": t.get("model")}
                          for t in targets]
        return out
    for entry in plan.get("entries") or []:
        if isinstance(entry, dict) and str(entry.get("state") or "").lower() == "released" \
                and str(entry.get("released_at") or "") == switch_mod._iso(now):
            entry["released_by"] = "scope_correction"
    switch_mod._apply_circuits(plan, now)
    out["changed"] = True
    out["released"] = [{"station_id": e.get("station_id"), "model": e.get("model"),
                        "reason": e.get("reason")} for e in plan.get("released") or []]
    return out


def consume_circuit_observations(*, circuits_file: Path, observations_file: Path,
                                 events: list[dict], state: dict | None,
                                 now: float, local_open: bool = False,
                                 local_why: str = "",
                                 verdicts: dict | None = None,
                                 fallback: dict | None = None) -> dict:
    """消费 relay 观察账本：release / re-arm / awaiting（全程 fail-soft）。

    只消费 phase=seam_observe；消费键 (entry_key, observation_epoch, ts) 永不重复处理。
    电路身份按 scope/station/provider/model/supplier/channel_ids 匹配；结果取观察后 1h 内
    同身份 route 事件，无结果 → awaiting（不消费）。模型身份只认条目自身站的已登记别名。
    inconclusive 不是终态（窗口关闭后有界重开，避免 unverified_release 死锁）。写面受
    local_executors_gate（未授权只出 preview 且不记消费标记）；release 还要过反向证据门；
    写回原子写 + 读回断言，异常只转 finding。
    """
    from .. import billing_switch as switch_mod

    result: dict = {"path": str(observations_file), "loaded": 0, "bad_lines": 0,
                    "actions": [], "findings": [], "revision": None, "writes": 0,
                    "awaiting": [], "consumed": {}, "document": None,
                    # 写面门外显：committed=真的写过 circuits；preview=被门挡下的待授权动作；
                    # blocked=观察成功但反向证据（价格/资金/身份）仍活跃，拒绝解封
                    "gate": local_why or None, "committed": False,
                    "preview": [], "blocked": []}
    consumed: dict = {}
    raw_marks = (state or {}).get("consumed") if isinstance(state, dict) else None
    if isinstance(raw_marks, dict):
        for key, value in raw_marks.items():
            if isinstance(key, str) and key:
                consumed[key] = dict(value) if isinstance(value, dict) \
                    else {"at": str(value)}
    result["consumed"] = consumed

    def _finding(severity: str, reason: str, msg: str, *, model=None,
                 evidence_ref=None, scope: str = "state") -> dict:
        return {
            "kind": "alert", "key": reason, "severity": severity, "scope": scope,
            "reason": reason, "model": model, "channel": None, "supplier": None,
            "evidence_ref": evidence_ref or f"state:{observations_file}",
            "requires_human_confirm": False, "msg": msg,
        }

    try:
        records, errors = load_circuit_observations(Path(observations_file))
    except OSError as exc:
        result["findings"].append(_finding(
            "P1", "circuit_observations_unreadable",
            "观察账本不可读（本轮不消费任何观察，电路保持原状）："
            f"{type(exc).__name__}: {exc}"))
        return result
    result["loaded"] = len(records)
    result["bad_lines"] = len(errors)
    if errors:
        result["findings"].append(_finding(
            "P1", "circuit_observations_corrupt",
            f"观察账本有 {len(errors)} 行无法解析（该行不消费，其余记录照常判）："
            f"首个 line={errors[0].get('line')} reason={errors[0].get('reason')}"))

    keyed: list[tuple[str, dict]] = []
    unkeyed = 0
    for record in records:
        key = observation_key(record)
        if key is None:
            unkeyed += 1     # 缺 entry_key/ts：无法界定「这一次观察」，不作恢复依据
            continue
        if key in consumed:
            continue
        keyed.append((key, record))
    if unkeyed:
        result["bad_lines"] += unkeyed
        result["findings"].append(_finding(
            "P2", "circuit_observation_unkeyed",
            f"观察账本有 {unkeyed} 条记录缺 entry_key/ts（无法消费，不作恢复依据）"))
    if not keyed:
        return result

    try:
        doc = switch_mod._load_circuits(Path(circuits_file))
    except Exception as exc:  # noqa: BLE001 — SwitchError/OSError：损坏/不可读
        result["findings"].append(_finding(
            "P1", "circuit_observation_blocked",
            "circuits.json 不可读，观察结果本轮不落盘（绝不覆盖已生效电路）："
            f"{type(exc).__name__}: {exc}"))
        return result
    if doc is None:
        # 账本里有观察、但电路档已不存在：证据失去对象，记账消费，不再每轮重读。
        for key, _record in keyed:
            consumed[key] = {"at": _iso(now), "action": "no_circuit_state"}
        return result

    entries = [dict(entry) for entry in (doc.get("entries") or [])]
    by_key: dict = {}
    for index, entry in enumerate(entries):
        by_key.setdefault(switch_mod._circuit_key(entry), []).append(index)

    def _match(record: dict) -> int | None:
        """按身份字段匹配电路条目（同一事故同一 incarnation 才算数）。

        reason 与 `opened_at` 也必须一致（或至少一方缺失）：身份键不含 reason/打开时刻，
        同一目标被**重新**判罚后（新的 opened_at/新 reason）旧观察结果不得拿来解封新电路。
        """
        want_key = switch_mod._circuit_key(record)
        want_reason = switch_mod._nz(record.get("reason"))
        want_opened = _parse_iso(record.get("opened_at"))
        for index in by_key.get(want_key) or []:
            got_reason = switch_mod._nz(entries[index].get("reason"))
            if want_reason is not None and got_reason is not None and want_reason != got_reason:
                continue
            got_opened = _parse_iso(entries[index].get("opened_at"))
            if want_opened is not None and got_opened is not None \
                    and abs(want_opened - got_opened) > 1.0:
                continue   # 重新发布过的条目：这条观察属于上一次事故
            return index
        return None

    staged: list[tuple[str, dict]] = []      # 需要改档的结论（release/rearm）
    immediate: list[tuple[str, dict]] = []   # 不改档的结论（孤儿 / 未定）
    changed = False
    for key, record in keyed:
        index = _match(record)
        if index is None:
            immediate.append((key, {"at": _iso(now), "action": "orphan"}))
            result["findings"].append(_finding(
                "P3", "circuit_observation_orphan",
                f"观察记录找不到对应电路条目（重新发布/已删除，不作恢复依据）：{key}"))
            continue
        entry = entries[index]
        label = switch_mod._circuit_label(entry)
        if str(entry.get("state") or "").lower() != "open":
            immediate.append((key, {"at": _iso(now), "action": "not_open"}))
            continue
        epoch_now = observation_epoch_of(entry.get("observation_epoch"))
        epoch_obs = observation_epoch_of(record.get("observation_epoch"))
        if epoch_now > epoch_obs:
            # 崩溃窗口（写已落盘、标记未落盘）：epoch 已前进，绝不重复 bump
            immediate.append((key, {"at": _iso(now), "action": "already_rearmed"}))
            continue
        since = _parse_iso(record.get("ts"))
        if since is None:
            immediate.append((key, {"at": _iso(now), "action": "invalid_ts"}))
            result["findings"].append(_finding(
                "P2", "circuit_observation_invalid_ts",
                f"观察记录时间不可解析，无法界定结果窗（不作恢复依据）：{key}",
                model=entry.get("model")))
            continue
        models = observation_model_group(entry, fallback)
        # 恢复结果必须认真实派发站：把 relay 决策行并入观察事件（宿主 routing 行缺站，
        # 目标站电路否则永远拿不到证据；2026-11-21 复核 P1）。
        from .. import route_dispatch

        observation_events = list(events or []) + route_dispatch.as_route_events(
            route_dispatch.load_dispatch_rows(now=now))
        rows = observation_result_events(observation_events, entry=entry, since=since,
                                         models=models)
        verdict = observation_verdict(rows)
        if verdict is None:
            if now >= since + OBSERVATION_RESULT_WINDOW_S:
                # 结果窗早已关闭却一条可判事件都没有（日志缺失/身份对不上/行丢失）：
                # 必须消费并重开有界观察，否则 `awaiting` 永久停留 → relay 永远
                # `unverified_release` → 该目标永久 429（2026-11-21 复核 P1）。
                verdict = {"action": "inconclusive", "note": "result_window_elapsed_no_events",
                           "evidence_ref": None}
                result["findings"].append(_finding(
                    "P2", "circuit_observation_window_elapsed",
                    f"{label}：观察窗已过且无任何可判结果——重开有界观察，不静默等待",
                    model=entry.get("model"), scope="circuit"))
            else:
                result["awaiting"].append(key)   # 还没有结果：不消费，下一轮再看
                continue
        if verdict["action"] == "inconclusive" \
                and now < since + OBSERVATION_RESULT_WINDOW_S:
            # 结果窗还开着、当前只有取消/未知：**不消费**——同一观察下一轮可能补上可判
            # 证据（取消后的重试成功、迟到失败行）。提前消费等于把结果窗关死。
            result["awaiting"].append(key)
            continue
        if verdict["action"] == "release":
            blockers = circuit_release_blockers(verdicts, entry)
            if blockers:
                # 观察窗内最近一次请求成功 ≠ 可以解封：该身份仍有活跃的价格/资金/身份
                # finding 或阻断裁决。保留原电路（仍 open/到期=unverified_release），
                # 不消费这条观察——证据清除或新帧到达后下一轮重判。
                blocked_row = {"entry": label, "model": entry.get("model"),
                               "evidence_ref": verdict["evidence_ref"],
                               "blockers": blockers,
                               "reasons": sorted({t for b in blockers
                                                  for t in (b.get("reasons") or [])})}
                result["blocked"].append(blocked_row)
                result["findings"].append(_finding(
                    "P2", "circuit_release_blocked",
                    f"{label}：观察窗内请求成功，但该目标仍有活跃阻断证据"
                    f"（{', '.join(blocked_row['reasons'])}）——不解除电路，"
                    "待证据清除/新帧后重判",
                    model=entry.get("model"), evidence_ref=verdict["evidence_ref"],
                    scope="circuit"))
                continue
            updated = dict(entry)
            updated["state"] = "released"
            updated["released_at"] = switch_mod._iso(now)
            updated["released_by"] = "observation"
            updated["evidence_ref"] = verdict["evidence_ref"]
            entries[index] = updated
            changed = True
            staged.append((key, {"at": _iso(now), "action": "released",
                                 "entry": label, "model": entry.get("model"),
                                 "evidence_ref": verdict["evidence_ref"]}))
        else:
            # 失败证据（rearm）或结果窗关闭后仍只有取消/未知（inconclusive）：都**重新
            # 武装一次有界观察**。inconclusive 若不重开，条目会永远停在 relay 的
            # `unverified_release`（新请求一律 429），成为永久死锁；重开间隔有上限
            # （OBSERVATION_REARM_MAX_S），不会变成探针。
            inconclusive = verdict["action"] == "inconclusive"
            attempts = int(_num(entry.get("observation_attempts")) or 0) + 1
            backoff = min(OBSERVATION_REARM_MAX_S,
                          OBSERVATION_REARM_BASE_S * (2 ** attempts))
            updated = dict(entry)
            updated["observation_attempts"] = attempts
            updated["observation_epoch"] = epoch_now + 1
            updated["rearmed_at"] = switch_mod._iso(now)
            updated["expires_at"] = switch_mod._iso(now + backoff)
            updated["observation_evidence_ref"] = verdict["evidence_ref"]
            if inconclusive:
                updated["observation_rearm_reason"] = "inconclusive"
            entries[index] = updated
            changed = True
            staged.append((key, {"at": _iso(now), "action": "rearmed",
                                 "entry": label, "model": entry.get("model"),
                                 "evidence_ref": verdict["evidence_ref"],
                                 "attempts": attempts,
                                 "expires_at": updated["expires_at"],
                                 "note": verdict.get("note") if inconclusive else None}))

    for key, mark in immediate:
        consumed[key] = mark

    if changed and not local_open:
        # 写面门未开：只出预览，不改档也不消费——观察记录必须留给授权后的同一轮消费
        # （dry-run 提前记「已处理」= 把待授权动作的证据丢了）。
        for key, mark in staged:
            result["preview"].append({
                "action": mark["action"], "entry": mark.get("entry"),
                "model": mark.get("model"), "evidence_ref": mark.get("evidence_ref"),
                "attempts": mark.get("attempts"), "expires_at": mark.get("expires_at"),
                "note": mark.get("note"),
                "committed": False, "gate": local_why or "local gate closed"})
        result["findings"].append(_finding(
            "P3", "circuit_observation_preview",
            f"本地写面闸未开（{local_why or 'local gate closed'}）："
            f"{len(staged)} 条电路观察只出预览，circuits.json 与消费标记都不写"
            "（授权后同一观察继续消费）",
            scope="circuit"))
        return result

    if changed:
        revision = int(doc.get("revision") or 0) + 1
        plan = {"path": Path(circuits_file), "revision": revision, "entries": entries}
        try:
            switch_mod._atomic_write_json(Path(circuits_file), {
                "schema_version": doc.get("schema_version") or 2,
                "revision": revision,
                "written_at": switch_mod._iso(now),
                "entries": entries,
            })
            switch_mod._readback_circuits(plan)
        except Exception as exc:  # noqa: BLE001 — 写/读回失败：不记账，下一轮重试
            result["findings"].append(_finding(
                "P1", "circuit_observation_write_failed",
                "电路恢复写回失败（本轮不记账、电路保持原状，下一轮重试）："
                f"{type(exc).__name__}: {exc}"))
            return result
        result["writes"] = 1
        result["committed"] = True
        result["revision"] = revision
        result["document"] = {"schema_version": doc.get("schema_version") or 2,
                              "revision": revision, "entries": entries}
        for key, mark in staged:
            consumed[key] = mark
            result["actions"].append({
                "action": mark["action"], "entry": mark.get("entry"),
                "model": mark.get("model"), "evidence_ref": mark.get("evidence_ref"),
                "attempts": mark.get("attempts"), "expires_at": mark.get("expires_at"),
                "note": mark.get("note"),
                "revision": revision})
            if mark["action"] == "released":
                result["findings"].append(_finding(
                    "P2", "circuit_released",
                    f"{mark.get('entry')}：观察窗内最近一次真实请求成功 → 解除电路"
                    f"（revision {revision}）",
                    model=mark.get("model"), evidence_ref=mark.get("evidence_ref"),
                    scope="circuit"))
            elif mark.get("note"):
                result["findings"].append(_finding(
                    "P2", "circuit_rearmed_inconclusive",
                    f"{mark.get('entry')}：结果窗关闭后仍只有客户端取消/未知"
                    f"（{mark.get('note')}）→ 重新武装一次有界观察"
                    f"（attempts={mark.get('attempts')}，expires_at={mark.get('expires_at')}，"
                    f"revision {revision}），既不解封也不死锁",
                    model=mark.get("model"), evidence_ref=mark.get("evidence_ref"),
                    scope="circuit"))
            else:
                result["findings"].append(_finding(
                    "P2", "circuit_rearmed",
                    f"{mark.get('entry')}：观察仍是失败证据 → 重新武装一次真实观察"
                    f"（attempts={mark.get('attempts')}，expires_at={mark.get('expires_at')}，"
                    f"revision {revision}）",
                    model=mark.get("model"), evidence_ref=mark.get("evidence_ref"),
                    scope="circuit"))
    return result


def cache_snapshot_from_evidence(evidence: dict, verdicts: dict | None = None) -> dict:
    """v5 断路证据 + 实测命中 → 卡片用 {"stations": {carrier: {state, ratio}}}。

    state：任一 incident → incident；仅 probation → probation；否则 ok。ratio 为 hit_bps
    均值/100（无样本 None）。证据 stale（>24h）→ 不写该 carrier（不冒充 healthy）。
    """
    carriers = (evidence or {}).get("carriers") if isinstance(evidence, dict) else None
    if not isinstance(carriers, dict):
        return {}
    hits: dict[str, list[float]] = {}
    for entry in ((verdicts or {}).get("models") or {}).values():
        if not isinstance(entry, dict):
            continue
        station = entry.get("station")
        hit = _num((entry.get("evidence") or {}).get("hit_bps"))
        if isinstance(station, str) and hit is not None:
            hits.setdefault(station, []).append(hit)
    out: dict[str, dict] = {}
    for carrier, data in carriers.items():
        if not isinstance(data, dict) or data.get("stale"):
            continue
        pairs = data.get("pairs") or {}
        states = [p for p in pairs.values() if isinstance(p, dict)]
        if any(p.get("incident_active") for p in states):
            state = "incident"
        elif any(p.get("probation_active") for p in states):
            state = "probation"
        elif states:
            state = "ok"
        else:
            state = None
        samples = hits.get(str(carrier)) or []
        entry: dict = {}
        if state is not None:
            entry["state"] = state
        if samples:
            entry["ratio"] = round(sum(samples) / len(samples) / 100.0, 2)  # bps → %
        if entry:
            out[str(carrier)] = entry
    return {"stations": out} if out else {}


def cache_state_of(cache_snapshot: dict, station_id: str) -> tuple[str | None, float | None]:
    """缓存快照 → (state, ratio)（未知 → (None, None)，绝不把未知当命中 0）。"""
    stations = cache_snapshot.get("stations") if isinstance(cache_snapshot, dict) else None
    entry = (stations or {}).get(station_id)
    if not isinstance(entry, dict):
        return None, None
    state = entry.get("state", entry.get("cache_state"))
    ratio = _num(entry.get("ratio", entry.get("cache_ratio")))
    return (str(state) if isinstance(state, str) and state else None), ratio


def _default_cache_paths() -> tuple[Path, Path]:
    """缓存证据默认路径（与 cache_hit_rate 同一解析器）；分析器不可导入 → 固定默认。"""
    try:
        from .. import cache_hit_rate as analyzer
        return (Path(analyzer.get_state_path()).parent,
                Path(analyzer.get_summary_path()))
    except Exception:  # noqa: BLE001 — 缺分析器不影响其它检测面
        base = Path.home() / ".cache" / "dotai" / "cache-hit-rate"
        return base, base / "summary-v1.json"


# v5 快照 shadow 观测里的证据字段 → 归一类型（`None` = 该字段不在快照里 = unknown）。
# 只搬**已经写进快照**的读数，绝不补默认值：`run:0`（没形成低命中 run）与「没有这次判定」
# 是两件事，前者照抄 0，后者保持 None。
# 字段集必须与 relay 的 `verdict.evidence`（cache_breaker.mjs `windowEvidence()` +
# `minuteEvidence` + 守卫计数）一一对应：漏一个就等于把该读数从证据面抹掉，
# `warmChains/chains/latestLowChains/coldExcluded/ctxExcluded` 正是解释「窗口里到底
# 有没有暖链 / 多少条链最新仍低 / 冷链排除了多少」的原始读数，缺了它们只能看 lowWin
# 猜构成。字段名保持 camelCase（下游 `_cache_adjusted_hit` 按这些字面键读）。
CACHE_DEGRADATION_FIELDS = (
    ("run", "count"),
    ("lowWin", "count"),
    ("chains", "count"),
    ("latestLowChains", "count"),
    ("warmChains", "count"),
    ("coldExcluded", "count"),
    ("ctxExcluded", "count"),
    ("base", "count"),
    ("baseMissing", "flag"),
    ("depthMin", "count"),
    ("warmCounterparts", "count"),
    ("pairLow", "count"),
    ("pairWarm", "count"),
    ("pairLowShare", "ratio"),
    ("warmSuppressed", "flag"),
    ("pairSuppressed", "flag"),
    ("minuteBuckets", "count"),
    ("minuteGateOk", "flag"),
    ("eligibleLowBuckets", "count"),
    ("lowDurationMs", "ms"),
    ("missingBucket", "count"),
    ("lastClosedBucket", "count"),
    ("cohortMinuteBuckets", "count"),
    ("cohortLowDurationMs", "ms"),
)


def _degradation_value(raw, kind: str):
    """证据字段归一：bool 只认 true/false，数值只认有限数；其余一律 None（unknown）。

    绝不把缺失折成 0/False（否则「没有证据」会冒充「健康读数」）。
    """
    if kind == "flag":
        return raw if isinstance(raw, bool) else None
    number = _num(raw)
    if number is None or number != number or number in (float("inf"), float("-inf")):
        return None
    return int(number) if kind == "count" else float(number)


def _cache_degradation(pair: dict) -> dict:
    """v5 pair 的 shadow 观测 → `cache_degradation`（**只读证据面**，不参与任何判定）。

    为什么单列：`incident_active`/`probation_active` 是**闩锁态**（要不要 429），而
    `shadow.lastEvidence`/`lastTripEvidence` 是**判定证据**（分钟桶构成、低命中 run、
    暖对照与 pair 聚合的否决计数、基线是否 weak）。只有前者进决策，后者用来解释
    「为什么没熔断 / 为什么熔断」以及给慢层排序提供 `lowWin`/`pairLowShare` 的原始读数。
    窗口构成（`chains`/`latestLowChains`/`warmChains`/`coldExcluded`/`ctxExcluded`）
    与 `lowWin` 同源同口径：没有它们无法区分「真的全站低命中」与「窗口里全是冷链/上下文
    边界被排除后的残余」，也就无法解释慢层为何给出 0 命中惩罚。因此这里：
    - 绝不改写 incident/probation/rejected/samples/capable（闩锁与电路判据一个字都不动）；
    - 绝不产出任何 reason/urgent 字符串（不新增触发路径，本字段不参与 gate 判定）；
    - 缺字段保持 None（unknown），显式 0/false 原样保留。
    """
    shadow = pair.get("shadow") if isinstance(pair, dict) else None
    shadow = shadow if isinstance(shadow, dict) else {}

    def _evidence(raw) -> dict | None:
        if not isinstance(raw, dict):
            return None          # 没有这次判定 = unknown，不编造空证据
        return {name: _degradation_value(raw.get(name), kind)
                for name, kind in CACHE_DEGRADATION_FIELDS}

    return {
        "source": "shadow",       # 证据来源（relay 只写 shadow 面，绝不来自看板输入）
        "last_trip": _evidence(shadow.get("lastTripEvidence")),
        "last_evidence": _evidence(shadow.get("lastEvidence")),
    }


def _breaker_pairs(raw: dict, now: float) -> dict:
    """v5 快照 pairs → 契约面 {incident_active,probation_active,rejected,samples,capable}。

    capable/probation_active 用 ms 时间戳对 now 现算（旧档里的 probationUntil 可能已过期，
    不能照抄写入时的瞬时判定）；异常 = incident_active ∨ probation_active。
    `cache_degradation` 是并列的**只读证据面**（shadow.lastTripEvidence/lastEvidence），
    绝不参与上面任何一个布尔量，也不进入 gate/电路判据（见 `_cache_degradation`）。
    """
    pairs: dict = {}
    raw_pairs = raw.get("pairs") if isinstance(raw, dict) else None
    if not isinstance(raw_pairs, dict):
        return pairs
    for name in sorted(raw_pairs):
        pair = raw_pairs.get(name)
        if not isinstance(pair, dict):
            continue
        model = str(name).strip()
        if not model:
            continue
        capable_until = _num(pair.get("capableUntil"))
        probation_until = _num(pair.get("probationUntil"))
        rejected = _num(pair.get("rejected"))
        samples = _num(pair.get("samples"))
        pairs[model] = {
            "incident_active": pair.get("incidentActive") is True,
            "probation_active": bool(probation_until is not None
                                    and probation_until / 1000.0 > now),
            "rejected": int(rejected) if rejected is not None else 0,
            "samples": int(samples) if samples is not None else 0,
            "capable": bool(capable_until is not None and capable_until / 1000.0 > now),
            "cache_degradation": _cache_degradation(pair),
        }
    return pairs


def _breaker_carrier(path: Path, now: float, errors: list) -> dict:
    """单个 carrier 快照 → 契约面；不可读/帧不可解析/龄期 >24h → stale=true。

    陈旧不是监控故障（不 exit 2）：它只把该 carrier 从自动换路面剔除，绝不拿旧读数
    当现况，也绝不因为旧档 incidentActive=false 就声称健康。
    """
    data, status = load_json_status(path)
    written_ms = _num(data.get("writtenAt")) if status == "ok" else None
    written_ts = (written_ms / 1000.0) if written_ms is not None else None
    age = (now - written_ts) if written_ts is not None else None
    if status != "ok":
        errors.append({"source": str(path), "error": status})
    elif written_ts is None:
        errors.append({"source": str(path), "error": "writtenAt_unparsable"})
    stale = (age is None or age > CACHE_EVIDENCE_TTL_S or age < -CACHE_CLOCK_SKEW_S)
    bypass_until = _num(data.get("bypassUntil")) if isinstance(data, dict) else None
    return {
        "written_at": _iso(written_ts) if written_ts is not None else None,
        "stale": bool(stale),
        "disabled": (data.get("disabled") is True) if isinstance(data, dict) else False,
        "bypass_active": bool(bypass_until is not None and bypass_until / 1000.0 > now),
        "pairs": _breaker_pairs(data, now),
    }


CACHE_PYTHON_EVIDENCE_STATES = ("incident", "chronic")


def _cache_python_view(path: Path) -> dict:
    """Python 分析器 summary → {state, window, source, observed_at, incidents}。

    state ∈ ok|incident|chronic|unknown（**读不清/输入过期/无分组 → unknown**：不是 0，
    也不是 healthy）。只有 firing incident / chronic 才是慢层换路的附加证据。

    `incidents` 保留**每组的 provider/model/state + 观测时刻**：双算法分工里 Python 分析
    器管慢性退化，v5 管逐链绝对崩塌；把分组压成单一 state 会让「已 firing 的 chronic/
    incident 但未触发 v5」在慢层完全消失。身份只取 summary 自带字段（不伪造 ID），时间
    取 alert 的 last_seen，缺失则退回 summary 的 generated_at（拿不到就 None）。
    """
    view = {"state": "unknown", "window": None, "source": str(path),
            "observed_at": None, "incidents": []}
    data, status = load_json_status(path)
    if status != "ok":
        return view
    source = data.get("source") if isinstance(data.get("source"), dict) else {}
    if source.get("stale") is True:
        # 分析器自己的输入窗过期：读数不能当现况（§4.6「source 未 stale」）
        return view
    generated_ts = _observed_ts(data.get("generated_at"))
    if generated_ts is not None:
        view["observed_at"] = _iso(generated_ts)
    groups = data.get("groups") if isinstance(data.get("groups"), list) else []
    alerts = data.get("alerts") if isinstance(data.get("alerts"), list) else []
    group_states = {str(g.get("status") or "").strip().lower()
                    for g in groups if isinstance(g, dict)}
    group_states.discard("")
    firing_kinds = {str(a.get("kind") or "").strip().lower()
                    for a in alerts
                    if isinstance(a, dict)
                    and str(a.get("state") or "").strip().lower() == "firing"}

    incidents: dict = {}

    def _add(provider, model, state: str, window, observed_ts) -> None:
        prov = provider.strip() if isinstance(provider, str) else ""
        name = model.strip() if isinstance(model, str) else ""
        if not prov or not name:
            return  # 无身份的分组不得进结构化面（不伪造 ID）
        key = (prov, name, state)
        if key in incidents:
            return
        stamp = observed_ts if observed_ts is not None else generated_ts
        incidents[key] = {
            "provider": prov,
            "model": name,
            "state": state,
            "window": window,
            "observed_at": _iso(stamp) if stamp is not None else None,
            "evidence_ref": f"cache-python:{prov}/{name}:{state}",
        }

    for alert in alerts:
        if not isinstance(alert, dict):
            continue
        if str(alert.get("state") or "").strip().lower() != "firing":
            continue
        kind = str(alert.get("kind") or "").strip().lower()
        if kind not in CACHE_PYTHON_EVIDENCE_STATES:
            continue
        _add(alert.get("provider"), alert.get("model"), kind,
             alert.get("window") if isinstance(alert.get("window"), str) else None,
             _observed_ts(alert.get("last_seen")))
    for group in groups:
        if not isinstance(group, dict):
            continue
        gstate = str(group.get("status") or "").strip().lower()
        if gstate not in CACHE_PYTHON_EVIDENCE_STATES:
            continue
        _add(group.get("provider"), group.get("model"), gstate, None, generated_ts)
    view["incidents"] = [incidents[key] for key in sorted(incidents)]

    if "incident" in group_states or "incident" in firing_kinds:
        view.update({"state": "incident", "window": "2h"})
        return view
    if "chronic" in group_states or "chronic" in firing_kinds:
        view.update({"state": "chronic", "window": "7d"})
        return view
    if group_states and group_states <= {"healthy"}:
        view.update({"state": "ok", "window": None})
        return view
    return view  # 无分组 / 只有 low|unknown|stale：证据不足，不当正常


def read_cache_evidence(breaker_dir: Path | None = None, summary_path: Path | None = None,
                        now: float | None = None) -> dict:
    """本地缓存证据（v5 断路快照 + Python 分析器 summary）→ 统一缓存面（纯本地/零网络）。

    返回 `{generated_at, stale, carriers, python, errors}`：
    - carriers：`{<carrier>: {written_at, stale, disabled, bypass_active, pairs}}`；
      pairs = `{<model>: {incident_active, probation_active, rejected, samples, capable}}`；
      龄期 >24h / 帧不可解析 / JSON 损坏 → 该 carrier `stale=true`（不参与自动换路）。
    - python：`{state: ok|incident|chronic|unknown, window, source}`。
    - 顶层 `stale`：没有任何新鲜 carrier 证据时为 true（缺证据 ≠ 健康）。
    - errors：读不动的源（诊断用；陈旧/缺失不是监控故障，不进 alerts）。
    """
    now_ts = float(now if now is not None else datetime.datetime.now().timestamp())
    default_dir, default_summary = _default_cache_paths()
    bdir = Path(breaker_dir).expanduser() if breaker_dir is not None else default_dir
    spath = Path(summary_path).expanduser() if summary_path is not None else default_summary
    carriers: dict = {}
    errors: list[dict] = []
    try:
        files = sorted(bdir.glob(CACHE_BREAKER_GLOB)) if bdir.is_dir() else []
    except OSError as exc:
        files = []
        errors.append({"source": str(bdir), "error": "{0}: {1}".format(
            type(exc).__name__, exc)})
    prefix, suffix = "cache-breaker-", ".json"
    for path in files:
        carrier = path.name[len(prefix):-len(suffix)].strip()
        if not carrier:
            continue
        carriers[carrier] = _breaker_carrier(path, now_ts, errors)
    python_view = _cache_python_view(spath)
    fresh = [c for c in carriers.values() if not c.get("stale")]
    return {
        "generated_at": _iso(now_ts),
        "stale": not fresh,
        "carriers": carriers,
        "python": python_view,
        "errors": errors,
    }


def cache_evidence_summary(evidence: dict) -> dict:
    """packet.cache_evidence：只出计数与 python 状态（不外泄 carrier/model/channel 明细）。

    `degradation` = 有 shadow 判定证据（lastTripEvidence 或 lastEvidence）的 pair 数：
    它回答「有多少 pair 拿到了可解释的窗口证据」，**不是**熔断/健康结论——`abnormal`
    仍只数 incident/probation（闩锁态），两者口径互不替代。
    """
    carriers = evidence.get("carriers") if isinstance(evidence, dict) else None
    carriers = carriers if isinstance(carriers, dict) else {}
    abnormal = stale = degradation = 0
    for entry in carriers.values():
        if not isinstance(entry, dict):
            continue
        if entry.get("stale"):
            stale += 1
            continue
        pairs = entry.get("pairs") if isinstance(entry.get("pairs"), dict) else {}
        if any(isinstance(p, dict) and (p.get("incident_active") or p.get("probation_active"))
               for p in pairs.values()):
            abnormal += 1
        for pair in pairs.values():
            evidence_face = (pair.get("cache_degradation")
                             if isinstance(pair, dict) else None)
            if not isinstance(evidence_face, dict):
                continue
            if evidence_face.get("last_trip") is not None \
                    or evidence_face.get("last_evidence") is not None:
                degradation += 1
    python_view = evidence.get("python") if isinstance(evidence, dict) else None
    state = (python_view or {}).get("state") if isinstance(python_view, dict) else None
    state = state if state in CACHE_PYTHON_STATES else "unknown"
    return {"carriers": len(carriers), "abnormal": abnormal, "stale": stale,
            "degradation": degradation,
            "python": state, "source": "local"}


def estimate_usd(event: dict, station_costs: dict, station_id: str | None) -> float | None:
    """route_event 估算费用（USD）：真实 usage × 该站配置锚价（五分区全算）。

    计算走**共享分区实现** `billing_adapter.partition_cost_usd`（与账单/可比性同一套）：
    uncached/read/write5m/write1h/output 五个分区各自计价，
    C = Σ tokens × micros / 1e12。硬约束（缺证据不猜）：
    · 分区语义取 `evidence_ref.usage_protocol`（routing 行恒 anthropic：`in` 不含 cache，
      所以不再二次减 cache 分区；缺协议按 openai 解释，与 adapter 默认一致）；
    · **零量分区不需要价**：usage 里没有 cache_write_1h 时，价目缺该档不算 unknown
      （旧实现要求四档全有，把全体只读请求都判成缺价 → 站级 estimated 恒 null）；
    · 被使用分区缺价 / token 非法（负数、小数、非数字）/ 计数不守恒 → None（unknown，
      绝不拿 0 冒充，也绝不按输入价代输出价）；
    · 价目按站取（同名模型跨站不混价；站内歧义见 `_station_cost_index`），模型键既认
      canonical 也认回退表登记的 wire 别名；未登记 wire（`zzz/xxx`）保持 unknown。
    全零 usage（真实发生过但没有任何 token）→ 0.0（不是 unknown：那是真的零用量）。
    """
    model = event.get("model")
    table = (station_costs or {}).get(str(station_id)) or {}
    cost = table.get(str(model)) if model is not None else None
    usage = event.get("usage")
    if not isinstance(cost, dict) or not isinstance(usage, dict) or not usage:
        return None
    if all(usage.get(key) is None for key in USAGE_PARTITION_KEYS):
        # 全部 token 分区缺失 = **没有用量证据**（失败/取消行）：unknown，绝不按 0 计。
        # 显式的 0（真实发生过但零 token）不在此列，见下。
        return None
    prices = {
        "input_price_micros": cost.get("input"),
        "output_price_micros": cost.get("output"),
        "cache_read_price_micros": cost.get("cache_read"),
        "cache_write_price_micros": cost.get("cache_write"),
        # models.yml 不登记 1h 缓存写档：只有 usage 真的用到该分区时才算缺价（unknown）
        "cache_write_1h_price_micros": cost.get("cache_write_1h"),
    }
    protocol = usage_protocol_of(event)
    try:
        if protocol is None:
            return billing_adapter.partition_cost_usd(usage, prices)
        return billing_adapter.partition_cost_usd(usage, prices, protocol=protocol)
    except ValueError:
        # 未知协议 = 分区语义不可证：不按默认协议猜（那会把分区算反）
        return None


def usage_protocol_of(event: dict) -> str | None:
    """事件分区语义：`evidence_ref.usage_protocol` → 顶层同义键 → None（= adapter 默认）。

    只返回 `billing_adapter.PROTOCOLS` 已知的值；未知/缺失返回 None，由调用方**不传**
    protocol（交给 `partition_cost_usd` 的默认，与 `billing_adapter._protocol_of` 同口径：
    normalizer 写 evidence_ref，旧行可能只有顶层键）。绝不在这里复制一份默认值。
    """
    ref = event.get("evidence_ref") if isinstance(event, dict) else None
    protocol = ref.get("usage_protocol") if isinstance(ref, dict) else None
    if not isinstance(protocol, str) or not protocol.strip():
        protocol = event.get("usage_protocol") if isinstance(event, dict) else None
    text = protocol.strip().lower() if isinstance(protocol, str) else ""
    return text if text in billing_adapter.PROTOCOLS else None


def reserve_route_events(state_dir: Path, events: list[dict], station_costs: dict,
                         *, ledger=None, limit_usd: float | None = None,
                         warn_usd: float | None = None,
                         day: str | None = None,
                         subscription: dict | None = None,
                         free_stations: set | list | tuple | None = None,
                         no_bill_stations: set | list | tuple | None = None) -> dict:
    """route_event 的**有效估算** → 北京日 `route_reservation`（§2.4 真实负载预算门）。

    自动付费上限管的是「真实负载」：只结算 charge_event 时，账单没到之前日内的大量真实
    请求完全不占额度。这里用与卡片估算同口径的价（真实 usage × 该站锚价，`estimate_usd`）
    给每条 route_event 落一笔预留，**一次批处理**（`BudgetLedger.reserve_many`：一次 flock
    + 一次整档 `_load` + 一次写）：

    - 逐条 `reserve()` 每次都整档解析账本（12k 行 ≈ 40ms/条），18k 事件 backlog 会烧十几
      分钟墙钟并拖垮 60s 调度 tick——这正是本函数改成批处理的唯一原因，语义不变。
    - 幂等键 = `request_id`（缺失回退 `event_id`）+ 站 + 模型 + 北京日（record_id 由账本
      派生，批内重复/账本已有都按 duplicate 计数、零追加）。
    - **北京日归属按 `event.occurred_at`**（每条 item 自带 `ts`，账本内部按该时刻归日）：
      00:00 之后才入账的昨晚事件写在昨天，绝不误占今天额度。
    - 缺 usage/缺该站锚价 = unknown：既不估算也**不写 0**，计数进 `unpriced`；金额为 0
      （免费/零 token）不写预留。批处理返回的 `invalid`（金额非法/条目非 dict）单独外显，
      不静默丢。
    - **完整性只由当前北京日的未知付费用量决定**（`day` 给定时）：事件视图是 24h 窗，
      昨天（跨零点后）的未知价事件不该把今天的预算视图标成不完整——那会让价格优化在
      跨日之后仍被永久降级。分桶：
        `unpriced`            当前北京日 + 非订阅/非免费面的未知价（阻塞完整性）
        `unpriced_other_day`  非当前北京日（不阻塞今天）
        `unpriced_subscription` 当前北京日但生成物 routes.json 明确 `subscription: true`
        `unpriced_free`       当前北京日但回退表显式声明 `stations.<sid>.free is True`
      订阅/免费面判定**只认显式声明**（生成物 subscription 位、回退表 free 位），绝不从
      「价目缺失/为 0」反推免费。
    - **不做上限判定**：ingest 记的是已发生的真实负载，超限也如实入账（否则 `total` 卡在
      限额下方、`exhausted` 假阴性）。上限只在选路侧（`reserve_if_affordable`）。
    - 站归属用 `event_station_id`（route 无站字段时回退 provider=carrier uid）。
    返回 `{reserved, existing, unpriced, unpriced_other_day, unpriced_subscription,
    unpriced_free, unkeyed, unpriced_samples, invalid, invalid_samples, error, state}`；
    `state` = 追加后的预算视图（账本注入时钟当天，与 `state()` 同口径，调用方可直接复用，
    省掉一次全量读）。
    """
    ledger = ledger if ledger is not None \
        else billing_budget.BudgetLedger(state_dir=state_dir)
    current_day = str(day) if isinstance(day, str) and day else None
    subs = subscription if isinstance(subscription, dict) else {}
    free = {str(s) for s in (free_stations or ()) if str(s)}
    # 不计入预算的站（用户裁定 2026-11-19：mify/mify-home 不考虑开销）。与 `free` 不同：
    # 这是**显式政策声明**（回退表 `stations.<sid>.no_bill: true`），不是从缺价反推免费。
    # 命中即整条不写预留（历史行保留，只停止新增虚高估算）。
    no_bill = {str(s) for s in (no_bill_stations or ()) if str(s)}
    out: dict = {"reserved": 0, "existing": 0, "unpriced": 0, "unpriced_other_day": 0,
                 "unpriced_subscription": 0, "unpriced_free": 0, "no_bill": 0,
                 "unkeyed": 0, "unpriced_samples": [], "invalid": 0,
                 "request_owned": 0,
                 "invalid_samples": [], "error": None, "state": None}
    items: list[dict] = []
    for event in events or []:
        if not isinstance(event, dict) or event.get("source") != "route_event":
            continue
        station = event_station_id(event)
        provider = event.get("provider_id") or station
        model = event.get("model")
        request_id = event.get("request_id")
        action_id = request_id if isinstance(request_id, str) and request_id.strip() \
            else event.get("event_id")
        ts = _parse_iso(event.get("occurred_at"))
        if (not isinstance(action_id, str) or not action_id.strip() or not station
                or not provider or not model or ts is None):
            # 缺请求身份/时刻 = 无法幂等归日：不记账（外显），绝不让每轮重放涨账
            out["unkeyed"] += 1
            continue
        if str(station) in no_bill or str(provider) in no_bill:
            out["no_bill"] += 1
            continue
        amount = estimate_usd(event, station_costs, station)
        if amount is None:
            event_day = billing_budget.beijing_day(ts)
            if current_day is not None and event_day != current_day:
                out["unpriced_other_day"] += 1
                continue
            if str(model) in (subs.get(str(station)) or set()):
                out["unpriced_subscription"] += 1
                continue
            if str(provider) in free or str(station) in free:
                out["unpriced_free"] += 1
                continue
            out["unpriced"] += 1
            if len(out["unpriced_samples"]) < 5:
                out["unpriced_samples"].append({
                    "event_id": event.get("event_id"), "station_id": station,
                    "model": model})
            continue
        if amount <= 0:
            continue
        items.append({"action_id": action_id.strip(), "station_id": station,
                      "provider_id": provider, "model": model,
                      "estimated_usd": amount, "ts": ts})
    # 已准入流量绝不二次预留（请求 seam 的 `request_reservation` 与慢层 ingest 记同一
    # 笔请求会双计 → 10 USD 闸提前误拒）。去重本体在
    # `billing_autopilot.dedupe_request_reservations`（账本助手 `existing_request_ids`
    # 优先，口径 = **请求身份足迹**：请求预留/取消/事故的 request_uuid 及其结算
    # request_id；**动作预留 action_id 不参与 ingest 预过滤**——普通 action-kind 重放
    # 照旧流进 `reserve_many` 由其 record_id 幂等计 `existing`）。
    if items:
        from ..billing_autopilot import dedupe_request_reservations
        deduped = dedupe_request_reservations(ledger, items)
        out["request_owned"] = int(deduped.get("skipped") or 0)
        items = deduped["items"]
    res = ledger.reserve_many(
        items,
        limit_usd=billing_budget.DEFAULT_LIMIT_USD if limit_usd is None else limit_usd,
        warn_usd=billing_budget.DEFAULT_WARN_USD if warn_usd is None else warn_usd)
    out["reserved"] = int(res.get("appended") or 0)
    out["existing"] = int(res.get("duplicate") or 0)
    out["invalid"] = int(res.get("invalid") or 0)
    out["invalid_samples"] = list(res.get("invalid_items") or [])[:5]
    out["state"] = res.get("state") if isinstance(res.get("state"), dict) else None
    return out


def charge_settlement_identity(event: dict) -> dict:
    """charge_event → 结算身份三件套 `{charge_identity, request_id, identity, source}`。

    折合键必须是「同一笔账单」，不是「同一版金额」：`event_id` = 内容身份 + 金额标签，
    金额被更正就会换 id；拿它当结算身份等于把一次更正算成两笔钱。

    来源优先级（与 `billing_events._charge_identity` 的写者口径同序，不另立形态）：
      ① `charge.identity`（写者派生的内容身份，**不含金额**）——首选，也是预算账本的
         `charge_identity=` 参数（同身份多金额版本取最大值折叠）；
      ② 顶层 `request_id`（站方物理请求 id）：仅在写者没给内容身份时兜底；控制台序号
         形态（`station:charge:<序号>`）不算身份（`billing_budget.ordinal_charge_id`）；
      ③ `event_id` 兜底 → `source="event_id"`，调用方据此把「金额版本化身份」外显，
         绝不静默当成与内容身份等价。
    """
    out = {"charge_identity": None, "request_id": None,
           "identity": None, "source": "missing"}
    if not isinstance(event, dict):
        return out
    charge = event.get("charge") if isinstance(event.get("charge"), dict) else {}
    for holder, key, field in ((charge, "identity", "charge_identity"),
                               (event, "request_id", "request_id")):
        value = holder.get(key)
        if isinstance(value, str) and value.strip():
            out[field] = value.strip()
    if out["charge_identity"] is not None:
        out["identity"], out["source"] = out["charge_identity"], "charge.identity"
    elif out["request_id"] is not None and not billing_budget.ordinal_charge_id(
            out["request_id"]):
        out["identity"], out["source"] = out["request_id"], "request_id"
    else:
        value = event.get("event_id")
        if isinstance(value, str) and value.strip():
            out["identity"], out["source"] = value.strip(), "event_id"
    return out


def settle_charge_events(state_dir: Path, events: list[dict], *,
                         ledger=None) -> dict:
    """charge_event 实付 → 北京日 `route_settlement`（幂等预筛，只对新/改账行写一次）。

    逐条 `settle()` 每次都要整档 `_load()`（12k 行 ≈ 39ms/条 + flock/open）：24h 视图每
    tick 重放会把十几秒墙钟烧在同一条账上。这里先**一次** `records()` 读出已有结算身份，
    只对账本里没有的 `(请求身份, 站, 金额)` 调 `settle()`：

    - **折合身份取内容身份**（`charge_settlement_identity`：`charge.identity` 首选 →
      非序号的顶层 `request_id` → 回退 `event_id`）。`settle()` 同时收到
      `charge_identity=`（账本按它折叠金额版本取最大）与 `request_id=`；带金额标签的
      `event_id` 兜底时计入 `amount_versioned`，让「同一笔账因金额更正被落成两条」外显。
    - **预筛键 = (折合身份, 站, 金额)**，与账本 `_stable_settlement_identity` 同口径且
      **不含金额标签/北京日**：`record_id` 的身份是 `(站, 金额, 事件日, 身份)`，同一笔
      账单换个写入日重放仍落在同一条记录上。预筛若按写入日/账行 `day` 分桶，一条日归属
      曾经写错的旧行会让预筛不命中 → `settle` 再按正确事件日追加一条，同一笔账在两个
      北京日各算一次。去掉 day 只是收紧预筛，最终去重仍是 `settle`。
    - **日归属只认 `event.occurred_at`**：显式 `occurred_at=` 传给 `settle`（事件自身的
      时刻决定 day/ts），账本时钟只作兼容兜底；迟到的昨日账单仍记昨日，缺时刻 → `unkeyed`
      不落账（无法定日就无法幂等归日），非法时刻由 `settle` 抛 ValueError → 本轮停止。
    - **写面用注入的那个账本**：预筛与写入必须是同一份账本（root/lock 都一致），否则
      按 `state_dir` 另建一个实例会把记录写进另一本账（预筛永远不命中 = 每 tick 重写）。
    返回 `{settled, existing, unkeyed, amount_versioned, error}`；账本读失败照常上抛
    OSError（调用方按预算面故障 P1 处理）。
    """
    ledger = ledger if ledger is not None \
        else billing_budget.BudgetLedger(state_dir=state_dir)
    known: set[tuple[str, str, float]] = set()
    for record in ledger.records():
        if not isinstance(record, dict) \
                or record.get("kind") != billing_budget.KIND_SETTLEMENT:
            continue
        amount = _num(record.get("settled_usd"))
        # 折合身份口径与账本一致（`_stable_settlement_identity`：内容身份 > 预留 > 请求 id，
        # 序号不算身份）——预筛键**不含金额标签**，否则同一笔账的每个金额版本都会重写一遍。
        known.add((str(billing_budget._stable_settlement_identity(record) or ""),
                   str(record.get("station_id")),
                   round(float(amount or 0.0), 6)))
    out: dict = {"settled": 0, "existing": 0, "unkeyed": 0,
                 "amount_versioned": 0, "error": None}
    for event in events or []:
        if not isinstance(event, dict) or event.get("source") != "charge_event":
            continue
        amount = _num(event.get("settled_usd"))
        station = event_station_id(event)
        if amount is None or not station:
            continue          # 失败台账行（无实付）不是零付款，也不是结算
        identity = charge_settlement_identity(event)
        occurred_at = event.get("occurred_at")
        if identity["identity"] is None or _parse_iso(occurred_at) is None:
            out["unkeyed"] += 1
            continue
        key = (identity["identity"], str(station), round(float(amount), 6))
        if key in known:
            out["existing"] += 1
            continue
        try:
            ledger.settle(
                station_id=station, settled_usd=amount,
                charge_identity=identity["charge_identity"],
                # 回退到 event_id 时必须把它当 request_id 传下去：账本靠它幂等
                # （不传 = 每 tick 都按匿名结算追加一行，重放直接双计）。
                request_id=identity["request_id"] if identity["request_id"] is not None
                else (identity["identity"] if identity["source"] == "event_id" else None),
                occurred_at=occurred_at)
        except Exception as exc:  # noqa: BLE001 — 账本写失败=预算面故障，本轮停止
            out["error"] = f"{type(exc).__name__}: {exc}"
            break
        known.add(key)
        out["settled"] += 1
        if identity["source"] == "event_id":
            out["amount_versioned"] += 1
    return out


def finalize_route_budget(state: dict | None, *, reservations: dict | None = None,
                          settlements: dict | None = None,
                          ledger_path: Path | None = None) -> dict:
    """`BudgetLedger` 视图 → 完成包/决策面消费的**唯一**形态（§1.4/§2.4 诚实性收口）。

    账本视图只回答「这个北京日的已知花费是多少」；本函数补上「这份总额有多可信」，并把
    结论折成决策面可执行的键（`incomplete` / `estimated_complete`）：

    - 缺证据：有真实请求**估不出来**（`unpriced`/`unkeyed`/`invalid` 预留、
      `unkeyed` 结算）、账本有坏行、账本**写面**失败（本轮账单/预留没落账）、或旧账里有
      **无法证明身份**的结算行（`reconciliation.estimated_complete=False`：控制台序号
      账单 id 既不能去重也不能证明归属）→ 总额只是**下界**。
    - 决策面据 `estimated_complete=false` 把价格优化降为提案；执行层
      `reserve_if_affordable` 另有同口径硬拒（`ledger_incomplete` /
      `settlement_unresolved`）。两处结论必须一致，否则「决策放行 → 执行拒绝」每轮白产
      一个动作，而账本看起来还很健康。
    - `error` 原样外显（绝不吞成健康读数）；`route_budget_unpriced`(P3 缺证据) 只外显，
      写面失败/身份不可证 = 自动付费被拒的真实原因，必须进告警面（P1）并标 degraded。
    - `ledger_path` 仅用于 `evidence_ref`（不读盘不写盘）。

    返回 `{view, alerts, degraded, incomplete}`：`view` 是放进 context/packet 的 dict，
    `alerts` 是完整告警对象（调用方只 extend），`degraded` 表示「监控面有故障」。
    """
    view = dict(state) if isinstance(state, dict) else {
        "source": "missing", "total_usd": None, "warn": False, "exhausted": False}
    resv = reservations if isinstance(reservations, dict) else {}
    settle = settlements if isinstance(settlements, dict) else {}
    view["settled_rows"] = int(settle.get("settled") or 0)
    view["settlements"] = dict(settle)
    # `state` 是同一个预算视图对象本身：放进 view 会自引用（JSON 序列化即 circular）
    # ——对外只保留计数面（reserved/existing/unpriced/unkeyed/invalid/samples/error）。
    view["reservations"] = {key: value for key, value in resv.items() if key != "state"}
    reconciliation = view.get("reconciliation")
    reconciliation = dict(reconciliation) if isinstance(reconciliation, dict) else {}
    view["reconciliation"] = reconciliation
    # 序号账单 id 没有内容身份 = 总额构成不可证明（与账本 `settlement_unresolved` 同源）。
    identities_unproven = reconciliation.get("estimated_complete") is False
    error = resv.get("error") or settle.get("error")
    line_errors = view.get("line_errors")
    line_errors = line_errors if isinstance(line_errors, int) else 0
    lacking = bool(resv.get("unpriced") or resv.get("unkeyed") or resv.get("invalid")
                   or settle.get("unkeyed"))
    incomplete = bool(lacking or line_errors > 0 or error or identities_unproven)
    view["incomplete"] = incomplete
    view["estimated_complete"] = not incomplete
    if error:
        view["error"] = str(error)
    ref = f"state:{ledger_path}" if ledger_path is not None else "state:route_budget"
    alerts: list[dict] = []
    if lacking:
        # 缺证据不造假数：为无法估价的真实请求单独外显（不阻塞保护逻辑，也不改 status）
        alerts.append({
            "kind": "alert", "key": "route_budget_unpriced", "severity": "P3",
            "scope": "budget", "reason": "route_budget_unpriced", "model": None,
            "channel": None, "supplier": None, "evidence_ref": ref,
            "requires_human_confirm": False,
            "msg": (f"北京日预算有 {resv.get('unpriced', 0)} 条真实请求缺 usage/"
                    f"锚价、{resv.get('unkeyed', 0)} 条预留缺请求身份/时刻、"
                    f"{resv.get('invalid', 0)} 条预留金额非法、"
                    f"{settle.get('unkeyed', 0)} 条账单缺请求身份/时刻："
                    "这些请求不按 0 计（预算视图 incomplete）。"
                    f"另有 {resv.get('unpriced_other_day', 0)} 条非当前北京日、"
                    f"{resv.get('unpriced_subscription', 0)} 条订阅面、"
                    f"{resv.get('unpriced_free', 0)} 条免费面的未知价请求"
                    "（不阻塞今日完整性）"),
        })
    if line_errors > 0:
        # 坏行 = 总额只是下界（与预算 owner 的 `ledger_incomplete` 同语义）：监控故障，
        # 绝不静默当成「完整读数」——那会把 10 USD 硬上限算小、把下界当余额。
        alerts.append({
            "kind": "alert", "key": "route_budget_incomplete", "severity": "P1",
            "scope": "budget", "reason": "route_budget_incomplete", "model": None,
            "channel": None, "supplier": None, "evidence_ref": ref,
            "requires_human_confirm": False,
            "msg": (f"北京日路由预算账本有 {line_errors} 行无法解析：总额只是下界"
                    "（价格优化只提案；修复/轮转账本后自动恢复）"),
        })
    if error:
        # 写面失败：本轮有账单/预留没进账本，`total_usd` 由「完整读数」降级为下界。
        # 静默吞掉会让下一次价格优化按虚低的总额放行（金额面 fail-open）。
        alerts.append({
            "kind": "alert", "key": "route_budget_write_failed", "severity": "P1",
            "scope": "budget", "reason": "route_budget_write_failed", "model": None,
            "channel": None, "supplier": None, "evidence_ref": ref,
            "requires_human_confirm": False,
            "msg": (f"北京日路由预算写面失败（本条之后的事件本轮未入账，总额只是下界）："
                    f"{error}"),
        })
    if identities_unproven:
        # 身份不可证不是坏行，但也绝不是「完整额」：付费预留会被账本以
        # `settlement_unresolved` 拒绝，先把原因摆出来，别让人从拒绝码反推。
        alerts.append({
            "kind": "alert", "key": "route_budget_settlement_unproven", "severity": "P1",
            "scope": "budget", "reason": "route_budget_settlement_unproven", "model": None,
            "channel": None, "supplier": None, "evidence_ref": ref,
            "requires_human_confirm": True,
            "msg": (f"北京日路由预算有 {reconciliation.get('unsafe_identities')} 条账单用"
                    "控制台序号 id（无法证明身份/无法去重）：付费预留会以 "
                    "settlement_unresolved 拒绝，直到离线更正把它们绑到稳定身份"),
        })
    return {"view": view, "alerts": alerts,
            "degraded": bool(error or identities_unproven or line_errors > 0),
            "incomplete": incomplete}


def _evidence_ref(event: dict) -> str | None:
    ref = event.get("evidence_ref")
    if isinstance(ref, dict):
        file = ref.get("file")
        line = ref.get("line")
        if file:
            return f"{file}:{line}" if line is not None else str(file)
        return None
    return ref if isinstance(ref, str) else None


def event_station_id(event: dict) -> str | None:
    """事件站归属：charge 用 station_id；route 无站字段 → provider（=carrier uid）兜底。"""
    if not isinstance(event, dict):
        return None
    sid = event.get("station_id")
    if isinstance(sid, str) and sid:
        return sid
    if event.get("source") == "route_event":
        provider = event.get("provider_id")
        if isinstance(provider, str) and provider:
            return provider
    return None


def dedupe_events(events: list[dict]) -> list[dict]:
    """按 event_id 去重（重复行/重放窗口交集不得在卡片/封顶/画像里双计）。"""
    seen: set[str] = set()
    out: list[dict] = []
    for event in events or []:
        if not isinstance(event, dict):
            continue
        eid = event.get("event_id")
        if isinstance(eid, str) and eid:
            if eid in seen:
                continue
            seen.add(eid)
        out.append(event)
    return out


def station_event_counts(events: list[dict]) -> dict:
    """站级事件计数：{station_id: {route_requests, charge_rows}}（两个视图各计其数，绝不相加）。"""
    out: dict = {}
    for event in events or []:
        if not isinstance(event, dict):
            continue
        source = event.get("source")
        if source not in ("route_event", "charge_event"):
            continue
        sid = event_station_id(event)
        if not sid:
            continue
        row = out.setdefault(sid, {"route_requests": 0, "charge_rows": 0})
        if source == "route_event":
            row["route_requests"] += 1
        else:
            row["charge_rows"] += 1
    return out


BEIJING_UTC_OFFSET_S = 8 * 3600  # 北京时区固定偏移（UTC+8，无夏令时）


def beijing_day(now: float) -> tuple[str, float]:
    """本轮北京日界 → `(日期 "YYYY-MM-DD", 当日 00:00 的 epoch 秒)`。

    日界口径唯一真源是 `cache_hit_rate.beijing_day_start_utc`（与 `provider_status.today_usd`
    / relay usage 同日界）；日期标签由该日界瞬间按同一固定偏移格式化，不另写一套时区推算。
    """
    start = cache_analyzer.beijing_day_start_utc(
        datetime.datetime.fromtimestamp(float(now), datetime.timezone.utc))
    stamp = start.timestamp()
    day = datetime.datetime.fromtimestamp(
        stamp + BEIJING_UTC_OFFSET_S, datetime.timezone.utc).strftime("%Y-%m-%d")
    return day, stamp


def settled_coverage(counts: dict | None) -> float | None:
    """账单覆盖率 = charge 行数 / 路由请求数；无路由请求 → None（未知，不判）。"""
    row = counts or {}
    route = int(row.get("route_requests") or 0)
    charge = int(row.get("charge_rows") or 0)
    if route <= 0:
        return None
    return charge / route


def import_skipped_keys(snapshot: dict) -> list[str]:
    """导入快照里被白名单丢弃的源键（各站并集，供 packet 外显；不是证据面）。"""
    out: set[str] = set()
    stations = (snapshot.get("stations") if isinstance(snapshot, dict) else None) or {}
    if not isinstance(stations, dict):
        return []
    for entry in stations.values():
        if not isinstance(entry, dict):
            continue
        keys = entry.get("import_skipped_keys")
        if isinstance(keys, list):
            out.update(str(k) for k in keys if isinstance(k, str) and k)
    return sorted(out)


def _unguarded_belongs_to_station(item: object, station_ids: set[str]) -> bool:
    """判断一条 coverage.unguarded 项是否归属于指定站集合（缺站前缀的通用项保守归属全站）。"""
    if isinstance(item, dict):
        carrier = str(item.get("carrier") or item.get("station_id") or "").strip().lower()
        if not carrier:
            return True
        canon = (canonical_station_id(carrier) or "").lower()
        return carrier in station_ids or (bool(canon) and canon in station_ids)
    if isinstance(item, str):
        if "/" not in item:
            return True
        prefix = item.split("/", 1)[0].strip().lower()
        canon = (canonical_station_id(prefix) or "").lower()
        return prefix in station_ids or (bool(canon) and canon in station_ids)
    return True


def build_stations(*, events: list[dict], station_costs: dict, balance_snapshot: dict,
                   circuits: dict, cache_snapshot: dict, coverage_detail: dict,
                   coverage: dict, armed: bool, degraded: bool, now: float,
                   generated_at: str, station_providers: dict | None = None,
                   runner_degraded: bool | None = None) -> dict:
    """§6.2 卡片数据源：站级聚合（settled 只来自 charge_event、estimated 只来自路由估算）。

    两个金额口径**永不相加**：无 charge_event 的站 settled_usd=null，绝不用估算顶替实付。
    estimated_usd 只汇总「有真实 usage 且有配置锚价」的事件；无任何可估事件 → null；
    存在无可估事件（无 usage/缺锚价）时 estimated_complete=false 并计数，不谎称完整。
    账单覆盖不足（settled_coverage < SETTLED_COVERAGE_MIN）时该站 runway_h=null：
    用几百行账单推几千小时 runway 是样本放大，卡片应显示「—」并外显覆盖率。

    `provider_ids` 取回退表 `stations[sid].provider_ids`（缺声明=空数组，不猜）：station-hub
    用它把 cache-breaker 快照的 provider（carrier uid）映射到站，缺该字段时非 a6api 站的
    实时缓存态落不出来。
    """
    providers_by_station = station_providers if isinstance(station_providers, dict) else {}
    rows: dict = {}

    def _row(station_id: str) -> dict:
        return rows.setdefault(station_id, {
            "last_event_at": None, "last_event_ts": None, "observed_requests": 0,
            "settled": 0.0, "has_charge": False, "estimated": 0.0,
            "estimated_events": 0, "unknown_cost_events": 0, "evidence_ref": None,
            "charge_rows": 0,
        })

    for event in events or []:
        if not isinstance(event, dict) or event.get("source") == "price_observation":
            continue
        # station 归属：charge 用 station_id；route 无站字段 → provider（=carrier uid）兜底；
        # console 别名站名（yanplus/chuanan）归一到路由规范站 id（yan+/chuanapi），避免拆成双行。
        station_id = canonical_station_id(event_station_id(event))
        if not station_id:
            continue
        row = _row(station_id)
        ts = _parse_iso(event.get("occurred_at"))
        if ts is not None and (row["last_event_ts"] is None or ts > row["last_event_ts"]):
            row["last_event_ts"] = ts
            row["last_event_at"] = event.get("occurred_at")
        if row["evidence_ref"] is None:
            row["evidence_ref"] = _evidence_ref(event)
        if event.get("source") == "route_event":
            row["observed_requests"] += 1
            est = estimate_usd(event, station_costs, station_id)
            if est is None:
                # 无 usage / 缺锚价：不计入估算，但如实计数（估算因此标 partial，不谎称完整）
                row["unknown_cost_events"] += 1
            else:
                row["estimated"] += est
                row["estimated_events"] += 1
        elif event.get("source") == "charge_event":
            usd = _num(event.get("settled_usd"))
            if usd is None:
                continue  # 失败台账行（type 5）本就无实付：不是估算缺失，也不当 0
            row["has_charge"] = True
            row["settled"] += usd
            row["charge_rows"] += 1

    for station_id in (balance_snapshot or {}):
        canon = canonical_station_id(str(station_id))
        if canon:
            _row(canon)
    for station_id in ((coverage_detail or {}).get("stations") or {}):
        canon = canonical_station_id(str(station_id))
        if canon:
            _row(canon)
    for entry in (circuits.get("entries") if isinstance(circuits, dict) else None) or []:
        if isinstance(entry, dict) and isinstance(entry.get("station_id"), str):
            canon = canonical_station_id(entry["station_id"])
            if canon:
                _row(canon)

    names = (coverage_detail or {}).get("names") or {}
    station_cov = (coverage_detail or {}).get("stations") or {}
    out: list[dict] = []
    for station_id in sorted(rows):
        row = rows[station_id]
        console_alias = BALANCE_STATION_ALIASES.get(station_id)
        # 金额保留 9 位（nano-USD）：估算值常在 1e-5 量级，round(…, 6) 会把它抹平。
        # estimated 只汇总可估事件；estimated_complete=False 明确「还有未知成本事件」，
        # 无任何可估事件时给 null（不拿 0 冒充全站费用）。
        settled = round(row["settled"], 9) if row["has_charge"] else None
        estimated = round(row["estimated"], 9) if row["estimated_events"] else None
        balance = fresh_balance(balance_snapshot, station_id, now)
        if balance is None and console_alias:
            balance = fresh_balance(balance_snapshot, console_alias, now)
        coverage_ratio = settled_coverage({
            "route_requests": row["observed_requests"], "charge_rows": row["charge_rows"]})
        runway_h = None
        # 账单覆盖不足 → runway 未知（不拿账单小样本放大成几千小时；卡片显「—」）
        if (balance is not None and settled and settled > 0
                and (coverage_ratio is None or coverage_ratio >= SETTLED_COVERAGE_MIN)):
            runway_h = round(balance / (settled / 24.0), 3)
        cache_state, cache_ratio = cache_state_of(cache_snapshot, station_id)
        if cache_state is None and console_alias:
            cache_state, cache_ratio = cache_state_of(cache_snapshot, console_alias)
        reasons = active_circuits(circuits, station_id=station_id, now=now)
        if console_alias:
            reasons.extend(active_circuits(circuits, station_id=console_alias, now=now))
        if cache_state in CACHE_ALERT_STATES:
            reasons.append({"scope": "station", "station_id": station_id, "provider_id": None,
                            "model": None, "reason": "cache_collapse",
                            "evidence_ref": f"cache:{station_id}"})
        cov = (station_cov.get(station_id)
               or (station_cov.get(console_alias) if console_alias else None)
               or {"protected": 0, "total": 0})
        my_ids = {station_id.lower()} | ({console_alias.lower()} if console_alias else set())
        unguarded_items = coverage.get("unguarded") or []
        station_has_unguarded = any(
            _unguarded_belongs_to_station(u, my_ids) for u in unguarded_items
        )
        global_degraded = (
            bool(runner_degraded)
            if runner_degraded is not None
            else (bool(degraded) and not bool(unguarded_items))
        )
        station_degraded = bool(
            global_degraded
            or station_has_unguarded
            or (int(cov.get("total") or 0) > int(cov.get("protected") or 0))
        )
        raw_providers = (providers_by_station.get(station_id)
                         or (providers_by_station.get(console_alias) if console_alias else None)
                         or [])
        display_name = (names.get(station_id)
                        or (names.get(console_alias) if console_alias else None)
                        or station_id)
        out.append({
            "station_id": station_id,
            "name": display_name,
            "last_event_at": row["last_event_at"],
            "observed_requests": int(row["observed_requests"]),
            "settled_usd": settled,
            "estimated_usd": estimated,
            "estimated_complete": row["unknown_cost_events"] == 0,
            "estimated_unknown_events": int(row["unknown_cost_events"]),
            "balance_usd": balance,
            "runway_h": runway_h,
            "settled_rows": int(row["charge_rows"]),
            "settled_coverage": (round(coverage_ratio, 4)
                                 if coverage_ratio is not None else None),
            "cache_state": cache_state,
            "cache_ratio": cache_ratio,
            "provider_ids": [str(p) for p in raw_providers if isinstance(p, str) and p],
            "active_circuits": reasons,
            "guard_coverage": {"protected": int(cov.get("protected") or 0),
                               "total": int(cov.get("total") or 0)},
            "armed": bool(armed),
            "degraded": station_degraded,
            "evidence_ref": row["evidence_ref"] or f"stations:{station_id}",
            "generated_at": generated_at,
        })
    return {
        "schema_version": 2,
        "generated_at": generated_at,
        "armed": bool(armed),
        "degraded": bool(degraded),
        "guard_coverage": normalize_coverage(coverage),
        "stations": out,
    }



def station_identity(value, *, source: Path) -> str | None:
    """站身份归一：去空白 + 小写（magpie uid 硬约束）；空/非字符串 → None（不猜）。

    非法（带空白字符）→ ImportInvalid：站 id 是机器身份，宁失败不静默改写，
    否则同一站会以 `Jiji ` / `jiji` 两个键分裂，账单与余额/事件永远对不上。
    """
    if value is None:
        return None
    if not isinstance(value, str):
        raise ImportInvalid(f"station_identity_invalid: {source} 站身份须为字符串")
    text = value.strip()
    if not text:
        return None
    if any(ch.isspace() for ch in text):
        raise ImportInvalid(f"station_identity_invalid: {source} 站身份含空白 {value!r}")
    return text.lower()


def _row_station(row: dict, *, source: Path) -> str | None:
    """行内站身份（station_id/station）→ 归一 id；行内多个键不一致 → ImportInvalid。"""
    found = {station_identity(row.get(key), source=source) for key in STATION_ROW_KEYS
             if key in row}
    found.discard(None)
    if len(found) > 1:
        raise ImportInvalid(f"station_identity_conflict: {source} 行内站身份不一致 {sorted(found)}")
    return found.pop() if found else None


def _strip_station_keys(row: dict) -> dict:
    """去掉已消费的站身份键（它是导入分组依据，不是账单字段，也不该计入丢弃键数）。"""
    if not any(key in row for key in STATION_ROW_KEYS):
        return row
    return {k: v for k, v in row.items() if k not in STATION_ROW_KEYS}


def _charge_rows(raw, source: Path, *, station_id: str | None = None) -> dict[str, list[dict]]:
    """导入源 → {station_id: 账单行 list}（list / {"data": [...]} / 已归一快照三种形态）。

    站身份规则（**不默认 a6api**：把别站的实付记到 A6API 会与本站账单条目重复计费）：
    · `{"stations": {sid: {rows: [...]}}}` → 逐站保留原 key（快照形态自带身份）；
    · 裸数组 / `{"data": [...]}` → 需显式 `station_id`（CLI `--import-station`）或
      **行内可验证身份**（每行 station_id/station 一致）；身份不明/冲突 → ImportInvalid。
    裸行既无显式站也无行内站 = 身份不可证，拒绝导入（exit 2，原快照不变）。
    """
    groups: dict[str, list] = {}
    if isinstance(raw, list):
        groups[""] = raw
    elif isinstance(raw, dict):
        if isinstance(raw.get("data"), list):
            groups[""] = raw["data"]
        elif isinstance(raw.get("stations"), dict):
            for key, entry in raw["stations"].items():
                if not isinstance(entry, dict):
                    raise ImportInvalid(
                        f"charge_import_invalid: {source} station {key} 非对象")
                rows = entry.get("rows")
                if rows is None:
                    continue
                if not isinstance(rows, list):
                    raise ImportInvalid(
                        f"charge_import_invalid: {source} station {key} rows 非列表")
                sid = station_identity(key, source=source)
                if sid is None:
                    raise ImportInvalid(
                        f"station_identity_invalid: {source} station 键为空")
                groups.setdefault(sid, []).extend(rows)
    if not groups:
        raise ImportInvalid(
            f"charge_import_invalid: {source} 顶层须为行数组、data 数组或快照 stations")

    explicit = station_identity(station_id, source=source)
    snapshot_sids = {sid for sid in groups if sid}
    if explicit and snapshot_sids and snapshot_sids != {explicit}:
        # 快照自带站身份时再给 --import-station 只能重复声明同一站：不一致就是身份冲突
        raise ImportInvalid(
            f"station_identity_conflict: {source} 快照站 {sorted(snapshot_sids)} "
            f"与 --import-station {explicit} 不一致")
    out: dict[str, list[dict]] = {}
    for sid, rows in groups.items():
        where = f"{source}#{sid}" if sid else f"{source}"
        for idx, row in enumerate(rows, start=1):
            if not isinstance(row, dict):
                raise ImportInvalid(f"charge_import_invalid: {where}:{idx} 非对象行")
            if not any(key in row for key in ("quota", "created_at", "model_name",
                                              "prompt_tokens")):
                raise ImportInvalid(
                    f"charge_import_invalid: {where}:{idx} 缺账单字段"
                    "（quota/created_at/model_name）")
            row_sid = _row_station(row, source=source)
            if sid and row_sid and row_sid != sid:
                raise ImportInvalid(
                    f"station_identity_conflict: {where}:{idx} 行内声明 {row_sid} "
                    f"与所在站 {sid} 不一致")
            if explicit and row_sid and row_sid != explicit:
                raise ImportInvalid(
                    f"station_identity_conflict: {where}:{idx} --import-station {explicit} "
                    f"与行内站身份 {row_sid} 不一致")
            owner = sid or row_sid or explicit
            if owner is None:
                raise ImportInvalid(
                    f"station_identity_unknown: {where}:{idx} 缺站身份"
                    "（快照形态或 --import-station / 行内 station_id）")
            out.setdefault(owner, []).append(_strip_station_keys(row))
    return out


def _whitelist_charge_rows(rows: list[dict], source: Path
                           ) -> tuple[list[dict], list[str], int]:
    """账单行 → 白名单投影（复用 a6api_status._charge_row：非白名单键丢弃并计数）。

    导入源是不可信输入面：行里可能带凭据/原始报文/随意键。投影后只剩账单身份与
    价格元数据（type 缺失的半截行按 a6api_status 契约退化为纯元数据），被丢弃的键名
    逐条计数外显（packet.import_skipped_keys），不静默吞掉。
    """
    from . import a6api_status as status

    clean_rows: list[dict] = []
    skipped: set[str] = set()
    dropped = 0
    for row in rows:
        clean = status._charge_row(row)
        if not clean:
            dropped += 1
            skipped.update(str(k) for k in row if isinstance(k, str) and k)
            continue
        for key in row:
            if isinstance(key, str) and key and key not in clean:
                skipped.add(key)
        clean_rows.append(clean)
    return clean_rows, sorted(skipped), dropped


def _snapshot_target(dest: Path, name: str) -> Path:
    """导入目标校验：文件名必须是契约快照名（写入器按名字合并，绝不另起一份快照）。"""
    dest = Path(dest)
    if dest.name != name:
        raise ImportInvalid(f"snapshot_target_invalid: {dest} 必须命名为 {name}")
    return dest


def _write_snapshot(dest: Path, name: str, stations: dict) -> dict:
    """按站合并写快照（provider_status：validate → snapshots.lock → staged 0600 → replace）。

    绝不用整文件 save_atomic：那会抹掉另一个 CLI/另一站同时写入的读数。返回写后内容。
    """
    from . import provider_status

    doc = {"schema_version": provider_status.SNAPSHOT_SCHEMA_VERSION, "stations": stations}
    dest = _snapshot_target(dest, name)
    try:
        provider_status.write_snapshot_documents({name: doc},
                                                 snapshot_dir_override=dest.parent)
    except provider_status.SnapshotInvalid as exc:
        raise ImportInvalid(f"snapshot_invalid: {dest.name}: {exc}") from exc
    written = load_json(dest, None)
    if not isinstance(written, dict):
        raise ImportInvalid(f"snapshot_unreadable: {dest} 写入后不可读")
    return written


def import_charge(src: Path, dest: Path, *, station_id: str | None = None,
                  now: float | None = None) -> dict:
    """本地账单源 → 白名单校验 → **逐站**合并原子快照（非法 raise ImportInvalid）。

    多站输入一律保留自己的站身份（不再整批写单站）；任一站投影后零有效行 →
    整次导入失败（原子：一个字都不写）。`station_id` 只作用于无身份的行（裸数组）。
    """
    from . import provider_status

    src = Path(src)
    try:
        raw = json.loads(src.read_text(encoding="utf-8"))
    except OSError as exc:
        raise ImportInvalid(f"charge_import_unreadable: {src}: {exc}") from exc
    except json.JSONDecodeError as exc:
        raise ImportInvalid(f"charge_import_invalid: {src}: {exc}") from exc
    grouped = _charge_rows(raw, src, station_id=station_id)
    stations: dict = {}
    for sid, rows in grouped.items():
        clean_rows, skipped, dropped = _whitelist_charge_rows(rows, src)
        if not clean_rows:
            raise ImportInvalid(
                f"charge_import_invalid: {src}#{sid} 白名单投影后无有效账单行（丢弃 {dropped} 行）")
        stations[sid] = {
            "imported_at": _iso(now),
            "source": f"import:{src.name}",
            "balance_usd": None,
            "rows": clean_rows,
            "import_skipped_keys": skipped,
            "import_rows_dropped": dropped,
        }
    return _write_snapshot(dest, provider_status.CHARGE_SNAPSHOT_NAME, stations)


def import_balance(src: Path, dest: Path, *, station_id: str | None = None,
                   now: float | None = None) -> dict:
    """本地余额源 → 校验 → 按站合并原子快照（数字 / {"balance_usd"|"balance"} / 快照形态）。

    标量形态没有站身份，必须显式给 `station_id`（CLI `--import-station`）：默认写 a6api
    会把别站余额记到 A6API（与账单导入同一身份红线，不猜）。
    """
    from . import provider_status

    src = Path(src)
    try:
        raw = json.loads(src.read_text(encoding="utf-8"))
    except OSError as exc:
        raise ImportInvalid(f"balance_import_unreadable: {src}: {exc}") from exc
    except json.JSONDecodeError as exc:
        raise ImportInvalid(f"balance_import_invalid: {src}: {exc}") from exc
    stations: dict = {}
    if isinstance(raw, dict) and isinstance(raw.get("stations"), dict):
        for sid, entry in raw["stations"].items():
            if not isinstance(entry, dict):
                raise ImportInvalid(f"balance_import_invalid: {src} station {sid} 非对象")
            balance = _num(entry.get("balance_usd"))
            if balance is None:
                raise ImportInvalid(f"balance_import_invalid: {src} station {sid} 余额非数值")
            name = station_identity(sid, source=src)
            if name is None:
                raise ImportInvalid(f"station_identity_invalid: {src} station 键为空")
            stations[name] = {
                "imported_at": entry.get("imported_at") or _iso(now),
                "source": entry.get("source") or f"import:{src.name}",
                "balance_usd": balance,
                "rows": [],
            }
    else:
        balance = raw if isinstance(raw, (int, float)) and not isinstance(raw, bool) else None
        if balance is None and isinstance(raw, dict):
            balance = _num(raw.get("balance_usd", raw.get("balance")))
        if balance is None:
            raise ImportInvalid(f"balance_import_invalid: {src} 缺数值余额（balance_usd）")
        name = station_identity(station_id, source=src)
        if name is None:
            raise ImportInvalid(
                f"station_identity_unknown: {src} 标量余额缺站身份（须 --import-station）")
        stations[name] = {
            "imported_at": _iso(now),
            "source": f"import:{src.name}",
            "balance_usd": float(balance),
            "rows": [],
        }
    return _write_snapshot(dest, provider_status.BALANCE_SNAPSHOT_NAME, stations)


def load_replay(path: Path) -> list[dict]:
    """回放文件（JSON 数组或 JSONL 事件包）→ 事件 list；非法 raise ImportInvalid。"""
    src = Path(path)
    try:
        text = src.read_text(encoding="utf-8")
    except OSError as exc:
        raise ImportInvalid(f"replay_unreadable: {src}: {exc}") from exc
    events: list = []
    try:
        parsed = json.loads(text)
    except json.JSONDecodeError:
        parsed = None
    if isinstance(parsed, list):
        events = parsed
    elif isinstance(parsed, dict):
        events = [parsed]
    else:
        for idx, line in enumerate(text.splitlines(), start=1):
            if not line.strip():
                continue
            try:
                events.append(json.loads(line))
            except json.JSONDecodeError as exc:
                raise ImportInvalid(f"replay_invalid: {src}:{idx} {exc}") from exc
    out: list[dict] = []
    for idx, event in enumerate(events, start=1):
        if not isinstance(event, dict):
            raise ImportInvalid(f"replay_invalid: {src}#{idx} 非对象事件")
        if not isinstance(event.get("event_id"), str) or not event["event_id"]:
            raise ImportInvalid(f"replay_invalid: {src}#{idx} 缺 event_id")
        if not isinstance(event.get("source"), str):
            raise ImportInvalid(f"replay_invalid: {src}#{idx} 缺 source")
        out.append(event)
    return out



def _locked_packet(*, now: float, sdir: Path, policy: dict | None, lock_path: Path) -> dict:
    """锁占用出口：不读事件、不写状态、不执行动作（status=busy / exit 0）。

    **并发锁占用不是人工停用**：`disabled` 只留给 kill switch（用户显式暂停）。这里必须
    报 `busy` + `A6API-GUARD-BUSY`，否则「本轮没跑成」会被上游折叠成绿灯（2026-11-18
    用户投诉：巡检自己变成暂停/禁用状态却仍显示正常）。
    """
    detail = f"另一实例持有锁，本轮跳过（未读事件、未写状态、未执行动作）：{lock_path}"
    return packet(
        run_id=uuid.uuid4().hex[:12], started_at=_iso(now), status="busy", alerts=[],
        completeness="skipped", policy_rev=policy_revision(resolve_policy(policy)),
        armed=False, dry_run=True,
        executor_gate=f"gate: runner 锁被占用（{lock_path}，另一进程在跑；本轮跳过）",
        guard_coverage=None, degraded=False, new_events=0, actions=[], reads_view=reads(0),
        note=detail, frame=int(now) // 3600, state_dir=str(sdir),
        error_code="A6API-GUARD-BUSY", detail=detail,
    )


def _error_packet(*, now: float, sdir: Path, policy: dict | None, detail: str) -> dict:
    """启动级故障包（锁/状态目录不可用）：不写任何状态面，status=error → exit 2。"""
    return packet(
        run_id=uuid.uuid4().hex[:12], started_at=_iso(now), status="error", alerts=[],
        completeness="none", policy_rev=policy_revision(resolve_policy(policy)),
        error=str(detail)[:200], armed=False, dry_run=True,
        executor_gate=f"gate: 启动失败（{detail}）", guard_coverage=None, degraded=True,
        new_events=0, actions=[], reads_view=reads(0), frame=int(now) // 3600,
        state_dir=str(sdir),
    )


def run_cycle(*, base: str = DEFAULT_BASE, apply_changes: bool = False,
              enable_executors: bool = False, offline: bool = False,
              state_dir: Path | None = None, routing_dir: Path | None = None,
              kill_switch: Path | None = None, protection_disabled: Path | None = None,
              executors_on: Path | None = None, models_yml: Path | None = None,
              denylist_path: Path | None = None, policy: dict | None = None,
              ledger=None, applier=None, switch_fn=None, credentials_fn=None,
              charge_snapshot: Path | None = None, balance_snapshot: Path | None = None,
              circuits_path: Path | None = None, cache_snapshot: Path | None = None,
              cache_breaker_dir: Path | None = None,
              cache_summary_path: Path | None = None,
              observations_path: Path | None = None,
              routes_path: Path | None = None, plugins_path: Path | None = None,
              quotes_path: Path | None = None, fallback_path: Path | None = None,
              generated_dir: Path | None = None,
              env: str | None = None, env_fn=None, replay: list[dict] | None = None,
              current_pins=None, pins_snapshot=None, now_ts: float | None = None,
              repo_root: Path | None = None) -> dict:
    """单轮入口：先抢 `<state>/runner.lock` 并全程持有，抢不到 = 本轮不做事。

    状态目录解析见 resolve_state_dir（--state-dir > MAGPIE_BILLING_STATE_DIR >
    BILLING_GUARD_STATE_DIR > 默认）；`--replay` 未显式给目录时强制临时目录，绝不写
    生产状态。锁内顺序：消费 → 决策 → 执行 → 提交，多个调度/relay 进程不会并发写同一份
    事件与状态面。
    """
    now = float(now_ts if now_ts is not None else datetime.datetime.now().timestamp())
    try:
        sdir, isolated = resolve_run_state_dir(state_dir, replay)
    except ReplayStateDirError as exc:
        # 启动级拒绝：回放注入不得写生产证据/预算/电路面（不抢锁、不读事件、不写任何档）
        detail = str(exc)
        label = Path(state_dir) if state_dir else STATE_DIR
        return {"killed": False, "error": detail,
                "packet": _error_packet(now=now, sdir=label, policy=policy,
                                        detail=detail)}
    lock_path = sdir / RUNNER_LOCK_NAME
    with contextlib.ExitStack() as stack:
        try:
            owned = stack.enter_context(runner_lock(lock_path))
        except OSError as exc:  # 状态目录不可创建/不可写：启动级故障（exit 2，不写状态面）
            detail = f"runner 锁不可用（{lock_path}）：{type(exc).__name__}: {exc}"
            return {"killed": False, "runner_lock": str(lock_path), "error": detail,
                    "packet": _error_packet(now=now, sdir=sdir, policy=policy, detail=detail)}
        if not owned:
            return {"killed": False, "locked": True, "runner_lock": str(lock_path),
                    "packet": _locked_packet(now=now, sdir=sdir, policy=policy,
                                             lock_path=lock_path)}
        out = _run_cycle(
            base=base, apply_changes=apply_changes, enable_executors=enable_executors,
            offline=offline, state_dir=sdir, routing_dir=routing_dir,
            kill_switch=kill_switch, protection_disabled=protection_disabled,
            executors_on=executors_on, models_yml=models_yml,
            denylist_path=denylist_path, policy=policy, ledger=ledger, applier=applier,
            switch_fn=switch_fn, credentials_fn=credentials_fn,
            charge_snapshot=charge_snapshot, balance_snapshot=balance_snapshot,
            circuits_path=circuits_path, cache_snapshot=cache_snapshot,
            cache_breaker_dir=cache_breaker_dir, cache_summary_path=cache_summary_path,
            observations_path=observations_path,
            routes_path=routes_path, plugins_path=plugins_path, quotes_path=quotes_path,
            fallback_path=fallback_path, generated_dir=generated_dir, env=env,
            env_fn=env_fn, replay=replay, current_pins=current_pins,
            pins_snapshot=pins_snapshot, now_ts=now,
            repo_root=repo_root, isolated=isolated)
    out.setdefault("killed", False)
    out["runner_lock"] = str(lock_path)
    if isolated:
        out["replay_isolated"] = True
        pkt = out["packet"]
        pkt["replay_isolated"] = True
        pkt["state_dir"] = str(sdir)
        note = pkt.get("note")
        pkt["note"] = (f"{note}；" if note else "") + \
            f"replay 隔离：未显式指定状态目录，写入临时目录 {sdir}"
    return out


def _run_cycle(*, base: str = DEFAULT_BASE, apply_changes: bool = False,
               enable_executors: bool = False, offline: bool = False,
               state_dir: Path | None = None, routing_dir: Path | None = None,
               kill_switch: Path | None = None, protection_disabled: Path | None = None,
               executors_on: Path | None = None, models_yml: Path | None = None,
               denylist_path: Path | None = None, policy: dict | None = None,
               ledger=None, applier=None, switch_fn=None, credentials_fn=None,
               charge_snapshot: Path | None = None, balance_snapshot: Path | None = None,
               circuits_path: Path | None = None, cache_snapshot: Path | None = None,
               cache_breaker_dir: Path | None = None,
               cache_summary_path: Path | None = None,
               observations_path: Path | None = None,
               routes_path: Path | None = None, plugins_path: Path | None = None,
               quotes_path: Path | None = None, fallback_path: Path | None = None,
               generated_dir: Path | None = None,
               env: str | None = None, env_fn=None, replay: list[dict] | None = None,
               current_pins=None, pins_snapshot=None, now_ts: float | None = None,
               repo_root: Path | None = None, isolated: bool = False) -> dict:
    """锁内单轮：kill switch → 覆盖 → 事件账本 → plan_layers → 落盘 → 分派执行 → 卡片。

    决策面单一入口 = plan_layers（内部唯一 gate 调用）；执行面只吃 plan["actions"]，
    按 kind 分派给 execute_l1 / execute_switches，proposed/deferred/refusals 只进完成包。
    返回 {"killed": bool, "packet": <完成包>, ...内部事实}：packet 是唯一对外面。
    依赖（ledger/applier/switch_fn/credentials_fn/env_fn/current_pins）都可注入，测试零网络。
    `replay` 给定时完全绕开账本与生产执行器（只走注入依赖），且强制 offline。
    `isolated`（replay 强制临时目录）时不再把该临时目录当状态目录查总开关。
    """
    now = float(now_ts if now_ts is not None else datetime.datetime.now().timestamp())
    now_frame = int(now) // 3600
    started_at = _iso(now)
    run_id = uuid.uuid4().hex[:12]
    root = Path(repo_root) if repo_root is not None else REPO_ROOT
    sdir = Path(state_dir) if state_dir else STATE_DIR
    routing = Path(routing_dir) if routing_dir else ROUTING_DIR
    verdicts_path = sdir / "verdicts.json"
    rstate_path = sdir / "runner-state.json"
    journal = sdir / "actions.jsonl"
    stations_path = sdir / "stations.json"
    circuits_file = Path(circuits_path) if circuits_path else sdir / "circuits.json"
    observations_file = Path(observations_path) if observations_path else \
        observations_path_of(circuits_file)
    charge_snap = Path(charge_snapshot) if charge_snapshot else sdir / "charge_snapshot.json"
    balance_snap = Path(balance_snapshot) if balance_snapshot else sdir / "balance_snapshot.json"
    pol = resolve_policy(policy)
    rev = policy_revision(pol)   # 早期出口（disabled/启动级 error）只声明 guard policy 指纹
    if replay is not None:
        offline = True
    kill_paths = [Path(kill_switch) if kill_switch else KILL_SWITCH_PATH,
                  Path(protection_disabled) if protection_disabled else PROTECTION_DISABLED_PATH]
    if not isolated:
        # relay（circuits.mjs/缓存闸）与 station-hub 读的是 `<state>/billing-protection.disabled`：
        # 只认 ~/.cache 那份会让「卡片显示已旁路、runner 照旧动作」。
        kill_paths.append(sdir / PROTECTION_DISABLED_NAME)
        kill_paths.append(sdir / GUARD_DISABLED_NAME)
    local_reads = 0
    alerts: list[dict] = []
    ctx = {"armed": False, "coverage": normalize_coverage(None), "gate": "gate: 未执行",
           "new_events": 0, "completeness": "full", "degraded": False,
           "projection": None,
           # 预算视图/观察消费摘要：失败轮也必须与成功轮同形（None=该步还没跑到）
           "route_budget": None, "circuit_observations": None,
           # 身份证据充分性（失败轮同样同形：跑到过带真值，未跑＝None）
           "identity_admission": None}

    def _error(detail: str, *, dry_run: bool = True) -> dict:
        """监控故障出口：exit2，保留已积累 alerts/证据，游标不推进（下一轮重读事件）。

        `dry_run` 只描述**当时**的远端执行闸（启动级/前置失败一律 True）；已经执行过动作
        才发现失败时（如执行后台账投影写失败）按真实闸值外显，不谎称零写面。
        """
        st, _ = _read_runner_state(rstate_path, now)  # 损坏时先留档 .corrupt-<ts>
        st.update({"last_error": str(detail)[:200], "last_error_at": _iso(now),
                   "last_error_kind": "monitor", "at": _iso(now)})
        try:
            save_atomic(rstate_path, json.dumps(st, ensure_ascii=False), mode=0o600)
        except OSError:
            pass  # 错误记账自身失败不得掩盖原始故障
        pkt = packet(
            run_id=run_id, started_at=started_at, status="error", alerts=alerts,
            completeness=ctx["completeness"], policy_rev=rev, error=str(detail)[:200],
            frame=now_frame, armed=ctx["armed"], dry_run=dry_run, executor_gate=ctx["gate"],
            guard_coverage=ctx["coverage"], degraded=True, new_events=ctx["new_events"],
            actions=[], reads_view=reads(local_reads), state_dir=str(sdir),
            # 完成包同形：失败轮也必须给出回放摘要（已跑过就带真值，未跑＝空壳）
            identity_replay=dict(ctx.get("identity_replay") or {}),
            identity_admission=dict(ctx.get("identity_admission") or {}),
            # 预算视图/观察消费摘要同样必须可审计（跑到过就带真值，未跑＝None）
            route_budget=ctx.get("route_budget"),
            circuit_observations=ctx.get("circuit_observations"),
        )
        return {"killed": False, "error": str(detail), "packet": pkt,
                "state_path": rstate_path, "verdicts_path": verdicts_path}

    # ---- 分层 policy 合成（单一真源 = 回退表 policy 块）----
    # 预算/新鲜度/TTL/动作身份必须吃**合并**值：未合并的 guard policy 没有
    # ordinary_per_route_day/ordinary_global_day 等键，执行腿会退回模块默认（预算形同虚设，
    # 回退表把普通换路限到 1/日也拦不住）。
    try:
        fallback_doc = load_fallback(fallback_path)
        merged_pol = merged_layer_policy(pol, fallback_doc)
    except (ImportError, ValueError) as exc:
        return _error(f"分层策略非法（回退表 policy 块）: {type(exc).__name__}: {exc}")
    merged_pol["per_model_per_day"] = merged_pol["ordinary_per_route_day"]
    merged_pol["global_per_day"] = merged_pol["ordinary_global_day"]
    rev = policy_revision(merged_pol)   # 此后决策/动作/完成包都用这个合并 revision

    for path in kill_paths:
        if path.exists():
            pkt = packet(
                run_id=run_id, started_at=started_at, status="disabled", alerts=[],
                completeness="skipped", policy_rev=rev, armed=False, dry_run=True,
                executor_gate="gate: kill switch（整器旁路）", guard_coverage=None,
                degraded=False, new_events=0, actions=[], reads_view=reads(0),
                note=f"kill switch 存在：{path}（整器退出 0）", frame=now_frame,
                state_dir=str(sdir),
            )
            return {"killed": True, "packet": pkt, "state_path": rstate_path}

    # ---- 覆盖：每条按量路由必须由 relay guard 承载（缺覆盖=部署失败）----
    coverage_detail: dict = {}
    # relay 承载面投影 `{站 uid: {模型: bool}}`：只来自生成物，缺证据=缺键（unknown），
    # 覆盖不可证时整个为空 —— 换路目标不得在「不知道是否走 relay」的站上自动落地。
    relay_coverage: dict = {}
    coverage_error: str | None = None
    # env 解析失败时不得把 A6API URL（`base`）当作 env 名传给 roles.yml 绑定解析
    env_name: str | None = None
    base_env: str | None = None
    try:
        env_name, base_env = current_env(env, env_fn=env_fn)
        if routes_path or plugins_path:
            routes_file = Path(routes_path) if routes_path else \
                GENERATED_DIR / base_env / "routes.json"
            plugins_file = Path(plugins_path) if plugins_path else \
                GENERATED_DIR / base_env / "plugins.json"
            projection_env = base_env if not env_name else env_base(env_name)
        else:
            routes_file, plugins_file, projection_env = resolve_projection(
                env_name, generated_dir=generated_dir)
        coverage_detail = guard_coverage(routes_file, plugins_file)
        local_reads += 2
        ctx["coverage"] = normalize_coverage(coverage_detail.get("coverage"))
        ctx["route_rows"] = coverage_detail.get("routes") or []
        # 同一份覆盖明细 → 逐 (站, 模型) 承载结论（口径见 relay_coverage_from：
        # 只有生成物里真实存在的按量路由才有键；unguarded/disabled=false；其余缺键）
        relay_coverage = relay_coverage_from(coverage_detail, fallback_doc)
        ctx["projection"] = {"env": projection_env, "base": base_env,
                             "routes": str(routes_file), "plugins": str(plugins_file)}
    except (CoverageError, RuntimeError, OSError, ValueError) as exc:
        coverage_error = str(exc)
        ctx["coverage"] = normalize_coverage(None)
    coverage = ctx["coverage"]
    # armed = 每个「仍会发请求」的按量 carrier 都被 relay guard 覆盖（§7.3）；
    # 停用站（off 插件）不属于保护面，故不影响 armed。
    ctx["armed"] = coverage_error is None and not coverage["unguarded"]
    ctx["degraded"] = coverage_error is not None
    if coverage_error is not None:
        alerts.append({
            "kind": "alert", "key": "guard_coverage_unavailable", "severity": "P0",
            "scope": "guard", "reason": "guard_coverage_unavailable",
            "model": None, "channel": None, "supplier": None,
            "evidence_ref": "guard_coverage:unavailable", "requires_human_confirm": False,
            "msg": f"guard 覆盖不可证（部署失败，不得报 healthy）：{coverage_error}",
        })
    elif coverage["unguarded"]:
        names = ", ".join(f"{u.get('carrier')}/{u.get('model')}" for u in coverage["unguarded"][:6])
        alerts.append({
            "kind": "alert", "key": "guard_coverage_gap", "severity": "P0",
            "scope": "guard", "reason": "guard_coverage_gap",
            "model": None, "channel": None, "supplier": None,
            "evidence_ref": "guard_coverage:unguarded", "requires_human_confirm": False,
            "msg": f"relay guard 未覆盖 {len(coverage['unguarded'])}/{coverage['total']} "
                   f"条按量路由（{names}）：这些请求绕过 429 seam，部署失败",
        })

    # ---- 状态面 ----
    verdicts, verdicts_status = load_verdicts(verdicts_path)
    local_reads += 1
    if verdicts_status == "corrupt":
        ctx["degraded"] = True
        backup = _backup_corrupt(verdicts_path, now)  # 留档损坏档，否则整档重写会抹掉证据
        alerts.append({
            "kind": "alert", "key": "verdicts_corrupt", "severity": "P1", "scope": "state",
            "reason": "verdicts_corrupt", "model": None, "channel": None, "supplier": None,
            "evidence_ref": f"state:{verdicts_path}", "requires_human_confirm": True,
            "msg": (f"verdicts 账本损坏（{verdicts_path}）：已留档 {backup or '(留档失败)'}，"
                    "本轮停止决策（空账本 + 已应用游标会把历史事件全部过滤，静默清零账目）"),
        })
        # 不能用空账本继续：applied_event_ids 仍在，事件全被过滤 → 下一轮 healthy/0 账。
        # fail-closed 退出，人工修复/删除账本后自然恢复（事件按 ID 重放，不双计）。
        return _error(f"verdicts 账本损坏（{verdicts_path}）：拒绝以空账本继续（原档已留档）")
    rstate, rstate_status = _read_runner_state(rstate_path, now)
    local_reads += 1
    if rstate_status == "corrupt":
        ctx["degraded"] = True
        alerts.append({
            "kind": "alert", "key": "runner_state_corrupt", "severity": "P1", "scope": "state",
            "reason": "runner_state_corrupt", "model": None, "channel": None, "supplier": None,
            "evidence_ref": f"state:{rstate_path}", "requires_human_confirm": False,
            "msg": (f"runner 状态损坏（{rstate_path}）：原档留档 .corrupt-<ts>，"
                    "事件应用游标从头重建（账本内事件按 ID 去重）"),
        })
        rstate = {}
    applied_ids = rstate.get("applied_event_ids")
    applied_ids = dict(applied_ids) if isinstance(applied_ids, dict) else {}
    # verdicts 内的事件幂等标记与 runner-state 取并集：崩溃窗口（verdicts 已落盘、
    # runner-state 未落盘）重跑时不重复计费/计数（P0 双计修复）。
    carried_ids = verdicts.get("applied_event_ids") if isinstance(verdicts, dict) else None
    if isinstance(carried_ids, dict):
        for eid, stamp in carried_ids.items():
            applied_ids.setdefault(str(eid), str(stamp))
    applied_ids = prune_applied(applied_ids, now)
    cursor = _num(rstate.get("events_applied_through"))

    # ---- 台账迁移（旧 switch 提案不得冒充执行冷却；幂等）----
    from .. import billing_autopilot as autopilot

    try:
        journal_rows = autopilot.read_journal(journal)
    except (OSError, ValueError, TypeError):
        journal_rows = []
    migration = migrate_legacy_switches(verdicts, journal_rows)
    if migration is None:
        ctx["degraded"] = True
        alerts.append({
            "kind": "alert", "key": "legacy_migration_unavailable", "severity": "P2",
            "scope": "state", "reason": "legacy_migration_unavailable",
            "model": None, "channel": None, "supplier": None,
            "evidence_ref": "state:legacy_switches", "requires_human_confirm": False,
            "msg": "billing_guard.migrate_legacy_switches 未就绪：旧 switch 台账未迁移（冷却语义待依赖）",
        })
    elif migration.get("migrated"):
        alerts.append({
            "kind": "alert", "key": "legacy_switches_migrated", "severity": "P3",
            "scope": "state", "reason": "legacy_switches_migrated",
            "model": None, "channel": None, "supplier": None,
            "evidence_ref": "state:legacy_switches", "requires_human_confirm": False,
            "msg": f"已把 {len(migration['migrated'])} 条无执行证据的旧 switch 移入 legacy_unexecuted",
        })

    # ---- 价目/候选面（事件证据与换路目标共用；缺即 None/空，不补默认值）----
    models_doc = read_models_doc(models_yml)
    cost_by_provider, provider_models = registry_from_doc(models_doc)
    fallback = fallback_doc   # 已在策略合成阶段读过（同一份文件，不重复解析）
    models_file = Path(MODELS_YML if models_yml is None else models_yml)
    try:
        models_mtime: float | None = models_file.stat().st_mtime
    except OSError:
        models_mtime = None
    local_reads += 1
    # 合同锚/价目一律取 A6API 站（实付证据来自 A6API 账单）；卡片估算按站取各自价目
    a6_cost = (cost_by_provider or {}).get("A6API") or {}
    # §2.5 价目新鲜度：**只认行内 observed_at**（`refresh-channels` 逐行盖章）。`quote_rows`
    # 的第二项是快照级「已盖章行最晚时刻」：它不是对未盖章行的逐行断言，唯一用途是
    # contract 头部；回灌成逐行 observed_at 就会让「同一快照里一行盖章」把其余无章行洗成
    # 新鲜。未盖章行保持 unknown（价格证据落 expected_age_unknown，外显但不算过期），
    # 只有真过期才落 expected_stale（不可比）：绝不按旧价/无证据价比出价格不实指控。
    quote_list, snapshot_stamped_at = quote_rows(quotes_path)
    price_ttl = price_evidence_ttl(pol, fallback)
    contract = contract_from(a6_cost, observed_at=snapshot_stamped_at,
                             price_evidence_ttl_s=price_ttl)
    quotes = quotes_from_rows(quote_list, price_evidence_ttl_s=price_ttl)
    # 站内价目 + 已登记别名（§1.3/§1.4）：同名不同价且无路由证据消歧 → 该模型不计价；
    # 生成物 routes.json 兼作「同一 (站,模型) 只由一个 provider 块承载」的消歧真源。
    station_costs, cost_ambiguities = _station_cost_index(
        cost_by_provider, fallback, routes=ctx.get("route_rows"))
    ctx["cost_ambiguities"] = cost_ambiguities
    if cost_ambiguities:
        # 歧义 = 该模型在站内不可定价（unknown，不是 0）：外显但不阻塞保护逻辑
        names = ", ".join(sorted(cost_ambiguities)[:6])
        alerts.append({
            "kind": "alert", "key": "cost_rows_ambiguous", "severity": "P3",
            "scope": "config", "reason": "cost_rows_ambiguous",
            "model": None, "channel": None, "supplier": None,
            "evidence_ref": "config:models.yml", "requires_human_confirm": False,
            "msg": (f"{len(cost_ambiguities)} 个站有同名模型多块不同价（该模型按 unknown 不计价）："
                    f"{names}"),
        })
    # §4.3 绑定真源：当前 env 可写 config 的真实绑定（只读投影）→ 动作 locator 唯一来源。
    # 读不到 = 无绑定：gate 只会发 swap_unavailable（绝不按「角色名 == 模型」猜绑定）。
    binding_env = env_name or base_env
    if binding_env:
        binding_tbl, binding_error = load_binding_roles(root, binding_env, fallback)
    else:
        binding_tbl, binding_error = {}, coverage_error or "无 setup env 记录，无法读取 roles.yml 绑定"
    local_reads += 1
    if binding_error is not None:
        ctx["degraded"] = True
        alerts.append({
            "kind": "alert", "key": "binding_roles_unavailable", "severity": "P1",
            "scope": "config", "reason": "binding_roles_unavailable", "model": None,
            "channel": None, "supplier": None,
            "evidence_ref": "config:bindings", "requires_human_confirm": False,
            "msg": f"env 绑定面不可读（换路动作全部降级 swap_unavailable）：{binding_error}",
        })
    targets = build_targets(fallback, policy=merged_pol, provider_models=provider_models,
                            binding_roles_tbl=binding_tbl)
    aliases = load_aliases(fallback)  # §2.6 被动身份：只认已登记 wire 别名
    local_reads += 3

    # ---- 别名迁移回放（每 tick 一次，纯本地）----
    # 某个 wire 名补登记进回退表后，账本里的旧累计 mismatch / 旧身份隔离不会自己回滚
    # （`_recompute()` 只会继续从帧级 `served_mismatch` 相加）。这里是唯一改判入口：
    # 只在「重算等价 + 态理由以 identity 开头 + 连续第 2 次清洁回放」时解除阻断。
    # fail-soft：回放异常只记 finding，绝不跳过后面的保护逻辑（gate/动作/熔断照跑）。
    identity_replay: dict | None = None
    try:
        identity_replay = replay_identity_evidence(verdicts, aliases, now=now_frame)
    except Exception as exc:  # noqa: BLE001 — 迁移失败不得影响本轮防护
        ctx["degraded"] = True
        alerts.append({
            "kind": "alert", "key": "identity_replay_failed", "severity": "P2",
            "scope": "state", "reason": "identity_replay_failed",
            "model": None, "channel": None, "supplier": None,
            "evidence_ref": "state:identity_replay", "requires_human_confirm": False,
            "msg": f"身份证据迁移回放失败（旧 mismatch/旧隔离保持原样）：{type(exc).__name__}: {exc}",
        })
    ctx["identity_replay"] = identity_replay
    if identity_replay and (int(identity_replay.get("cleared") or 0)
                            or int(identity_replay.get("migrated") or 0)):
        # 只有「别名补齐真的改判了旧结论」才发 finding：replayed 每 tick 都 >0，恒发即噪声
        alerts.append({
            "kind": "alert", "key": "identity_replayed", "severity": "P3",
            "scope": "state", "reason": "identity_replayed",
            "model": None, "channel": None, "supplier": None,
            "evidence_ref": "state:identity_replay", "requires_human_confirm": False,
            "msg": (f"身份证据按新别名表重算：迁移旧累计 {identity_replay.get('migrated', 0)} 条，"
                    f"解除身份隔离 {identity_replay.get('cleared', 0)} 条，"
                    f"仍不符 {identity_replay.get('still_mismatch', 0)} 条"),
        })

    # ---- 事件：consume（入库）→ 应用游标 → apply_events（证据）----
    consumed: dict = {"new": [], "new_events": 0, "skipped": 0, "invalid": [],
                      "late_outside_window": 0, "errors": [], "files": []}
    # 重放窗 == applied_event_ids 保留窗（48h）：去重集已过期的旧事件一旦重放就会双计
    # spend（停摆 >48h 恢复的真实事故面）。更早的积压只告警，不重放。
    replay_floor = now - REPLAY_WINDOW_S
    recent: list[dict] = []
    # 本轮事件视图的起点（=「读数从哪开始」）：必须与渠道证据**选择窗**分开外显——
    # 加载窗可能因 replay 到 48h，而渠道选择窗恒为 24h（见 channel_cache_evidence.window）。
    recent_since: float | None = None
    if replay is not None:
        recent = [e for e in replay if isinstance(e, dict)]
        recent_since = replay_floor
    else:
        led = ledger
        if led is None:
            try:
                led = make_ledger(sdir, routing, charge_snapshot=charge_snap,
                                  balance_snapshot=balance_snap)
            except (ImportError, RuntimeError) as exc:
                return _error(f"事件账本不可用: {type(exc).__name__}: {exc}")
        try:
            # 时基一致（P2）：账本窗口过滤/保留期/去重时间戳都用本轮注入的 now，
            # 与 frame/决策/卡片同一时钟——否则测试注入的 now 与真实时钟混用会让
            # 「账本窗/48h 重放窗」在两套时基间漂移。
            consumed = led.consume(now=now) or consumed
        except (Exception, OSError) as exc:  # noqa: BLE001 — 账本故障=监控故障
            return _error(f"事件账本消费失败: {type(exc).__name__}: {exc}")
        since = now - EVENT_WINDOW_S
        if cursor is not None:
            since = max(min(float(cursor), now - EVENT_WINDOW_S), replay_floor)
            if float(cursor) < replay_floor:
                alerts.append({
                    "kind": "alert", "key": "events_outside_replay_window", "severity": "P2",
                    "scope": "events", "reason": "events_outside_replay_window",
                    "model": None, "channel": None, "supplier": None,
                    "evidence_ref": "events:replay_window", "requires_human_confirm": False,
                    "msg": (f"游标 {_iso(float(cursor))} 早于重放窗 {_iso(replay_floor)}"
                            f"（{int(REPLAY_WINDOW_S // 3600)}h）：更早事件不再重放"
                            "（去重集已过期，重放会双计），如需补账请人工核对旧账单"),
                })
        # 请求账本的截止时刻（不是「实际最早事件」）：反馈的是本轮读数的证据窗起点。
        recent_since = float(since)
        try:
            recent = led.recent(since) or []
        except (Exception, OSError) as exc:  # noqa: BLE001
            recent = []
            ctx["degraded"] = True
            alerts.append({
                "kind": "alert", "key": "events_recent_failed", "severity": "P1",
                "scope": "events", "reason": "events_recent_failed",
                "model": None, "channel": None, "supplier": None,
                "evidence_ref": "events:recent", "requires_human_confirm": False,
                "msg": f"事件账本回读失败（本轮只应用 in-flight 事件）：{type(exc).__name__}: {exc}",
            })
    for item in consumed.get("invalid") or []:
        if isinstance(item, dict):
            alerts.append(_invalid_event_alert(item))
            ctx["degraded"] = True
    for err in consumed.get("errors") or []:
        alerts.append({
            "kind": "alert", "key": "event_source_error", "severity": "P1", "scope": "events",
            "reason": "event_source_error", "model": None, "channel": None, "supplier": None,
            "evidence_ref": "events:source", "requires_human_confirm": False,
            "msg": f"事件源异常（该源证据本轮缺省，判据按 unknown 跳过）：{err}",
        })
        ctx["degraded"] = True

    candidates = [e for e in recent if isinstance(e, dict)]
    for event in consumed.get("new") or []:
        if isinstance(event, dict):
            candidates.append(event)
    # relay 决策行 → 站级债务证据（宿主 routing 行缺站，债务闸永远收不到）。
    from .. import route_dispatch

    dispatch_rows = route_dispatch.load_dispatch_rows(now=now)
    candidates.extend(route_dispatch.debt_events(dispatch_rows))
    events = new_events(candidates, applied_ids)
    ctx["new_events"] = len(events)
    event_frames = sorted({f for f in (event_frame(e) for e in events) if f is not None})
    if events:
        try:
            apply_events(verdicts, events, now_frame, quotes=quotes, contract=contract,
                         aliases=aliases)
        except (Exception, OSError) as exc:  # noqa: BLE001
            return _error(f"事件归一失败: {type(exc).__name__}: {exc}")
        # 事件级幂等标记写进 verdicts（与账本同一次原子落盘），先于 runner-state：
        # 崩溃后重跑按 ID 跳过，不会双计 settled/请求数。
        stamp = _iso(now)
        for event in events:
            eid = event.get("event_id")
            if isinstance(eid, str) and eid:
                applied_ids[eid] = stamp
        verdicts["applied_event_ids"] = prune_applied(applied_ids, now)

    # ---- 余额 / runway / 计划面 context ----
    # 卡片/runway/计划面共用同一份事件视图（settled 覆盖率按 charge 行 / route 请求分开计）
    station_events = dedupe_events([e for e in recent if isinstance(e, dict)] or list(events))
    # ---- 身份隔离的证据充分性（只读外显；解除仍只由 replay_identity_evidence 做）----
    # 回放发生在事件消费**之前**，所以「第二个清洁帧刚好到齐」的这一轮，回放还没看到它：
    # 报告说 eligible 是正常的，下一轮回放就会解除。持续 eligible 才是真缺口（解除路径没
    # 走到），因此这条只作 P3 外显（`identity_admission_ready` 在 NON_FINDING 名单里），
    # 不把稳态翻成 findings、也不允许任何人据此直接清隔离。
    try:
        admission = identity_admission_report(verdicts, station_events, aliases)
    except Exception as exc:  # noqa: BLE001 — 证据面异常不得影响防护逻辑
        ctx["degraded"] = True
        admission = {"blocked": 0, "eligible": 0, "insufficient": 0, "routes": [],
                     "error": f"{type(exc).__name__}: {exc}"}
        alerts.append({
            "kind": "alert", "key": "identity_admission_failed", "severity": "P3",
            "scope": "state", "reason": "identity_admission_failed", "model": None,
            "channel": None, "supplier": None,
            "evidence_ref": "state:identity_admission", "requires_human_confirm": False,
            "msg": f"身份证据充分性重算失败（隔离保持原样，回放照常）：{type(exc).__name__}: {exc}",
        })
    ctx["identity_admission"] = admission
    if int(admission.get("eligible") or 0) > 0:
        ready = [r for r in admission.get("routes") or [] if r.get("eligible")]
        alerts.append({
            "kind": "alert", "key": "identity_admission_ready", "severity": "P3",
            "scope": "state", "reason": "identity_admission_ready",
            "model": (ready[0].get("model") if ready else None),
            "channel": None, "supplier": None,
            "evidence_ref": "state:identity_admission", "requires_human_confirm": False,
            "msg": (f"{admission['eligible']} 条身份隔离已具备清洁帧证据"
                    f"（{ready[0].get('clean_frame_count') if ready else '?'}/"
                    f"{ready[0].get('required_clean_frames') if ready else '?'} 帧）："
                    "下一轮别名回放应解除；若持续出现说明解除路径未走到"),
        })
    # 被动质量代理（降智观察）：只产 P2 finding，绝不产动作/电路，也不发探针。
    q_alerts, quality_state = quality_alerts(station_events, now=now,
                                             state=rstate.get("quality_findings") or {})
    alerts.extend(q_alerts)
    balance_stations = snapshot_stations(balance_snap)
    local_reads += 1
    balance_usd = fresh_balance(balance_stations, A6API_STATION, now)
    context, burn24 = build_context(verdicts, balance_usd, anchors_from(a6_cost), now_frame,
                                    station_id=A6API_STATION)
    # ---- §2.4 北京日自动路由预算账本（BudgetLedger）----
    # 结算面：charge_event 的**已结算实付**（唯一 settled 来源；估算永不冒充实付）。
    # 预留面：route_event 的有效估算（真实 usage × 该站锚价）→ `route_reservation`。
    # 只结算账单时，账单没到之前日内的大量真实请求完全不占额度（一笔 switch 预留 +
    # 后续会话照跑），10 USD 真实负载门会形同虚设。两面对账：同一请求按 request_id
    # 命中，`billing_budget` 站级取 max(settled, estimated_unbilled)，不相加。
    # 结算/预留都用**本轮事件视图**（24h 内已应用去重后的 station_events，而不是只看本轮
    # 新事件）：同一请求幂等，重放、崩溃重跑、同批二次消费都只落一条——顺带补齐上一轮
    # 中途失败的缺口。北京日归属按事件自己的 occurred_at（不是本轮 now）。
    # 账本读不到 = 监控故障（missing 视图 + P1），绝不当作「零花费」——那等于把 10 USD
    # 硬上限静默放开。
    budget_limit = _num(merged_pol.get("route_budget_limit_usd"))
    budget_warn = _num(merged_pol.get("route_warning_usd"))
    route_budget: dict = {"source": "missing", "day": billing_budget.beijing_day(now),
                          "total_usd": None, "warn": False, "exhausted": False}
    try:
        budget_ledger = billing_budget.BudgetLedger(state_dir=sdir, now=now)
        # 超过 4 MiB 时裁剪 7 天前的历史北京日行（保留近 7 天全部审计与请求足迹），防止账本无界膨胀拖慢每轮 _load。
        try:
            budget_ledger.compact_old_days(keep_days=3, min_bytes=4 << 20, max_bytes=16 << 20, now=now)
        except OSError:
            pass
        # 结算：一次 records() 预筛 + 只对新/改账行 settle（按事件北京日）。
        settlements = settle_charge_events(sdir, station_events, ledger=budget_ledger)
        # 预留：一次 reserve_many（一次 flock + 一次整档读 + 一次写）——逐条 reserve()
        # 每次整档 _load（12k 行 ≈ 40ms/条）会把 18k 事件 backlog 拖成十几分钟墙钟，
        # 直接打爆 60s 调度 tick。语义不变：按 event.occurred_at 归日、record_id 幂等、
        # 不判上限（ingest 记已发生的真实负载，超限也如实入账）。
        reservations = reserve_route_events(
            sdir, station_events, station_costs, ledger=budget_ledger,
            # 完整性只由**当前北京日**的未知付费用量决定：24h 窗里昨天的未知价事件
            # 不得让今天的预算视图永久 incomplete（价格优化被无谓降级）。
            day=billing_budget.beijing_day(now),
            # 订阅面只认生成物显式 `subscription: true`；免费面只认回退表 `free is True`
            # ——绝不从「价目缺失/为 0」反推免费（缺价是 unknown，不是免费）。
            subscription=subscription_models(ctx.get("route_rows")),
            free_stations={sid for sid, decl in ((fallback.get("stations") or {}).items())
                           if isinstance(decl, dict) and decl.get("free") is True},
            # 显式「不计入预算」站（mify/mify-home）：用户裁定不考虑内网开销。
            no_bill_stations={sid for sid, decl in ((fallback.get("stations") or {}).items())
                              if isinstance(decl, dict) and decl.get("no_bill") is True},
            limit_usd=ROUTE_BUDGET_LIMIT_USD if budget_limit is None else budget_limit,
            warn_usd=ROUTE_BUDGET_WARN_USD if budget_warn is None else budget_warn)
        # 批处理的 state 与 state() 同口径且只算一次（省掉 tick 末尾第二次全量读）；缺失才回退。
        route_budget = reservations.get("state")
        if not isinstance(route_budget, dict):
            route_budget = budget_ledger.state(
                limit_usd=ROUTE_BUDGET_LIMIT_USD if budget_limit is None else budget_limit,
                warn_usd=ROUTE_BUDGET_WARN_USD if budget_warn is None else budget_warn)
        # 口径收口在 `finalize_route_budget`（唯一的 incomplete/estimated_complete 计算点）：
        # 缺价/缺身份/坏行/写面失败/旧账身份不可证 → 总额只是下界。runner 不再另算一套，
        # 否则决策面（读 estimated_complete）与执行层（reserve_if_affordable）会得出不同结论。
        finalized = finalize_route_budget(
            route_budget, reservations=reservations, settlements=settlements,
            ledger_path=sdir / billing_budget.LEDGER_NAME)
        route_budget = finalized["view"]
        alerts.extend(finalized["alerts"])
        if finalized["degraded"]:
            ctx["degraded"] = True
    except Exception as exc:  # noqa: BLE001 — 账本坏=监控故障，绝不当零花费
        ctx["degraded"] = True
        # 与成功轮同形（settlements/reservations/reconciliation 永远在场）：卡片与决策面
        # 按固定键读，缺键会退化成「没有覆盖证据」而不是「账本读不到」。
        route_budget = {"source": "missing", "day": billing_budget.beijing_day(now),
                        "total_usd": None, "warn": False, "exhausted": False,
                        "estimated_complete": False, "incomplete": True,
                        "settled_rows": 0, "settlements": {}, "reservations": {},
                        "reconciliation": {},
                        "error": f"{type(exc).__name__}: {exc}"}
        alerts.append({
            "kind": "alert", "key": "route_budget_unreadable", "severity": "P1",
            "scope": "budget", "reason": "route_budget_unreadable", "model": None,
            "channel": None, "supplier": None,
            "evidence_ref": f"state:{sdir / billing_budget.LEDGER_NAME}",
            "requires_human_confirm": False,
            "msg": ("北京日路由预算账本不可用（预算视图按 missing 外显，绝不当作零花费）："
                    f"{type(exc).__name__}: {exc}"),
        })
    context["route_budget"] = route_budget
    ctx["route_budget"] = route_budget
    # 决策面要读同目录的请求选择器运行态（`route-balancer-runtime.json`）：显式注入
    # 本 tick 解析出的 state dir，`--state-dir`/测试隔离目录才不会被默认目录绕过。
    context["state_dir"] = str(sdir)
    ctx["state_dir"] = str(sdir)
    # 缺证据/坏行/写面失败/身份不可证的告警由 `finalize_route_budget` 统一产出（同一份
    # 视图 → 同一批告警）；这里只补**达线**判定（warn/exhausted 的文案要带当日读数）。
    if route_budget.get("exhausted"):
        alerts.append({
            "kind": "alert", "key": "route_budget_exhausted", "severity": "P2",
            "scope": "budget", "reason": "route_budget_exhausted", "model": None,
            "channel": None, "supplier": None,
            "evidence_ref": f"state:{sdir / billing_budget.LEDGER_NAME}",
            "requires_human_confirm": False,
            "msg": (f"北京日 {route_budget.get('day')} 自动付费路由已达硬上限 "
                    f"{route_budget.get('total_usd')}/{route_budget.get('limit_usd')} USD："
                    "只允许已授权免费/订阅路由，其余换路将被结构化拒绝"),
        })
    elif route_budget.get("warn"):
        alerts.append({
            "kind": "alert", "key": "route_budget_warning", "severity": "P2",
            "scope": "budget", "reason": "route_budget_warning", "model": None,
            "channel": None, "supplier": None,
            "evidence_ref": f"state:{sdir / billing_budget.LEDGER_NAME}",
            "requires_human_confirm": False,
            "msg": (f"北京日 {route_budget.get('day')} 自动付费路由已达告警线 "
                    f"{route_budget.get('total_usd')}/{route_budget.get('warn_usd')} USD："
                    "停止价格寻优，只保留故障恢复"),
        })
    # §2.4 缓存慢层输入：v5 断路快照 + Python 分析器 summary（纯本地；plan_layers 消费
    # context["cache"] 产 cache_degradation 层动作，绝不改写 v5 闩锁）
    cache_evidence = read_cache_evidence(breaker_dir=cache_breaker_dir,
                                         summary_path=cache_summary_path, now=now)
    local_reads += 1
    context["cache"] = cache_evidence
    # §4.3：换路目标由 runner 构造后注入（决策面禁 IO）；无合法目标=swap_unavailable
    context["targets"] = targets
    context["fallback"] = fallback
    # 绑定真源：动作的 role/locator 只能取自这里的该模型真实绑定（缺项=不发 switch）；
    # model_providers 让多块站的动作 provider_id 收窄到模型真正所在的块。
    context["binding_roles"] = binding_tbl
    context["model_providers"] = model_providers(binding_tbl)
    # models.yml 库存（{块名: 模型 id 集}）：电路/跨模型身份判据唯一真源——
    # 多块站按别名/末段解析块、订阅/未登记 provider 一律不产跨模型动作与电路。
    context["provider_models"] = {
        str(name): sorted(ids) for name, ids in (provider_models or {}).items()
    }
    # station uid → models.yml provider 块名投影（A3/F8：动作 provider_id 必须是块名）
    station_providers = {
        str(sid): [p.strip() for p in (decl.get("provider_ids") or [])
                   if isinstance(p, str) and p.strip()]
        for sid, decl in (fallback.get("stations") or {}).items()
        if isinstance(decl, dict)
    }
    context["station_providers"] = station_providers
    # ---- §1/§2/§4 计划面注入（缺项留空/None，绝不编造）----
    context["frame"] = now_frame              # 帧号由本 runner 定（决策面同源换算）
    context["policy_revision"] = rev          # 动作身份/去重都吃这个 revision
    # 本轮新事件数进**决策 context**（不是只写完成包）：gate 用 advance_frames 决定是否
    # 推进 pending/clean_frames 惯性——零新事件时空转绝不能凑满「连续 N 帧」。
    context["new_events"] = len(events)
    # 真实流量证据的**权威**计数（边车模式唯一判据，`billing_autopilot._traffic_evidence`）：
    # 只数本轮新事件里的 `source=route_event`。charge_event 是账单、price_observation 是
    # 价目元数据——它们都不代表「有请求流量」，计入就会让零流量的空转 tick 也重算路由/
    # 续租热 overlay（用户裁定：没有主动刷新，只有真实流量才定期检测更新）。
    # 键**恒注入**：显式 0 = 本轮确实没有流量；缺键只留給旧调用方（按未知处理）。
    context["new_route_events"] = sum(
        1 for event in events
        if isinstance(event, dict) and event.get("source") == "route_event")
    # 本轮**真有 route 流量**的模型（含已登记 wire 的 canonical 身份）：周期选优/异常槽只
    # 重算这些模型——别的模型有流量不代表这个模型该改路由，而零流量的模型连重算都不该
    # 发生（边车模式）。未登记别名不猜（原样保留，由决策面按未知处理）。
    route_models = {
        str(event.get("model")).strip()
        for event in events
        if isinstance(event, dict) and event.get("source") == "route_event"
        and isinstance(event.get("model"), str) and event.get("model").strip()
    }
    wires = _wire_index(fallback)
    route_models |= {wires[name.lower()] for name in route_models
                     if name.lower() in wires}
    context["new_route_models"] = sorted(route_models)
    # market：多源价目（①渠道快照 ②配置价族只补缺 ③relay price_observation 真实实测）。
    # 只对**实测证据**（①③）做 TTL 剔除=不拿过期实测价比价；②配置价族（models.yml 锚价
    # 与 relay `source=configured` 观察行同一族）不带整表 TTL（mtime/配置生效时刻不是观测
    # 证据），恒以 price_source=configured 带出，决策面只据此解释/提案，不自动换路；配置
    # 族也绝不替换渠道挂牌行或推进实测时间轴（详见 merged_market_rows）。
    market_ambiguities: set = set()
    # quotes_observed_at=None：文件路径只认行内章——快照级 max 不是逐行断言（见
    # quote_rows 文档），传下来就会把混合快照里的未盖章行洗成新鲜。
    context["market"] = merged_market_rows(
        quote_list, quotes_observed_at=None,
        configured=configured_price_rows(cost_by_provider, fallback,
                                         observed_at=models_mtime),
        observations=observation_price_rows(station_events),
        now=now, ttl_s=price_ttl, ambiguities=market_ambiguities)
    # 配置价歧义（同站多块同模型不同价）在 market 面是 unknown 而非「没有候选」：必须
    # 单独外显，否则价格优化会把它读成「这一路不可用」而静默跳过比较（§2.1 只提案也不是）。
    ctx["market_ambiguities"] = sorted([list(key) for key in market_ambiguities])
    already = {(str(sid), str(model))
               for sid, models in (ctx.get("cost_ambiguities") or {}).items()
               for model in (models or {})}
    extra = market_ambiguities - already
    if extra:
        pairs = ", ".join(f"{sid}/{model}" for sid, model in sorted(extra)[:6])
        alerts.append({
            "kind": "alert", "key": "market_price_ambiguous", "severity": "P3",
            "scope": "config", "reason": "market_price_ambiguous",
            "model": None, "channel": None, "supplier": None,
            "evidence_ref": "config:models.yml", "requires_human_confirm": False,
            "msg": (f"{len(extra)} 个 (站, 模型) 的配置价多块不一致"
                    f"（当作 unknown 不计价、不作价格锚）：{pairs}"),
        })
    # dispatch：relay 决策行（真实派发站）——质量/恢复观察的唯一可信站位证据；
    # 与 usage 面分开，绝不把决策行当负载/花费相加。
    from .. import route_dispatch

    context["dispatch"] = dispatch_rows
    # usage：近 2h route_event（真实负载画像/命中/成功率；账单行不相加）
    context["usage"] = plan_usage_rows(station_events, now=now)
    # 渠道级**实测**命中（被动证据、纯函数、零 IO）：直接吃本轮已加载的 station_events，
    # 不重读账本、不发探针。口径单点在 `a6api_route_pin.measured_hit_evidence`：只认
    # 站内显式 `channel_id` + `usage_protocol=openai` 的账单行，每 (模型, 渠道) ≥20 条
    # 才出读数；route 日志没有渠道归属 → 永远不产生条目（绝不由 pin/served 反推渠道）。
    # 选择窗与 CLI `load_measured_hits` 同一份（`MEASURED_HIT_WINDOW_S`，24h）：runner 即便
    # 为补游标重放 48h 事件，渠道证据面也只收 `[now-24h, now]` 的行——两边的候选集合必须
    # 一致；缺时间戳/未来/过期行在 skipped 里外显（replay 的事件**应用**范围不变，只窄化
    # 本证据面）。规划面（L1 池候选）据此拿到**真实渠道**命中：缺条目 = 未知，不得按 0 或
    # 声明值编造。
    channel_hits = route_pin.measured_hit_evidence(
        station_events, now=now, window_s=route_pin.MEASURED_HIT_WINDOW_S)
    context["channel_cache_hits"] = channel_hits.get("hits") or {}
    # 审计面：两个窗必须分开读。`window` = 本轮**加载/应用**的事件窗（账本保留 24h、
    # replay 48h——事件应用口径不变）；`selection_*` = 渠道证据真正的选择窗（与 CLI 同一
    # 24h 口径，过期/未来行在 skipped 里按 stale/future/no_timestamp 外显）。绝不拿应用窗
    # 冒充选择窗，也不为「对齐窗口」去重读账本（计划 §1 只读本地、零重读）。
    context["channel_cache_evidence"] = {
        "source": "station_events",
        "station": channel_hits.get("station"),
        "protocol": channel_hits.get("protocol"),
        "min_events": channel_hits.get("min_events"),
        "events": len(station_events),
        "groups": channel_hits.get("groups") or [],
        "skipped": channel_hits.get("skipped") or {},
        "window": {
            # 事件加载/应用窗：本轮实际喂给证据函数的行集（replay 面更宽，属预期）
            "since_ts": recent_since,
            "window_s": (now - recent_since) if recent_since is not None else None,
            # 渠道命中选择窗：函数内按事件自身 occurred_at 过滤（陈旧行绝不入账）
            "selection_window_s": channel_hits.get("window_s"),
            "selection_since_ts": channel_hits.get("since_ts"),
            "selection_now_ts": channel_hits.get("now_ts"),
            "cli_window_s": route_pin.MEASURED_HIT_WINDOW_S,
            "ledger_retention_s": EVENT_WINDOW_S,
            "replay_retention_s": REPLAY_WINDOW_S,
        },
    }
    context["balance"] = balance_stations     # 站级余额快照（>2h 由决策面判 stale）
    context["denylist"] = denylist_context(fallback)   # 只认策略排除，不搬观测态
    # §2.4 双算法分工：Python 分析器的 firing 分组（provider/model/state + 新鲜度）单独注入，
    # 决策面据此能识别「慢性退化但 v5 未达绝对崩塌」的路由。
    context["cache_python_incidents"] = list(
        (cache_evidence.get("python") or {}).get("incidents") or [])
    # 控制面在册成员集（current_pins 契约）：只有本轮**真有新事件**且控制面门全开时才读
    # （见下方执行闸），零新事件=证据没变=不可能出新 L1 动作，无条件每 tick 拉订阅只是
    # 给控制台加噪声。
    context["current_pins"] = {}
    context["capabilities"] = capabilities_from(fallback=fallback, doc=models_doc)
    # relay 承载面（换路前置门的唯一来源）：`{站 uid: {模型: bool}}`，只投影生成物里
    # 真实存在的按量路由；订阅/私有/未生成的模型一律缺键 = unknown（不按站铺满）。
    # 规划面按回退表把 provider 块映射到站，再按目标模型（canonical 或已注册 wire）查表：
    # `False`/缺键 都不得成为自动换路目标，只有 `True` 才是「请求确实走 429 seam」的证据。
    context["relay_coverage"] = relay_coverage
    # 订阅面站集合（生成物显式 `subscription: true`）：周期价格寻优在规划面直接终止
    # （用户裁定 2026-11-19）。与预算完整性同一判据同源（`subscription_models`），
    # 绝不从「缺价/价为 0」反推订阅——回退表里没有 free 旗标，两者是不同真源。
    context["subscription_stations"] = sorted(subscription_models(ctx.get("route_rows")))
    context["stability"] = {}                 # 可空：排序退化为 0（未知不当稳定）
    # ---- 执行闸（先算）：电路观察消费与 breaker 发布必须同一个本地门 ----
    # 两道闸分开：remote 门（模板/远端控制，offline/replay 全关）与 local 门（只发布
    # 本地 circuits.json，offline 不关——离线不等于放弃止付）。local 门必须在观察消费
    # **之前**求值：门没开时观察只能出 preview，不得写 circuits、也不得记消费标记。
    on_path = Path(executors_on or EXECUTORS_ON_PATH)
    open_, why = executors_gate(enable_executors, on_path, offline=offline,
                                replay=replay is not None)
    local_open, local_why = local_executors_gate(
        apply_changes, enable_executors, on_path, replay=replay is not None)
    # §3.6 慢层电路：只读（发布在切换腿）；损坏保留 last-good 并外显
    circuits, circuits_status = load_json_status(circuits_file)
    local_reads += 1
    if circuits_status == "corrupt":
        ctx["degraded"] = True
        alerts.append({
            "kind": "alert", "key": "circuits_unreadable", "severity": "P1", "scope": "state",
            "reason": "circuits_unreadable", "model": None, "channel": None, "supplier": None,
            "evidence_ref": f"state:{circuits_file}", "requires_human_confirm": False,
            "msg": f"circuits.json 不可读（保留 last-good，不覆盖）：{circuits_file}",
        })
    context["circuits"] = circuits if isinstance(circuits, dict) else {}
    # ---- 存量纠偏：渠道证据的 model 级电路（2026-12-03 事故）----
    if circuits_status != "corrupt":
        scope_release = release_channel_scoped_model_circuits(
            circuits_file, now=now, local_open=local_open, local_why=local_why)
        if scope_release.get("released"):
            refreshed, refreshed_status = load_json_status(circuits_file)
            if refreshed_status != "corrupt" and isinstance(refreshed, dict):
                circuits = refreshed
                context["circuits"] = circuits
        ctx["circuit_scope_correction"] = scope_release
    # ---- 资金类永久电路（expires_at=null）的新鲜余额释放闭环 ----
    # 入口见 `release_fund_circuits_on_fresh_balance`：有到期时间的条目仍走 F11 观察；
    # 这里只补「永久资金电路」的释放证据，避免误开一次 402 把整条路由锁死 8h+。
    if circuits_status != "corrupt":
        fund_release = release_fund_circuits_on_fresh_balance(
            circuits_file, balance_stations, now=now,
            local_open=local_open, local_why=local_why)
        if fund_release.get("released"):
            refreshed, refreshed_status = load_json_status(circuits_file)
            if refreshed_status != "corrupt" and isinstance(refreshed, dict):
                circuits = refreshed
                context["circuits"] = circuits
        alerts.extend(fund_release.get("findings") or [])
        ctx["circuit_fund_release"] = {
            key: value for key, value in fund_release.items() if key != "findings"}
    # ---- §4.4 电路恢复闭环：消费 relay 观察账本（released / 重新武装）----
    # 到期电路的「一次真实请求观察」结果只存在于 relay 的观察账本里；不消费它，电路会
    # 永远停在 unverified_release（整条路由 429）。这里只做证据闭环，绝不发请求/探针；
    # 任何读写异常都只转 finding，保护逻辑（gate/层序/执行腿）照常跑。
    obs_state = rstate.get("circuit_observations")
    if circuits_status != "corrupt":   # 损坏时保留 last-good，绝不覆盖
        observations = consume_circuit_observations(
            circuits_file=circuits_file, observations_file=observations_file,
            events=station_events, verdicts=verdicts,
            state=obs_state if isinstance(obs_state, dict) else {}, now=now,
            local_open=local_open, local_why=local_why, fallback=fallback)
        local_reads += 1
        alerts.extend(observations.get("findings") or [])
        if observations.get("bad_lines"):
            ctx["degraded"] = True
        if observations.get("document") is not None:
            circuits = observations["document"]          # 卡片/计划面看新状态
            context["circuits"] = circuits
        ctx["circuit_observations"] = {
            key: value for key, value in observations.items()
            if key not in ("findings", "consumed", "document")}
        obs_marks = prune_observation_marks(observations.get("consumed") or {})
    else:
        obs_marks = prune_observation_marks(
            (obs_state or {}).get("consumed")
            if isinstance(obs_state, dict) else {})

    # §3.3 L4 global 默认禁用：只认 policy 显式 allowlist（空=不全局跳闸）
    allow = pol.get("global_allow")
    if allow is None:
        allow = pol.get("global_breaker_allow")
    context["global_allow"] = (
        # `"global"` 字面量是 gate 的**启用开关**（policy 语义）；计划面的 allowlist 要的是
        # 需要新鲜余额背书的**站 uid**（拿 "global" 当站去查余额会永远 stale 而锁死闸门）。
        [str(s).strip() for s in allow
         if isinstance(s, str) and s.strip() and str(s).strip().lower() != "global"]
        if isinstance(allow, (list, tuple)) else [])
    # §3.5 切换后观察面：台账（verdicts["switches"]）+ journal 执行行 + 动作后事件桶
    context["applied_switches"] = build_applied_switches(verdicts, journal_rows)
    context["post_switch"] = derive_post_switch(journal_rows, station_events,
                                                fallback=fallback, now=now)
    # §3.3 发布面反馈（本 session 新增）：热 overlay 发布/读回失败的**精确源路由**事实，
    # 只从上面已读完的 journal 行推导（零重读/零请求）：规划面据此在「发布反复失败且当日
    # 常规尝试预算已耗尽」时先做精确源电路，而不是无限重发同一失败的 overlay。attempt
    # 行、坏行、上一北京日行都不进这一面（绝不凭空触发保护）。
    overlay_publish_failures = build_overlay_publish_failures(
        journal_rows, policy=merged_pol, now=now)
    context["overlay_publish_failures"] = overlay_publish_failures
    ctx["overlay_publish_failures"] = overlay_publish_failures
    a6_counts = station_event_counts(station_events).get(A6API_STATION) or {}
    settled_cov = settled_coverage(a6_counts)
    context["settled_coverage"] = settled_cov
    if settled_cov is not None and settled_cov < SETTLED_COVERAGE_MIN:
        # 账单覆盖不足：runway 用小样本账单会放大成几千小时 → 未知（卡片显「—」）
        context["runway_h"] = None
        context["runway_suppressed"] = "insufficient_settled_coverage"
    alerts.extend(runway_alerts(merged_pol, context))

    # ---- 执行闸（续）：dry_run 派生与外显（门值在观察消费前已算，同一份结果）----
    # 计划面需要真实在册成员集（`removed_at != 0` 不算），否则 L1 no-change 后永远规划不到
    # L2/L3；两道闸的语义见上。
    dry_run = True
    if apply_changes:
        dry_run = not open_
        if not open_:
            alerts.append({
                "kind": "alert", "key": "apply_forced_dry_run", "scope": "executors",
                "reason": "apply_forced_dry_run",
                "model": None, "channel": None, "supplier": None,
                "evidence_ref": "executors:locked", "requires_human_confirm": False,
                "note": why,
            })
    else:
        why = "gate: --apply 未给（默认 dry_run）"
    ctx["gate"] = why
    pins_map: dict = {}
    creds_pair: tuple[str, str] | None = None
    creds_extra: dict[str, str] = {}
    control_reads = 0   # 真实控制面读次数（计入 reads.remote_control，不谎报 0）
    # 只有「本轮有新事件」才读控制面：零事件 ⇒ 证据没变 ⇒ 不可能出新 L1 动作，无条件
    # 每 tick 拉订阅（find_token_id + fetch_subscriptions）只是给控制台加噪声。
    if not dry_run and events:
        try:
            if credentials_fn is not None:
                sess, uid = credentials_fn()
            else:
                auth = spend_watch._resolve_auth()
                sess = auth.token
                uid = auth.uid
                if auth.token:
                    creds_extra["console_token"] = auth.token
                if getattr(auth, "model_token", ""):
                    creds_extra["model_token"] = auth.model_token
                if getattr(auth, "token_name", ""):
                    creds_extra["token_name"] = auth.token_name
            creds_pair = (sess, uid)
            if pins_snapshot is not None:
                snap = pins_snapshot
            else:
                snap = (make_pins_snapshot(base, sess, uid, **creds_extra)
                        if creds_extra else make_pins_snapshot(base, sess, uid))
                control_reads += 1   # 真实订阅拉取（控制面读，不是检测探针）
            pins_map = snap() if callable(snap) else {}
        except (Exception, SystemExit) as exc:  # AuthRequired 继承 SystemExit
            ctx["degraded"] = True
            alerts.append({
                "kind": "alert", "key": "console_credentials_missing", "severity": "P1",
                "scope": "executors", "reason": "console_credentials_missing",
                "model": None, "channel": None, "supplier": None,
                "evidence_ref": "executors:credentials", "requires_human_confirm": True,
                "msg": (f"控制面凭据缺失/读取失败（计划面按 pin 未知处理，L1 腿降级 dry_run）："
                        f"{type(exc).__name__}: {exc}"),
            })
    context["current_pins"] = dict(pins_map or {}) if pins_map else {}

    # ---- 热 overlay 失败 finding → 失效目标冷却（§3.3 闭环）----
    # 发布者读回 ok 只证明文件写对了；relay 每次退源都写一行 finding，这里把它变成
    # 「该目标暂不可用」的上下文证据，避免「readback 绿、relay 持续退源」的假生效。
    # 只对**当前 revision ∧ 同 opened_at ∧ 同身份**的 active 条目成立（不误伤新条目/
    # 不降级整站）；档缺失/读不动 = stale（无冷却，绝不当作覆盖健康）。
    overlay_doc: dict | None = None
    try:
        overlay_doc = ctx.get("hot_route_doc")
        if overlay_doc is None:
            from .. import hot_route as hot_route_mod
            overlay_doc = hot_route_mod.load(state_dir=sdir).get("doc")
        overlay_state = overlay_target_findings(sdir, overlay_doc, now=now)
    except Exception as exc:  # noqa: BLE001 — 读不动只降级为 stale，不影响防护逻辑
        overlay_state = {"source": "unreadable", "stale": True, "truncated": False,
                         "bad_lines": 0, "targets": {},
                         # 与成功轮同形：分类键恒在场（缺键会被读成「没有闸门拒绝证据」）
                         "guard_blocked": _finding_detail_counts([]),
                         "peek_errors": _finding_detail_counts([]),
                         "error": f"{type(exc).__name__}: {exc}"}
    context["overlay_findings"] = overlay_state
    # 决策面（周期优化/健康续租）要的 overlay 真值就是**这里已经读到的那一份**：
    # 同一个键 `hot_route_doc` 下发实际 doc（含 revision/entries/fallback_targets），
    # 让规划面零额外 IO——绝不为「再看一眼条目」二次读盘，也不允许它另立口径。
    # 档缺失/坏档时是 None（= 已知无可用 overlay），与「没注入」区分得开。
    context["hot_route_doc"] = overlay_doc
    ctx["overlay_findings"] = overlay_state
    if overlay_state.get("bad_lines"):
        alerts.append({
            "kind": "alert", "key": "overlay_findings_corrupt", "severity": "P3",
            "scope": "overlay", "reason": "overlay_findings_corrupt", "model": None,
            "channel": None, "supplier": None,
            "evidence_ref": f"state:{overlay_findings_path(sdir)}",
            "requires_human_confirm": False,
            "msg": (f"overlay 失败台账有 {overlay_state['bad_lines']} 行无法解析"
                    "（这些行不参与冷却，其余行照常判）"),
        })

    # ---- 决策面：单一入口 plan_layers（内部唯一 gate 调用；L0-L5 层序）----
    # gate 会推进 pending/clean_frames 惯性计数：本轮再跑一次等于凭空多一帧，「连续 2 帧」
    # 会在单周期被满足；两条判据（gate 与层序）并存必然漂移。故只调一次、只信这一份输出。
    try:
        plan = autopilot.plan_layers(verdicts, merged_pol, now, context,
                                    max_one_per_route=True)
    except (Exception, OSError) as exc:  # noqa: BLE001 — 决策面异常=监控故障
        return _error(f"决策面失败: {type(exc).__name__}: {exc}")
    plan = plan if isinstance(plan, dict) else {}
    plan_faces = plan_summary(plan)
    # Python 慢性退化分组在完成包的 cache 视图里保持可诊断（压成单一 state 会整路消失）
    plan_faces["cache"]["python_incidents"] = list(
        (cache_evidence.get("python") or {}).get("incidents") or [])
    # overlay finding 的分类面（**不产冷却**的那两类）：缓存闩锁/慢层电路拒绝目标时 relay
    # 写的是 `overlay_guard_blocked`，peek 抛异常写 `overlay_guard_peek_error`——它们只作为
    # 审计/诊断证据进完成包，绝不进入 `overlay_findings.targets`（计划 §4.3）。
    plan_faces["cache"]["overlay_guard_blocked"] = dict(
        overlay_state.get("guard_blocked") or {})
    plan_faces["cache"]["overlay_peek_errors"] = dict(
        overlay_state.get("peek_errors") or {})
    alerts.extend(plan_alerts(plan))

    # ---- 落盘（真源 → 名单门投影 → runner 游标）----
    verdicts_text = bg.to_json(verdicts)
    # 名单门投影是 route_pin 的生产读点（~/.cache/dotai/...）：回放不得改写它
    mirror = None if (replay is not None and denylist_path is None) else \
        (Path(denylist_path) if denylist_path else DENYLIST_VERDICTS_PATH)
    try:
        mirror_err = write_verdicts(verdicts_text, verdicts_path, mirror)
    except OSError as exc:
        return _error(f"verdicts 落盘失败: {type(exc).__name__}: {exc}")
    if mirror_err is not None:
        # §7.3：投影/持久写失败 → exit 2、**不执行新写面**、不推进 offset。投影写不进去
        # 说明名单门读点已与账本脱钩（a6api_route_pin 会按旧名单放行），此时继续执行
        # L1/切换只会在「保护面已失明」的状态下改配置。
        alerts.append(_projection_failed_alert(mirror, mirror_err))
        return _error(
            f"名单门投影写失败（不执行新写面、游标不推进）：{mirror}: {mirror_err}")

    # 分派（只执行 plan["actions"]）：rebuild_pool/disable_channel → L1 腿；
    # role_swap/station_swap/breaker → 校验后交切换腿；proposed/deferred/refusals 只进包。
    plan_actions = [a for a in (plan.get("actions") or []) if isinstance(a, dict)]
    l1_kinds = tuple(getattr(autopilot, "L1_KINDS", ("rebuild_pool", "disable_channel")))
    switch_kinds = tuple(getattr(autopilot, "SWITCH_KINDS", SWITCH_KINDS))
    l1_actions = [a for a in plan_actions if a.get("kind") in l1_kinds]
    candidates_actions = [a for a in plan_actions if a.get("kind") in switch_kinds]

    applier_fn = applier
    # 池模式闸的让出事件（manual/unknown → 守卫 L1 零写）；由 `pool_hold_alerts` 转成
    # 告警行（manual 非 finding 汇总 / unknown P1 finding），见下方 L1 分派。
    pool_hold_events: list = []
    # 凭据在计划面已取得（供 pins 快照）；只有本轮真有 L1 动作才建 applier。
    if not dry_run and applier_fn is None and l1_actions and creds_pair is not None:
        try:
            # 写面只由成员调整逻辑单写（manual 池）；auto 遗留订阅仍走既有 CLI 同源收敛，
            # `max_ratio` 由本轮候选倍率证据派生（注入**本轮已消费**的市场行，不二次读盘）。
            stale_gates, _evidence_note = route_pin.gates_evidence_stale(quote_list)
            applier_fn = make_applier(base, *creds_pair,
                                      market_evidence=list(context.get("market") or []),
                                      snapshot_rows=quote_list,
                                      stale_gates=stale_gates,
                                      pool_hold_events=pool_hold_events,
                                      **creds_extra)
        except (Exception, SystemExit) as exc:  # noqa: BLE001
            ctx["degraded"] = True
            alerts.append({
                "kind": "alert", "key": "console_applier_unavailable", "severity": "P1",
                "scope": "executors", "reason": "console_applier_unavailable",
                "model": None, "channel": None, "supplier": None,
                "evidence_ref": "executors:applier", "requires_human_confirm": True,
                "msg": f"控制面执行器不可用（L1 腿降级为 dry_run）：{type(exc).__name__}: {exc}",
            })
    # L1 幂等判定：必须读真实当前在册成员集，否则 execute_l1 只能出 dry_run 行、每轮重复记账。
    # 生产读用同一控制面凭据（单轮一次订阅拉取，计入 reads.remote_control）；dry_run 零网络
    # → 不建读取器；本轮没有 L1 动作也不建（不白读控制台）。读取器是惰性闭包：构造不触网，
    # 只有 execute_l1 真正调用它时才计一次控制面读。
    pins_reader = current_pins
    pins_read_used: list = []   # 非空＝execute_l1 真的调用过读取器（一次订阅拉取）
    if pins_reader is None and creds_pair is not None and l1_actions:
        base_reader = (make_current_pins(base, *creds_pair, **creds_extra)
                       if creds_extra else make_current_pins(base, *creds_pair))

        def _counted_reader(model):
            """首次真正读订阅时记一次控制面读（构造读取器本身不触网）。"""
            if not pins_read_used:
                pins_read_used.append(model)
            return base_reader(model)

        pins_reader = _counted_reader
    try:
        # 无 applier（缺凭据/未注入）→ L1 只能 dry_run：绝不把 None 当执行器调用。
        l1_dry = dry_run or applier_fn is None
        # 预算吃**合并**策略（回退表 policy 是普通换路预算的配置面真源）；verdicts 交给腿：
        # L1 成功动作由 billing_guard.record_switch_applied 单写者记台账（缺它则 L1 永不
        # 进 verdicts["switches"]，冷却/观察面全部失明）。
        l1_rows = autopilot.execute_l1(l1_actions, applier_fn, journal, budget=merged_pol,
                                       dry_run=l1_dry, current_pins=pins_reader, now=now,
                                       verdicts=verdicts)
        # 池模式闸的让出事件：`unknown` → fail-closed 零写必须外显（P1 finding → findings
        # 状态 + degraded）；`manual`（含极严门）是计划期望的稳态 → 只外显成 P3
        # 非 finding 汇总行（不改 status、不标 degraded），见 `pool_hold_alerts`。
        hold_alerts = pool_hold_alerts(pool_hold_events)
        if hold_alerts:
            alerts.extend(hold_alerts)
            if any(a.get("key") == POOL_MODE_UNKNOWN_HOLD for a in hold_alerts):
                ctx["degraded"] = True
    except (Exception, OSError) as exc:  # noqa: BLE001
        return _error(f"L1 执行面失败: {type(exc).__name__}: {exc}")

    # L2/L3/L4：先校验动作（runner/执行器共用 validate_action），再交切换腿。
    switch_actions: list[dict] = []
    for action in candidates_actions:
        try:
            checked = validate_action(action, rev)
        except Exception as exc:  # noqa: BLE001 — ActionInvalid=显式失败，不猜值
            ctx["degraded"] = True
            alerts.append({
                "kind": "alert", "key": "action_invalid", "severity": "P1", "scope": "actions",
                "reason": "action_invalid", "model": action.get("model"),
                "channel": action.get("channel"), "supplier": action.get("supplier"),
                "evidence_ref": "actions:invalid", "requires_human_confirm": True,
                "msg": f"动作非法（不执行）：{type(exc).__name__}: {exc}",
            })
            continue
        switch_actions.append(checked if isinstance(checked, dict) else action)

    switch_rows: list[dict] = []
    if switch_actions:
        # breaker 只原子写本地 circuits.json（无模板写/无 setup/无网络）：走 local 门；
        # 其它 kind 是远端控制/模板写：走 remote 门。两门结果相同时合并成一批（保持单批
        # 去重与审计形态），不同时（如 --offline 且 local 门全开）分两批各按自己的闸。
        breaker_batch = [a for a in switch_actions if a.get("kind") == BREAKER_KIND]
        remote_batch = [a for a in switch_actions if a.get("kind") != BREAKER_KIND]
        breaker_dry = not local_open
        if breaker_dry == dry_run:
            batches = [(switch_actions, dry_run)]
        else:
            batches = []
            if remote_batch:
                batches.append((remote_batch, dry_run))
            if breaker_batch:
                batches.append((breaker_batch, breaker_dry))
        for batch, batch_dry in batches:
            fn = switch_fn
            try:
                if fn is None and not batch_dry:
                    fn = make_switch_fn(sdir)
                # verdicts 交给腿：apply+读回通过由 billing_guard.record_switch_applied 单写者
                # 记账（runner 不二次记，避免两条台账写路径），缺依赖只外显 switches_not_recorded。
                switch_rows.extend(execute_switches(
                    batch, fn, journal, dry_run=batch_dry, now=now,
                    verdicts=verdicts, policy=merged_pol))
            except (Exception, SystemExit) as exc:  # noqa: BLE001
                return _error(f"切换腿失败: {type(exc).__name__}: {exc}")

    # 真实 apply 且读回通过者即执行台账（腿内已写 verdicts["switches"]）；这里只回写落盘。
    # L1 也走同一份台账（execute_l1 收到 verdicts 后由 record_switch_applied 单写），
    # 所以 L1 真的 apply 过也要回写——否则那次台账写入随进程消失，下一轮重复同一动作。
    # 热 overlay（route_overlay_applied）与冷切换同账：它改的是本地 hot-route.json，
    # 但同样是已生效的真实切换，必须进 recorded（否则冷却/观察面失明）。
    applied_names = switch_applied_actions()
    recorded = [row for row in switch_rows
                if isinstance(row, dict) and row.get("action") in applied_names
                and row.get("ok") and row.get("readback_ok") is not False]
    l1_recorded = [row for row in l1_rows
                   if isinstance(row, dict) and _l1_applied_row(row)]
    if recorded or l1_recorded:
        try:
            mirror_err = write_verdicts(bg.to_json(verdicts), verdicts_path, mirror)
        except OSError as exc:
            return _error(f"执行台账落盘失败: {type(exc).__name__}: {exc}")
        if mirror_err is not None:
            # 已经执行过（改配置/发电路）才发现投影写不进去：同样 fail-closed exit 2，
            # 且不提交 runner 游标（下一轮按 event_id 重放不双计，verdicts 内 applied ids 兜住）。
            alerts.append(_projection_failed_alert(mirror, mirror_err))
            return _error(
                f"执行后台账投影写失败（游标不推进）：{mirror}: {mirror_err}",
                dry_run=dry_run)
    # 「改了配置但没记进执行台账」= 冷却/升级判据会失明（下一轮还会重复同一动作），
    # 必须在完成包里外显并降级；绝不静默当成正常 apply。
    not_recorded = [row for row in list(switch_rows) + list(l1_rows)
                    if isinstance(row, dict) and row.get("switches_not_recorded")]
    if not_recorded:
        ctx["degraded"] = True
        alerts.append({
            "kind": "alert", "key": "switches_not_recorded", "severity": "P1",
            "scope": "state", "reason": "switches_not_recorded",
            "model": not_recorded[0].get("model"), "channel": None, "supplier": None,
            "evidence_ref": "state:switches", "requires_human_confirm": True,
            "msg": (f"{len(not_recorded)} 条切换已 apply 但未写入执行台账"
                    f"（{not_recorded[0].get('switches_not_recorded')}）："
                    "24h 成功冷却/双桶升级判据缺证据，下一轮可能重复同一动作"),
        })

    # 失败 switch 必须外显（P1 + degraded）：执行腿返回 ok=false 却只躺在 packet.switches
    # 里，等于「动作没生效」被静默吞掉——下一轮照旧付费/照旧同路由。预算拒绝是显式节流
    # （note 带 budget_reject_reason），降为 P2 明示，不把节流误报成故障。
    failed_switches = [row for row in switch_rows
                       if isinstance(row, dict) and row.get("ok") is False
                       and row.get("action") in applied_names]
    # L1 的 apply 失败同样必须外显：pin 池没改成功=路由仍走原池，卡片/冷却面不能当没事
    failed_switches += [row for row in l1_rows
                        if isinstance(row, dict) and row.get("ok") is False
                        and row.get("action") == "apply"]
    budget_skips = [row for row in switch_rows
                    if isinstance(row, dict) and row.get("ok") is False
                    and row.get("action") not in applied_names]
    for row in failed_switches:
        ctx["degraded"] = True
        alerts.append({
            "kind": "alert", "key": "switch_failed", "severity": "P1",
            "scope": str(row.get("scope") or "switch"), "reason": "switch_failed",
            "model": row.get("model"), "channel": row.get("channel"),
            "supplier": row.get("supplier"), "action_id": row.get("action_id"),
            "evidence_ref": "state:switches", "requires_human_confirm": True,
            "msg": (f"{row.get('kind')} 切换执行失败（{row.get('error') or '未知错误'}）："
                    f"目标未生效，路由仍走原路径；error={row.get('error')!r}"),
        })
    if budget_skips:
        alerts.append({
            "kind": "alert", "key": "switch_budget_deferred", "severity": "P2",
            "scope": "budget", "reason": "switch_budget_deferred",
            "model": budget_skips[0].get("model"), "channel": None, "supplier": None,
            "evidence_ref": "state:switches", "requires_human_confirm": False,
            "msg": (f"{len(budget_skips)} 条切换被预算/冷却拒绝（不执行）："
                    f"{budget_skips[0].get('note') or ''}"),
        })

    # 未执行的只数**真出 dry_run 行**的动作：offline 下 breaker 仍会执行（本地电路），
    # 把它们也算「延后」会与 packet.actions 自相矛盾。
    l1_dry_rows = [r for r in l1_rows
                   if isinstance(r, dict) and r.get("action") == "dry_run"]
    switch_dry_rows = [r for r in switch_rows
                       if isinstance(r, dict) and r.get("action") == "dry_run"]
    deferred = len(l1_dry_rows) + len(switch_dry_rows)
    if deferred and (offline or replay is not None):
        alerts.append({
            "kind": "alert", "key": "control_action_deferred", "severity": "P1",
            "scope": "executors", "reason": "control_action_deferred",
            "model": None, "channel": None, "supplier": None,
            "evidence_ref": "executors:deferred", "requires_human_confirm": False,
            "msg": f"{len(l1_dry_rows)} 条 L1 + {len(switch_dry_rows)} 条切换动作未执行"
                   f"（{why}）：只产提案，控制面事务延后",
        })

    # ---- 卡片投影（stations.json）----
    cache_data: dict = {}
    if cache_snapshot is not None:
        cache_data = load_json(cache_snapshot, {})
        local_reads += 1
    else:
        # 生产不传 --cache-snapshot：由本轮 cache_evidence + 实测命中推导站级缓存面，
        # 否则卡片 cache 列永远“—”（计划 §2.4/§6.2 要求展示自身实测）。
        cache_data = cache_snapshot_from_evidence(cache_evidence, verdicts)
    runner_degraded = bool(ctx["degraded"])
    if coverage["unguarded"]:
        ctx["degraded"] = True
    stations_doc = build_stations(
        events=station_events,
        station_costs=station_costs, balance_snapshot=balance_stations, circuits=circuits,
        cache_snapshot=cache_data, coverage_detail=coverage_detail, coverage=coverage,
        armed=ctx["armed"], degraded=ctx["degraded"], now=now, generated_at=_iso(now),
        station_providers=station_providers,
        runner_degraded=runner_degraded,
    )
    try:
        save_atomic(stations_path, dump_json(stations_doc), mode=0o600)
    except OSError as exc:
        return _error(f"卡片投影落盘失败: {type(exc).__name__}: {exc}")
    # 导入时被白名单丢弃的源键（a6api_status._charge_row 投影面）：外显而非静默吞掉
    import_skipped = import_skipped_keys(load_json(charge_snap, {}))
    local_reads += 1

    # ---- 游标提交（事件 → verdicts 已落盘才推进；失败=下一轮按 ID 重放，不双计）----
    new_applied = dict(applied_ids)
    for event in events:
        new_applied[str(event["event_id"])] = _iso(now)
    partial: list[str] = []
    if not any(isinstance(s, dict) and s.get("settled_usd") is not None
               for s in stations_doc.get("stations") or []):
        partial.append("no_charge_evidence")  # 无实付证据：价差判据按 unknown 跳过
    if balance_usd is None:
        partial.append("no_fresh_balance")
    if runway_evidence_missing(context):
        partial.append("no_runway")
    if context.get("runway_suppressed"):
        partial.append(str(context["runway_suppressed"]))
    if import_skipped:
        partial.append("import_whitelist_dropped")
    if coverage_error is not None or coverage["unguarded"]:
        ctx["degraded"] = True
    ctx["completeness"] = "partial" if (partial or ctx["degraded"]) else "full"
    state_doc = {
        "schema_version": 2,
        "at": _iso(now),
        "events_applied_through": now,
        "applied_event_ids": prune_applied(new_applied, now),
        "last_frame": max(event_frames) if event_frames else now_frame,
        "replay_floor": _iso(replay_floor),
        "events": {
            "consumed": int(consumed.get("new_events") or 0),
            "applied": len(events),
            "skipped": int(consumed.get("skipped") or 0),
            "invalid": len(consumed.get("invalid") or []),
            "late_outside_window": int(consumed.get("late_outside_window") or 0),
            "files": list(consumed.get("files") or []),
        },
        "balance_usd": balance_usd,
        "runway_h": context["runway_h"],
        "settled_coverage": settled_cov,
        "burn_24h_usd": burn24,
        "policy_revision": rev,
        "armed": ctx["armed"],
        "degraded": ctx["degraded"],
        "guard_coverage": coverage,
        "quality_findings": quality_state,
        # §4.4 观察消费游标：已消费键 (entry_key, observation_epoch, ts) + 仍未定论的键。
        # 它必须随 runner-state 落盘，否则同一观察会被重复 release/re-arm（白送观察）。
        "circuit_observations": {
            "consumed": obs_marks,
            "awaiting": list((ctx.get("circuit_observations") or {}).get("awaiting") or []),
        },
        "partial_reasons": partial,
    }
    try:
        save_atomic(rstate_path, json.dumps(state_doc, ensure_ascii=False), mode=0o600)
    except OSError as exc:
        return _error(f"runner 游标落盘失败: {type(exc).__name__}: {exc}")

    # ---- 完成包 ----
    actions_out: list[dict] = []
    for row in l1_rows:
        if not isinstance(row, dict):
            continue
        actions_out.append({"action": row.get("action"), "kind": row.get("kind"),
                            "model": row.get("model"), "channel": None,
                            "target_pins": row.get("pins_after"), "ok": row.get("ok"),
                            "action_id": row.get("action_id"), "note": row.get("note")})
    for row in switch_rows:
        if not isinstance(row, dict):
            continue
        actions_out.append({"action": row.get("action"), "kind": row.get("kind"),
                            "model": row.get("model"), "channel": row.get("channel"),
                            "scope": row.get("scope"), "supplier": row.get("supplier"),
                            "reason": row.get("reason"), "ok": row.get("ok"),
                            "action_id": row.get("action_id"),
                            # 失败/未记账/预算原因必须可见（round3 P2-4 / round4 P3）
                            "error": row.get("error"),
                            "switches_not_recorded": row.get("switches_not_recorded"),
                            "budget_reject_reason": row.get("budget_reject_reason"),
                            "note": row.get("note")})
    # reads.remote_control = 真实控制面**读**（订阅拉取）+ 真实控制面**写**（L1 apply /
    # 冷切换 apply_switch）。breaker 只写本地 circuits.json、热 overlay 只写本地
    # hot-route.json——两者都不算远端控制（offline 下必须保持 0，否则「零远端」声明失真；
    # overlay 行因此**故意**只认 `SWITCH_APPLIED`，不跟着 applied_names 扩面）。
    remote_control = control_reads + (1 if pins_read_used else 0) + sum(
        1 for row in l1_rows + switch_rows
        if isinstance(row, dict) and row.get("action") in ("apply", SWITCH_APPLIED)
        and row.get("kind") != BREAKER_KIND)

    coverage_msg = None
    if coverage_error is not None:
        coverage_msg = f"guard_coverage_unavailable: {coverage_error}"
    elif coverage["unguarded"]:
        names = ", ".join(f"{u.get('carrier')}/{u.get('model')}" for u in coverage["unguarded"][:6])
        coverage_msg = (f"guard_coverage_incomplete: {len(coverage['unguarded'])}/"
                        f"{coverage['total']} 条按量路由未走 relay guard（{names}）")
    failed_rows = [r for r in l1_rows + switch_rows
                   if isinstance(r, dict) and r.get("ok") is False]
    # 缺证据类告警（runway:unknown / cache / capabilities）只进 partial_reasons/明细：
    # 证据不存在≠站点有问题，不能让它单独把整轮判成 findings（真告警被噪声淹没）。
    finding_alerts = [a for a in alerts if alert_is_finding(a)]
    proposed = [a for a in (plan.get("proposed") or []) if isinstance(a, dict)]
    deferred_plan = [d for d in (plan.get("deferred") or []) if isinstance(d, dict)]
    refusals = [r for r in (plan.get("refusals") or []) if isinstance(r, dict)]
    if coverage_msg is not None:
        status = "error"
    elif finding_alerts or actions_out or failed_rows or proposed or refusals:
        # 提案待人工确认、L5 拒绝（电路生效中）都是「有结论」：不伪装 healthy
        status = "findings"
    else:
        status = "healthy"

    by_source: dict = {}
    for event in events:
        name = event.get("source")
        by_source[str(name)] = by_source.get(str(name), 0) + 1
    accounting = {
        # 单通路声明：只走被动事件通路，绝不回退远程账单行拉取（remote_bill_rows 恒 0）
        "path": "events" if events else "none",
        "route_events": by_source.get("route_event", 0),
        "charge_events": by_source.get("charge_event", 0),
        "price_observations": by_source.get("price_observation", 0),
        "remote_bill_rows": 0,
        "quotes": "present" if quotes else "missing",
        "contract": "present" if contract else "missing",
        "targets": len(targets),
        "projection_env": (ctx["projection"] or {}).get("env"),
    }
    # 告警账号归因（2026-11-29）：与 spend-watch 一致，runway/余额/全部 alert 带
    # `[account]` 前缀，多账号场景定位「哪个账号余额告警」。
    # 复用本轮已解析的 auth（上面 pins 读取处 resolved），绝不在此再触发凭据探测——
    # 零事件路径的「检测阶段不得调用远程账单/余额」铁律不受影响。
    account_label = None
    if locals().get("auth") is not None:
        account_label = getattr(auth, "account_id", None) or "default"
    if account_label:
        for a in alerts:
            if isinstance(a, dict) and a.get("msg") and not a["msg"].startswith("["):
                a["msg"] = f"[{account_label}] {a['msg']}"
                a.setdefault("account", account_label)
    pkt = packet(
        run_id=run_id, started_at=started_at, status=status, alerts=alerts,
        completeness=ctx["completeness"], policy_rev=rev,
        error=coverage_msg, frame=now_frame, accounting=accounting,
        armed=ctx["armed"], dry_run=dry_run, executor_gate=why,
        guard_coverage=coverage, degraded=ctx["degraded"], new_events=len(events),
        actions=actions_out, reads_view=reads(local_reads, remote_control),
        last_frame=state_doc["last_frame"], frames_fed=len(event_frames),
        events=state_doc["events"], channels=len(verdicts["channels"]),
        suppliers=len(verdicts["suppliers"]), balance_usd=balance_usd,
        burn_24h_usd=burn24, runway_h=context["runway_h"],
        partial_reasons=partial, stations=len(stations_doc["stations"]),
        settled_coverage=settled_cov, import_skipped_keys=import_skipped,
        cache_evidence=cache_evidence_summary(cache_evidence),
        # 已写入执行台账的条目数（switch + L1 同一份单写者台账；未记账的 L1 不计）
        recorded_switches=len(recorded) + len(
            [r for r in l1_recorded if not r.get("switches_not_recorded")]),
        state_dir=str(sdir),
        # 别名迁移回放摘要（replayed/cleared/still_mismatch/migrated）：每 tick 都外显，
        # 「旧 mismatch 是否已被新别名表改判」必须可审计，不能只靠 finding 时有时无。
        identity_replay=dict(identity_replay or {}),
        # 身份隔离的证据充分性（blocked/eligible/insufficient + 逐路由清洁帧计数）：
        # 「证据够不够解除」必须可审计；解除仍只由 replay_identity_evidence 写回。
        identity_admission=dict(ctx.get("identity_admission") or {}),
        # 北京日路由预算视图（settled/unbilled/total/day/warn/exhausted）：自动付费路由
        # 的硬上限必须每轮可审计——缺省/坏账本也要给出 missing 视图（绝不留空）。
        route_budget=ctx.get("route_budget"),
        # §4.4 观察消费摘要（loaded/bad_lines/actions/awaiting/revision/writes）：
        # released/重新武装都必须可追溯，否则「谁解了电路」只能靠翻 circuits.json。
        circuit_observations=ctx.get("circuit_observations"),
        # 配置价歧义 [(站, 模型)]：同站多块同模型不同价 = unknown（不计价、不作价格锚）。
        # 只看「market 里没有这一路」无法区分「没有候选」与「价目冲突」，故单列外显。
        market_ambiguities=list(ctx.get("market_ambiguities") or []),
        # 本地写面闸（只覆盖 breaker→circuits.json）：offline 下 dry_run 可为 True 而
        # local_exec_ok 仍为 True——完成包必须把两件事分开说，不能含糊成「全 dry_run」。
        local_exec_ok=local_open, local_executor_gate=local_why,
        # §7.3 计划面摘要：层序计数 / 每路由决策 / 缓存慢层（proposed/deferred/refusals
        # 只在这里外显，绝不执行——提案要人工确认，L5 拒绝只是决策不发 HTTP）
        layers=plan_faces["layers"], routes=plan_faces["routes"],
        cache=plan_faces["cache"], plan_notes=list(plan.get("notes") or []),
        proposed=[{k: a.get(k) for k in ("action_id", "kind", "layer", "scope", "model",
                                         "station_id", "provider_id", "target",
                                         "role_locator", "reason", "cost_basis",
                                         "requires_human_confirm")}
                  for a in proposed],
        deferred=[{k: d.get(k) for k in ("route_key", "layer", "station_id", "provider_id",
                                         "model", "status", "reasons", "target", "note",
                                         "blocked_by")}
                  for d in deferred_plan],
        refusals=[{k: r.get(k) for k in ("kind", "scope", "station_id", "provider_id",
                                         "model", "reason", "retry_after", "expires_at")}
                  for r in refusals],
        l1=[{k: r.get(k) for k in ("action", "kind", "model", "pins_after", "ok", "note")}
            for r in l1_rows if isinstance(r, dict)],
        switches=[{k: r.get(k) for k in ("action", "kind", "model", "channel", "scope",
                                         "ok", "error", "note", "switches_not_recorded")}
                  for r in switch_rows if isinstance(r, dict)],
    )
    # ---- 契约一：候选路由目录（证据通过后原子发布，失败绝不破坏本轮）----
    # 发布点刻意选在**完成包已构造完**之后：本轮的事件/价目/余额/质量证据都已落盘
    # （runner-state 已提交、游标已推进），此时目录与证据是同一份输入。任何异常（含
    # 目录构建、原子写盘、revision 非递增）都只记进完成包，绝不改变本轮防护结论。
    # `channels=quote_list` **必须是本轮已读的那份**：`quote_rows`（§2.5）已经在上面把
    # 12.6MB 渠道快照读解析过一次；不传进来目录就会再读一遍全量。目录侧只做同一份行的
    # 形状复核（`load_channel_rows`），文件 I/O 与解析在同一个 tick 里只发生一次。
    try:
        catalog_run = route_catalog_lib.build_and_publish(
            now=now, state_dir=sdir, models_doc=models_doc, fallback=fallback_doc,
            routes=[r for r in (coverage_detail.get("routes") or [])
                    if isinstance(r, dict)],
            channels=quote_list,
            balances=balance_stations, events=station_events,
            measured_hits=channel_hits, env=env_name, repo_root=root)
        route_candidates = {
            "status": catalog_run.get("status"),
            "revision": catalog_run.get("revision"),
            "path": catalog_run.get("path"),
            "routes": len(catalog_run["catalog"]["routes"]),
            "counts": catalog_run["report"].get("counts"),
        }
        if catalog_run.get("status") != "published":
            route_candidates["reason"] = (catalog_run.get("published") or {}).get("reason")
    except Exception as exc:  # noqa: BLE001 — 目录发布失败不得打断防护链路
        route_candidates = {"status": "error",
                            "reason": f"{type(exc).__name__}: {exc}"[:200]}
    pkt["route_candidates"] = route_candidates
    return {"killed": False, "packet": pkt, "verdicts": verdicts, "plan": plan,
            "l1_rows": l1_rows, "switch_rows": switch_rows, "context": context,
            "identity_replay": identity_replay,
            "events": events, "consumed": consumed, "stations": stations_doc,
            "targets": targets, "quotes": quotes, "contract": contract,
            "verdicts_path": verdicts_path, "state_path": rstate_path,
            "stations_path": stations_path, "journal": journal}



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
                             "~/.local/share/dotai/billing-guard）")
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
