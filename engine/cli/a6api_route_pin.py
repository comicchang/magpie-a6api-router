#!/usr/bin/env python3
"""a6api_route_pin — A6API（Next-Gen Router 聚合中转）智能池路由 reconcile。

目标（2026-11-23 手动成员方案；**待受控订阅验证**）：把 profiles/omp/models.yml
provider `A6API` 里每个注册模型收敛到「严格门槛 config + 目标成员集合」：
  · config 目标 = `STRICT_POOL_GATES`（**单一真源 = `a6api_pool_ops.STRICT_POOL_GATES`**，
    与 `pool_preview` 的模式判据同源）：auto_pool_enabled=true、min_ratio="0"、
    max_ratio=0.001、min_cache_hit_rate_bps=8000（2026-11-27 会诊决议 A3）。
    plan 打印、apply 写面、迁移默认值一律从这里取值——**禁止再写第二组字面值**，
    否则打印面与写面各说各话（旧 0.0001/9000 文案就是这么漂起来的）。
  · 成员集合（sub.channels[] 过滤 removed_at != 0）由本工具用
    `channel_ranker.rank_candidates` + `select_pool` 选目标、以 PATCH add / DELETE
    remove 维护；**先加后删**，删后必须仍 ≥ MEMBER_MIN=2 条可调度。淘汰按综合分
    **最差优先**，且新候选须优于待删成员 10% 才配对替换。

模式判定**不看** auto_pool_enabled（上述门槛下它仍是 true）：唯一真源 =
`pool_preview.pool_mode(sub)`（"manual" | "auto" | "unknown"）。unknown 只报告、零写。

canonical（DESIRED_CONFIG，只用于自检与诊断基线；写面目标见上）：
    sort_strategy=price_asc, auto_pool_enabled=true, min_ratio="0", max_ratio="0.1",
    ratio_currency=USD, min_cache_hit_rate_bps=<CACHE_FLOORS canonical>, fallback_enabled=true
    （max_ratio / 缓存地板只是宽松包络：写面池门槛字段恒被 STRICT_POOL_GATES 覆盖，
    这里的 0.1 与 CACHE_FLOORS 不是第二套写面口径。）
`derive_pool_gates` 的动态派生（max_ratio + 缓存地板）**已退出写面**：它仍可用于
plan 的诊断打印（解释分布与候选宽度），但绝不写平台——两套门槛同时驱动写面会让同一份
证据在不同轮次写出不同 config。MODEL_CONFIG_OVERRIDES 仍按字段覆盖严格门槛（显式
override 是政策；默认空）。
缓存命中门槛（池地板 / 逐模型 override / 告警门槛）**只有**
下方 CACHE_FLOORS 一张声明表；spend_watch 一律经派生函数取值，
不得自持数值常量。
配置写面**只允许** `billing_adapter.ManualPoolWriter.write_config`（整体替换契约：
channels 全量 + 优先级、caps、fallback、min_cache_hit_rate_bps 必填、
expected_config_version）；禁止旧式 `PUT /api/subscriptions/{id}`。
只读建议（**不写平台**）：该 model 的快照行先按 recent_success_rate>=90%
（9000 bps）预过滤 → 短上下文门 → 名单门 → rank_channels 打分，再按**缓存折合
有效成本 × 逐模型延迟/吞吐惩罚升序**取前 SUGGEST_TOPK 个（惩罚 =
max(1,(ttft/中位ttft)^2) × max(1,中位tps/tps)，均不封顶，见
`latency_gate.suggestion_factor`；无逐模型基线时回退绝对口径 (ttft/8s)^2；
同价以 score 降序兜底，降权态沉底）。单一实现
在 rank_pin_candidates()：不取 score 最大者，也不直接取 ranker 的 ranking[0]
（N1 成本支配护栏会把极便宜但低命中的渠道晋到 ranking[0]）。plan 只把它打成
「建议渠道」供操作者判读——平台侧选路由池策略决定，本工具绝不 PATCH 渠道。
无候选/无合格渠道 → 只读建议为空（NO_CANDIDATE），不影响收敛判定。
实测命中回填（measured cache，计划 §2.3）：排序/停页/锚点的命中分母优先用**本地事件
账本**里 charge_event 的真实 (model, channel_id, cache_tokens) 聚合（实测窗口 24h、
与守卫 runner 的 EVENT_WINDOW_S 同一选择窗；样本门 20，openai 口径才可比）；
面板只给 zero/no_data 的渠道因此不再被按「未知=0」算成贵端。route_event 没有 channel
身份（routing 日志全量无 channel 键），**绝不**由
carrier/pin/served 反推渠道；无证据的渠道保持既有「声明命中/未知=0」口径。
plan/apply 默认读账本（只读、零网络），`--no-measured-hits` 回到纯声明命中。

per-model config override（MODEL_CONFIG_OVERRIDES，仓库真源）：个别模型的订阅
config 可偏离 canonical（override 覆盖同名字段）；plan 以合并后 desired 计 drift
并标注 [override: field=value]，apply 一并写入并读回断言；字段白名单 =
CONFIG_FIELDS，未知字段 exit 2。

巡检范围（scope，plan 新增段）：候选模型集 = **我们的** A6API 模型
（`scripts.libs.a6api_scope.our_models()`：models.yml provider A6API 的 models[].id，
去空/保序/去重；models.yml 缺失/损坏 → fail-loud，不静默巡检空集）。`--models a,b`
收窄（越界 exit 2），`--all-models` 退回旧全量口径（load_model_ids 原始清单）。
plan 结果分三段：`scope` = {models, foreign_subscriptions[{subscription_id, model}],
unmanaged_channels}——live 有订阅但我们没在 models.yml 登记的一律外显为「外来订阅」
（判定恒对 models.yml 全清单，收窄不误报），`unmanaged_channels` 是这些外来订阅上
固定的渠道 id 去重数（我们不接管、绝不 PATCH）；`findings` = 我方订阅自检
（池策略字段齐全 + pins 必须为空），**findings 不是 error**：不改退出码、不阻断
apply；`reconcile` = 逐模型动作清单（reconcile_plan 原返回值）。

API 面（主 base https://cf.a6api.net、备 https://api.a6api.vip；认证 = 控制台 Bearer
Authorization: Bearer <A6API_CONSOLE_TOKEN> + New-Api-User: <A6API_CONSOLE_UID>）：
    GET    /api/subscriptions?p=1&page_size=100&token_id=<id>&model_names=<m>
           → {"data": {"items": [sub]}}
    GET    /api/subscriptions/{id} → {"data": sub}
    POST   /api/subscriptions        （创建路由池）
    PUT    /api/subscriptions/{id}   （旧式更新；写配置**不用**它，见 /config）
    PUT    /api/subscriptions/{id}/config  （整体替换配置：expected_config_version +
           channels 全量 + 优先级 + caps + min_cache_hit_rate_bps）
    PATCH  /api/subscriptions/{sub_id}/channels   body {"channel_id": N}
           = **加入路由池成员**（不是 marketplace pin；重复添加是 no-op）
    DELETE /api/subscriptions/{sub_id}/channels/{channel_id}
           = **移出路由池成员**（不是取消 pin；removed_at 历史记录平台自己保留）
    GET    /api/token/?p=1&page_size=100 → 令牌发现（官方参数 p+page_size，默认 10/最大 100）
    GET    /api/marketplace/channels/search?page=N&page_size=100&sort=default
           &token_id=0&include_user_disabled=false → 渠道快照 items

sub.channels[] 元素含 channel_id / route_effective / state:"active"。
凭据只从环境变量读（约定同 scripts/a6api_status.py）：A6API_CONSOLE_TOKEN、
A6API_CONSOLE_UID；绝不打印/落盘。

峰谷画像开关已移除（2026-11-27 用户裁定：峰谷时段变价与渠道调价**统一为当前实际
挂牌价**，判定恒用当前价；CLI 不再加载画像）。pool 层 `peak_ctx` 参数保留供外部/
测试调用，调用链恒传 None（无画像 = 当前价判定）。

用法：
    python3 scripts/a6api_route_pin.py plan [--channels PATH] [--models a,b] \
        [--all-models] [--token-name auto] [--base URL] \
        [--no-measured-hits]
    python3 scripts/a6api_route_pin.py apply [同上选项]
    python3 scripts/a6api_route_pin.py refresh-channels [--channels PATH] [--base URL]
        [--min-rows N]

周期宿主 = magpie 插件调度器（原 launchd 每日刷新定时已裁撤）。

    plan   只读：先打 scope 段（候选模型数 / 外来订阅及 sub id / 其成员渠道数）与
           findings 段（我方订阅缺池策略字段、成员身份不可判定），再逐模型输出
           严格门槛 config vs live、目标成员集合 vs 当前成员与差集。
           派生门槛只做诊断打印（不写平台）。另打一行只读建议（缓存折合有效成本最优
           的前 SUGGEST_TOPK 渠道，仅供判读）。头行输出 snapshot_age_h，>24h 标 stale
           （只告警，不自动刷新）。live 有订阅但 models.yml A6API 清单已无的模型
           （摘牌残留）单独列出，只提示不自动删。**只有无动作才输出「已收敛」**。
    apply  收敛：缺 sub → POST（严格门槛 + 目标 channels）；config drift →
           `ManualPoolWriter.write_config`（整体替换 + expected_config_version）；
           成员差集 → PATCH add（读回 route_effective=True）后才 DELETE remove。
           删前 fresh GET：成员身份未知停手、删后 < MEMBER_MIN 可调度跳过、
           无「明确不满足极严门」证据的成员反向保护保留。每次写后 GET 读回比对
           （成员集合 == 本轮期望、开关 == 极严门），不一致 → 该模型标 FAILED，最终
           非零退出（禁止静默成功）。添加失败/未确认可调度 → 跳过本轮全部删除并报
           DEGRADED。写结果不明先读回再决策；429/503 按 Retry-After 退避（无则保守
           300s），失败退避 300/900/2700/7200s。目标成员与 plan **同一份计算**
           （member_targets），绝不另算一套。退出码：有失败 1；参数/配置错 2。
    退出码 0/1/2 的共同契约：2 = 顶部失败（凭据/快照/令牌/模型清单/配置），此时两个
    命令都在逐模型循环之前退出、**未写平台**；stderr 固定给 `error[<command>]: 原因`
    与 `a6api_route_pin <command>: exit <code>` 两行，便于只收 stdout 的调用方定位。
    refresh-channels  逐模型便宜端快照刷新：对 models.yml 的 A6API 模型清单逐个
           GET /api/marketplace/channels/search?...&sort=price_asc&model=<m>
           （每模型最多 --pages-per-model 页 = 200 行最便宜；停页判据 = 缓存折合
           有效成本：整页行都超出「该模型已见有效成本锚（p25）× --price-cap-ratio」
           才停页——裸 input 价便宜但零命中的渠道真实更贵，按 input 截断会丢掉
           更划算的候选页；锚取 p25 而非 min，且注入本地账本实测命中），逐行盖
           真实抓取时刻 `observed_at`（服务端自带值保留）后按
           (model_name, channel_id) 去重，原子覆盖写快照
           docs/pricing-evidence/a6api.channels.json（归档纪律：覆盖同名文件、
           禁新建日期后缀、历史由 git 管）。行集语义 = 每模型便宜端（非全市场
           13720 行）。拉取失败或行数 < --min-rows（默认 1000）→ exit 2 且
           不覆盖旧快照。供 ranker/供给检查/自愈器的静态判断。
           **盖章是产出契约**：消费面（`a6api_billing_guard.quote_rows`）只认行内
           `observed_at`，不再拿文件 mtime 兜底——没有时间戳的快照只能被读成
           unknown（价目证据不可用），所以刷新命令必须自己写时间轴。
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
import copy
import hashlib
import json
import math
import os
import re
import statistics
import subprocess
import sys
import threading
import time
from datetime import datetime, timezone
import urllib.error
import urllib.request
from concurrent.futures import ThreadPoolExecutor
from decimal import ROUND_CEILING, ROUND_FLOOR, Decimal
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
if str(REPO_ROOT) not in sys.path:
    sys.path.insert(0, str(REPO_ROOT))

from .. import a6api_scope, cache_hit_rate, latency_gate, pool_preview  # noqa: E402
from ..channel_ranker import (  # noqa: E402
    DEFAULT_CAPACITY as MEMBER_CAPACITY,
    DEFAULT_REPLACE_GAIN,
    SHORT_CONTEXT_CHANNELS, Workload, cache_rate, effective_cost, load_channels,
    number, overcharge_channels, prices, quantile, rank_candidates, rank_channels,
    select_pool, short_context_excluded,
)
from .._host_bridge import yaml_safe_load as yaml_load  # noqa: E402
from .. import load_engine_module as _load_engine_module  # noqa: E402

_http_mod = _load_engine_module("a6api_http")
_accounts_mod = _load_engine_module("a6api_accounts")
_score_cache_mod = _load_engine_module("a6api_score_cache")
_policy_mod = _load_engine_module("routing_policy")
_write_state_mod = _load_engine_module("a6api_write_state")
_pool_ops_mod = _load_engine_module("a6api_pool_ops")
_price_sink_mod = _load_engine_module("price_sink")
_measured_mod = _load_engine_module("a6api_measured_hits")
_migration_mod = _load_engine_module("a6api_migration")
_refresh_mod = _load_engine_module("a6api_channel_refresh")
_apply_exec_mod = _load_engine_module("a6api_apply_exec")
_gates_mod = _load_engine_module("a6api_pool_gates")
_recent_perf_mod = _load_engine_module("a6api_recent_perf")

# ---- Re-exports from orthogonal engine modules（零破坏向后兼容门面） ----
ApiError = _http_mod.ApiError
TOKEN_PAGE_SIZE = _http_mod.TOKEN_PAGE_SIZE
TOKEN_MAX_PAGES = _http_mod.TOKEN_MAX_PAGES

# 当前命令作用域的账号上下文（进程内跨 worker 线程可见；由 _account_context 维护并还原）。
_ACTIVE_ACCOUNT_ID: str | None = None
_ACTIVE_CONSOLE_TOKEN: str = ""
_ACTIVE_MODEL_TOKEN: str = ""


def _default_require_credentials() -> tuple[str, str]:
    auth = _http_mod.require_account_credentials(_ACTIVE_ACCOUNT_ID)
    return auth.token, auth.uid


_DEFAULT_REQUIRE_CREDENTIALS = _default_require_credentials
require_credentials = _DEFAULT_REQUIRE_CREDENTIALS


def resolve_account_auth(account_id: str | None = None):
    """解析控制台认证（优先遵守单测对 `rp.require_credentials` 的 monkeypatch）。"""
    if require_credentials is not _DEFAULT_REQUIRE_CREDENTIALS:
        tok, uid = require_credentials()
        return _http_mod.ConsoleAuth(
            mode="bearer",
            token=tok,
            uid=uid,
            account_id=account_id or _accounts_mod.DEFAULT_ACCOUNT_ID,
            token_name=DEFAULT_TOKEN_NAME,
        )
    return _http_mod.require_account_credentials(account_id)


def resolve_token_name(args: argparse.Namespace, auth) -> str:
    """未显式覆盖 `--token-name` 时，采用该账号自定义的 `token_name`。"""
    raw = getattr(args, "token_name", DEFAULT_TOKEN_NAME) or DEFAULT_TOKEN_NAME
    acct_token = getattr(auth, "token_name", "") or ""
    if raw == DEFAULT_TOKEN_NAME and acct_token and acct_token != DEFAULT_TOKEN_NAME:
        return acct_token
    return raw


@contextlib.contextmanager
def _account_context(auth):
    """在命令执行期间绑定当前账号 id、Bearer 凭据与推理密钥指纹，结束自动还原。"""
    global _ACTIVE_ACCOUNT_ID, _ACTIVE_CONSOLE_TOKEN, _ACTIVE_MODEL_TOKEN
    prev_aid = _ACTIVE_ACCOUNT_ID
    prev_tok = _ACTIVE_CONSOLE_TOKEN
    prev_mtok = _ACTIVE_MODEL_TOKEN
    _ACTIVE_ACCOUNT_ID = getattr(auth, "account_id", None)
    _ACTIVE_CONSOLE_TOKEN = (
        getattr(auth, "token", "") or ""
        if getattr(auth, "mode", "") == "bearer"
        else ""
    )
    _ACTIVE_MODEL_TOKEN = getattr(auth, "model_token", "") or ""
    try:
        yield auth
    finally:
        _ACTIVE_ACCOUNT_ID = prev_aid
        _ACTIVE_CONSOLE_TOKEN = prev_tok
        _ACTIVE_MODEL_TOKEN = prev_mtok


def _effective_account_id(account_id: str | None = None) -> str | None:
    return account_id if account_id is not None else _ACTIVE_ACCOUNT_ID


ROUTE_APPLY_LOG = _write_state_mod.ROUTE_APPLY_LOG
ROUTE_WRITE_WARN_STALE_S = _write_state_mod.ROUTE_WRITE_WARN_STALE_S
ROUTE_WRITE_STATE_FILE = _write_state_mod.ROUTE_WRITE_STATE_FILE
WRITE_FREEZE_BACKOFF_S = _write_state_mod.WRITE_FREEZE_BACKOFF_S
RETRY_AFTER_DEFAULT_S = _write_state_mod.RETRY_AFTER_DEFAULT_S
_DECISION_LOG_LOCK = _write_state_mod._DECISION_LOG_LOCK
_WRITE_STATE_LOCK = _write_state_mod._WRITE_STATE_LOCK
_apply_state_dir = _write_state_mod._apply_state_dir
_write_state_path = _write_state_mod._write_state_path
_beijing_day = _write_state_mod._beijing_day
_failure_status = _write_state_mod._failure_status
_ApplyLock = _write_state_mod._ApplyLock


def load_write_state(
    state_dir: "Path | None" = None,
    account_id: str | None = None,
) -> dict:
    return _write_state_mod.load_write_state(
        state_dir if state_dir is not None else _apply_state_dir(),
        account_id=_effective_account_id(account_id),
    )


def save_write_state(
    doc: dict,
    state_dir: "Path | None" = None,
    account_id: str | None = None,
) -> None:
    _write_state_mod.save_write_state(
        doc,
        state_dir if state_dir is not None else _apply_state_dir(),
        account_id=_effective_account_id(account_id),
    )


def record_write(
    model: str,
    *,
    now: float | None = None,
    ok: bool = True,
    kind: str = "member",
    state_dir: "Path | None" = None,
    status: int | None = None,
    retry_after_s: float | None = None,
    account_id: str | None = None,
) -> None:
    _write_state_mod.record_write(
        model,
        now=now,
        ok=ok,
        kind=kind,
        state_dir=state_dir if state_dir is not None else _apply_state_dir(),
        status=status,
        retry_after_s=retry_after_s,
        account_id=_effective_account_id(account_id),
        sync_peer=(state_dir is None),
    )


def write_gate(
    model: str,
    *,
    now: float | None = None,
    emergency: bool = False,
    state_dir: "Path | None" = None,
    account_id: str | None = None,
) -> tuple[bool, str]:
    return _write_state_mod.write_gate(
        model,
        now=now,
        emergency=emergency,
        state_dir=state_dir if state_dir is not None else _apply_state_dir(),
        account_id=_effective_account_id(account_id),
        sync_peer=(state_dir is None),
    )


def _log_decision(model: str, decision: str, *, writes: int, note: str | None = None,
                  state_dir: "Path | None" = None,
                  gate_digest: str | None = None,
                  tolerated: "list[str] | None" = None,
                  error: "str | None" = None,
                  channel_id: "int | None" = None,
                  status: "int | None" = None) -> None:
    _write_state_mod._log_decision(
        model, decision, writes=writes, note=note,
        state_dir=state_dir if state_dir is not None else _apply_state_dir(),
        gate_digest=gate_digest, tolerated=tolerated,
        error=error, channel_id=channel_id, status=status,
    )


class _WriteLock(_write_state_mod._WriteLock):
    def __init__(self, state_dir: Path | None = None):
        super().__init__(state_dir=state_dir if state_dir is not None else _apply_state_dir())

_num = _pool_ops_mod._num
_epoch_of = _pool_ops_mod._epoch_of
_member_ids = _pool_ops_mod._member_ids
_member_defects = _pool_ops_mod._member_defects
_schedulable_member_ids = _pool_ops_mod._schedulable_member_ids
_historical_member_ids = _pool_ops_mod._historical_member_ids
_pool_mode = _pool_ops_mod._pool_mode
_strict_gate_violation = _pool_ops_mod._strict_gate_violation
_satisfies_strict_gate = _pool_ops_mod._satisfies_strict_gate
calibrate_strict_gate = _pool_ops_mod.calibrate_strict_gate
choose_calibrated_strict_ratio = _pool_ops_mod.choose_calibrated_strict_ratio
plan_member_ops = _pool_ops_mod.plan_member_ops
member_readback_defects = _pool_ops_mod.member_readback_defects
_fresh_price_rows = _pool_ops_mod._fresh_price_rows
record_pool_prices = _price_sink_mod.record_pool_prices
sync_omp_pool_prices = _price_sink_mod.sync_omp_pool_prices

build_pin_audit_report = _migration_mod.build_pin_audit_report
_save_migration_snapshot = _migration_mod._save_migration_snapshot

_measured_hit = _measured_mod._measured_hit
_event_text = _measured_mod._event_text
_event_tokens = _measured_mod._event_tokens
_event_ts = _measured_mod._event_ts
measured_hit_evidence = _measured_mod.measured_hit_evidence
load_measured_hits = _measured_mod.load_measured_hits

from .._compat import env_get, resolve_billing_state_dir, resolve_cache_path, resolve_state_path

UA = "curl/8.7.1"
DEFAULT_BASE = (os.environ.get("A6API_BASE_URL") or "").strip().rstrip("/") or "https://cf.a6api.net"
DEFAULT_TOKEN_NAME = env_get("MAGPIE_DEFAULT_TOKEN_NAME", "DOTAI_DEFAULT_TOKEN_NAME") or "dotai"
MODELS_YML = REPO_ROOT / "profiles" / "omp" / "models.yml"
TRACKED_CHANNELS = REPO_ROOT / "docs" / "pricing-evidence" / "a6api.channels.json"

LOCAL_CHANNELS = resolve_state_path("pricing-evidence", "a6api.channels.json")
# 自动刷新写本机状态，绝不覆盖仓库跟踪的快照（跨机 pull 冲突根因）。
DEFAULT_CHANNELS = LOCAL_CHANNELS


def _read_channels_path(path: str | Path) -> Path:
    """默认本地缓存缺失时回退仓库快照；显式其它路径保持原语义。"""
    candidate = Path(path)
    if not candidate.exists() and candidate.name == DEFAULT_CHANNELS.name \
            and candidate.parent == DEFAULT_CHANNELS.parent:
        return TRACKED_CHANNELS
    return candidate
PROVIDER = "A6API"

# refresh-channels 默认行数阈值：低于此视为拉取不完整，拒绝覆盖旧快照
MIN_SNAPSHOT_ROWS = 1000
# 快照龄期门（F13）：超过此小时数 plan 标 stale（单一真源见 a6api_pool_ops.SNAPSHOT_STALE_HOURS）。
SNAPSHOT_STALE_HOURS = _pool_ops_mod.SNAPSHOT_STALE_HOURS
# 逐模型便宜端抓取：每模型最多页数与**有效成本**上限倍率。停页判据不是裸 input 价——
# 裸 input 便宜但缓存写价高/零命中的渠道真实代价可能更贵（反之亦然），所以按
# ranker 的缓存折合有效成本（price_cap_ratio 为倍率界）截断，见 fetch_market_channels。
PAGES_PER_MODEL = 2
PRICE_CAP_RATIO = 5.0
# 停页锚点分位：停页界 = 已见有效成本锚（p25）× price_cap_ratio。用分位而不是 min：
# 单条异常便宜的离群行会把「最低成本×5」压到窄于真实便宜端，后续高缓存/低有效成本
# 的页被整体丢弃；p25 对两侧离群都稳健，且绝不按裸 input 价截断（见 fetch_market_channels）。
PRICE_ANCHOR_QUANTILE = 0.25
# 逐模型并发抓取的线程池宽度（fetch_market_channels）：console 单进程并发读实测可用
# 区间是 8–12 路（spend-watch 实测 4 路 62s / 8 路 46s / 12 路 37s），取 4 是「明显
# 缩短墙钟」与「不与同轮其它阶段（subscriptions/token/status）抢 console 配额」的
# 折中；瞬时 SSL EOF/5xx 由 a6api_scope._request 的 RETRY_ATTEMPTS 重试层吸收。
MARKET_FETCH_WORKERS = 4
# 排序/停页/锚点共用的默认负载（与 _ideal_pins → rank_channels(None) 的默认一致）；
# 调用方可用 workload= 注入实测负载，绝不各算一套。
DEFAULT_WORKLOAD = Workload()

# ---------------------------------------------------------------- 实测命中证据（measured cache）
# 面板对部分渠道只给 zero/no_data，按「未知命中=0」会把真实高命中的便宜端算成贵端
# （排序与停页两侧都会错）。实测回填的唯一证据源 = **本地事件账本**
# （billing_events.EventLedger.recent 读 ~/.local/share/magpie/billing-guard/events-*.jsonl）：
# 站方账单行 charge_event 带真实 `channel_id` 与 cache_tokens，能按 (模型, 渠道) 聚合。
# 路由日志 route_event 的 channel_id 恒 None（magpie routing 2026-10-18..11-16 全量日档
# 无 channel 键），所以绝不从 carrier/pin/served/model 反推渠道——无显式 channel 的行
# 只计 skipped，不上账。分母口径必须可比：只有 usage_protocol=openai（prompt_tokens
# 已含 cache_tokens）的行参与聚合；anthropic/未知口径语义不同，混算即伪造命中率。
MEASURED_HIT_STATION = "a6api"
MEASURED_HIT_PROTOCOL = "openai"
# 证据窗口：**必须与守卫 runner 的 EVENT_WINDOW_S（86400 = 24h）是同一个选择窗**。
# CLI（本文件 load_measured_hits）与自动链（billing_guard 把本轮已加载的 station_events
# 传给 measured_hit_evidence）产出的是同一份渠道命中证据，两窗口不一致会让同一候选在
# 「CLI 说有实测」与「runner 说未知」之间摇摆（一个候选集合的硬约束）。runner 的事件视图
# 可能保守重放 48h 以补游标缺口，但渠道证据必须显式传 now/window_s 收窄到同一 24h。
MEASURED_HIT_WINDOW_S = 24 * 3600
# 样本门（与计划 §1.2 目标质量门同量级）：少于此请求数的 (模型, 渠道) 保留「未知」，
# 不补 0 也不外推——单次 lucky 请求不得改变排序/停页。
MEASURED_HIT_MIN_EVENTS = 20

# ---------------------------------------------------------------- 缓存命中门槛单一声明表
# 缓存命中门槛（bps = 万分比 = 0.01%，与快照 cache_hit_rate_24h / recent_success_rate
# 同单位）的**唯一**声明面。三项同文件同单位，一次改齐：
#
#   canonical_floor_bps  该模型未声明 override 时的生效池地板（订阅 config
#                        min_cache_hit_rate_bps 的收敛目标，= DESIRED_CONFIG 该字段）
#   override_bps         显式单模型收紧（None = 未声明）；生效地板 = override ?? canonical
#                        （= MODEL_CONFIG_OVERRIDES[model]["min_cache_hit_rate_bps"]）
#   alert_floor_bps      慢层告警敏感度下界：实际告警门槛 = max(alert_floor, 生效地板)。
#                        池会剔除的区段必须先告警——「池地板 6000 / 告警 5000」那种
#                        5000–5999 已被池剔除却告警静默的夹层是明确禁止的（Crit3 C4）。
#
# 未登记模型走 "*" 行（canonical）。改这里的 override = 同时改 route_pin 的订阅收敛
# 目标与下游告警口径，不会出现两处各自演进。
CACHE_FLOOR_CANONICAL_BPS = int(
    (_policy_mod.load_cache_floors().get("*") or {}).get("canonical_floor_bps") or 3000
)
CACHE_FLOOR_ALERT_BPS = int(
    (_policy_mod.load_cache_floors().get("*") or {}).get("alert_floor_bps") or 5000
)

CACHE_FLOORS: dict[str, dict] = _policy_mod.load_cache_floors()
CACHE_FLOOR_KEYS = ("canonical_floor_bps", "override_bps", "alert_floor_bps")


def cache_floor_row(model: str, table: "dict | None" = None) -> dict:
    """该模型的门槛声明行（未登记 → canonical 行 "*"）。table 仅供自检/测试注入。"""
    tbl = CACHE_FLOORS if table is None else table
    return tbl.get(model) or tbl["*"]


def cache_effective_floor_bps(model: str, table: "dict | None" = None) -> int:
    """生效池地板 = override ?? canonical（订阅 config min_cache_hit_rate_bps 目标）。"""
    row = cache_floor_row(model, table)
    override = row.get("override_bps")
    return int(row["canonical_floor_bps"] if override is None else override)


def cache_alert_bps(model: str, table: "dict | None" = None) -> int:
    """慢层告警门槛 = max(声明下界, 生效池地板)：池会剔除的区段不得静默。"""
    return max(int(cache_floor_row(model, table).get("alert_floor_bps") or 0),
               cache_effective_floor_bps(model, table))


def validate_cache_floors(table: "dict | None" = None) -> None:
    """声明表自检（plan/apply 启动 + 测试共用）：任一不变量破裂 → LookupError（exit 2）。

    ① 每行三项齐备且为正整数（override 可为 None），canonical 行 "*" 必须在；
    ② alert_floor ≤ 该模型实际告警门槛（声明下界不得高于真正生效的门槛）；
    ③ 实际告警门槛 ≥ 生效池地板（池剔除的区段必须先报警，禁 5000–5999 夹层）；
    ④ 表与 DESIRED_CONFIG / DEFAULT_MODEL_CONFIG_OVERRIDES 不得漂移（单一真源）。
    """
    tbl = CACHE_FLOORS if table is None else table
    if "*" not in tbl:
        raise LookupError('CACHE_FLOORS 缺 canonical 行 "*"')
    for model, row in tbl.items():
        if not isinstance(row, dict):
            raise LookupError(f"CACHE_FLOORS[{model!r}] 须为 dict，实际 {type(row).__name__}")
        missing = [k for k in CACHE_FLOOR_KEYS if k not in row]
        if missing:
            raise LookupError(f"CACHE_FLOORS[{model!r}] 缺字段 {missing}")
        for key in ("canonical_floor_bps", "alert_floor_bps"):
            val = row[key]
            if not isinstance(val, int) or isinstance(val, bool) or val <= 0:
                raise LookupError(
                    f"CACHE_FLOORS[{model!r}].{key} 须为正整数 bps，实际 {val!r}")
        override = row["override_bps"]
        if override is not None and (not isinstance(override, int)
                                     or isinstance(override, bool) or override <= 0):
            raise LookupError(
                f"CACHE_FLOORS[{model!r}].override_bps 须为正整数 bps 或 None，"
                f"实际 {override!r}")
    # 派生口径一律走模块函数（不是就地重算），保证自检与消费者同源
    for model in tbl:
        alert = cache_alert_bps(model, tbl)
        floor = cache_effective_floor_bps(model, tbl)
        declared = int(cache_floor_row(model, tbl)["alert_floor_bps"])
        if declared > alert:  # ②
            raise LookupError(
                f"CACHE_FLOORS[{model!r}].alert_floor_bps={declared} > 实际告警门槛 {alert}")
        if alert < floor:  # ③
            raise LookupError(
                f"CACHE_FLOORS[{model!r}] 告警门槛 {alert} < 生效池地板 {floor}"
                f"（池剔除的区段会静默）")
    if table is not None:
        return  # 注入表只验自身不变量，不与仓库常量比对（④ 只对真源生效）
    canonical = CACHE_FLOORS["*"]["canonical_floor_bps"]
    if DESIRED_CONFIG["min_cache_hit_rate_bps"] != canonical:  # ④
        raise LookupError(
            f"DESIRED_CONFIG.min_cache_hit_rate_bps={DESIRED_CONFIG['min_cache_hit_rate_bps']}"
            f" 与 CACHE_FLOORS canonical {canonical} 漂移")
    derived = {m: {"min_cache_hit_rate_bps": int(r["override_bps"])}
               for m, r in CACHE_FLOORS.items()
               if m != "*" and r["override_bps"] is not None}
    if DEFAULT_MODEL_CONFIG_OVERRIDES != derived:  # ④
        raise LookupError(
            f"DEFAULT_MODEL_CONFIG_OVERRIDES={DEFAULT_MODEL_CONFIG_OVERRIDES} 与声明表派生 "
            f"{derived} 漂移")


# canonical 智能池配置（deepseek-v4.1-flash-1017 手工模板，实测逐字段 round-trip 生效）。
# max_ratio / min_cache_hit_rate_bps 都是**池级策略**（价格收带 + 缓存命中门），按
# canonical 写入并由 MODEL_CONFIG_OVERRIDES 逐模型覆盖；渠道选择交给平台 price_asc，
# 本工具不固定任何渠道。max_ratio 可由本轮候选渠道的倍率证据派生（derive_max_ratio），
# 派生值同样只是池级价格收带，与「写哪个渠道」无关。
DESIRED_CONFIG = {
    "token_id": None,  # 运行时由 --token-name 发现填充
    "model_name": None,  # 运行时逐模型填充
    "sort_strategy": "price_asc",
    "auto_pool_enabled": True,
    "min_ratio": "0",
    "max_ratio": "0.1",
    "ratio_currency": "USD",
    "min_cache_hit_rate_bps": CACHE_FLOOR_CANONICAL_BPS,
    # 兜底开启（2026-11-20 用户裁定）：池内无活跃候选时平台 503
    # 「个人智能路由池没有活跃候选…请开启兜底」——关掉兜底等于把「池子暂时为空」
    # 变成硬故障。代价是极端情况下会落到价格带外的渠道，但可用性优先。
    "fallback_enabled": True,
}
# desired/live 比对与 PUT body 覆盖的 config 字段（canonical 集合）
CONFIG_FIELDS = _http_mod.CONFIG_FIELDS
# 巡检范围（plan 的 scope 段）对我方订阅的**必查**池策略字段：缺任何一条，该订阅就
# 不是「池策略收敛」状态（平台自选渠道全靠这三条门），必须在 plan 面外显。
# 与 CONFIG_FIELDS 的关系：CONFIG_FIELDS 是写/比对面（canonical 全集），这里是
# 判读面的最小必需集——只查策略语义字段，不把 ratio_currency 之类的表示位算成缺失。
SCOPE_POOL_FIELDS = ("sort_strategy", "min_cache_hit_rate_bps", "max_ratio")
# findings 码（plan 只读面；**findings 不是 error**：不改变退出码，不阻断 apply）
FINDING_POOL_FIELD = "pool_field_missing"
FINDING_MEMBER_UNKNOWN = "member_unknown"
FINDINGS_STATUS = "findings"

#: 会真正打平台写请求的动作（`note` 只是报告，不构成 drift）。
ACTIONABLE_OPS = ("create", "update_config", "add_member", "remove_member")

# ---------------------------------------------------------------- 手动成员集合模式
# 2026-11-23 复核结论：成员集合（sub.channels[]）是本工具维护的路由池。config 写面
# 恒 `STRICT_POOL_GATES`（2026-11-27 会诊决议 A3：0.001/8000，自动入池语义）。
#
# 模式判定**不看** auto_pool_enabled（该组参数下它仍是 true）：唯一真源 =
# `pool_preview.pool_mode(sub)`（"manual" | "auto" | "unknown"）。unknown → 只报告不写。
MANUAL_MODE = "manual"
AUTO_MODE = "auto"
UNKNOWN_MODE = "unknown"
POOL_MODES = (MANUAL_MODE, AUTO_MODE, UNKNOWN_MODE)

#: 写面池门槛 = `a6api_pool_ops.STRICT_POOL_GATES`（**单一真源，直接别名**）。
#: max_ratio / bps 与 `pool_preview` 的模式判据取同名常量：两处一旦不同步，写面会把
#: 订阅写成「被判为 auto」的门槛，写面随即静默自闭，没人会注意到。plan 打印、apply
#: 写面、迁移默认值全部引用本常数——**禁止再写第二组字面值**（旧 0.0001/9000 文案即
#: 反例：打印面说 0.0001/9000，实际写的是本常数）。
STRICT_POOL_GATES = _pool_ops_mod.STRICT_POOL_GATES
#: 严格门槛覆盖的 config 字段（写面写值时要显式下发的政策子集；其余开关由
#: `desired_config` 补齐）。全集不在这里复制：apply 用 `ba.POOL_SWITCH_FIELDS`。
STRICT_SWITCH_FIELDS = ("auto_pool_enabled", "min_ratio", "max_ratio",
                        "min_cache_hit_rate_bps")
#: 反向保护的成员证据字段：成员原始条目里能读到这两项时才能判「明确不满足极严门」。
#: 读不到 → 证据缺失 → 保留并报告（绝不因「不在自算 target 里」删掉可用成员）。
STRICT_MEMBER_RATIO_FIELD = "realtime_ratio_usd"
STRICT_MEMBER_HIT_FIELD = "cache_hit_rate_bps"
# 订阅 max_ratio 的**政策边界**（池级价格收带；与渠道固定无关）：派生值 = 候选渠道
# 最高可用倍率向上取整到 4 位小数后夹在该区间。越上限属人工复核面（放宽收带 =
# 允许平台在更贵的渠道上路由），自动腿只外显、不自行放宽。
MAX_RATIO_FLOOR = 0.0001
MAX_RATIO_CEILING = 0.5
# 池宽动态收口（2026-11-19 用户裁定）：不再写死 max_ratio=0.1 与 cache 地板，
# 而是**按当前快照的渠道分布**派生一对门槛（价格收带 + 缓存地板），使合格渠道数落在
# [POOL_TARGET_MIN, POOL_TARGET_MAX]。这里只用于 plan 诊断打印，不写平台；生产成员
# 目标由 channel_ranker.POOL_SOFT_MAX=5 / POOL_HARD_MAX=8 控制。
# 写面格点（lazy 幂等的骨架，2026-11-19 三 oracle 复核）：派生地板必须落在 100bps
# 格点上，否则上游命中率的连续噪声（实测相邻渠道 1–80bps）每次刷新都改一个字面值，
# 容忍带会被这种「假漂移」反复触发。
ROUTE_FLOOR_QUANTUM_BPS = 100
ROUTE_RATIO_QUANTUM = "0.0001"
POOL_TARGET_MIN = _gates_mod.POOL_TARGET_MIN
POOL_TARGET_MAX = _gates_mod.POOL_TARGET_MAX

# 派生门槛时的离群低价闸：ratio < 中位价 × 该比例 = 试用/免费渠道，不作代表线路。
POOL_OUTLIER_RATIO = 0.2
#: 池候选的健康门（2026-11-21 实测：1017 池里混入上游余额不足/持续失败的渠道，
#: 平台 price_asc 先选它们 → 402 Insufficient Balance，平台不自动换道）。
#: 24h 成功率低于该值、或最近失败码属上游不可用族的渠道不进池；过滤后不足
#: POOL_TARGET_MIN 条时回退到全量（宁可少门，不可空池）。
POOL_MIN_SUCCESS_RATE_BPS = 9000
POOL_BAD_FAILURE_CODES = frozenset({
    "all_upstreams_failed",
    "upstream_unavailable_retry",
    "upstream_unavailable",
    "upstream_error",
    "upstream_invalid_response",
    "do_request_failed",
    "empty_response",
    "empty_stream_response",
})


LOG_HEALTH_DENY_TTL_S = 36 * 3600


def _channel_deny_for(model: str) -> set[int]:
    """A6API 日志黑名单（scripts/a6api_log_health.py 产出）中该模型的渠道集合。"""
    try:
        from . import a6api_log_health as _lh

        # 巡检停摆时旧 deny 文件不能永久生效：超过 36h 视为无证据（重新巡检后再排除）。
        doc = _lh.load_health(max_age_s=LOG_HEALTH_DENY_TTL_S)
        return {int(x) for x in (doc.get("deny") or {}).get(model) or ()}
    except Exception:  # noqa: BLE001 — 黑名单不可读不阻断派生（只在池门里少一层保护）
        return set()


def _row_pool_healthy(row: dict, deny: set[int] | frozenset[int] = frozenset()) -> bool:
    """渠道行健康门（委托唯一真源 `a6api_pool_gates._row_pool_healthy`）。"""
    return _gates_mod._row_pool_healthy(row, deny)

# 同价带（相对容差）：快照价是采样值，成本差在此之内视为「同价」，由首字时延择优
# （p50_ttft_ms 更低者入池）。没有这条容差，时延永远排不上用场——价格是连续浮点，
# 严格比较下两个候选组合不可能恰好同价。
POOL_COST_TIE_TOL = 0.01
# 理想渠道预过滤：近期成功率 >= 90%（快照 recent_success_rate 为万分比 bps）
MIN_SUCCESS_RATE = 9000
# 短上下文档渠道排除表真源在 scripts/libs/channel_ranker.py（只读建议面与 L1 自动腿
# 共用一份）；此处只导入其名字，便于本模块测试/调用方按 rp.SHORT_CONTEXT_CHANNELS 取用。
# 只读建议的集合大小（**不影响平台**：plan 只打印这些渠道供判读，绝不 PATCH）。
# 测试可用 monkeypatch.setattr(rp, "SUGGEST_TOPK", 1) 收窄。
SUGGEST_TOPK = 4

# 历史峰谷画像路径常量：开关与加载已移除（2026-11-27 裁决），常量保留仅供测试
# fixture 引用（模块逻辑不再读它）。
DEFAULT_PEAK_PROFILE = resolve_cache_path("a6api-peak", "peak-profiles.json")

# per-model 订阅 config override 层：desired_config() 把 override 合并进 canonical
# （override 覆盖同名字段），plan 以合并后 desired 计 drift 并标注 [override: field=value]，
# apply 把 override 一并 PUT/POST 写入并在读回比对中断言（不一致 → FAILED）。
# 字段白名单 = CONFIG_FIELDS（config 面），未知字段显式 exit 2，绝不静默吞。
# 真源 = 上方 CACHE_FLOORS 的 override_bps 列（单一真源：这里只是它在订阅 config 面
# 的投影，不得另行手写数值——validate_cache_floors() 断言两者一致）。
DEFAULT_MODEL_CONFIG_OVERRIDES: dict[str, dict] = _policy_mod.load_model_config_overrides()
MODEL_CONFIG_OVERRIDES: dict[str, dict] = copy.deepcopy(DEFAULT_MODEL_CONFIG_OVERRIDES)

# BILLGUARD 名单门（P1 首件，设计 §15.3 共识：黑白名单注入只读建议的
# eligible 过滤、先于 ranker——无此门 top-N 会钉死坍缩/超收渠道）。名单源 =
# billing_guard P0 影子核的 verdicts.json（scripts/libs/billing_guard.py to_json 形态）。
# 名单是可选增强非硬依赖：文件缺失/损坏 → 空名单 + 不报错，排程照常。
GUARD_VERDICTS_PATH = resolve_cache_path("billing-guard", "verdicts.json")
# 出池态：blacklist（integrity 判黑渠道级、跨模型）/hold（unlisted 出池）——
# 不出候选集。降权态 downgrade（坍缩/劣贵降级）= **降权不出池**（2026-11-14 双
# Oracle 共识 B 语义）：保留候选但排序沉底排 allow 之后（池塌缩/白名单补位见
# billing_autopilot.pool_candidates）。whitelist 渠道永不被名单门排除。
DENY_STATES = ("blacklist", "hold")
SINK_STATES = ("downgrade",)


def load_denylist(path: "str | Path | None" = None) -> dict:
    return _gates_mod.load_denylist(GUARD_VERDICTS_PATH if path is None else path)


_gate_pass = _gates_mod._gate_pass
_fmt_denylist = _gates_mod._fmt_denylist

def _request(method: str, url: str, sess: str, uid: str, body: dict | None = None,
             timeout: int = 45, *, console_token: str = "") -> dict:
    eff = console_token or sess or _ACTIVE_CONSOLE_TOKEN
    return _http_mod._request(method, url, eff, uid, body=body, timeout=timeout)


def _get(url: str, sess: str, uid: str) -> dict:
    return _request("GET", url, sess, uid)


def find_token_id(
    base: str,
    sess: str,
    uid: str,
    token_name: str,
    *,
    model_token: str = "",
) -> int:
    eff_model_token = model_token or _ACTIVE_MODEL_TOKEN
    return _http_mod.find_token_id(
        base,
        sess,
        uid,
        token_name,
        getter=_get,
        model_token=eff_model_token,
    )


def fetch_subscriptions(base: str, sess: str, uid: str, token_id: int) -> list[dict]:
    return _http_mod.fetch_subscriptions(base, sess, uid, token_id, getter=_get)


def fetch_subscription(base: str, sess: str, uid: str, sub_id: int) -> dict:
    return _http_mod.fetch_subscription(base, sess, uid, sub_id, getter=_get)


# lazy 收敛容差（多机/多轮共用，2026-11-19 用户裁定「容许范围内就不动」）。
#
# **方向性**是这条规则的骨架：容差只放过「放宽」，绝不放过「收紧」。质量门收紧
# 永远立即写——把「该提高的缓存地板 / 该降低的价格收带」吞进死区，就等于把退化
# 当成已收敛。只有朝宽松方向的微小漂移才被判为「已在容许范围内」。
#   max_ratio              收带，lower_is_stricter：desired < live ⇒ 收紧，立即写
#   min_ratio              下界，higher_is_stricter：desired > live ⇒ 收紧，立即写
#   min_cache_hit_rate_bps 地板，higher_is_stricter，且按 100bps 量子化比较
# 取值理由（2026-11-19 三 oracle 复核）：派生收带典型值 0.0012 量级，abs 取 0.002 会在
# 小值处放宽 166%（等于吞掉真实成本退化），故 abs=0.0002（小值处 ≈17%、0.1 处退化到
# 5% 相对）；rel 5% 管大值。缓存地板量子 100bps = 容差上界，保证两台机相邻档必收敛。
LAZY_TOLERANCE: dict[str, dict] = {
    "max_ratio": {"dir": "lower_is_stricter", "abs": 0.0002, "rel": 0.05,
                  "quantum": float(ROUTE_RATIO_QUANTUM)},
    "min_ratio": {"dir": "higher_is_stricter", "abs": 0.0002, "rel": 0.05,
                  "quantum": float(ROUTE_RATIO_QUANTUM)},
    "min_cache_hit_rate_bps": {"dir": "higher_is_stricter",
                               "quantum": float(ROUTE_FLOOR_QUANTUM_BPS)},
}


def _num(value) -> float | None:
    """可比较的有限浮点；bool / 非数值 / NaN / inf → None（走精确比较）。

    `desired_config` 的 ratio 字段是**字符串**（`"0.1"`/`"0"`，canonical 原样），平台
    回显可能是 float → 不做强转，容差对这两个字段就是死代码。
    """
    if isinstance(value, bool) or value is None:
        return None
    if isinstance(value, (int, float)):
        f = float(value)
    elif isinstance(value, str):
        try:
            f = float(value.strip())
        except ValueError:
            return None
    else:
        return None
    return f if math.isfinite(f) else None


def _lazy_same(field: str, want, got) -> bool:
    """该字段的两值是否落在 lazy 容差内（只对放宽方向生效）。"""
    tol = LAZY_TOLERANCE.get(field)
    if not tol:
        return want == got
    want_f, got_f = _num(want), _num(got)
    if want_f is None or got_f is None:
        return want == got
    diff = abs(want_f - got_f)
    # 写面精度以内的差异两边都不写：量子（ratio 1e-4 / 地板 100bps）已经是平台能表达的
    # 最小刻度，比它更细的「收紧」在语义上不存在，只会把连续量噪声变成写请求。
    quantum = tol.get("quantum")
    if quantum and diff <= float(quantum) + 1e-12:
        return True
    stricter_high = tol.get("dir") == "higher_is_stricter"
    # 超过一个量子后，收紧方向一律不吞：立即产生 drift。
    if (want_f > got_f) if stricter_high else (want_f < got_f):
        return False
    caps = []
    if "abs" in tol:
        caps.append(float(tol["abs"]))
    if "rel" in tol:
        caps.append(abs(want_f) * float(tol["rel"]))
    if not caps:
        return want == got
    return diff <= max(caps)


def _config_drift(live: dict, desired: dict) -> list[tuple[str, object, object]]:
    """desired vs live 的 config 字段差异（live 缺字段按缺失报 drift）。

    lazy：放宽方向的小漂移不算 drift（plan 因此不产生 update_config，apply 读回也不会
    因平台浮点格式化差异误报 FAILED）；收紧方向永不吞（见 `LAZY_TOLERANCE`）。
    """
    drift = []
    for field in CONFIG_FIELDS:
        want = desired[field]
        got = live.get(field)
        if _lazy_same(field, want, got):
            continue
        drift.append((field, want, got))
    return drift


def _readback_same(field: str, want, got) -> bool:
    """写后读回判据：**双向**、只容忍一个写面量子（ratio 1e-4 / 地板 100bps）。

    与 plan 判据（`_lazy_same`）分开是有意的：plan 决定「要不要写」，读回证明「这次写
    落没落」。平台把 6000 存成 6050 时必须算失败——那是池被静默收窄、便宜渠道被挤掉，
    不是"格式噪声"。
    """
    want_f, got_f = _num(want), _num(got)
    if want_f is None or got_f is None:
        return want == got
    # 写后读回只容忍平台存储/格式化噪声，不容忍**档位漂移**：平台把 6000 存成 6050
    # 或 6100 都是池被静默收窄（便宜渠道被挤掉），必须判失败。
    #   bps 是整数档位 → 容差 0.5（只有四舍五入噪声能过）
    #   ratio 是 4 位小数字面值 → 容差 1e-6
    tol = 0.5 if field == "min_cache_hit_rate_bps" else 1e-6
    return abs(want_f - got_f) <= tol


def _quantize(field: str, value: float) -> float:
    """平台写面档位归一（读回比较用；plan 判据不用它，避免把放宽吞进舍入）。"""
    if field == "min_cache_hit_rate_bps":
        q = float(ROUTE_FLOOR_QUANTUM_BPS)
        return round(value / q) * q
    step = float(ROUTE_RATIO_QUANTUM)
    return round(value / step) * step



def _readback_drift(live: dict, desired: dict) -> list[tuple[str, object, object]]:
    """`apply_model` 的写后断言（见 `_readback_same`）。"""
    drift = []
    for field in CONFIG_FIELDS:
        want = desired[field]
        got = live.get(field)
        if not _readback_same(field, want, got):
            drift.append((field, want, got))
    return drift


def _fmt_gate_value(value) -> str:
    """journal 观测面的值格式化：want 保留 canonical 字面、got 去尾零保留差异精度。"""
    if isinstance(value, str):
        return value.strip()
    if isinstance(value, bool):
        return str(value)
    if isinstance(value, int):
        return str(value)
    if isinstance(value, float):
        if not math.isfinite(value):
            return str(value)
        text = f"{value:.10f}".rstrip("0")
        return text + "0" if text.endswith(".") else text
    return str(value)


def _readback_tolerated(live: dict, desired: dict) -> list[str]:
    """读回判等时被存储噪声容忍的字段（`_readback_same` 为真但数值并不精确相等）。

    纯观测：为 journal 外显「平台存回来的值与下发值差多少仍判通过」，不参与任何
    写判据。精确相等不算容忍（那不是噪声）；非数值面没有容差这回事，跳过。
    格式 `field:want->got`，如 `max_ratio:0.0500->0.0500005`。
    """
    tolerated: list[str] = []
    for field in CONFIG_FIELDS:
        want = desired[field]
        got = live.get(field)
        want_f, got_f = _num(want), _num(got)
        if want_f is None or got_f is None or want_f == got_f:
            continue
        if _readback_same(field, want, got):
            tolerated.append(f"{field}:{_fmt_gate_value(want)}->{_fmt_gate_value(got)}")
    return tolerated


def _gate_digest(model: str, channels, max_ratio, min_cache_hit_rate_bps) -> str:
    """本次实际下发池策略的稳定摘要（sha256 前 12 位十六进制）。

    输入 = (model, 排序后的 channels 列表, max_ratio 字符串, min_cache_hit_rate_bps
    字符串) 的 canonical JSON（sort_keys、无空格）。用途：外部把平台池策略改掉后
    digest 就变，无需逐集合比对即可发现漂移。纯观测——绝不参与写判据、不影响写值。
    """
    chans = sorted(channels or [])
    payload = {
        "model": model,
        "channels": chans,
        "max_ratio": str(max_ratio),
        "min_cache_hit_rate_bps": str(min_cache_hit_rate_bps),
    }
    blob = json.dumps(payload, sort_keys=True, separators=(",", ":"),
                      ensure_ascii=False)
    return hashlib.sha256(blob.encode("utf-8")).hexdigest()[:12]


GATE_DERIVED_FIELDS = _gates_mod.GATE_DERIVED_FIELDS
evidence_age_s = _gates_mod.evidence_age_s
snapshot_age_hours = _gates_mod.snapshot_age_hours
_candidate_ratio = _gates_mod._candidate_ratio
_row_ratio_evidence = _gates_mod._row_ratio_evidence
ratio_evidence = _gates_mod.ratio_evidence
_ratio_ceiling = _gates_mod._ratio_ceiling
_num_or_none = _gates_mod._num_or_none
_ttft_key = _gates_mod._ttft_key
_derive_recovery_gates = _gates_mod._derive_recovery_gates
_market_effective_cost = _gates_mod._market_effective_cost
price_anchor = _gates_mod.price_anchor
_page_bound = _gates_mod._page_bound
_peak_ctx = _gates_mod._peak_ctx
_peak_worst_factor = _gates_mod._peak_worst_factor
peak_multiplier = _gates_mod.peak_multiplier
_low_success_exclusion = _gates_mod._low_success_exclusion


def gates_evidence_stale(rows: list[dict], *, now: float | None = None,
                         ttl_hours: float | None = None) -> tuple[bool, str]:
    return _gates_mod.gates_evidence_stale(
        rows, now=now, ttl_hours=SNAPSHOT_STALE_HOURS if ttl_hours is None else ttl_hours,
    )


def model_evidence_notes(rows: list[dict], models: list[str], *,
                         now: float | None = None,
                         ttl_hours: float | None = None) -> dict[str, str]:
    return _gates_mod.model_evidence_notes(
        rows, models, now=now, ttl_hours=SNAPSHOT_STALE_HOURS if ttl_hours is None else ttl_hours,
    )


def _workload(value: "Workload | None" = None) -> Workload:
    return DEFAULT_WORKLOAD if value is None else value


def ratio_ceiling_overflow(evidence, ceiling: float | None = None) -> dict | None:
    return _gates_mod.ratio_ceiling_overflow(
        evidence, ceiling=MAX_RATIO_CEILING if ceiling is None else ceiling,
    )


def derive_max_ratio(evidence, *, ceiling: float | None = None,
                     floor: float | None = None) -> str:
    return _gates_mod.derive_max_ratio(
        evidence,
        ceiling=MAX_RATIO_CEILING if ceiling is None else ceiling,
        floor=MAX_RATIO_FLOOR if floor is None else floor,
    )


def _effective_pool_bounds(model: str) -> tuple[float, float]:
    override = model_overrides(model)
    raw_ratio = override.get("max_ratio", DESIRED_CONFIG["max_ratio"])
    try:
        ratio = float(raw_ratio)
    except (TypeError, ValueError):
        raise LookupError(
            f"MODEL_CONFIG_OVERRIDES[{model!r}].max_ratio 非数值：{raw_ratio!r}") from None
    if not math.isfinite(ratio) or ratio <= 0:
        raise LookupError(
            f"MODEL_CONFIG_OVERRIDES[{model!r}].max_ratio 须为正数：{raw_ratio!r}")
    raw_floor = override.get("min_cache_hit_rate_bps")
    floor = cache_effective_floor_bps(model) if raw_floor is None else raw_floor
    if isinstance(floor, bool) or not isinstance(floor, int) or floor < 0:
        raise LookupError(
            f"MODEL_CONFIG_OVERRIDES[{model!r}].min_cache_hit_rate_bps"
            f" 须为非负整数 bps：{raw_floor!r}")
    return ratio, int(floor)


def derive_pool_gates(rows: list[dict], model: str, *,
                      target_min: int = POOL_TARGET_MIN,
                      target_max: int = POOL_TARGET_MAX,
                      measured_hit=None,
                      peak_ctx: dict | None = None,
                      force_recovery: bool = False) -> dict | None:
    return _gates_mod.derive_pool_gates(
        rows, model,
        target_min=target_min,
        target_max=target_max,
        measured_hit=measured_hit,
        peak_ctx=peak_ctx,
        force_recovery=force_recovery,
        overrides_fn=model_overrides,
        bounds_fn=_effective_pool_bounds,
        deny_fn=_channel_deny_for,
    )


def _peak():
    """峰谷画像模块引用（CLI 开关已移除，恒不以画像判定；保留供测试 fixture）。"""
    from . import a6api_peak_price as peak_price
    return peak_price


def actionable_drift(entry: dict) -> bool:
    """该模型是否有可执行 drift（ACTIONABLE_OPS；note 不算）。"""
    return any(a.get("op") in ACTIONABLE_OPS for a in entry.get("actions") or ())


def rank_pin_candidates(rows: list[dict], model: str, *,
                        workload: "Workload | None" = None,
                        measured_hit=None,
                        denylist: dict | None = None,
                        topk: int | None = None,
                        peak_ctx: dict | None = None) -> dict:
    return _gates_mod.rank_pin_candidates(
        rows, model,
        workload=_workload(workload),
        measured_hit=measured_hit,
        denylist=denylist,
        topk=SUGGEST_TOPK if topk is None else topk,
        peak_ctx=peak_ctx,
    )


def _member_candidate_rows(rows: list[dict], model: str, *,
                           denylist: dict | None = None,
                           measured_hit=None) -> list[dict]:
    """公平打分候选过滤：不再注入日志黑名单（所有供应商按客观指标公平竞争）。"""
    return _gates_mod._member_candidate_rows(
        rows, model, denylist=denylist, measured_hit=measured_hit,
        deny_fn=None,
    )


def member_target(model: str, rows: list[dict], *,
                  denylist: dict | None = None,
                  measured_hit=None,
                  baseline: dict | None = None,
                  peak_ctx: dict | None = None,
                  recent_multipliers=None) -> dict:
    return _gates_mod.member_target(
        model, rows, denylist=denylist, measured_hit=measured_hit,
        baseline=baseline, peak_ctx=peak_ctx, deny_fn=None,
        recent_multipliers=recent_multipliers,
    )


# 熔断电路巡检可见面（2026-11-27 会诊决议 A5）：巡检必须能看见熔断——只读
# circuits.json（billing-guard 状态目录），open 条目超龄（>1h 或已过期未释放）输出
# 告警行；坏/缺文件 → []（fail-open，绝不阻断巡检）。零网络零探针（被动口径）。
BILLING_GUARD_DIR = resolve_billing_state_dir()
CIRCUIT_OPEN_ALERT_AFTER_S = 3600  # 2×rearm 退避上限（封顶 1800s）≈1h


def _circuit_open_entries(state_dir: str | Path | None = None,
                          *, now: float | None = None) -> list[dict]:
    """熔断电路 open 条目（只读）：超龄/已过期 open 返回告警行，新鲜 open 忽略。

    路径口径与 billing_guard 单一口径一致：显式 > MAGPIE_BILLING_STATE_DIR >
    BILLING_GUARD_STATE_DIR > ~/.local/share/magpie/billing-guard。
    """
    if state_dir is None:
        explicit = env_get("MAGPIE_BILLING_STATE_DIR", "DOTAI_BILLING_STATE_DIR", "BILLING_GUARD_STATE_DIR")
        path = (Path(explicit).expanduser() if explicit else BILLING_GUARD_DIR) / "circuits.json"
    else:
        path = Path(state_dir) / "circuits.json"
    try:
        data = json.loads(path.read_text(encoding="utf-8"))
    except (OSError, ValueError):
        return []
    entries = data.get("entries") if isinstance(data, dict) else None
    if not isinstance(entries, list):
        return []
    now_ts = time.time() if now is None else float(now)
    out: list[dict] = []
    for e in entries:
        if not isinstance(e, dict) or e.get("state") != "open":
            continue
        model = str(e.get("model") or "")
        if not model:
            continue
        exp = _pool_ops_mod._epoch_of(e.get("expires_at"))
        rearmed = _pool_ops_mod._epoch_of(e.get("rearmed_at"))
        ref = rearmed if rearmed is not None else (exp if exp is not None else now_ts)
        age_s = now_ts - ref
        if exp is not None and now_ts > exp:
            note = "已过期未释放"
        elif age_s >= CIRCUIT_OPEN_ALERT_AFTER_S:
            note = "超龄未释放"
        else:
            continue  # 新鲜 open（观察窗口内）：F11 闭环正常运行，不告警
        out.append({"model": model, "reason": str(e.get("reason") or "open"),
                    "observation_epoch": int(e.get("observation_epoch") or 0),
                    "observation_attempts": int(e.get("observation_attempts") or 0),
                    "age_min": round(age_s / 60.0, 1), "state_note": note,
                    "expires_at": str(e.get("expires_at") or "")})
    return out


def _strip_denied_channels(result: dict, deny_fn) -> dict:
    """返回前剔除请求路径标记的不可用线路（2026-11-27 接线）。

    score cache 指纹不含线路证据——缓存命中也要动态剔除；**全剔除时保留最不坏（综合
    score 最大）1 条防零池**（规格 §2.3.1「全剔除时保留 1 条防零池」；坏线总比无线好，
    熔断/电路另有保护层），绝不趁机清空订阅。
    """
    if not isinstance(result, dict) or deny_fn is None:
        return result
    out = dict(result)
    for model, entry in result.items():
        if not isinstance(entry, dict):
            continue
        targets = entry.get("members") if isinstance(entry.get("members"), list) else None
        if targets is None and isinstance(entry.get("target"), list):
            targets = entry.get("target")
        if not targets:
            continue
        denied = deny_fn(model) or set()
        if not denied:
            continue

        def _is_denied(c) -> bool:
            return (isinstance(c, int) and c in denied) or (
                isinstance(c, str) and c.isdigit() and int(c) in denied)

        kept = [c for c in targets if not _is_denied(c)]
        if kept:
            entry = dict(entry)
            if "members" in entry:
                entry["members"] = kept
            else:
                entry["target"] = kept
            out[model] = entry
            continue
        scores = entry.get("scores") if isinstance(entry.get("scores"), dict) else {}
        s = {int(k): float(v) for k, v in scores.items()
             if isinstance(v, (int, float))}
        denied_members = [c for c in targets if _is_denied(c)]
        if denied_members:
            pick = max(denied_members, key=lambda c: s.get(int(c), -1.0))
            entry = dict(entry)
            if "members" in entry:
                entry["members"] = [pick]
            else:
                entry["target"] = [pick]
            out[model] = entry
    return out


def recent_perf_evidence() -> dict:
    """本机近窗性能证据快照（每命令只读一次，plan/apply 共用同一帧）。"""
    try:
        return _recent_perf_mod.load_recent_perf()
    except (OSError, ValueError, TypeError, KeyError):
        return {"models": {}}


def recent_multipliers_by_model(models: list[str], *,
                                now: float | None = None,
                                evidence: dict | None = None,
                                peer_frame: Any = None) -> dict[str, dict[int, float]]:
    """本机与他机新鲜近窗实测 → 逐模型 `{channel_id: multiplier}`；缺证据返回空 dict（中性）。"""
    if not models:
        return {}
    try:
        snapshot = evidence if evidence is not None else _recent_perf_mod.load_recent_perf(now=now)
        out: dict[str, dict[int, float]] = {}
        for model in models:
            mults = dict(_recent_perf_mod.multipliers_for(snapshot, model))
            local_mults, _local_soft = _pool_ops_mod.channel_local_failure_signals(model, frame=peer_frame)
            for cid, lmult in local_mults.items():
                if lmult > mults.get(cid, 1.0):
                    mults[cid] = lmult
            if evidence is None or peer_frame is not None:
                try:
                    from .. import peer_sync as _peer_sync
                    _, _, p_mults = _peer_sync.peer_recent_perf(model, now=now, frame=peer_frame)
                    for cid, pmult in p_mults.items():
                        if pmult > mults.get(cid, 1.0):
                            mults[cid] = pmult
                except Exception:  # noqa: BLE001
                    pass
            # 全 1.0 = 中性：不进入缓存键，避免无谓禁用共享 score cache。
            if any(value > 1.0 for value in mults.values()):
                out[model] = mults
        return out
    except (OSError, ValueError, TypeError, KeyError):
        return {}


def _verdicts_snapshot() -> dict:
    """billing-guard verdicts（只读）；坏/缺文件 fail-open 为空证据，不阻断池写。"""
    base = BILLING_GUARD_DIR
    try:
        from .. import billing_events as _be
        base = Path(_be.state_dir())
    except (ImportError, ValueError, OSError):
        pass
    path = base / "verdicts.json"
    try:
        if time.time() - path.stat().st_mtime > 1800:
            return {}
        return json.loads(path.read_text(encoding="utf-8"))
    except (OSError, ValueError):
        return {}


def overcharge_denied_by_model(models: list[str], *,
                               verdicts: dict | None = None,
                               peer_frame: Any = None,
                               eligible_ids_by_model: dict[str, set[int]] | None = None,
                               excluded_by_model: dict[str, set[int]] | None = None) -> dict[str, set[int]]:
    """verdicts → 逐模型「对比挂牌超收」软排除集合（他机软排除受剩余池宽 ≥2 护栏约束）。"""
    snapshot = _verdicts_snapshot() if verdicts is None else verdicts
    out: dict[str, set[int]] = {}
    for model in models:
        denied = set(overcharge_channels(snapshot, model))
        if (verdicts is None or peer_frame is not None) and eligible_ids_by_model is not None:
            try:
                from .. import peer_sync as _peer_sync
                _, p_over, _ = _peer_sync.peer_recent_perf(model, frame=peer_frame)
                if p_over:
                    elig = eligible_ids_by_model.get(model)
                    base_excl = set(denied) | set((excluded_by_model or {}).get(model) or ())
                    denied.update(
                        _peer_sync.select_pool_safe_peer_denies(
                            {cid: {"expires_at": 0.0, "errors": 4} for cid in p_over},
                            eligible_ids=elig,
                            local_denied=base_excl,
                        )
                    )
            except Exception:  # noqa: BLE001
                pass
        out[model] = denied
    return out


def slow_denied_by_model(models: list[str], *,
                         evidence: dict | None = None,
                         peer_frame: Any = None,
                         eligible_ids_by_model: dict[str, set[int]] | None = None,
                         excluded_by_model: dict[str, set[int]] | None = None) -> dict[str, set[int]]:
    """近窗绝对慢渠道（中位 ≥30s、样本≥8）→ 逐模型软剔集合（他机软排除受剩余池宽 ≥2 护栏约束）。"""
    if not models:
        return {}
    snapshot = recent_perf_evidence() if evidence is None else evidence
    out: dict[str, set[int]] = {}
    for model in models:
        slow = set(_recent_perf_mod.slow_channels_for(snapshot, model))
        if (evidence is None or peer_frame is not None) and eligible_ids_by_model is not None:
            try:
                from .. import peer_sync as _peer_sync
                p_slow, _, _ = _peer_sync.peer_recent_perf(model, frame=peer_frame)
                if p_slow:
                    elig = eligible_ids_by_model.get(model)
                    base_excl = set(slow) | set((excluded_by_model or {}).get(model) or ())
                    slow.update(
                        _peer_sync.select_pool_safe_peer_denies(
                            {cid: {"expires_at": 0.0, "errors": 3} for cid in p_slow},
                            eligible_ids=elig,
                            local_denied=base_excl,
                        )
                    )
            except Exception:  # noqa: BLE001
                pass
        out[model] = slow
    return out


def merge_peer_measured_hits(measured: Any, models: list[str], *, peer_frame: Any = None) -> Any:
    """将他机新鲜实测缓存命中率补齐到本机 `measured`（本机已有实测的渠道优先保留本机值）。"""
    try:
        from .. import peer_sync as _peer_sync
        p_hits = _peer_sync.peer_measured_hits(models, frame=peer_frame)
    except Exception:  # noqa: BLE001
        return measured
    if not p_hits:
        return measured
    if isinstance(measured, dict) and isinstance(measured.get("hits"), dict):
        merged = dict(measured)
        hits_copy = {m: dict(cmap) for m, cmap in measured["hits"].items() if isinstance(cmap, dict)}
        for m, cmap in p_hits.items():
            dst = hits_copy.setdefault(m, {})
            for cid, val in cmap.items():
                dst.setdefault(cid, val)
        merged["hits"] = hits_copy
        return merged
    if measured is None:
        return {"hits": p_hits, "missing": {}, "groups": 0, "skipped": 0, "min_events": 1}
    return measured


def resolve_peer_guarded_exclusions(
    rows: list[dict],
    models: list[str],
    *,
    perf_evidence: dict | None = None,
    verdicts: dict | None = None,
    measured_hit: Any = None,
    peer_frame: Any = None,
) -> tuple[dict[str, set[int]], dict[str, set[int]], dict[str, set[int]], dict[str, set[int]]]:
    """统一硬/软/超收/慢速排除预算（先齐算全部本机排除，再按优先级消费他机条目，严格保剩余池宽 ≥ 2）。

    返回 `(hard_denied, overcharge_denied, slow_denied, local_soft_denied)`。
    """
    from .. import peer_sync as _peer_sync

    frame = peer_frame if peer_frame is not None else _peer_sync.load_peer_frame()
    v_snap = _verdicts_snapshot() if verdicts is None else verdicts
    p_ev = recent_perf_evidence() if perf_evidence is None else perf_evidence

    hard_out: dict[str, set[int]] = {}
    over_out: dict[str, set[int]] = {}
    slow_out: dict[str, set[int]] = {}
    soft_out: dict[str, set[int]] = {}

    for m in models:
        elig = _peer_sync.eligible_channel_ids_from_rows(rows, m, measured_hit=measured_hit)
        local_hard = set(_pool_ops_mod.channel_deny_channels(m, include_peer=False, frame=frame))
        local_over = set(overcharge_channels(v_snap, m))
        local_slow = set(_recent_perf_mod.slow_channels_for(p_ev, m))
        _, local_soft = _pool_ops_mod.channel_local_failure_signals(m, include_peer=False, frame=frame)
        local_soft = set(local_soft)

        # 统一本机排除底座：确保任何他机硬/超收/慢/软排除都不可能与本机其余排除联合打穿池宽 < 2
        budget_excluded = local_hard | local_over | local_slow | local_soft

        # Priority 1: 他机硬风控（unavailable + channel_health.deny）
        hard_m = set(
            _pool_ops_mod.channel_deny_channels(
                m,
                eligible_ids=elig,
                extra_excluded=budget_excluded,
                frame=frame,
            )
        )
        budget_excluded |= hard_m

        # Priority 2: 他机超收
        try:
            p_slow, p_over, _ = _peer_sync.peer_recent_perf(m, frame=frame)
        except Exception:  # noqa: BLE001 — 损坏 peer 分片永不阻断 plan/apply 主流程
            p_slow, p_over = set(), set()
        over_m = set(local_over)
        if p_over:
            acc_over = _peer_sync.select_pool_safe_peer_denies(
                {cid: {"expires_at": 0.0, "errors": 4} for cid in p_over},
                eligible_ids=elig,
                local_denied=budget_excluded,
            )
            over_m |= acc_over
            budget_excluded |= acc_over

        # Priority 3: 他机绝对慢
        slow_m = set(local_slow)
        if p_slow:
            acc_slow = _peer_sync.select_pool_safe_peer_denies(
                {cid: {"expires_at": 0.0, "errors": 3} for cid in p_slow},
                eligible_ids=elig,
                local_denied=budget_excluded,
            )
            slow_m |= acc_slow
            budget_excluded |= acc_slow

        # Priority 4: 他机 channel_health.soft_deny
        _, soft_m = _pool_ops_mod.channel_local_failure_signals(
            m,
            eligible_ids=elig,
            already_excluded=budget_excluded,
            frame=frame,
        )
        soft_m = set(soft_m)

        hard_out[m] = hard_m
        over_out[m] = over_m
        slow_out[m] = slow_m
        soft_out[m] = soft_m

    return hard_out, over_out, slow_out, soft_out


def member_targets(rows: list[dict], models: list[str], *,
                   denylist: dict | None = None,
                   measured_hit=None,
                   peak_ctx: dict | None = None,
                   use_score_cache: bool = True,
                   cache_path: Path | None = None,
                   recent_multipliers_by_model: dict[str, dict[int, float]] | None = None,
                   overcharge_denied_by_model: dict[str, set[int]] | None = None,
                   slow_denied_by_model: dict[str, set[int]] | None = None,
                   cost_bleed_by_model: dict[str, set[int]] | None = None,
                   in_pool_sched_by_model: dict[str, set[int]] | None = None,
                   hard_denied_by_model: dict[str, set[int]] | None = None,
                   soft_denied_by_model: dict[str, set[int]] | None = None,
                   peer_frame: Any = None,
                   ) -> dict[str, dict]:
    overcharge_map = overcharge_denied_by_model or {}
    slow_map = slow_denied_by_model or {}
    bleed_map = cost_bleed_by_model or {}
    from .. import peer_sync as _peer_sync
    frame = peer_frame if peer_frame is not None else _peer_sync.load_peer_frame()
    eligible_cache: dict[str, set[int]] = {}

    def _eligible_for(model: str) -> set[int]:
        if model not in eligible_cache:
            eligible_cache[model] = _peer_sync.eligible_channel_ids_from_rows(rows, model, measured_hit=measured_hit)
        return eligible_cache[model]

    def _slow_for(model: str) -> set[int]:
        return set(slow_map.get(model) or ())

    def deny_fn(model: str) -> set[int]:
        if hard_denied_by_model is not None and model in hard_denied_by_model:
            return set(hard_denied_by_model[model])
        # 未预计算时仍把本机全部软排除纳入 extra_excluded，防单调 member_targets 联合打穿池宽
        _, l_soft = _pool_ops_mod.channel_local_failure_signals(model, include_peer=False, frame=frame)
        extra = set(overcharge_map.get(model) or ()) | _slow_for(model) | set(l_soft)
        return set(
            _pool_ops_mod.channel_deny_channels(
                model,
                eligible_ids=_eligible_for(model),
                extra_excluded=extra,
                frame=frame,
            )
        )

    def soft_for(model: str) -> set[int]:
        if soft_denied_by_model is not None and model in soft_denied_by_model:
            return set(overcharge_map.get(model) or ()) | _slow_for(model) | set(soft_denied_by_model[model])
        elig = _eligible_for(model)
        base_excl = deny_fn(model) | set(overcharge_map.get(model) or ()) | _slow_for(model)
        _lm, local_soft = _pool_ops_mod.channel_local_failure_signals(
            model,
            eligible_ids=elig,
            already_excluded=base_excl,
            frame=frame,
        )
        return set(overcharge_map.get(model) or ()) | _slow_for(model) | local_soft
    cache_enabled = (
        use_score_cache
        and denylist is None
        and bool(rows)
        and bool(models)
        and env_get("MAGPIE_A6_SCORE_CACHE_DISABLE", "DOTAI_A6_SCORE_CACHE_DISABLE") != "1"
        # 近窗微调或动态成本渗血驱逐让同一快照可能产生不同目标集：带微调/渗血时禁用共享缓存，
        # 否则缓存指纹（不含本地账本）会回放旧目标。
        and not recent_multipliers_by_model
        and not any(bleed_map.get(m) for m in models)
        # 拒绝集合非空时缓存目标可能仍含被拒渠道（_strip 全拒会保留 1 条），
        # 且缓存条目不携带 hard_unhealthy 证据 → 直接绕过缓存重算。
        and not any(deny_fn(m) for m in models)
        and not any(soft_for(m) for m in models)
    )
    fingerprint = ""
    if cache_enabled:
        fingerprint = _score_cache_mod.snapshot_fingerprint(
            rows, peak_ctx=peak_ctx, measured_hit=measured_hit
        )
        cached = _score_cache_mod.load_shared_targets(
            models, fingerprint=fingerprint, cache_path=cache_path
        )
        if cached is not None:
            if deny_fn is not None:
                stripped = _strip_denied_channels(cached, deny_fn)
                if stripped is not None and stripped:
                    return stripped
            return cached
    result = _gates_mod.member_targets(
        rows, models, denylist=denylist, measured_hit=measured_hit,
        peak_ctx=peak_ctx, deny_fn=deny_fn,
        recent_multipliers_by_model=recent_multipliers_by_model,
        soft_denied_by_model={m: soft_for(m) for m in models},
        cost_bleed_by_model=bleed_map,
        in_pool_sched_by_model=in_pool_sched_by_model,
    )
    if cache_enabled and fingerprint and result:
        try:
            _score_cache_mod.save_shared_targets(
                result, fingerprint=fingerprint, cache_path=cache_path
            )
        except OSError:
            pass
    return result


def _select_pins(rows: list[dict], models: list[str], *,
                 topk: int | None = None,
                 denylist: dict | None = None,
                 measured_hit=None,
                 peak_ctx: dict | None = None
                 ) -> tuple[dict[str, list[int]], dict[str, list[dict]]]:
    pins: dict[str, list[int]] = {}
    candidates_by_model: dict[str, list[dict]] = {}
    for model in models:
        selection = rank_pin_candidates(rows, model, topk=topk,
                                        denylist=denylist,
                                        measured_hit=measured_hit,
                                        peak_ctx=peak_ctx)
        pins[model] = list(selection["pins"])
        candidates_by_model[model] = selection["candidates"]
    return pins, candidates_by_model


def _ideal_pins(rows: list[dict], models: list[str], *,
                topk: int | None = None,
                denylist: dict | None = None,
                measured_hit=None,
                peak_ctx: dict | None = None) -> dict[str, list[int]]:
    pins, _candidates = _select_pins(rows, models, topk=topk, denylist=denylist,
                                     measured_hit=measured_hit, peak_ctx=peak_ctx)
    return pins


def reconcile_plan(models: list[str], subs_by_model: dict[str, list[dict]],
                   *, targets_by_model: dict[str, dict] | None = None,
                   candidates_by_model: dict[str, list[dict]] | None = None,
                   gates_by_model: dict[str, dict] | None = None,
                   calibrations_by_model: dict[str, dict] | None = None,
                   stale_gates: bool = False,
                   stale_by_model: dict[str, str] | None = None,
                   snapshot_ts_by_model: dict[str, float] | None = None,
                   quick_fix: bool = False,
                   lazy_pool: bool = False,
                   min_keep: int | None = None,
                   allow_remove: bool | None = None,
                   replace_gain: float = DEFAULT_REPLACE_GAIN
                   ) -> dict[str, dict]:
    """逐模型「严格门槛 config + 目标成员集合」vs live 的动作清单（纯函数，plan/apply 共用）。

    2026-11-23 手动成员模式（A6API_MANUAL_ROUTE_PLAN）：
      · config 目标 = `desired_config`（池门槛恒 `STRICT_POOL_GATES`：auto=true /
        min_ratio="0" / max_ratio=0.001 / bps=8000，2026-11-27 决议 A3；不与诊断派生
        门槛联动，同一份证据不会在不同轮写出不同 config）。
        `derive_pool_gates` 派生门槛与候选倍率证据**已退出写面**（参数保留仅为兼容）。
      · 成员目标 = `targets_by_model[model]`（本轮选池结果，`members` **保序**=
        综合分升序；adds 按这个顺序取，绝不按 channel_id 重排）。缺省 = 当前在册
        成员（守卫 L1 等「只做 config 收敛」的兼容路径，绝不产生删光计划）。
      · 动作顺序固定 add → remove（apply 必须先读回新增成员可调度，才允许删）。
      · 替换判据：淘汰按**最差综合分**优先；新候选须优于待删成员 `replace_gain`
        （默认 10%）才配对删除，一个 add 只顶一条 remove；分数未知的成员保留。
      · 模式判定走 `pool_preview.pool_mode`（不看 auto_pool_enabled）：unknown →
        blocked，零动作零写；auto（迁移期遗留）→ 只收敛 config，不删成员。
      · 反向保护：`removable[cid] is True`（平台侧明确不满足极严门）可直接删；无证据
        的成员不因「不在 target 里」被删。
      · 池底：删后必须仍留 `min_keep`(=MEMBER_MIN=2) 条可调度成员，否则不删。
      · 证据新鲜度（Main 复核 2026-11-23）：`stale_by_model[model]` 非空 = 该模型
        价目/成功率/缓存证据缺失或过期（含逐行 observed_at 缺失）→ **常规**成员写
        （add/remove）暂停并在 entry["evidence"] 外显；`quick_fix=True`（已确认的渠道
        硬失败/池空）允许照常补位。config 收敛不受影响（写的是政策常量，不是证据）。
    entry 形状：
      {"mode", "actions", "subscription_count", "config_overrides", "members",
       "target", "evidence", "blocked", "reconciled"}。
    """
    targets_by_model = targets_by_model or {}
    stale_by_model = dict(stale_by_model or {})
    if stale_gates:  # 兼容：全局 stale 视为所有模型都 stale
        for model in models:
            stale_by_model.setdefault(model, "snapshot_stale")
    min_keep_explicit = None if min_keep is None else int(min_keep)
    base_min_keep = pool_preview.MEMBER_MIN if min_keep_explicit is None else min_keep_explicit
    plan: dict[str, dict] = {}
    for model in models:
        subs = subs_by_model.get(model, [])
        entry: dict = {"mode": UNKNOWN_MODE, "actions": [],
                       "subscription_count": len(subs),
                       "config_overrides": dict(model_overrides(model)),
                       "members": {"current": [], "removed": [], "schedulable": [],
                                   "defects": []},
                       "target": {"members": [], "source": None, "degraded": False,
                                  "width": 0, "declared": False},
                       "evidence": {"stale": False, "note": None},
                       "blocked": None, "reconciled": False}
        if not subs:
            # 无订阅：按严格门槛 + 目标成员创建（目标可为空，后续由 PATCH 补位）。
            spec = targets_by_model.get(model) or {}
            target_ids = list(dict.fromkeys(
                int(c) for c in (spec.get("members") or [])))
            entry["mode"] = MANUAL_MODE
            entry["target"] = {"members": target_ids,
                               "source": spec.get("source") or "strict",
                               "degraded": bool(spec.get("degraded")),
                               "width": len(target_ids), "declared": True}
            entry["actions"].append({"op": "create", "config": "strict",
                                     "channels": [{"channel_id": cid}
                                                  for cid in target_ids]})
            plan[model] = entry
            continue
        ordered = sorted(subs, key=lambda item: int(item.get("id") or 0))
        sub = pool_preview.canonical_subscription(subs) or ordered[0]
        if len(ordered) > 1:
            entry["duplicate_subscriptions"] = len(ordered)
            entry["actions"].append({"op": "note", "detail": (
                f"存在 {len(ordered)} 个 subscription，canonical=min(id)="
                f"{sub.get('id')}；成员写只作用于 canonical 订阅")})
        mode = _pool_mode(sub)
        entry["mode"] = mode
        current = _member_ids(sub)
        defects = _member_defects(sub)
        sched = _schedulable_member_ids(sub)
        dead_members = _pool_ops_mod._dead_member_ids(sub)
        cooling_members = _pool_ops_mod._cooling_member_ids(sub)
        cooling_set = set(cooling_members)
        healthy_sched_members = (
            [c for c in sched if c not in cooling_set]
            if sched is not None else None
        )
        entry["members"] = {
            "current": list(current or []),
            "removed": _historical_member_ids(sub),
            "schedulable": list(sched or []),
            "healthy_schedulable": list(healthy_sched_members or []),
            "dead": list(dead_members),
            "cooling": list(cooling_members),
            "defects": list(defects),
        }
        # 空池口径对齐 doctor（2026-11-29）：auto 模式的有效池是平台命中集
        # `auto_pool_preview.matched_count`，channels 只是附加/固定项——手动成员非空
        # 不代表池可用，平台会回落最便宜固定成员（5565 事故）。这里只上报+旁路注明，
        # 不自动写：seed 恢复仍由 doctor --fix / 运维决策触发（写路径见 KNOWN_ISSUES）。
        auto_matched = (
            pool_preview.observed_matched(sub) if mode == AUTO_MODE else None
        )
        entry["pool_auto_matched"] = auto_matched
        entry["pool_auto_empty"] = auto_matched is not None and auto_matched < 1
        if entry["pool_auto_empty"]:
            if len(sched or []) >= int(pool_preview.MEMBER_MIN):
                detail = ("[FIXED-POOL] auto 池 matched=0，固定成员 ≥"
                          f"{pool_preview.MEMBER_MIN} 可调度：按固定池运行")
            else:
                detail = ("[POOL-EMPTY] auto 池 matched=0 且固定成员不足池底："
                          "巡检成员质量或走 doctor --fix")
            entry["actions"].append({"op": "note", "detail": detail})
        spec = targets_by_model.get(model)
        scores: dict[int, float] = {}
        raw_ratios: dict[int, float] = {}
        hijackers: set[int] = set()
        hard_unhealthy: set[int] = set()
        soft_unhealthy: set[int] = set()
        evict_bad: set[int] = set()
        anchor_score: float | None = None
        best_score: float | None = None
        if spec is None:
            target_ids = list(current or [])
            entry["target"] = {"members": target_ids, "source": "current",
                               "degraded": False, "width": len(target_ids),
                               "declared": False}
        else:
            # 保序：spec["members"] 是 select_pool 的综合分升序，adds 必须按它取。
            # 过滤实时订阅已标记为失效（下架/用户禁用）或平台熔断冷却的成员，防旧快照复选坏渠道。
            excluded_live = set(dead_members) | cooling_set
            target_ids = [
                cid for cid in dict.fromkeys(int(c) for c in (spec.get("members") or []))
                if cid not in excluded_live
            ]
            scores = {int(k): v for k, v in (spec.get("scores") or {}).items()}
            raw_ratios = {int(k): v for k, v in (spec.get("raw_ratios") or {}).items()}
            hijackers = {int(c) for c in (spec.get("hijackers") or [])}
            hard_unhealthy = {int(c) for c in (spec.get("hard_unhealthy") or [])}
            soft_unhealthy = {int(c) for c in (spec.get("soft_unhealthy") or [])}
            evict_bad = {int(c) for c in (spec.get("evict_bad") or [])}
            anchor_score = _pool_ops_mod._num(spec.get("anchor_score"))
            best_score = _pool_ops_mod._num(spec.get("best_score"))
            entry["target"] = {"members": target_ids,
                               "source": spec.get("source") or "rank",
                               "degraded": bool(spec.get("degraded")),
                               "width": len(target_ids), "declared": True,
                               "cliff_at": spec.get("cliff_at"),
                               "hijackers": sorted(hijackers),
                               "hard_unhealthy": sorted(hard_unhealthy),
                               "soft_unhealthy": sorted(soft_unhealthy),
                               "evict_bad": sorted(evict_bad),
                               "holds": list(spec.get("holds") or []),
                               "degradations": list(spec.get("degradations") or [])}
        # 动态池底：市场仅 1 条非降级优质渠道（其余皆明显劣化）时允许保持 1 条，不硬凑垃圾；
        # 真降级（degraded=True）或无目标成员时维持池底保护、只补位不删。
        if (
            min_keep_explicit is None
            and entry["target"]["declared"]
            and not entry["target"]["degraded"]
            and len(target_ids) == 1
        ):
            eff_min_keep = 1
        else:
            eff_min_keep = base_min_keep
        entry["min_keep"] = eff_min_keep
        stale_note = stale_by_model.get(model)
        if stale_note:
            entry["evidence"] = {"stale": True, "note": stale_note}
        if defects:
            entry["blocked"] = "members_unknown"
            entry["actions"].append({"op": "note", "detail": (
                "成员身份不可判定（" + ", ".join(defects) + "）：本轮零写，不猜")})
            plan[model] = entry
            continue
        if mode == UNKNOWN_MODE:
            entry["blocked"] = "pool_mode_unknown"
            entry["actions"].append({"op": "note", "detail": (
                "池模式不可判定（pool_preview.pool_mode）：本轮零写，不猜")})
            plan[model] = entry
            continue
        cal_map = calibrations_by_model or {}
        live_priority_scores = member_priority_scores(model, sub)
        priority_scores = dict(live_priority_scores)
        for cid, value in scores.items():
            try:
                priority_scores.setdefault(int(cid), float(value))
            except (TypeError, ValueError):
                continue
        priority_members = sorted(set(current or []) | set(target_ids))
        # 2026-12-01 专家团：删除“必须已有 >=2 条 live 优先级”的自举死锁；但优先级
        # 切换按 canary 推进——只对已显式使用 user_priority_desc 的订阅启用，避免
        # 一次部署把所有 price_asc 模型改写成新排序。单成员池同样写 100。
        priority_enabled = sub.get("sort_strategy") == "user_priority_desc"
        use_priorities = (
            priority_enabled
            and bool(priority_members)
            and any(cid in priority_scores for cid in priority_members)
        )
        priorities = (
            _pool_ops_mod.assign_member_priorities(
                priority_members, priority_scores)
            if use_priorities else {}
        )
        entry["priorities"] = priorities
        entry["sort_strategy"] = "user_priority_desc" if use_priorities else None
        # 模式感知目标：manual 池保留 auto=false/空门槛，只写排序与优先级；
        # auto 池继续收敛严格门槛。绝不把 manual 写回 strict auto。
        desired = (
            manual_desired_config(model, sub, use_priorities=use_priorities)
            if mode == MANUAL_MODE
            else desired_config(model, 0, live_sub=sub)
        )
        if use_priorities:
            desired["sort_strategy"] = "user_priority_desc"
        elif priority_enabled:
            # 已有 user_priority_desc 但本轮无可用评分：保留 live 排序，绝不因
            # 证据缺失把它回退成 price_asc（那会静默丢掉统一分顺序）。
            desired["sort_strategy"] = (
                sub.get("sort_strategy") or desired["sort_strategy"]
            )
        entry["desired_config"] = {k: desired[k] for k in CONFIG_FIELDS}
        drift = _config_drift(sub, desired)
        priority_drift = _priority_drift(sub, priorities) if use_priorities else []
        if drift or priority_drift:
            if len(sched or []) < eff_min_keep:
                # 迁移门禁（不是永久 hold）：可调度成员不足时先补位，禁止写空池/
                # 先切模式；manual 与 auto 同一门槛。
                entry["config_write_held"] = True
                entry["actions"].append({
                    "op": "note",
                    "detail": (f"{mode} 订阅当前可调度手动成员 {len(sched or [])} < "
                               f"{eff_min_keep}：先补齐成员再写配置（暂停 update_config）"),
                })
            else:
                switches = {key: desired[key] for key in STRICT_SWITCH_FIELDS}
                if use_priorities:
                    switches["sort_strategy"] = desired["sort_strategy"]
                drift_detail = [
                    {"field": field, "desired": want, "live": got}
                    for field, want, got in drift
                ]
                drift_detail += [
                    {"field": "priority", "channel_id": item["channel_id"],
                     "desired": item["want"], "live": item["live"]}
                    for item in priority_drift
                ]
                action = {
                    "op": "update_config", "sub_id": sub.get("id"),
                    "drift": drift_detail,
                    "switches": switches,
                }
                if priorities:
                    action["priorities"] = priorities
                entry["actions"].append(action)
        target_set = set(target_ids)
        removable: dict[int, bool] = {}
        protected: set[int] = set()
        for member in pool_preview.manual_members(sub):
            if member.channel_id in target_set:
                continue
            if _satisfies_strict_gate(member.raw, sub):
                protected.add(member.channel_id)
            removable[member.channel_id] = _strict_gate_violation(member.raw)
        model_allow_remove = True if allow_remove is None else bool(allow_remove)
        # Strategy-B [FIXED-POOL]（auto 池 matched=0 且固定成员 ≥ eff_min_keep）按固定池运行：
        # 允许 policy_remove 清理已明显落后于全在池目标带的滞留高价成员（仍受 lazy_deadband_keep 与 min_keep 保护）。
        policy_remove = (
            mode == MANUAL_MODE
            or (bool(entry.get("pool_auto_empty")) and len(sched or []) >= eff_min_keep)
        )
        allow_add = True
        if entry["target"]["declared"] and (entry["target"]["degraded"] or len(target_ids) < eff_min_keep):
            model_allow_remove = False
            entry["actions"].append({"op": "note", "detail": (
                f"目标成员 {len(target_ids)} 条 < {eff_min_keep}：只补位不删（degraded）")})
        if stale_note and not quick_fix:
            allow_add = False
            model_allow_remove = False
            entry["actions"].append({"op": "note", "detail": (
                f"证据过期/缺失（{stale_note}）：常规成员写暂停，只做 config 收敛；"
                f"请先 refresh-channels 或确认渠道硬失败后走 --force-recovery")})
        snap_ts = (snapshot_ts_by_model or {}).get(model)
        eff_snap_ts = None if quick_fix else snap_ts
        healthy_sched = [
            c for c in (sched or [])
            if c not in hard_unhealthy and c not in cooling_set and c in scores and c in raw_ratios
        ]
        winner_ok = False
        if healthy_sched and best_score is not None and best_score > 0:
            winner_cid = min(healthy_sched, key=lambda c: (raw_ratios[c], c))
            winner_ok = scores[winner_cid] <= best_score * 1.12
        core_threshold = (
            anchor_score * 1.15
            if (anchor_score is not None and anchor_score > 0) else None
        )
        # 区分「在册可调度容量（防零池删下限）」与「当前真正健康可用容量（触发补位）」：
        # 健康可用数 <= 1（失血裸奔）时触发 needs_floor；同时保留 sched 给 remove 侧
        # 守住 min_keep 底线，绝不在无候选可补时把最后成员删空。
        base_sched = healthy_sched_members if cooling_set else sched
        active_healthy = (
            [c for c in base_sched if c not in hard_unhealthy]
            if base_sched is not None else None
        )
        ops = plan_member_ops(current or [], target_ids, schedulable=sched,
                              healthy_schedulable=active_healthy,
                              removable=removable, protected=protected,
                              hijackers=hijackers,
                              hard_unhealthy=hard_unhealthy,
                              soft_unhealthy=soft_unhealthy,
                              evict_bad=evict_bad,
                              scores=scores,
                              created_at=_pool_ops_mod._member_created_at(sub),
                              removed_at=_pool_ops_mod._member_removed_at(sub),
                              snapshot_ts=eff_snap_ts,
                              min_keep=eff_min_keep,
                              policy_remove=policy_remove,
                              replace_gain=replace_gain,
                              lazy_pool=lazy_pool,
                              winner_ok=winner_ok,
                              core_threshold=core_threshold,
                              allow_add=allow_add,
                              allow_remove=model_allow_remove,
                              dead_members=set(dead_members) if dead_members else None)
        for cid in ops["adds"]:
            entry["actions"].append({"op": "add_member", "sub_id": sub.get("id"),
                                     "channel_id": cid})
        for cid in ops["removes"]:
            action = {"op": "remove_member", "sub_id": sub.get("id"),
                      "channel_id": cid,
                      "why": ops["reasons"].get(cid, "strict_gate_violated")}
            paired = ops["pairs"].get(cid)
            if paired is not None:
                action["paired_with"] = paired
                action["score_gain"] = round(
                    1.0 - scores[paired] / scores[cid], 4) \
                    if scores.get(cid) and scores.get(paired) is not None else None
            entry["actions"].append(action)
        if ops["holds"]:
            entry["member_holds"] = ops["holds"]
        entry["reconciled"] = not any(a.get("op") in ACTIONABLE_OPS
                                      for a in entry["actions"])
        plan[model] = entry
    return plan


def validate_config_overrides(overrides: dict[str, dict] | None = None) -> None:
    """override 注册面校验：未知字段 / 空 override / 非字典显式报错（exit 2 面，
    禁止静默吞掉拼错字段名）。缺省校验当前模块级 MODEL_CONFIG_OVERRIDES。"""
    overrides = MODEL_CONFIG_OVERRIDES if overrides is None else overrides
    if not isinstance(overrides, dict):
        raise LookupError(f"MODEL_CONFIG_OVERRIDES 须为 dict，得到 {type(overrides).__name__}")
    for model, cfg in overrides.items():
        if not isinstance(cfg, dict) or not cfg:
            raise LookupError(
                f"MODEL_CONFIG_OVERRIDES[{model!r}] 须为非空 dict（override 字段→值）")
        unknown = [k for k in cfg if k not in CONFIG_FIELDS]
        if unknown:
            raise LookupError(
                f"MODEL_CONFIG_OVERRIDES[{model!r}] 未知/越界字段 {unknown}；"
                f"白名单: {list(CONFIG_FIELDS)}")


def model_overrides(model: str) -> dict:
    """该模型的 config override（无则空 dict）。"""
    return MODEL_CONFIG_OVERRIDES.get(model) or {}


def desired_config(model: str, token_id: int,
                   *,
                   live_sub: dict | None = None) -> dict:
    """策略 B 严格门槛 + 该模型 override（override 覆盖同名字段）；plan/apply 共用收敛目标。

    - `MODEL_CONFIG_OVERRIDES` 始终按字段优先覆盖。
    - 写面恒 `STRICT_POOL_GATES`（`pool_preview.STRICT_GATE_*` 的同名真源，
      2026-11-27 会诊决议 A3）：市场校准（`calibrate_strict_gate`）降级为 plan
      诊断字段，不再参与写面门槛选择——旧 0.0001/9000 订阅也收敛到裁定门槛
      （自动入池打开）。
    """
    cfg = dict(DESIRED_CONFIG)
    cfg.update(STRICT_POOL_GATES)
    cfg["token_id"] = token_id
    cfg["model_name"] = model
    overrides = model_overrides(model)
    if isinstance(live_sub, dict) and isinstance(live_sub.get("fallback_enabled"), bool):
        cfg["fallback_enabled"] = live_sub["fallback_enabled"]
    # 币种是平台侧账户属性，不是我们的策略：沿用 live，避免整体替换后
    # 读回 USD/CNY 不一致把每轮 apply 误判为失败。
    if isinstance(live_sub, dict) and live_sub.get("ratio_currency"):
        cfg["ratio_currency"] = live_sub["ratio_currency"]
    cfg.update(overrides)
    return cfg


def manual_desired_config(model: str, sub: dict, *,
                          use_priorities: bool) -> dict:
    """显式手动池的收敛目标：保留 manual 模式字段，只改成员/排序/优先级。

    2026-11-28 回归的根因是 `desired_config` 不感知模式，把 manual 池写回
    `auto_pool_enabled=true`。这里固定 ``auto=false / min_ratio=max_ratio="" /
    bps=None``，因此 hourly apply 只会写 ``sort_strategy`` 与优先级，绝不翻转模式。
    """
    cfg = desired_config(model, 0, live_sub=sub)
    cfg.update({
        "auto_pool_enabled": False,
        "min_ratio": "",
        "max_ratio": "",
        "min_cache_hit_rate_bps": None,
    })
    cfg["sort_strategy"] = (
        "user_priority_desc" if use_priorities
        else (sub.get("sort_strategy") or cfg["sort_strategy"])
    )
    return cfg


def member_priority_scores(model: str, sub: dict) -> dict[int, float]:
    """在册成员的统一综合分（价格 × 缓存命中 / 成功率；缺失证据不伪造）。

    成员行来自 live 订阅的 ``effective_price`` + ``market_stats``，与市场快照走同一
    ``rank_candidates``：``eff_cost / success × ttft_factor × tps_factor``。只用于
    排序映射为平台 ``user_priority``，不参与成员准入。
    """
    rows: list[dict] = []
    for raw in sub.get("channels") or []:
        if not isinstance(raw, dict):
            continue
        if raw.get("removed_at") not in (None, 0):
            continue
        cid = raw.get("channel_id")
        if not isinstance(cid, int) or isinstance(cid, bool) or cid < 1:
            continue
        price = raw.get("effective_price") or raw.get("current_price") or {}
        stats = raw.get("market_stats") or {}
        cache_bps = stats.get("cache_hit_rate_24h")
        state = stats.get("cache_hit_state")
        if not state:
            state = "rate" if cache_bps is not None else None
        rows.append({
            "model_name": model,
            "channel_id": cid,
            "pricing_currency": "USD",
            "pricing_unit": "per_1m_tokens",
            "charge_type": price.get("charge_type") or "per_token",
            "input_price_micros": price.get("input_price_micros"),
            "output_price_micros": price.get("output_price_micros"),
            "cache_read_price_micros": price.get("cache_read_price_micros"),
            "cache_write_price_micros": price.get("cache_write_price_micros"),
            "cache_hit_state": state,
            "cache_hit_rate_24h": cache_bps,
            "recent_success_rate": (
                raw.get("recent_success_rate")
                if raw.get("recent_success_rate") is not None
                else stats.get("recent_success_rate")
            ),
            "success_rate_24h": (
                raw.get("success_rate_24h")
                if raw.get("success_rate_24h") is not None
                else stats.get("success_rate_24h")
            ),
            "sample_count": (
                raw.get("sample_count")
                if raw.get("sample_count") is not None
                else stats.get("sample_count")
            ),
            "calls_24h": (
                raw.get("calls_24h")
                if raw.get("calls_24h") is not None
                else stats.get("calls_24h")
            ),
            "success_buckets": (
                raw.get("success_buckets")
                if raw.get("success_buckets") is not None
                else stats.get("success_buckets")
            ),
            "circuit_status": raw.get("circuit_status"),
            "cooldown_status": raw.get("cooldown_status"),
        })
    if not rows:
        return {}
    ranked = rank_candidates(rows, baseline=None)
    return {
        cand.channel_id: float(cand.score)
        for cand in ranked
        if cand.eligible and math.isfinite(cand.score)
    }


def _priority_drift(sub: dict, priorities: dict[int, int]) -> list[dict]:
    live = {
        member.channel_id: member.priority
        for member in pool_preview.manual_members(sub)
    }
    return [
        {"channel_id": cid, "want": want, "live": live.get(cid)}
        for cid, want in sorted(priorities.items())
        if live.get(cid) != want
    ]


def load_model_ids(path: Path = MODELS_YML, provider: str = PROVIDER) -> list[str]:
    """models.yml provider <provider> 的 models[].id（yaml_compat 解析）。"""
    data = yaml_load(path.read_text(encoding="utf-8"))
    prov = (data.get("providers") or {}).get(provider)
    if not isinstance(prov, dict):
        raise LookupError(f"models.yml 里没有 provider {provider!r}")
    models = prov.get("models")
    if not isinstance(models, list) or not models:
        raise LookupError(f"provider {provider!r} 没有可用的 models 列表")
    ids = [m.get("id") for m in models if isinstance(m, dict) and m.get("id")]
    if not ids:
        raise LookupError(f"provider {provider!r} 的 models 均缺 id")
    return ids


#: 平台伪池对象：`/api/subscriptions` 里存在 `model_name` 字面 "auto" 的条目
#: （2026-11-29 会诊 R5；state.json 实证 `model_modes['auto']='manual'`）。它不是
#: models.yml 里我们的模型，治理清单入口一律剔除：对它建池/写 config 等于给一个
#: 不存在的模型写路由此——且旧链路会把 "auto" 塞进 `apply --models` 直接 exit 2，
#: 把整轮成员写打成 error。
PSEUDO_MODEL_NAMES = frozenset({"auto"})


def scope_models() -> list[str]:
    """候选模型集 = **我们的** A6API 模型（`scripts.libs.a6api_scope.our_models`）。

    与 load_model_ids() 同一真源（profiles/omp/models.yml 的 provider A6API），但口径
    收紧：去空 id、保序、去重（models.yml 里手工加的空/重复条目不算候选，否则 plan 会
    对空模型名发订阅请求）。models.yml 缺失/损坏由 a6api_scope 抛 RuntimeError——
    fail-loud，绝不静默退化成空集（空集会让 plan「巡检 0 个模型」还报成功）。
    传 MODELS_YML（模块常量）而非让 lib 用自己的默认路径：仓库只有一份真源路径，
    测试也只需 monkeypatch 这一个常量。
    """
    return a6api_scope.our_models(MODELS_YML)


def resolve_models(args: argparse.Namespace) -> list[str]:
    """本轮巡检的模型集：默认我们的模型；`--models` 收窄；`--all-models` 回旧口径。

    · 默认 → scope_models()（= a6api_scope.our_models，去空/保序/去重）；
    · `--models a,b` → 收窄到给定子集，**必须先在该集合里**（拼错/越界显式 exit 2，
      绝不静默巡检 0 个模型）；
    · `--all-models` → 旧全量行为 load_model_ids()（models.yml A6API 原始 models[].id，
      空 id 由 load_model_ids 过滤、但不去重），供对照/排障复现历史输出。
    · 平台伪池对象 `PSEUDO_MODEL_NAMES`（字面 "auto"）在任何口径下都不进治理清单；
      `--models auto` 显式报错（不静默巡检 0 个模型，也不给伪对象建池）。
    """
    all_models = bool(getattr(args, "all_models", False))
    active_only = bool(getattr(args, "active_only", False))
    if active_only and not all_models and not args.models:
        active, _inactive, _meta = a6api_scope.active_models(MODELS_YML)
        return [m for m in active if m not in PSEUDO_MODEL_NAMES]
    ids = load_model_ids() if all_models else scope_models()
    ids = [m for m in ids if m not in PSEUDO_MODEL_NAMES]
    if args.models:
        wanted = [m.strip() for m in args.models.split(",") if m.strip()]
        pseudo = [m for m in wanted if m in PSEUDO_MODEL_NAMES]
        if pseudo:
            raise LookupError(
                f"--models 含平台伪池对象 {pseudo}（model_name 字面 "
                f"{sorted(PSEUDO_MODEL_NAMES)}）：不是我们的模型，不建池/不写配置")
        unknown = [m for m in wanted if m not in ids]
        if unknown:
            source = "models.yml 全量清单（--all-models）" if all_models \
                else "我们的模型清单（models.yml A6API，a6api_scope.our_models）"
            raise LookupError(
                f"--models 不在{source}里: {unknown}；可用: {ids}")
        return wanted
    return ids


def _fmt_config_override(entry: dict) -> str:
    """plan/apply 输出的 [override: field=value ...] 标注（无 override 返回空串）。"""
    cfg = entry.get("config_overrides") or {}
    if not cfg:
        return ""
    return " [override: " + ", ".join(f"{k}={v!r}" for k, v in cfg.items()) + "]"


def _fmt_action(a: dict) -> str:
    op = a["op"]
    if op == "create":
        chans = [c.get("channel_id") for c in a.get("channels") or []]
        suffix = f" channels={chans}" if chans else ""
        return f"create subscription（严格门槛{suffix}）"
    if op == "update_config":
        parts = [f"{d['field']}: {d['live']!r} → {d['desired']!r}" for d in a["drift"]]
        return f"update config sub={a['sub_id']} [{'; '.join(parts)}]"
    if op == "add_member":
        return f"add member {a['channel_id']} sub={a['sub_id']}"
    if op == "remove_member":
        return f"remove member {a['channel_id']} sub={a['sub_id']}"
    if op == "note":
        return f"note: {a['detail']}"
    return json.dumps(a, ensure_ascii=False)


def _print_snapshot_header(rows: list[dict], path: "str | Path") -> float | None:
    """plan/apply 共用快照行（F13 龄期门：>SNAPSHOT_STALE_HOURS 标 stale，不自动刷新）。"""
    age = snapshot_age_hours(path)
    print(f"渠道快照 {len(rows)} 行（{path}），"
          f"snapshot_age_h={'unknown' if age is None else f'{age:.1f}'}")
    if age is None:
        print("  ⚠ 快照龄期未知（文件不可 stat）：价格/可用性证据可能已过期")
    elif age > SNAPSHOT_STALE_HOURS:
        print(f"  ⚠ snapshot stale：龄期 {age:.1f}h > {SNAPSHOT_STALE_HOURS:g}h"
              "（只告警不自动刷新——需要时手动 refresh-channels 覆盖归档快照）")
    return age


def _print_measured_hits(report: dict) -> None:
    """plan/apply/refresh-channels 共用：实测命中证据一览（无证据就明说，不静默换口径）。

    只打印证据构成了什么（组数/每模型渠道 n 与 hit）与 skipped 计数，不改任何决策；
    决策面在 `_measured_hit`（有证据用实测，没有沿用声明命中/未知=0）。
    """
    groups = report.get("groups") or []
    hits = report.get("hits") or {}
    used = sum(len(scoped) for scoped in hits.values())
    window_h = (report.get("window_s") or 0) / 3600.0
    head = (f"实测命中证据（本地事件账本，窗口 {window_h:g}h，样本门 "
            f"{report.get('min_events')}，协议 {report.get('protocol')}，"
            f"账本事件 {report.get('events')}）")
    if not groups:
        print(f"{head}：无可用分组（排序/停页沿用声明命中/未知=0）")
    else:
        print(f"{head}：可用组 {used}/{len(groups)}")
        for group in groups[:8]:
            hit = group.get("hit")
            shown = (f"{hit * 100:.1f}%" if hit is not None
                     else f"未知（{group.get('why')}）")
            print(f"  - {group.get('model')} #{group.get('channel_id')} "
                  f"n={group.get('events')} hit={shown}")
        if len(groups) > 8:
            print(f"  - …其余 {len(groups) - 8} 组（明细见事件账本）")
    skipped = report.get("skipped") or {}
    dropped = {key: value for key, value in skipped.items() if value}
    if dropped:
        print("  未上账证据: " + ", ".join(f"{k}={v}" for k, v in sorted(dropped.items())))
    for note in report.get("notes") or ():
        print(f"  ⚠ {note}")


def _measured_for_command(args: argparse.Namespace, models: list[str]) -> dict:
    """命令层取实测命中证据；`--no-measured-hits` 显式回到「只用声明命中」的复现口径。"""
    if getattr(args, "no_measured_hits", False):
        empty = measured_hit_evidence([])
        empty.update({"notes": ["--no-measured-hits：跳过本地账本实测命中回填"],
                      "events": 0, "since_ts": None, "window_s": 0.0})
        return empty
    return load_measured_hits(models)


def scope_report(models: list[str], subs_by_model: dict[str, list[dict]],
                 *, registry: list[str] | None = None) -> dict:
    """本轮巡检范围（plan 的 machine-readable 头行；只读，不写平台）。

    `models` = 本轮候选模型集（`--models`/`--all-models` 生效后的集合）；
    `foreign_subscriptions` = live 有订阅、但模型不在 models.yml 我们清单里的条目
    （摘牌残留/别人的模型，F14）——判定**恒对 models.yml 全清单**（registry），
    `--models` 收窄不得把自家订阅误报成外来；
    `unmanaged_channels` = 这些外来订阅上固定的渠道 id 去重数。我们不接管外来订阅
    （不 PATCH、不 unpin、不删），只把它数出来让 operator 看见「平台上有多少渠道在
    我们的管理面之外」。

    registry 缺省 = load_model_ids()（models.yml A6API 全清单）；显式传入适用于
    纯函数测试与调用方已有清单的场景。model_name 为空的订阅不参与外来判定
    （没有模型身份就无法判归属）。
    """
    registry = load_model_ids() if registry is None else list(registry)
    foreign: list[dict] = []
    unmanaged: set[int] = set()
    for model in sorted((m for m in subs_by_model if m), key=str):
        if a6api_scope.is_ours(model, registry):
            continue
        for sub in subs_by_model.get(model) or []:
            foreign.append({"subscription_id": sub.get("id"), "model": model})
            ids = _member_ids(sub)
            unmanaged.update(ids or [])  # 成员面不可判定 → 不计数（未知不当 0）
    return {"models": list(models),
            "foreign_subscriptions": foreign,
            "unmanaged_channels": len(unmanaged)}


def scope_findings(models: list[str], subs_by_model: dict[str, list[dict]]) -> list[dict]:
    """我方订阅的成员/策略自检（**findings 不是 error**：不改退出码、不阻断 apply）。

    逐 (model, sub) 两查，只看 `models` 里的模型（外来订阅不在我们的管理面，由
    scope_report 单独外显）：
      · 池策略字段齐全（SCOPE_POOL_FIELDS：sort_strategy / min_cache_hit_rate_bps /
        max_ratio）。**null 地板不是缺失**：`auto_pool_enabled=false` 时官方契约要求
        `min_ratio/max_ratio` 空串、`min_cache_hit_rate_bps=null`，这正是合法手动形态。
        所以只把「键不存在」或「与模式矛盾的空值」报为 pool_field_missing。
      · 成员面完整性：`channel_id`/`removed_at` 不可读 → member_unknown（成员数未知，
        破坏性写入必须停）。成员**不再**当 pin：固定渠道是 marketplace pin 的另一套
        记录，由 `audit_pins` 单独审计。
    同一订阅可同时出两条 finding（缺字段 + 成员面不可判定是两个独立缺陷）。
    """
    out: list[dict] = []
    for model in models:
        for sub in subs_by_model.get(model) or []:
            manual = (sub.get("auto_pool_enabled") is False
                      or _pool_mode(sub) == MANUAL_MODE)
            missing: list[str] = []
            for field in SCOPE_POOL_FIELDS:
                if field not in sub:
                    missing.append(field)
                elif sub.get(field) is None and not (
                        field == "min_cache_hit_rate_bps" and manual):
                    missing.append(field)
            if missing:
                out.append({"code": FINDING_POOL_FIELD, "status": FINDINGS_STATUS,
                            "model": model, "subscription_id": sub.get("id"),
                            "fields": missing,
                            "detail": "池策略字段缺失: " + ", ".join(missing)})
            defects = _member_defects(sub)
            if defects:
                out.append({"code": FINDING_MEMBER_UNKNOWN, "status": FINDINGS_STATUS,
                            "model": model, "subscription_id": sub.get("id"),
                            "defects": defects,
                            "detail": "成员身份不可判定（本轮禁写）: "
                                      + ", ".join(defects)})
    return out


def snapshot_ts_by_model(rows: list[dict]) -> dict[str, float]:
    """每模型快照的**最旧**观测时刻（plan/apply 同一因果新鲜度口径）。

    取 min 而不是 max：只要快照里有一行比平台 removed_at 旧，就不能用这份快照
    推翻平台刚写入的删除。plan 不传它时会误报「重新加入刚删掉的成员」。
    """
    out: dict[str, float] = {}
    for row in rows:
        if not isinstance(row, dict):
            continue
        model = row.get("model_name")
        if not model:
            continue
        obs_ts = _pool_ops_mod._epoch_of(row.get("observed_at"))
        if obs_ts is not None and obs_ts > 0:
            prev = out.get(model)
            out[model] = obs_ts if prev is None else min(prev, obs_ts)
    return out


def plan_report(models: list[str], subs_by_model: dict[str, list[dict]],
                *, targets_by_model: dict[str, dict] | None = None,
                candidates_by_model: dict[str, list[dict]] | None = None,
                gates_by_model: dict[str, dict] | None = None,
                calibrations_by_model: dict[str, dict] | None = None,
                stale_gates: bool = False,
                stale_by_model: dict[str, str] | None = None,
                snapshot_ts_by_model: dict[str, float] | None = None,
                quick_fix: bool = False,
                lazy_pool: bool = False,
                replace_gain: float = DEFAULT_REPLACE_GAIN,
                ) -> dict:
    """plan 的完整结果（打印面与机器可读面同一份数据，绝不各算一套）。

    {"scope": scope_report(...), "findings": scope_findings(...),
     "reconcile": reconcile_plan(...)}——reconcile 段是逐模型动作清单（键见
    `reconcile_plan`），scope/findings 是本轮巡检范围与自检结果。targets_by_model
    缺省时 reconcile 按「当前成员」收敛（只比 config，不删成员）。`stale_by_model`
    / `quick_fix` / `lazy_pool` / `replace_gain` 与 apply
    **同一份**语义（plan 展示的差集就是 apply 会执行的那份，不另算一套）。
    """
    return {"scope": scope_report(models, subs_by_model),
            "findings": scope_findings(models, subs_by_model),
            "reconcile": reconcile_plan(models, subs_by_model,
                                        targets_by_model=targets_by_model,
                                        candidates_by_model=candidates_by_model,
                                        gates_by_model=gates_by_model,
                                        calibrations_by_model=calibrations_by_model,
                                        stale_gates=bool(stale_gates),
                                        stale_by_model=stale_by_model,
                                        snapshot_ts_by_model=snapshot_ts_by_model,
                                        quick_fix=bool(quick_fix),
                                        lazy_pool=bool(lazy_pool),
                                        replace_gain=replace_gain)}


def evaluate_pool_inputs(rows: list[dict], models: list[str], *,
                         denylist: dict | None = None, measured_hit=None,
                         peak_ctx: dict | None = None,
                         force_recovery: bool = False) -> tuple[dict, dict]:
    """plan/apply **唯一**的判读入口：同一份快照/命中/峰谷 → (只读建议, 动态门槛)。

    两个命令都只走这一条路（同一个快照行、同一份实测命中、同一个 peak_ctx），所以
    「plan 判读用的门槛」与「apply 写回用的门槛」是**同一个计算结果**——派生输入只要
    有一处不同，apply 就会写回与 plan 判读不一致的 config（翻烧饼）。
    两面都只读：建议绝不写平台；门槛只经 desired_config 进入池策略写入面。
    """
    suggested, _candidates = _select_pins(rows, models, denylist=denylist,
                                          measured_hit=measured_hit, peak_ctx=peak_ctx)
    gates: dict[str, dict] = {}
    for model in models:
        gate = derive_pool_gates(rows, model, measured_hit=measured_hit,
                                 peak_ctx=peak_ctx, force_recovery=force_recovery)
        if gate:
            gates[model] = gate
    return suggested, gates


def _fmt_gate(gate: dict) -> str:
    """动态池门槛的单行判读文本（plan/apply 逐字共用，避免两个命令各写一套）。"""
    if "candidates" not in gate:
        return (f"平台池门槛：max_ratio={gate.get('max_ratio')} "
                f"min_cache_hit_rate_bps={gate.get('min_cache_hit_rate_bps')}")
    text = (f"动态池门槛：max_ratio={gate['max_ratio']} "
            f"min_cache_hit_rate_bps={gate['min_cache_hit_rate_bps']} "
            f"（候选 {gate['candidates']} → 合格 {gate['count']} 条，目标 "
            f"{POOL_TARGET_MIN}–{POOL_TARGET_MAX}")
    if "mean_ttft_ms" in gate:
        text += f"，均 p50_ttft={gate['mean_ttft_ms']:g}ms"
    if gate.get("peak_priced"):
        text += "；峰谷价按 24h 最坏倍率计入"
    if gate.get("recovery"):
        prev = gate.get("recovery_from") or {}
        widened = "（收带也放宽）" if gate.get("recovery_widened_ratio") else "（仅降缓存地板）"
        text += (f"；⚠ 零池兜底放宽{widened}：原 max_ratio={prev.get('max_ratio')} "
                 f"min_cache_hit_rate_bps={prev.get('min_cache_hit_rate_bps')}")
    return text + "）"


def _print_scope(report: dict) -> None:
    """plan 头部的范围/自检输出（外来订阅与 findings；只提示，不自动处置）。"""
    scope = report["scope"]
    findings = report["findings"]
    print(f"scope：候选模型 {len(scope['models'])} 个；"
          f"外来订阅 {len(scope['foreign_subscriptions'])} 个（models.yml 未登记）；"
          f"其成员渠道 {scope['unmanaged_channels']} 个（不接管）")
    if scope["foreign_subscriptions"]:
        detail = ", ".join(f"{f['model']}（sub id={f['subscription_id']}）"
                           for f in scope["foreign_subscriptions"])
        print(f"⚠ 已摘牌：live 仍有 {len(scope['foreign_subscriptions'])} 个"
              f" models.yml 未登记的订阅 —— {detail}")
        print("  本工具不接管这些 subscription（plan 只提示，不自动删）。"
              "确认后人工清理：控制台删除，或后续显式清理命令（尚未实现，勿假定可用）。")
    if findings:
        print(f"findings {len(findings)} 条（非 error，不阻断收敛判定）:")
        for f in findings:
            print(f"  - [{f['code']}] model={f['model']} sub={f['subscription_id']}"
                  f" {f['detail']}")
    else:
        print("findings 0 条（我方订阅池策略字段齐全，成员面可判定）")


def _current_peak_ctx(now_ts: float | None = None) -> dict:
    """加载本机峰谷画像并附带打分时刻 now/hour（画像缺失时优雅降级为 profile=None）。"""
    ts = time.time() if now_ts is None else float(now_ts)
    try:
        prof = load_peak_profile()
    except Exception:  # noqa: BLE001
        prof = None
    return {"profile": prof, "hour": int(ts + 8 * 3600) % 86400 // 3600, "now": ts}


def cmd_plan(args: argparse.Namespace) -> int:
    auth = resolve_account_auth(getattr(args, "account", None))
    sess, uid = auth.token, auth.uid
    token_name = resolve_token_name(args, auth)
    with _account_context(auth):
        models = resolve_models(args)
        if getattr(args, "active_only", False) and not models:
            print("A6API plan（--active-only）：窗口内无活跃 A6API 模型，跳过巡检（零请求）")
            return 0
        from .. import peer_sync as _peer_sync
        peer_frame = _peer_sync.load_peer_frame()
        rows = load_channels(_read_channels_path(args.channels))
        rows, _adopted_snaps = _peer_sync.merge_fresher_peer_channels(rows, models=models)
        measured = merge_peer_measured_hits(_measured_for_command(args, models), models, peer_frame=peer_frame)
        peak_ctx = _current_peak_ctx()
        evaluate_pool_inputs(rows, models, denylist=None, measured_hit=measured, peak_ctx=peak_ctx)
        mtok = getattr(auth, "model_token", "") or ""
        token_id = (
            find_token_id(args.base, sess, uid, token_name, model_token=mtok)
            if mtok
            else find_token_id(args.base, sess, uid, token_name)
        )
        subs = fetch_subscriptions(args.base, sess, uid, token_id)
        subs_by_model: dict[str, list[dict]] = {}
        for sub in subs:
            subs_by_model.setdefault(sub.get("model_name"), []).append(sub)
        # plan 与 apply 同源：先用订阅在册成员的实时 market_stats 覆盖快照，
        # 并使用同一帧 peer_frame 合并他机证据与池宽护栏。
        live_rows = _pool_ops_mod.overlay_live_member_stats(rows, subs_by_model)
        suggested, display_gates = evaluate_pool_inputs(
            live_rows, models, denylist=None, measured_hit=measured, peak_ctx=peak_ctx)
        perf_evidence = recent_perf_evidence()
        hard_denied_by_model, overcharge_denied, slow_denied, soft_denied_by_model = resolve_peer_guarded_exclusions(
            live_rows, models, perf_evidence=perf_evidence, measured_hit=measured, peer_frame=peer_frame,
        )
        excluded_bleed_peers = {
            m: (
                hard_denied_by_model[m]
                | set(overcharge_denied.get(m) or ())
                | set(slow_denied.get(m) or ())
            )
            for m in models
        }
        in_pool_sched_by_model: dict[str, set[int]] = {}
        for m, m_subs in subs_by_model.items():
            if not m_subs:
                continue
            sub0 = pool_preview.canonical_subscription(m_subs) or m_subs[0]
            in_pool_sched_by_model[m] = (
                set(_pool_ops_mod._schedulable_member_ids(sub0) or ())
                - set(_pool_ops_mod._cooling_member_ids(sub0))
            )
        cost_bleed = _pool_ops_mod.detect_cost_bleed_channels(
            _pool_ops_mod.load_a6api_charge_rows(), live_rows, subs_by_model,
            excluded_peers_by_model=excluded_bleed_peers,
        )
        targets = member_targets(
            live_rows, models, denylist=None, measured_hit=measured,
            peak_ctx=peak_ctx,
            recent_multipliers_by_model=recent_multipliers_by_model(
                models, evidence=perf_evidence, peer_frame=peer_frame),
            overcharge_denied_by_model=overcharge_denied,
            slow_denied_by_model=slow_denied,
            cost_bleed_by_model=cost_bleed,
            in_pool_sched_by_model=in_pool_sched_by_model,
            hard_denied_by_model=hard_denied_by_model,
            soft_denied_by_model=soft_denied_by_model,
            peer_frame=peer_frame,
        )
        allow_create = bool(getattr(args, "allow_create", False))
        quick_fix = bool(getattr(args, "force_recovery", False))
        demand_window = int(getattr(args, "demand_window", 0) or 0)
        is_lazy = not (quick_fix or demand_window <= 0)
        replace_gain = (
            DEFAULT_REPLACE_GAIN
            if not is_lazy
            else _pool_ops_mod.STATELESS_REPLACE_GAIN
        )
        stale_by_model = model_evidence_notes(rows, models)
        if stale_by_model:
            stale_summary = ", ".join(f"{m}:{note}" for m, note in sorted(stale_by_model.items()))
            print(f"  ⚠ 报价证据不足（{stale_summary}）：证据缺失/过期的模型暂停常规"
                  f"成员写；不伪造观测时间，也不把「未知」当成「不合格」去删成员",
                  file=sys.stderr)
        calibrations = {m: calibrate_strict_gate(rows, m) for m in models}
        report = plan_report(models, subs_by_model, targets_by_model=targets,
                             calibrations_by_model=calibrations,
                             stale_by_model=stale_by_model,
                             snapshot_ts_by_model=None if not is_lazy else snapshot_ts_by_model(rows),
                             quick_fix=quick_fix,
                             lazy_pool=is_lazy,
                             replace_gain=replace_gain)
        plan = report["reconcile"]
        for model in models:
            if model not in subs_by_model and not allow_create:
                entry = plan[model]
                entry["actions"] = [a for a in entry["actions"] if a.get("op") != "create"]
                entry["reconciled"] = not entry["actions"]

        print(f"token_id={token_id}（name={token_name}）模型 {len(models)} 个")
        _print_snapshot_header(rows, args.channels)
        _print_measured_hits(measured)
        _print_scope(report)
        gates = STRICT_POOL_GATES
        print(f"写面：严格门槛 config（auto_pool_enabled={gates['auto_pool_enabled']} / "
              f"min_ratio={gates['min_ratio']} / max_ratio={gates['max_ratio']} / "
              f"bps={gates['min_cache_hit_rate_bps']}；STRICT_POOL_GATES 单一真源）"
              "+ 目标成员集合（先加后删，删后 ≥2 可调度）")
        for model in models:
            entry = plan[model]
            print(f"\n[{model}]{_fmt_config_override(entry)} mode={entry['mode']} "
                  f"live_subs={entry['subscription_count']}")
            g = display_gates.get(model)
            if g:
                print(f"  {_fmt_gate(g)}（诊断：派生门槛不写平台）")
            if entry.get("evidence", {}).get("stale"):
                print(f"  ⚠ 证据过期/缺失（{entry['evidence']['note']}）："
                      f"本轮常规成员写暂停（不猜、不伪造观测时刻）")
            target = entry.get("target") or {}
            print(f"  目标成员（{target.get('source')}，{target.get('width')} 条）："
                  f"{target.get('members')}")
            if target.get("degraded"):
                print(f"  ⚠ 目标池降级：{'；'.join(target.get('degradations') or []) or '候选不足'}"
                      f"（只补位不删）")
            if entry.get("members", {}).get("current"):
                print(f"  当前成员：{entry['members']['current']}"
                      f" 可调度：{entry['members']['schedulable']}")
            if entry.get("members", {}).get("removed"):
                print(f"  removed_at 历史（不算成员、绝不回传）：{entry['members']['removed']}")
            if entry.get("member_holds"):
                print(f"  保留（反向保护/池底）：{entry['member_holds']}")
            want = suggested.get(model) or []
            if want:
                print(f"  建议渠道（只读，不写平台）：{want}")
            else:
                print("  建议渠道（只读）：无合格候选（快照无行/成功率不足/名单门拦截）")
            if model not in subs_by_model and not allow_create:
                print("  ! needs_provisioning：共享 token 下不自动创建，需显式 seed/--allow-create")
                continue
            if entry.get("blocked"):
                print(f"  ! blocked:{entry['blocked']}（只报告，零写）")
            elif entry["reconciled"] and not (
                    entry.get("evidence", {}).get("stale") or target.get("degraded")):
                suffix = " + config override" if entry["config_overrides"] else ""
                print(f"  ✓ 已收敛（严格门槛 config{suffix} + 目标成员集合）")
            elif entry["reconciled"]:
                # 动作清单为空 ≠ 达到目标：证据过期或目标池降级时这只是「本轮不动」。
                print("  · 无本轮动作，但**未收敛**："
                      + ("证据过期/缺失" if entry.get("evidence", {}).get("stale")
                         else "目标池降级（候选不足）")
                      + "，留待有证据的周期")
            for a in entry["actions"]:
                print(f"  - {_fmt_action(a)}")
        # 退出码：plan 读成功即 0，drift 只看输出面（峰谷感知开关已移除 2026-11-27，
        # 进面恒按当前价判定）。scope/findings 段恒不改退出码（findings ≠ error）。
        return 0


def writes_needed(entry: dict) -> bool:
    """该模型本轮是否真有写请求（`ACTIONABLE_OPS`）。"""
    return any(isinstance(a, dict) and a.get("op") in ACTIONABLE_OPS
               for a in (entry.get("actions") or ()))


DEMAND_WINDOW_DEFAULT = 30 * 60
# apply 的模型级并发：各模型的读前校验/写/读回互不依赖；外层 `_WriteLock`
# 仍覆盖整轮 apply（进程级 flock），用于挡住守卫/其它 CLI，不把跨模型写并行化到
# 其它进程。8 是本机平台写请求的安全上限；默认 4 足以把多模型 GET/PUT 的墙钟压下来。
DEFAULT_APPLY_WORKERS = 4
MAX_APPLY_WORKERS = 8


def _apply_workers(value: str) -> int:
    try:
        n = int(value)
    except (TypeError, ValueError):
        raise argparse.ArgumentTypeError(f"workers 必须是整数，实际 {value!r}")
    if not 1 <= n <= MAX_APPLY_WORKERS:
        raise argparse.ArgumentTypeError(
            f"workers 必须在 1..{MAX_APPLY_WORKERS}，实际 {n}")
    return n


_row_epoch = _apply_exec_mod._row_epoch
_preview_gate_plan = _apply_exec_mod.preview_gate_plan


def recent_demand_models(window_s: int = DEMAND_WINDOW_DEFAULT,
                         token_id: int | None = None) -> "set[str] | None":
    def _fetch(log_type: int, max_pages: int, *, window_hours: int):
        from . import a6api_log_health as log_health
        return log_health.fetch_logs(log_type, max_pages, window_hours=window_hours)

    return _apply_exec_mod.recent_demand_models(
        window_s=window_s, token_id=token_id, fetch_logs_fn=_fetch,
    )


def _billing_adapter():
    """惰性导入 billing_adapter。"""
    from .. import billing_adapter as module
    return module


def apply_model(model: str, entry: dict, sess: str, uid: str, base: str,
                token_id: int, *, candidates: list[dict] | None = None,
                gates: dict | None = None, stale_gates: bool = False,
                active: bool = False, lock_writes: bool = True,
                live_subs: list[dict] | None = None) -> dict:
    return _apply_exec_mod.apply_model(
        sys.modules[__name__], model, entry, sess, uid, base, token_id,
        lock_writes=lock_writes, live_subs=live_subs,
    )


def _cmd_apply_locked(args: argparse.Namespace, *, write_lock_held: bool = False) -> int:
    return _apply_exec_mod.run_apply_locked(
        sys.modules[__name__], args, write_lock_held=write_lock_held,
    )


_stamp_observed_at = _refresh_mod._stamp_observed_at
dedupe_market_rows = _refresh_mod.dedupe_market_rows
_same_bytes = _refresh_mod._same_bytes


def fetch_market_channels(base: str, sess: str, uid: str, models: list[str],
                          pages_per_model: int = PAGES_PER_MODEL,
                          price_cap_ratio: float = PRICE_CAP_RATIO,
                          workload: "Workload | None" = None,
                          measured_hit=None) -> list[dict]:
    return _refresh_mod.fetch_market_channels(
        base, sess, uid, models,
        pages_per_model=pages_per_model,
        price_cap_ratio=price_cap_ratio,
        workload=workload,
        measured_hit=measured_hit,
        workers=MARKET_FETCH_WORKERS,
        workload_fn=_workload,
        fetch_one_fn=_fetch_model_rows,
    )


def _fetch_model_rows(base: str, sess: str, uid: str, model: str,
                      pages_per_model: int, price_cap_ratio: float,
                      measured_hit, *,
                      workload: "Workload | None" = None) -> list[dict]:
    return _refresh_mod.fetch_model_rows(
        base, sess, uid, model, pages_per_model, price_cap_ratio, measured_hit,
        workload=workload,
        getter=_get,
        workload_fn=_workload,
        page_bound_fn=_page_bound,
        effective_cost_fn=_market_effective_cost,
    )


def cmd_refresh_channels(args: argparse.Namespace) -> int:
    return _refresh_mod.run_refresh_channels_command(args, sys.modules[__name__])


def _fail(command: str, message: str, code: int = 2) -> int:
    """统一失败出口：stderr 两行可诊断文本 + 返回 code（绝不打印凭据值）。

    调用方最常踩的坑是只收 stdout（stderr 被吞）→ 只看到裸 exit 2。所以失败面固定给两
    件事：①`error[<command>]: <原因>`（命令名 + 原因都可 grep，一眼分清是凭据/快照/模型
    的问题）；②`a6api_route_pin <command>: exit <code>（…未写平台）` 的结论行——这里
    捕获的都是**逐模型循环之前**的顶部失败，两个命令都还没写过平台。
    """
    print(f"error[{command}]: {message}", file=sys.stderr)
    if command == "apply":
        print(f"a6api_route_pin apply: exit {code}（顶部失败，逐模型未执行，未写平台）",
              file=sys.stderr)
    else:
        print(f"a6api_route_pin {command}: exit {code}（未完成，未写平台）",
              file=sys.stderr)
    return code


def cmd_apply(args: argparse.Namespace) -> int:
    """apply 入口：本机互斥 + `--read-only`；真正的收敛在 `_cmd_apply_locked`。

    多机部署语义（2026-11-21 用户裁定）：所有节点共享同一 token、完全等价，没有
    owner、没有只读参与方。跨机靠同一 preview 的确定性 TOP 5–7 目标收敛；同一台
    机器上并发 apply 由 `<state>/route_apply.lock` 互斥（`apply_busy`，exit 2）。
    `--read-only` 只是人工诊断档，不是机队角色。
    """
    lock = _ApplyLock(_apply_state_dir())
    try:
        lock.__enter__()
    except BlockingIOError as exc:
        print(f"[apply] apply_busy: route_apply.lock 被 pid={exc} 持有"
              f"（本机另一个 apply 正在跑）", file=sys.stderr)
        return 2
    try:
        if getattr(args, "read_only", False):
            return _cmd_apply_locked(args)
        # 写面短临界区必须覆盖「读 live → reconcile → 写」，与守卫 L1 共用同一把锁：
        # 只在 apply_model 里加锁时，两腿仍能先后读到「无订阅」再各自 POST。
        # 锁由主线程持有；模型 worker 以 lock_writes=False 复用该外层锁并并行。
        with _WriteLock():
            return _cmd_apply_locked(args, write_lock_held=True)
    finally:
        lock.__exit__()


# ---------------------------------------------------------------- 池健康探针（doctor）
# 2026-11-20 用户裁定：A6API 报「余额不足 / 未指定供应商」时，**先查路由**——平台池
# 为空或只剩坏渠道时就会这样报，不是账号真的没钱。doctor 用 1-token 探针拿到真实
# 响应分类，池异常直接触发零池兜底恢复（apply --force-recovery）。
POOL_ERROR_SIGNATURES = (
    "insufficient", "未指定供应商", "无可用渠道", "no available", "no channel",
    "invalid_key", "no upstream", "model not found", "当前分组",
    # 平台「智能池空」的真实文案：
    "smart_route_no_active_candidates", "没有活跃候选",
    "订阅池中没有可进入路由的活跃商家",
)


def cmd_doctor(args: argparse.Namespace) -> int:
    """池健康巡检：只读订阅的**当前手动成员**，不发 1-token 探针、不产生需求。

    模式按 `pool_preview.pool_mode` 分派（唯一真源，别处别各写一套）：
      · manual（`auto_pool_enabled` 假，或历史等价关闭签名
        `MANUAL_SIG_MAX_RATIO/MANUAL_SIG_MIN_BPS` = 0.0001/9000）：成员集 =
        `sub.channels[]` 过滤 `removed_at != 0`；`route_effective` 另判当下可调度性。
      · auto（门槛真宽松）：健康看平台 `auto_pool_preview.matched_count`（此时
        `channels` 是附加/固定项，不是有效池）。
      · unknown（门槛签名残缺）：无法判定，报 UNKNOWN。

    退出码：0 全健康或仅 UNKNOWN；1 存在空池/降级（findings 语义）；2 参数/凭据错误。
    `--fix` 只对**空池**模型调用 apply（可用性兜底；降级由选池/成员调整处理）。
    """
    from .._host_bridge import get_magpie_projection

    _mp_mod = get_magpie_projection()
    _disabled = getattr(_mp_mod, "DISABLED_MODEL_IDS", frozenset()) if _mp_mod is not None else frozenset()

    auth = resolve_account_auth(getattr(args, "account", None))
    sess, uid = auth.token, auth.uid
    token_name = resolve_token_name(args, auth)
    with _account_context(auth):
        models = [m for m in resolve_models(args) if m not in _disabled]
        if getattr(args, "active_only", False) and not models:
            print("[doctor] --active-only：窗口内无活跃 A6API 模型，跳过巡检（零请求）")
            return 0
        mtok = getattr(auth, "model_token", "") or ""
        token_id = (
            find_token_id(args.base, sess, uid, token_name, model_token=mtok)
            if mtok
            else find_token_id(args.base, sess, uid, token_name)
        )
        subs_by_model: dict[str, list[dict]] = {}
        for sub in fetch_subscriptions(args.base, sess, uid, token_id):
            subs_by_model.setdefault(sub.get("model_name"), []).append(sub)
        anomalies: list[str] = []
        degraded: list[str] = []
        unknown: list[str] = []
        for model in models:
            sub = pool_preview.canonical_subscription(subs_by_model.get(model))
            if sub is None:
                print(f"[missing] {model} 无订阅")
                continue
            mode = pool_preview.pool_mode(sub)
            if mode == "unknown":
                unknown.append(model)
                print(f"[UNKNOWN] {model} 池模式不可判定（门槛签名残缺）")
                continue
            if mode == "auto":
                # 自动池的有效池是平台命中集；channels 只是附加/固定项，不能当池宽。
                matched = pool_preview.observed_matched(sub)
                if matched is None:
                    unknown.append(model)
                    print(f"[UNKNOWN] {model} auto 池 preview 缺 matched_count")
                elif matched < 1:
                    anomalies.append(model)
                    print(f"[POOL-EMPTY] {model} auto 池 matched=0")
                else:
                    print(f"[ok] {model} auto 池 matched={matched}")
                continue
            members = pool_preview.platform_members(sub)
            preview_matched = pool_preview.observed_matched(sub)
            diag = "" if preview_matched is None else f" (auto preview={preview_matched})"
            if members is None:
                unknown.append(model)
                defects = ", ".join(pool_preview.manual_member_defects(sub)) or "来源不明"
                print(f"[UNKNOWN] {model} 手动成员面不可判定：{defects}")
                continue
            schedulable = [m.channel_id for m in pool_preview.manual_members(sub)
                           if m.route_effective]
            cooling = set(_pool_ops_mod._cooling_member_ids(sub))
            healthy_sched = [cid for cid in schedulable if cid not in cooling]
            if not members or str(sub.get("health_status") or "").lower() == "all_down" or not healthy_sched:
                anomalies.append(model)
                cool_note = f"（冷却中 {sorted(cooling)}）" if cooling else ""
                print(f"[POOL-EMPTY] {model} 无健康可调度成员{cool_note}{diag}")
            elif len(healthy_sched) < pool_preview.MEMBER_MIN:
                degraded.append(model)
                cool_note = f"（冷却中 {sorted(cooling)}）" if cooling else ""
                print(f"[DEGRADED] {model} 成员 {len(members)} 条 {members}，"
                      f"健康可调度 {len(healthy_sched)} 条 <{pool_preview.MEMBER_MIN}{cool_note}{diag}")
            else:
                print(f"[ok] {model} 成员 {len(members)} 条，可调度 {len(schedulable)} 条{diag}")
        for c in _circuit_open_entries():
            print(f"[CIRCUIT-OPEN] {c['model']} {c['reason']} "
                  f"epoch={c['observation_epoch']} "
                  f"龄期={c['age_min']}min（{c['state_note']}）")
        if unknown:
            print(f"[doctor] {len(unknown)} 个模型无法判定: {unknown}")
        if degraded:
            print(f"[doctor] {len(degraded)} 个模型降级（可调度成员 "
                  f"<{pool_preview.MEMBER_MIN}）: {degraded}")
        if not anomalies:
            return 1 if degraded else 0
        print(f"[doctor] {len(anomalies)} 个模型池空: {anomalies}")
        if getattr(args, "fix", False):
            cmd = [sys.executable, str(Path(__file__).resolve()), "apply",
                   "--models", ",".join(anomalies), "--force-recovery", "--base", args.base]
            if getattr(args, "account", None):
                cmd += ["--account", str(args.account)]
            print("[doctor] 恢复: " + " ".join(cmd[1:]))
            print(f"[doctor] 恢复命令退出码 {subprocess.call(cmd)}")
        return 1


def build_phase_minus_one_plan(
    models: list[str],
    subs_by_model: dict[str, list[dict]],
    pins: list[dict],
    rows: list[dict],
    *,
    mode_target: str = "strict-gate",
    strict_max_ratio: str | None = None,
    strict_min_bps: int = int(pool_preview.STRICT_GATE_MIN_BPS),
    use_calibrated_ratio: bool = False,
    close_fallback: bool = False,
    denylist: dict | None = None,
    measured_hit=None,
) -> dict:
    """委托 `a6api_migration.build_phase_minus_one_plan`（纯函数）。"""
    targets = member_targets(rows, models, denylist=denylist, measured_hit=measured_hit)
    return _migration_mod.build_phase_minus_one_plan(
        models, subs_by_model, pins, rows,
        targets_by_model=targets,
        mode_target=mode_target,
        strict_max_ratio=strict_max_ratio,
        strict_min_bps=strict_min_bps,
        use_calibrated_ratio=use_calibrated_ratio,
        close_fallback=close_fallback,
    )


def cmd_pins(args: argparse.Namespace) -> int:
    """委托 `a6api_migration.run_pins_command`。"""
    if require_credentials is _DEFAULT_REQUIRE_CREDENTIALS:
        auth = resolve_account_auth(getattr(args, "account", None))
        if hasattr(args, "token_name"):
            args.token_name = resolve_token_name(args, auth)
        with _account_context(auth):
            return _migration_mod.run_pins_command(args, sys.modules[__name__])
    return _migration_mod.run_pins_command(args, sys.modules[__name__])


def cmd_migrate(args: argparse.Namespace) -> int:
    """委托 `a6api_migration.run_migrate_command`。"""
    if require_credentials is _DEFAULT_REQUIRE_CREDENTIALS:
        auth = resolve_account_auth(getattr(args, "account", None))
        if hasattr(args, "token_name"):
            args.token_name = resolve_token_name(args, auth)
        with _account_context(auth):
            return _migration_mod.run_migrate_command(args, sys.modules[__name__])
    return _migration_mod.run_migrate_command(args, sys.modules[__name__])


def main(argv: list[str] | None = None) -> int:
    ap = argparse.ArgumentParser(
        prog="a6api_route_pin",
        description="A6API 智能池 subscription reconcile（不固定渠道）"
                    "（plan 只读 / apply 收敛 / refresh-channels 快照刷新）")
    sub = ap.add_subparsers(dest="command")
    for name in ("plan", "apply"):
        p = sub.add_parser(name)
        p.add_argument("--channels", default=str(DEFAULT_CHANNELS),
                       help=f"渠道快照 JSON（默认 {DEFAULT_CHANNELS.name}）")
        p.add_argument("--models", help="逗号分隔收窄；默认我们的模型"
                                        "（models.yml A6API，经 a6api_scope.our_models 去空/去重）")
        p.add_argument("--all-models", action="store_true",
                       help="退回旧全量行为：models.yml A6API 原始 models[].id 全量"
                            "（不去重、不过滤空 id 之外的任何口径），供对照/排障")
        p.add_argument("--active-only", action="store_true",
                       help="仅覆盖近期有 Magpie usage.jsonl 流量的活跃 A6API 模型（零流量跳过）")
        p.add_argument("--account", default=None,
                       help="指定 A6API 账号 id（默认自动解析当前活跃账号）")
        p.add_argument("--token-name", default=DEFAULT_TOKEN_NAME,
                       help=f"目标令牌名（默认 {DEFAULT_TOKEN_NAME}）")
        p.add_argument("--no-measured-hits", action="store_true",
                       help="不读本地事件账本的实测命中回填（只用快照声明命中；"
                            "复现历史排序/排除账本证据干扰时用）")

        p.add_argument("--base", default=DEFAULT_BASE)
        p.add_argument("--demand-window", type=int, default=DEMAND_WINDOW_DEFAULT,
                       help="请求驱动优化窗口（秒；0=所有模型都视为在用）：只有窗口内"
                            "平台日志有真实请求的模型才做价格/门槛优化；空池兜底不受限")
    for _cmd in ("plan", "apply"):
        sub.choices[_cmd].add_argument(
            "--allow-create", action="store_true",
            help="允许对无订阅模型创建（默认关闭；共享 token 下避免并发重复创建）")
        sub.choices[_cmd].add_argument(
            "--force-recovery", action="store_true",
            help="强制走零池兜底派生（跳过「只收紧」）：平台池已空/报「未指定供应商」时"
                 "用它把目标 5 条（硬上限 8）可选线路恢复回来；也是证据过期时唯一允许成员写档")
    sub.choices["apply"].add_argument(
        "--read-only", action="store_true",
        help="只算不写：照常枚举/派生/打印建议，但绝不发任何平台写请求（PUT/DELETE/POST）")
    sub.choices["apply"].add_argument(
        "--seed-empty", action="store_true",
        help="setup 非空兜底模式：已有 ≥1 条可调度成员的模型直接跳过零写入；仅对空池或无订阅模型补当前最优渠道")
    sub.choices["apply"].add_argument(
        "--workers", type=_apply_workers, default=DEFAULT_APPLY_WORKERS,
        help=f"模型级并发数（1..{MAX_APPLY_WORKERS}，默认 {DEFAULT_APPLY_WORKERS}）："
             "各模型的 GET/写/读回并行；外层进程级写锁仍串行挡住其它 apply/守卫")
    dr = sub.add_parser("doctor", help="池健康巡检（只读当前成员；空池则 --fix 兜底）")
    dr.add_argument("--models", default=None)
    dr.add_argument("--all-models", action="store_true")
    dr.add_argument("--active-only", action="store_true",
                    help="仅巡检近期活跃的 A6API 模型")
    dr.add_argument("--account", default=None,
                    help="指定 A6API 账号 id（默认自动解析当前活跃账号）")
    dr.add_argument("--base", default=DEFAULT_BASE)
    dr.add_argument("--channels", default=str(DEFAULT_CHANNELS),
                    help="兼容参数（doctor 不读快照，仅保持统一 CLI 形状）")
    dr.add_argument("--fix", action="store_true",
                    help="对池异常模型执行 apply --force-recovery（默认只报）")
    dr.add_argument("--token-name", default=DEFAULT_TOKEN_NAME,
                    help="目标令牌名（默认 auto）")
    dr.add_argument("--probe-timeout", type=float, default=60.0,
                    help="兼容参数（doctor 只读当前手动成员，不发探针）")
    rp_ = sub.add_parser("refresh-channels", help="逐模型便宜端刷新渠道快照（原子覆盖/增量合并）")
    rp_.add_argument("--channels", default=str(DEFAULT_CHANNELS),
                     help=f"快照 JSON 目标路径（默认 {DEFAULT_CHANNELS.name}）")
    rp_.add_argument("--models", default=None,
                     help="逗号分隔的模型列表（增量抓取并合并到本机共享快照，不触发全量 min-rows 阈值）")
    rp_.add_argument("--active-only", action="store_true",
                     help="仅增量抓取最近 6 小时本机有流量的活跃 A6API 模型（无活跃模型时零请求跳过）")
    rp_.add_argument("--topup-stale", action="store_true",
                     help="与 --models 同用时顺带补刷快照中缺失或 >20h 临期的受管模型（防冷模型永久缺证据/过期）")
    rp_.add_argument("--min-rows", type=int, default=MIN_SNAPSHOT_ROWS,
                     help=f"行数阈值（默认 {MIN_SNAPSHOT_ROWS}；低于则拒绝覆盖）")
    rp_.add_argument("--pages-per-model", type=int, default=PAGES_PER_MODEL,
                     help=f"每模型最多抓取页数（默认 {PAGES_PER_MODEL} = ≤200 行最便宜）")
    rp_.add_argument("--price-cap-ratio", type=float, default=PRICE_CAP_RATIO,
                     help=f"停页上界倍率：整页行的缓存折合有效成本都 > 该模型已见"
                          f"有效成本锚（p25）×N 即停页（默认 {PRICE_CAP_RATIO:g}；"
                          "锚取 p25 不用 min，且绝不按裸 input 价截断）")
    rp_.add_argument("--no-measured-hits", action="store_true",
                     help="不读本地事件账本的实测命中回填（停页界与锚只用快照声明命中）")
    rp_.add_argument("--account", default=None,
                     help="指定 A6API 账号 id（默认自动解析当前活跃账号）")
    rp_.add_argument("--base", default=DEFAULT_BASE)
    ps_ = sub.add_parser("pins", help="审计 marketplace pin（只读）；--unpin 安全解除目标固定")
    ps_.add_argument("--models", default=None, help="逗号分隔收窄模型范围")
    ps_.add_argument("--all-models", action="store_true")
    ps_.add_argument("--all-pins", action="store_true",
                     help="列出令牌下全部 pin（不按我们的模型列表过滤）")
    ps_.add_argument("--account", default=None,
                     help="指定 A6API 账号 id（默认自动解析当前活跃账号）")
    ps_.add_argument("--token-name", default=DEFAULT_TOKEN_NAME)
    ps_.add_argument("--base", default=DEFAULT_BASE)
    ps_.add_argument("--channels", default=str(DEFAULT_CHANNELS),
                     help="兼容参数（pins 不读快照）")
    ps_.add_argument("--unpin", action="store_true",
                     help="执行 POST /api/marketplace/unpin 解除范围内安全 pin（默认只读）")
    ps_.add_argument("--force", action="store_true",
                     help="忽略清 pin 后可调度成员不足保护（危险：仅用于人工兜底）")
    ps_.add_argument("--json", action="store_true", help="机器可读 JSON 输出")
    mg_ = sub.add_parser("migrate", help="Phase -1 受版本保护的一次性切换（默认只读审计）")
    mg_.add_argument("--channels", default=str(DEFAULT_CHANNELS),
                     help=f"渠道快照 JSON（默认 {DEFAULT_CHANNELS.name}）")
    mg_.add_argument("--models", default=None, help="逗号分隔收窄（建议先单模型受控验收）")
    mg_.add_argument("--all-models", action="store_true")
    mg_.add_argument("--account", default=None,
                     help="指定 A6API 账号 id（默认自动解析当前活跃账号）")
    mg_.add_argument("--token-name", default=DEFAULT_TOKEN_NAME)
    mg_.add_argument("--no-measured-hits", action="store_true")
    mg_.add_argument("--base", default=DEFAULT_BASE)
    mg_.add_argument("--stage", default="audit",
                     choices=("audit", "seed-members", "unpin", "strict-gate",
                              "manual-only", "close-fallback", "all"),
                     help="执行阶段（默认 audit 只读；all 按 seed→unpin→config→close-fallback 顺序）")
    mg_.add_argument("--apply", action="store_true",
                     help="真正写入平台（默认只读审计；写入前先保存回滚快照）")
    mg_.add_argument("--manual-only", action="store_true",
                     help="采用备选 2b 契约（auto_pool_enabled=false + 空串范围）")
    mg_.add_argument("--max-ratio", default=None,
                     help="strict-gate 显式 max_ratio（缺省用 STRICT_POOL_GATES 或校准值）")
    mg_.add_argument("--use-calibrated-ratio", action="store_true",
                     help="使用当前市场校准值（0.85×90%%命中最低倍率）作为 strict-gate max_ratio")
    mg_.add_argument("--min-bps", type=int, default=pool_preview.STRICT_GATE_MIN_BPS,
                     help="strict-gate 缓存命中下限 bps（默认 8000 = 80%%）")
    mg_.add_argument("--close-fallback", action="store_true",
                     help="在审计/执行中包含关闭 fallback_enabled（须读回 ≥2 条可调度成员）")
    mg_.add_argument("--seed-max", type=int, default=4,
                     help="seed-members 阶段单模型最多补入的初始成员数（默认 4）")
    mg_.add_argument("--snapshot-out", default=None,
                     help="自定义迁移前快照路径（默认写入状态目录 migration-snapshots/）")
    mg_.add_argument("--force", action="store_true", help="跳过 unpin 前可调度保护")
    mg_.add_argument("--json", action="store_true", help="机器可读 JSON 输出")
    args = ap.parse_args(argv)
    if not args.command:
        ap.error("the following arguments are required: command (plan/apply/doctor/pins/migrate/refresh-channels)")
    args.base = args.base.rstrip("/")
    try:
        args.channels = str(Path(args.channels).resolve())
        validate_config_overrides()
        validate_cache_floors()
        if args.command == "plan":
            return cmd_plan(args)
        if args.command == "refresh-channels":
            return cmd_refresh_channels(args)
        if args.command == "doctor":
            return cmd_doctor(args)
        if args.command == "pins":
            return cmd_pins(args)
        if args.command == "migrate":
            return cmd_migrate(args)
        return cmd_apply(args)
    except LookupError as exc:  # 参数/配置错：凭据缺失、令牌不存在、模型不在清单
        return _fail(args.command, str(exc))
    except (ApiError, RuntimeError, ValueError, OSError, json.JSONDecodeError) as exc:
        # 顶部失败（快照/令牌/订阅列表拉取失败、models.yml 缺失/损坏被 a6api_scope
        # 抛成 RuntimeError 等，未进入逐模型循环）→ exit 2，绝不静默降级成空巡检。
        return _fail(args.command, f"{type(exc).__name__}: {exc}")


if __name__ == "__main__":
    sys.exit(main())
