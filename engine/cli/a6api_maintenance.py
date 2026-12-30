#!/usr/bin/env python3
"""a6api_maintenance — A6API 巡检/路由调优**单入口编排器**（用户 2026-11-18 裁定）。

背景：原先 a6api-router 宿主并行跑三条任务（billing-guard 5min、spend-watch 15min、
route-peak 30min）。收口成**一个**定时任务后，由本模块按各阶段自己的到期间隔串行执行，
输出**一个**完成包（`last-success.a6api-maintenance.json`），状态聚合规则固定
（顶层取值集合 = `{healthy, findings, degraded, error, disabled, busy}`，**永不**是 `ok`）：

| 条件 | 顶层 status |
|---|---|
| 任一阶段 `error`（含超时/不可执行/包非法） | `error` |
| 任一阶段 `disabled` 且不是**全部**阶段都被禁用 | `degraded` |
| 全部阶段 `disabled`（每阶段都自报 kill switch 停用） | `disabled` |
| 任一阶段 `degraded`（含 billing-guard 自报 busy→降级） | `degraded` |
| 任一阶段 `findings` | `findings` |
| 全部阶段 `ok` | `healthy` |

`busy` **只**由单飞锁分支产生（另一实例在跑），阶段永远不能把顶层抬成 `busy`。
`disabled` 只能是**人工**显式停用；任何非人工的「没跑成」必须是 `busy` 或
`degraded`/`error`，绝不能被折叠成 `healthy`。单阶段失败不中断后续阶段（fail-loud，末尾汇总）。

阶段（顺序固定，各自按自身节奏到期才跑；「面」= 读 / 写）：

| stage           | 命令                                                        | 节奏                        | 面 |
|-----------------|-------------------------------------------------------------|-----------------------------|---|
| billing-guard   | `a6api_billing_guard.py --json --apply --enable-executors`  | 600s                        | 写（账本/换路，非路由成员） |
| spend-watch     | `a6api_spend_watch.py --json --fetch-workers 6`             | 900s                        | 读 |
| provider-status | `provider_status.py --json --write-snapshot`                | 900s                        | 只读 GET + 本地快照 |
| route-plan      | `a6api_route_pin.py plan`                                       | 900s                        | 读（只读诊断，不触达写） |
| route-members   | `a6api_route_pin.py apply --allow-create ...`                | 每小时（hostname 错开 0–59 分） | **写：成员增量（先加后删）** |
| route-alerts    | `a6api_route_alert.py --drain --json`                       | 60s                         | 读（事件消费；换路动作在 relay 侧） |
| route-health    | `a6api_route_pin.py doctor`                                 | 900s（降级检查 600–900s）   | 读（手动成员面：`sub.channels`） |
| route-log-health| `a6api_log_health.py --json`                                | 900s                        | 读（A6API 错误日志 + 真实消费首字慢渠道聚合） |
| route-latency   | `a6api_quarantine.py latency-guard [--apply]`               | 1800s                       | **写：病态慢渠道封禁与匿名恢复自动解封** |
| route-bait      | `a6api_quarantine.py bait-guard [--apply]`                  | 1800s                       | **写：挂羊头卖狗肉/钓鱼渠道全市场扫描封禁** |
| route-prompt-inject | `a6api_quarantine.py prompt-inject-guard [--apply]` | 1800s | **写：纯旁路提示词注入巡检（市场描述+真实流量膨胀，零主动请求）** |
| pricing-drift / skills-refresh / a6api-channels / station-models / ephemera-gc | 见阶段表 | 每日 / 2h | 本地证据、仓库跟踪文件与运行期短命缓存滚动清理 |

**没有任何隐式写路径**：旧链路「route-plan 报 findings 就注入一个 route-apply」已删除，
`route-apply` 这个名字退场（`--stage route-apply` 仅作别名映射到 `route-members` 并打印
deprecation）。`route-quarantine` / `route-unblock` 保持退役（`a6api_quarantine.py`
仅保留手工排障 CLI）；2026-11-26 用户裁定恢复定期慢渠道封禁 `route-latency`（允许低价但能用
的渠道，仅封病态慢渠道并在匿名市场恢复后自动解封）并新增挂羊头卖狗肉自动巡检 `route-bait`。
路由成员增删的唯一写入口仍是 `route-members` 阶段：它有自己的节奏、模式门与退避状态机，
只在前面的只读阶段跑完之后按 `members_decision()` 显式触发。
失败阶段在 `state.json` 持久留存 `last_error` / `fail_streak` / `last_ok_ts` 并按
`ERROR_RETRY_BACKOFF_S` 有界退避重试；只要仍有未恢复的 `error` 阶段，60s 小轮绝不报 `healthy`。

写侧总开关是 `MAGPIE_A6_ROUTE_APPLY`（默认开启；设为 `0` 时跳过 `route-members`，并将 `route-latency` / `route-bait` 降为只读 dry-run）。
不再设立跨机不可复现的本地验收标记文件（`members_accepted` 自造闸已拆除）或同仓子进程
`apply --help` 自查闸（`members_capability` 自造闸已拆除），仅保留运行期模式安全保护：
- **模式门**（`apply_gate`/`members_decision`）：按模型判模式。能点名的异常
  （`[UNKNOWN] <model>`、auto 池、单模型证据过期、`needs_provisioning`）只把该模型
  排除出 `--models`，其它模型照常写；只有点不到模型名的异常（无归属的「池模式不可
  判定」）才整轮 fail-closed。全局未证明/无证据同样不写；plan 的市场级「证据不足」
  只暂停普通优化轮，不冻结其它模型的空池/降级快速补位。

节奏（全部纯函数，给定 now/host/state 判定，便于单测）：
- 普通轮每台机每小时一次，起点按 hostname 哈希错开到 0–59 分（`host_stagger_seconds`）；
- 降级检查 600–900s（route-health，取 900s）；
- 写阶段遇 429/503 按 `Retry-After` 退避（本轮 `deferred`，下一轮重算）；
  写结果不明（超时/读回异常）→ 下一轮先读回（doctor 的成员读回可结清该标记）。
  记账沿用 `state.json` 里既有的 `route-members` 条目，不新建第二套台账。

退出码（与宿主 `EXIT_BY_STATUS` 对齐）：`healthy`/`disabled`/`busy` → 0；
`findings` → 1；`degraded` → 1（findings 语义：照常跑了但没跑全，**不是**故障）；
`error` → 2。kill switch `~/.cache/magpie/a6api-maintenance.disabled` 在场 →
`status=disabled` 且 exit 0（不刷成功水位）。

**跨进程单飞**：进入 `main()` 先对 `~/.cache/magpie/a6api-maintenance.lock` 取
`flock(LOCK_EX|LOCK_NB)`。取不到（另一进程正在跑）→ 不跑任何阶段、不读写 state.json、
不刷水位，直接输出 `status=busy` / `error_code=MAINT-BUSY` 的完成包并 exit 0。
`--force` 只绕过 interval 到期判断，**不**绕过锁。锁由 `try/finally` 释放，覆盖正常结束、
阶段超时、异常与 SIGTERM（handler 转 SystemExit，使 finally 得以执行；即使被 SIGKILL，
内核也会在进程退出时释放 flock）。锁文件本身不删除（unlink 有竞态），状态由 flock 表达。
宿主侧 `profiles/magpie/a6api-router/index.mjs::EXIT_BY_STATUS` 需含 `busy: 0`，
否则 busy 包会被完成协议判成「status 非法」。

用法：
    python3 scripts/a6api_maintenance.py [--json | --table] [--force] [--stage NAME]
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
import errno
import fcntl
import hashlib
import json
import os
import re
import signal
import socket
import subprocess
import sys
import time
import uuid
from collections.abc import Mapping
from concurrent.futures import ThreadPoolExecutor, as_completed
from pathlib import Path
from typing import Any, Iterable, Sequence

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

from .. import a6api_scope  # noqa: E402
from .. import load_engine_module as _load_engine_module  # noqa: E402

_accounts_mod = _load_engine_module("a6api_accounts")
_score_cache_mod = _load_engine_module("a6api_score_cache")
_write_state_mod = _load_engine_module("a6api_write_state")

from .._compat import env_get, resolve_cache_path, resolve_state_path

SCHEMA_VERSION = 1
JOB_NAME = "a6api-maintenance"
STATE_DIR = resolve_cache_path("a6api-maintenance")
STATE_PATH = STATE_DIR / "state.json"
COMPLETION_PATH = resolve_cache_path("a6api-sched", f"last-success.{JOB_NAME}.json")
KILL_SWITCH_PATH = resolve_cache_path("a6api-maintenance.disabled")
_DEFAULT_KILL_SWITCH_PATH = KILL_SWITCH_PATH
LOCK_PATH = resolve_cache_path("a6api-maintenance.lock")
APPLY_ENV = "MAGPIE_A6_ROUTE_APPLY"
EPHEMERA_GC_ENV = "MAGPIE_EPHEMERA_GC"
_FALSY_ENV_VALUES = frozenset({"0", "false", "no", "off"})

# ---- 节奏常量（纯函数用；单测直接断言这些数字） ----
NORMAL_ROUND_S = 3600        # 普通轮：每台机每小时一次
DAILY_FULL_INTERVAL_S = 86400  # 冷盘全量刷新：每日一次（到期后的首个成员写轮放大全量）
DAILY_FULL_STATE_KEY = "route-members-full"  # 每日全量轮最近成功时刻台账（state.json）
STAGGER_MINUTES = 60         # 起点按 hostname 哈希错开到 0–59 分
DEGRADED_CHECK_S = 900       # 降级检查间隔（计划口径 600–900s）
EVIDENCE_TTL_S = 1800        # 模式/成员证据的有效期（2×降级检查；过期按 unknown 处理）
DEFAULT_RETRY_AFTER_S = 300  # 429/503 未给 Retry-After 时的退避
APPLY_STATE_KEY = "route-members"  # 沿用 state.json 既有条目记成员写状态机，不建第二套台账
#: 平台写阶段（2026-11-26 用户裁定：定期慢渠道封禁 route-latency + 挂羊头卖狗肉封禁 route-bait 随总开关带 --apply；
#: route-members 仍为唯一成员增删入口）。
WRITE_STAGES: tuple[str, ...] = ("route-latency", "route-bait", "route-prompt-inject")
#: 失败阶段的有界退避重试间隔（秒）：避免瞬时故障后长间隔阶段（如 a6api-channels 7200s）静默沉睡数小时。
ERROR_RETRY_BACKOFF_S: tuple[int, ...] = (120, 300, 600)
#: A6API 连通性告警阈值（2026-11-26 用户裁定）：
#: 始终遵循整机系统代理、不做代理切换；双域名（cf.a6api.net ↔ api.a6api.vip）回落仍失败且连续 3 次时告警通知用户。
NET_FAIL_NOTIFY_THRESHOLD = 3
NET_FAIL_NOTIFY_COOLDOWN_S = 6 * 3600  # 巡检连通性告警最小间隔（6 小时去抖，不因单次恢复重置冷却）
NET_STATE_KEY = "_net"
REMOTE_A6API_STAGES: frozenset[str] = frozenset({
    "a6api-channels", "spend-watch", "peak-profile", "route-plan",
    "route-health", "route-log-health", "route-latency", "route-bait", "route-prompt-inject", "route-members",
    "test-guard",
})
# 排除长耗时/非核心统计阶段（如 peak-profile 读超时不代表双域名断联）
NET_FAIL_NON_CORE_STAGES: frozenset[str] = frozenset({"peak-profile", "test-guard"})
NET_ERROR_MARKERS = (
    "网络错误", "SSL", "URLError", "handshake", "Connection reset", "EOF occurred",
    "timed out", "RemoteDisconnected", "ProxyError", "Tunnel connection failed",
)
#: 进 `--stage` 的已退场别名（只用于运维脚本兼容，映射到新阶段名并打印 deprecation）。
STAGE_ALIASES = {"route-apply": "route-members"}
# 单轮总预算（秒）：宿主 `execFile` 的 timeoutMs=1_200_000（20min）到点会 SIGTERM 整个
# 子进程，**杀掉的轮次没有完成包**（completions 里 run_id=None、error 只有命令行文本，
# 2026-11-18 19:18 与 2026-11-19 01:06 各一次 1492s/1502s）。编排器自己先收口：
# 剩余预算不足的阶段不再起进程，直接记 `degraded` + `MAINT-STAGE-BUDGET`，让本轮
# 一定能在宿主动手前落包。默认 1050s 留 150s 余量；`MAGPIE_A6_MAINT_BUDGET_S` 可覆盖。
ROUND_BUDGET_S = int(env_get("MAGPIE_A6_MAINT_BUDGET_S", "DOTAI_A6_MAINT_BUDGET_S") or 1050)
# 本轮 deadline（epoch 秒）：由 run_stages 在开轮时设置，run_stage 读取。
# 用模块级而非参数，是为了不改变 `run_stage(stage, base)` 的既有调用契约（测试与外部
# 调用方都按两参签名注入假实现）。
_ROUND_DEADLINE: float | None = None
# 本轮注入子进程的附加环境变量（如 A6API_ACTIVE_ACCOUNT）；保持 run_stage(stage, base) 两参契约不变。
_ACTIVE_RUN_ENV: dict[str, str] | None = None
# 主动路由优化与本机活跃模型抓取阶段（仅对活跃账号 + 最近 6 小时本机活跃模型运行；
# 绝不触碰备用账号；无活跃模型时零抓市场、零平台变更）。
PROACTIVE_OPT_STAGES: frozenset[str] = frozenset({
    "a6api-channels",
    "route-plan",
    "route-members",
    "route-health",
    "route-latency",
    "route-bait",
})
ACTIVE_MODEL_SCOPED_STAGES: frozenset[str] = PROACTIVE_OPT_STAGES

# 阶段表：argv 相对仓库根；interval_s 为到期间隔；timeout_s 为单阶段硬超时。
_ALL_STAGES: tuple[dict, ...] = (
    {"name": "billing-guard", "script": "scripts/a6api_billing_guard.py",
     "args": ["--json", "--apply", "--enable-executors"], "interval_s": 600, "timeout_s": 60},
     # 10min：健康态账单巡检（用户 2026-11-21「10 分钟或 20 分钟就够了」）。不再 always：
     # 宿主已 60s 唤醒，always 会把付费/平台读取放大成每分钟一轮。
    # 超时按实测放足：console 全量翻页 120–180s（账本慢时更久），窗口 3 天会翻到 300s+。
    {"name": "spend-watch", "script": "scripts/a6api_spend_watch.py",
     # 6 路模型并发：实测 4 路 62.3s / 6 路 +4页 41.9s / 8 路 46.1s；阶段并行后
     # 三阶段的并发合计是 6+6+4=16 路，再高会与同轮其它阶段互抢配额。
     "args": ["--json", "--fetch-workers", "6"], "interval_s": 900, "timeout_s": 420},
    # 余额证据保鲜：候选目录的余额门按 2h TTL 判鲜，而 provider_status 是**全站**
    # 余额/账单一侧的唯一只读读取面（--write-snapshot 按 station 合并写
    # balance_snapshot.json，不碰其它站条目）。30min 间隔 < 2h TTL，保证各站在
    # enforcement 视野里不是「余额永远 stale ⇒ 永远 observable_only」。只读 GET，
    # 无 apply 面；失败按 findings/error 外显，绝不写站方。
    {"name": "provider-status", "script": "scripts/provider_status.py",
     "args": ["--json", "--write-snapshot"], "interval_s": 900, "timeout_s": 180},
    # A6API 主卡/看板快照的唯一写者：按当前活跃账号刷新 catalog/token/market，
    # 并写 balance/charge/usage 快照。10 分钟节奏保证页面顶部「本地快照」不再
    # 停在几天前；`provider-status` 已跳过 a6api，避免用默认账号覆盖活跃账号读数。
    {"name": "a6api-status", "script": "scripts/a6api_status.py",
     "args": ["--json", "--write-snapshot", "--write-status-snapshot"], "interval_s": 600, "timeout_s": 180},
    # 逐渠道每小时峰谷价画像刷新（供打分时刻实时换算 1214 等峰谷渠道当前价）：
    {"name": "peak-profile", "script": "scripts/a6api_peak_price.py",
     "args": ["--json", "--write", "--days", "3"], "interval_s": 3600, "timeout_s": 180},
    # 只读诊断（900s）：只报范围/自检/逐模型动作清单，**绝不触达写**。
    # 旧链路「plan 报 findings 就注入 route-apply」已删除（隐式写路径 = 本次改造要消掉的
    # 事故面：旧 desired 恒空，自动 apply 会把手动成员删光）。
    # 峰谷开关已于 2026-11-27 删除（价格判定恒为当前实际挂牌价），plan 不再需要 flag。
    {"name": "route-plan", "script": "scripts/a6api_route_pin.py",
     "args": ["plan"], "interval_s": 900, "timeout_s": 180},
    # 手动成员写阶段（计划「每轮更新」+ route_pin 设计 C3）：**唯一**的路由成员写入口。
    # 节奏 = 每小时一次、起点按 hostname 哈希错开到 0–59 分（`schedule=hourly_offset`）；
    # 不设单轮增删条数额度（`--max-add/--max-remove` 已于 2026-12-13 删除）。先加后删、
    # 读回 `route_effective`、删后 ≥2 可调度由 route_pin 内部保证；本层再套模式门
    # （`pool_mode != manual` → 不写）、429/503 退避与「写结果不明先读回」。
    # ⚠ 前提：`MAGPIE_A6_ROUTE_APPLY` 默认开启（设为 0 可急停）；本阶段受模式门
    # （`pool_mode != manual` → 不写）保护，跨机无需额外本地验收标记文件。
    # `member_write: True` 表示它不进只读阶段的并发批，由 `members_decision()` 串行、显式触发。
    {"name": "route-members", "script": "scripts/a6api_route_pin.py",
     "args": ["apply", "--allow-create",
              "--demand-window", "21600"],
     "interval_s": NORMAL_ROUND_S, "schedule": "hourly_offset", "member_write": True,
     "timeout_s": 300},
    # 路由错误事件的兜底消费（事件驱动，60s 节拍）：relay 的即时 spawn 是首响应路径，
    # 这里负责处理「spawn 失败/并发受限/进程被杀」留下的待调查事件；冷却 60s/同类键，
    # 空闲轮直接退出（零网络、零探针）。
    {"name": "route-alerts", "script": "scripts/a6api_route_alert.py",
     "args": ["--drain", "--json"], "interval_s": 60, "timeout_s": 120},
    # 池健康只读巡检 = 降级检查（600–900s 口径，取 900s）：doctor 已改为读**手动成员**
    # （`sub.channels` 过滤 `removed_at != 0`，按 `pool_mode` 分派），不发 1-token 付费
    # 探针、不产生需求。它同时是「上一轮写结果不明」的读回证据面（见 `health_readback`）。
    {"name": "route-health", "script": "scripts/a6api_route_pin.py",
     "args": ["doctor"], "interval_s": DEGRADED_CHECK_S, "timeout_s": 600},
    # 事后归因与实测慢渠道聚合（2026-11-21 用户裁定：不冒烟，抓 A6API 消费/错误日志）：
    # 拉 type=5 错误日志 + type=2 真实消费 `other.frt` 聚合，供 route-latency 叠加实测慢渠道。
    # route-quarantine / route-unblock 保持退役；成员调优由 route-members 增量维护。
    {"name": "route-log-health", "script": "scripts/a6api_log_health.py",
     "args": ["--json"], "interval_s": 900, "timeout_s": 120},
    # 定期慢渠道封禁与匿名恢复解封（2026-11-26 用户裁定恢复）：
    # 允许低价可用渠道，但对市场首字/近期耗时病态离群或消费日志实测反复 ≥35s 的慢渠道直接平台级
    # block（覆盖 auto 与 Strategy B manual 池，堵住 1-micro 慢渠道穿透 max_ratio=0.0001），
    # 并在匿名市场统计恢复后自动 restore；受 MAGPIE_A6_ROUTE_APPLY 总开关控制。
    {"name": "route-latency", "script": "scripts/a6api_quarantine.py",
     "args": ["latency-guard"], "interval_s": 1800, "timeout_s": 300},
    # 挂羊头卖狗肉自动巡检（2026-11-26 用户要求）：
    # 全市场扫描活跃模型：检出自述非满血/量化/报错自动切模型、billing-guard 实测跨模型冒充、
    # 或极端低挂高结钓鱼（price_ratio>=100x 且 >=2 req）／对比挂牌超收
    # （price_ratio>=4x、cmp_reqs>=2、≥2 个独立漂移桶、实结≥2×挂牌）渠道并平台级 block（auto-bait:v1），
    # 堵住 1-micro 钓鱼渠道穿透 Strategy B max_ratio=0.0001 自动池；受 MAGPIE_A6_ROUTE_APPLY 控制。
    {"name": "route-bait", "script": "scripts/a6api_quarantine.py",
     "args": ["bait-guard"], "interval_s": 1800, "timeout_s": 180},
    # 网页/号池反代提示词注入纯旁路巡检（零主动请求、零非流式探针）：
    # 只消费市场快照描述自述 + 真实流量 observations-a6api-*.jsonl prompt 膨胀，
    # 连续 2 轮确认后平台级 disable（auto-prompt-inject:v1），--apply 由写侧总开关控制。
    {"name": "route-prompt-inject", "script": "scripts/a6api_quarantine.py",
     "args": ["prompt-inject-guard"],
     "interval_s": 1800, "timeout_s": 120},
    # 价格/模型列表漂移巡检（2026-11-20 新增，规格 docs/model-refresh-spec.md R1）：
    # A 类站匿名拉取 + 证据归档（实测 2s），只出提案、不改 registry；登录态站
    # 需浏览器登录态的站点仍按手工流程，本阶段只报降级档。
    # exit 1 = 有可执行漂移（按宿主映射为 findings，不算故障）。
    # 间隔 86400s：用户 2026-11-20 裁定「技能与模型列表刷新 = setup + 每日一次」——
    # 漂移巡检按天跑即可，高频只会重复出同一条提案。
    {"name": "pricing-drift", "script": "scripts/pricing_sync.py",
     "args": ["--check"], "interval_s": 86400, "timeout_s": 300},
    # 池价新鲜度哨兵（纯本地只读，检查 billing-guard/pool-prices.json 的价龄与完整性）：
    # 缺文件/无可检模型 = error（exit 2），条目过期/缺价 = findings（exit 1）。
    # 脚本只在宿主仓（scripts/pool_price_sentinel.py），独立仓 STAGES 自动裁剪。
    {"name": "pool-price-sentinel", "script": "scripts/pool_price_sentinel.py",
     "args": ["--json"], "interval_s": 3600, "timeout_s": 60},
    # 远程 skill 仓库拉取（2026-11-20 裁定）：只 `pull --ff-only` **已存在**的仓库，
    # 新 skill 的安装/接线仍走 setup（本阶段绝不 clone、不新建链接）。
    {"name": "skills-refresh", "script": "scripts/sync_remote_skills.py",
     "args": [], "interval_s": 86400, "timeout_s": 600},
    # A6API 渠道快照刷新（本机缓存 ~/.local/share/magpie/pricing-evidence/a6api.channels.json，
    # 不再跟踪入库；2026-11-24 多机无中心仿真裁定 6h→2h：每台机独立按自身节奏 2h 刷新，
    # 配合平台 created_at/removed_at 对称因果新鲜度守卫，三机跨机乒乓降 98%、热模型 P90 降 21%）。
    {"name": "a6api-channels", "script": "scripts/a6api_route_pin.py",
     "args": ["refresh-channels"], "interval_s": 7200, "timeout_s": 300},
    # 现象自动断流与恢复巡检（2026-12-14 用户裁定）：批量欠费/预扣失败/凭据失效账号
    # 立即断流（冷却 + 摘出路由候选 + plugin-auth disabled 标记），固定几分钟重试探针，
    # 恢复即自动放出。interval 60s = 随维护轮常驻，现象即时断流；重试按自身 cooldown 节流。
    {"name": "test-guard", "script": "scripts/a6api_test_guard.py",
     "args": ["--json"], "interval_s": 60, "timeout_s": 90},
    # 登录态站**模型列表**刷新（2026-11-20 用户裁定：列表与价格分开）。
    # 列表走 API：各站 /v1/models（各自 key）或公开 /public-api/pricing；价格仍走浏览器登录态（本阶段不碰价格）。
    {"name": "station-models", "script": "scripts/station_models_sync.py",
     "args": [], "interval_s": 86400, "timeout_s": 180},
    # 每日滚动清理 Magpie 运行期短命缓存/日志/旧备份（可选宿主脚本 scripts/cleanup.py）：
    # 独立部署无此脚本时由 STAGES 自动裁剪；运行期若脚本缺失或 MAGPIE_EPHEMERA_GC=0/false/no/off 亦优雅跳过，不降级整体状态。
    {"name": "ephemera-gc", "script": "scripts/cleanup.py",
     "args": ["--ephemera-only"], "interval_s": 86400, "timeout_s": 300},
    # 跨站（A6API vs 9key）每小时缓存加权比价、单写主节点 9key 池自愈、低余额提醒与运行态 group 热收敛（绝不改 Git 模板）：
    {"name": "cross-station-groups", "script": "scripts/cross_station_groups.py",
     "args": ["--json", "--sync-9key-pools", "--writer-only", "--apply-runtime-groups"],
     "interval_s": 3600, "timeout_s": 240},
)
# 独立仓库模式自动裁剪宿主专属脚本（pricing-drift / skills-refresh / station-models / pool-price-sentinel / ephemera-gc），
# 宿主模式（脚本在位）保持全量阶段。
STAGES: tuple[dict, ...] = tuple(
    _s for _s in _ALL_STAGES if (REPO_ROOT / _s["script"]).is_file()
)

# exit code → 阶段状态；未列出的（≥2）一律 error。
EXIT_STATUS = {0: "ok", 1: "findings"}
# 顶层 status → 进程退出码（与宿主 profiles/magpie/a6api-router/index.mjs::EXIT_BY_STATUS
# 同口径）：degraded 是 findings 语义（照常跑了但没跑全，非故障）→ 1；只有 error 是 2。
EXIT_BY_STATUS = {"healthy": 0, "disabled": 0, "busy": 0,
                  "findings": 1, "degraded": 1, "error": 2}


def _iso(ts: float | None = None) -> str:
    stamp = datetime.datetime.now().astimezone() if ts is None else datetime.datetime.fromtimestamp(ts).astimezone()
    return stamp.isoformat(timespec="seconds")


def _owner_host() -> str:
    return socket.gethostname()


def _policy_revision() -> str:
    """阶段表 + 阈值口径的短指纹（改表即变，便于宿主侧对账）。"""
    blob = json.dumps([{k: s.get(k) for k in ("name", "script", "args", "interval_s",
                                              "schedule", "member_write")}
                       for s in STAGES], sort_keys=True, ensure_ascii=False)
    return hashlib.sha1(blob.encode("utf-8")).hexdigest()[:8]


def packet_error_code(status: str, stages: dict) -> str:
    """顶层错误码（见 docs/ERROR_CODES.md）：MAINT-<KIND>；故障优先暴露阶段子类。"""
    if status == "disabled":
        return "MAINT-DISABLED"
    if status == "busy":
        return "MAINT-BUSY"
    if status == "error":
        codes = {str(s.get("error_code") or "") for s in stages.values()}
        if any(c.endswith("-TIMEOUT") for c in codes):
            return "MAINT-STAGE-TIMEOUT"
        if any(c.endswith("-UNEXECUTABLE") for c in codes):
            return "MAINT-STAGE-UNEXECUTABLE"
        return "MAINT-STAGE-ERROR"
    if status == "degraded":
        return "MAINT-DEGRADED"
    if status == "findings":
        return "MAINT-FINDINGS"
    return "MAINT-OK"


def build_packet(*, run_id: str, started_at: str, status: str, stages: dict,
                 alerts: list, apply_enabled: bool, extra: dict | None = None) -> dict:
    """完成包（index.mjs validatePacket 契约：schema_version/job/run_id/owner_host/
    policy_revision/started_at/finished_at/status/alerts/completeness 全在）。

    顶层 status 收口到 `{healthy, findings, degraded, error, disabled, busy}`：
    历史调用方传 `ok` 一律归一成 `healthy`（宿主 validatePacket 白名单不认 `ok`，
    `ok` 只允许留在**阶段**状态里）。
    """
    status = "healthy" if status in ("ok", "healthy") else status
    # completeness：只有「本轮根本没跑」才是 none（人工停用 / 单飞让出）；`degraded` 是
    # 照常跑完了（只是有阶段没跑全），仍是 full；有阶段 error 才是 partial。
    completeness = "full"
    if status in ("disabled", "busy"):
        completeness = "none"
    elif any(
        str(s.get("status")) == "error"
        or (s.get("skipped") and str(s.get("status")) != "ok")
        for s in stages.values()
    ):
        # 未跑（预算耗尽或账号门控降级跳过）与故障一样是「本轮没跑全」：不许记 full；
        # 仅无活跃模型时的正常空闲跳过（status="ok", skipped=True）不算残缺。
        completeness = "partial"
    packet = {
        "schema_version": SCHEMA_VERSION, "job": JOB_NAME, "run_id": run_id,
        "owner_host": _owner_host(), "policy_revision": _policy_revision(),
        "started_at": started_at, "finished_at": _iso(), "status": status,
        "completeness": completeness, "stages": stages, "alerts": alerts,
        "error_code": packet_error_code(status, stages),
        "apply": "on" if apply_enabled else "off",
        "armed": apply_enabled, "dry_run": not apply_enabled,
    }
    if extra:
        packet.update(extra)
    return packet


def load_state(path: Path | None = None) -> dict:
    path = STATE_PATH if path is None else path
    try:
        data = json.loads(path.read_text(encoding="utf-8"))
    except (OSError, json.JSONDecodeError):
        return {}
    return data if isinstance(data, dict) else {}


def save_state(state: dict, path: Path | None = None) -> None:
    path = STATE_PATH if path is None else path
    path.parent.mkdir(parents=True, exist_ok=True, mode=0o700)
    tmp = path.with_suffix(path.suffix + f".tmp.{os.getpid()}")
    tmp.write_text(json.dumps(state, ensure_ascii=False, separators=(",", ":")), encoding="utf-8")
    os.chmod(tmp, 0o600)
    os.replace(tmp, path)


def _ensure_private_dir(path: Path) -> None:
    """确保目录存在；缺失的层级按 0700 逐层建立（不动已存在的目录权限）。"""
    if path.is_dir():
        return
    missing: list[Path] = []
    probe = path
    while not probe.is_dir():
        missing.append(probe)
        if probe.parent == probe:
            break
        probe = probe.parent
    for target in reversed(missing):
        try:
            os.mkdir(target, 0o700)
        except FileExistsError:
            continue
        with contextlib.suppress(OSError):
            os.chmod(target, 0o700)  # umask 可能削弱 mkdir 的 mode


def try_acquire_lock(path: Path | None = None) -> int | None:
    """跨进程单飞锁：拿到返回 fd，被别人持有返回 None（不等待）。

    `flock(LOCK_EX|LOCK_NB)` 挂在 open file description 上——同进程另开 fd 也算冲突，
    因此可以在单测里用第二个 fd 模拟「另一个进程正在跑」。父目录不存在则按 0700 创建。
    """
    path = LOCK_PATH if path is None else path
    _ensure_private_dir(path.parent)
    # O_CLOEXEC：锁 fd 绝不进子进程（阶段子进程即便被 exec 也不继承这把锁）。
    fd = os.open(path, os.O_RDWR | os.O_CREAT | os.O_CLOEXEC, 0o600)
    try:
        fcntl.flock(fd, fcntl.LOCK_EX | fcntl.LOCK_NB)
    except OSError as exc:
        os.close(fd)
        # 只有「别人持有」算 busy；EBADF/EIO 等真故障必须抛出，不能伪装成让出。
        if exc.errno not in (errno.EACCES, errno.EAGAIN, errno.EWOULDBLOCK):
            raise
        return None
    os.chmod(path, 0o600)
    # 持锁者身份留痕（诊断 busy 用，尽力而为）：截断后写入 pid。
    with contextlib.suppress(OSError):
        os.lseek(fd, 0, os.SEEK_SET)
        os.ftruncate(fd, 0)
        os.write(fd, f"{os.getpid()}\n".encode("utf-8"))
    return fd


def release_lock(fd: int | None) -> None:
    """释放并关闭锁 fd（幂等：None 直接返回）。"""
    if fd is None:
        return
    try:
        fcntl.flock(fd, fcntl.LOCK_UN)
    except OSError:
        pass
    finally:
        os.close(fd)


def lock_holder_pid(path: Path | None = None) -> int | None:
    """尽力读出持锁进程 pid（持锁者刚截断写入；读不到返回 None）。"""
    path = LOCK_PATH if path is None else path
    try:
        raw = path.read_text(encoding="utf-8").strip()
    except OSError:
        return None
    return int(raw) if raw.isdigit() else None


@contextlib.contextmanager
def _sigterm_as_exit():
    """SIGTERM/SIGINT → SystemExit，让锁的 try/finally 一定跑到。

    （SIGKILL 无法拦截，但内核会在进程退出时释放 flock，锁同样不会泄漏。）
    非主线程装不了 signal handler，此时跳过，不阻断主流程。
    """
    def _handler(signum: int, _frame) -> None:
        raise SystemExit(128 + signum)

    previous: dict[int, Any] = {}
    for signum in (signal.SIGTERM, signal.SIGINT):
        try:
            previous[signum] = signal.getsignal(signum)
            signal.signal(signum, _handler)
        except (ValueError, OSError):  # 非主线程 / 不支持
            previous.pop(signum, None)
    try:
        yield
    finally:
        for signum, handler in previous.items():
            with contextlib.suppress(ValueError, OSError):
                signal.signal(signum, handler)


# ---- 节奏与成员写状态机（纯函数：给定 now/host/state 判定，单测直接调这些） ----

def host_stagger_seconds(host: str) -> int:
    """hostname → 本机每小时的起点偏移（0–59 分整；同机恒同值、各机分散）。

    用 sha256 而不是内置 `hash()`：后者受 PYTHONHASHSEED 影响，跨进程/跨版本会变，
    多机与跨轮口径就不自洽了。
    """
    digest = hashlib.sha256((host or "").strip().lower().encode("utf-8")).digest()
    return (int.from_bytes(digest[:4], "big") % STAGGER_MINUTES) * 60


def normal_round_slot(now_ts: float, host: str) -> int:
    """本机「每小时时隙」编号：时隙边界落在 `t ≡ stagger (mod 3600)`。"""
    return int((now_ts - host_stagger_seconds(host)) // NORMAL_ROUND_S)


def normal_round_due(state: dict, now_ts: float, host: str) -> bool:
    """普通轮是否到期：每台机每小时一次，起点按 hostname 错开到 0–59 分。

    时隙编号推进即到期（同机起点固定 `:MM`，跨机天然错开）；首次运行（无记账）立即到期
    ——否则新装机的第一次成员核对要白等一小时。
    """
    last = float((state.get(APPLY_STATE_KEY) or {}).get("last_run_ts") or 0)
    if last <= 0:
        return True
    return normal_round_slot(now_ts, host) > normal_round_slot(last, host)


_RETRY_AFTER_RE = re.compile(r"retry[-_ ]?after\W{0,4}(\d{1,5})", re.IGNORECASE)
# 限流/上游不可用的识别标记。`429` 本身就是限流码；`503` 只在服务不可用语境下算，
# 避免把日志里的渠道编号/毫秒数误判成限流（那会把下一轮写白白推迟）。
_RATE_LIMIT_RE = re.compile(
    r"\b429\b|too many requests|rate[-_ ]?limit"
    r"|HTTP[ /]503\b|\b503\b[^\n]{0,20}(?:unavailable|busy|temporar|服务不可用|暂不可用)"
    r"|service temporarily unavailable|服务不可用",
    re.IGNORECASE)


def parse_retry_after(text: str) -> int | None:
    """从失败文本里读 `Retry-After`（秒）；缺失/非法/超 24h 一律 None。"""
    match = _RETRY_AFTER_RE.search(text or "")
    if not match:
        return None
    with contextlib.suppress(ValueError):
        value = int(match.group(1))
        if 0 < value <= 86400:
            return value
    return None


def is_rate_limited(text: str) -> bool:
    """失败文本是否属于 429/503 限流（可退避重试，不算故障）。"""
    return bool(_RATE_LIMIT_RE.search(text or ""))


#: 写结果不明（可能已生效也可能没生效）→ 下一轮先读回。只认真正的「不知道」，
#: 参数/凭据类明确失败不算（那类重跑不会变好，只会掩盖错误）。
AMBIGUOUS_WRITE_MARKERS = ("timeout", "timed out", "读回", "无法确认", "未确认",
                           "unknown", "结果不明", "不一致")


def _entry_text(entry: dict | None) -> str:
    """阶段条目里的失败文本（stderr 优先的 `error` + 摘要 tail）。"""
    if not isinstance(entry, dict):
        return ""
    return "\n".join(str(part or "") for part in (
        entry.get("error"), (entry.get("summary") or {}).get("tail")))


def write_outcome_of(entry: dict) -> str:
    """成员写阶段结果分类：`ok` / `rate_limited` / `ambiguous` / `failed` / `skipped`。"""
    status = str((entry or {}).get("status") or "")
    if status in ("ok", "findings", "healthy"):
        return "ok"
    if (entry or {}).get("skipped"):
        return "skipped"          # 本轮预算耗尽：根本没起进程，不算写失败
    if status != "error":
        return "ambiguous"        # degraded 等中间态：可能只写了一半
    text = _entry_text(entry)
    if is_rate_limited(text):
        return "rate_limited"
    if any(marker in text.lower() for marker in AMBIGUOUS_WRITE_MARKERS):
        return "ambiguous"
    return "failed"


def mark_deferred(entry: dict, reason: str, retry_after_s: int | None = None) -> dict:
    """把写阶段条目改写成「本轮 deferred」：`degraded` 而不是 `error`（没写平台≠故障）。"""
    out = {k: v for k, v in (entry or {}).items() if k != "_transient"}
    out["status"] = "degraded"
    out["deferred"] = True
    out["defer_reason"] = reason
    out["error_code"] = stage_error_code(APPLY_STATE_KEY, "degraded", "DEFERRED")
    if retry_after_s is not None:
        out["retry_after_s"] = int(retry_after_s)
    return out


def record_write_outcome(members_state: dict, now_ts: float, entry: dict,
                         models: Sequence[str], outcome: str | None = None) -> dict:
    """把一次成员写（或读回）的结果落进 state.json 的 `route-members` 条目（纯函数）。

    - `rate_limited` → `retry_until = now + Retry-After`（缺省 300s），下一轮重算；
    - `ambiguous` → `readback_required`（下一轮先读回，doctor 可结清）；
    - `ok` → 清退避/读回标记。
    """
    st = dict(members_state or {})
    kind = outcome or write_outcome_of(entry)
    st["last_run_ts"] = int(now_ts)
    st["last_outcome"] = kind
    if kind == "rate_limited":
        retry_after = parse_retry_after(_entry_text(entry)) or DEFAULT_RETRY_AFTER_S
        st["retry_until"] = int(now_ts) + retry_after
        st["retry_after_s"] = retry_after
        st["readback_required"] = False   # 平台拒收：写确定没发生，不用读回
        st["defer_reason"] = "rate_limited"
    elif kind == "ambiguous":
        st["readback_required"] = True
        st["defer_reason"] = "write_result_unknown"
        st.pop("retry_until", None)
        st.pop("retry_after_s", None)
    else:
        st.pop("retry_until", None)
        st.pop("retry_after_s", None)
        st["readback_required"] = False
        st.pop("defer_reason", None)
    return st


_MODEL_TOKEN_RE = re.compile(r"^[A-Za-z0-9][A-Za-z0-9._:/+\-]*$")


def _model_after(line: str, marker: str) -> str | None:
    """`[MARKER] <model> ...` 里的模型名；不像模型名就不猜。"""
    if marker not in line:
        return None
    rest = line.split(marker, 1)[1].strip()
    token = rest.split()[0].strip("：:,，") if rest else ""
    return token if _MODEL_TOKEN_RE.match(token) else None


_MODEL_HEADER_RE = re.compile(r"^\[([A-Za-z0-9][A-Za-z0-9._:/+\-]*)\]")
#: `[xxx]` 行里不是「模型段落标题」的固定标记（doctor/plan 的状态前缀）。
_MARKER_HEADS = {"ok", "unknown", "degraded", "pool-empty", "missing", "doctor"}
_EVIDENCE_STALE_MARKERS = ("证据不足", "证据过期", "报价过期", "太旧", "stale_gates")
_UNKNOWN_MARKERS = ("无法判定", "unknown_gate", "成员面不可判定", "池模式不可判定")


def _add_global(issues: list[str], reason: str) -> None:
    """全局异常去重（点不到模型名的那一类才允许进这里）。"""
    if reason not in issues:
        issues.append(reason)


#: 平台伪池对象：订阅里存在 `model_name` 字面 "auto" 的条目（2026-11-29 会诊 R5；
#: state.json 实证 `model_modes['auto']='manual'`）。它不是 models.yml 里我们的模型。
PSEUDO_MODEL_NAMES = frozenset({"auto"})


def our_models_set() -> frozenset[str]:
    """我们的模型 id 集合（`a6api_scope.our_models()` 真源）；解析失败 → 空集。

    空集 = 证据归因全被过滤 → `apply_gate` 判无证据不写（fail-closed）。models.yml
    是仓库文件，缺失/损坏时宁可不写路由，也不按平台伪对象（"auto"）写配置。
    """
    try:
        return frozenset(a6api_scope.our_models())
    except Exception:  # noqa: BLE001 — 证据过滤不许把异常升级成整轮崩溃
        return frozenset()


def _governable(model: str | None, ours: "frozenset[str] | None") -> bool:
    """该模型名是否属于治理面：伪对象恒拒；`ours`（非 None）时额外要求在清单内。

    默认（ours=None）只过滤字面伪对象 `PSEUDO_MODEL_NAMES`，保持合成证据/测试夹具
    可归因；生产调用点显式传 `our_models_set()`，外来的模型名与伪对象一并不给证据。
    """
    return bool(model) and model not in PSEUDO_MODEL_NAMES and (ours is None or model in ours)


def pool_evidence(text: str, *, ours: "frozenset[str] | None" = None) -> dict:
    """从 route_pin 的 stdout 抽池模式/成员证据（唯一真源仍是 route_pin 的 `pool_mode`）。

    **逐模型归属**是本函数的核心：能点名的异常进 `model_issues`（只挡该模型），点不到名
    的才进 `global_issues`（全局 fail-closed）。解析面：

      · `[UNKNOWN] <model> ...` → 该模型 unknown；没有模型名的「池模式不可判定」→ 全局；
      · `[POOL-EMPTY] <model>`（手动成员 0 条）/ `[DEGRADED] <model>`（可调度 < 下限）
        → 该模型需快速修复（成员身份可判，属可修的降级，不是 unknown）；
      · `[ok] <model> auto 池 matched=...` → auto 证据；
        `[ok] <model> 成员 N 条，可调度 M 条` → manual 证据；
      · plan 的逐模型段落标题 `[<model>] ...`：段内「证据不足/太旧」→ 该模型
        `evidence_stale`；段内「无法判定/unknown_gate」→ 该模型 unknown；
        `needs_provisioning` → 该模型无订阅（不写）；
      · 不在任何模型段落里的「⚠ 报价证据不足 …」→ `global_issues=["plan_degraded"]`
        （全局市场证据问题：只暂停普通优化，不冻结可用性修复）；
      · 机器可读 `"pool_mode": "..."` 优先；其中 `unknown` 无模型归属时按全局处理；
      · **归因白名单**：`ours`（默认 `our_models_set()`）之外的模型名与字面伪对象
        `PSEUDO_MODEL_NAMES`（"auto"）整段忽略——平台伪池对象/外来订阅的证据绝不进
        `model_modes`/`empty_models`，否则 maintenance 会把它们塞进 `apply --models`。
    """
    evidence: dict[str, Any] = {
        "modes": {"manual": 0, "auto": 0, "unknown": 0},
        "model_modes": {}, "model_issues": {}, "global_issues": [],
        "unknown_models": [], "degraded_models": [], "empty_models": [],
        "unattributed": 0, "degraded": False, "observed": 0,
    }
    model_modes: dict[str, str] = evidence["model_modes"]
    model_issues: dict[str, str] = evidence["model_issues"]
    global_issues: list[str] = evidence["global_issues"]
    ours_set = frozenset(ours) if ours is not None else None
    current_model: str | None = None
    foreign_model = False
    for raw in (text or "").splitlines():
        line = raw.strip()
        if not line:
            continue
        if foreign_model:
            # 外来/伪对象段落里的任何标记都不属于治理面：不归因、不当全局异常。
            continue
        for mode in re.findall(r'"pool_mode"\s*:\s*"(manual|auto|unknown)"', line):
            evidence["modes"][mode] += 1
            evidence["observed"] += 1
            if current_model:
                prev = model_modes.get(current_model)
                model_modes[current_model] = mode if prev is None or prev == mode else "unknown"
                if mode == "unknown":
                    model_issues.setdefault(current_model, "pool_mode_unknown")
                # auto 池允许写（config 收敛 + 证据硬删；策略删由 route_pin
                # policy_remove 门拦，2026-11-27 会诊决议 A2）——不再 blocked。
            else:
                evidence["unattributed"] += 1
                if mode == "unknown":
                    _add_global(global_issues, "pool_mode_unknown")
        header = _MODEL_HEADER_RE.match(line)
        if header and header.group(1).lower() not in _MARKER_HEADS:
            name = header.group(1)
            foreign_model = not _governable(name, ours_set)
            current_model = None if foreign_model else name
            if foreign_model:
                continue
            # 新版 plan 的段落头带 `mode=manual|auto|unknown`（唯一真源的直接外显）：
            # 逐模型采用，避免只能靠 doctor 文本反推。
            mode_match = re.search(r"\bmode=([A-Za-z_]+)", line)
            if mode_match:
                mode = mode_match.group(1).lower()
                if mode in ("manual", "auto", "unknown"):
                    model_modes[current_model] = mode
                    evidence["modes"][mode] += 1
                    evidence["observed"] += 1
                    if mode == "unknown":
                        model_issues.setdefault(current_model, "pool_mode_unknown")
                    # auto 不再 blocked（决议 A2：config 收敛 + 证据硬删允许写）
        elif line.startswith("[doctor]"):
            current_model = None
            foreign_model = False
        if "[UNKNOWN]" in line or "池模式不可判定" in line or "成员面不可判定" in line:
            model = _model_after(line, "[UNKNOWN]")
            if model and not _governable(model, ours_set):
                continue
            evidence["modes"]["unknown"] += 1
            evidence["observed"] += 1
            if model:
                evidence["unknown_models"].append(model)
                model_modes[model] = "unknown"
                model_issues.setdefault(model, "pool_mode_unknown")
            else:
                _add_global(global_issues, "pool_mode_unknown")
            continue
        if "[POOL-EMPTY]" in line or "[DEGRADED]" in line:
            marker = "[POOL-EMPTY]" if "[POOL-EMPTY]" in line else "[DEGRADED]"
            model = _model_after(line, marker)
            if model and not _governable(model, ours_set):
                continue
            mode = "auto" if "auto 池" in line else "manual"
            evidence["modes"][mode] += 1
            evidence["observed"] += 1
            if model:
                bucket = ("empty_models" if marker == "[POOL-EMPTY]" else "degraded_models")
                evidence[bucket].append(model)
                model_modes[model] = mode
            continue
        if "[ok]" in line:
            model = _model_after(line, "[ok]")
            if model and not _governable(model, ours_set):
                continue
            if "auto 池" in line:
                evidence["modes"]["auto"] += 1
                evidence["observed"] += 1
                if model:
                    model_modes[model] = "auto"
            elif "成员" in line and "可调度" in line:
                evidence["modes"]["manual"] += 1
                evidence["observed"] += 1
                if model:
                    model_modes[model] = "manual"
            continue
        if "[missing]" in line:
            model = _model_after(line, "[missing]")
            if model and not _governable(model, ours_set):
                continue
            if model:
                model_issues.setdefault(model, "no_subscription")
            continue
        if any(marker in line for marker in _EVIDENCE_STALE_MARKERS):
            evidence["degraded"] = True
            if current_model:
                model_issues.setdefault(current_model, "evidence_stale")
            else:
                _add_global(global_issues, "plan_degraded")
            continue
        if any(marker in line for marker in _UNKNOWN_MARKERS):
            if current_model:
                model_modes.setdefault(current_model, "unknown")
                model_issues.setdefault(current_model, "pool_mode_unknown")
            else:
                _add_global(global_issues, "pool_mode_unknown")
            continue
        if current_model and "! blocked:" in line:
            reason = line.split("! blocked:", 1)[1].strip().split("（", 1)[0].strip()
            model_issues.setdefault(current_model, reason or "route_pin_blocked")
            continue
        if "needs_provisioning" in line and current_model:
            model_issues.setdefault(current_model, "no_subscription")
    return evidence


def _fresh(entry: dict | None, now_ts: float) -> bool:
    """阶段条目是否新鲜（`EVIDENCE_TTL_S` 内的模式/成员证据才算数）。"""
    if not isinstance(entry, dict):
        return False
    last = entry.get("last_run_ts")
    if last is None:
        return False
    with contextlib.suppress(TypeError, ValueError):
        return now_ts - float(last) <= EVIDENCE_TTL_S
    return False


GLOBAL_FAIL_REASONS = ("pool_mode_unknown", "pool_mode_unproven")


def apply_gate(plan_entry: dict | None, health_entry: dict | None, now_ts: float) -> dict:
    """模式门（**按模型隔离**）：返回本轮可写模型、被挡模型与全局阻断理由。

    ```python
    {"allowed": bool, "reason": str, "models": [...], "blocked": {model: reason},
     "optimization_blocked": str | None, "repair_models": [...]}
    ```

    规则（fail-closed 只针对点不到名的那一类）：
      · 点不到模型的 unknown（「池模式不可判定」无 `[UNKNOWN] <model>`）→ 全局不写；
      · 点得到模型的 unknown/auto/no_subscription/证据过期 → **只挡该模型**；
        `blocked` 里的模型绝不会进 `--models`（收窄写范围）；
      · 过期证据只挡它覆盖到的模型；同一模型若另有新鲜 manual 证据则照常可写；
      · `models` 为空 = 不收窄（只在没有任何逐模型阻断、且全局 manual 证据成立时）；
      · plan 的市场级「证据不足」→ `optimization_blocked="plan_degraded"`：只暂停普通
        优化轮，不冻结别的模型的空池/降级快速补位；
      · 有任何逐模型阻断但无法给出 allowlist（只剩全局 manual 证据）→
        `pool_mode_scope_unknown`，不做「全量写」——那会误写未知模型。
    """
    modes = {"manual": 0, "auto": 0, "unknown": 0}
    model_modes: dict[str, str] = {}
    model_issues: dict[str, str] = {}
    global_issues: list[str] = []
    repair_models: list[str] = []
    unattributed = 0
    observed = 0

    def _evidence_of(entry: dict | None) -> dict | None:
        evidence = ((entry or {}).get("summary") or {}).get("evidence") if isinstance(entry, dict) else None
        return evidence if isinstance(evidence, dict) else None

    fresh_entries = []
    stale_entries = []
    for entry, is_plan in ((plan_entry, True), (health_entry, False)):
        evidence = _evidence_of(entry)
        if evidence is None:
            continue
        (fresh_entries if _fresh(entry, now_ts) else stale_entries).append((evidence, is_plan))
    for evidence, is_plan in fresh_entries:
        observed += 1
        for key in modes:
            modes[key] += int((evidence.get("modes") or {}).get(key) or 0)
        for model, mode in (evidence.get("model_modes") or {}).items():
            model = str(model)
            mode = str(mode)
            prev = model_modes.get(model)
            model_modes[model] = mode if prev is None or prev == mode else "unknown"
        for model, issue in (evidence.get("model_issues") or {}).items():
            model_issues.setdefault(str(model), str(issue))
        for issue in evidence.get("global_issues") or []:
            _add_global(global_issues, str(issue))
        unattributed += int(evidence.get("unattributed") or 0)
        if not is_plan:
            for key in ("empty_models", "degraded_models"):
                for model in evidence.get(key) or []:
                    name = str(model)
                    if name not in repair_models:
                        repair_models.append(name)
    for evidence, _is_plan in stale_entries:
        # 过期证据只阻断它覆盖到的模型；已有新鲜 manual 证据的模型不受影响。
        stale_models = set(evidence.get("model_modes") or {})
        stale_models.update(str(m) for m in (evidence.get("model_issues") or {}))
        for key in ("unknown_models", "degraded_models", "empty_models"):
            stale_models.update(str(m) for m in evidence.get(key) or [])
        for model in stale_models:
            if model_modes.get(model) == "manual":
                continue
            model_issues.setdefault(model, "evidence_stale")

    blocked: dict[str, str] = dict(model_issues)
    for model, mode in model_modes.items():
        if mode == "unknown":
            blocked.setdefault(model, "pool_mode_unknown")
        # auto 池允许写（config 收敛 + 证据硬删）：策略删由 route_pin 的
        # policy_remove 门拦（2026-11-27 会诊决议 A2），maintenance 不再整段 block。
    write_models = sorted(m for m, mode in model_modes.items()
                          if mode in ("manual", "auto") and m not in blocked)
    global_fail = next((issue for issue in global_issues if issue in GLOBAL_FAIL_REASONS), None)
    result: dict[str, Any] = {
        "allowed": False, "reason": "", "models": [], "blocked": blocked,
        "optimization_blocked": ("plan_degraded" if "plan_degraded" in global_issues else None),
        "repair_models": repair_models,
    }
    if global_fail:
        result["reason"] = global_fail
        return result
    if not observed:
        result["reason"] = "pool_mode_unproven"
        return result
    if blocked and write_models:
        result.update(allowed=True, reason="manual_partial", models=write_models)
        return result
    if blocked:
        if unattributed > 0:
            # 有全局（无模型归属）manual 证据、但阻断面无法用 --models 表达：宁可本轮不写。
            result["reason"] = "pool_mode_scope_unknown"
        else:
            reasons = set(blocked.values())
            result["reason"] = ("pool_mode_unknown" if "pool_mode_unknown" in reasons
                                else sorted(reasons)[0])
        return result
    if write_models:
        result.update(allowed=True, reason="manual", models=write_models)
        return result
    if unattributed > 0:
        # 全局 manual（无逐模型清单）：不收窄，全量写是安全的（没有任何已知异常模型）。
        result.update(allowed=True, reason="manual_all", models=[])
        return result
    if modes["auto"] > 0 and not write_models and unattributed <= 0:
        # auto 池允许写；此分支只剩「全 auto 且全部被其他 issue 阻断」时兜底
        result["reason"] = "pool_mode_auto"
        return result
    result["reason"] = "pool_mode_unproven"
    return result


def health_readback(members_state: dict, health_entry: dict | None, now_ts: float) -> dict:
    """doctor 的手动成员读回可判 → 结清上一轮「写结果不明」标记。

    读回证据必须是本轮/新鲜的手动成员面；UNKNOWN（读不到）不能结清，auto 池的成员面
    本来就不是我们要写的对象（结清了也不会写）。
    """
    st = dict(members_state or {})
    if not st.get("readback_required"):
        return st
    evidence = ((health_entry or {}).get("summary") or {}).get("evidence")
    if not isinstance(evidence, dict):
        return st
    modes = evidence.get("modes") or {}
    if int(modes.get("unknown") or 0) > 0 or int(modes.get("manual") or 0) <= 0:
        return st
    st["readback_required"] = False
    st["readback_confirmed_ts"] = int(now_ts)
    return st


#: 这些 deferred 原因值得进完成包/告警（每原因每轮上限一次，别把 60s 空轮刷成告警风暴）。
REPORT_DEFER_REASONS = ("backoff", "readback", "pool_mode_unknown", "pool_mode_unproven",
                        "pool_mode_auto", "pool_mode_scope_unknown", "plan_degraded",
                        "write_result_unknown")


def note_deferral(members_state: dict, now_ts: float, reason: str) -> tuple[bool, dict]:
    """deferred 报告节流：同一原因每普通轮周期至多报一次（返回 (是否报告, 新状态)）。"""
    st = dict(members_state or {})
    if reason not in REPORT_DEFER_REASONS:
        return False, st
    last = (st.get("last_deferred") or {}).get(reason) or 0
    if now_ts - float(last) < NORMAL_ROUND_S:
        return False, st
    reports = dict(st.get("last_deferred") or {})
    reports[reason] = int(now_ts)
    st["last_deferred"] = reports
    return True, st


def _daily_full_due(state: dict, now_ts: float) -> bool:
    """每日全量轮是否到期：state 无成功记录或距上次成功 ≥ DAILY_FULL_INTERVAL_S。"""
    rec = (state or {}).get(DAILY_FULL_STATE_KEY)
    if not isinstance(rec, dict):
        return True
    last = rec.get("last_ok_ts") or rec.get("last_run_ts") or 0
    try:
        last = float(last)
    except (TypeError, ValueError):
        return True
    return now_ts - last >= DAILY_FULL_INTERVAL_S


def members_decision(state: dict, now_ts: float, *, apply_enabled: bool, due: bool,
                     plan_entry: dict | None, health_entry: dict | None) -> dict:
    """本轮是否跑成员写、以什么理由、收窄到哪些模型（纯函数；`run()` 只负责执行）。

    判定顺序（先安全后收益）：
      ① 总开关关（`MAGPIE_A6_ROUTE_APPLY=0`）→ `apply_disabled`（只读阶段照常跑）；
      ② 退避窗口内（429/503 的 Retry-After）→ `backoff`，下一轮重算；
      ③ 模式门**按模型**判定：只有全局性异常（点不到模型名的 unknown）才整轮不写；
         点得到模型的 unknown/auto/证据过期只从 `models` 里剔除，其它模型照常；
      ④ 上一轮写结果不明 → `readback`（先读回：同一命令会先 GET 再决定写什么）；
      ⑤ 普通轮到点（每小时/错开起点，且无市场级证据问题）→ `scheduled`；
      ⑥ 有可修的降级/空池模型且诊断证据较上次已成功修复更新 → `fast_repair`（`--models` 收窄；
         同态证据去重防 60s 节拍反复空转，不设硬时间配额）；
         plan 的全局「证据不足」只挡普通轮，**不挡**这条可用性修复通道；
      ⑦ 否则 `not_due`（零写）。
    """
    st = dict((state or {}).get(APPLY_STATE_KEY) or {})
    st = health_readback(st, health_entry, now_ts)
    gate = apply_gate(plan_entry, health_entry, now_ts)
    repair_candidates = [m for m in gate["repair_models"] if m not in gate["blocked"]]
    evidence_ts = max(
        int((plan_entry or {}).get("last_run_ts") or 0),
        int((health_entry or {}).get("last_run_ts") or 0),
    )
    already_repaired_same_evidence = (
        evidence_ts > 0
        and st.get("last_outcome") == "ok"
        and int(st.get("last_run_ts") or 0) >= evidence_ts
    )
    allowed = [] if already_repaired_same_evidence else list(repair_candidates)
    scope = list(gate["models"])          # 空 = 不收窄（仅在全局 manual 且无阻断时成立）
    if scope:
        allowed = [m for m in allowed if m in scope]
    decision: dict[str, Any] = {"run": False, "reason": "", "models": [],
                                "blocked_models": dict(gate["blocked"]),
                                "report": False, "gate": gate}
    if not apply_enabled:
        decision["reason"] = "apply_disabled"
    elif int(st.get("retry_until") or 0) > now_ts:
        decision["reason"] = "backoff"
    elif not gate["allowed"]:
        decision["reason"] = gate["reason"]
    elif st.get("readback_required"):
        decision["run"], decision["reason"] = True, "readback"
        decision["models"] = scope
    elif due and not gate["optimization_blocked"]:
        decision["run"], decision["reason"] = True, "scheduled"
        decision["models"] = scope
    elif allowed:
        decision["run"], decision["reason"] = True, "fast_repair"
        decision["models"] = allowed
    elif due and gate["optimization_blocked"]:
        decision["reason"] = "plan_degraded"
    else:
        decision["reason"] = "not_due"
    # deferred 报告节流：每原因每普通轮周期至多一次（60s 空轮不许刷告警）。
    if not decision["run"]:
        decision["report"], st = note_deferral(st, now_ts, decision["reason"])
    decision["state"] = st
    return decision


def _stage_effective_interval(stage: dict, state: Mapping[str, Any]) -> float:
    """阶段有效调度间隔：上次 error 时启用有界退避重试，避免长间隔阶段静默沉睡数小时。"""
    base_interval = float(stage["interval_s"])
    rec = (state or {}).get(stage["name"])
    if isinstance(rec, Mapping) and rec.get("status") == "error":
        try:
            streak = max(1, int(rec.get("fail_streak") or 1))
        except (TypeError, ValueError):
            streak = 1
        backoff = float(ERROR_RETRY_BACKOFF_S[min(streak - 1, len(ERROR_RETRY_BACKOFF_S) - 1)])
        return min(base_interval, backoff)
    return base_interval


def due_stages(state: dict, now_ts: float, force: bool = False,
               only: str | None = None, host: str | None = None) -> list[dict]:
    """本轮该跑哪些阶段（纯函数：给定 now/host/state）。

    - `schedule="hourly_offset"`（成员写阶段）：每台机每小时一次，起点按 hostname 哈希
      错开到 0–59 分（`host_stagger_seconds`）；
    - 其余阶段按 `last_run_ts + interval_s` 到期；若上次执行 `status == "error"`，
      按 `ERROR_RETRY_BACKOFF_S` 有界退避重试（不超过 `interval_s`）；
    - `force` 忽略节奏（调试/验收用），`only` 只看单阶段。
    """
    host = _owner_host() if host is None else host
    chosen: list[dict] = []
    for stage in STAGES:
        if only and stage["name"] != only:
            continue
        if stage.get("always") or force:
            chosen.append(stage)
            continue
        if stage.get("schedule") == "hourly_offset":
            if normal_round_due(state, now_ts, host):
                chosen.append(stage)
            continue
        last = (state.get(stage["name"]) or {}).get("last_run_ts") or 0
        if now_ts - float(last) >= _stage_effective_interval(stage, state):
            chosen.append(stage)
    return chosen


def with_apply_switch(stages: list[dict], apply_enabled: bool) -> list[dict]:
    """按写侧总开关给平台写阶段加/摘 `--apply`（成员写阶段不在此列：它整段受门控）。"""
    out: list[dict] = []
    for stage in stages:
        name = stage.get("name")
        base_args = list(stage.get("args") or [])
        args = base_args
        if name in WRITE_STAGES:
            if apply_enabled and "--apply" not in base_args:
                args = [*base_args, "--apply"]
            elif not apply_enabled:
                args = [arg for arg in base_args if arg != "--apply"]
        out.append({**stage, "args": list(args)} if args != base_args else stage)
    return out


def last_entry(state: dict, name: str) -> dict | None:
    """把 state.json 里的阶段记账还原成条目形状（跨轮复用证据/读回判据）。"""
    record = (state or {}).get(name)
    if not isinstance(record, dict) or not record:
        return None
    return {"status": record.get("status") or "ok",
            "summary": record.get("last_summary") or {},
            "error_code": record.get("error_code"),
            "last_run_ts": record.get("last_run_ts")}


def _json_doc(text: str) -> dict:
    """解析阶段 stdout 的 JSON 文档（脚本输出是多行 pretty JSON，末行只有 `}`）。

    顺序：整段解析 → 从前置日志之后第一个顶层 `{` 起解析 → 末行兜底。
    """
    body = text.strip()
    if not body:
        return {}
    with contextlib.suppress(json.JSONDecodeError):
        doc = json.loads(body)
        if isinstance(doc, dict):
            return doc
    lines = body.splitlines()
    for idx, line in enumerate(lines):
        if line.strip() != "{":
            continue
        with contextlib.suppress(json.JSONDecodeError):
            doc = json.loads("\n".join(lines[idx:]))
            if isinstance(doc, dict):
                return doc
    with contextlib.suppress(json.JSONDecodeError):
        doc = json.loads(lines[-1])
        if isinstance(doc, dict):
            return doc
    return {}


def _stage_status(exit_code: int, stage: str, stdout: str) -> str:
    base = EXIT_STATUS.get(exit_code, "error")
    if base == "ok" and stage == "billing-guard":
        # billing-guard 的完成包自报 status（含 findings/degraded/disabled/busy）。
        # `busy` = guard 自己那把 runner 锁被别的实例持有（并发，不是人工停用、也不是故障）：
        # 阶段状态保留 `busy`（error_code 取 A6API-GUARD-BUSY 保真），聚合层再把它降成
        # 顶层 degraded —— 顶层 busy 仍然只由本模块的单飞锁分支产生。
        packet = _json_doc(stdout)
        if not packet:
            return "error"
        reported = str(packet.get("status") or "")
        if reported in ("healthy", "findings", "degraded", "disabled", "busy"):
            return reported if reported != "healthy" else "ok"
        return "error"
    return base


def _spend_watch_alerts_well_formed(raw: Any) -> bool:
    """spend-watch alerts 是否结构完整：list 且每条为 dict 并带非空 str `kind`。

    非 list / 含非 dict 条目 / 缺 kind（critical 分类结构）一律畸形——绝不滤剩空数组
    冒充 fresh「无 critical」；合法空 list 返回 True（真实无告警）。
    """
    return isinstance(raw, list) and all(
        isinstance(a, Mapping) and isinstance(a.get("kind"), str) and bool(a.get("kind"))
        for a in raw)

def _summary_of(stage: str, stdout: str) -> dict:
    """从阶段 stdout 抽摘要（容忍非 JSON / 多行）。"""
    text = stdout.strip()
    if not text:
        return {}
    tail = text.splitlines()[-1][:200]
    if stage in ("route-plan", "route-health"):
        # 池模式/成员证据（文本标记 + 机器可读 `pool_mode` 字段，见 pool_evidence）：
        # 写门、快速修复与读回都只读这一份，绝不从其它地方猜模式。
        return {"evidence": pool_evidence(text, ours=our_models_set()), "tail": tail}
    if stage == "route-prompt-inject":
        return _prompt_inject_summary(text, tail)
    payload = _json_doc(text)
    if not payload:
        return {"tail": tail}
    if stage == "spend-watch":
        # msg/severity 必须保留（2026-12-15）：此前只留 key/kind，数值证据在编排层被剥掉，
        # 完成包与用户可见面只剩 key、看不到「实际值 vs 阈值」——对齐 billing-guard 分支口径。
        # 无 `alerts` 键 = 证据缺失（错误包/非 JSON 输出），绝不编造空数组冒充
        # 「本轮无 critical」；摘要层如实缺键，终局由 spend_watch_critical_alerts 回落。
        if not isinstance(payload, dict) or "alerts" not in payload:
            return {"tail": tail, "balance_usd": (payload.get("balance_usd") if isinstance(payload, dict) else None)}
        alerts = payload.get("alerts")
        # 畸形摘要（alerts 非 list / 含非 dict 条目 / 条目缺 kind critical 结构）不得
        # 滤剩空数组冒充 fresh「无 critical」：与无键同口径不写 alerts 键，终局回落 prev。
        if not _spend_watch_alerts_well_formed(alerts):
            return {"tail": tail, "balance_usd": payload.get("balance_usd")}
        return {"alerts": [{"key": a.get("key"), "kind": a.get("kind"),
                            "severity": a.get("severity"), "msg": a.get("msg")}
                           for a in alerts if isinstance(a, dict)][:20],
                "balance_usd": payload.get("balance_usd")}
    if stage == "pool-price-sentinel":
        return {"status": payload.get("status"), "ok": payload.get("ok"),
                "checkedModels": payload.get("checkedModels"),
                "freshModels": payload.get("freshModels"),
                "alertCount": payload.get("alertCount"),
                **({"alerts": payload.get("alerts")} if isinstance(payload.get("alerts"), list) else {}),
                **({"error": payload.get("error")} if payload.get("error") else {})}
    if stage == "peak-profile":
        return {"models": len((payload.get("models") or {})),
                "generated_at": payload.get("generated_at")}
    if stage == "billing-guard":
        # 保留整包：runtime_health 的覆盖/降级断言要读 guard_coverage / actions / reads。
        # alerts 必须同时提升到 summary 顶层：编排层只读 `summary.alerts`，
        # 不提升会让 runway P0/P1、insufficient_quota 等资金告警永远到不了完成包与通知面
        # （2026-11-28 实证：余额耗尽前 8 分钟已算出 runway:critical，但告警被静默丢弃）。
        guard_alerts = payload.get("alerts") or []
        return {"packet": payload,
                "alerts": [{"key": a.get("key"), "kind": a.get("kind"),
                            "severity": a.get("severity"), "msg": a.get("msg"),
                            "scope": a.get("scope"), "reason": a.get("reason"),
                            **({"account": a.get("account")} if a.get("account") else {})}
                           for a in guard_alerts if isinstance(a, dict)][:20],
                **{k: payload.get(k) for k in ("status", "armed", "dry_run", "new_events", "degraded")
                   if k in payload}}
    return {}


_PROMPT_INJECT_BLOCKED_LINE_RE = re.compile(
    r"^\s*\[已拉黑-本轮\]\s+(?P<model>\S+)\s+#(?P<cid>\d+)\s+prompt=(?P<tokens>\d+)\s*$"
)
_PROMPT_INJECT_SUMMARY_RE = re.compile(
    r"prompt-inject-guard:\s+models=(?P<models>\d+)\s+probed=(?P<probed>\d+)\s+"
    r"flagged=(?P<flagged>\d+)\s+pending=(?P<pending>\d+)\s+"
    r"blocked=(?P<blocked>\d+)\s+mode=(?P<mode>\S+)"
)


def _prompt_inject_summary(text: str, tail: str) -> dict[str, Any]:
    """解析 `prompt-inject-guard` stdout，抽出本轮新拉黑渠道与告警。"""
    blocked_items: list[dict[str, Any]] = []
    alerts: list[dict[str, Any]] = []
    stats: dict[str, Any] = {}
    for line in text.splitlines():
        m_blk = _PROMPT_INJECT_BLOCKED_LINE_RE.match(line)
        if m_blk:
            model = m_blk.group("model")
            cid = int(m_blk.group("cid"))
            tokens = int(m_blk.group("tokens"))
            blocked_items.append({
                "model": model,
                "channel_id": cid,
                "prompt_tokens": tokens,
            })
            alerts.append({
                "kind": "prompt_inject_blocked",
                "key": f"{model}#{cid}",
                "msg": f"已自动拉黑提示词注入渠道 {model} #{cid}（prompt={tokens} tokens）",
            })
            continue
        m_sum = _PROMPT_INJECT_SUMMARY_RE.search(line)
        if m_sum:
            stats = {
                "models": int(m_sum.group("models")),
                "probed": int(m_sum.group("probed")),
                "flagged": int(m_sum.group("flagged")),
                "pending": int(m_sum.group("pending")),
                "blocked": int(m_sum.group("blocked")),
                "mode": m_sum.group("mode"),
            }
    return {"tail": tail, "blocked_items": blocked_items, "alerts": alerts, **stats}


STAGE_AREA = {"billing-guard": "A6API-GUARD", "spend-watch": "A6API-SPEND",
              "peak-profile": "A6API-PEAK", "route-plan": "A6API-ROUTE",
              "route-members": "A6API-ROUTE", "route-latency": "A6API-ROUTE",
              "route-bait": "A6API-ROUTE", "route-prompt-inject": "A6API-ROUTE",
              "pool-price-sentinel": "A6API-POOL-PRICE"}
STATUS_KIND = {"findings": "FINDINGS", "disabled": "DISABLED", "degraded": "DEGRADED",
               "busy": "BUSY", "error": "ERROR"}


def stage_error_code(stage: str, status: str, detail: str | None = None) -> str:
    """阶段错误码：`<AREA>-<KIND>`（KIND 见 docs/ERROR_CODES.md；正常阶段为 `<AREA>-OK`）。

    `detail` 用于区分故障子类（TIMEOUT/UNEXECUTABLE/PACKET），缺省按状态取 KIND。
    """
    area = STAGE_AREA.get(stage, "MAINT-STAGE")
    if status == "ok":
        return f"{area}-OK"
    kind = detail or STATUS_KIND.get(status, "ERROR")
    return f"{area}-{kind}"


def _ephemera_gc_skip_reason(stage: dict) -> str | None:
    """`ephemera-gc` 优雅跳过判据：环境变量显式停用或宿主脚本不存在。"""
    if stage.get("name") != "ephemera-gc":
        return None
    if env_get(EPHEMERA_GC_ENV).lower() in _FALSY_ENV_VALUES:
        return "disabled_by_env"
    if not (REPO_ROOT / stage["script"]).is_file():
        return "script_missing"
    return None


def run_stage(stage: dict, base: str | None, deadline: float | None = None) -> dict:
    """跑一个阶段。`deadline`（epoch 秒）是本轮剩余预算的硬边界（缺省取 `_ROUND_DEADLINE`，
    由 `run_stages` 在轮开始时设置——保持 `run_stage(stage, base)` 的既有调用契约不变）：

    - 剩余 ≤0：不起进程，直接 `degraded` + `MAINT-STAGE-BUDGET`（本轮跑不完就如实说没跑全，
      绝不让宿主超时把整轮 SIGTERM 成无包失败）；
    - 剩余不足阶段自身 timeout：按剩余时间收窄，超时仍按 `TIMEOUT` 记。
    """
    skip_reason = _ephemera_gc_skip_reason(stage)
    if skip_reason is not None:
        return {
            "status": "ok",
            "ms": 0,
            "exit_code": 0,
            "error_code": stage_error_code(stage["name"], "ok"),
            "summary": {"skip_reason": skip_reason},
            "skipped": True,
            "skip_reason": skip_reason,
        }
    if deadline is None:
        deadline = _ROUND_DEADLINE
    if deadline is not None:
        remaining = deadline - time.time()
        if remaining <= 0:
            return {"status": "degraded", "ms": 0, "exit_code": 0,
                    "error_code": stage_error_code(stage["name"], "degraded", "BUDGET"),
                    "summary": {}, "skipped": True,
                    "error": f"本轮预算耗尽（{ROUND_BUDGET_S}s），该阶段未运行"}
        stage = {**stage, "timeout_s": max(1, min(stage["timeout_s"], int(remaining)))}
    argv = [sys.executable, str(REPO_ROOT / stage["script"]), *stage["args"]]
    if base and stage["name"] in ("billing-guard", "spend-watch", "peak-profile",
                                  "route-plan", "route-members", "route-latency",
                                  "route-bait", "route-prompt-inject"):
        argv += ["--base", base]
    entry = _run_stage_once(stage, argv)
    # 瞬时故障复测（2026-11-19 用户裁定：连接错误不告警，靠自动重试兜底）：
    # 只在「跑起来但失败」且失败文本是网络类，且本轮耗时短（没白等一个超时窗）时
    # 重跑一次。凭据/代码/参数类失败不重试——重试只会把真故障拖成两倍墙钟。
    if entry["status"] == "error" and entry.get("_transient") and entry["ms"] <= TRANSIENT_RETRY_MAX_MS:
        time.sleep(TRANSIENT_RETRY_DELAY_S)
        retry = _run_stage_once(stage, argv)
        retry["attempts"] = 2
        retry["first_error"] = entry.get("error")
        entry = retry
    entry.pop("_transient", None)
    return entry


def _run_stage_once(stage: dict, argv: list[str]) -> dict:
    started = time.time()
    fault: str | None = None
    run_kwargs: dict[str, Any] = {
        "cwd": str(REPO_ROOT),
        "capture_output": True,
        "text": True,
        "timeout": stage["timeout_s"],
    }
    if _ACTIVE_RUN_ENV:
        merged_env = dict(os.environ)
        merged_env.update(_ACTIVE_RUN_ENV)
        run_kwargs["env"] = merged_env
    try:
        proc = subprocess.run(argv, **run_kwargs)
        stdout, stderr, code = proc.stdout, proc.stderr, proc.returncode
    except subprocess.TimeoutExpired as exc:
        stdout = exc.stdout.decode() if isinstance(exc.stdout, bytes) else (exc.stdout or "")
        stderr = f"timeout after {stage['timeout_s']}s"
        code, fault = 2, "TIMEOUT"
    except OSError as exc:  # 解释器/脚本不可用也算阶段失败，不吞
        stdout, stderr, code = "", f"{type(exc).__name__}: {exc}", 2
        fault = "UNEXECUTABLE"
    ms = int((time.time() - started) * 1000)
    status = _stage_status(code, stage["name"], stdout)
    summary = _summary_of(stage["name"], stdout)
    entry = {"status": status, "ms": ms, "exit_code": code,
             "error_code": stage_error_code(stage["name"], status, fault),
             "summary": summary}
    # billing-guard 整包**同时**提升到 entry 顶层：runtime_health._check_billing_guard 读
    # `stages["billing-guard"]["packet"]`（scripts/libs/runtime_health.py 约 2238 行
    # `stage.get("packet")`），此前只塞在 summary.packet 里 → 健康永远报
    # 「完成包缺 guard_coverage（覆盖不可证）」。summary.packet 保留兼容旧读方。
    if stage["name"] == "billing-guard" and isinstance(summary.get("packet"), dict):
        entry["packet"] = summary["packet"]
    if status == "error":
        # 失败原因优先取 stderr；阶段把原因写在完成包 `error` 里时（spend-watch/guard
        # 的网络/凭据故障）用它——否则 `exit 2` 这种文本既不可读也不可分类（瞬时重试
        # 判定要读真实原因）。
        detail = (stderr or "").strip()
        if not detail:
            detail = str((_json_doc(stdout) or {}).get("error") or "").strip()
        entry["error"] = detail[:400] or f"exit {code}"
        entry["_transient"] = _is_transient_failure(stderr, stdout, fault)
    return entry

# 瞬时（网络类）失败的识别标记：命中即在 run_stage 里重跑一次。
# 只认传输层/上游 5xx 文本——凭据、参数、代码、覆盖率类失败不重试。
TRANSIENT_MARKERS = (
    "网络错误", "SSL", "URLError", "handshake", "Connection reset", "EOF occurred",
    "timed out", "HTTP 500", "HTTP 502", "HTTP 503", "HTTP 504",
)
TRANSIENT_RETRY_MAX_MS = 180_000
TRANSIENT_RETRY_DELAY_S = 3.0

def _is_transient_failure(stderr: str, stdout: str, fault: str | None) -> bool:
    """失败是否属于「下一轮/重跑就好」的网络类瞬时故障。

    `fault` 非空（TIMEOUT/UNEXECUTABLE）一律不算：超时重跑只会把墙钟翻倍，
    不可执行重跑也不会变好。判定只看失败文本里的传输层/上游 5xx 标记。
    """
    if fault is not None:
        return False
    blob = f"{stderr or ''}\n{stdout or ''}"
    return any(marker in blob for marker in TRANSIENT_MARKERS)


def aggregate_status(stages: dict[str, dict]) -> str:
    """阶段状态 → 顶层状态（规则表见模块 docstring）。

    不变量（「自己变成暂停/禁用却仍显示正常」的根因修复）：
    - `error` / 未知状态优先（fail-loud）；
    - `busy`（billing-guard 的 runner 锁被别的实例持有）与「部分阶段被停用」都是
      **没跑成**、且**不是人工**停用 → `degraded`；顶层 `busy` 只由本模块单飞锁分支产生；
    - `disabled` 只有**每个**阶段都被人工 kill switch 关掉时才上浮，否则 `degraded`；
    - 空阶段集（什么都没跑）→ `degraded`，绝不当 healthy；
    - 顶层永不返回 `ok`（宿主 validatePacket 白名单不认，统一用 `healthy`）。
    """
    states = [str(entry.get("status") or "error") for entry in stages.values()]
    if not states:
        return "degraded"
    if "error" in states or not set(states) <= {"ok", "healthy", "findings",
                                                "degraded", "disabled", "busy"}:
        return "error"
    if "degraded" in states or "busy" in states:
        return "degraded"
    if "disabled" in states:
        return "disabled" if all(s == "disabled" for s in states) else "degraded"
    if "findings" in states:
        return "findings"
    return "healthy"


def kill_switch_active(path: Path | None = None, now_ts: float | None = None) -> tuple[bool, str | None]:
    """kill switch 是否生效；文件内容可为 ISO 时间戳（过期自动失效）或空（永久停用）。

    返回 (active, reason)。到期判定用 Asia/Shanghai 本地时间解析，解析失败按「永久停用」处理
    （宁可停用也不误跑），并在 reason 里写明解析失败。未显式传 path 且模块常量未被覆盖时，
    动态探测 `~/.cache/magpie/` 与 `~/.cache/dotai/` 两个目录。
    """
    from .._compat import kill_switch_candidates

    if path is not None:
        candidates = (path,)
    elif KILL_SWITCH_PATH != _DEFAULT_KILL_SWITCH_PATH:
        candidates = (KILL_SWITCH_PATH,)
    else:
        candidates = kill_switch_candidates("a6api-maintenance.disabled")
    active_path = next((p for p in candidates if p.exists()), None)
    if active_path is None:
        return False, None
    path = active_path
    raw = ""
    try:
        raw = path.read_text(encoding="utf-8").strip()
    except OSError:
        return True, f"kill switch: {path}（读取失败，按停用处理）"
    if not raw:
        return True, f"kill switch: {path}（无限期停用）"
    try:
        iso_raw = raw[:-1] + "+00:00" if raw.endswith(("Z", "z")) else raw
        until = datetime.datetime.fromisoformat(iso_raw)
    except ValueError:
        return True, f"kill switch: {path}（内容不是 ISO 时间戳，按停用处理）"
    if until.tzinfo is None:
        until = until.astimezone()
    now = datetime.datetime.fromtimestamp(now_ts).astimezone() if now_ts else datetime.datetime.now().astimezone()
    if now >= until:
        return False, None
    return True, f"kill switch: {path}（停用至 {until.isoformat(timespec='seconds')}）"


STAGE_FANOUT = 4


def run_stages(due: list[dict], base: str | None) -> dict[str, dict]:
    """并发跑到期阶段，返回按 `due` 入参顺序装配的结果表。

    阶段之间无数据依赖（各自独立子进程 + 硬超时），串行跑等于把三个互不相干的
    console 扫描墙钟相加：实测 spend-watch 37.5s / peak-profile 46.3s / route-plan
    42.6s → 串行 126s，并行后单轮 ≈ 取最大。每阶段仍是独立进程，`timeout_s` 语义
    不变；console 侧并发由各阶段的 `--fetch-workers` 限定（6+6+4=16 路峰值，实测
    该量级稳定返回，瞬时 SSL EOF/5xx 由 a6api_scope._request 重试兜住）。

    包内阶段顺序因此稳定（按 STAGES/`due` 顺序），与完成先后无关。
    """
    global _ROUND_DEADLINE
    _ROUND_DEADLINE = time.time() + ROUND_BUDGET_S
    try:
        if len(due) <= 1:
            return {stage["name"]: run_stage(stage, base) for stage in due}
        entries: dict[str, dict] = {}
        errors: dict[str, BaseException] = {}
        with ThreadPoolExecutor(max_workers=min(STAGE_FANOUT, len(due)),
                                thread_name_prefix="a6-stage") as pool:
            futures = {pool.submit(run_stage, stage, base): stage["name"] for stage in due}
            for fut in as_completed(futures):
                name = futures[fut]
                try:
                    entries[name] = fut.result()
                except BaseException as exc:
                    errors[name] = exc
        if errors:
            # 意外异常（非 exit code / OSError / 超时——那些 run_stage 已内联）保持旧契约：
            # 整轮上抛、不落包，让宿主与本机都看见「编排器自己坏了」。按 STAGES 顺序抛第一个，
            # 保证同一故障的可复现性（并发完成顺序不定）。
            for stage in due:
                if stage["name"] in errors:
                    raise errors[stage["name"]]
        return {stage["name"]: entries[stage["name"]] for stage in due}
    finally:
        # 轮结束即失效：否则后续直接调用 run_stage 会继承上一轮的陈旧 deadline。
        _ROUND_DEADLINE = None


def resolve_maintenance_context(now_ts: float | None = None) -> dict[str, Any]:
    """解析本轮运维的活跃账号、活跃模型与平台共享缓存摘要（纯只读、零凭据泄漏、fail-safe）。"""
    try:
        acct_res = _accounts_mod.resolve_active_account(now=now_ts)
    except Exception as exc:  # noqa: BLE001 — fail-safe：账号注册表异常不崩溃编排器
        acct_res = None
        acct_err = f"账号解析失败: {type(exc).__name__}: {exc}"
    else:
        acct_err = ""

    active = acct_res.account if acct_res is not None else None
    all_exhausted = bool(acct_res.all_exhausted) if acct_res is not None else False
    standby_accounts = list(acct_res.standby_accounts) if acct_res is not None else []

    if active is None:
        account_gate_reason: str | None = "no_active_account"
        account_gate_error: str | None = acct_err or "无可用 A6API 活跃账号（跳过主动优化，绝不触碰备用账号）"
        active_account_summary: dict[str, Any] = {
            "id": None,
            "label": None,
            "console_auth_mode": "none",
            "all_exhausted": all_exhausted,
            "reason": acct_res.reason if acct_res is not None else "resolve_failed",
        }
    else:
        active_account_summary = {
            "id": active.id,
            "label": active.label,
            "console_auth_mode": active.console_auth_mode,
            "all_exhausted": all_exhausted,
            "reason": acct_res.reason,
        }
        if all_exhausted:
            account_gate_reason = "all_accounts_exhausted"
            account_gate_error = "所有 A6API 账号均已耗尽/冷却，跳过主动优化（绝不触碰备用账号）"
        elif not active.has_console_auth:
            account_gate_reason = "console_auth_missing"
            account_gate_error = (
                f"活跃账号 {active.id!r} 缺少控制台认证（console_auth_mode=none），跳过主动优化"
            )
        else:
            account_gate_reason = None
            account_gate_error = None

    active_models_error: str | None = None
    try:
        act_models, inactive_models, active_meta = a6api_scope.active_models(now=now_ts)
    except Exception as exc:  # noqa: BLE001 — fail-loud：绝不伪装成无活跃模型正常跳过
        act_models = []
        inactive_models = []
        active_models_error = f"活跃模型解析失败: {type(exc).__name__}: {exc}"
        active_meta = {
            "mode": "error",
            "reason": f"active_models_error:{type(exc).__name__}",
            "error": active_models_error,
        }

    try:
        shared_cache = _score_cache_mod.cache_summary(now=now_ts)
    except Exception:  # noqa: BLE001
        shared_cache = {
            "path": None,
            "exists": False,
            "age_s": None,
            "model_count": 0,
            "fingerprint": None,
        }

    peer_console_accounts: list[str] = []
    balance_strategy = (os.environ.get("A6API_ACCOUNT_BALANCE_STRATEGY") or "").strip().lower()
    if (
        active is not None
        and not all_exhausted
        and balance_strategy in ("balanced", "round_robin")
        and acct_res is not None
    ):
        try:
            acct_state = _accounts_mod.load_account_state(state_file=acct_res.state_path)
        except Exception:  # noqa: BLE001
            acct_state = {}
        eff_now = time.time() if now_ts is None else float(now_ts)
        for acc in acct_res.all_accounts:
            if acc.id == active.id or not acc.enabled or not acc.has_console_auth:
                continue
            if _accounts_mod.is_in_cooldown(acct_state, acc.id, eff_now):
                continue
            if _accounts_mod._is_balance_depleted(acct_state, acc.id):
                continue
            peer_console_accounts.append(acc.id)

    return {
        "active_id": active.id if active is not None else None,
        "active_account": active_account_summary,
        "standby_accounts": standby_accounts,
        "peer_console_accounts": peer_console_accounts,
        "account_gate_reason": account_gate_reason,
        "account_gate_error": account_gate_error,
        "active_models": list(act_models),
        "skipped_inactive_models": list(inactive_models),
        "active_models_mode": str(active_meta.get("mode") or "active_only"),
        "active_models_error": active_models_error,
        "active_models_meta": dict(active_meta),
        "shared_cache": shared_cache,
    }


def _skipped_account_entry(stage_name: str, reason: str, error: str) -> dict[str, Any]:
    return {
        "status": "degraded",
        "ms": 0,
        "exit_code": 0,
        "error_code": stage_error_code(stage_name, "degraded", "ACCOUNT"),
        "summary": {"skip_reason": reason},
        "skipped": True,
        "skip_reason": reason,
        "error": error,
    }


def _skipped_active_models_error_entry(stage_name: str, error: str) -> dict[str, Any]:
    return {
        "status": "degraded",
        "ms": 0,
        "exit_code": 0,
        "error_code": stage_error_code(stage_name, "degraded", "ACTIVE-MODELS"),
        "summary": {"skip_reason": "active_models_error"},
        "skipped": True,
        "skip_reason": "active_models_error",
        "error": error,
    }


def _stage_state_record(prev: Any, entry: Mapping[str, Any], now_ts: float) -> dict[str, Any]:
    """生成写入 state.json 的单阶段记录：持久保留 last_error / fail_streak / last_ok_ts，杜绝排障盲区。"""
    prev_map = prev if isinstance(prev, Mapping) else {}
    prev_summary = prev_map.get("last_summary") if isinstance(prev_map.get("last_summary"), dict) else {}
    status = str(entry.get("status") or "error")
    is_error = status == "error"
    prev_streak = 0
    try:
        prev_streak = max(0, int(prev_map.get("fail_streak") or 0))
    except (TypeError, ValueError):
        prev_streak = 0
    fail_streak = (prev_streak + 1) if is_error else 0
    last_error = str(entry.get("error") or entry.get("error_code") or "error")[:400] if is_error else None
    last_ok_ts = prev_map.get("last_ok_ts")
    if not is_error and not entry.get("skipped"):
        last_ok_ts = int(now_ts)
    cur_summary = entry.get("summary") if isinstance(entry.get("summary"), dict) else {}
    cur_alerts = cur_summary.get("alerts")
    prev_alerts = prev_summary.get("alerts") if isinstance(prev_summary, dict) else None
    # skipped 沿用旧口径保留上次摘要；error 时若本轮摘要无告警证据而上次有
    # 非空 alerts，不得用空摘要覆盖last_summary（spend-watch 假清空根因）。
    preserve_prev = bool(prev_summary) and (
        bool(entry.get("skipped"))
        or (is_error and bool(prev_alerts) and not cur_alerts)
        # 摘要缺 alerts 键 = 无证据（错误包/畸形摘要），不得用缺键摘要覆盖上次非空
        # critical；合法空 list（genuine alerts=[]）不在此列，仍正常清空。
        or (bool(prev_alerts) and "alerts" not in cur_summary)
    )
    rec: dict[str, Any] = {
        "last_run_ts": int(now_ts),
        "status": status,
        # 保留阶段结果（含 billing-guard 整包）：宿主 60s 空轮会覆盖 last-success 包，
        # 健康检查需要从这里读取「最近一次真正运行」的覆盖/降级证据。
        "last_summary": prev_summary if preserve_prev else cur_summary,
        "error_code": entry.get("error_code"),
        "fail_streak": fail_streak,
        "last_error": last_error,
        "last_ok_ts": last_ok_ts,
    }
    return rec


def _notify_safe(text: str) -> str:
    return str(text).replace("\\", "").replace('"', "'").replace("\n", " ")


def _notify_user(title: str, message: str, *, telegram: bool = True) -> bool:
    """用户告警通知（macOS 桌面 + 可选 Telegram；测试/MAGPIE_A6_NO_NOTIFY=1 下静默跳过；投递失败不崩溃巡检）。

    macOS 优先 terminal-notifier（点击直达控制台），回退 osascript；telegram=True 时同步推送 Telegram，
    debug/自愈类本地巡检通知可传 telegram=False 仅记桌面与完成包。
    """
    if (
        env_get("MAGPIE_A6_NO_NOTIFY", "DOTAI_A6_NO_NOTIFY") == "1"
        or os.environ.get("PYTEST_CURRENT_TEST")
    ):
        return False
    url = os.environ.get("A6API_CONSOLE_URL", "https://cf.a6api.net/")
    mac_ok = False
    if sys.platform == "darwin":
        tn = next(
            (p for p in ("/opt/homebrew/bin/terminal-notifier", "/usr/local/bin/terminal-notifier") if os.path.exists(p)),
            None,
        )
        try:
            if tn:
                proc = subprocess.run(
                    [tn, "-title", title[:80], "-message", message[:200],
                     "-open", url, "-group", "a6api-maintenance"],
                    check=False, capture_output=True, timeout=5,
                )
                mac_ok = proc.returncode == 0
            else:
                proc = subprocess.run(
                    [
                        "osascript",
                        "-e",
                        f'display notification "{_notify_safe(message)[:200]}" '
                        f'with title "{_notify_safe(title)[:80]}"',
                    ],
                    check=False,
                    capture_output=True,
                    timeout=5,
                )
                mac_ok = proc.returncode == 0
        except (OSError, subprocess.SubprocessError):
            mac_ok = False
    tg_ok = False
    if telegram:
        try:
            from .._host_bridge import notify_telegram as _tg_notify
            host = socket.gethostname().split(".")[0]
            tg_ok = bool(_tg_notify(f"[{host}] {title}", message, url=url))
        except Exception:  # noqa: BLE001 — 通知失败不得中断巡检
            tg_ok = False
    return mac_ok or tg_ok


# spend-watch critical 口径（2026-12-15）：坍缩/缓存/余额/欠费 + served 漂移/池价过期。
# 此前 spend-watch 告警只进完成包 alerts 且 msg 被 _summary_of 剥掉，无人类可见面；
# 现在固定进 packet["spend_watch_critical"]、render_table 专节与 billing-guard/alerts-latest.json。
SPEND_WATCH_CRITICAL_KINDS = ("collapse", "cache", "balance", "debt", "served-drift", "stale-price", "stage-error")
SPEND_ALERTS_LATEST_PATH = resolve_state_path("billing-guard", "alerts-latest.json")


def _critical_alerts_from(raw: Any) -> list[dict]:
    if not isinstance(raw, (list, tuple)):
        return []
    out: list[dict] = []
    for alert in raw:
        if not isinstance(alert, Mapping):
            continue
        if str(alert.get("kind") or "") not in SPEND_WATCH_CRITICAL_KINDS:
            continue
        out.append({"key": alert.get("key"), "kind": alert.get("kind"),
                    "severity": alert.get("severity"), "msg": alert.get("msg")})
    return out


def _prev_spend_alerts(state: Mapping[str, Any] | None) -> Any:
    if not isinstance(state, Mapping):
        return None
    prev = state.get("spend-watch")
    if isinstance(prev, Mapping):
        last = prev.get("last_summary")
        if isinstance(last, Mapping):
            return last.get("alerts")
    return None


def _spend_watch_snapshot(stages: Mapping[str, Mapping[str, Any]],
                          state: Mapping[str, Any] | None = None) -> tuple[list[dict], bool, str | None]:
    """spend-watch critical 三态快照 → (alerts, fresh, fault)。

    - fresh=True：本轮确有 spend-watch 结果（非 skipped/error 且摘要带
      `alerts` 列表；`alerts=[]` 在此是真实「无 critical」）；
    - fault 非空：本轮条目存在但 skipped/error/证据缺失——回落 state 上次
      非空 critical 并附加一条 stage-error 故障项，绝不用空数组冒充无告警；
    - 两者皆否：本轮未跑 spend-watch（如 60s 空轮），仅回落上次摘要外显，
      不算故障、也不更新 alerts-latest.json。
    """
    entry = stages.get("spend-watch") if isinstance(stages, Mapping) else None
    if not isinstance(entry, Mapping):
        return _critical_alerts_from(_prev_spend_alerts(state)), False, None
    status = str(entry.get("status") or "")
    summary = entry.get("summary")
    # 畸形 alerts（非 list/含非 dict/缺 kind）不是 fresh 证据，与缺键同口径走回落；
    # 合法空 list 仍是真实「无 critical」。
    has_alerts = isinstance(summary, Mapping) and _spend_watch_alerts_well_formed(summary.get("alerts"))
    if has_alerts and not entry.get("skipped") and status in ("ok", "findings", "healthy"):
        return _critical_alerts_from(summary.get("alerts")), True, None
    detail = str(entry.get("error") or entry.get("error_code")
                 or entry.get("skip_reason") or status or "missing_evidence")[:200]
    fault = f"spend-watch:{status or 'missing'}:{detail}"
    out = _critical_alerts_from(_prev_spend_alerts(state))
    out.append({"key": f"spend-watch:{status or 'missing'}", "kind": "stage-error",
                "severity": "P1",
                "msg": f"spend-watch 本轮无有效结果（{detail}），critical 回落最近一次有效摘要"})
    return out, False, fault


def spend_watch_critical_alerts(stages: Mapping[str, Mapping[str, Any]],
                                state: Mapping[str, Any] | None = None) -> list[dict]:
    """spend-watch critical 告警抽取：本轮真实结果优先，故障/缺席时回落 state 上次摘要（故障时附 stage-error 项）。"""
    alerts, _fresh, _fault = _spend_watch_snapshot(stages, state)
    return alerts


def persist_spend_alerts_latest(alerts: list[dict], now_ts: float,
                                path: Path | None = None, *, degraded: bool = False,
                                error: str | None = None) -> Path | None:
    """billing-guard/alerts-latest.json：时间戳 + critical 条目（原子替换；写失败返回 None 不拖垮轮次）。

    正常（degraded=False）：`updated_at` = 本轮时刻，alerts 即本轮真实结果
    （空数组亦为真实清空）。降级（degraded=True）：保留传入的最近非空
    critical 与既有文件的 `updated_at`（证据时刻不刷新），另写
    `degraded_at`/`degraded`/`error`——绝不用新时间戳把旧告警冒充成新鲜无告警。
    """
    target = path if path is not None else SPEND_ALERTS_LATEST_PATH
    payload: dict[str, Any] = {"updated_at": _iso(now_ts), "alerts": alerts, "degraded": bool(degraded)}
    if degraded:
        payload["degraded_at"] = _iso(now_ts)
        payload["error"] = error
        try:
            prev_doc = json.loads(target.read_text(encoding="utf-8"))
        except (OSError, ValueError):
            prev_doc = {}
        if isinstance(prev_doc, dict) and isinstance(prev_doc.get("updated_at"), str):
            payload["updated_at"] = prev_doc["updated_at"]
    try:
        target.parent.mkdir(parents=True, exist_ok=True)
        tmp = target.with_suffix(".json.tmp")
        tmp.write_text(json.dumps(payload, ensure_ascii=False, indent=1), encoding="utf-8")
        os.replace(tmp, target)
    except OSError:
        return None
    return target

BILLING_ALERT_NOTIFY_KEY = "_billing_alert_notify"
BILLING_ALERT_NOTIFY_COOLDOWN_S = 12 * 3600  # 低余额/防护 P0 最小推送间隔（12 小时，防每 2h 反复轰炸）


_MSG_ACCOUNT_PREFIX_RE = re.compile(r"^\[([A-Za-z0-9._-]{1,48})\]\s+")


def _alert_account_scope(alert: Mapping[str, Any]) -> str:
    acct = alert.get("account")
    if not acct:
        m = _MSG_ACCOUNT_PREFIX_RE.match(str(alert.get("msg") or ""))
        if m:
            acct = m.group(1)
    try:
        from .. import peer_sync as _peer_sync
        return _peer_sync.account_scope(str(acct) if acct else None)
    except Exception:  # noqa: BLE001
        return "default"


def _billing_p0_sync_key(alert: Mapping[str, Any], key: str) -> str:
    scope = _alert_account_scope(alert)
    # runway:p0 与 runway:critical 同属低余额 runway 告警族，统一冷却键避免跨节点连发
    norm_key = "runway" if key.startswith("runway:") else key
    return f"billing_p0:{scope}:{norm_key}"


def billing_alert_notifications(
    state: dict,
    alerts: Iterable[Mapping[str, Any]],
    now_ts: float,
    *,
    billing_guard_ran_ok: bool = True,
    sync_peer: bool = True,
    sync_keys_out: list[str] | None = None,
) -> list[tuple[str, str]]:
    """billing-guard 的 P0 告警 → 系统通知（本机 + 跨机 12h 冷却、与 spend-watch 双向去重、同轮合并单条）。

    只处理 `stage == "billing-guard"` 的 `severity == "P0"` 条目；若同轮命中多条（如多账号同时低余额），
    合并为单条通知发出，并保留 `runway:unknown` 期间的既有冷却不被误清。P1/P2 保持只入包不打扰。
    """
    seen = state.get(BILLING_ALERT_NOTIFY_KEY)
    seen = dict(seen) if isinstance(seen, dict) else {}
    alert_list = [a for a in alerts if isinstance(a, Mapping)]
    # 余额快照瞬时缺失（runway:unknown）不得清空既有 runway 冷却，防止恢复读数后立即重发
    unknown_runway_keys = {
        f"billing_p0:{_alert_account_scope(a)}:runway"
        for a in alert_list
        if a.get("stage") == "billing-guard" and str(a.get("key") or "") == "runway:unknown"
    }
    active: set[str] = set()
    due_msgs: list[str] = []
    due_sync_keys: list[str] = []
    for alert in alert_list:
        if alert.get("stage") != "billing-guard":
            continue
        if str(alert.get("severity") or "") != "P0":
            continue
        key = str(alert.get("key") or "")
        if not key:
            continue
        sync_key = _billing_p0_sync_key(alert, key)
        active.add(sync_key)
        raw_local = seen.get(sync_key)
        if raw_local is None and sync_key.startswith("billing_p0:default:"):
            # 兼容升级前按裸 key 或细分 runway:* 写入的旧 state 记录（仅 default 作用域）
            raw_local = seen.get(key) or seen.get(f"billing_p0:default:{key}")
        try:
            local_last = float(raw_local) if raw_local is not None else None
        except (TypeError, ValueError):
            local_last = None
        if local_last is not None and sync_key not in seen:
            seen[sync_key] = local_last
        peer_last = 0.0
        if sync_peer:
            try:
                from .. import peer_sync as _peer_sync
                peer_keys = [sync_key]
                if sync_key.endswith(":runway"):
                    scope = sync_key.split(":")[1]
                    # 与 spend-watch 的 balance P0 双向共享 12h 冷却，彻底杜绝两套监控双发
                    if scope == "default":
                        peer_keys.extend(("spend:balance", "spend:balance:default"))
                    else:
                        peer_keys.append(f"spend:balance:{scope}")
                for pk in peer_keys:
                    ts_val = _peer_sync.peer_notify_stamp(
                        pk, now=now_ts, max_age_s=BILLING_ALERT_NOTIFY_COOLDOWN_S, include_self=True,
                    )
                    if ts_val > peer_last:
                        peer_last = ts_val
            except Exception:  # noqa: BLE001
                peer_last = 0.0
        effective_last = max(local_last if local_last is not None else 0.0, peer_last)
        if effective_last > 0 and 0 <= now_ts - effective_last < BILLING_ALERT_NOTIFY_COOLDOWN_S:
            continue
        msg = str(alert.get("msg") or key)
        due_msgs.append(msg)
        due_sync_keys.append(sync_key)
        seen[sync_key] = now_ts
    # 仅在 billing-guard 本轮真实正常跑完且条件明确恢复（非 runway:unknown）时才清冷却
    if billing_guard_ran_ok:
        for k in list(seen):
            if k not in active and k not in unknown_runway_keys:
                seen.pop(k, None)
    state[BILLING_ALERT_NOTIFY_KEY] = seen
    if not due_msgs:
        return []
    if sync_keys_out is not None:
        sync_keys_out.extend(due_sync_keys)
    merged_msg = due_msgs[0] if len(due_msgs) == 1 else "\n".join(f"- {m}" for m in due_msgs)
    return [("A6API 防护告警 P0", merged_msg)]


def prompt_inject_notifications(
    stages: Mapping[str, Mapping[str, Any]],
    *,
    now_ts: float | None = None,
    sync_peer: bool = True,
    sync_keys_out: list[str] | None = None,
) -> list[tuple[str, str]]:
    """`route-prompt-inject` 本轮新建平台拉黑（并读回生效）时发一次系统通知；dry-run/0 拉黑静默，并经 peer_sync 跨机去重。"""
    entry = stages.get("route-prompt-inject")
    if not isinstance(entry, Mapping):
        return []
    summary = entry.get("summary")
    if not isinstance(summary, Mapping):
        return []
    mode = str(summary.get("mode") or "")
    blocked_items = [
        item for item in (summary.get("blocked_items") or []) if isinstance(item, Mapping)
    ]
    raw_blocked = summary.get("blocked")
    blocked_count = int(raw_blocked) if isinstance(raw_blocked, int) and not isinstance(raw_blocked, bool) else 0
    if blocked_items:
        fresh_items: list[Mapping[str, Any]] = []
        fresh_keys: list[str] = []
        for it in blocked_items:
            skey = f"prompt_inject:{it.get('model')}:{it.get('channel_id')}"
            if sync_peer:
                try:
                    from .. import peer_sync as _peer_sync
                    last = _peer_sync.peer_notify_stamp(
                        skey, now=now_ts, max_age_s=BILLING_ALERT_NOTIFY_COOLDOWN_S, include_self=True,
                    )
                    if last > 0:
                        continue
                except Exception:  # noqa: BLE001
                    pass
            fresh_items.append(it)
            fresh_keys.append(skey)
        if not fresh_items:
            return []
        desc = ", ".join(
            f"{it.get('model')} #{it.get('channel_id')}({it.get('prompt_tokens')})"
            for it in fresh_items[:4]
        )
        if len(fresh_items) > 4:
            desc += f" 等 {len(fresh_items)} 条"
        if sync_keys_out is not None:
            sync_keys_out.extend(fresh_keys)
        return [("A6API 注入渠道已自动拉黑", desc)]
    if mode == "apply" and blocked_count > 0:
        skey = "prompt_inject:summary"
        if sync_peer:
            try:
                from .. import peer_sync as _peer_sync
                if _peer_sync.peer_notify_stamp(
                    skey, now=now_ts, max_age_s=BILLING_ALERT_NOTIFY_COOLDOWN_S, include_self=True,
                ) > 0:
                    return []
            except Exception:  # noqa: BLE001
                pass
        if sync_keys_out is not None:
            sync_keys_out.append(skey)
        return [("A6API 注入渠道已自动拉黑", f"本轮已自动禁用 {blocked_count} 个提示词注入渠道")]
    return []


def _is_net_error_entry(entry: Mapping[str, Any]) -> bool:
    if str(entry.get("status") or "") != "error":
        return False
    blob = "\n".join(str(part or "") for part in (
        entry.get("error"),
        (entry.get("summary") or {}).get("tail"),
    ))
    return any(marker in blob for marker in NET_ERROR_MARKERS)


def update_net_fail_state(
    state: Mapping[str, Any],
    stages: Mapping[str, Mapping[str, Any]],
    now_ts: float,
) -> tuple[dict[str, Any], list[dict[str, Any]], list[tuple[str, str]]]:
    """统计双域名回落后核心远端阶段仍连续全失败的次数：满 3 次且超 6h 冷却发通知，不切换代理。

    仅统计核心在线阶段（排除 peak-profile / test-guard 等长耗时边缘统计任务），且要求本轮全部
    实际执行的核心远端阶段均报网络错误才累加，避免单阶段读超时误报整站断网。
    """
    raw = state.get(NET_STATE_KEY)
    st: dict[str, Any] = dict(raw) if isinstance(raw, Mapping) else {}
    st.setdefault("fail_streak", 0)
    st.setdefault("notified", False)
    alerts: list[dict[str, Any]] = []
    notifications: list[tuple[str, str]] = []

    remote_ran = {
        name: entry for name, entry in stages.items()
        if name in REMOTE_A6API_STAGES
        and name not in NET_FAIL_NON_CORE_STAGES
        and not entry.get("skipped")
    }
    if remote_ran:
        net_errors = [name for name, entry in remote_ran.items() if _is_net_error_entry(entry)]
        if len(net_errors) == len(remote_ran):
            streak = int(st.get("fail_streak") or 0) + 1
            first_err = str(remote_ran[net_errors[0]].get("error") or "")[:160]
            st["fail_streak"] = streak
            st["last_error_ts"] = int(now_ts)
            st["last_error"] = first_err
            if streak >= NET_FAIL_NOTIFY_THRESHOLD:
                alerts.append({
                    "stage": JOB_NAME,
                    "kind": "a6api_net_fail_notify",
                    "key": f"net_streak_{streak}",
                    "fail_streak": streak,
                    "stages": net_errors,
                    "error": first_err,
                })
                try:
                    last_notified_ts = float(st.get("notified_ts") or 0.0)
                except (TypeError, ValueError):
                    last_notified_ts = 0.0
                in_cooldown = last_notified_ts > 0 and 0 <= now_ts - last_notified_ts < NET_FAIL_NOTIFY_COOLDOWN_S
                if not st.get("notified") and not in_cooldown:
                    st["notified"] = True
                    st["notified_ts"] = int(now_ts)
                    notifications.append((
                        f"A6API 巡检连接连续 {streak} 次失败",
                        f"主备域名（cf.a6api.net / api.a6api.vip）均连接失败（{','.join(net_errors[:3])}），请检查网络或代理节点。",
                    ))
        else:
            st["fail_streak"] = 0
            st["notified"] = False
            st["last_error"] = None
    return st, alerts, notifications


def persistent_failed_stages(
    state: Mapping[str, Any],
    *,
    only: str | None = None,
) -> dict[str, dict[str, Any]]:
    """收集 state.json 中所有仍处于 `status == "error"` 的活跃阶段（防止 60s 小轮把多阶段挂死掩盖成 healthy）。"""
    active_names = [only] if only else [s["name"] for s in STAGES]
    failed: dict[str, dict[str, Any]] = {}
    for name in active_names:
        rec = (state or {}).get(name)
        if not isinstance(rec, Mapping) or rec.get("status") != "error":
            continue
        try:
            streak = max(1, int(rec.get("fail_streak") or 1))
        except (TypeError, ValueError):
            streak = 1
        failed[name] = {
            "error_code": rec.get("error_code"),
            "error": rec.get("last_error") or rec.get("error"),
            "fail_streak": streak,
            "last_run_ts": rec.get("last_run_ts"),
            "last_ok_ts": rec.get("last_ok_ts"),
        }
    return failed


def _skipped_no_active_models_entry(stage_name: str) -> dict[str, Any]:
    return {
        "status": "ok",
        "ms": 0,
        "exit_code": 0,
        "error_code": stage_error_code(stage_name, "ok"),
        "summary": {"skip_reason": "no_active_models"},
        "skipped": True,
        "skip_reason": "no_active_models",
    }


def _with_models_arg(stage: dict, models: Sequence[str]) -> dict:
    base_args = list(stage.get("args") or [])
    if "--models" in base_args or not models:
        return stage
    return {**stage, "args": [*base_args, "--models", ",".join(models)]}


def run(now_ts: float, force: bool = False, only: str | None = None,
        base: str | None = None, apply_routes: bool | None = None,
        host: str | None = None) -> dict:
    """跑到期阶段并落账/出包。**调用方须已持有单飞锁**（`main()` 负责），直接调用不受保护。

    本轮结构：解析活跃账号与近期活跃模型 → 账号门控/活跃模型门控 → 只读阶段并发跑 →
    用本轮（或 state 里最近一次、未过 `EVIDENCE_TTL_S` 的）证据算 `members_decision()` →
    只有它说跑，才**串行**跑成员写阶段 `route-members`。绝不触碰备用账号、无活跃模型时零请求跳过。
    """
    run_id = uuid.uuid4().hex[:12]
    started_at = _iso(now_ts)
    disabled, reason = kill_switch_active(now_ts=now_ts)
    if disabled:
        packet = build_packet(
            run_id=run_id, started_at=started_at, status="disabled", stages={},
            alerts=[], apply_enabled=False,
            extra={"reason": reason, "error_code": "MAINT-DISABLED"},
        )
        append_completion(packet)
        return packet

    # 写侧总开关（2026-11-20 用户裁定「参数自动更新，不再出现错配」；默认开启，
    # 显式 MAGPIE_A6_ROUTE_APPLY=0 关写）：只决定成员写阶段 `route-members` 能否执行。
    apply_enabled = (env_get(APPLY_ENV, "DOTAI_A6_ROUTE_APPLY") != "0") if apply_routes is None else apply_routes
    state = load_state()
    # 每日全量轮到期判定（2026-12-15 用户裁定）：冷盘模型不再只靠活跃集轮转，
    # 每日一次全量刷新兜底；只改变本轮成员写范围，不绕过模式门/退避状态机。
    daily_full_due = _daily_full_due(state, now_ts) if (not only or only == APPLY_STATE_KEY) else False
    stages: dict[str, dict] = {}
    alerts: list[dict] = []
    host = _owner_host() if host is None else host
    ctx = resolve_maintenance_context(now_ts)
    account_gate_reason = ctx["account_gate_reason"]
    account_gate_error = ctx["account_gate_error"]
    active_models_list: list[str] = list(ctx["active_models"])
    inactive_models_list: list[str] = list(ctx.get("skipped_inactive_models") or [])
    active_models_error: str | None = ctx.get("active_models_error")
    active_only_mode = ctx["active_models_mode"] == "active_only"
    if active_models_error:
        alerts.append({
            "stage": JOB_NAME,
            "kind": "active_models_error",
            "key": "active_models",
            "error": active_models_error,
        })

    # 本轮预算的绝对终点：只读批与成员写阶段共用同一份预算（写阶段不能另起一轮预算，
    # 否则一轮总墙钟可能翻倍、撞上宿主 1200s 硬杀 → 无完成包的失败轮）。
    round_budget_end = time.time() + ROUND_BUDGET_S
    due = with_apply_switch(due_stages(state, now_ts, force=force, only=only, host=host),
                            apply_enabled)
    read_due = [stage for stage in due if not stage.get("member_write")]
    write_due = [stage for stage in due if stage.get("member_write")]

    # 冷池跨机协同定期优化：在例行写轮到期且 peer_sync 可用时，按全集群最久未优化顺位
    # 顺带纳入至多 MAX_COLD_OPT_PER_RUN（默认 3）个到期冷模型（默认 6h 一次，错峰且保 Lazy 死区）。
    cold_due_list: list[str] = []
    if (
        active_only_mode
        and not active_models_error
        and not daily_full_due
        and inactive_models_list
        and (write_due or only == APPLY_STATE_KEY)
    ):
        try:
            from .. import peer_sync as _peer_sync
            if _peer_sync.peer_sync_dir() is not None:
                cold_due_list = _peer_sync.cold_models_due(
                    inactive_models_list,
                    active_models=active_models_list,
                    account_id=ctx.get("active_id"),
                    now=now_ts,
                )
        except Exception:  # noqa: BLE001
            cold_due_list = []
    opt_models_list: list[str] = list(dict.fromkeys([*active_models_list, *cold_due_list]))
    no_active_models = (not active_models_error) and active_only_mode and not opt_models_list

    preskipped: dict[str, dict] = {}
    to_run_read: list[dict] = []
    for stage in read_due:
        name = stage["name"]
        if name in PROACTIVE_OPT_STAGES:
            if account_gate_reason:
                preskipped[name] = _skipped_account_entry(
                    name, account_gate_reason, account_gate_error or account_gate_reason
                )
                continue
            if active_models_error:
                preskipped[name] = _skipped_active_models_error_entry(name, active_models_error)
                continue
            if no_active_models:
                preskipped[name] = _skipped_no_active_models_entry(name)
                continue
            if active_only_mode and opt_models_list:
                scoped_stage = _with_models_arg(stage, opt_models_list)
                if name == "a6api-channels" and "--topup-stale" not in (scoped_stage.get("args") or []):
                    scoped_stage = {**scoped_stage, "args": [*scoped_stage["args"], "--topup-stale"]}
                to_run_read.append(scoped_stage)
                continue
        to_run_read.append(stage)

    global _ACTIVE_RUN_ENV
    prev_run_env = _ACTIVE_RUN_ENV
    _ACTIVE_RUN_ENV = (
        {"A6API_ACTIVE_ACCOUNT": ctx["active_id"]} if ctx["active_id"] else None
    )
    try:
        results = run_stages(to_run_read, base) if to_run_read else {}
        for stage in read_due:
            name = stage["name"]
            entry = preskipped[name] if name in preskipped else results[name]
            stages[name] = entry
            # 用本轮开始时刻 now_ts 记账（与 route-members 一致），避免 60s 节拍的阶段因执行耗时
            # 10~15s 将 last_run_ts 推后，导致下一个 60s tick 永远间隔不足而每两分钟空轮一次。
            state[name] = _stage_state_record(state.get(name), entry, now_ts)
            for alert in entry.get("summary", {}).get("alerts") or []:
                alerts.append({"stage": name, **alert})
            if entry["status"] == "error":
                alerts.append({
                    "stage": name,
                    "kind": "stage_error",
                    "key": entry.get("error_code") or name,
                    "error": entry.get("error"),
                })

        # ---- 成员写阶段：唯一写入口（显式、串行、带账号门控/活跃模型门控/模式门与退避） ----
        decision: dict[str, Any] = {"run": False, "reason": "skipped_by_only", "models": [],
                                    "blocked_models": {}, "report": False, "state": {}}
        if account_gate_reason and (not only or only == APPLY_STATE_KEY):
            decision["reason"] = account_gate_reason
            if write_due or only == APPLY_STATE_KEY:
                stages[APPLY_STATE_KEY] = _skipped_account_entry(
                    APPLY_STATE_KEY, account_gate_reason, account_gate_error or account_gate_reason
                )
        elif active_models_error and (not only or only == APPLY_STATE_KEY):
            decision["reason"] = "active_models_error"
            if write_due or only == APPLY_STATE_KEY:
                stages[APPLY_STATE_KEY] = _skipped_active_models_error_entry(
                    APPLY_STATE_KEY, active_models_error
                )
        elif no_active_models and not daily_full_due and (not only or only == APPLY_STATE_KEY):
            decision["reason"] = "no_active_models"
            if write_due or only == APPLY_STATE_KEY:
                stages[APPLY_STATE_KEY] = _skipped_no_active_models_entry(APPLY_STATE_KEY)
        elif not only or only == APPLY_STATE_KEY:
            def _evidence_entry(name: str) -> dict | None:
                """本轮跑过 → 用本轮条目（补 now_ts 让 TTL 判定成立）；否则用 state 里的最近一次。"""
                entry = stages.get(name)
                if isinstance(entry, dict) and not entry.get("skipped"):
                    return {**entry, "last_run_ts": int(now_ts)}
                return last_entry(state, name)

            decision = members_decision(
                state, now_ts, apply_enabled=apply_enabled, due=bool(write_due),
                plan_entry=_evidence_entry("route-plan"),
                health_entry=_evidence_entry("route-health"),
            )
            if decision["run"] and active_only_mode and opt_models_list and not daily_full_due:
                active_set = set(opt_models_list)
                if decision["models"]:
                    narrowed = [m for m in decision["models"] if m in active_set]
                    if narrowed:
                        decision["models"] = narrowed
                    else:
                        decision["run"] = False
                        decision["reason"] = "no_active_models"
                        if write_due or only == APPLY_STATE_KEY:
                            stages[APPLY_STATE_KEY] = _skipped_no_active_models_entry(APPLY_STATE_KEY)
                else:
                    decision["models"] = list(opt_models_list)
            scope_daily_full = bool(decision["run"] and daily_full_due)
            # 每日全量轮（2026-12-15 用户裁定）：成员写范围沿用 members_decision 的
            # 门控授权面——gate 未收窄时 models 为空 = route_pin 默认全量 our_models
            # （冷模型刷新意图）；manual_partial 等收窄场景保留授权列表，不得写入门控
            # 阻止的模型（Round3 红队 P1-4）。demand-window 由 scope_daily_full 下方放开。
            state[APPLY_STATE_KEY] = decision["state"]

        members_stage = next((s for s in STAGES if s["name"] == APPLY_STATE_KEY), None)
        if decision["run"] and members_stage is not None:
            from .. import a6api_pool_writer

            writer = a6api_pool_writer.pool_writer_decision()
            if not writer["allowed"]:
                stages[APPLY_STATE_KEY] = {
                    "status": "ok",
                    "ms": 0,
                    "exit_code": 0,
                    "skipped": True,
                    "skip_reason": f"standby_writer:{writer['reason']}",
                    "summary": {
                        "skip_reason": f"standby_writer:{writer['reason']}",
                        "writer_role": writer["role"],
                        "primary_host": writer["primary_host"],
                        "primary_age_s": writer["primary_age_s"],
                        "lease_ttl_s": writer["lease_ttl_s"],
                    },
                    "error": None,
                }
                decision["run"] = False
                decision["reason"] = f"standby_writer:{writer['reason']}"
        if decision["run"] and members_stage is not None:
            args = list(members_stage["args"])
            if decision.get("reason") == "fast_repair" or scope_daily_full:
                # 已由 route-health 实证降级（<2）/空池的快速修复不得被 demand-window 判成 idle_floor_ok 吞掉。
                if "--demand-window" in args:
                    dw_idx = args.index("--demand-window")
                    if dw_idx + 1 < len(args):
                        args[dw_idx + 1] = "0"
                else:
                    args += ["--demand-window", "0"]
            if decision["models"]:
                args += ["--models", ",".join(decision["models"])]
            global _ROUND_DEADLINE
            _ROUND_DEADLINE = round_budget_end
            try:
                entry = run_stage({**members_stage, "args": args}, base)
            finally:
                _ROUND_DEADLINE = None
            outcome = write_outcome_of(entry)
            if outcome == "rate_limited":
                # 429/503：尊重 Retry-After，本轮记 deferred，下一轮重算（不告警成故障）。
                entry = mark_deferred(entry, "rate_limited", parse_retry_after(_entry_text(entry)))
            elif outcome == "ambiguous":
                # 写结果不明（超时/读回异常）：下一轮先读回，别凭不完整证据继续写。
                entry = mark_deferred(entry, "write_result_unknown")
            peer_accounts = list(ctx.get("peer_console_accounts") or [])
            if (
                peer_accounts
                and entry.get("status") != "error"
                and not entry.get("deferred")
                and time.time() < round_budget_end - 30
            ):
                peer_results: dict[str, dict[str, Any]] = {}
                saved_env = _ACTIVE_RUN_ENV
                for peer_id in peer_accounts:
                    if time.time() >= round_budget_end - 30:
                        peer_results[peer_id] = {"status": "deferred", "reason": "round_budget_low"}
                        continue
                    peer_args = [*args, "--account", peer_id]
                    _ACTIVE_RUN_ENV = {"A6API_ACTIVE_ACCOUNT": peer_id}
                    _ROUND_DEADLINE = round_budget_end
                    try:
                        p_entry = run_stage({**members_stage, "args": peer_args}, base)
                    finally:
                        _ROUND_DEADLINE = None
                        _ACTIVE_RUN_ENV = saved_env
                    peer_results[peer_id] = {
                        "status": p_entry.get("status"),
                        "ms": p_entry.get("ms"),
                        "error_code": p_entry.get("error_code"),
                        "error": p_entry.get("error"),
                    }
                    if p_entry.get("status") == "error":
                        alerts.append({
                            "stage": APPLY_STATE_KEY,
                            "kind": "peer_account_error",
                            "key": f"{APPLY_STATE_KEY}:{peer_id}",
                            "account": peer_id,
                            "error": p_entry.get("error"),
                        })
                summary = dict(entry.get("summary") or {})
                summary["peer_accounts"] = peer_results
                entry = {**entry, "summary": summary}
            stages[APPLY_STATE_KEY] = entry
            write_meta = _stage_state_record(decision["state"], entry, now_ts)
            state[APPLY_STATE_KEY] = {
                **record_write_outcome(decision["state"], now_ts, entry, decision["models"],
                                       outcome=outcome),
                "status": entry["status"],
                "last_summary": entry.get("summary") or {},
                "error_code": entry.get("error_code"),
                "fail_streak": write_meta["fail_streak"],
                "last_error": write_meta["last_error"],
                "last_ok_ts": write_meta["last_ok_ts"],
            }
            if scope_daily_full and entry.get("status") != "error" and not entry.get("deferred"):
                state[DAILY_FULL_STATE_KEY] = {"last_ok_ts": int(now_ts), "last_run_ts": int(now_ts)}
            for alert in entry["summary"].get("alerts") or []:
                alerts.append({"stage": APPLY_STATE_KEY, **alert})
            if entry["status"] == "error":
                alerts.append({
                    "stage": APPLY_STATE_KEY,
                    "kind": "stage_error",
                    "key": entry.get("error_code") or APPLY_STATE_KEY,
                    "error": entry.get("error"),
                })
            if entry.get("deferred"):
                alerts.append({"stage": APPLY_STATE_KEY, "kind": "deferred",
                               "key": entry.get("defer_reason") or "deferred"})
        elif decision["report"]:
            alerts.append({"stage": APPLY_STATE_KEY, "kind": "deferred",
                           "key": decision["reason"]})
    finally:
        _ACTIVE_RUN_ENV = prev_run_env

    net_state, net_alerts, net_notifs = update_net_fail_state(state, stages, now_ts)
    state[NET_STATE_KEY] = net_state
    state.pop("_proxy", None)
    alerts.extend(net_alerts)
    net_tg = env_get("MAGPIE_A6_NET_FAIL_TG", "DOTAI_A6_NET_FAIL_TG") == "1"
    for title, msg in net_notifs:
        _notify_user(title, msg, telegram=net_tg)
    bg_entry = stages.get("billing-guard")
    bg_ran_ok = (
        isinstance(bg_entry, Mapping)
        and not bg_entry.get("skipped")
        and str(bg_entry.get("status") or "") in ("ok", "findings", "healthy")
    )
    prev_billing_seen = dict(state.get(BILLING_ALERT_NOTIFY_KEY) or {}) if isinstance(state.get(BILLING_ALERT_NOTIFY_KEY), Mapping) else {}
    billing_sync_keys: list[str] = []
    billing_notifs = billing_alert_notifications(
        state, alerts, now_ts, billing_guard_ran_ok=bg_ran_ok, sync_keys_out=billing_sync_keys,
    )
    delivered_stamps: dict[str, float] = {}
    billing_seen_live = state.get(BILLING_ALERT_NOTIFY_KEY)
    for title, msg in billing_notifs:
        if _notify_user(title, msg, telegram=True):
            for skey in billing_sync_keys:
                delivered_stamps[skey] = now_ts
        elif isinstance(billing_seen_live, dict):
            # 投递失败不得消费本机冷却：回滚至旧值（无旧值则删除），确保下轮可重试
            for skey in billing_sync_keys:
                if skey in prev_billing_seen:
                    billing_seen_live[skey] = prev_billing_seen[skey]
                else:
                    billing_seen_live.pop(skey, None)
    pi_sync_keys: list[str] = []
    pi_notifs = prompt_inject_notifications(stages, now_ts=now_ts, sync_keys_out=pi_sync_keys)
    pi_tg = env_get("MAGPIE_A6_ROUTE_ALERT_TG_VERBOSE", "DOTAI_A6_ROUTE_ALERT_TG_VERBOSE") == "1"
    for title, msg in pi_notifs:
        if _notify_user(title, msg, telegram=pi_tg):
            for skey in pi_sync_keys:
                delivered_stamps[skey] = now_ts
    if delivered_stamps:
        try:
            from .. import peer_sync as _peer_sync
            _peer_sync.publish_notify_stamps(delivered_stamps, now=now_ts)
        except Exception:  # noqa: BLE001
            pass

    save_state(state)
    failed_stages = persistent_failed_stages(state, only=only)
    for fname, finfo in failed_stages.items():
        if fname not in stages:
            alerts.append({
                "stage": fname,
                "kind": "stage_error_persistent",
                "key": finfo.get("error_code") or fname,
                "fail_streak": finfo["fail_streak"],
                "error": finfo.get("error"),
            })
    idle_tick = (
        not stages
        and not read_due
        and not decision["run"]
        and not only
        and not force
    )
    if idle_tick:
        # 正常 60s 空闲节拍（无任何阶段到期）：绝不按「什么都没跑」误判成 degraded，
        # 仅在 state 仍有未恢复的持久失败阶段或活跃模型探测失败时上浮 degraded。
        status = "degraded" if (failed_stages or active_models_error) else "healthy"
    else:
        status = aggregate_status(stages)
        # 杜绝 60s route-alerts 小轮把其它持久挂死的阶段掩盖成 healthy：
        # 只要 state 中仍有未恢复的 error 阶段，顶层绝不报 healthy（至少 degraded，并在包内显式挂出 failed_stages）。
        if status == "healthy" and (failed_stages or active_models_error):
            status = "degraded"
    # spend-watch critical 固定区块 + alerts-latest.json（2026-12-15 可见面）：
    # 只有本轮确有 spend-watch 真实结果才刷新文件；阶段缺席（空轮）不写、
    # 故障时保留最近非空 critical 并以 degraded/error 外显（不写空数组冒充无告警）。
    spend_critical, spend_fresh, spend_fault = _spend_watch_snapshot(stages, state)
    if spend_fresh:
        spend_latest_path = persist_spend_alerts_latest(spend_critical, now_ts)
    elif spend_fault is not None:
        preserved = [a for a in spend_critical if a.get("kind") != "stage-error"]
        spend_latest_path = persist_spend_alerts_latest(
            preserved, now_ts, degraded=True, error=spend_fault)
    else:
        spend_latest_path = SPEND_ALERTS_LATEST_PATH if SPEND_ALERTS_LATEST_PATH.is_file() else None
    packet = build_packet(
        run_id=run_id, started_at=started_at, status=status, stages=stages,
        alerts=alerts, apply_enabled=apply_enabled,
        extra={
            "idle": idle_tick,
            "members": {key: decision.get(key)
                        for key in ("run", "reason", "models", "blocked_models")},
            "failed_stages": failed_stages,
            "net_fail_streak": int(net_state.get("fail_streak") or 0),
            "active_account": ctx["active_account"],
            "standby_accounts": ctx["standby_accounts"],
            "active_models": active_models_list,
            "skipped_inactive_models": ctx["skipped_inactive_models"],
            "shared_cache": ctx["shared_cache"],
            "spend_watch_critical": spend_critical,
            "spend_watch_degraded": spend_fault is not None,
            "spend_watch_error": spend_fault,
            "spend_alerts_latest": str(spend_latest_path) if spend_latest_path else None,
        },
    )
    append_completion(packet)
    return packet


def append_completion(packet: dict) -> None:
    """水位文件（宿主 index.mjs 同格式）+ completions.jsonl 追加（尽力而为，不吞错）。"""
    COMPLETION_PATH.parent.mkdir(parents=True, exist_ok=True)
    record = {"job": JOB_NAME, "at": packet["finished_at"], "ms": None,
              "status": packet["status"], "run_id": packet["run_id"],
              "error": packet.get("reason"), "packet": packet}
    tmp = COMPLETION_PATH.with_suffix(COMPLETION_PATH.suffix + f".tmp.{os.getpid()}")
    tmp.write_text(json.dumps(record, ensure_ascii=False), encoding="utf-8")
    os.chmod(tmp, 0o600)
    os.replace(tmp, COMPLETION_PATH)


def render_table(packet: dict) -> str:
    lines = [f"a6api-maintenance {packet['status']}  apply={packet.get('apply')}"]
    for name, entry in packet["stages"].items():
        lines.append(f"  {name:<14} {entry['status']:<9} {entry['ms']:>6}ms  exit={entry['exit_code']}")
        if entry.get("error"):
            lines.append(f"    ! {entry['error'][:160]}")
    if packet.get("failed_stages"):
        lines.append(f"  persistent_failed_stages: {len(packet['failed_stages'])}")
        for fname, finfo in packet["failed_stages"].items():
            lines.append(
                f"    ! {fname} streak={finfo.get('fail_streak')} "
                f"{finfo.get('error_code')}: {str(finfo.get('error') or '')[:120]}"
            )
    if packet["alerts"]:
        lines.append(f"  alerts: {len(packet['alerts'])}")
        for alert in packet["alerts"][:10]:
            lines.append(f"    - {alert.get('kind')}: {alert.get('key')}")
    if packet.get("spend_watch_critical"):
        lines.append(f"  spend-watch critical: {len(packet['spend_watch_critical'])}")
        for alert in packet["spend_watch_critical"]:
            detail = str(alert.get("msg") or alert.get("key") or "")[:160]
            lines.append(f"    ! {alert.get('kind')}: {detail}")
    members = packet.get("members") or {}
    if members:
        lines.append(f"  members: {'run' if members.get('run') else 'skip'} "
                     f"{members.get('reason')}  models={members.get('models') or '-'}")
        if members.get("blocked_models"):
            lines.append(f"    blocked: {members['blocked_models']}")
    return "\n".join(lines)


def busy_packet(now_ts: float | None = None, path: Path | None = None) -> dict:
    """另一实例持锁时的完成包：status=busy / error_code=MAINT-BUSY，不含任何阶段。

    只用既有字段 + `reason`/`busy_reason` 两个附加键；不读也不写 state.json、不刷成功水位，
    否则「甲在跑、乙报 busy」会互相覆盖阶段记账，正是假 error 的来源。
    """
    holder = lock_holder_pid(path)
    packet = build_packet(
        run_id=uuid.uuid4().hex[:12], started_at=_iso(now_ts), status="busy",
        # 本轮什么都没执行，所以 apply=off / dry_run=true 是对既成事实的陈述，
        # 不按环境变量乐观声称「已武装」。
        stages={}, alerts=[], apply_enabled=False,
        extra={"reason": "另一实例持锁运行中，本轮跳过（未跑阶段、未写 state）",
               "busy_reason": (f"lock held by pid {holder}" if holder is not None
                               else "lock held by another process")},
    )
    return packet


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description="A6API 巡检/路由调优单入口编排器")
    parser.add_argument("--json", action="store_true", help="输出完成包 JSON")
    parser.add_argument("--table", action="store_true", help="输出人类可读摘要")
    parser.add_argument("--force", action="store_true", help="忽略阶段间隔，全部阶段都跑")
    parser.add_argument("--stage", default=None, help="只跑指定阶段（调试用）")
    parser.add_argument("--base", default=None, help="覆盖 A6API base URL（透传子脚本）")
    args = parser.parse_args(argv)

    known = {stage["name"] for stage in STAGES}
    if args.stage in STAGE_ALIASES:
        # 已退场阶段名（route-apply）只做兼容映射，并显式告知：写入口已换人。
        print(f"⚠ --stage {args.stage} 已退场：改用 {STAGE_ALIASES[args.stage]}",
              file=sys.stderr)
        args.stage = STAGE_ALIASES[args.stage]
    if args.stage and args.stage not in known:
        print(f"未知阶段 {args.stage!r}；可用: {sorted(known)}", file=sys.stderr)
        return 2

    # 单飞门：拿不到锁就立刻退（exit 0 + busy 包），绝不跑阶段、绝不碰 state.json。
    fd = try_acquire_lock()
    if fd is None:
        packet = busy_packet(time.time())
        # busy 固定输出 JSON（即使没给 --json）：宿主与人工都按这一行判读「本轮被让出」。
        print(json.dumps(packet, ensure_ascii=False))
        return 0
    try:
        # 信号转 SystemExit，让 finally 一定能释放锁（阶段超时/异常同理）。
        with _sigterm_as_exit():
            packet = run(time.time(), force=args.force, only=args.stage, base=args.base)
    finally:
        release_lock(fd)
    if args.table or not args.json:
        print(render_table(packet))
    if args.json:
        print(json.dumps(packet, ensure_ascii=False))
    return EXIT_BY_STATUS.get(packet["status"], 2)


if __name__ == "__main__":
    raise SystemExit(main())
