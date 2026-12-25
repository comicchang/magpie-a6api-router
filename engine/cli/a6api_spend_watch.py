#!/usr/bin/env python3
"""a6api_spend_watch — A6API 账号级用量/扣费/缓存命中定期巡检（只读 + 告警）。

背景（2026-11-13 事故）：task/smol 的 gemini-3.8-flash 流量经智能路由落到渠道
#6992（输入 $0.036/1M、24h 缓存命中 45.8%），数小时烧穿余额（当日 $5.65），
且流量来自 fleet 其他机器直连、本机 magpie 路由日志完全看不到——账号侧
（/api/log/self）才是唯一全量账面。本脚本做该账面的定期巡检。

检查项（阈值均可调）：
  balance  剩余额度 < --min-balance（USD）；
  debt     当日存在「余额不足…按余额封顶扣款，欠 $x」行 → 立即告警；
  hourly   近 60 分钟扣费 > --hourly-budget（USD）；
  daily    当日扣费 > --daily-budget（USD）；
  mix      当日单一模型扣费占比 > --max-model-share；
  cache    有 ≥10 次流量的模型里，平台 24h 缓存命中率 < --min-cache-bps（万分比）的
           渠道；同模型多渠道折叠为一条 key=cache:model（msg 列最严重 ≤3 个渠道）。
  drift    模型实际计费输入价 ≥ --price-drift-ratio × 该模型健康渠道
           （recent_success_rate ≥ 90%）最低输入价（msg 附「建议刷新 pool-prices.json 网关池价快照」）。
  collapse 渠道级坍缩（E2b，告警-only，key=collapse:model，同模型多渠道折叠为一条）：①∨②∨③
           ① 1h 窗 req≥ --collapse-min-reqs ∧ 本地缓存命中 < --collapse-hit-bps
             ∧ 单位成本 > --collapse-cost-ratio × peer-floor（排除本渠道的当日
             blended 成本地板，仅计 prompt≥1000 的真实请求行）；
           ② cache_write_1h/input 价格比 > --collapse-write-ratio ∧ req≥1
             （write 陷阱价，健康渠道常态 ~1.6）；
           ③ 平台 24h 缓存命中 < --collapse-market-hit-bps ∧ req≥ --collapse-min-reqs
             （2026-11-18 加 req 门：1~4 次的小样本命中率无统计意义，曾每轮刷屏；
             原先的 req≥1 小流量兜底由此退出）。

  guard    type5 失败行 content 命中 402 价格保护签名（「固定路线因价格变化而暂停」）
           → kind=guard，key=guard:model，附比价三要素与 plan-only 建议（不自动
           unpin；价格持续 ≥24h 未回落才建议 unpin+re-pin）。签名不匹配只进
           failure_rows 计数，不告警。
  scope    分析窗内出现不属于我们的模型（模型过滤子串撞车，或 --all-models 全站
           审计时的别家消耗）且金额 > --mix-min-charge → 一条 kind=scope，
           key=scope:foreign，msg 带模型名与金额。

两级取数（2026-11-18 效率改造：全天逐页扫 10000 行 ≈ 512s，且撞 10000 行服务端
上限被截断；两级后 ≈ 2 次 stat + 每模型 1–2 页）：
  账户级（预算族 balance/hourly/daily/debt 的金额部分）：
    /api/log/self/stat?type=0&start_timestamp=… 一次约 1.7s 返回 {quota,rpm,tpm}，
    quota/500000 = USD。当日与近 1 小时的扣费都是**全量账面**（不是行采样），
    日/小时预算只读它 → 见 apply_account_totals()（其它烧钱渠道的消耗也逃不掉）。
  模型级（mix/cache/drift/collapse/peak/guard/debt 行）：
    只拉 profiles/omp/models.yml 里 A6API 注册的模型（a6api_scope.our_models），
    每模型一次 model_name 过滤分页（/api/log/self），窗口 --analysis-window-min
    （默认 60 分钟），每模型页数上限 --model-max-pages（默认 10），模型间
    --fetch-workers 路并发（默认 4；1=串行，结果逐行一致）。
  --all-models 逃生阀：退回旧的「当日全量 fetch_rows」路径（行集即完整账本，
    预算族由行集直接算出；供人工全站审计，慢）。
  --models a,b：显式覆盖模型集（优先于 models.yml；models.yml 坏掉时的
    手动兜底）。
  debt 行只在被扫描的模型/窗口里可见（行级标记）；账户级余额 P0 仍覆盖外部
  消耗导致的余额衰减，调度 15min 节拍 + 60min 分析窗无漏窗。

噪声闸（2026-11-18 live：一轮 13 条、同模型多渠道每轮换 key 绕过去重）：
  cache/collapse 的 key 不含 channel_id（渠道组合每轮变化会让 24h 冷却失效）；
  单轮 P1 最多 --max-p1-alerts（默认 5）条，其余折叠成一条 kind=suppressed/
  key=suppressed 汇总（msg 写被折叠条数与 kind 分布）；P0（balance/debt/hourly/
  daily）与完整性信号（scan）永不折叠。

单位口径（2026-11-13 实测校准）：扣费行 quota = 500,000 单位/USD（与控制台
「扣费金额」列一致）；剩余额度 stat.quota = 1,000,000 单位/USD（与充值行
「＄x 额度」口径一致）。两个口径不混用。

凭据只从环境变量读（A6API_CONSOLE_TOKEN / A6API_CONSOLE_UID，约定同
scripts/a6api_status.py）；绝不打印/落盘。缺凭据直接报错退出（exit 2）。

用法：
    python3 scripts/a6api_spend_watch.py [--json | --table] [阈值参数]
    python3 scripts/a6api_spend_watch.py --models a,b --analysis-window-min 120
    python3 scripts/a6api_spend_watch.py --tail        # 15min 快捷档（同样只查我们的模型）
    python3 scripts/a6api_spend_watch.py --all-models  # 逃生阀：当日全量行集（人工全站审计）

周期宿主 = magpie 插件调度器（原 launchd 定时已裁撤）。

退出码：0 无告警；1 有告警；2 参数/凭据/认证错误（会话过期属此类，需刷新
A6API_CONSOLE_TOKEN）。告警时 osascript 弹通知（--quiet 关闭）。
连接类故障（`fetch_error`：SSL EOF/连接重置/5xx/超时）只记账不弹窗——取数层已自动
重试，仍失败就等下一轮复测（2026-11-19 用户裁定）；凭据失效（`auth_required`）仍弹窗。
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
import hashlib
import json
import os
import socket
import subprocess
import sys
import uuid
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

# 直跑脚本形态（magpie 调度器 exec 本文件）时 sys.path 不含仓库根，scripts.* 子包
# 不可导入（2026-11-14 live 实锤：tail 档 ModuleNotFoundError）——对齐
# selfheal(:48)/route_pin(:76) 的既有 bootstrap 同款两行。
if str(REPO_ROOT) not in sys.path:
    sys.path.insert(0, str(REPO_ROOT))

# 缓存命中门槛的唯一真源（scripts/a6api_route_pin.CACHE_FLOORS）：本模块的 cache /
# collapse 分支③ 只从它派生，绝不自持数值常量（门槛由池地板覆盖，见 route_pin 注释）。
from . import a6api_route_pin as route_pin  # noqa: E402

# 分析范围的唯一真源（models.yml 的 A6API 模型表）与两级取数的账户级 stat 端点。
# 单向依赖：a6api_scope 不 import 本模块（见其 docstring），故可直接模块级导入。
from .. import a6api_scope  # noqa: E402
from .. import load_engine_module as _load_engine_module  # noqa: E402

_http = _load_engine_module("a6api_http")
_accounts_mod = _load_engine_module("a6api_accounts")

def _alert_bps(thresholds: dict, key: str, model: str) -> float:
    """告警门槛解析：显式阈值优先；None → route_pin 声明表派生（池会剔除的区段先告警）。"""
    value = thresholds.get(key)
    if isinstance(value, (int, float)) and not isinstance(value, bool):
        return float(value)
    return float(route_pin.cache_alert_bps(model))


DEFAULT_BASE = _http.DEFAULT_BASE
QUOTA_PER_USD_CHARGE = _http.QUOTA_PER_USD_CHARGE
QUOTA_PER_USD_BALANCE = _http.QUOTA_PER_USD_BALANCE
HEALTHY_SUCCESS_BPS = _http.HEALTHY_SUCCESS_BPS
HEALTHY_PRICE_FLOOR_MICROS = 100  # drift 分母地板（$0.0001/1M）：低于它视为免费/试用渠道，不作比价基准
# drift 分母的离群低价闸：健康渠道集 ≥3 条时，剔除低于中位价该比例的渠道。
# 2026-11-19 实证：deepseek #7176 挂 150µ（$0.00015/1M）、成功率 91%、样本 100 ——
# 绝对值地板与成功率门都挡不住它，但它只承载 1.4% 流量、把 2× 阈值变成 56× 假漂移
# （实际计费 $0.0085 vs 中位健康价 ~$0.0041）。成功率/样本数正常、只有价格量级离群，
# 所以判据必须是「相对该模型中位价」，不是绝对地板。
DRIFT_FLOOR_OUTLIER_RATIO = 0.2
DEBT_MARKER = _http.DEBT_MARKER  # 「余额不足，已按余额封顶扣款，欠 ＄x」
PAGE_SIZE = _http.PAGE_SIZE  # 接口实测上限就是 100/页
MAX_PAGES = _http.MAX_PAGES  # 全量档扫描上限（200×100 = 20000 行）
CHANNEL_LIST_LIMIT = 3  # 聚合告警 msg 里最多逐条列出的渠道/模型数（超出收尾「等 N 个」）
ANALYSIS_WINDOW_MIN = 60  # 模型级分析窗默认分钟数（--analysis-window-min）；账户级预算另有 stat 全量口径
MODEL_MAX_PAGES = 10  # 每模型翻页上限（--model-max-pages）：10×100 行/模型已远超单模型 1h 的真实量级
# 模型级取数并发度（--fetch-workers）：唯一真源在库层 a6api_scope.DEFAULT_FETCH_WORKERS，
# 本模块只转译成 CLI 默认值（2026-11-18：4 路把 17 模型的 97s 压到 ~35s）。
DEFAULT_FETCH_WORKERS = a6api_scope.DEFAULT_FETCH_WORKERS

DEFAULT_THRESHOLDS = {
    "min_balance": 1.0,
    "hourly_budget": 1.50,  # 常规重度编码峰值为 $0.4–$0.6/h；$1.50/h 对应异常失控烧钱才告警
    "daily_budget": None,  # 默认不设每日消费限额（仅显式传 --daily-budget > 0 时启用）
    "max_model_share": 0.6,
    # 命中门槛不自持数值：None = 按模型取 route_pin.CACHE_FLOORS 派生值
    # （= max(告警下界, 生效池地板)，池会剔除的区段不静默）；显式传值仍有最高优先级。
    "min_cache_bps": None,
    "min_cache_channel_reqs": 10,  # 单渠道至少 10 次流量才评 24h 低命中（杜绝 1 次流量误报）
    "price_drift_ratio": 2.0,
    # 峰时溢价路由（peak）：渠道挂牌价随小时浮动（实测 deepseek #7076 12h 7400µ → 14h 14800µ=2×，
    # #6932 7500µ → 13500µ；而 #3853/#7085 全天平价）。平台 price_asc 只看基础挂牌价，
    # 会把流量灌进峰时翻倍的渠道，故需按「当前小时挂牌价」判一次集中度。
    "peak_ratio": 1.5,      # 窗口加权挂牌价 ≥ 1.5× 同窗最便宜渠道 → 告警
    "peak_min_reqs": 20,    # 窗口内该模型最少请求数（低于此不判，避免小样本噪声）
    "peak_floor_min_share": 0.05,  # 作分母的渠道至少占窗口流量 5%（见 _peak_alerts docstring）
    "mix_min_charge": 1.0,  # 当日扣费低于此值不做集中度告警（小额噪声）
    # collapse（E2b 渠道级坍缩，告警-only）：①∨②∨③ 任一触发
    "collapse_min_reqs": 20,       # 分支① 1h 窗最小请求数
    "collapse_hit_bps": 2000,      # 分支① 本地 1h 缓存命中率 < 20%
    "collapse_cost_ratio": 1.5,    # 分支① 窗口单位成本 > 1.5× peer-floor（排除本渠道的 24h 混合单成本地板）
    "collapse_write_ratio": 3.0,   # 分支② cache_write_1h/input 价格比 > 3（健康渠道常态 ~1.6；抓 #6286 型 write 陷阱价），req≥1
    # None = 按模型取 route_pin 声明表派生告警门槛（与 min_cache_bps 同源但 req 门槛更松）
    "collapse_market_hit_bps": None,
    # 单轮 P1 告警上限（2026-11-18 live 一轮 13 条：小样本 + 多渠道分裂把通知刷成墙）。
    # 超出的折叠为一条 kind=suppressed 汇总；P0 与 scan 完整性信号不受此闸约束。
    "max_p1_alerts": 5,
    # served-drift（2026-12-15 事故）：平台按订阅模型（-1017）派发却实际服务 plain 模型，
    # 份额过半且量足够 → 告警（key=served-drift:model）。分母=served 已知的条数，分子=不一致条数。
    "served_drift_share": 0.5,
    "served_drift_min_mismatch": 20,
    # stale-price：picked 模型在 pool-prices.json 中缺失或观测超过此时长 → 告警（key=stale-price:model）。
    # 26h：价格证据供给侧正常节奏为小时级，超 26h 必是断供而非慢。
    "stale_price_max_age_h": 26,
}

# 402 价格保护签名（type5 失败行 content）；plan-only：不自动 unpin，仅提示人工执行 plan 命令
PRICE_GUARD_SIGNATURES = _http.PRICE_GUARD_SIGNATURES
PRICE_GUARD_STABLE_HOURS = 24  # 价格持续 ≥24h 未回落才建议 unpin+re-pin

# ---- 完成协议与告警升级钟（2026-11-14 BillingGuard 切片1） ----
SCHEMA_VERSION = 1  # 完成包 schema 版本（升级须同步 index.mjs validatePacket）
JOB_NAME = "spend-watch"
ALERTS_P0_KINDS = ("balance", "debt", "hourly", "daily")  # 资金即时风险=P0，其余=P1
P0_RENOTIFY_S = 12 * 3600  # P0 未解重发钟（12h，与 billing-guard 统一防刷屏）
P1_RENOTIFY_S = 7 * 86400  # P1 周摘要：同日同模型的结构性问题不逐日重发（2026-11-18 用户裁定）
from .._compat import env_get, kill_switch_candidates, resolve_billing_state_dir, resolve_cache_path

KILL_SWITCH_PATH = resolve_cache_path("a6api-spend-watch.disabled")
_DEFAULT_KILL_SWITCH_PATH = KILL_SWITCH_PATH
BILLING_GUARD_DIR = resolve_billing_state_dir()
POOL_PRICES_PATH = BILLING_GUARD_DIR / "pool-prices.json"

# ---- 单轮 P1 上限（2026-11-18 live：一轮 13 条 + 同模型多渠道每轮换 key 绕过去重） ----
# 折叠排序 = 严重度档（本表）→ 同档内按 alert["weight"]（扣费/次数/倍数等量级）降序。
# 档位序「钱已经在错的地方烧」→「结构性观察」：402 价格保护 > 渠道坍缩/低命中 >
# 计费价漂移 > 峰时溢价 > 集中度。未登记 kind 落 0 档（排在所有已登记之后）。
P1_SEVERITY_RANK = {
    "guard": 7,     # 402 价格保护签名（已有请求被挡/被计错价）
    "cost": 6,      # tail 档统一成本守卫
    "peak": 5,      # 峰时溢价路由：钱此刻按 1.5–2× 计费，最可操作
    "drift": 4,     # 实付价 ≥ 健康渠道倍数（价锚漂移）
    "collapse": 3,  # 渠道级坍缩（命中塌 + 单位成本高）
    "served-drift": 3,  # served 与订阅不一致过半（同坍缩档：钱在错的模型上烧）
    "scope": 3,     # 非我们模型的消耗（价锚/预算都不覆盖它，和坍缩同档）
    "cache": 2,     # 24h 命中低于池地板（结构性离池）
    "stale-price": 1,  # 池价缺失/过期（结构性观察：价锚地基问题）
    "mix": 1,       # 单模型集中度
}
# 完整性/汇总信号永不折叠：截断外显、被折叠的汇总自身（保证幂等）。
P1_PINNED_KINDS = ("scan", "suppressed", "account_stat")


def _is_pinned_alert(alert: dict) -> bool:
    """P0（资金即时风险）与完整性信号绕过单轮上限。"""
    kind = str(alert.get("kind") or "")
    key = str(alert.get("key") or "")
    return kind in ALERTS_P0_KINDS or kind in P1_PINNED_KINDS or key.startswith("cost:block:")


def _apply_p1_cap(alerts: list[dict], max_p1: int | None) -> list[dict]:
    """单轮 P1 上限：保 P0/完整性信号，其余按 severity→量级取前 max_p1 条，
    余下折叠成一条 kind=suppressed/key=suppressed 汇总（msg 写条数与 kind 分布）。

    幂等：已折叠的列表再跑一次不变（suppressed 自身 pin，已折叠计数并入原汇总）。
    max_p1 非 int/None → 不设上限（阈值显式关掉）。
    """
    if not alerts or isinstance(max_p1, bool) or not isinstance(max_p1, int) or max_p1 < 0:
        return alerts
    pinned = [a for a in alerts if _is_pinned_alert(a)]
    p1 = [a for a in alerts if not _is_pinned_alert(a)]
    folded: dict[str, int] = {}
    for a in pinned:
        if a.get("kind") == "suppressed":
            folded.update({str(k): int(v) for k, v in (a.get("folded_kinds") or {}).items()})
    if len(p1) <= max_p1 and not folded:
        return alerts
    ranked = sorted(p1, key=lambda a: (P1_SEVERITY_RANK.get(str(a.get("kind") or ""), 0),
                                       float(a.get("weight") or 0.0)), reverse=True)
    kept = {id(a) for a in ranked[:max_p1]}
    for alert in ranked[max_p1:]:
        kind = str(alert.get("kind") or "unknown")
        folded[kind] = folded.get(kind, 0) + 1
    total = sum(folded.values())
    dist = "、".join(f"{k}×{n}" for k, n in sorted(folded.items(), key=lambda kv: (-kv[1], kv[0])))
    out = [a for a in alerts if a.get("kind") != "suppressed"
           and (_is_pinned_alert(a) or id(a) in kept)]
    out.append({
        "kind": "suppressed",
        "key": "suppressed",
        "msg": (f"另有 {total} 条 P1 告警已折叠（{dist}）：单轮上限 {max_p1} 条"
                f"（--max-p1-alerts）；P0 与完整性信号不受限"),
        "folded_kinds": folded,
    })
    return out


def _format_channel_list(items: list[tuple[int, str]]) -> str:
    """聚合告警的渠道清单：最严重的前 CHANNEL_LIST_LIMIT 个逐条列出，其余收尾计数。"""
    shown = [f"#{channel} {desc}" for channel, desc in items[:CHANNEL_LIST_LIMIT]]
    if len(items) > CHANNEL_LIST_LIMIT:
        shown.append(f"等 {len(items)} 个渠道")
    return "；".join(shown)


def _hit_text(bps: float | None) -> str:
    """平台 24h 命中率的文字形态（缺失=未知，绝不补 0）。"""
    return f"{bps / 100:.1f}%" if isinstance(bps, (int, float)) else "未知"


def _cache_alert(model: str, low: list[tuple[int, float, int]], limit: float) -> dict:
    """同模型多渠道 24h 低命中 → 一条 key=cache:{model}（渠道数每轮变化不再换 key）。"""
    ordered = sorted(low, key=lambda t: (t[1], -t[2]))  # 命中率最低最严重，同档流量多者先
    items = [(ch, f"命中 {hit / 100:.1f}%（{reqs} 次流量）") for ch, hit, reqs in ordered]
    return {
        "kind": "cache",
        "key": f"cache:{model}",
        "msg": (f"{model} 24h 缓存命中 < {limit / 100:.0f}% 的渠道 {len(low)} 个："
                f"{_format_channel_list(items)}"),
        "channels": [{"channel": ch, "hit_bps": hit, "reqs": reqs} for ch, hit, reqs in ordered],
        "weight": float(sum(reqs for _ch, _hit, reqs in ordered)),
    }


def _truncated_alert(*, all_models: bool, models: list[str], truncated_models: list[str],
                     max_pages: int) -> dict:
    """scan:truncated 外显（kind=scan 永不折叠）：少算了哪些账必须能看见。

    全量档=撞 fetch_rows 的 MAX_PAGES 封顶（旧 4000 行封顶曾把全天账单低估一半）；
    模型级=某些模型撞 --model-max-pages 页封顶，这些模型的统计是按不完整行集算的。
    """
    if all_models:
        detail = (f"账面扫描撞上 {MAX_PAGES}×{PAGE_SIZE} 行封顶，统计少算窗外行"
                  "（旧 4000 行封顶曾把全天账单低估一半）")
    else:
        names = "、".join(truncated_models[:CHANNEL_LIST_LIMIT])
        more = f" 等 {len(truncated_models)} 个模型" if len(truncated_models) > CHANNEL_LIST_LIMIT else ""
        detail = (f"模型级扫描撞上封顶：{names}{more} 每模型 {max_pages}×{PAGE_SIZE} 行仍未取到窗外行"
                  f"（在查 {len(models)} 个模型）——这些模型的命中/坍缩/漂移统计少算，"
                  "可调 --model-max-pages 或改用 --all-models")
    return {"kind": "scan", "key": "scan:truncated", "msg": detail}


class AuthRequired(SystemExit):
    """凭据缺失/失效 = 监控故障（monitor fault），不是业务检出。

    继承 SystemExit 保住既有外部契约（selfheal `except (Exception, SystemExit)`
    全捕获；裸调用点仍干净退出而非 traceback），main 内部截获后走 exit 2 专属
    出口（last_error 落盘+journal+弹窗），2026-11-14 反方 B 封口「凭据过期静默失败」。
    """


_ACTIVE_CONSOLE_TOKEN: str = ""


def api_get(base: str, path: str, sess: str, uid: str, *, console_token: str = "") -> dict:
    """GET 控制台接口：取数/超时/瞬时重试语义只有一份（a6api_scope._request）。

    本模块只做异常翻译：库层 scope.AuthRequired（RuntimeError）→ 本模块 AuthRequired
    （SystemExit），保住既有 exit 2 出口与 selfheal 捕获契约。
    """
    tok = console_token or ("" if sess else _ACTIVE_CONSOLE_TOKEN)
    try:
        if tok:
            return a6api_scope._request(f"{base}{path}", sess, uid, console_token=tok)
        return a6api_scope._request(f"{base}{path}", sess, uid)
    except a6api_scope.AuthRequired as exc:
        raise AuthRequired(str(exc)) from exc


def require_credentials(account_id: str | None = None) -> tuple[str, str]:
    try:
        auth = _http.require_account_credentials(account_id)
    except LookupError as exc:
        raise AuthRequired(str(exc)) from exc
    return auth.token, auth.uid


_DEFAULT_REQUIRE_CREDENTIALS = require_credentials


def _resolve_auth(account_id: str | None = None):
    if require_credentials is not _DEFAULT_REQUIRE_CREDENTIALS:
        tok, uid = require_credentials()
        return _http.ConsoleAuth(
            mode="bearer",
            token=tok,
            uid=uid,
            account_id=account_id or "default",
            token_name=_http.DEFAULT_TOKEN_NAME,
        )
    try:
        return _http.require_account_credentials(account_id)
    except LookupError as exc:
        raise AuthRequired(str(exc)) from exc


@contextlib.contextmanager
def _auth_context(auth):
    global _ACTIVE_CONSOLE_TOKEN
    prev = _ACTIVE_CONSOLE_TOKEN
    _ACTIVE_CONSOLE_TOKEN = (
        getattr(auth, "token", "") or ""
        if getattr(auth, "mode", "") == "bearer"
        else ""
    )
    try:
        yield auth
    finally:
        _ACTIVE_CONSOLE_TOKEN = prev


parse_other = _http.parse_other
usd_charge = _http.usd_charge
usd_balance = _http.usd_balance


def fetch_rows(base: str, sess: str, uid: str, since_ts: int) -> tuple[list[dict], bool]:
    """拉取 created_at >= since_ts 的账面行（新→旧，翻页到时间窗外或达上限）。

    返回 (rows, truncated)：truncated=True 表示撞上扫描封顶、账面统计**少算了**，
    必须以 scan:truncated 告警外显（2026-11-14 事故：4000 行封顶把全天 7407 行
    的账单算成一半，静默低估）。
    """
    rows: list[dict] = []
    truncated = False
    for page in range(1, MAX_PAGES + 1):
        data = api_get(
            base,
            f"/api/log/self?p={page}&page_size={PAGE_SIZE}",
            sess,
            uid,
        ).get("data") or {}
        items = data.get("items") or []
        if not items:
            break
        stop = False
        for item in items:
            created = int(item.get("created_at") or 0)
            if created < since_ts:
                stop = True
                break
            rows.append(item)
        if stop or len(items) < PAGE_SIZE:
            break
        if page == MAX_PAGES:
            truncated = True  # 撞封顶且窗外行仍可能在后面
    return rows, truncated


def _models_arg(raw: str) -> list[str]:
    """--models 解析：逗号分隔、去空、保序去重；全空 → argparse 报错（exit 2）。"""
    models = [m.strip() for m in raw.split(",") if m.strip()]
    if not models:
        raise argparse.ArgumentTypeError("--models 需要逗号分隔的模型 id 列表（不能为空）")
    return list(dict.fromkeys(models))


def resolve_scope_models(explicit: list[str] | None) -> list[str]:
    """分析范围：--models 显式覆盖优先，否则 models.yml 的 A6API 注册表。

    fail-loud（2026-11-18 两级取数）：models.yml 缺失/损坏（a6api_scope.our_models
    抛 RuntimeError）或筛出空集 → 直接抛，走 exit 2 监控故障出口。绝不让范围静默
    退化成空集——空范围 = 所有检查都「通过」，等于悄悄关掉巡检。
    """
    if explicit:
        return list(dict.fromkeys(explicit))
    models = a6api_scope.our_models()
    if not models:
        raise RuntimeError(
            "scope_empty: models.yml 的 A6API 模型表筛出空集，分析范围无从确定"
            "（禁用空集冒充健康；检查 profiles/omp/models.yml 或显式传 --models）"
        )
    return list(models)


def fetch_scope_rows(
    models: list[str],
    base: str,
    sess: str,
    uid: str,
    since_ts: int,
    *,
    page_size: int = PAGE_SIZE,
    max_pages: int = MODEL_MAX_PAGES,
    workers: int = DEFAULT_FETCH_WORKERS,
) -> tuple[list[dict], list[str]]:
    """只拉「我们的模型」窗口内的行：(rows, truncated_models)。

    薄壳：真正的分页/去重/排序/截断语义在 a6api_scope.fetch_model_rows_many（受控并发，
    结果与逐模型串行严格一致）。每模型一次服务端 model_name 过滤分页（省掉全站逐页翻），
    重叠行（过滤若是子串语义，A/B 两个模型可能带回同一行）按行 id 去重，结果按
    created_at 新→旧。任一模型撞页数上限 → 记进 truncated_models；调用方必须以
    scan:truncated 外显（禁静默少算：模型级统计是按这些行算的）。
    """
    if _ACTIVE_CONSOLE_TOKEN and not sess:
        return a6api_scope.fetch_model_rows_many(
            base, sess, uid, models, since_ts,
            page_size=page_size, max_pages=max_pages, workers=workers,
            console_token=_ACTIVE_CONSOLE_TOKEN,
        )
    return a6api_scope.fetch_model_rows_many(
        base, sess, uid, models, since_ts,
        page_size=page_size, max_pages=max_pages, workers=workers,
    )


def _usd_total(totals: dict, label: str) -> float:
    """stat 端点扣费字段 → USD；缺失/非数字 = 监控故障（禁回落 0 伪造预算）。"""
    value = (totals or {}).get("charge_usd")
    if isinstance(value, bool) or not isinstance(value, (int, float)):
        raise RuntimeError(
            f"usage_totals_unreadable: {label}扣费字段缺失或非数字: {value!r}（禁回落 0 伪造预算）"
        )
    return float(value)


def apply_account_totals(summary: dict, day_totals: dict, hour_totals: dict) -> dict:
    """把**账户级全量**扣费写进预算口径（日预算/小时预算的唯一真源）。

    为什么必须覆盖：模型级取数只取了「我们的模型 × 分析窗」，行集 day_charge 是
    采样值（少算窗口外与非我们模型的消耗）。预算族判断绝不能落在采样上——否则别家
    烧的钱、我们窗口外的钱都会被算成「今天很省」。这里把 /api/log/self/stat 的全量
    quota（当日=本地日 0 点起，小时=近 3600s）写进 day_charge/hour_charge，evaluate
    的 daily/hourly 只读这两个字段；charge_basis 标记口径来源，完成包/state 里可见。
    """
    summary["day_charge"] = _usd_total(day_totals, "当日")
    summary["hour_charge"] = _usd_total(hour_totals, "近 1 小时")
    summary["charge_basis"] = "account_stat"
    summary["account_stat"] = {"day": dict(day_totals or {}), "hour": dict(hour_totals or {})}
    return summary


def collect_account_totals(base: str, *, day_start_ts: int, now_ts: int,
                           active_auth=None,
                           only_account: str | None = None) -> tuple[dict, dict, list[dict]]:
    """遍历所有启用账号的 `/api/log/self/stat`，汇总日/小时扣费。

    2026-12-01 复盘：故障切换后默认只统计活跃账号，另一账号的消费完全不可见
    （default 余额/扣费停在 25h 前）。这里逐账号取数并明显返回逐账号明细；
    单账号失败不伪造 0：记账条目带 `error`，由调用方转 P1 告警。
    余额与 `a6api_accounts` 状态逐账号回写（`last_balance_usd` 同步续鲜）。
    """
    accounts_mod = _accounts_mod
    try:
        accounts = accounts_mod.load_accounts()
    except (OSError, ValueError) as exc:
        raise RuntimeError(
            f"account_registry_unreadable: 账号注册表不可读（禁回落 0 伪造预算）: {exc}"
        ) from exc
    want = [(a.id, a) for a in accounts if getattr(a, "enabled", True)]
    if only_account:
        want = [(aid, a) for aid, a in want if aid == only_account]
        if not want:
            want = [(only_account, None)]
    if not want and active_auth is not None:
        # 账号注册表为空（极端/测试替身）时至少覆盖当前活跃账号，绝不返回空合计。
        want.append((getattr(active_auth, "account_id", None) or "default", None))
    day_total = {"charge_usd": 0.0}
    hour_total = {"charge_usd": 0.0}
    detail: list[dict] = []
    for aid, acct in want:
        try:
            auth = _resolve_auth(aid)
        except (AuthRequired, LookupError, ValueError) as exc:
            detail.append({"account": aid, "error": f"凭据不可用: {exc}"})
            continue
        if getattr(auth, "mode", "") == "none":
            detail.append({"account": aid, "error": "无控制台凭据"})
            continue
        console_token = getattr(auth, "token", "") or ""
        token_kw = {"console_token": console_token} if console_token else {}
        try:
            day = a6api_scope.fetch_usage_totals(
                base, console_token, auth.uid, day_start_ts, **token_kw)
            hour = a6api_scope.fetch_usage_totals(
                base, console_token, auth.uid, now_ts - 3600, **token_kw)
            day_usd = _usd_total(day, f"{aid} 当日")
            hour_usd = _usd_total(hour, f"{aid} 近 1 小时")
        except (RuntimeError, OSError, ValueError) as exc:
            detail.append({"account": aid, "error": f"{type(exc).__name__}: {exc}"})
            continue
        # 扣费已取到即先入账：余额读取失败不得丢弃已成功的 stat 合计。
        day_total["charge_usd"] += day_usd
        hour_total["charge_usd"] += hour_usd
        item = {"account": aid, "day_usd": round(day_usd, 6),
                "hour_usd": round(hour_usd, 6), "balance_usd": None}
        detail.append(item)
        try:
            balance = fetch_balance(base, console_token, auth.uid,
                                    console_token=console_token)
        except (AuthRequired, RuntimeError, OSError, ValueError) as exc:
            item["warning"] = f"余额读取失败: {type(exc).__name__}: {exc}"
            item["balance_error"] = f"{type(exc).__name__}: {exc}"
            continue
        item["balance_usd"] = round(balance, 6)
        try:
            accounts_mod.update_account_balance(aid, balance, now=float(now_ts))
        except OSError as exc:
            item["warning"] = f"账号余额状态写回失败: {exc}"
    ok_accounts = [d for d in detail if "error" not in d]
    if not ok_accounts:
        errors = "; ".join(str(d.get("error")) for d in detail[:3]) or "无可用账号"
        raise RuntimeError(
            f"account_totals_unreadable: 所有账号 stat 均失败（禁回落 0 伪造预算）: {errors}"
        )
    return day_total, hour_total, detail


def fetch_balance(base: str, sess: str, uid: str, *,
                  console_token: str = "") -> float:
    """钱包余额（USD）。真源=/api/user/self 的 quota（额度字段）。

    陷阱记录（2026-11-14 实锤）：旧实现读 /api/log/self/stat 的 quota——那是
    **累计消费**（≈used_quota，单调递增），不是余额；把递增的数当余额使
    min_balance 告警永不触发（「balance $4.55」实为已花掉的钱）。

    禁回落 0（2026-11-14 反方 C）：quota 缺失/非数字/布尔 → RuntimeError 走
    监控故障出口（exit 2），绝不 0 填充——伪造的 $0 余额会把「余额字段改名」
    这类接口漂移伪装成「余额耗尽」或「余额充足」两种相反的假象。
    """
    quota = ((api_get(base, "/api/user/self", sess, uid,
                      console_token=console_token).get("data") or {}).get("quota"))
    if isinstance(quota, bool) or not isinstance(quota, (int, float)):
        raise RuntimeError(
            f"balance_unreadable: 余额字段缺失或非数字: {quota!r}（禁回落 0 伪造余额）"
        )
    return usd_balance(quota)


def fetch_model_market(base: str, sess: str, uid: str, model: str) -> list[dict]:
    data = api_get(
        base,
        f"/api/marketplace/channels/search?page=1&page_size={PAGE_SIZE}"
        f"&sort=default&token_id=0&include_user_disabled=false&model={model}",
        sess,
        uid,
    ).get("data") or {}
    return data.get("items") or []


def _row_unit_cost_micros(other: dict) -> tuple[int, int]:
    """(billed_input_micros, cache_write_1h_micros) — collapse 分支②输入。"""
    inp = other.get("marketplace_price_input_micros")
    wr = other.get("marketplace_price_cache_write_1h_micros")
    return (
        int(inp) if isinstance(inp, (int, float)) and inp else 0,
        int(wr) if isinstance(wr, (int, float)) and wr else 0,
    )


def summarize(rows: list[dict], now_ts: int, day_start_ts: int) -> dict:
    """行集聚合：by_model / debt_rows / failure_rows 及**行集口径**的 day/hour 扣费。

    2026-11-18 起 rows 可能只是「我们的模型 × 分析窗」的采样集（默认档），此时
    day_charge/hour_charge 是采样值——默认档必须紧接着调 apply_account_totals()
    用 /api/log/self/stat 的全量值覆盖，预算族才成立；--all-models 档 rows 是当日
    全量，这里的值本身就是完整账本。
    """
    by_model: dict[str, dict] = {}
    debt_rows: list[dict] = []
    failure_rows: list[dict] = []  # type 5 失败台账（guard 签名检测输入面；不计扣费）
    day_charge = 0.0
    hour_charge = 0.0
    day_reqs = 0
    for row in rows:
        rtype = int(row.get("type") or 0)
        created = int(row.get("created_at") or 0)
        if rtype == 5:
            if day_start_ts <= created <= now_ts:
                failure_rows.append({
                    "id": row.get("id"),
                    "at": created,
                    "model": str(row.get("model_name") or ""),
                    "channel": int(row.get("channel") or 0),
                    "content": str(row.get("content") or "")[:200],
                })
            continue
        if rtype != 2:
            continue  # type 1 = 充值/账户事件，不计用量
        if created < day_start_ts:
            continue
        charge = usd_charge(row.get("quota"))
        day_charge += charge
        day_reqs += 1
        if created >= now_ts - 3600:
            hour_charge += charge
        content = str(row.get("content") or "")
        if DEBT_MARKER in content:
            debt_rows.append({"id": row.get("id"), "at": created, "content": content[:120]})
        model = str(row.get("model_name") or "")
        entry = by_model.setdefault(
            model,
            {"charge": 0.0, "reqs": 0, "cache_tokens": 0, "prompt_tokens": 0,
             "billed_input_micros": None, "channels": {}, "channel_windows": {}},
        )
        entry["charge"] += charge
        entry["reqs"] += 1
        other = parse_other(row)
        entry["cache_tokens"] += int(other.get("cache_tokens") or 0)
        entry["prompt_tokens"] += int(row.get("prompt_tokens") or 0)
        billed, write_1h = _row_unit_cost_micros(other)
        if billed:
            # blended 计费输入价=按 prompt_tokens 加权（2026-11-14 修「逐行覆盖取尾行」bug：
            # 旧实现尾行胜出、drift 判价靠运气；现=Σ(价×量)/Σ量，任一单行不可主导）
            ptok = int(row.get("prompt_tokens") or 0)
            prev_tok = entry["prompt_tokens"] - ptok
            prev = entry["billed_input_micros"]
            entry["billed_input_micros"] = (
                round((prev * prev_tok + billed * ptok) / entry["prompt_tokens"])
                if prev and entry["prompt_tokens"] else billed
            )
        channel = int(row.get("channel") or 0)
        if channel:
            entry["channels"][channel] = entry["channels"].get(channel, 0) + 1
            win = entry["channel_windows"].setdefault(
                channel,
                {"reqs": 0, "charge": 0.0, "cache_tokens": 0, "prompt_tokens": 0,
                 "input_micros": 0, "write_1h_micros": 0},
            )
            win["reqs"] += 1
            win["charge"] += charge
            win["cache_tokens"] += int(other.get("cache_tokens") or 0)
            win["prompt_tokens"] += int(row.get("prompt_tokens") or 0)
            if billed:
                win["input_micros"] = billed
            if write_1h:
                win["write_1h_micros"] = write_1h
    return {
        "day_charge": day_charge,
        "hour_charge": hour_charge,
        "day_reqs": day_reqs,
        "by_model": by_model,
        "debt_rows": debt_rows,
        "failure_rows": failure_rows,
    }


def cache_hit_bps(entry: dict) -> int | None:
    prompt = entry.get("prompt_tokens") or 0
    if prompt <= 0:
        return None
    # prompt_tokens 含 cache；命中率 = 缓存读 / prompt。
    return round(10000 * min(entry.get("cache_tokens") or 0, prompt) / prompt)


def evaluate(
    summary: dict,
    balance_usd: float,
    market_by_model: dict[str, list[dict]],
    thresholds: dict,
    rows: list[dict] | None = None,
    apply_p1_cap: bool = True,
    *,
    scope_models: list[str] | None = None,
    guard_first_seen: dict[str, int] | None = None,
) -> list[dict]:
    """告警集。apply_p1_cap=True（线上巡检）走单轮 P1 上限折叠；消费者若需要
    完整检测集（selfheal 出提案、离线重放校准阈值），传 False——上限是通知噪声闸，
    不是检测闸，折叠掉的那条不能被下游当成「没检出」。

    scope_models：我们的模型集（a6api_scope 口径）；给了才判「非我们模型的消耗」
    （kind=scope）。None = 不做范围判定（离线重放/单测的旧调用面）。
    guard_first_seen：模型 → 402 签名首见 ts（in/out，就地补新）。模型级取数只覆盖
    分析窗，「价格持续 ≥24h」必须跨轮记住首见，否则永远够不到该判据。
    """
    alerts: list[dict] = []
    if balance_usd < thresholds["min_balance"]:
        alerts.append({"kind": "balance", "key": "balance", "msg": f"剩余额度 ${balance_usd:.4f} < ${thresholds['min_balance']:.2f}"})
    for debt in summary["debt_rows"]:
        alerts.append({"kind": "debt", "key": "debt", "msg": f"出现余额封顶扣款欠费行：{debt['content']}"})
    if summary["hour_charge"] > thresholds["hourly_budget"]:
        alerts.append({"kind": "hourly", "key": "hourly", "msg": f"近 60 分钟扣费 ${summary['hour_charge']:.4f} > ${thresholds['hourly_budget']:.2f}"})
    daily_budget = thresholds.get("daily_budget")
    if daily_budget is not None and daily_budget > 0 and summary["day_charge"] > daily_budget:
        # 口径必须写在文案里：默认档 day_charge = /api/log/self/stat 全量（不是行采样），
        # --all-models 档 = 当日全量行集（也是完整账本）。绝无「按采样估的日预算」。
        basis = ("账户全量 /api/log/self/stat" if summary.get("charge_basis") == "account_stat"
                 else f"当日全量行集 {summary['day_reqs']} 次调用")
        alerts.append({"kind": "daily", "key": "daily",
                       "msg": f"当日扣费 ${summary['day_charge']:.4f} > ${daily_budget:.2f}（{basis}）"})
    # 集中度分母 = 分析窗内各家扣费之和（行集口径）。全量档该值与 day_charge 恒等
    # （每个 type-2 行都进了 by_model）；作用域档 day_charge 是账户全量（含别家消耗），
    # 拿它做分母会把自家的 100% 稀释掉——预算族仍用全量 day_charge，两口径不可混用。
    scope_charge = sum(float(entry.get("charge") or 0.0) for entry in summary["by_model"].values())
    if scope_charge >= thresholds["mix_min_charge"]:
        for model, entry in sorted(summary["by_model"].items(), key=lambda kv: -kv[1]["charge"]):
            share = entry["charge"] / scope_charge
            if share > thresholds["max_model_share"]:
                alerts.append({"kind": "mix", "key": f"mix:{model}",
                               "msg": f"{model} 占分析窗扣费 {share:.0%}（${entry['charge']:.4f} / 窗内合计 ${scope_charge:.4f}）> {thresholds['max_model_share']:.0%}",
                               "weight": float(entry["charge"])})
    # 范围外消耗：by_model 里出现不属于我们的模型（model_name 过滤若是子串语义会串进来，
    # --all-models 全站审计时则是别家的真实消耗）。只报超 --mix-min-charge 的，带名带钱。
    if scope_models is not None:
        foreign = [(model, float(entry.get("charge") or 0.0))
                   for model, entry in summary["by_model"].items()
                   if not a6api_scope.is_ours(model, scope_models)]
        hot = sorted(((m, c) for m, c in foreign if c > thresholds["mix_min_charge"]),
                     key=lambda mc: -mc[1])
        if hot:
            shown = "、".join(f"{m} ${c:.4f}" for m, c in hot[:CHANNEL_LIST_LIMIT])
            more = f" 等 {len(hot)} 个模型" if len(hot) > CHANNEL_LIST_LIMIT else ""
            alerts.append({
                "kind": "scope",
                "key": "scope:foreign",
                "msg": (f"非我们使用的模型占用扣费：{shown}{more}"
                        f"（> ${thresholds['mix_min_charge']:.2f}；价锚/预算都不覆盖这些模型）"),
                "models": [{"model": m, "charge": c} for m, c in hot],
                "weight": float(sum(c for _m, c in hot)),
            })
    for model, entry in summary["by_model"].items():
        if entry["reqs"] < 10:
            continue
        market_rows = market_by_model.get(model) or []
        used_channels = entry.get("channels") or {}
        limit = _alert_bps(thresholds, "min_cache_bps", model)
        low: list[tuple[int, float, int]] = []  # (channel, 24h 命中 bps, 当日流量次数)
        min_ch_reqs = int(thresholds.get("min_cache_channel_reqs") or 10)
        for row in market_rows:
            channel = int(row.get("channel_id") or 0)
            if channel not in used_channels:
                continue
            ch_reqs = int(used_channels[channel])
            if ch_reqs < min_ch_reqs:
                continue
            hit = row.get("cache_hit_rate_24h")
            if isinstance(hit, (int, float)) and hit < limit:
                low.append((channel, float(hit), ch_reqs))
        if low:
            alerts.append(_cache_alert(model, low, limit))
        billed = entry.get("billed_input_micros")
        from .. import peak_pricing as _pp

        healthy: list[tuple[int, int]] = []
        for r in market_rows:
            if (r.get("recent_success_rate") or 0) < HEALTHY_SUCCESS_BPS:
                continue
            rt_inp = _pp.realtime_price_micros(r, "input")
            if rt_inp is not None and rt_inp > 0:
                healthy.append((int(round(rt_inp)), int(r.get("channel_id") or 0)))
        healthy = [(price, ch) for price, ch in healthy if price >= HEALTHY_PRICE_FLOOR_MICROS]
        if billed and healthy:
            best, best_channel = drift_floor(healthy)
            if billed >= thresholds["price_drift_ratio"] * best:
                alerts.append({
                    "kind": "drift",
                    "key": f"drift:{model}",
                    "msg": (f"{model} 实际计费输入价 ${billed / 1e6:.4f}/1M ≥ "
                            f"{thresholds['price_drift_ratio']:.1f}× 健康渠道最低价 ${best / 1e6:.4f}/1M"
                            f"（#{best_channel}）"
                            "——建议刷新 pool-prices.json（网关池价快照真源，"
                            "否则预算/守卫继续按旧池价估）"),
                    "weight": float(billed) / float(best),
                })
    # 峰时溢价路由：用请求当时的挂牌价判「流量是否被灌进当前小时更贵的渠道」
    # （deepseek #7076 14h 起 7400µ→14800µ 而 #3853/#7085 平价，2026-11-18 实测）。
    _rows = rows if rows is not None else (summary.get("_scan") or [])
    _now_ts = max((int(r.get("created_at") or 0) for r in _rows), default=0)
    if _now_ts:
        alerts.extend(_peak_alerts(_rows, thresholds, _now_ts))
    # collapse 分支① peer-floor 需要行级重扫（summarize 只聚合），原始行经 _scan 注入；
    # day_start_ts 亦随 summarize 记账（_collapse_alerts 过滤当日行用）。
    summary["_scan"] = rows if rows is not None else summary.get("_scan") or []
    if "day_start_ts" not in summary:
        summary["day_start_ts"] = 0  # 单测构造的 summary 无此键：分支①退化为不可判（宁缺勿滥）
    alerts.extend(_collapse_alerts(summary, market_by_model, thresholds))
    # served-drift（行级面）：控制台行 other.served_model 与订阅模型不一致过半。
    # 只判 picked/scope 模型：meta 路由（group/*）served 天然不同名，纳入必误报。
    if rows:
        _pairs = _served_pairs_from_rows(rows)
        if scope_models is not None:
            _pairs = {m: _pairs[m] for m in scope_models if m in _pairs}
        alerts.extend(_served_drift_alerts_from_pairs(_pairs, thresholds))
    alerts.extend(_guard_alerts(summary.get("failure_rows") or [], market_by_model,
                                first_seen=guard_first_seen))
    # 单轮 P1 上限（2026-11-18 噪声闸）：P0（balance/debt/hourly/daily）与完整性信号
    # （scan）永不被折叠；超出的按 severity→量级取前 N 条，其余进 suppressed 汇总。
    return _apply_p1_cap(alerts, thresholds.get("max_p1_alerts"))


def peak_window_prices(rows: list[dict], now_ts: int, window_s: int = 3600) -> dict:
    """(model, channel) → 窗口内**平台挂牌**输入价（micros/USD per 1M）与请求数。

    用请求行 `other.marketplace_price_input_micros`（请求当时的挂牌价），
    不用扣费 blended（后者被缓存折扣与 cache-write 溢价搅浑，看不出渠道峰时倍率）。
    同一渠道同日不同小时可能给不同挂牌价——那正是峰时溢价信号。
    """
    acc: dict[tuple[str, int], list[int]] = {}
    for row in rows:
        if int(row.get("type") or 0) != 2:
            continue
        created = int(row.get("created_at") or 0)
        if created < now_ts - window_s or created > now_ts:
            continue
        other = parse_other(row)
        inp = other.get("marketplace_price_input_micros")
        if not isinstance(inp, (int, float)) or inp <= 0:
            continue
        key = (str(row.get("model_name") or ""), int(row.get("channel") or 0))
        acc.setdefault(key, []).append(int(inp))
    return {
        k: {"reqs": len(v), "price": sorted(v)[len(v) // 2]}
        for k, v in acc.items()
    }


def _peak_alerts(rows: list[dict], thresholds: dict, now_ts: int) -> list[dict]:
    """峰时溢价路由告警：窗口加权挂牌价 ≥ peak_ratio × 同窗最低渠道挂牌价。

    语义是「平台把流量灌进了当前小时更贵的渠道」（price_asc 只看基础价）。
    只看窗口内 ≥3 次的渠道，且模型总请求数 ≥ peak_min_reqs；告警-only。

    分母门槛（2026-11-19 实证）：只让**占窗口流量 ≥ peak_floor_min_share** 的渠道参与取
    最低价。旧口径「≥3 次即可」让 3/860 次的渠道把地板压到 $0.0003/1M，产出 30× 的
    无意义倍数（deepseek live）。分位而不是绝对次数：小样本模型（20 次）里 1 次=5%，
    大流量模型里则要求真实可替代的份额；没有渠道达标 → 证据不足，不告警（宁缺勿滥）。
    """
    ratio = thresholds.get("peak_ratio", 1.5)
    min_reqs = thresholds.get("peak_min_reqs", 20)
    min_share = float(thresholds.get("peak_floor_min_share", 0.05))
    by_model: dict[str, list[tuple[int, dict]]] = {}
    for (model, channel), info in peak_window_prices(rows, now_ts).items():
        if channel:
            by_model.setdefault(model, []).append((channel, info))
    alerts: list[dict] = []
    for model, items in by_model.items():
        total = sum(info["reqs"] for _, info in items)
        if total < min_reqs:
            continue
        priced = [(ch, info) for ch, info in items if info["reqs"] >= 3]
        if len(priced) < 2:
            continue
        floor_pool = [(ch, info) for ch, info in priced
                      if info["reqs"] / total >= min_share]
        if len(floor_pool) < 2:
            continue  # 没有两条「真实可替代」渠道 → 分母无证据，不判
        floor = min(info["price"] for _, info in floor_pool)
        if floor <= 0:
            continue
        weighted = sum(info["price"] * info["reqs"] for _, info in priced) / sum(
            info["reqs"] for _, info in priced
        )
        if weighted < ratio * floor:
            continue
        hot = [
            f"#{ch} ${info['price'] / 1e6:.4f}/1M×{info['reqs']}次({info['reqs'] / total:.0%})"
            for ch, info in sorted(priced, key=lambda kv: -kv[1]["reqs"])
            if info["price"] >= ratio * floor
        ]
        if not hot:
            continue
        alerts.append({
            "kind": "peak",
            "key": f"peak:{model}",
            "msg": (
                f"{model} 近 1h 渠道加权挂牌价 ${weighted / 1e6:.4f}/1M ≥ "
                f"{ratio:.1f}× 同窗最低 ${floor / 1e6:.4f}/1M；高价渠道：{'、'.join(hot[:3])}"
            ),
            "weight": float(weighted) / float(floor),
        })
    return alerts


def _collapse_alerts(summary: dict, market_by_model: dict[str, list[dict]], thresholds: dict) -> list[dict]:
    """E2b 渠道级坍缩（告警-only，key=collapse:model 供通知去重；同模型多渠道折叠为一条）。

    2026-11-13 事故实证的三种形态（gemini-3.8-flash 智能路由散落 5 个低命中渠道）：
      ① GLM 判据：1h 窗 req≥20 ∧ 本地缓存命中<20% ∧ 单位成本>1.5× peer-floor
         —— 抓 #4504 型（hit 0%、成本 3.5×）与 #6992 型（hit 55% 但混合价 2.4× 地板）。
      ② write 陷阱价：cache_write_1h/input 价格比 > 3（健康渠道常态 ~1.6）∧ req≥1
         —— 抓 #6286 型（write 价 5× input，靠缓存写费用烧钱，本地命中 57% 完全正常）。
      ③ 市场面兜底：平台 24h 缓存命中 < collapse_market_hit_bps ∧ req≥collapse_min_reqs
         —— 抓 #5361/#6350 型（1h 窗 req<20，分支①②结构性够不到）。2026-11-18 把
         req≥1 提到 collapse_min_reqs：1~4 次的小样本命中率纯噪声（live 实测每轮刷
         #3222 4 次 / #6460 1 次），且 key 按渠道分裂让 24h 冷却永远绕过去。
    平台级旁证（E0 实测）：池门槛有执法（cap 0.0001 + fallback=off → 503 无活跃候选），
    但 fallback 路径不继承门槛（同 cap + fallback=on → 200）——正是本判据要抓的绕门行为。
    """
    alerts: list[dict] = []
    min_reqs = thresholds["collapse_min_reqs"]
    hit_bps = thresholds["collapse_hit_bps"]
    cost_ratio = thresholds["collapse_cost_ratio"]
    write_ratio = thresholds["collapse_write_ratio"]
    market_hit_bps = thresholds.get("collapse_market_hit_bps")

    # peer-floor：按 (model, channel) 聚合全部行（真实请求 prompt≥1000），排除自身取最低 blended 成本。
    # summarize 不带时间戳明细，这里用入口行级重扫——由调用方经 summary["_scan"] 提供（见 evaluate 上方）。
    scan = summary.get("_scan") or []
    per_mc: dict[tuple[str, int], tuple[int, float]] = {}
    for row in scan:
        if int(row.get("type") or 0) != 2 or int(row.get("created_at") or 0) < summary.get("day_start_ts", 0):
            continue
        if (row.get("prompt_tokens") or 0) < 1000:
            continue
        key = (str(row.get("model_name") or ""), int(row.get("channel") or 0))
        chg, pr = per_mc.get(key, (0.0, 0))
        per_mc[key] = (chg + usd_charge(row.get("quota")), pr + (row.get("prompt_tokens") or 0))
    floors: dict[str, float] = {}
    for model in summary["by_model"]:
        others = [
            1e6 * chg / pr
            for (m2, _c2), (chg, pr) in per_mc.items()
            if m2 == model and pr > 0
        ]
        if others:
            floors[model] = min(others)

    for model, entry in summary["by_model"].items():
        market_rows = market_by_model.get(model) or []
        market_hit = {
            int(r.get("channel_id") or 0): r.get("cache_hit_rate_24h")
            for r in market_rows
        }
        limit = (market_hit_bps if isinstance(market_hit_bps, (int, float))
                 else _alert_bps(thresholds, "collapse_market_hit_bps", model))
        hits: list[dict] = []
        for channel, win in (entry.get("channel_windows") or {}).items():
            prompt = win["prompt_tokens"]
            hit_bps_local = round(10000 * min(win["cache_tokens"], prompt) / prompt) if prompt > 0 else 0
            cost = 1e6 * win["charge"] / prompt if prompt > 0 else 0.0
            reasons: list[str] = []
            if (
                win["reqs"] >= min_reqs
                and prompt > 0
                and hit_bps_local < hit_bps
                and floors.get(model, 0) > 0
                and cost > cost_ratio * floors[model]
            ):
                reasons.append(
                    f"1h {win['reqs']} 次 命中{hit_bps_local / 100:.0f}% 单位成本 ${cost:.4f}/1M"
                    f" > {cost_ratio}× peer-floor ${floors[model]:.4f}/1M"
                )
            if win["input_micros"] > 0 and win["write_1h_micros"] / win["input_micros"] > write_ratio:
                reasons.append(
                    f"cache_write_1h ${win['write_1h_micros'] / 1e6:.4f}/1M = "
                    f"{win['write_1h_micros'] / win['input_micros']:.1f}× input 价（> {write_ratio}，write 陷阱价）"
                )
            mh = market_hit.get(channel)
            # 分支③ 与分支① 同门：req≥1 的小样本命中率没有统计意义（2026-11-18 live：
            # 4 次 / 1 次流量每轮刷出 collapse key，且渠道组合变化让 24h 冷却失效）。
            if isinstance(mh, (int, float)) and mh < limit and win["reqs"] >= min_reqs:
                reasons.append(f"平台 24h 命中 {mh / 100:.1f}% < {limit / 100:.0f}%")
            if reasons:
                hits.append({
                    "channel": channel, "reqs": win["reqs"], "reasons": reasons,
                    "hit_bps_local": hit_bps_local,
                    "hit_bps_market": mh if isinstance(mh, (int, float)) else None,
                })
        if not hits:
            continue
        # 最严重优先：先看命中几条判据，再看 1h 请求量（量大=正在持续烧）。
        hits.sort(key=lambda h: (-len(h["reasons"]), -h["reqs"], h["channel"]))
        items = [
            (h["channel"],
             f"{h['reqs']} 次，命中 {h['hit_bps_local'] / 100:.1f}%/{_hit_text(h['hit_bps_market'])}："
             f"{'；'.join(h['reasons'])}")
            for h in hits
        ]
        alerts.append({
            "kind": "collapse",
            "key": f"collapse:{model}",
            "msg": f"{model} 疑似渠道坍缩 {len(hits)} 个渠道——{_format_channel_list(items)}",
            "channels": hits,
            "weight": float(sum(h["reqs"] for h in hits)),
        })
    return alerts


def _served_drift_alerts_from_pairs(pairs: dict, thresholds: dict) -> list[dict]:
    """served-drift：requested（订阅/picked）与 served 不一致份额 > share 且不一致条数 ≥ 下限。

    pairs：model → {served_name: count}（只计 served 已知的条数；未知绝不补 0 充当一致）。
    2026-12-15 实证：billing 事件 model=deepseek-v4.1-flash-1017、route.served=
    deepseek-v4.1-flash 占已知 served 的 73%（1577/2153），旧 cache/collapse 判据全漏。
    """
    share_thr = float(thresholds.get("served_drift_share", 0.5))
    min_mismatch = int(thresholds.get("served_drift_min_mismatch", 20))
    out: list[dict] = []
    for model in sorted(pairs):
        served_map = pairs.get(model) or {}
        known = sum(int(c) for c in served_map.values())
        mismatch = known - int(served_map.get(model, 0))
        if known <= 0 or mismatch < min_mismatch:
            continue
        share = mismatch / known
        if share <= share_thr:
            continue
        top_served, top_count = max(
            ((s, int(c)) for s, c in served_map.items() if s != model),
            key=lambda kv: kv[1], default=("", 0))
        out.append({
            "kind": "served-drift",
            "key": f"served-drift:{model}",
            "msg": (f"{model} 实际服务漂移：served={top_served} 占 {top_count}/{known} 条"
                    f"（不一致共 {mismatch} 条，份额 {share:.0%} > {share_thr:.0%}，"
                    f"且 ≥ {min_mismatch} 条）——订阅模型与实际服务模型不一致"),
            "weight": float(mismatch),
        })
    return out


def _served_pairs_from_rows(rows: list[dict]) -> dict[str, dict[str, int]]:
    """控制台账单行 → (model_name, other.served_model) 计数（同 billing_guard.py:825 口径）。"""
    pairs: dict[str, dict[str, int]] = {}
    for row in rows or []:
        if int(row.get("type") or 0) != 2:
            continue
        model = str(row.get("model_name") or "")
        if not model:
            continue
        other = parse_other(row)
        served = other.get("served_model", other.get("actual_model"))
        if not served:
            continue
        bucket = pairs.setdefault(model, {})
        bucket[str(served)] = bucket.get(str(served), 0) + 1
    return pairs


def _served_pairs_from_billing_events(paths: list[Path], since_ts: int) -> dict[str, dict[str, int]]:
    """billing-guard events-YYYY-MM-DD.jsonl → (model, route.served) 计数。

    实测结构（2026-12-15）：顶层 model + route.served（缺失时 route.attempts 末次 served）；
    文件缺失/坏行直接跳过（该检查是附加证据面，不拖垮主巡检）。
    """
    pairs: dict[str, dict[str, int]] = {}
    for path in paths:
        try:
            fh = path.open(encoding="utf-8")
        except OSError:
            continue
        with fh:
            for line in fh:
                try:
                    rec = json.loads(line)
                except (ValueError, TypeError):
                    continue
                if not isinstance(rec, dict):
                    continue
                occurred = str(rec.get("occurred_at") or "")
                if since_ts and occurred:
                    try:
                        ts = datetime.datetime.fromisoformat(
                            occurred[:-1] + "+00:00" if occurred.endswith(("Z", "z")) else occurred)
                        if ts.timestamp() < since_ts:
                            continue
                    except ValueError:
                        pass
                route = rec.get("route") if isinstance(rec.get("route"), dict) else {}
                served = route.get("served")
                if not served:
                    attempts = route.get("attempts") or []
                    for attempt in reversed(attempts):
                        if isinstance(attempt, dict) and attempt.get("served"):
                            served = attempt["served"]
                            break
                model = str(rec.get("model") or "")
                if not model or not served:
                    continue
                bucket = pairs.setdefault(model, {})
                bucket[str(served)] = bucket.get(str(served), 0) + 1
    return pairs


def _pool_price_entry(models: dict, model: str) -> dict | None:
    """pool-prices.json 的 models 以 station 前缀键存储（实测全为 `a6api/<model>`）。"""
    for key in (model, f"a6api/{model}"):
        entry = models.get(key)
        if isinstance(entry, dict):
            return entry
    return None


def _stale_price_alerts(models: list[str], thresholds: dict, now_ts: int,
                        path: Path | None = None) -> list[dict]:
    """stale-price：picked 模型价格缺失，或观测时刻（observed_at/updated_at）超龄。

    文件整体缺失/不可读 → 不判（无证据面 ≠ 全模型缺价，避免新机首跑刷屏）；
    文件在而条目缺失/无 cost/超龄 → 逐模型告警，msg 带实际年龄 vs 阈值。
    """
    target = path if path is not None else POOL_PRICES_PATH
    try:
        payload = json.loads(target.read_text(encoding="utf-8"))
    except (OSError, ValueError):
        return []
    price_models = payload.get("models") if isinstance(payload, dict) else None
    if not isinstance(price_models, dict):
        return []
    max_age_h = float(thresholds.get("stale_price_max_age_h", 26))
    out: list[dict] = []
    for model in models:
        entry = _pool_price_entry(price_models, model)
        cost = entry.get("cost") if isinstance(entry, dict) else None
        if not isinstance(entry, dict) or not isinstance(cost, dict) or not cost.get("input"):
            out.append({
                "kind": "stale-price",
                "key": f"stale-price:{model}",
                "msg": f"{model} 在 pool-prices.json 中无价格条目（价格缺失 > 0h，阈值 {max_age_h:.0f}h）",
                "weight": 1.0,
            })
            continue
        stamp = entry.get("observed_at", entry.get("updated_at"))
        ts: float | None = None
        if isinstance(stamp, (int, float)) and not isinstance(stamp, bool):
            ts = float(stamp)
        elif isinstance(stamp, str) and stamp:
            try:
                ts = datetime.datetime.fromisoformat(
                    stamp[:-1] + "+00:00" if stamp.endswith(("Z", "z")) else stamp).timestamp()
            except ValueError:
                ts = None
        if ts is None:
            continue  # 有价格但无时刻：不编造年龄
        age_h = (now_ts - ts) / 3600.0
        if age_h > max_age_h:
            out.append({
                "kind": "stale-price",
                "key": f"stale-price:{model}",
                "msg": (f"{model} 池价过期：观测年龄 {age_h:.1f}h > {max_age_h:.0f}h"
                        f"（observed_at={int(ts)}，now={now_ts}）"),
                "weight": float(age_h),
            })
    return out


def _guard_alerts(failure_rows: list[dict], market_by_model: dict[str, list[dict]],
                  first_seen: dict[str, int] | None = None) -> list[dict]:
    """402 价格保护签名告警（kind=guard，key=guard:model；plan-only，不自动 unpin）。

    仅对 content 严格匹配 PRICE_GUARD_SIGNATURES 的 type5 行告警；签名不匹配只计数不告警。
    比价三要素从 market_rows 取（当期市场价 / 池最低 / 24h 中位）。
    价格持续 ≥PRICE_GUARD_STABLE_HOURS 未回落才建议 unpin+re-pin（调价瞬态期立即 re-pin
    会追高——2026-11-13 调价为 2h 瞬态）；否则建议先 dry-run 观察。

    first_seen：模型 → 该签名首次被观察到的时间（in/out，就地补新）。模型级取数只覆盖
    分析窗（默认 60min），若只按窗内最早行算时长，「持续 ≥24h」这一支永远够不到 →
    必须跨轮记忆（state 里的 guard_first_seen 由 main 传入/落盘）。
    """
    seen: dict[str, int] = {} if first_seen is None else first_seen
    alerts: list[dict] = []
    by_model: dict[str, list[dict]] = {}
    for fr in failure_rows:
        content = str(fr.get("content") or "")
        if not any(sig in content for sig in PRICE_GUARD_SIGNATURES):
            continue
        by_model.setdefault(str(fr.get("model") or ""), []).append(fr)
    for model, rows in sorted(by_model.items()):
        market_rows = market_by_model.get(model) or []
        prices = [int(r.get("input_price_micros") or 0) for r in market_rows if r.get("input_price_micros")]
        cur = prices[0] if prices else 0
        pool_min = min(prices) if prices else 0
        pool_med = sorted(prices)[len(prices) // 2] if prices else 0
        earliest = min(int(fr.get("at") or 0) for fr in rows)
        if earliest:
            # 跨轮首见优先（更早者胜）：窗口行只覆盖分析窗，持久化值才是「价格持续多久」的真值。
            remembered = int(seen.get(model) or 0)
            if remembered and remembered < earliest:
                earliest = remembered
            seen[model] = earliest
        age_h = (datetime.datetime.now().astimezone().timestamp() - earliest) / 3600
        if age_h >= PRICE_GUARD_STABLE_HOURS:
            action = f"价格已持续 ≥{PRICE_GUARD_STABLE_HOURS}h 未回落，建议 unpin+re-pin：python3 scripts/a6api_route_pin.py plan --models {model}"
        else:
            action = f"价格疑似瞬态（签名首现 {age_h:.1f}h 前），建议先 dry-run 观察：python3 scripts/a6api_route_pin.py plan --models {model}"
        alerts.append({
            "kind": "guard",
            "key": f"guard:{model}",
            "msg": (
                f"{model} 触发 402 价格保护签名（{len(rows)} 行，首现 "
                f"{datetime.datetime.fromtimestamp(earliest).astimezone().strftime('%m-%d %H:%M')}）；"
                f"市场价 ${cur / 1e6:.4f}/1M / 池最低 ${pool_min / 1e6:.4f}/1M / 24h 中位 ${pool_med / 1e6:.4f}/1M。"
                f"【plan-only 不自动 unpin】{action}"
            ),
            "weight": float(len(rows)),
        })
    return alerts


def alert_keys(alerts: list[dict]) -> list[str]:
    return sorted({str(a.get("key") or f"{a['kind']}:{a['msg']}") for a in alerts})


def keys_to_notify(
    keys: list[str],
    seen: dict[str, str],
    now: datetime.datetime,
    cooldown_s: float = P1_RENOTIFY_S,
    p0_keys: set[str] | None = None,
    p0_cooldown_s: float = P0_RENOTIFY_S,
) -> list[str]:
    """按 key 冷却去抖：新 key 一律通知；冷却期内静默，超期（问题仍在）重发。
    P0（资金即时风险）走更短的重发钟 p0_cooldown_s（升级时钟，初值需重放校准）；
    P1 一周重发一次（`P1_RENOTIFY_S`=7d）：同模型同结构性问题不逐日重发。seen 值兼容旧 str 形态与新 {ts, attempts} 形态。
    key 消失又重现（窗口翻动）不重置冷却。"""
    due: list[str] = []
    p0 = p0_keys or set()
    for key in sorted(set(keys)):
        entry = seen.get(key)
        ts = entry.get("ts") if isinstance(entry, dict) else entry
        cooldown = p0_cooldown_s if key in p0 else cooldown_s
        if not ts:
            due.append(key)
            continue
        try:
            iso_ts = ts[:-1] + "+00:00" if isinstance(ts, str) and ts.endswith(("Z", "z")) else ts
            last = datetime.datetime.fromisoformat(iso_ts)
        except (TypeError, ValueError):
            due.append(key)
            continue
        if (now - last).total_seconds() >= cooldown:
            due.append(key)
    return due


def load_state(path: Path) -> dict:
    try:
        data = json.loads(path.read_text(encoding="utf-8"))
        return data if isinstance(data, dict) else {}
    except (OSError, json.JSONDecodeError):
        return {}


def save_state(path: Path, data: dict) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(json.dumps(data, ensure_ascii=False), encoding="utf-8")


def persist_balance_snapshot(balance_usd: float | None, *,
                             station: str = "a6api",
                             now: datetime.datetime | None = None) -> Path | None:
    """把本轮 live 余额并入 guard 的 `balance_snapshot.json`（除人工导入外的唯一自动写者）。

    候选目录的余额门按 2h TTL 判鲜，而 `balance_snapshot` 原本只有用户显式导入——
    spend-watch 每 15min 已在拉 live 余额，落盘后余额证据才跟得上 TTL（否则站级
    余额永远 stale，候选路由永远 observable_only）。逐站合并：只替换本站条目，
    其它站（人工导入）原样保留；坏档当作空档重建（未知≠0，绝不当成余额为零）。
    原子写（tmp + rename，0600），值绝不进日志。
    """
    if balance_usd is None:
        return None
    from .. import billing_events as be  # 延迟导入：与账本目录解析同源

    target = be.state_dir() / "balance_snapshot.json"
    doc: dict = {}
    try:
        if target.exists():
            loaded = json.loads(target.read_text(encoding="utf-8"))
            if isinstance(loaded, dict) and isinstance(loaded.get("stations"), dict):
                doc = loaded
    except (OSError, json.JSONDecodeError):
        doc = {}
    stations = doc.get("stations") if isinstance(doc.get("stations"), dict) else {}
    at = now or datetime.datetime.now(datetime.timezone.utc)
    # 形状必须同时满足两族读者：guard 的 fresh_balance（imported_at + balance_usd）与
    # provider_status 的档校验（source 非空 ∧ rows 必须是数组）。rows=[] 表示「本写者
    # 不落站方面值行」——绝不是「余额为零」的意思，余额看 balance_usd。
    stations[station] = {"imported_at": at.isoformat(timespec="seconds"),
                         "balance_usd": float(balance_usd), "source": "spend_watch",
                         "rows": []}
    doc["schema_version"] = doc.get("schema_version") or 2
    doc["stations"] = stations
    target.parent.mkdir(parents=True, exist_ok=True)
    tmp = target.with_name(target.name + ".tmp")
    tmp.write_text(json.dumps(doc, ensure_ascii=False), encoding="utf-8")
    os.chmod(tmp, 0o600)
    tmp.replace(target)
    return target


def persist_charge_snapshot(
    rows: list[dict],
    *,
    station: str = "a6api",
    now: datetime.datetime | None = None,
    max_rows: int = 500,
) -> Path | None:
    """把本轮拉到的控制台账单日志行并入 guard 的 `charge_snapshot.json`（滚动去重合并）。

    `billing-guard` 的已结算账本（`settled_rows`/`settled_coverage`/`runway_h`）与
    `route_catalog._a6api_attempt_evidence` 都消费 `charge_snapshot.json`。此前该文件仅靠人工
    运行 `a6api_status --write-snapshots` 更新，导致常态过期。spend-watch 每 15min 已经在拉
    `/api/log/self` 账单行，复用 `a6api_status._charge_row` 白名单归一后按 `(id, created_at)`
    去重并入既有行（保序截断至最新 `max_rows` 条），既不清空当天较早行、也不覆盖其它站点条目。
    原子写（tmp + rename，0600）。
    """
    from .. import billing_events as be
    from . import a6api_status as _status_mod

    target = be.state_dir() / "charge_snapshot.json"
    doc: dict = {}
    try:
        if target.exists():
            loaded = json.loads(target.read_text(encoding="utf-8"))
            if isinstance(loaded, dict) and isinstance(loaded.get("stations"), dict):
                doc = loaded
    except (OSError, json.JSONDecodeError):
        doc = {}

    stations = doc.get("stations") if isinstance(doc.get("stations"), dict) else {}
    existing_entry = stations.get(station) if isinstance(stations.get(station), dict) else {}
    existing_rows = existing_entry.get("rows") if isinstance(existing_entry.get("rows"), list) else []

    new_rows = [
        cleaned for cleaned in (
            _status_mod._charge_row(item) for item in (rows or []) if isinstance(item, dict)
        )
        if cleaned and "type" in cleaned
    ]
    if not new_rows and not existing_rows:
        return None

    merged: list[dict] = []
    seen_keys: set[tuple[object, object]] = set()
    for row in [*new_rows, *existing_rows]:
        if not isinstance(row, dict) or not row:
            continue
        rid = row.get("id")
        ts = row.get("created_at")
        if rid is not None or ts is not None:
            key = (rid, ts)
            if key in seen_keys:
                continue
            seen_keys.add(key)
        merged.append(row)

    def _row_ts(item: dict) -> float:
        val = item.get("created_at")
        if isinstance(val, (int, float)) and not isinstance(val, bool):
            return float(val)
        return 0.0

    merged.sort(key=_row_ts, reverse=True)
    if max_rows > 0:
        merged = merged[:max_rows]

    at = now or datetime.datetime.now(datetime.timezone.utc)
    stations[station] = {
        "imported_at": at.isoformat(timespec="seconds"),
        "source": "spend_watch",
        "balance_usd": None,
        "rows": merged,
    }
    doc["schema_version"] = doc.get("schema_version") or 2
    doc["stations"] = stations
    target.parent.mkdir(parents=True, exist_ok=True)
    tmp = target.with_name(target.name + ".tmp")
    tmp.write_text(json.dumps(doc, ensure_ascii=False), encoding="utf-8")
    os.chmod(tmp, 0o600)
    tmp.replace(target)
    return target


def _notify_safe(text: str) -> str:
    """AppleScript 字面量安全转义：双引号改单引号、反斜杠删除。

    osascript -e 的参数是整条脚本源码（不是 argv 传值面），含 " 或 \\ 会直接
    断句/提前终止 display 语句；与其做容易漏的双反斜杠回填，不如破坏性替换成
    AppleScript 字面量里天然安全的字符（' 与空），消息可读性优先于逐字符保真。
    """
    return str(text).replace("\\", "").replace('"', "'")


def notify(alerts: list[dict]) -> bool:
    """告警投递（macOS 桌面 + Telegram）。任一通道送达即返回 True。

    sent 记账后才 dedup（2026-11-14 反方 B 封口）：投递失败不得消费去重钟，
    否则一次投递失败 = 整个持续段永久静默。返回值即投递凭证。
    投递面坏不该带崩监控本身（watchdog-the-watcher：观察者必须活着）。
    """
    if env_get("MAGPIE_A6_NO_NOTIFY", "DOTAI_A6_NO_NOTIFY") == "1":
        return False
    title = "A6API 账单与用量异常告警"
    text = "; ".join(a["msg"] for a in alerts)[:200]
    tg_text = "\n".join(f"- {a['msg']}" for a in alerts)[:3500]
    url = os.environ.get("A6API_CONSOLE_URL", "https://cf.a6api.net/")
    mac_ok = False
    try:
        from .._host_bridge import notify_mac as _mac_notify
        mac_ok = bool(_mac_notify(title, text, url=url, group="a6api-spend"))
    except Exception:
        try:
            proc = subprocess.run(
                ["osascript", "-e",
                 f'display notification "{_notify_safe(text)}" with title "{_notify_safe(title)}"'],
                check=False,
                capture_output=True,
            )
            mac_ok = proc.returncode == 0
        except OSError:
            mac_ok = False
    tg_ok = False
    # Telegram 仅推送 P0 资金/监控故障告警；P1 诊断项（peak/drift/stale-price/cache/served-drift）
    # 仍完整落盘 alerts.jsonl / alerts-latest.json / 完成包，不再轰炸 Telegram。
    tg_alerts = [
        a for a in alerts
        if (
            a.get("kind") in ALERTS_P0_KINDS
            or a.get("kind") == "monitor_error"
            or a.get("severity") == "P0"
            or "kind" not in a
        )
    ]
    if tg_alerts and not os.environ.get("PYTEST_CURRENT_TEST"):
        tg_p0_text = "\n".join(f"- {a['msg']}" for a in tg_alerts)[:3500]
        try:
            from .._host_bridge import notify_telegram as _tg_notify
            tg_ok = bool(_tg_notify(f"[{_HOST.split('.')[0]}] {title}", tg_p0_text, url=url))
        except Exception:
            tg_ok = False
    if not tg_alerts:
        return True
    return mac_ok or tg_ok


_HOST = socket.gethostname()


def _policy_revision(thresholds: dict | None) -> str:
    """策略指纹：有效阈值集的 sha8（配置版本引用；无策略=unknown，不编造）。"""
    if not thresholds:
        return "unknown"
    blob = json.dumps(thresholds, sort_keys=True, ensure_ascii=False)
    return hashlib.sha256(blob.encode("utf-8")).hexdigest()[:8]


def _completion_packet(
    *, run_id: str, started_at: str, status: str, alerts: list[dict],
    completeness: str, error: str | None = None, policy_revision: str = "unknown",
    job: str = JOB_NAME,
) -> dict:
    """完成包（schema v1）：宿主按 job 校验 schema_version/job/status/exit 一致。"""
    packet = {
        "schema_version": SCHEMA_VERSION,
        "job": job,
        "run_id": run_id,
        "owner_host": _HOST,
        "policy_revision": policy_revision,
        "started_at": started_at,
        "finished_at": datetime.datetime.now().astimezone().isoformat(timespec="seconds"),
        "status": status,
        "alerts": alerts,
        "completeness": completeness,
    }
    if error is not None:
        packet["error"] = error
    return packet


# 静默故障类：连接错误（SSL EOF/连接重置/5xx/超时）只记账不弹窗。
# 2026-11-19 用户裁定：偶发网络错误不值得打扰——取数层已自动重试（a6api_scope
# RETRY_ATTEMPTS），仍失败就等下一轮调度复测；真故障（凭据失效 auth_required）
# 依然每轮弹窗，因为不修就永远不会自己好。
SILENT_FAULT_KINDS = ("fetch_error",)

def _emit_fault(args, state_path: Path, run_id: str, started_at: str, kind: str, detail: str,
                policy_revision: str = "unknown", job: str = JOB_NAME) -> int:
    """监控故障专属出口（2026-11-14 反方 B：凭据过期曾静默吞掉、不写 state、无通知）。

    exit 2=监控故障≠检出；last_error 落盘 + journal 恒记录。
    投递策略按故障类分档：
      · `auth_required`（凭据失效）——每轮弹窗，不做去抖（不修永远不会自己好）；
      · `fetch_error`（连接错误）——静默（`delivery=silent`），靠取数层重试 + 下一轮
        调度复测，绝不把一次抖动变成用户可见告警（2026-11-19 用户裁定）。
    """
    at = datetime.datetime.now().astimezone().isoformat(timespec="seconds")
    state = load_state(state_path)
    attempts = dict(state.get("attempts") or {})
    key = f"monitor:{kind}"
    n = int(attempts.get(key) or 0) + 1
    attempts[key] = n
    state.update({
        "last_error": detail[:200],
        "last_error_at": at,
        "last_error_kind": kind,
        "attempts": attempts,
    })
    save_state(state_path, state)
    if kind in SILENT_FAULT_KINDS:
        delivery = "silent"
    else:
        delivery = "suppressed" if args.quiet else ("sent" if notify([{"msg": detail[:200]}]) else "failed")
    journal = state_path.parent / "alerts.jsonl"
    state_path.parent.mkdir(parents=True, exist_ok=True)  # 首跑/清缓存后目录可能不存在（state 是 save_state 建的，journal 直接 open 会 FileNotFoundError）
    with open(journal, "a", encoding="utf-8") as fh:
        fh.write(json.dumps({
            "at": at, "key": key, "kind": "monitor_error", "msg": detail[:200],
            "severity": "P0", "delivery": delivery, "attempt": n,
            "job": job,  # journal 双档共享，按 job 分账（小时档看门狗不得被 tail 档回执误伤）
        }, ensure_ascii=False) + "\n")
    packet = _completion_packet(
        run_id=run_id, started_at=started_at, status="error",
        alerts=[], completeness="none", error=detail[:200],
        policy_revision=policy_revision, job=job,
    )
    if args.json:
        print(json.dumps(packet, ensure_ascii=False, indent=1))
    else:
        print(f"巡检故障（{kind}）：{detail}", file=sys.stderr)
    return 2


def drift_floor(healthy: list[tuple[int, int]]) -> tuple[int, int]:
    """drift 分母：剔除价格量级离群的健康渠道后的最低 (挂牌价µ, 渠道号)。

    为什么不能直接取 min：市场里存在新上架/试用渠道的超低价（2026-11-19 实测 deepseek
    #7176 挂 150µ = $0.00015/1M、成功率 91%、样本 100、只承载 1.4% 流量），把它当分母
    会把「实际计费 $0.0085 vs 健康渠道 $0.0041」的 2× 漂移放大成 56× 假告警。

    判据：健康集合 ≥3 条时按中位价剔除低于 `DRIFT_FLOOR_OUTLIER_RATIO` 倍的渠道；
    不足 3 条时样本不足以判离群，原样取最低（宁缺勿滥，不臆造统计量）。
    入参为空由调用方保证（调用点先判 `if billed and healthy`）。
    """
    if not healthy:
        raise ValueError("drift_floor 需要非空健康渠道集")
    prices = sorted(price for price, _ in healthy)
    if len(prices) >= 3:
        median = prices[len(prices) // 2]
        cutoff = median * DRIFT_FLOOR_OUTLIER_RATIO
        kept = [(price, ch) for price, ch in healthy if price >= cutoff]
        if kept:
            return min(kept)
    return min(healthy)


def render_table(result: dict) -> str:
    summary = result["summary"]
    scope = result.get("scope") or {}
    basis = "账户全量" if summary.get("charge_basis") == "account_stat" else "行集"
    window = scope.get("window_min")
    window_s = f"{window}min" if window else "全天"
    lines = [
        f"余额: ${result['balance_usd']:.4f}   当日扣费: ${summary['day_charge']:.4f}（{basis}）"
        f"   近 60 分钟: ${summary['hour_charge']:.4f}",
        f"分析范围: {scope.get('mode', '-')} / {len(scope.get('models') or [])} 个模型 / "
        f"{scope.get('rows', 0)} 行（{window_s}，窗内 {summary['day_reqs']} 次扣费）",
    ]
    for model, entry in sorted(result["summary"]["by_model"].items(), key=lambda kv: -kv[1]["charge"]):
        hit = cache_hit_bps(entry)
        hit_s = f"{hit / 100:.1f}%" if hit is not None else "-"
        lines.append(
            f"  {model:36} {entry['reqs']:>5} 次  ${entry['charge']:>8.4f}  本机命中 {hit_s}"
        )
    for alert in result["alerts"]:
        lines.append(f"  [!] {alert['kind']}: {alert['msg']}")
    if not result["alerts"]:
        lines.append("  [ok] 无告警")
    return "\n".join(lines)


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description="A6API 账号级用量/扣费/缓存命中定期巡检")
    parser.add_argument("--json", action="store_true")
    parser.add_argument("--table", action="store_true")
    parser.add_argument("--quiet", action="store_true", help="告警时也不弹系统通知")
    parser.add_argument("--tail", action="store_true",
                        help="lazy 档：只跑统一成本守卫、只查窗口内活跃模型（预算族/烧速/余额永不 lazy，留在全量档）")
    parser.add_argument("--tail-window-min", type=int, default=15,
                        help="tail 窗口分钟数（默认 15；调度 5min 节拍留 3 倍余量）")
    parser.add_argument(
        "--state-file",
        default=None,
        help="告警去重状态（默认按档分流：全量档 state.json / --tail 档 state-tail.json，"
             "5min 节拍不得污染全量档 day_charge 口径；journal 仍共享 alerts.jsonl）",
    )
    parser.add_argument("--base", default=DEFAULT_BASE)
    parser.add_argument("--account", default=None, help="指定 A6API 账号 id（默认自动解析当前活跃账号）")
    parser.add_argument("--min-balance", type=float, default=DEFAULT_THRESHOLDS["min_balance"])
    parser.add_argument("--hourly-budget", type=float, default=DEFAULT_THRESHOLDS["hourly_budget"])
    parser.add_argument("--daily-budget", type=float, default=DEFAULT_THRESHOLDS["daily_budget"])
    parser.add_argument("--max-model-share", type=float, default=DEFAULT_THRESHOLDS["max_model_share"])
    parser.add_argument("--min-cache-bps", type=int, default=DEFAULT_THRESHOLDS["min_cache_bps"])
    parser.add_argument("--price-drift-ratio", type=float, default=DEFAULT_THRESHOLDS["price_drift_ratio"])
    parser.add_argument("--peak-ratio", type=float, default=DEFAULT_THRESHOLDS["peak_ratio"])
    parser.add_argument("--peak-min-reqs", type=int, default=DEFAULT_THRESHOLDS["peak_min_reqs"])
    parser.add_argument("--mix-min-charge", type=float, default=DEFAULT_THRESHOLDS["mix_min_charge"])
    parser.add_argument("--collapse-min-reqs", type=int, default=DEFAULT_THRESHOLDS["collapse_min_reqs"])
    parser.add_argument("--collapse-hit-bps", type=int, default=DEFAULT_THRESHOLDS["collapse_hit_bps"])
    parser.add_argument("--collapse-cost-ratio", type=float, default=DEFAULT_THRESHOLDS["collapse_cost_ratio"])
    parser.add_argument("--collapse-write-ratio", type=float, default=DEFAULT_THRESHOLDS["collapse_write_ratio"])
    parser.add_argument("--collapse-market-hit-bps", type=float, default=DEFAULT_THRESHOLDS["collapse_market_hit_bps"],
                        help="collapse 分支③ 平台 24h 命中门槛（默认按模型取 route_pin 派生值）；"
                             "仍受 --collapse-min-reqs 请求数门约束")
    parser.add_argument("--served-drift-share", type=float, default=DEFAULT_THRESHOLDS["served_drift_share"],
                        help="served-drift：不一致份额阈值（默认 0.5，分母=served 已知条数）")
    parser.add_argument("--served-drift-min-mismatch", type=int, default=DEFAULT_THRESHOLDS["served_drift_min_mismatch"],
                        help="served-drift：不一致条数下限（默认 20）")
    parser.add_argument("--stale-price-max-age-h", type=float, default=DEFAULT_THRESHOLDS["stale_price_max_age_h"],
                        help="stale-price：pool-prices.json 观测超龄阈值小时（默认 26h）")
    parser.add_argument("--max-p1-alerts", type=int, default=DEFAULT_THRESHOLDS["max_p1_alerts"],
                        help="单轮 P1 告警上限（默认 5；超出的折叠为一条 suppressed 汇总，"
                             "P0 与 scan 完整性信号不受限）")
    parser.add_argument("--models", type=_models_arg, default=None,
                        help="显式指定分析模型集（逗号分隔），优先于 models.yml 的 A6API 注册表")
    parser.add_argument("--analysis-window-min", type=int, default=ANALYSIS_WINDOW_MIN,
                        help="模型级分析窗分钟数（默认 60）；预算族另有账户级全量口径，不受此窗影响")
    parser.add_argument("--model-max-pages", type=int, default=MODEL_MAX_PAGES,
                        help="每模型翻页上限（默认 10）；撞顶 → scan:truncated 外显，禁静默少算")
    parser.add_argument("--fetch-workers", type=int, default=DEFAULT_FETCH_WORKERS,
                        help="模型级取数并发度（默认 4）；1=串行，结果与并发逐行一致")
    parser.add_argument("--all-models", action="store_true",
                        help="逃生阀：改回旧的当日全量 fetch_rows 路径（全站审计；全天最多 101 页，慢）")
    args = parser.parse_args(argv)
    if args.analysis_window_min <= 0 or args.model_max_pages <= 0 or args.fetch_workers <= 0:
        parser.error("--analysis-window-min、--model-max-pages 与 --fetch-workers 必须为正整数")
    if args.tail and args.all_models:
        parser.error("--tail 与 --all-models 互斥（tail=15min 快捷档，all-models=当日全量审计）")
    job_name = "spend-watch-tail" if args.tail else JOB_NAME
    state_file = Path(args.state_file) if args.state_file else (
        resolve_cache_path("a6api-spend-watch")
        / ("state-tail.json" if args.tail else "state.json")
    )

    # kill switch：disabled 必须带 reason 显式上岸（完成协议），不能静默当健康
    if KILL_SWITCH_PATH != _DEFAULT_KILL_SWITCH_PATH:
        _ks_candidates = (KILL_SWITCH_PATH,)
    else:
        _ks_candidates = kill_switch_candidates("a6api-spend-watch.disabled")
    _ks_hit = next((p for p in _ks_candidates if p.exists()), None)
    if _ks_hit is not None:
        packet = _completion_packet(
            run_id=uuid.uuid4().hex[:12],
            started_at=datetime.datetime.now().astimezone().isoformat(timespec="seconds"),
            status="disabled", alerts=[], completeness="none", job=job_name,
        )
        packet["reason"] = f"kill switch: {_ks_hit}"
        if args.json:
            print(json.dumps(packet, ensure_ascii=False, indent=1))
        else:
            print(f"{job_name} 已停用（kill switch）：{_ks_hit}")
        return 0

    started_at = datetime.datetime.now().astimezone().isoformat(timespec="seconds")
    run_id = uuid.uuid4().hex[:12]
    # state 提前读：guard 首见要跨轮（见 _guard_alerts），完成包/去重钟后面还要用同一份。
    state = load_state(state_file)
    raw_first_seen = state.get("guard_first_seen")
    guard_first_seen: dict[str, int] = (
        {str(m): int(ts) for m, ts in raw_first_seen.items() if isinstance(ts, (int, float))}
        if isinstance(raw_first_seen, dict) else {}
    )
    thresholds = {
        "min_balance": args.min_balance,
        "hourly_budget": args.hourly_budget,
        "daily_budget": args.daily_budget,
        "max_model_share": args.max_model_share,
        "min_cache_bps": args.min_cache_bps,
        "price_drift_ratio": args.price_drift_ratio,
        "peak_ratio": args.peak_ratio,
        "peak_min_reqs": args.peak_min_reqs,
        "mix_min_charge": args.mix_min_charge,
        "collapse_min_reqs": args.collapse_min_reqs,
        "collapse_hit_bps": args.collapse_hit_bps,
        "collapse_cost_ratio": args.collapse_cost_ratio,
        "collapse_write_ratio": args.collapse_write_ratio,
        "collapse_market_hit_bps": args.collapse_market_hit_bps,
        "max_p1_alerts": args.max_p1_alerts,
        "served_drift_share": args.served_drift_share,
        "served_drift_min_mismatch": args.served_drift_min_mismatch,
        "stale_price_max_age_h": args.stale_price_max_age_h,
    }

    now = datetime.datetime.now().astimezone()
    now_ts = int(now.timestamp())
    day_start_ts = int(now.replace(hour=0, minute=0, second=0, microsecond=0).timestamp())
    # 三个分支都会赋值；先初始化，避免异常路径上的未绑定名（pyright 也能收敛）。
    scope_models: list[str] = []
    truncated_models: list[str] = []
    window_start = day_start_ts
    resolved_account_id: str | None = None
    try:
        auth = _resolve_auth(args.account)  # 缺凭据=监控故障，须走 _emit_fault（勿挪出 try）
        resolved_account_id = auth.account_id
        sess, uid = auth.token, auth.uid
        with _auth_context(auth):
            # 分析范围：--models 显式覆盖优先，否则 models.yml 的 A6API 注册表（空集/损坏 fail-loud）
            scope_models = resolve_scope_models(args.models)
            if args.tail:
                # lazy 档（§3.5 双档）：只跑统一成本守卫、只查窗口内活跃模型（用户裁定
                # 「只检测最近几分钟在用的模型」）；预算族/烧速/余额告警永不 lazy，留全量档。
                # 2026-11-18：窗口行同样只拉我们的模型（每模型 model_name 过滤，不再全站逐页）。
                from .. import billing_adapter as ba  # 延迟导入破环（ba 顶层 import 本模块）

                since_ts = now_ts - args.tail_window_min * 60
                window_start = since_ts
                rows, truncated_models = fetch_scope_rows(
                    scope_models, args.base, sess, uid, since_ts, max_pages=args.model_max_pages,
                    workers=args.fetch_workers)
                scan_truncated = bool(truncated_models)
                balance_usd = fetch_balance(args.base, sess, uid)
                summary = summarize(rows, now_ts, since_ts)
                summary["charge_basis"] = "rows_window"  # tail 不判预算族，无需求账户级全量
                summary["day_start_ts"] = since_ts
                norm_rows = [ba.norm_row(r) for r in rows]
                market_by_model = {
                    model: [ba.channel_view(x) for x in fetch_model_market(args.base, sess, uid, model)
                            if isinstance(x, dict)]
                    for model in summary["by_model"]
                }
                alerts = ba.unified_cost_alerts(
                    norm_rows, market_by_model,
                    ba.load_contract_anchor(str(REPO_ROOT / "profiles" / "omp" / "models.yml")),
                    active_since_ts=since_ts,
                )
            elif args.all_models:
                # 逃生阀：旧的当日全量行集。行集本身就是完整账本 → 预算族直接由行集算出
                # （仍不采样）；只是慢（全天最多 101 页），留给人工全站审计。
                rows, scan_truncated = fetch_rows(args.base, sess, uid, day_start_ts)
                window_start = day_start_ts
                balance_usd = fetch_balance(args.base, sess, uid)
                summary = summarize(rows, now_ts, day_start_ts)
                summary["charge_basis"] = "rows"
                summary["day_start_ts"] = day_start_ts
                market_by_model = {
                    model: fetch_model_market(args.base, sess, uid, model)
                    for model in summary["by_model"]
                }
                alerts = evaluate(summary, balance_usd, market_by_model, thresholds, rows=rows,
                                  scope_models=scope_models, guard_first_seen=guard_first_seen)
            else:
                # 两级取数（默认档）：
                # ① 账户级预算：/api/log/self/stat 的当日与近 1h 扣费（全量账面，≈1.7s/次）；
                # ② 模型级分析：只拉我们的模型、只拉分析窗（每模型页数有上限）。
                day_totals, hour_totals, account_detail = collect_account_totals(
                    args.base, day_start_ts=day_start_ts, now_ts=now_ts,
                    active_auth=auth,
                    only_account=(args.account or None),
                )
                window_start = now_ts - args.analysis_window_min * 60
                rows, truncated_models = fetch_scope_rows(
                    scope_models, args.base, sess, uid, window_start, max_pages=args.model_max_pages,
                    workers=args.fetch_workers)
                scan_truncated = bool(truncated_models)
                balance_usd = fetch_balance(args.base, sess, uid)
                summary = summarize(rows, now_ts, window_start)
                # 日/小时预算 = 多账号全量之和（覆盖行集采样值），见 collect_account_totals。
                apply_account_totals(summary, day_totals, hour_totals)
                summary["account_stat"]["accounts"] = account_detail
                account_errors = [d for d in account_detail if d.get("error")]
                summary["day_start_ts"] = window_start
                market_by_model = {
                    model: fetch_model_market(args.base, sess, uid, model)
                    for model in summary["by_model"]
                }
                alerts = evaluate(summary, balance_usd, market_by_model, thresholds, rows=rows,
                                  scope_models=scope_models, guard_first_seen=guard_first_seen)
                for d in account_errors:
                    alerts.append({
                        "kind": "account_stat",
                        "key": f"account:stat:{d.get('account')}",
                        "severity": "P1", "account": d.get("account"),
                        "msg": (f"[{d.get('account')}] 账号 stat 读取失败"
                                f"（预算合计少算）：{d.get('error')}"),
                    })
                for d in account_detail:
                    if d.get("balance_error"):
                        alerts.append({
                            "kind": "account_stat",
                            "key": f"account:balance:{d.get('account')}",
                            "severity": "P1", "account": d.get("account"),
                            "msg": (f"[{d.get('account')}] 余额读取失败（低余额判定不可评估）："
                                    f"{d['balance_error']}"),
                        })
                for d in account_detail:
                    aid = d.get("account")
                    bal = d.get("balance_usd")
                    if not aid or aid == resolved_account_id:
                        continue
                    # 已耗尽（≤$0.01）的非主用备用账号不再按 P0 反复推送告警
                    if (isinstance(bal, (int, float)) and not isinstance(bal, bool)
                            and 0.01 < bal < args.min_balance):
                        alerts.append({
                            "kind": "balance", "key": f"balance:{aid}",
                            "severity": "P0", "account": aid,
                            "msg": (f"[{aid}] 余额 ${bal:.4f} 低于阈值 "
                                    f"${args.min_balance:.4f}"),
                        })
        # live 余额与账单行落盘：候选目录余额门（2h TTL）、billing-guard 结算账本与
        # 账号池状态 `last_balance_usd` 均由此自动续鲜。值绝不进日志/完成包以外的面。
        snapshot_now = datetime.datetime.fromtimestamp(now_ts, datetime.timezone.utc)
        persist_balance_snapshot(balance_usd, now=snapshot_now)
        persist_charge_snapshot(rows, now=snapshot_now)
        if resolved_account_id and balance_usd is not None:
            try:
                _accounts_mod.update_account_balance(
                    resolved_account_id, balance_usd, now=float(now_ts)
                )
            except OSError as exc:
                print(
                    f"  ⚠ 账号余额状态写回失败（{resolved_account_id}: {exc}）",
                    file=sys.stderr,
                )
        if scan_truncated:
            alerts = alerts + [_truncated_alert(
                all_models=args.all_models, models=scope_models,
                truncated_models=truncated_models, max_pages=args.model_max_pages)]
        # served-drift（billing 事件面）+ stale-price（池价面）：复用同一 alerts 通道，
        # 在 P1 上限收口前并入；与 evaluate 行级面同 key 时不重复（行级面已覆盖则留行级文案）。
        _existing_keys = {str(a.get("key") or "") for a in alerts if isinstance(a, dict)}
        _event_dates = {now.date(), now.date() - datetime.timedelta(days=1)}
        _event_paths = [BILLING_GUARD_DIR / f"events-{d.isoformat()}.jsonl" for d in sorted(_event_dates)]
        _billing_pairs = _served_pairs_from_billing_events(_event_paths, window_start)
        _allowed_models = set(scope_models) | set(summary.get("by_model") or {})
        _billing_pairs = {m: _billing_pairs[m] for m in _allowed_models if m in _billing_pairs}
        for _a in _served_drift_alerts_from_pairs(_billing_pairs, thresholds):
            if _a["key"] not in _existing_keys:
                alerts.append(_a)
                _existing_keys.add(_a["key"])
        _picked_models = list(summary.get("by_model") or {}) or scope_models
        for _a in _stale_price_alerts(_picked_models, thresholds, now_ts):
            if _a["key"] not in _existing_keys:
                alerts.append(_a)
                _existing_keys.add(_a["key"])
        # 单轮 P1 上限统一在此收口（evaluate 内已跑过一次，此调用幂等）：tail 档的
        # 统一成本守卫同样受闸，scan 完整性信号与 P0 无论如何都不折叠。
        alerts = _apply_p1_cap(alerts, thresholds.get("max_p1_alerts"))
        # 告警账号归因（2026-11-29）：余额/流量/峰值告警都要指明是哪个账号，
        # 多账号场景下用户才能定位「哪个账号没钱/烧得快」。全部 alerts 统一带前缀。
        if resolved_account_id:
            for a in alerts:
                if isinstance(a, dict) and a.get("msg") and "account" not in a:
                    a["msg"] = f"[{resolved_account_id}] {a['msg']}"
                    a.setdefault("account", resolved_account_id)
    except AuthRequired as exc:
        # 凭据缺失/失效=监控故障（exit 2 专属出口；2026-11-14 反方 B 封「静默失败」）
        return _emit_fault(args, state_file, run_id, started_at, "auth_required", str(exc),
                           policy_revision=_policy_revision(thresholds), job=job_name)
    except RuntimeError as exc:
        return _emit_fault(args, state_file, run_id, started_at, "fetch_error", str(exc),
                           policy_revision=_policy_revision(thresholds), job=job_name)

    result = {
        "schema_version": SCHEMA_VERSION,
        "job": job_name,
        "run_id": run_id,
        "owner_host": _HOST,
        "policy_revision": _policy_revision(thresholds),
        "started_at": started_at,
        "finished_at": now.isoformat(timespec="seconds"),
        "status": "findings" if alerts else "healthy",
        "completeness": "partial" if scan_truncated else "full",
        "at": now.isoformat(timespec="seconds"),
        "account_id": resolved_account_id,
        "balance_usd": balance_usd,
        "scan_truncated": scan_truncated,
        "scope": {
            "mode": "tail" if args.tail else ("all-models" if args.all_models else "models"),
            "models": scope_models,
            "window_min": (args.tail_window_min if args.tail
                           else (None if args.all_models else args.analysis_window_min)),
            "window_start": window_start,
            "rows": len(rows),
            "truncated_models": truncated_models,
            "charge_basis": summary.get("charge_basis"),
        },
        "summary": summary,
        "market_models": {m: len(v) for m, v in market_by_model.items()},
        "thresholds": thresholds,
        "alerts": alerts,
    }
    if args.json:
        print(json.dumps(result, ensure_ascii=False, indent=1))
    else:
        print(render_table(result))
    state_path = state_file
    keys = alert_keys(alerts)
    at_raw = str(result["at"])
    now_dt = datetime.datetime.fromisoformat(
        at_raw[:-1] + "+00:00" if at_raw.endswith(("Z", "z")) else at_raw
    )
    p0_keys = {
        str(a.get("key") or f"{a['kind']}:{a['msg']}")
        for a in alerts
        if a["kind"] in ALERTS_P0_KINDS or str(a.get("key") or "").startswith("cost:block:")
    }
    seen_raw: dict = state.get("seen") or {}
    attempts: dict[str, int] = dict(state.get("attempts") or {})
    due = set(keys_to_notify(keys, seen_raw, now_dt, p0_keys=p0_keys))
    now_epoch = now_dt.timestamp()
    def _spend_sync_key(k: str) -> str:
        # 剥离 balance:<account_name> 中的明文账号名，改用非明文 account_scope 防止账号标识进入 Dropbox
        if k.startswith("balance:"):
            rest = k[len("balance:"):]
            try:
                from .. import peer_sync as _ps
                return f"spend:balance:{_ps.account_scope(rest)}"
            except Exception:  # noqa: BLE001
                return "spend:balance:default"
        return f"spend:{k}"

    if due and not args.quiet:
        try:
            from .. import peer_sync as _peer_sync
            if _peer_sync.peer_sync_dir() is not None:
                peer_frame = _peer_sync.load_peer_frame(now=now_epoch)
                filtered_due: set[str] = set()
                for key in due:
                    cd = P0_RENOTIFY_S if key in p0_keys else P1_RENOTIFY_S
                    peer_last = _peer_sync.peer_notify_stamp(
                        _spend_sync_key(key), now=now_epoch, max_age_s=cd, frame=peer_frame,
                    )
                    if key == "balance" or key.startswith("balance:"):
                        # 与 billing-guard 低余额 runway P0 共享 12h 去重（含多账号 scope），避免两套监控重叠推余额告警
                        acct_scope = "default"
                        if key.startswith("balance:"):
                            acct_scope = _peer_sync.account_scope(key[len("balance:"):])
                        bg_last = _peer_sync.peer_notify_stamp(
                            f"billing_p0:{acct_scope}:runway",
                            now=now_epoch,
                            max_age_s=P0_RENOTIFY_S,
                            include_self=True,
                            frame=peer_frame,
                        )
                        if bg_last > 0 and 0 <= now_epoch - bg_last < P0_RENOTIFY_S:
                            continue
                    if peer_last > 0 and 0 <= now_epoch - peer_last < cd:
                        continue
                    filtered_due.add(key)
                due = filtered_due
        except Exception:  # noqa: BLE001
            pass
    seen: dict[str, dict] = {}
    for k, v in seen_raw.items():
        ts = v.get("ts") if isinstance(v, dict) else v  # 兼容旧 str 形态
        try:
            iso_ts = ts[:-1] + "+00:00" if isinstance(ts, str) and ts.endswith(("Z", "z")) else ts
            age = (now_dt - datetime.datetime.fromisoformat(iso_ts)).total_seconds()
        except (TypeError, ValueError):
            continue
        if age < 2 * 86400:
            seen[k] = {"ts": ts, "attempts": (v.get("attempts") if isinstance(v, dict) else 1) or 1}
    to_send = [
        a for a in alerts
        if str(a.get("key") or f"{a['kind']}:{a['msg']}") in due
    ]
    # sent 记账后才 dedup（2026-11-14 反方 B）：弹窗失败不消费去重钟、下轮必重试，
    # 一次 osascript 失败不再等于持续段永久静默。journal=投递回执台账（append-only）。
    delivery = "none"
    if to_send:
        delivery = "suppressed" if args.quiet else ("sent" if notify(to_send) else "failed")
        journal = state_path.parent / "alerts.jsonl"
        state_path.parent.mkdir(parents=True, exist_ok=True)  # 首跑：state 由 save_state 建目录，journal 直接 open 需先确保目录在
        with open(journal, "a", encoding="utf-8") as fh:
            for a in to_send:
                key = str(a.get("key") or f"{a['kind']}:{a['msg']}")
                n = int(attempts.get(key) or 0) + 1
                attempts[key] = n
                fh.write(json.dumps({
                    "at": result["at"],
                    "key": key,
                    "kind": a["kind"],
                    "msg": a["msg"],
                    "balance_usd": balance_usd,
                    "severity": "P0" if key in p0_keys else "P1",
                    "delivery": delivery,
                    "attempt": n,
                    "job": job_name,  # journal 双档共享，按 job 分账（跨档 failed 回执不得互相污染判定）
                }, ensure_ascii=False) + "\n")
    if to_send and delivery != "failed":
        # 只有投递成功（或 --quiet 显式抑制）才消费去重钟；失败保留旧钟等待重试
        for key in due:
            prev = seen.get(key)
            seen[key] = {"ts": result["at"], "attempts": (prev.get("attempts", 0) if prev else 0) + 1}
        if delivery == "sent":
            try:
                from .. import peer_sync as _peer_sync
                _peer_sync.publish_notify_stamps(
                    {_spend_sync_key(k): now_epoch for k in due}, now=now_epoch,
                )
            except Exception:  # noqa: BLE001
                pass
    save_state(state_path, {
        "alert_keys": keys, "seen": seen, "at": result["at"],
        "attempts": {k: v for k, v in attempts.items() if k in set(keys) or k.startswith("monitor:")},
        "balance_usd": balance_usd,
        "day_charge": summary["day_charge"], "day_reqs": summary["day_reqs"],
        # 口径随账落盘：day_charge 是账户级全量（account_stat）还是行集（rows / rows_window），
        # 下游（runbook/人工复盘）必须能分辨，不许把采样值当全账。
        "charge_basis": summary.get("charge_basis"),
        # guard 首见跨轮（模型级只取分析窗，见 _guard_alerts）：保留 30 天，过期不清算历史。
        "guard_first_seen": {m: int(ts) for m, ts in guard_first_seen.items()
                             if int(ts) >= now_ts - 30 * 86400},
        "scan_truncated": scan_truncated, "alert_count": len(alerts),
    })
    return 1 if alerts else 0


if __name__ == "__main__":
    raise SystemExit(main())
