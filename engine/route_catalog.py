#!/usr/bin/env python3
"""route_catalog — 候选路由目录（统一账单控制 / 亲和负载均衡 · 契约一）。

职责（单一实现，绝不第二份）：

1. 把**本地**证据收敛成候选路由目录：A6API 渠道快照、换路回退表、生成路由
   （`magpie/generated/<env>/routes.json`）、`profiles/omp/models.yml` 注册价目、
   余额快照、价目观测事件、实测渠道命中、订阅声明（`profiles/magpie/subscriptions.json`
   + `plugins.json` auth 插件 + `docs/providers.md` 登记的 OpenCode Go）；
2. 按 canonical model + **兼容请求类**排序（复用 `channel_ranker` 的
   `prices`/`effective_cost`/`reliability`/`Workload`/`DEFAULT_WEIGHTS`/`short_context_excluded`
   数学，绝不重写），产出 `selectable` / `observable_only` / `unavailable` 分类与精确
   `exclusion_reasons`；
3. 原子发布 `<state-dir>/route-candidates.json`（revision 严格递增；`route_id` 重复 ⇒
   发布中止并保留上一份）；
4. 给出清单报告：每个已配置付费 provider / 订阅（含被排除者）、覆盖段（哪些客户端路由
   经共享 Magpie 网关、哪些绕开）、registry 价目 vs 本地存档证据的**漂移（只报告）**、
   A6API 三宽度（推荐 / 平台合格 / 本地可选）。

**只读、零网络、零凭据**：目的地与凭据只经既有生成路由与注册表解析；本模块不发明
endpoint、不读 API key、不写平台/控制台。

state dir 唯一真值 = 预算账本目录（`billing_events.state_dir`：显式 override >
`MAGPIE_BILLING_STATE_DIR` > `BILLING_GUARD_STATE_DIR` > `~/.local/share/dotai/billing-guard`；
`billing_budget._resolve_state_dir` 就是同一个函数对象）。读方可再用 env
`DOTAI_ROUTE_CANDIDATES_PATH` 覆盖路径。

分类语义（硬口径）：

- `unavailable`：**已证**不能派发——能力不足/协议不符、hold/quarantine/deny/circuit、
  余额 ≤ 0、relay 明确不承载。
- `observable_only`：证据不足**但未被证伪**——价目/余额/质量证据缺失或过期、配置价不是
  观测证据、relay 承载缺键、质量门不过、越出规划成本边界、订阅无逐模型授权证据、
  A6API 计费上限未证。
- `selectable`：证据齐全、过全部门，且落在该模型规划成本边界（第 5 便宜合格报价）内的
  前 ≤5 名。

**未知一律不当作合格**：没有「缺键 = 兼容」「未声明 = 免费缓存」这类放宽。契约 schema 里
不可空的能力/质量/价目字段在「无证据」时写 `0`/`False` 占位，并由同名 `exclusion_reasons`
（`capability_*_unknown` / `quality_unknown` / `tariff_missing` …）显式标注 —— 读者必须先看
分类与原因，绝不能把占位 0 读成「已声明为 0」或「免费」。同理 `freshness.*_at` 与
`tariff.observed_at` 在「没有该族证据」时写 `null`（绝不用别的族的时间冒充）。

可计费上限 = **价目上限 ∧ 可计费尝试上限**，两者缺一都不是合格条目：
`control == "endpoint"`（可控单目标）由派发实现保证「一个入站请求最多一次上游上行」，
尝试上限 = 1；`control == "opaque_pool"`（A6API 这类不透明池）的**平台内**派发/计费次数
来自平台计费日志的自报值：`<state-dir>/charge_snapshot.json` 的
`stations.a6api.rows[].other.attempt_count`（窗口 30 天、有效样本 ≥20 行才认；上限取窗口内
最大值，合理性区间 1..8）。样本不足/无快照/行全解析失败 ⇒ 未证，只能 `observable_only`
+ `exclusion_reasons=["opaque_bound_unproven"]`，报告面用 `attempt_bound_evidence`/
`bound_gap` 说明缺的是哪一条证据。绝不拿常量 1 冒充证据。
"""

from __future__ import annotations

import datetime
import json
import math
import os
import re
import sys
import tempfile
from decimal import ROUND_CEILING, Decimal
from pathlib import Path

try:
    from . import find_repo_root as _find_repo_root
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

from scripts.libs import billing_autopilot  # noqa: E402
from scripts.libs.billing_events import state_dir as ledger_state_dir  # noqa: E402
from scripts.libs.cache_hit_rate import file_lock  # noqa: E402
from scripts.libs.channel_ranker import (DEFAULT_WEIGHTS, DuplicateChannelRows, Workload,  # noqa: E402
                                         load_channel_rows, prices, rank_channels,
                                         short_context_excluded)
from scripts.libs import yaml_compat as yaml  # noqa: E402

# 快照发布、节流单调读取、新鲜度判定与清单报告已抽离至 catalog_publish.py。
from .catalog_publish import (
    BALANCE_TTL_S,
    BILLING_METERED,
    BILLING_SUBSCRIPTION,
    CLASS_OBSERVABLE,
    CLASS_SELECTABLE,
    CLASS_UNAVAILABLE,
    CLASSES,
    CONTROL_ENDPOINT,
    CONTROL_OPAQUE,
    PUBLISH_LOCK_NAME,
    QUALITY_TTL_S,
    READ_MIN_INTERVAL_S,
    ROUTE_FIELDS,
    SCHEMA_VERSION,
    SNAPSHOT_ENV,
    SNAPSHOT_NAME,
    TARIFF_TTL_S,
    _READ_STATE,
    _inventory_entry,
    _iso,
    _load_json,
    _memory_revision,
    _parse_ts,
    _previous_revision,
    _publish_locked,
    _snapshot_problem,
    _throttled_result,
    evidence_freshness,
    load_snapshot,
    publish_catalog,
    report_from_catalog,
    snapshot_path,
    usable_routes,
)

POOL_TARGET_MIN = 3        # 可选路 <3 ⇒ pool_thin:<n>
POOL_TARGET_N = 8          # 基准池宽 = top N（用户裁定 2026-11-20：取 top N 左右）
POOL_TARGET_MAX = 12       # 相似价格整段纳入后的硬上限
POOL_RANGE_BAND = 0.10     # 范围阈值：成本 ≤ top N 价 ×(1+10%) ⇒ 视作「相似价格」全部包进
CACHE_MIN_SAMPLES = 20     # 同渠道 24h 实测缓存证据最少样本
# 内网公司站：没有站方余额读数面，价格只由 registry（models.yml）权威锚声明——
# 既不存在「观测价」通道，也不是预付钱包。对它们：registry 价=权威证据（不是
# 「未观测的配置值」），余额门不适用。把它们当外部预付站会把整站永久钉死在
# observable_only（用户裁定 2026-11-19：选择要有真候选，不搞证据假门槛）。
INTERNAL_STATIONS = frozenset({"mify", "mify-home"})

# 场景分层（用户裁定 2026-11-19）：mify 是按场景使用的，不因价格波动被挤出。
# 同一 canonical 模型的候选按「环境 → 站优先级」分层排序，层内才按评分（含成本权重）
# 排；价格永远不参与跨站排名。表由各环境 modelRoles 与生成路由的承载面归纳：
#   work     内网主场景：mify（Mify/Mify-mimo/anthropic/ppio）全部角色；外部仅设计师
#   worklite 内网场景 + a6api 作业面：mify 优先，作业面按角色绑定 a6api
#   wfh      mify 场景固定 + codex 默认（订阅层）+ a6api 作业面
#   home     无内网：mify-home（付费同源）+ codex 默认（订阅层）+ a6api 作业面；
#            `mify` 不在 home 列表里（内网不可达），出现也只排最后、绝不优先
SCENARIO_STATION_PRIORITY = {
    "work": ("mify", "a6api", "humanwill", "jiji", "bytecat", "chuanapi",
             "yan+", "keyvia", "hyperapi", "deepseek", "enlhz", "ducksoft"),
    "worklite": ("mify", "a6api", "humanwill", "bytecat", "jiji", "chuanapi",
                 "yan+", "keyvia", "hyperapi", "deepseek", "enlhz", "ducksoft"),
    "wfh": ("mify", "a6api", "humanwill", "jiji", "bytecat", "chuanapi",
            "yan+", "keyvia", "hyperapi", "deepseek", "enlhz", "ducksoft"),
    "home": ("mify-home", "a6api", "humanwill", "bytecat", "jiji", "chuanapi",
             "yan+", "keyvia", "hyperapi", "deepseek", "enlhz", "ducksoft"),
}


def _scenario_env(env) -> str | None:
    """环境名归一：`work-online-gui`/`worklite-offline-gui` → `work`/`worklite`。"""
    text = str(env or "").strip().lower()
    if not text:
        return None
    base = re.sub(r"-(online|offline)-gui$", "", text)
    base = re.sub(r"-gui$", "", base)
    return base if base in SCENARIO_STATION_PRIORITY else None


def _scenario_tier(station_id, env) -> int:
    """站 → 场景层号（越小越优先）；未列出的站排在所有已列出站之后。"""
    base = _scenario_env(env)
    order = SCENARIO_STATION_PRIORITY.get(base or "", ())
    try:
        return order.index(str(station_id))
    except ValueError:
        return len(order)
# 不透明目标的可计费尝试上限**证据来源** = 平台计费日志自报的 `attempt_count`
# （`<state-dir>/charge_snapshot.json` 的 `stations.a6api.rows[].other`，JSON 字符串）。
# 窗口 30 天：attempt 语义是平台的稳定行为，快照又由用户显式导入——7 天窗口会在两次
# 导入间隔里让 A6API 无谓退回 observable_only。上限只接受 1..8 的整数（再大不是「重试」，
# 宁可标未证，也不把异常值当证据）。注意：该值只作**可选中性证据与报告面**，不参与
# 预留预算乘子（用户裁定：预算按单次最坏价算；池宽按价格分布自适应，夹在 [3, 10]）。
A6API_ATTEMPT_WINDOW_S = 30 * 86_400.0
A6API_ATTEMPT_MIN_ROWS = 20      # 有效样本下限（只数带合法 attempt_count 的行）
A6API_ATTEMPT_BOUND_MAX = 8      # 合理性上限（含）：1..8 之外的尝试次数不是可信证据
CHARGE_SNAPSHOT_NAME = "charge_snapshot.json"

# 评分权重唯一真源 = channel_ranker.DEFAULT_WEIGHTS（.50 cost + .10 cache + .35 stability
# + .05 speed）；本模块不另立权重，也不做跨模型比分数。
WEIGHTS = dict(DEFAULT_WEIGHTS)

# CLASS_* / BILLING_* / CONTROL_* / ROUTE_FIELDS 定义于 catalog_publish.py 并于顶部 re-export。

# 已知订阅 provider：本地没有逐模型授权证据时只能 observable_only。
# 真源：`profiles/magpie/subscriptions.json`（带模型清单）+ `docs/providers.md`
# （OpenCode Go 登记）+ `profiles/magpie/plugins.json`（auth 插件，运行时动态补充）。
KNOWN_SUBSCRIPTIONS = {
    "opencode-go": {"magpie_provider": "opencode-go", "evidence": "docs/providers.md"},
}
MIFY_RMB_PER_USD = 7.18   # docs/pricing-evidence/README.md 换算口径
A6API_STATION = "a6api"


# ---------------------------------------------------------------- 基础助手

_INVISIBLE = "\u200b\u200c\u200d\u2060\ufeff\u00a0\u3000"


def _text(value) -> str | None:
    """去空白字符串；空串/None/纯不可见字符 → None。

    零宽字符/BOM/NBSP/全角空格一并视作空白：它们一旦留在身份串里就会造出「看起来一样、
    比较却不相等」的 route_id，去重与别名校验会同时失真。
    """
    if value is None:
        return None
    text = str(value).strip().strip(_INVISIBLE).strip()
    return text or None


def _num(value) -> float | None:
    if isinstance(value, bool) or not isinstance(value, (int, float)):
        return None
    number = float(value)
    return number if math.isfinite(number) else None


def _valid_attempt_bound(value) -> int | None:
    """可计费尝试上限的合理区间：1..8 的整数；其余（bool/float/字符串/越界）一律 None。

    证据面与读方各自校验同一个区间：发布面按它算 `attempt_bound`，网关/适配器按它判
    「这条快照能不能给不透明池做预算乘子」。越界值不截断到边界——那会把异常值伪装成证据。
    """
    if isinstance(value, bool) or not isinstance(value, int):
        return None
    return value if 1 <= value <= A6API_ATTEMPT_BOUND_MAX else None


def _ceil_micros(usd_per_million) -> int | None:
    """USD/1M → 整数 micro-USD/1M，**向上取整**（金额一律整数 µUSD，绝不向下取整）。"""
    value = _num(usd_per_million)
    if value is None or value < 0:
        return None
    return int(Decimal(str(value)).scaleb(6).to_integral_value(rounding=ROUND_CEILING))


def _slug(text) -> str:
    raw = _text(text) or "unknown"
    cleaned = []
    for char in raw:
        cleaned.append(char if (char.isalnum() or char in "._:+@/-") else "_")
    out = "".join(cleaned).strip("-_")
    while "--" in out:      # 分隔符是 `--`：名字内部双横线会被压成单横线，保持可解析
        out = out.replace("--", "-")
    return out or "unknown"


def route_id_for(station_id, provider_id, wire, account_alias, channel_id=None) -> str:
    """契约一的 route_id：`station--provider--wire--account_alias[--ch<id>]`。

    渠道段**只在渠道可被证实为可选路时**出现（A6API 现行 no-pin 政策下渠道不可选，
    因此不出现）。账号别名恒为非秘密标识（按量 = provider 块名，订阅 = 订阅 provider 键）。
    """
    parts = [_slug(station_id), _slug(provider_id), _slug(wire), _slug(account_alias)]
    if channel_id is not None:
        parts.append("ch{0}".format(int(channel_id)))
    return "--".join(parts)


BALANCE_FAILURES_NAME = "balance-failures.jsonl"
# 观测到的「上游余额类拒绝」在 6h 内把该站从路由候选中摘除（证据来自真实请求回执，
# relay 在 402/403 + 余额措辞时落账；到期即自动恢复，站方充值后无需手工改配置）。
BALANCE_FAILURE_TTL_S = 6 * 3600
# 跨站改派的 4xx/5xx（relay `route-failures.jsonl`）按 **route_id** 有界排除 1h：
# 非余额类失败（如 403 access denied）没有站级钱包含义，但这条具体路由该被摘掉。
ROUTE_FAILURES_NAME = "route-failures.jsonl"
ROUTE_FAILURE_TTL_S = 3600


def load_balance_failures(state_dir=None, *, now=None,
                          ttl_s: float = BALANCE_FAILURE_TTL_S) -> dict[str, dict]:
    """`<state-dir>/balance-failures.jsonl` → {station_id: 最新一条新鲜记录}。

    账本由 relay（`profiles/magpie/relay-plugin/provider.mjs`）在真实上游 402/403 +
    余额措辞时追加；读方只认 TTL 内的条目，缺档/坏行/过期一律忽略（零副作用、绝不抛）。
    """
    path = Path(ledger_state_dir(state_dir)) / BALANCE_FAILURES_NAME
    now_ts = float(now if now is not None else datetime.datetime.now().timestamp())
    out: dict[str, dict] = {}
    try:
        lines = path.read_text(encoding="utf-8").splitlines()
    except OSError:
        return out
    for line in lines:
        try:
            row = json.loads(line)
        except ValueError:
            continue
        if not isinstance(row, dict):
            continue
        station = _text(row.get("station"))
        at = _parse_ts(row.get("at"))
        if not station or at is None or (now_ts - at) > ttl_s:
            continue
        # 只有**跨站改派**的余额拒绝才证明「该目标站的钱包不可用」；同站（A6API 内部商家
        # /分组 token）的余额拒绝作用域是渠道/账号，不能据此摘掉整站——那类走
        # `a6api_quarantine` 的渠道级黑名单。
        provider = _text(row.get("provider"))
        cross = row.get("cross_station")
        if not isinstance(cross, bool):
            # 兼容 2026-11-21 之前的历史行（当时没有该字段）：记录站≠源 provider 就是
            # 跨站改派的实证；同站（A6API 内部商家/分组）的余额拒绝不在此列。
            cross = bool(provider) and station != provider
        if cross is not True:
            continue
        seen = out.get(station)
        if seen is None or at > seen["at"]:
            out[station] = {"at": at, "provider": _text(row.get("provider")),
                            "model": _text(row.get("model")), "status": row.get("status")}
    return out


def load_route_failures(state_dir=None, *, now=None,
                        ttl_s: float = ROUTE_FAILURE_TTL_S) -> dict[str, dict]:
    """`<state-dir>/route-failures.jsonl` → {route_id: 最新一条新鲜记录}。"""
    path = Path(ledger_state_dir(state_dir)) / ROUTE_FAILURES_NAME
    now_ts = float(now if now is not None else datetime.datetime.now().timestamp())
    out: dict[str, dict] = {"ids": {}, "pairs": {}}
    try:
        lines = path.read_text(encoding="utf-8").splitlines()
    except OSError:
        return out
    for line in lines:
        try:
            row = json.loads(line)
        except ValueError:
            continue
        if not isinstance(row, dict):
            continue
        rid = _text(row.get("route_id"))
        station = _text(row.get("station"))
        wire = _text(row.get("wire"))
        at = _parse_ts(row.get("at"))
        if at is None or (now_ts - at) > ttl_s:
            continue
        entry = {"at": at, "station": station, "status": row.get("status")}
        if rid:
            seen = out["ids"].get(rid)
            if seen is None or at > seen["at"]:
                out["ids"][rid] = entry
        elif station and wire:
            # 热 overlay 没有目录 route_id：用 (站, wire) 定位目标。
            pair = (station, wire)
            seen = out["pairs"].get(pair)
            if seen is None or at > seen["at"]:
                out["pairs"][pair] = entry
    return out


def _channels_snapshot_path(root) -> Path:
    """自动刷新写本机缓存；缓存缺失才读仓库快照（避免跟踪文件被脚本改写）。"""
    local = Path.home() / ".local" / "share" / "dotai" / "pricing-evidence" / "a6api.channels.json"
    return local if local.is_file() else Path(root) / "docs/pricing-evidence/a6api.channels.json"


def _load_yaml(path) -> dict:
    try:
        doc = yaml.safe_load(Path(path).read_text(encoding="utf-8")) or {}
    except (OSError, ValueError):
        return {}
    return doc if isinstance(doc, dict) else {}


# ---------------------------------------------------------------- 站/模型映射

def _station_of(fallback: dict) -> dict:
    """provider 块名 → 站 uid（回退表 `stations.<sid>.provider_ids` 唯一真源）。"""
    out: dict[str, str] = {}
    for sid, decl in ((fallback or {}).get("stations") or {}).items():
        if not isinstance(decl, dict):
            continue
        for pid in decl.get("provider_ids") or []:
            out.setdefault(str(pid), str(sid))
    return out


def _wire_to_canonical(fallback: dict) -> dict:
    """已登记 wire（小写）→ canonical model；未登记别名绝不剥着猜。"""
    out: dict[str, str] = {}
    for decl in ((fallback or {}).get("stations") or {}).values():
        aliases = decl.get("aliases") if isinstance(decl, dict) else None
        if not isinstance(aliases, dict):
            continue
        for canonical, wires in aliases.items():
            for wire in ([wires] if isinstance(wires, str) else wires or []):
                if isinstance(wire, str) and wire.strip():
                    out.setdefault(wire.strip().lower(), str(canonical))
    return out


MODEL_GROUPS_KEY = "model_groups"

class ModelGroupInvalid(ValueError):
    """`model_groups` 声明不自洽：目录构建**报错**（fail-closed），绝不猜归属。"""

def pool_model_map(decl) -> dict:
    """`model_groups` 声明 → `{成员模型: 池名}`（组键自身也是成员）。

    声明形状（`profiles/omp/billing-route-fallback.json` 顶层独立键）：
    `{"<组名>": ["<成员>", ...]}`；成员也可写成单个字符串。

    自洽校验（任一违反即 `ModelGroupInvalid`，**不降级**为「忽略该组」——静默忽略会让
    候选池悄悄变窄，正是本机制要消灭的故障）：
    - 声明必须是对象，组名必须是非空字符串，成员必须是非空字符串（或字符串数组）；
    - 组内重复成员归一（同组重复无害）；
    - **同一模型不得跨组**（含组名与组名的碰撞）：池归属唯一，两组合并后的语义无从推断。
    """
    if decl is None:
        return {}
    if not isinstance(decl, dict):
        raise ModelGroupInvalid("model_groups_must_be_object:{0}".format(type(decl).__name__))
    out: dict[str, str] = {}
    owner: dict[str, str] = {}
    for raw_name, raw_members in decl.items():
        if not isinstance(raw_name, str):
            raise ModelGroupInvalid("model_group_name_invalid")
        name = _text(raw_name)
        if not name:
            raise ModelGroupInvalid("model_group_name_invalid")
        members = [raw_members] if isinstance(raw_members, str) else raw_members
        if members is None:
            members = []
        if not isinstance(members, (list, tuple)):
            raise ModelGroupInvalid("model_group_members_invalid:{0}".format(name))
        for raw_member in [name, *members]:
            if not isinstance(raw_member, str):
                raise ModelGroupInvalid("model_group_member_invalid:{0}".format(name))
            member = _text(raw_member)
            if not member:
                raise ModelGroupInvalid("model_group_member_invalid:{0}".format(name))
            previous = owner.get(member)
            if previous is not None and previous != name:
                raise ModelGroupInvalid(
                    "model_in_two_groups:{0}:{1}:{2}".format(member, previous, name))
            owner[member] = name
            out[member] = name
    return out

INTERNAL_PRIVATE_STATIONS = frozenset({"mify", "mify-home"})
PRIVATE_WIRE_PREFIX = "xiaomi/"


def _privacy_of(fallback: dict, models_doc: dict, sid: str, pid: str,
                wire: str | None = None) -> str:
    """隐私域：只在配置**显式声明**时给出取值，否则 `unknown`（绝不按品牌猜）。"""
    decl = ((fallback or {}).get("stations") or {}).get(sid)
    providers = (models_doc or {}).get("providers")
    block = providers.get(pid) if isinstance(providers, dict) else None
    for source in (decl, block):
        if isinstance(source, dict):
            value = _text(source.get("privacy") or source.get("privacy_domain"))
            if value:
                return value
    # 公司私有模型（`xiaomi/` 前缀）只在内网 Mify 宿主上成立私有域；公开中转站的同名
    # 供应商副本不继承私有域。没有这条，enforce/wildcard 均衡器会把 private-code-*
    # 的 mimo 请求改派到公开站（2026-11-21 实证 decisions 行 mify/mimo → a6api 200）。
    if isinstance(wire, str) and wire.lower().startswith(PRIVATE_WIRE_PREFIX) \
            and sid in INTERNAL_PRIVATE_STATIONS:
        return "xiaomi"
    return "unknown"


# 余额快照的站键来自 console/provider_status（`chuanan` / `yanplus`），而路由/候选的
# station_id 来自投影 carrier uid（`chuanapi` / `yan+`）。两者是同一站的不同命名面，
# 不归一就会出现「余额永远未知」（2026-11-21 实档：chuanan/yanplus 有读数、路由查不到）。
BALANCE_STATION_ALIASES = {
    "chuanapi": "chuanan",
    "yan+": "yanplus",
}


def _balance_map(doc) -> dict:
    """余额快照 → `{站: {at, usd}}`（`usd` 未知保持 None，绝不当 0）。

    两种形态都认：整份档 `{"stations": {...}}`（`balance_snapshot.json`）与已解析成
    `{站: entry}` 的映射（runner 的 `snapshot_stations()` 结果）。
    """
    out: dict[str, dict] = {}
    if not isinstance(doc, dict):
        return out
    stations = doc.get("stations") if isinstance(doc.get("stations"), dict) else doc
    for sid, slot in (stations or {}).items():
        if not isinstance(slot, dict):
            continue
        out[str(sid)] = {"at": _parse_ts(slot.get("imported_at") or slot.get("at")),
                         "usd": _num(slot.get("balance_usd", slot.get("usd")))}
    for route_sid, console_sid in BALANCE_STATION_ALIASES.items():
        if route_sid not in out and console_sid in out:
            out[route_sid] = dict(out[console_sid])
    return out


def _measured(report) -> tuple[dict, dict]:
    """实测命中报告（`a6api_route_pin.measured_hit_evidence` 形态）→ (hits, samples)。

    只认 (model, channel) 级「同渠道 24h 实测」证据：其它形态（扁平 floats、面板声明
    命中）一律返回空 —— 契约要求「仅同渠道实测 ≥20 样本」，声明值/跨渠道聚合绝不算数。
    """
    if not isinstance(report, dict):
        return {}, {}
    hits = report.get("hits") if isinstance(report.get("hits"), dict) else {}
    groups = report.get("groups") if isinstance(report.get("groups"), list) else []
    samples: dict[tuple[str, int], int] = {}
    for group in groups:
        if not isinstance(group, dict):
            continue
        model = _text(group.get("model"))
        cid = group.get("channel_id")
        if model is None or isinstance(cid, bool) or not isinstance(cid, int):
            continue
        samples[(model, cid)] = int(_num(group.get("events")) or 0)
    return hits, samples


def _price_observations(events) -> dict:
    """价目观测事件 → `{(station, model): 行}` 与 `{(station, provider, model): 行}`。

    与 `a6api_billing_guard.observation_price_rows` 同一口径：只吃 `price_observation`
    与 `charge_event.reported_prices` 两族的**真实实测**（配置价族 `source=configured`
    不是观测证据，一律跳过）；input/output 缺一即整行不出（半价不是更弱的证据，是错误
    的证据）；同槽只留最新 `observed_at`。
    """
    by_station: dict[tuple[str, str], dict] = {}
    by_provider: dict[tuple[str, str, str], dict] = {}
    for event in events or ():
        if not isinstance(event, dict):
            continue
        if event.get("source") == "price_observation":
            price_source = str(event.get("price_source") or "observation")
        elif event.get("source") == "charge_event":
            price_source = "bill"
        else:
            continue
        if price_source == "configured":
            continue
        payload = event.get("reported_prices")
        if not isinstance(payload, dict):
            continue
        station = _text(event.get("station_id") or event.get("provider_id"))
        model = _text(event.get("model"))
        ts = _parse_ts(event.get("occurred_at"))
        if station is None or model is None or ts is None:
            continue
        inp = _num(payload.get("input_price_micros"))
        out = _num(payload.get("output_price_micros"))
        if inp is None or out is None:
            continue
        row = {"station_id": station, "model": model, "observed_at": ts,
               "source": "price_observation:{0}".format(price_source),
               "input": int(math.ceil(inp)), "output": int(math.ceil(out)),
               "cache_read": None, "cache_write": None}
        for field in ("cache_read", "cache_write"):
            raw = _num(payload.get("{0}_price_micros".format(field)))
            row[field] = int(math.ceil(raw)) if raw is not None else None
        key = (station, model)
        if key not in by_station or by_station[key]["observed_at"] < ts:
            by_station[key] = row
        provider = _text(event.get("provider_id"))
        if provider is not None:
            pkey = (station, provider, model)
            if pkey not in by_provider or by_provider[pkey]["observed_at"] < ts:
                by_provider[pkey] = row
    return {"by_station": by_station, "by_provider": by_provider}


# ---------------------------------------------------------------- 能力/证据行

def _cap_bool(value) -> bool | None:
    if isinstance(value, bool):
        return value
    if isinstance(value, str):
        text = value.strip().lower()
        if text in ("image", "images", "vision", "true"):
            return True
        if text in ("text", "none", "false"):
            return False
    return None


def _capabilities(item: dict, *, protocol: str | None) -> dict:
    """注册条目 → 能力包；缺声明保持 None（绝不用默认值冒充声明）。"""
    def _limit(key):
        value = item.get(key)
        if isinstance(value, bool) or not isinstance(value, (int, float)):
            return None
        value = int(value)
        return value if value > 0 else None

    inputs = item.get("input")
    images = None
    if isinstance(inputs, list) and inputs:
        kinds = {str(x).strip().lower() for x in inputs}
        images = "image" in kinds
    thinking = item.get("thinking")
    mode = thinking.get("mode") if isinstance(thinking, dict) else None
    return {"context_window": _limit("contextWindow"), "max_output": _limit("maxTokens"),
            "images": images, "tools": None,
            "effort": bool(mode) if mode is not None else None,
            "protocol": protocol}


def _required_envelopes(models_doc: dict, fallback: dict) -> dict:
    """canonical model → 必需能力包线（该模型注册声明，池必须服务得了的最大请求）。

    没有 per-request 选择器的前提下，池里任何一条路都必须能承载**该模型自己声明的**
    上下文/输出/模态；否则长请求会被静默截断（`SHORT_CONTEXT_CHANNELS` 同一条裁定）。
    缺声明的字段保持 None = 未知（调用方据此只标 `requirement_*_unknown`，绝不猜）。
    """
    out: dict[str, dict] = {}
    providers = (models_doc or {}).get("providers") or {}
    wires = _wire_to_canonical(fallback)
    for block in providers.values():
        if not isinstance(block, dict):
            continue
        protocol = _text(block.get("api"))
        for item in block.get("models") or []:
            if not isinstance(item, dict) or not item.get("id"):
                continue
            canonical = wires.get(str(item["id"]).lower(), str(item["id"]))
            caps = _capabilities(item, protocol=protocol)
            slot = out.setdefault(canonical, dict(caps))
            for key, value in caps.items():
                if slot.get(key) is None and value is not None:
                    slot[key] = value
    return out


def _relay_map(routes: list) -> dict:
    """生成路由 → `{(站 uid, 模型名): True}`；生成物里没有这条路由 ⇒ 缺键（unknown）。

    只投影生成物里真实存在的按量路由。`private: true`（内网私有域模型）**照常投影**：
    私有是数据域属性，不改变「这条路由经共享 Magpie 网关承载」这一事实——把它排除会让
    整批内网模型永远 relay_coverage_missing。订阅路由仍不投影（订阅按量面语义不同）。
    缺键绝不写 False 冒充「不可用」——unavailable 只给**已证**不承载的结论。
    """
    out: dict[tuple[str, str], bool] = {}
    for row in routes or ():
        if not isinstance(row, dict) or row.get("subscription"):
            continue
        station = _text(row.get("upstream"))
        model = _text(row.get("model"))
        if station is None or model is None:
            continue
        out[(station, model)] = True
    return out


def _blocked_reasons(denylist, model: str) -> list[str]:
    """名单门（同模型 hold/blacklist 组合）→ 硬排除原因；没有证据 = 空（不猜）。"""
    if not isinstance(denylist, dict):
        return []
    deny = denylist.get("deny") or set()
    if any(str(entry_model) == model for entry_model, _cid in deny):
        return ["denylist_hold"]
    return []


def _quality_profile(route_events, fallback: dict, now: float, sid, pid, model) -> dict:
    """质量画像：复用 `billing_autopilot.target_quality`（单一实现，不另算一套）。

    内部失败尝试按 `outcome_class=failed` 计入成功率分母；客户端取消单独计数（绝不进
    分母）——与 runner 质量门同一口径。
    """
    ctx = {"usage": route_events, "fallback": fallback, "now": now}
    profile = billing_autopilot.target_quality(ctx, sid, pid, model, now=now,
                                              window_s=QUALITY_TTL_S)
    requests = int(_num(profile.get("requests")) or 0)
    cancels = int(_num(profile.get("cancellations")) or 0)
    return {"observations": requests,
            "success_rate": profile.get("success_rate"),
            "partial_stream_rate": profile.get("partial_rate"),
            "client_cancel_rate": (cancels / float(requests)) if requests else None,
            "ttft_p50_ms": profile.get("p50_ms"),
            "at": profile.get("last_ts")}


def _evidence_row(**fields) -> dict:
    fields.setdefault("blocked", [])
    return fields


def _cache_evidence(hits: dict, samples: dict, model: str, channel_id) -> dict:
    """同渠道 24h 实测缓存证据：样本 <20 或没有该渠道行 ⇒ 无证据（hit_rate=None）。"""
    if channel_id is None:
        return {"hit_rate": None, "samples": 0, "at": None}
    scoped = hits.get(model)
    hit = scoped.get(channel_id) if isinstance(scoped, dict) else None
    count = int(samples.get((model, channel_id)) or 0)
    if hit is None or count < CACHE_MIN_SAMPLES:
        return {"hit_rate": None, "samples": count, "at": None}
    return {"hit_rate": float(hit), "samples": count, "at": None}


def _configured_tariff(item: dict, *, sid: str, pid: str, model: str, observed_at,
                       observations: dict) -> dict:
    """价目证据优先级：真实观测（station/provider/model 精确）> 配置价（非观测证据）。

    配置价的 `source="configured"`，分类阶段会被标 `tariff_source_configured`：配置锚只
    解释价目，**不是**「价格被观测过」的证据（§3.1 同一纪律）。
    """
    obs = observations.get("by_provider", {}).get((sid, pid, model)) \
        or observations.get("by_station", {}).get((sid, model))
    if isinstance(obs, dict):
        inp, out = int(obs["input"]), int(obs["output"])
        return {"input": inp, "output": out,
                "cache_read": int(obs["cache_read"]) if obs.get("cache_read") is not None else inp,
                "cache_write": int(obs["cache_write"]) if obs.get("cache_write") is not None else inp,
                "peak_multiplier_max": 1.0, "tier_note": None,
                "source": obs["source"], "observed_at": obs["observed_at"]}
    cost = item.get("cost") if isinstance(item.get("cost"), dict) else {}
    inp = _ceil_micros(_num(cost.get("input")))
    out = _ceil_micros(_num(cost.get("output")))
    if not inp or not out:
        return {"input": 0, "output": 0, "cache_read": 0, "cache_write": 0,
                "peak_multiplier_max": 1.0, "tier_note": None,
                "source": "missing", "observed_at": None}
    read = _ceil_micros(_num(cost.get("cacheRead")))
    write = _ceil_micros(_num(cost.get("cacheWrite")))
    note = None
    if not read:
        read, note = inp, "cache_read_zero_or_missing_use_input_price"
    if not write:
        write = inp
        note = (note + "; " if note else "") + "cache_write_zero_or_missing_use_input_price"
    return {"input": inp, "output": out, "cache_read": read, "cache_write": write,
            "peak_multiplier_max": 1.0, "tier_note": note,
            "source": "configured", "observed_at": observed_at}


# ---------------------------------------------------------------- env 组合闸

class OfflineEnvRejected(RuntimeError):
    """非法离线组合（env 名显式 offline 而 location 不是 work）。

    库面**绝不 `sys.exit`**：`route_catalog` 的调用方既有 CLI 也有常驻 runner
    （`a6api_billing_guard` 用 `except Exception` 记录「目录本轮失败」而不打断防护链路），
    SystemExit 会穿透 `except Exception` 直接杀掉 tick。故闸抛普通异常，退出码由 CLI 决定。
    """


def refuse_offline_env(env) -> None:
    """非法离线组合闸：显式 offline 且 location 不是 work ⇒ 抛 `OfflineEnvRejected`。

    候选目录是「按 env 投影的运行时路由」清单：`home-offline-gui` 这类组合没有对应的运行时
    投影（setup 预检同样拒绝它），继续 build/publish 只会发布一份永远无人消费的快照，把
    选择器指向一个不存在的能力档。`work-offline-gui`（离线唯一合法档）与所有非 offline 名
    照常放行。

    判定复用既有文法，绝不新写解析、也绝不探测连通性（本目录契约是零网络只读）：
    - 「显式 offline」= `magpie_projection.env_is_offline`（文法唯一真源 =
      `scripts.libs.env_names`，只认三段式 `LOCATION-(online|offline)-(gui|nogui|devtools)`；
      简写的连通性由 setup 预检负责，`last_setup_env()` 记录里能被判非法的只可能是显式三段名）；
    - 「offline 档只与 work 组合」与拒绝文案 = `orchestrator.reject_offline_env`
      （它先打 stderr 再 `SystemExit(2)`，此处只把退出转成异常，文案/文法零复制）。
    """
    name = str(env or "").strip()
    if not name:
        return                     # 未指定/空 env：不构成组合，交给调用方处理
    from scripts.libs.env_names import env_is_offline, reject_offline_env

    if not env_is_offline(name):
        return
    try:
        reject_offline_env(name)   # location=work（唯一合法档）直接返回
    except SystemExit as exc:
        raise OfflineEnvRejected(f"offline 档只支持 work profile（env={name!r}）") from exc


# ---------------------------------------------------------------- 输入收集

def _identity_channel_rows(rows: list[dict]) -> tuple[list[dict], int]:
    """→ (有渠道身份的行, 无身份行数)。**排序/派生门槛/计费上限的唯一合法输入**。

    渠道快照里的无 `channel_id` 行是**跨站挂牌行**（market 面：只承载别站观测价，见
    `channel_ranker.load_channel_rows` 的 docstring），它们没有渠道身份，进不了任何
    「按渠道排序/取上限」的判定：`rank_channels` 用 `row["channel_id"]` 建索引，直接喂
    这类行会抛未处理的 `KeyError`（`channel_ranker.py` 的 `cid = row["channel_id"]`），
    一条挂牌行就能让整份 A6API 诊断面连同目录构建一起失败。判定与
    `channel_ranker.load_channels` 完全一致（`channel_id` 为 str/int），不再另写一套形状。
    """
    kept = [r for r in rows if isinstance(r.get("channel_id"), (str, int))]
    return kept, len(rows) - len(kept)


def collect_inputs(*, now=None, env: str | None = None, models_doc: dict | None = None,
                   fallback: dict | None = None, routes: list | None = None,
                   channels: list | dict | str | Path | None = None, balances=None,
                   measured_hits=None,
                   events: list | None = None, subscriptions: dict | None = None,
                   plugins: dict | None = None, denylist: dict | None = None,
                   relay_coverage: dict | None = None, peak_profile=None,
                   repo_root=None, generated_dir=None, routes_path=None,
                   state_dir=None) -> dict:
    """本地证据 → 候选证据行 + 清单/覆盖/漂移/A6API 诊断（零网络、零凭据）。

    所有输入都可注入（测试与 runner 复用同一份已读证据）；缺省按仓库默认路径只读加载。
    `state_dir` 只用于读 `<state-dir>/charge_snapshot.json` 的 A6API 尝试上限证据
    （缺省 = 预算账本目录，与快照/账本同源）。
    返回 `{"rows", "inventory_only", "coverage", "drift", "a6api", "required", "notes"}`。
    """
    # 非法离线组合（`home-offline-gui` 等）在读任何证据、派生任何行之前就拒绝：没有运行时
    # 投影这个 env，产出只能是误导性的清单/快照。`work-offline-gui` 与非 offline 名照常。
    refuse_offline_env(env)
    root = Path(repo_root) if repo_root is not None else REPO_ROOT
    now_ts = float(now if now is not None else datetime.datetime.now().timestamp())
    notes: list[str] = []
    doc = models_doc if isinstance(models_doc, dict) else \
        _load_yaml(root / "profiles/omp/models.yml")
    fb = fallback if isinstance(fallback, dict) else \
        _load_json(root / "profiles/omp/billing-route-fallback.json")
    fb = fb if isinstance(fb, dict) else {}
    # 模型等价组：在读任何证据之前校验（不自洽 = 目录构建错误，绝不静默忽略该组）。
    groups = fb.get(MODEL_GROUPS_KEY)
    pool_models = pool_model_map(groups)
    subs = subscriptions if isinstance(subscriptions, dict) else \
        _load_json(root / "profiles/magpie/subscriptions.json")
    subs = subs if isinstance(subs, dict) else {}
    plug = plugins if isinstance(plugins, dict) else _load_json(root / "profiles/magpie/plugins.json")
    plug = plug if isinstance(plug, dict) else {}
    # 渠道快照的形状/去重口径唯一真源 = channel_ranker.load_channel_rows（此前这里是
    # 第三套解析：只认裸数组、非对象行静默丢弃、不查重）。裸数组与 `{channels: [...]}`
    # 等价；非对象/缺 `model_name` 行由该入口跳过并计数；同一 `(model_name, channel_id)`
    # 重复 = 快照自相矛盾，原样上抛 `DuplicateChannelRows`（绝不静默取一行当价目）。
    # 注入面既可能是已加载的 doc/数组，也可能是一个路径（与 `_load_json` 习惯一致）。
    channel_doc = _load_json(channels) if isinstance(channels, (str, Path)) else channels
    if channel_doc is None:
        channel_doc = _load_json(_channels_snapshot_path(root))
    try:
        channel_rows, channels_skipped = load_channel_rows(channel_doc)
    except DuplicateChannelRows:
        raise                      # 矛盾快照是错误，不是「无快照」
    except ValueError:
        channel_rows, channels_skipped = [], 0   # 既非数组也无 channels 数组 → 降级
    if channels_skipped:
        notes.append("channel_rows_skipped:{0}".format(channels_skipped))
    # 跨站挂牌行（无 `channel_id`）只属于守卫的 market 观测面：排名/门槛派生/计费上限
    # 只吃有渠道身份的行，否则 `rank_channels` 会以未处理的 KeyError 杀掉整轮构建。
    rankable_rows, identityless = _identity_channel_rows(channel_rows)
    if identityless:
        notes.append("channel_rows_without_identity:{0}".format(identityless))
    route_rows = [r for r in routes or () if isinstance(r, dict)] \
        if isinstance(routes, list) else []
    if routes is None and env:
        # 生成路由清单：覆盖段与 relay 承载面都以它为准（runner 会直接注入本轮已读的那份）
        env_dir = Path(generated_dir) if generated_dir else Path(root) / "magpie/generated"
        for name in (str(env), _env_base(env)):
            if not name:
                continue
            loaded = _load_json(env_dir / name / "routes.json")
            if isinstance(loaded, list):
                route_rows = [r for r in loaded if isinstance(r, dict)]
                break
        else:
            notes.append("generated_routes_missing:{0}".format(env))
    balance_map = _balance_map(balances)
    hits, samples = _measured(measured_hits)
    observations = _price_observations(events)
    route_events = [e for e in (events or ()) if isinstance(e, dict)
                    and e.get("source") == "route_event"]

    stations = _station_of(fb)
    wires = _wire_to_canonical(fb)
    # 质量证据按 canonical 分桶：`target_quality` 每路都会扫一遍输入行，全量喂给它会让
    # 「路数 × 事件数」二次爆炸；按模型先分桶**不改变判据**（它本身也按模型过滤），
    # 只把每次扫描的输入缩到该模型自己的事件。wire 别名也归到 canonical 桶里。
    quality_events: dict[str, list[dict]] = {}
    for event in route_events:
        name = _text(event.get("model"))
        if name is None:
            continue
        canonical = wires.get(name.lower(), name)
        quality_events.setdefault(canonical, []).append(event)
        if canonical != name:
            quality_events.setdefault(name, []).append(event)
    try:
        models_mtime = (root / "profiles/omp/models.yml").stat().st_mtime
    except OSError:
        models_mtime = None
    required = _required_envelopes(doc, fb)
    relay = _relay_map(route_rows)
    # 生成物承载面（{站 uid: {模型: bool}}）：注入时以它为准（false = 已证不承载）。
    coverage_map = relay_coverage if isinstance(relay_coverage, dict) else None

    quality_cache: dict[tuple, dict] = {}

    def quality_for(sid, pid, model):
        key = (sid, pid, model)
        if key not in quality_cache:
            quality_cache[key] = _quality_profile(quality_events.get(str(model)) or [], fb,
                                                  now_ts, sid, pid, model)
        return quality_cache[key]

    def relay_state(sid, wire, canonical):
        if coverage_map is not None:
            scoped = coverage_map.get(str(sid))
            if isinstance(scoped, dict):
                for name in (wire, canonical):
                    value = scoped.get(str(name))
                    if isinstance(value, bool):
                        return value
        return relay.get((str(sid), str(wire)), relay.get((str(sid), str(canonical))))

    rows: list[dict] = []
    seen_models: set[tuple] = set()
    providers = doc.get("providers") if isinstance(doc.get("providers"), dict) else {}
    for pid, block in sorted(providers.items()):
        if not isinstance(block, dict):
            continue
        sid = stations.get(str(pid))
        if sid is None:
            notes.append("station_unmapped:{0}".format(pid))
            continue
        if sid == A6API_STATION:
            # A6API 只能是不透明单目标（`control=opaque_pool`，no-pin）：渠道级价目走
            # `_a6api_rows` 的计费上界，绝不在这里再出一条「按渠道可选的 endpoint 路」，
            # 否则同一 (站/块/模型/别名) 会生成两条同 route_id 的路（发布会被中止）。
            continue
        protocol = _text(block.get("api"))
        for item in block.get("models") or []:
            if not isinstance(item, dict) or not item.get("id"):
                continue
            wire = str(item["id"])
            if (sid, str(pid), wire) in seen_models:
                # models.yml 同块里同一模型 id 重复登记（历史遗留）：身份相同的第二条不产生
                # 第二条 route（否则 route_id 重复会让整份快照失效），只外显一次。
                _add_reason(notes, "duplicate_model_entry:{0}:{1}".format(pid, wire))
                continue
            seen_models.add((sid, str(pid), wire))
            canonical = wires.get(wire.lower(), wire)
            privacy = _privacy_of(fb, doc, sid, str(pid), wire)
            rows.append(_evidence_row(
                station_id=sid, provider_id=str(pid), account_alias=str(pid),
                canonical_model=canonical, wire=wire, protocol=protocol,
                privacy_domain=privacy, billing_kind=BILLING_METERED,
                control=CONTROL_ENDPOINT,
                capabilities=_capabilities(item, protocol=protocol),
                tariff=_configured_tariff(item, sid=sid, pid=str(pid), model=canonical,
                                          observed_at=models_mtime,
                                          observations=observations),
                balance=balance_map.get(sid),
                quality=quality_for(sid, str(pid), canonical),
                cache=_cache_evidence(hits, samples, canonical, None),
                quota=None, relay=relay_state(sid, wire, canonical),
                blocked=_blocked_reasons(denylist, canonical)))

    # A6API 不透明路的尝试上限证据（平台计费日志）：算**一次**给所有模型复用——
    # attempt 是平台行为，不随模型变化；缺快照/样本不足 ⇒ 未证（不臆造界）。
    attempt = _a6api_attempt_evidence(state_dir, now_ts)
    # 诊断面（推荐/平台合格/计费上限）只吃有渠道身份的行：挂牌行会让 rank_channels 抛
    # KeyError（见 `_identity_channel_rows`）。漂移面照旧看全量（挂牌行也带 official_price）。
    a6api_diag = _a6api_diagnostics(rankable_rows, doc, fb, hits, denylist, peak_profile,
                                    notes, attempt=attempt)
    rows.extend(_a6api_rows(a6api_diag, doc, fb, quality_for, balance_map, relay_state,
                            denylist))

    sub_rows, inventory_only = _subscription_rows(subs, plug, route_rows, quality_for, notes)
    rows.extend(sub_rows)

    coverage = _coverage(env=env, routes=route_rows, root=root,
                         routes_path=routes_path, generated_dir=generated_dir)
    drift = _drift(doc, channel_rows, root, notes)
    return {"rows": rows, "inventory_only": inventory_only, "coverage": coverage,
            "drift": drift, "drift_archive": _drift_archive(doc, root),
            "a6api": a6api_diag, "required": required,
            "model_groups": groups, "pool_models": pool_models,
            "notes": notes, "generated_at": _iso(now_ts)}


# 站 → 本地存档证据文件（`docs/pricing-evidence/`）。只在**能复算归一价**时才自动比价；
# 其余显式记 `comparable=false` + 原因，绝不半猜一个换算去指控价目漂移。
ARCHIVE_FILES = {
    "A6API": ("docs/pricing-evidence/a6api.channels.json", True,
              "official_price_per_channel_row"),
    "Mify": ("docs/mify-models-pricing.json", True, "rmb_per_million_div_7.18"),
    "ByteCat": ("docs/pricing-evidence/bytecat-models.json", False,
                "group_ratio_and_enable_groups_unresolved"),
    "ChuanAPI": ("docs/pricing-evidence/chuanapi-models.json", False,
                 "group_ratio_and_enable_groups_unresolved"),
    "HumanWill": ("docs/pricing-evidence/humanwill-models.json", False,
                  "group_ratio_and_enable_groups_unresolved"),
    "Jiji": ("docs/pricing-evidence/jiji-models.json", False,
             "group_ratio_and_promo_groups_unresolved"),
    "HyperAPI": ("docs/pricing-evidence/hyperapi-models.json", False,
                 "tiered_expr_unresolved"),
    "KeyVia": ("docs/pricing-evidence/keyvia-models.json", False,
               "time_pricing_and_group_multiplier_unresolved"),
    "YAN+": ("docs/pricing-evidence/yanplus.js", False, "inlined_js_price_table"),
}


def _drift_archive(models_doc, root) -> list[dict]:
    """每个已配置 provider 的**存档证据**面：有档 / 可比 / 不可比原因（只报告）。

    「不可比」不是因为没证据，而是本地存档的计价面（分组倍率/时段倍率/JS 内嵌表）
    与 registry 的单一挂牌价不构成一一映射——硬比会产出成百条假漂移，比不报更糟。
    """
    out: list[dict] = []
    providers = models_doc.get("providers") if isinstance(models_doc.get("providers"), dict) else {}
    for block in sorted(providers):
        prefix = str(block).split("-")[0]
        entry = ARCHIVE_FILES.get(str(block)) or ARCHIVE_FILES.get(prefix)
        if entry is None:
            out.append({"provider_id": str(block), "archive": None, "present": False,
                        "comparable": False, "reason": "no_local_archive"})
            continue
        relative, comparable, basis = entry
        out.append({"provider_id": str(block), "archive": relative,
                    "present": (Path(root) / relative).exists(),
                    "comparable": bool(comparable), "basis": basis,
                    "reason": None if comparable else basis})
    return out


# ---------------------------------------------------------------- A6API（不透明单目标）

def _a6api_attempt_evidence(state_dir, now_ts) -> dict:
    """平台自报的可计费尝试上限（不透明池 bound 的另一半：价目上限 ∧ 尝试上限）。

    证据 = `<state-dir>/charge_snapshot.json` 的 `stations.a6api.rows[]`：每行 `other`（JSON
    字符串，容错解析）里的 `attempt_count`（平台自报派发次数）。判定口径：

    - 窗口 = 30 天，按**行自身**的 `created_at`（epoch 秒；不是 `imported_at`）。attempt
      语义是平台的稳定行为，快照由用户显式导入，7 天窗口会在两次导入间隔里让 A6API 无谓
      退回 observable_only。窗口外的行整行忽略（不是本窗口的证据，也不算缺）。
    - 有效样本下限 20 行：只数带合法 `attempt_count`（1..8 整数）**且可归窗**的行；
      缺字段/不可解析/越界的行，以及**没有 `created_at` 因而无法归窗**的行（市场 listing
      行就是这种形态）进 `missing` 计数，**绝不替缺失行补 1**（那正是把「未知」当成
      「已证 1 次」）。
    - `attempt_bound` = 窗口内有效行的**最大值**（实测：当前快照 300 条有效行里 `attempt_count`
      1 有 102 条、2 有 198 条 ⇒ bound = 2，平台内部确实会重试派发并计费）。平台以后加更多
      内部重试时它会自动变大，不需要改代码。

    方向的正确性不依赖窗口长短：若平台在证据之后新增更多内部重试，实测单请求结算越过预留下限
    时，账本只追写 `request_incident` **审计行**（扣款越界这条事实必须落账可审计）。**请求级
    预算准入已于 2026-11-19 撤除**：`route_blocked` 只剩历史原因分类/观测标签（拒绝范围表里
    的死键），不阻断任何新准入——新证据只能靠下一次构建重算（见下一段），旧证据靠条目级
    TTL 自然退化。

    发布面**每次构建都重算**这份证据：条目发布后随价目 24h TTL 自然退化，超过窗口的旧证据
    不会无限期放行（重新发布时 bound 自动消失 ⇒ 退回 observable_only）。

    无快照/行数不足/全部行读不出有效值 ⇒ 未证（`attempt_bound=None` + `gap`），调用方只能
    `observable_only`；这是「未知一律不当合格」的直接推论。
    """
    path = Path(ledger_state_dir(state_dir)) / CHARGE_SNAPSHOT_NAME
    doc = _load_json(path)
    stations = doc.get("stations") if isinstance(doc, dict) else None
    station = stations.get(A6API_STATION) if isinstance(stations, dict) else None
    rows = station.get("rows") if isinstance(station, dict) else None
    counts: list[int] = []
    missing = 0
    latest = None
    for raw in rows if isinstance(rows, list) else ():
        if not isinstance(raw, dict):
            continue
        created = _parse_ts(raw.get("created_at"))
        if created is not None and (created > now_ts
                                    or (now_ts - created) > A6API_ATTEMPT_WINDOW_S):
            continue                      # 窗口外：整行忽略（不是本窗口的证据）
        other = raw.get("other")
        if isinstance(other, str):
            try:
                other = json.loads(other)
            except (TypeError, ValueError):
                other = None
        count = _valid_attempt_bound(other.get("attempt_count")) \
            if isinstance(other, dict) else None
        if count is None or created is None:
            # 缺 attempt_count / 值不可信 / 无时间戳（无法归窗）：记 missing，不参与 max。
            missing += 1
            continue
        counts.append(count)
        if latest is None or created > latest:
            latest = created
    at = _iso(latest)
    if len(counts) < A6API_ATTEMPT_MIN_ROWS:
        return {"attempt_bound": None, "rows": len(counts), "missing": missing,
                "at": at, "evidence": None,
                "gap": "opaque_platform_attempt_bound_unproven"}
    bound = max(counts)
    return {"attempt_bound": bound, "rows": len(counts), "missing": missing, "at": at,
            "evidence": "platform_usage_log:attempts_max={0};rows={1};missing={2};at={3}"
                        .format(bound, len(counts), missing, at),
            "gap": None}


def _a6api_diagnostics(channel_rows, models_doc, fallback, hits, denylist,
                       peak_profile, notes, attempt=None) -> dict:
    """A6API 逐模型三宽度诊断：推荐（我方 ≤10 ID）/ 平台合格（`derive_pool_gates`）。

    只读：平台池策略的派生结果只作**预览**，本模块绝不写平台（no-pin 政策不变）。
    推荐面复用 `a6api_route_pin.rank_pin_candidates`（同一排序源），合格渠道集复用
    `derive_pool_gates`（同一门槛派生源）——两处都不另算一套。

    `attempt` = `collect_inputs` 算过**一次**的平台计费日志证据（`_a6api_attempt_evidence`，
    所有模型共用同一份样本窗：attempt 是平台行为，不随模型变化）。未注入时按「无证据」
    处理（未证），绝不臆造一个界。
    """
    attempt = attempt if isinstance(attempt, dict) else {}
    try:
        from . import a6api_pool_gates as route_pin
    except (ImportError, ValueError) as exc:   # pragma: no cover - 缺模块时降级为「无证据」
        notes.append("route_pin_unavailable:{0}".format(type(exc).__name__))
        return {}
    profile = peak_profile if peak_profile is not None else None
    # 决议 A7（2026-11-27 会诊）：不再从文件加载峰谷画像——价格判定恒当前挂牌价；
    # peak 画像数据管道已删除，仅兼容外部注入参数（Step B 观察期后再清理参数链）。
    # 注册面恒参与诊断：渠道快照缺失时模型仍必须有**一条**不透明路（上限未证 ⇒
    # observable_only + opaque_bound_unproven），绝不能因为「没有渠道行」就凭空消失。
    providers = models_doc.get("providers") if isinstance(models_doc.get("providers"), dict) else {}
    block = providers.get("A6API") if isinstance(providers, dict) else None
    registered = {str(m["id"]) for m in (block or {}).get("models") or []
                  if isinstance(m, dict) and m.get("id")} if isinstance(block, dict) else set()
    models = sorted({_text(r.get("model_name")) for r in channel_rows} - {None} | registered)
    out: dict[str, dict] = {}
    # 尝试上限证据 = 平台计费日志的自报 `attempt_count`（见 `_a6api_attempt_evidence`）。
    # 未证时 attempt_bound=None、gap 外显，该路由只能 observable_only；证出时按实测最大值
    # 做预算乘子。注入值再过一次区间校验：证据面与读方共用 `_valid_attempt_bound`。
    bound = _valid_attempt_bound(attempt.get("attempt_bound"))
    gate_gap = attempt.get("gap") or "opaque_platform_attempt_bound_unproven"
    for model in models:
        banned = short_context_excluded(model)
        selection = route_pin.rank_pin_candidates(channel_rows, model,
                                                  measured_hit=hits or None,
                                                  denylist=denylist)
        candidates = [c for c in (selection.get("candidates") or [])
                      if c.get("channel_id") not in banned]
        gate = route_pin.derive_pool_gates(channel_rows, model, measured_hit=hits or None)
        platform = [int(c) for c in (gate or {}).get("channels") or []]
        ceiling = _a6api_ceiling(channel_rows, model, candidates=candidates,
                                 platform_eligible=platform, peak_profile=profile,
                                 route_pin=route_pin)
        out[model] = {"recommended": [int(c["channel_id"]) for c in candidates[:POOL_TARGET_MAX]],
                      "platform_eligible": platform if gate else None,
                      "platform_gate": ({k: gate.get(k) for k in
                                         ("max_ratio", "min_cache_hit_rate_bps", "count")}
                                        if gate else None),
                      "platform_reason": None if gate else "platform_gate_not_derivable",
                      "local_selectable": None,   # build_catalog 回填
                      "attempt_bound": bound,
                      "attempt_bound_proven": bound is not None,
                      "attempt_bound_evidence": attempt.get("evidence"),
                      "bound_gap": None if bound is not None else gate_gap,
                      "ceiling": ceiling.get("tariff"),
                      "ceiling_channels": ceiling.get("channels", 0),
                      "excluded": selection.get("excluded") or []}
    return out


def _a6api_ceiling(channel_rows, model, *, candidates, platform_eligible, peak_profile,
                   route_pin) -> dict:
    """不透明目标的**计费上限**：可达价目逐字段最大值 × 24h 最坏峰谷倍率。

    可达集口径（2026-11-19 复核更正）：`platform_eligible` 是 `derive_pool_gates` 的
    **提案集**（只收紧、apply 之前不生效），因此它 ⊆ 平台当前生效门槛下的可达集；用它取
    最大值得到的是**下界**而非上界。故 `basis` 如实写 `platform_pool_gates(proposed)`，
    并在需要更宽口径时退到 `ranked_candidates`（`tier_note` 同步）。逐字段取最大值后再乘
    该渠道 24h 最坏倍率：峰时翻倍的线路不因非峰便宜而低估上界。

    任何**可达行**价目不可评 ⇒ 上限**未证**（`tariff=None` + `gap`），绝不拿其余行冒充
    「全平台上限」。没有任何可达渠道 ⇒ 同样未证，调用方只能 observable_only。
    """
    by_cid = {int(r["channel_id"]): r for r in channel_rows
              if r.get("channel_id") is not None}
    eligible_ids = [int(c) for c in platform_eligible or []]
    basis = "platform_pool_gates" if eligible_ids else "ranked_candidates"
    pool = eligible_ids or [int(c["channel_id"]) for c in candidates]
    ceilings = {"input": 0, "output": 0, "cache_read": 0, "cache_write": 0}
    peak_max = 1.0
    observed_max = None
    used = 0
    for cid in pool:
        row = by_cid.get(cid)
        if row is None:
            continue
        try:
            price_row, _flags = prices(row)
        except (TypeError, ValueError):
            # 可达集里有一行的价目不可评 ⇒ 上限证不出来：保守返回未证，不用其余行冒充上限。
            return {"tariff": None, "channels": used, "basis": basis,
                    "gap": "unparseable_reachable_channel"}
        peak = 1.0  # 决议 A7：判定恒当前价，不再乘峰谷画像（字段保留恒 1.0 兼容 wire）
        for field, key in (("input", "input"), ("output", "output"),
                           ("cache_read", "read"), ("cache_write", "write")):
            micros = _ceil_micros(price_row[key] * peak)
            if micros is not None and micros > ceilings[field]:
                ceilings[field] = micros
        peak_max = max(peak_max, peak)
        ts = _parse_ts(row.get("observed_at"))
        if ts is not None and (observed_max is None or ts > observed_max):
            observed_max = ts
        used += 1
    if not used:
        return {"tariff": None, "channels": 0, "basis": basis}
    tariff = dict(ceilings)
    tariff.update({"peak_multiplier_max": round(peak_max, 6),
                   "tier_note": "opaque_pool_ceiling:n={0};basis={1}{2}".format(
                       used, basis,
                       "" if basis != "platform_pool_gates" else "(proposed;live_gate_superset)"),
                   "source": "a6api_marketplace_ceiling",
                   "observed_at": observed_max})
    return {"tariff": tariff, "channels": used, "basis": basis}


def _opaque_bound_proven(diag: dict) -> bool:
    """不透明路的「可计费上限已证」= 价目上限 ∧ **平台内可计费尝试上限**。

    尝试上限必须同时给出**合法值**（1..8 整数）与 `attempt_bound_proven` 标记：只有标记
    没有值是伪造面（证据与标记同源产出，见 `_a6api_attempt_evidence`）；只有值没有标记
    同样不算（分类面要能独立复核这条证据）。两者齐备时 `_gate_membership` 不再打
    `opaque_bound_unproven`，该行才可能进 selectable。
    """
    return (bool(diag.get("ceiling"))
            and diag.get("attempt_bound_proven") is True
            and _valid_attempt_bound(diag.get("attempt_bound")) is not None)


def _a6api_rows(diagnostics, models_doc, fallback, quality_for, balance_map,
                relay_state, denylist) -> list[dict]:
    """A6API 不透明目标 → 每 canonical model 一条证据行（no-pin，单目标）。

    `bound_proven` 必须同时有价目上限与**平台内可计费尝试上限**证据（见
    `_opaque_bound_proven`）。未证 ⇒ 该行只能 observable_only（`opaque_bound_unproven`），
    A6API 只 shadow、不 enforce；证出 ⇒ 发布 route 带 `attempt_bound`（预算乘子），
    未证时该字段写 null（绝不用常量 1 冒充）。
    """
    rows: list[dict] = []
    providers = models_doc.get("providers") if isinstance(models_doc.get("providers"), dict) else {}
    block = providers.get("A6API")
    block = block if isinstance(block, dict) else {}
    protocol = _text(block.get("api"))
    items = {str(m["id"]): m for m in (block.get("models") or [])
             if isinstance(m, dict) and m.get("id")}
    for model, diag in sorted((diagnostics or {}).items()):
        row_item = items.get(model) or {}
        tariff = diag.get("ceiling") or {"input": 0, "output": 0, "cache_read": 0,
                                         "cache_write": 0, "peak_multiplier_max": 1.0,
                                         "tier_note": None, "source": "missing",
                                         "observed_at": None}
        rows.append(_evidence_row(
            station_id=A6API_STATION, provider_id="A6API", account_alias="A6API",
            canonical_model=model, wire=model, protocol=protocol,
            privacy_domain=_privacy_of(fallback, models_doc, A6API_STATION, "A6API"),
            billing_kind=BILLING_METERED, control=CONTROL_OPAQUE,
            capabilities=_capabilities(row_item, protocol=protocol),
            tariff=tariff, balance=balance_map.get(A6API_STATION),
            quality=quality_for(A6API_STATION, "A6API", model),
            cache={"hit_rate": None, "samples": 0, "at": None},
            quota=None, relay=relay_state(A6API_STATION, model, model),
            blocked=_blocked_reasons(denylist, model),
            attempt_bound=diag.get("attempt_bound"),
            bound_proven=_opaque_bound_proven(diag)))
    return rows


# ---------------------------------------------------------------- 订阅（fallback 层）

def _subscription_rows(subscriptions, plugins, routes, quality_for, notes
                       ) -> tuple[list[dict], list[dict]]:
    """订阅面 → (证据行, 仅清单条目)。

    逐模型**正向证据** = 生成路由里存在该订阅 provider 的该模型（`subscription: true`
    且 `upstream == magpieProvider`）。缺证据 ⇒ `no_model_entitlement_evidence`；
    配额超额语义未知 ⇒ `quota_overage_unproven`（`overage_enforced` 写 null，绝不猜）。
    """
    rows: list[dict] = []
    inventory_only: list[dict] = []
    providers = subscriptions.get("providers") if isinstance(subscriptions, dict) else None
    covered: set[str] = set()
    members: dict[tuple[str, str], int] = {}
    for row in routes or ():
        if not isinstance(row, dict) or not row.get("subscription"):
            continue
        upstream, model = _text(row.get("upstream")), _text(row.get("model"))
        if upstream and model:
            members[(upstream, model)] = members.get((upstream, model), 0) + 1
    for key, decl in sorted((providers or {}).items()):
        if not isinstance(decl, dict):
            continue
        magpie_provider = _text(decl.get("magpieProvider")) or str(key)
        covered.add(magpie_provider)
        for model, item in sorted((decl.get("models") or {}).items()):
            if not isinstance(item, dict):
                continue
            protocol = _text(item.get("api")) or "unknown"
            caps = _capabilities(item, protocol=protocol)
            cost = item.get("cost") if isinstance(item.get("cost"), dict) else {}
            inp = _ceil_micros(_num(cost.get("input"))) or 0
            out = _ceil_micros(_num(cost.get("output"))) or 0
            tariff = {"input": inp, "output": out,
                      "cache_read": _ceil_micros(_num(cost.get("cacheRead"))) or inp,
                      "cache_write": _ceil_micros(_num(cost.get("cacheWrite"))) or inp,
                      "peak_multiplier_max": 1.0, "tier_note": "subscription_reference_price",
                      "source": "subscription_catalog", "observed_at": None}
            rows.append(_evidence_row(
                station_id=str(key), provider_id=magpie_provider,
                account_alias=str(key), canonical_model=str(model), wire=str(model),
                protocol=protocol, privacy_domain="unknown",
                billing_kind=BILLING_SUBSCRIPTION, control=CONTROL_ENDPOINT,
                capabilities=caps, tariff=tariff, balance=None,
                quality=quality_for(str(key), magpie_provider, str(model)),
                cache={"hit_rate": None, "samples": 0, "at": None},
                quota={"overage_enforced": None, "reset_at": None},
                relay=None, blocked=[],
                entitlement=bool(members.get((magpie_provider, str(model))))))
    # auth 插件（WorkBuddy / Trae …）与已登记订阅（OpenCode Go）：本地没有逐模型清单。
    for spec in ((plugins or {}).get("plugins") or []):
        if not isinstance(spec, dict):
            continue
        name = _text(spec.get("spec")) or ""
        if "-auth" not in name:
            continue
        provider = name.split("/")[-1].split("@")[0]
        provider = provider.replace("opencode-", "").replace("-auth", "")
        if not provider or provider in covered:
            continue
        covered.add(provider)
        inventory_only.append({"station_id": provider, "provider_id": provider,
                               "billing_kind": BILLING_SUBSCRIPTION,
                               "control": CONTROL_ENDPOINT, "account_alias": provider,
                               "evidence": name,
                               "reason": "no_model_entitlement_evidence"})
    for provider, decl in sorted(KNOWN_SUBSCRIPTIONS.items()):
        magpie_provider = str(decl.get("magpie_provider") or provider)
        if magpie_provider in covered:
            continue
        covered.add(magpie_provider)
        inventory_only.append({"station_id": provider, "provider_id": magpie_provider,
                               "billing_kind": BILLING_SUBSCRIPTION,
                               "control": CONTROL_ENDPOINT, "account_alias": provider,
                               "evidence": decl.get("evidence"),
                               "reason": "no_model_entitlement_evidence"})
    if inventory_only:
        notes.append("subscription_inventory_only:{0}".format(len(inventory_only)))
    return rows, inventory_only


# ---------------------------------------------------------------- 覆盖 / 漂移

def _env_base(env: str | None) -> str | None:
    text = _text(env)
    return text.split("-")[0] if text else None


def _coverage(*, env, routes, root, routes_path=None, generated_dir=None) -> dict:
    """已配置客户端路由 → 经共享 Magpie 网关 / 绕开（集中表 + 生成路由 manifest 推导）。

    判据只有一条：该绑定在生成 `routes.json` 里有没有对应行（`source` =
    `profiles/omp/roles.yml#<locator>`）。有行 = 该请求会进 Magpie（因此受 relay 面
    保护）；无行 = 绕开网关（直连 provider，账单守卫看不见它的流量）。
    绑定真源 = roles.yml 集中表（`load_role_routes` 合并 common + envs.<base>，完整
    locator 为键；四个 config 模板不再是角色绑定读取源）；缺 env（env=None）时无有效
    绑定可对账。
    """
    base = _env_base(env)
    sources = {str(row.get("source")) for row in routes or ()}
    managed: list[dict] = []
    bypass: list[dict] = []
    bindings: list[tuple[str, str]] = []
    if base:
        from scripts.libs.role_routes import ROLES_RELPATH, load_role_routes

        for locator, value in sorted(load_role_routes(Path(root), base).items()):
            bindings.append((locator, value))
    for locator, value in bindings:
        entry = {"source": "{0}#{1}".format(ROLES_RELPATH, locator), "binding": value}
        (managed if entry["source"] in sources else bypass).append(entry)
    opencode = _load_json(Path(root) / "profiles/opencode/providers.json")
    if isinstance(opencode, dict):
        for provider in sorted(opencode):
            entry = {"source": "profiles/opencode/providers.json#{0}".format(provider),
                     "binding": provider}
            (managed if entry["source"] in sources else bypass).append(entry)
    # CLI 客户端（Codex/Claude）**不经生成路由**：它们的端点在各自 config 里，判据是
    # base URL 是否指向本机网关（loopback）。非 loopback = 直连 provider，账单守卫看不见；
    # 端点解析不出（占位符/缺字段）= unknown，既不宣称受保护也不宣称绕开。
    unknown: list[dict] = []
    for entry in _client_endpoints(root):
        state = entry.pop("local_gateway")
        entry["coverage"] = ("managed" if state is True else
                             "bypass" if state is False else "unknown")
        {"managed": managed, "bypass": bypass, "unknown": unknown}[entry["coverage"]].append(entry)
    base_dir = Path(generated_dir) if generated_dir else Path(root) / "magpie/generated"
    return {"env": env, "env_base": base,
            "manifest": str(routes_path) if routes_path else str(base_dir),
            "managed": managed, "bypass": bypass, "unknown": unknown,
            "generated_routes": len([r for r in routes or ()])}


_LOOPBACK_HOSTS = ("127.0.0.1", "localhost", "::1", "0.0.0.0")


def _client_endpoints(root) -> list[dict]:
    """Codex/Claude CLI 的 provider 端点（`base_url`）→ 覆盖条目（带 `local_gateway`）。

    只读配置文本，绝不读凭据字段：`profiles/codex/config.toml` 的
    `model_providers.<name>.base_url`、`profiles/claude/settings.json` 的
    `env.ANTHROPIC_BASE_URL`/`ANTHROPIC_API_URL`。端点解析不出 → 记为绕开（宁可少报
    覆盖，也不谎称受保护）。
    """
    out: list[dict] = []
    toml_path = Path(root) / "profiles/codex/config.toml"
    if toml_path.exists():
        try:
            from scripts.libs import toml_compat as tomllib

            doc = tomllib.loads(toml_path.read_text(encoding="utf-8"))
        except (OSError, ValueError, ImportError) as _exc:   # 坏档 = 无证据
            doc = {}
        providers = doc.get("model_providers") if isinstance(doc, dict) else None
        for name, block in sorted((providers or {}).items()):
            if not isinstance(block, dict):
                continue
            base_url = _text(block.get("base_url"))
            out.append({"source": "profiles/codex/config.toml#model_providers.{0}.base_url"
                                  .format(name),
                        "binding": str(block.get("wire_api") or name),
                        "endpoint_host": _host_of(base_url),
                        "local_gateway": _gateway_state(base_url)})
    settings = _load_json(Path(root) / "profiles/claude/settings.json")
    env_block = settings.get("env") if isinstance(settings, dict) else None
    for key in ("ANTHROPIC_BASE_URL", "ANTHROPIC_API_URL"):
        value = _text((env_block or {}).get(key)) if isinstance(env_block, dict) else None
        if value is None:
            continue
        out.append({"source": "profiles/claude/settings.json#env.{0}".format(key),
                    "binding": key, "endpoint_host": _host_of(value),
                    "local_gateway": _gateway_state(value)})
    if not any(e["source"].startswith("profiles/claude/") for e in out):
        # 档案里没有 base URL：**profile 不路由它**，但 live 状态不可证 ⇒ unknown。
        out.append({"source": "profiles/claude/settings.json#env.ANTHROPIC_BASE_URL",
                    "binding": "ANTHROPIC_BASE_URL", "endpoint_host": None,
                    "local_gateway": None,
                    "reason": "no_base_url_in_profile"})
    return out


def _host_of(url) -> str | None:
    from urllib.parse import urlsplit

    text = _text(url)
    if text is None:
        return None
    try:
        return (urlsplit(text).hostname or None)
    except ValueError:
        return None


def _gateway_state(url) -> bool | None:
    """端点是否指向本机网关：True/False/None（None = 解析不出，绝不当绕开）。"""
    host = _host_of(url)
    if not host:
        return None
    return host in _LOOPBACK_HOSTS


def _drift(models_doc, channel_rows, root, notes) -> list[dict]:
    """registry 价目 vs 本地存档证据的漂移（**只报告，绝不修改**）。

    可比证据只有两族（其余站点在本地没有可复算的归一价，显式记为不可比而不是猜）：
    · A6API：渠道快照每行自带的 `official_price`（官方价目存档，USD/1M µUSD）；
      **注意口径**：registry 的 A6API 价是「按量渠道参考价」，official 是厂商官方挂牌价，
      两者本来就不同量级 ⇒ 这里的差异是**口径差**而不是账目错误。
    · Mify*：`docs/mify-models-pricing.json`（RMB/1M ÷7.18）。
    每条都带 `basis`，读者必须先看口径再谈漂移。
    """
    out: list[dict] = []
    providers = models_doc.get("providers") if isinstance(models_doc.get("providers"), dict) else {}
    a6 = providers.get("A6API")
    if isinstance(a6, dict):
        official: dict[str, dict] = {}
        for row in channel_rows or ():
            payload = row.get("official_price")
            model = _text(row.get("model_name"))
            if model is None or not isinstance(payload, dict):
                continue
            official.setdefault(model, payload)
        for item in a6.get("models") or []:
            if not isinstance(item, dict) or not item.get("id"):
                continue
            model = str(item["id"])
            archive = official.get(model)
            if not isinstance(archive, dict):
                continue
            cost = item.get("cost") if isinstance(item.get("cost"), dict) else {}
            for field, key in (("input", "input"), ("output", "output"),
                               ("cache_read", "cacheRead"), ("cache_write", "cacheWrite")):
                registered = _ceil_micros(_num(cost.get(key)))
                evidenced = _num(archive.get("{0}_price_micros".format(field)))
                if registered is None or evidenced is None or evidenced <= 0:
                    continue
                if int(registered) != int(math.ceil(evidenced)):
                    out.append({"station_id": A6API_STATION, "model": model, "field": field,
                                "registered_micros": int(registered),
                                "evidence_micros": int(math.ceil(evidenced)),
                                "basis": "registered_channel_reference_vs_official_list",
                                "evidence": "docs/pricing-evidence/a6api.channels.json"})
    mify = _load_json(Path(root) / "docs/mify-models-pricing.json")
    if isinstance(mify, dict):
        archive_rows: dict[str, dict] = {}
        for row in mify.get("data") or ():
            if not isinstance(row, dict):
                continue
            name, provider = _text(row.get("name")), _text(row.get("provider"))
            block = row.get("prices") if isinstance(row.get("prices"), dict) else {}
            metrics, data = block.get("metrics") or [], block.get("data") or []
            if not name or not provider or not metrics or not data:
                continue
            first = data[0] if isinstance(data[0], list) else []
            archive_rows.setdefault("{0}/{1}".format(provider, name).lower(),
                                    dict(zip([str(m) for m in metrics], first)))
        comparable = 0
        for block_name, block in sorted(providers.items()):
            if not str(block_name).lower().startswith("mify") or not isinstance(block, dict):
                continue
            for item in block.get("models") or []:
                if not isinstance(item, dict) or not item.get("id"):
                    continue
                model = str(item["id"])
                values = archive_rows.get(model.lower())
                if not values:
                    continue
                comparable += 1
                cost = item.get("cost") if isinstance(item.get("cost"), dict) else {}
                for field, metric, key in (("input", "input_token", "input"),
                                           ("output", "output_token", "output"),
                                           ("cache_read", "cache_token", "cacheRead")):
                    raw = _num(values.get(metric))
                    registered = _ceil_micros(_num(cost.get(key)))
                    if raw is None or registered is None or raw <= 0:
                        continue
                    evidenced = _ceil_micros(raw / MIFY_RMB_PER_USD)
                    if int(registered) != int(evidenced):
                        out.append({"station_id": str(block_name), "model": model,
                                    "field": field, "registered_micros": int(registered),
                                    "evidence_micros": int(evidenced),
                                    "basis": "rmb_per_million_div_7.18",
                                    "evidence": "docs/mify-models-pricing.json"})
        if not comparable:
            notes.append("mify_drift_incomparable")
    if not out:
        notes.append("drift_none_comparable_or_zero")
    return out


# ---------------------------------------------------------------- 分类

def _add_reason(bucket: list[str], reason: str) -> None:
    if reason and reason not in bucket:
        bucket.append(reason)


def _gate_capabilities(route, raw_caps: dict, required: dict, *, hard, soft, gap) -> None:
    """§3.0 能力门：必需字段双端显式；可选字段只在需求面声明后约束。

    必需 = `protocol`/`images`/`context_window`/`max_output`（缺就只提案）；可选 =
    `tools`/`effort`/`privacy`，只有需求面声明了才约束目标（未声明 ⇒ 不约束，也不因
    目标缺口而失格）。
    """
    for field in ("context_window", "max_output", "images"):
        if raw_caps.get(field) is None:
            _add_reason(soft, "capability_{0}_unknown".format(field))
    if not required:
        _add_reason(soft, "requirement_unknown")
        return
    need_protocol = required.get("protocol")
    if need_protocol:
        if route["protocol"] != need_protocol:
            # 协议**不是硬门**（用户裁定 2026-11-20）：目标站用自己的 formatter 发它的协议，
            # 跨协议同模型是合法的池成员；排序面同协议优先（relay `route_balancer`）。
            _add_reason(gap, "protocol_variant")
    else:
        _add_reason(soft, "requirement_protocol_unknown")
    for field in ("context_window", "max_output"):
        need = required.get(field)
        if need is None:
            _add_reason(soft, "requirement_{0}_unknown".format(field))
        elif raw_caps.get(field) is not None and raw_caps[field] < need:
            _add_reason(hard, "capability_{0}_insufficient".format(field))
    if required.get("images") is True and raw_caps.get("images") is False:
        _add_reason(hard, "capability_images_insufficient")
    for field in ("tools", "effort"):
        need = required.get(field)
        if need is None:
            continue
        have = raw_caps.get(field)
        if have is None:
            _add_reason(gap, "capability_{0}_target_unknown".format(field))
        elif bool(have) != bool(need):
            _add_reason(hard, "capability_{0}_mismatch".format(field))
    need_privacy = required.get("privacy")
    if need_privacy:
        if route["privacy_domain"] == "unknown":
            _add_reason(gap, "capability_privacy_target_unknown")
        elif route["privacy_domain"] != need_privacy:
            _add_reason(hard, "capability_privacy_mismatch")


def _gate_quality(row: dict, *, policy: dict, now: float, soft, gap) -> None:
    """质量门（复用 `billing_autopilot._quality_rejection`：20 观测 / 90% / 10% / 2h）。"""
    quality = row.get("quality") if isinstance(row.get("quality"), dict) else {}
    observations = int(_num(quality.get("observations")) or 0)
    at = _parse_ts(quality.get("at"))
    success = _num(quality.get("success_rate"))
    partial = _num(quality.get("partial_stream_rate"))
    profile = {"requests": observations, "success_rate": success,
               "partial_rate": partial, "last_ts": at,
               "fresh": bool(at is not None and (now - at) <= QUALITY_TTL_S)}
    rejection, _canary = billing_autopilot._quality_rejection(profile, policy)
    if observations <= 0 or at is None:
        _add_reason(gap, "quality_unknown")
        return
    if rejection == "quality_stale":
        # 同 balance_stale：过期质量证据不得再算 selectable（relay evidence_expired）。
        _add_reason(soft, "quality_stale")
    elif rejection == "quality_insufficient_samples":
        _add_reason(gap, "quality_insufficient_samples:{0}".format(observations))
    elif rejection == "quality_success_low":
        _add_reason(soft, "quality_success_low:{0:.4f}".format(float(success or 0.0)))
    elif rejection == "quality_partial_streams":
        _add_reason(soft, "quality_partial_streams:{0:.4f}".format(float(partial or 0.0)))


def _gate_tariff(route: dict, *, now: float, soft, gap) -> None:
    tariff = route["tariff"]
    at = _parse_ts(tariff.get("observed_at"))
    if tariff.get("source") in (None, "missing"):
        _add_reason(soft, "tariff_missing")
        return
    if not tariff.get("input") or not tariff.get("output"):
        _add_reason(soft, "tariff_unpriceable")
        return
    if tariff.get("source") == "configured":
        # 配置锚不是观测证据（§3.1）：可以解释价目，不能作为自动选路的定价依据。
        # 例外=内网公司站：没有站方观测通道，registry 就是权威锚（见 INTERNAL_STATIONS）。
        if route.get("station_id") not in INTERNAL_STATIONS:
            _add_reason(gap, "tariff_source_configured")
    if at is None:
        _add_reason(gap, "tariff_observed_at_unknown")
        return
    if (now - at) > TARIFF_TTL_S and tariff.get("source") != "configured":
        _add_reason(soft, "tariff_stale")


def _gate_balance(row: dict, *, now: float, hard, soft, gap) -> None:
    if str(row.get("station_id")) in INTERNAL_STATIONS:
        # 内网公司站没有余额读数面（不是预付钱包）：缺余额不是「证据缺口」。
        return
    balance = row.get("balance") if isinstance(row.get("balance"), dict) else None
    if balance is None:
        _add_reason(gap, "balance_missing")
        return
    usd, at = _num(balance.get("usd")), _parse_ts(balance.get("at"))
    if usd is None:
        _add_reason(gap, "balance_missing")
        return
    if usd <= 0:
        _add_reason(hard, "balance_insufficient")
        return
    if at is None:
        _add_reason(gap, "balance_observed_at_unknown")
        return
    if (now - at) > BALANCE_TTL_S:
        # 与 relay 同口径：过期余额证据 ⇒ observable_only（不是「诊断缺口仍可选」）。
        # 此前 Python 报 selectable、relay 却按 evidence_expired 跳过，同一快照三种可用性。
        _add_reason(soft, "balance_stale")


def _gate_membership(route: dict, row: dict, *, hard, soft, gap) -> None:
    if route["billing_kind"] == BILLING_METERED:
        relay = row.get("relay")
        if relay is False:
            _add_reason(hard, "relay_coverage_false")
        elif relay is None:
            _add_reason(gap, "relay_coverage_missing")
        if route["control"] == CONTROL_OPAQUE and row.get("bound_proven") is not True:
            # 未证 = 价目上限缺失 **或** 平台可计费尝试上限缺失（后者的证据源是
            # `charge_snapshot.json` 的 `attempt_count`，见 `_a6api_attempt_evidence`）。
            _add_reason(gap, "opaque_bound_unproven")
        return
    if row.get("entitlement") is not True:
        _add_reason(soft, "no_model_entitlement_evidence")
    quota = row.get("quota") if isinstance(row.get("quota"), dict) else {}
    if quota.get("overage_enforced") is not True:
        _add_reason(soft, "quota_overage_unproven")


def _quality_entry(row: dict) -> dict:
    quality = row.get("quality") if isinstance(row.get("quality"), dict) else {}
    return {"observations": int(_num(quality.get("observations")) or 0),
            "success_rate": float(_num(quality.get("success_rate")) or 0.0),
            "partial_stream_rate": float(_num(quality.get("partial_stream_rate")) or 0.0),
            "client_cancel_rate": _num(quality.get("client_cancel_rate")),
            "ttft_p50_ms": _num(quality.get("ttft_p50_ms"))}


def _tariff_entry(row: dict) -> dict:
    tariff = row.get("tariff") if isinstance(row.get("tariff"), dict) else {}
    peak = _num(tariff.get("peak_multiplier_max"))
    return {"input": int(_num(tariff.get("input")) or 0),
            "output": int(_num(tariff.get("output")) or 0),
            "cache_read": int(_num(tariff.get("cache_read")) or 0),
            "cache_write": int(_num(tariff.get("cache_write")) or 0),
            "peak_multiplier_max": max(1.0, peak) if peak is not None else 1.0,
            "tier_note": _text(tariff.get("tier_note")),
            "source": _text(tariff.get("source")) or "missing",
            "observed_at": _iso(_parse_ts(tariff.get("observed_at")))}


def _quota_entry(row: dict) -> dict | None:
    quota = row.get("quota")
    if not isinstance(quota, dict):
        return None
    enforced = quota.get("overage_enforced")
    return {"overage_enforced": enforced if isinstance(enforced, bool) else None,
            "reset_at": _iso(_parse_ts(quota.get("reset_at")))}


def _freshness_entry(row: dict) -> dict:
    tariff = row.get("tariff") if isinstance(row.get("tariff"), dict) else {}
    balance = row.get("balance") if isinstance(row.get("balance"), dict) else {}
    quality = row.get("quality") if isinstance(row.get("quality"), dict) else {}
    cache = row.get("cache") if isinstance(row.get("cache"), dict) else {}
    return {"tariff_at": _iso(_parse_ts(tariff.get("observed_at"))),
            "balance_at": _iso(_parse_ts(balance.get("at"))),
            "quality_at": _iso(_parse_ts(quality.get("at"))),
            "cache_at": _iso(_parse_ts(cache.get("at")))}


def _ranker_row(route: dict, row: dict) -> dict:
    """契约 route → `channel_ranker` 认的行（只翻译键，不重算数学）。"""
    cache = row.get("cache") if isinstance(row.get("cache"), dict) else {}
    hit = _num(cache.get("hit_rate"))
    samples = int(_num(cache.get("samples")) or 0)
    quality = route["quality"]
    # `model_name` 必须是**池名**：`channel_ranker.rank_channels` 按 `model_name` 逐字
    # 过滤候选，只改外层分组键而不改这里，异名成员会被整段丢掉（甚至全组 ranker_ineligible）。
    rank = {"channel_id": route["route_id"], "model_name": route["pool_model"],
            "pricing_currency": "USD", "pricing_unit": "per_1m_tokens",
            "charge_type": "per_token",
            "input_price_micros": route["tariff"]["input"],
            "output_price_micros": route["tariff"]["output"],
            "cache_read_price_micros": route["tariff"]["cache_read"],
            "cache_write_price_micros": route["tariff"]["cache_write"],
            "recent_success_rate": int(round(quality["success_rate"] * 10000)),
            "sample_count": quality["observations"],
            "last_sample_at": _parse_ts(route["freshness"]["quality_at"]),
            "authenticity_guaranteed": row.get("authenticity_guaranteed") is True,
            "listing_availability": 1}
    if hit is None or samples < CACHE_MIN_SAMPLES:
        # 无同渠道 24h 实测 ⇒ 缓存收益按 0 计（声明命中只展示、绝不计分）。
        rank["cache_hit_state"] = "no_data"
    else:
        rank["cache_hit_state"] = "rate"
        rank["cache_hit_rate_24h"] = int(round(hit * 10000))
    if quality.get("ttft_p50_ms") is not None:
        rank["p50_ttft_ms"] = quality["ttft_p50_ms"]
    return rank


def _entry(row: dict, *, now: float, policy: dict, required: dict,
           pool_models: dict | None = None,
           balance_blocked: frozenset[str] = frozenset(),
           failed_routes: frozenset[str] = frozenset(),
           failed_pairs: frozenset[tuple[str, str]] = frozenset()) -> dict:
    """证据行 → {route(契约字段恰好), hard[], soft[], ranker|None}。"""
    hard: list[str] = []
    soft: list[str] = []
    raw_caps = row.get("capabilities") if isinstance(row.get("capabilities"), dict) else {}
    control = row.get("control") if row.get("control") in (CONTROL_ENDPOINT, CONTROL_OPAQUE) \
        else CONTROL_ENDPOINT
    # 可计费尝试上限：可控单目标 = 派发实现的单发不变量（恒 1）；不透明池只认证据行的
    # `attempt_bound`（平台计费日志最大值，未证 = None）。这里不再补 1：未知就是未知。
    attempt_bound = _valid_attempt_bound(row.get("attempt_bound")) \
        if control == CONTROL_OPAQUE else 1
    canonical = _text(row.get("canonical_model")) or "unknown"
    route = {
        "route_id": row.get("route_id") or route_id_for(
            row.get("station_id"), row.get("provider_id"), row.get("wire"),
            row.get("account_alias"), row.get("channel_id")),
        "station_id": _text(row.get("station_id")) or "unknown",
        "provider_id": _text(row.get("provider_id")) or "unknown",
        "canonical_model": canonical,
        # 池归属：已声明等价组的成员共用一个池名（组名），未声明 ⇒ 逐字等于 canonical。
        # `canonical_model` 恒保留成员自己的身份（能力包线、协议、wire 都按它查）。
        "pool_model": (pool_models or {}).get(canonical, canonical),
        "wire": _text(row.get("wire")) or "unknown",
        "protocol": _text(row.get("protocol")) or "unknown",
        "privacy_domain": _text(row.get("privacy_domain")) or "unknown",
        "billing_kind": row.get("billing_kind") if row.get("billing_kind") in
        (BILLING_METERED, BILLING_SUBSCRIPTION) else BILLING_METERED,
        "control": control,
        "attempt_bound": attempt_bound,
        "capabilities": {"context_window": int(raw_caps.get("context_window") or 0)
                         if isinstance(raw_caps.get("context_window"), (int, float))
                         and not isinstance(raw_caps.get("context_window"), bool) else 0,
                         "max_output": int(raw_caps.get("max_output") or 0)
                         if isinstance(raw_caps.get("max_output"), (int, float))
                         and not isinstance(raw_caps.get("max_output"), bool) else 0,
                         "images": _cap_bool(raw_caps.get("images")) is True,
                         "tools": _cap_bool(raw_caps.get("tools")) is True,
                         "effort": _cap_bool(raw_caps.get("effort")) is True},
        "freshness": _freshness_entry(row),
        "quality": _quality_entry(row),
        "tariff": _tariff_entry(row),
        "quota": _quota_entry(row),
        "exclusion_reasons": [],
        # 证据缺口（不排除）：未知质量/缺余额读数/配置锚价/能力面未知。用户裁定（2026-11-20）：
        # 这些不足以把同模型的路踢出池——否则池永远凑不出 5–10 条；缺口只用于排序靠后。
        "evidence_gaps": [],
        "classification": CLASS_SELECTABLE,
        # 评分/别名字段：score 由池排序回填（未进成本边界 = null），别名取自身份行，
        # 缓存域只有**已证实**时才写（其余 null，绝不用声明值冒充实测）。
        "score": None,
        "account_alias": _text(row.get("account_alias")),
        "cache_domain": _text(row.get("cache_domain")),
    }
    def _positive(value):
        number = _num(value)
        return number if number is not None and number > 0 else None

    caps_for_gate = {"context_window": _positive(raw_caps.get("context_window")),
                     "max_output": _positive(raw_caps.get("max_output")),
                     "images": _cap_bool(raw_caps.get("images")),
                     "tools": _cap_bool(raw_caps.get("tools")),
                     "effort": _cap_bool(raw_caps.get("effort"))}
    if not _text(row.get("canonical_model")) or not _text(row.get("wire")):
        # 模型身份不全 = 目录里不可派发（绝不写一条 "unknown" 路由冒充可用）。
        _add_reason(hard, "canonical_model_unknown")
    gap: list[str] = []
    _gate_capabilities(route, caps_for_gate, required, hard=hard, soft=soft, gap=gap)
    _gate_tariff(route, now=now, soft=soft, gap=gap)
    if route["billing_kind"] == BILLING_METERED:
        _gate_balance(row, now=now, hard=hard, soft=soft, gap=gap)
    _gate_membership(route, row, hard=hard, soft=soft, gap=gap)
    _gate_quality(row, policy=policy, now=now, soft=soft, gap=gap)
    for reason in row.get("blocked") or ():
        text = _text(reason)
        if text:
            _add_reason(hard, text)
    if route["route_id"] in failed_routes \
            or (route["station_id"], route["wire"]) in failed_pairs:
        # 跨站改派被真实上游拒绝（含 403 access denied 等非余额失败）：摘这条路由。
        _add_reason(hard, "route_failed_upstream")
    if route["station_id"] in balance_blocked:
        # 真实上游 402/403 + 余额措辞（relay 账本）：该站在 TTL 内不可派发。
        _add_reason(hard, "balance_observed_upstream")
    route["exclusion_reasons"] = list(hard) + [r for r in soft if r not in hard]
    route["evidence_gaps"] = [r for r in gap if r not in hard and r not in soft]
    route["classification"] = (CLASS_UNAVAILABLE if hard else
                               CLASS_OBSERVABLE if soft else CLASS_SELECTABLE)
    ranker = None if (hard or soft) else _ranker_row(route, row)
    return {"route": route, "hard": hard, "soft": soft, "gap": gap, "ranker": ranker}


def _class_key(entry: dict) -> tuple:
    """兼容请求类：计费类型 / 协议 / 隐私域不同的路不可比（绝不跨类打分）。

    能力差异（上下文/输出/模态/工具/effort）**不由队列拆分**承担——那会把同价同协议的
    路拆成互不可比的碎片；它由 §3.0 能力门（`capability_*` 硬/软原因）逐条裁决。
    订阅必须与按量分队列：订阅只作 fallback 层，绝不占用主池「前 ≤5」的名额。
    """
    route = entry["route"]
    # 协议不进队列键（用户裁定 2026-11-20）：跨协议同模型可比、可入同一池；同协议只是
    # relay 排序偏好（`protocol_variant` 软原因）。计费类型与隐私域仍是硬分组边界。
    return (route["billing_kind"], route["privacy_domain"])


def _adaptive_width(costs: list[float]) -> int:
    """top N + 范围阈值定池宽（用户裁定 2026-11-20）。

    规则：取成本最低的 N 条作为基准宽度，再把成本落在「第 N 条价格 ×(1+band)」以内的
    全部合格报价一并纳入（大量站点卡在相同相似价格时，池子按整段展开而不是被 N 截断）；
    展开后按硬上限截断。绝不为凑数纳入超过阈值的贵路。

    返回宽度；调用方按「场景分层 → 评分」排序取前 width 条。
    """
    top = sorted(float(c) for c in costs)
    if not top:
        return 0
    if len(top) <= POOL_TARGET_MIN:
        return len(top)
    base = min(POOL_TARGET_N, POOL_TARGET_MAX, len(top))
    boundary = top[base - 1]
    limit = boundary * (1.0 + POOL_RANGE_BAND)
    limit += abs(limit) * 1e-9      # 浮点安全：阈值边界本身必须可含
    width = sum(1 for c in top if c <= limit)
    return max(POOL_TARGET_MIN, min(width, POOL_TARGET_MAX))


def _quantile(sorted_values: list[float], q: float) -> float:
    """线性插值分位数（输入必须已升序；空列表不可调用）。"""
    if len(sorted_values) == 1:
        return sorted_values[0]
    pos = (len(sorted_values) - 1) * q
    low = int(math.floor(pos))
    high = int(math.ceil(pos))
    if low == high:
        return sorted_values[low]
    return sorted_values[low] + (sorted_values[high] - sorted_values[low]) * (pos - low)


def _dominant_protocol(cohort: list[dict]) -> str | None:
    """队列的主协议（仅作报告面标注；协议不再是分组边界）。"""
    counts: dict[str, int] = {}
    for entry in cohort:
        proto = entry["route"].get("protocol")
        if isinstance(proto, str) and proto:
            counts[proto] = counts.get(proto, 0) + 1
    if not counts:
        return None
    return max(sorted(counts), key=lambda k: counts[k])


def _rank_cohort(cohort: list[dict], *, model: str, class_key: tuple, workload,
                 weights: dict | None, env=None) -> dict:
    """一个 (pool_model, 兼容类) 队列：场景分层 → 层内评分 → 按价格分布定宽。

    `model` 是**池名**（`pool_model`）；组内成员的 `canonical_model` 各自保留，列在
    `canonical_models` 里（读方据此知道这个池由哪些登记身份组成）。
    """
    pool = {"pool_model": model,
            "canonical_model": model,
            "canonical_models": sorted({e["route"]["canonical_model"] for e in cohort}),
            "request_class": {"billing_kind": class_key[0],
                              "privacy_domain": class_key[1],
                              "protocol": _dominant_protocol(cohort)},
            "candidates": len(cohort), "eligible": 0, "selectable": 0,
            "boundary_usd": None, "scores": [], "reason": None}
    candidates = [e for e in cohort if e["ranker"] is not None]
    pool["eligible"] = len(candidates)
    if not candidates:
        return pool
    try:
        ranked = rank_channels([e["ranker"] for e in candidates], model, workload,
                               weights or WEIGHTS)
    except ValueError as exc:
        pool["reason"] = "ranker_ineligible:{0}".format(exc)
        for entry in candidates:
            # ranker 剔除（停用/不可售/价目不可评）：既不 selectable，也不当「不存在」。
            entry["soft"].append("ranker_ineligible")
            entry["route"]["exclusion_reasons"].append("ranker_ineligible")
            entry["route"]["classification"] = CLASS_OBSERVABLE
            entry["ranker"] = None
        pool["eligible"] = 0
        return pool
    costs = sorted(r["cost_usd"] for r in ranked["ranking"])
    width = _adaptive_width(costs)
    by_id = {e["route"]["route_id"]: e for e in candidates}
    # 排序 = 场景分层 → 层内评分（含成本权重）→ 成本 → route_id。
    # mify/mify-home/subscription 这类场景固定站永远排在计费中转之前：价格只在中转站
    # 之间做「微调」（用户裁定 2026-11-19：mify/订阅不参与价格寻优）。
    ordered = sorted(
        ranked["ranking"],
        key=lambda r: (
            _scenario_tier((by_id.get(str(r["channel_id"])) or {}).get(
                "route", {}).get("station_id"), env),
            -float(r["score"]), float(r["cost_usd"]), str(r["channel_id"])))
    chosen = ordered[:width]
    boundary = max((float(r["cost_usd"]) for r in chosen), default=0.0)
    tolerance = max(abs(boundary), 1e-12) * 1e-9
    inside = [r for r in ordered if float(r["cost_usd"]) <= boundary + tolerance]
    # 边界内**每条**合格路都落评分：`score` 是「该池排序分」，读方既能复核前 N 的顺序，
    # 也能看到被截断者的分。
    for item in inside:
        entry = by_id.get(str(item["channel_id"]))
        if entry is not None:
            entry["route"]["score"] = round(float(item["score"]), 6)
    chosen_ids: set[str] = set()
    for item in chosen:
        entry = by_id.get(str(item["channel_id"]))
        if entry is None:      # pragma: no cover - ranker 只回传输入里的 channel_id
            continue
        chosen_ids.add(entry["route"]["route_id"])
        entry["route"]["classification"] = CLASS_SELECTABLE
        pool["scores"].append({"route_id": entry["route"]["route_id"],
                               "score": round(float(item["score"]), 6),
                               "effective_cost_usd": round(float(item["cost_usd"]), 9),
                               "cache_scored": round(float(item["claimed_hit_rate"]), 6)})
    for entry in candidates:
        if entry["route"]["route_id"] in chosen_ids:      # 初分类即 SELECTABLE 的也必须核验
            continue
        # 合格但没进本轮前 ≤5（越出成本边界或被截断）：不是「不合格」，只是不在本轮
        # 规划队列里。绝不能因为是「初始无软因」就保留 SELECTABLE——那会让没评分、
        # 也没进 chosen 的路冒充可选（10→5 截断时的真实缺陷）。
        entry["soft"].append("outside_planning_boundary")
        entry["route"]["exclusion_reasons"].append("outside_planning_boundary")
        entry["route"]["classification"] = CLASS_OBSERVABLE
    pool["selectable"] = len(chosen)
    pool["boundary_usd"] = round(float(boundary), 9)
    return pool


def build_snapshot(rows: list[dict], *, now=None, policy: dict | None = None,
                   workload=None, weights: dict | None = None,
                   required: dict | None = None, env=None,
                   model_groups=None, state_dir=None) -> dict:
    """证据行 → `{"routes": [...], "pools": [...]}`（除余额账本外零 IO、零写盘）。

    `model_groups` = `billing-route-fallback.json` 的顶层 `model_groups` **原始声明**
    （`{组名: [成员...]}`）。池分组、ranker 输入与 `pool_thin` 计数一律按 `pool_model`；
    能力包线（`required`）仍按**成员自己的** `canonical_model` 查——组只放宽「同池竞争」，
    绝不把一条路的能力要求换成组的能力要求。声明不自洽 ⇒ `ModelGroupInvalid`（fail-closed）。

    `state_dir` 显式给出时只读 `<state-dir>/balance-failures.jsonl`：TTL 内有真实上游
    余额拒绝的站，全部路由按硬排除 `balance_observed_upstream` 处理（绝不派发到已空账
    的站）。缺省 `None` = 纯函数路径（测试/纯渲染不隐式读本机状态）。
    """
    now_ts = float(now if now is not None else datetime.datetime.now().timestamp())
    pol = policy if isinstance(policy, dict) else billing_autopilot.DEFAULT_LAYER_POLICY
    req = required if isinstance(required, dict) else {}
    pool_models = pool_model_map(model_groups)
    blocked_stations = (frozenset(load_balance_failures(state_dir, now=now_ts))
                        if state_dir is not None else frozenset())
    failures = (load_route_failures(state_dir, now=now_ts)
                if state_dir is not None else {"ids": {}, "pairs": {}})
    failed_routes = frozenset(failures["ids"])
    failed_pairs = frozenset(failures["pairs"])
    w = workload or Workload()
    entries = [_entry(row, now=now_ts, policy=pol,
                      required=req.get(str(row.get("canonical_model"))) or {},
                      pool_models=pool_models,
                      balance_blocked=blocked_stations,
                      failed_routes=failed_routes,
                      failed_pairs=failed_pairs)
               for row in rows or () if isinstance(row, dict)]
    by_model: dict[str, list[dict]] = {}
    for entry in entries:
        by_model.setdefault(entry["route"]["pool_model"], []).append(entry)
    pools: list[dict] = []
    selectable_count: dict[str, int] = {}
    for model in sorted(by_model):
        classes: dict[tuple, list[dict]] = {}
        for entry in by_model[model]:
            classes.setdefault(_class_key(entry), []).append(entry)
        for class_key in sorted(classes, key=lambda k: tuple(str(x) for x in k)):
            pool = _rank_cohort(classes[class_key], model=model, class_key=class_key,
                                workload=w, weights=weights, env=env)
            pools.append(pool)
            if class_key[0] == BILLING_METERED:
                # 主池宽度只数**按量**可选路：订阅只作 fallback 层，绝不把主池「凑宽」。
                selectable_count[model] = selectable_count.get(model, 0) + pool["selectable"]
    for model in sorted(by_model):
        count = selectable_count.get(model, 0)
        if count < POOL_TARGET_MIN:
            # pool_thin 描述的是**池**而不是单条路：该模型每条候选都带上，读者才不会
            # 因为只看到其中一条就误判池子够宽（分类仍是各条自己的结论）。
            reason = "pool_thin:{0}".format(count)
            for entry in by_model[model]:
                _add_reason(entry["route"]["exclusion_reasons"], reason)
    routes = [entry["route"] for entry in sorted(
        entries, key=lambda e: (e["route"]["canonical_model"], e["route"]["route_id"]))]
    return {"routes": routes, "pools": pools}


# 快照发布、读取与清单报告已抽离至 catalog_publish.py 并于顶部 re-export。


def build_catalog(*, now=None, policy=None, workload=None, weights=None,
                  **collect_kwargs) -> dict:
    """收集 → 分类/排序 → 报告（**不发布**）。

    `collect_kwargs` 原样透传 `collect_inputs`（含 `state_dir`：A6API 尝试上限证据源）。
    """
    now_ts = float(now if now is not None else datetime.datetime.now().timestamp())
    inputs = collect_inputs(now=now_ts, **collect_kwargs)
    built = build_snapshot(inputs["rows"], now=now_ts, policy=policy,
                           workload=workload, weights=weights,
                           required=inputs.get("required"),
                           env=collect_kwargs.get("env"),
                           model_groups=inputs.get("model_groups"),
                           state_dir=collect_kwargs.get("state_dir"))
    catalog = {"routes": built["routes"], "pools": built["pools"], "inputs": inputs,
               "a6api": inputs.get("a6api") or {},
               "inventory_only": inputs.get("inventory_only") or [],
               "generated_at": _iso(now_ts)}
    catalog["report"] = report_from_catalog(catalog, snapshot=None)
    return catalog


def build_and_publish(*, now=None, state_dir=None, path=None, reset_revision: bool = False,
                      allow_revision_drop: bool = False, **kwargs) -> dict:
    """收集 → 构建 → 发布；返回 `{"status", "revision", "path", "catalog", "report"}`。

    `state_dir` 同时用于发布落点与 A6API 尝试上限证据（`charge_snapshot.json` 同目录）：
    读的账本目录与写的快照目录必须是同一个，否则「拿谁的证据估谁的预算」就说不清。
    发布失败**绝不影响调用方本轮**（runner 只记日志并保留上一份快照）。
    """
    now_ts = float(now if now is not None else datetime.datetime.now().timestamp())
    catalog = build_catalog(now=now_ts, state_dir=state_dir, **kwargs)
    published = publish_catalog(catalog, state_dir=state_dir, path=path, now=now_ts,
                                reset_revision=reset_revision,
                                allow_revision_drop=allow_revision_drop)
    catalog["report"] = report_from_catalog(catalog, snapshot=published)
    return {"status": published.get("status"), "revision": published.get("revision"),
            "path": published.get("path"), "published": published,
            "catalog": catalog, "report": catalog["report"]}
