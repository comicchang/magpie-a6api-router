#!/usr/bin/env python3
"""billing_adapter — 中转站账务数据面归一 + 双操作面（BILLGUARD 设计稿 §2）。

契约形态：纯函数模块 + Protocol；A6ApiAdapter 为第一站样板——数据面收编
scripts/a6api_spend_watch 的 fetch_*，操作面收编 scripts/a6api_route_pin 的
plan→apply→GET 读回面，**绝不新建第二套数据面 HTTP 调用面**。凭据进程内注入不落盘。
唯一例外是手动池动作端点（2026-11-23）：`unpin` 成功响应没有 `data`、`/config` 用
409 表达版本冲突，route_pin._request 的「必须含 data」判据会把成功当失败、把冲突
当普通错误；因此 `_http_exchange/_pool_json` 只做状态码/响应体分类，认证头与
route_pin._request 完全同源，不是并行的数据面。

与设计稿 §2 手写签名的两处细化（均有实证依据，以本模块为准）：
- fetch_ledger* 返回 (rows, truncated)：对齐 spend_watch.fetch_rows 的 tuple 契约
  （2026-11-14 集成断裂事故教训：改公共签名必须给调用方完整形态），MAX_PAGES
  哨兵禁静默丢弃。
- NormRow 增 row_id：B 反方定案的 id-watermark 排空需要行级游标（不依赖墙钟窗）。

行型口径（与 spend_watch.summarize 严格一致）：type 2=扣费行（billed_usd=quota/50万），
type 5=失败台账（不计扣费，flags 含 fail），其余（type 1 充值/账户事件）不计用量。
"""

from __future__ import annotations

import datetime
import email.utils
import json
import math
import time
import urllib.error
import urllib.parse
import urllib.request
from dataclasses import dataclass, field
from typing import Mapping, Protocol, runtime_checkable

from . import a6api_http
from . import cache_hit_rate
from . import pool_preview

# 交叉不变量噪声地板（B 反方定案）：~$0.002（1000 raw）以下的偏差不评判。
NOISE_FLOOR_USD = 0.002

# ---- 写面硬门（2026-11-14 BreakerReview 1/2/4） ----

# E2 可写参数白名单：config 面（CONFIG_FIELDS = desired_config 的配置子集，排除
# token_id/model_name 这类归属字段——它们由 _resolve_sub/desired_config 填，不得经
# params 覆盖）。未知键一律拒写，禁静默扩展写面。
WRITABLE_PARAM_FIELDS = frozenset(a6api_http.CONFIG_FIELDS)
# 上限类字段（收紧,即更严）：数值上更严 = min_cache 地板抬高 / max_ratio 收带压低。
# 语义方向表（以 desired_config 键集中定义，新字段在此显式登记，缺省=拒放松不适用）。
TIGHTEN_HIGHER_IS_STRICTER = frozenset({"min_cache_hit_rate_bps"})
TIGHTEN_LOWER_IS_STRICTER = frozenset({"max_ratio", "min_ratio"})


def readback_defect(sub: object, want_sub_id: int) -> str | None:
    """写后读回数据完整性校验：残缺数据禁算 pin/drift 当成功。返回缺陷描述或 None。"""
    if not isinstance(sub, dict):
        return f"读回非 dict（{type(sub).__name__}）"
    sid = sub.get("id")
    if isinstance(sid, bool) or not isinstance(sid, int):
        return f"读回缺 id/非整数: {sid!r}"
    if sid != want_sub_id:
        return f"读回 id 不符: 期望 {want_sub_id}，得到 {sid}"
    if not isinstance(sub.get("channels"), list):
        return f"读回 channels 字段缺失或非 list: {sub.get('channels')!r}"
    return None


def _as_number(value: object) -> float | None:
    """数值化（bool 不算数；字符串数字允许——面板 max_ratio 是 "0.1" 形态）。"""
    if isinstance(value, bool) or value is None:
        return None
    if isinstance(value, (int, float)):
        return float(value)
    if isinstance(value, str):
        try:
            return float(value)
        except ValueError:
            return None
    return None


def tightening_violations(live: dict, params: dict) -> list[tuple[str, object, object]]:
    """E2 收紧断言：params 试图放松 live 已更严的上限类字段 → 违规清单。

    返回 [(field, live_value, param_value)]；空列表=合规（收紧/等同/无关字段）。
    语义方向：TIGHTEN_HIGHER_IS_STRICTER 字段 live>param 即放松；
    TIGHTEN_LOWER_IS_STRICTER 字段 live<param 即放松。"""
    out: list[tuple[str, object, object]] = []
    for field, new in params.items():
        if field not in TIGHTEN_HIGHER_IS_STRICTER and field not in TIGHTEN_LOWER_IS_STRICTER:
            continue
        if field not in live:
            continue  # live 未暴露该字段 → 无从判定「放松」，交由读回断言兜底
        cur = _as_number(live.get(field))
        want = _as_number(new)
        if cur is None or want is None:
            continue
        if field in TIGHTEN_HIGHER_IS_STRICTER and want < cur:
            out.append((field, live.get(field), new))
        elif field in TIGHTEN_LOWER_IS_STRICTER and want > cur:
            out.append((field, live.get(field), new))
    return out


class CapabilityUnavailable(RuntimeError):
    """站方能力未过毕业门（caps=False）：显式报错，禁静默降级成 no-op。"""


class MonitorDataError(RuntimeError):
    """数据面字段缺失/非数字：显式报错（余额取不到 ≠ 余额为零，禁回落 0）。"""


class ReadbackError(RuntimeError):
    """归属解析失败（sub 命中≠1）：写面目标不明确时停手，禁猜目标。"""


# ---- 归一化视图 ----


@dataclass(frozen=True)
class SettledPrices:
    """结算单价（micros/1M tokens）；站方未暴露的分量=None，不编造。"""

    input: int | None = None
    output: int | None = None
    cache_read: int | None = None
    cache_write: int | None = None


@dataclass(frozen=True)
class NormRow:
    """账面行归一（UTC 进 UTC 出）。flags ∈ {402, debt, fail}；content 摘录 ≤200 字。"""

    row_id: int
    created_at: int
    model: str
    channel: int
    tokens_in: int
    tokens_cached: int
    tokens_out: int
    billed_usd: float
    settled_prices: SettledPrices
    flags: tuple[str, ...] = ()
    content: str = ""


@dataclass(frozen=True)
class BalanceView:
    """余额视图。source 记证据语义（user.quota=余额；stat.quota=累计消费，禁用）。"""

    raw_quota: int | float
    usd: float
    at: float
    source: str


@dataclass(frozen=True)
class ChannelView:
    """市场渠道快照（仅活跃模型调用——lazy 纪律）。未暴露字段=None。"""

    channel_id: int
    input_micros: int | None = None
    cache_write_micros: int | None = None
    cache_hit_bps: int | None = None
    success_rate_bps: int | None = None


@dataclass(frozen=True)
class AdapterCaps:
    """站方能力面。True=已过「可验证+可读回+拒绝边缘确认」验收，操作面已实现。"""

    pool_params: bool = False
    switch_channel: bool = False
    station_block: bool = False
    probe_identity: bool = False


@dataclass(frozen=True)
class Readback:
    """plan→apply→GET 读回断言结果（与 route_pin.apply_model 形态一致）。"""

    ok: bool
    steps: tuple[str, ...] = ()
    error: str | None = None
    observed: dict = field(default_factory=dict)


@runtime_checkable
class BillingAdapter(Protocol):
    caps: AdapterCaps
    min_poll_interval_s: int

    # —— 数据面 ——
    def fetch_ledger_tail(self, since_min: int) -> tuple[list[NormRow], bool]: ...
    def fetch_ledger(self, since_day: int) -> tuple[list[NormRow], bool]: ...
    def fetch_balance(self) -> BalanceView: ...
    def fetch_market(self, model: str) -> list[ChannelView]: ...
    def probe_model_identity(self, channel: int) -> dict | None: ...

    # —— 站方操作面（plan→apply→GET 读回断言；E2/E3/E4 执行闸在调用方）——
    def set_pool_params(self, model: str, params: dict) -> Readback: ...
    def switch_channel(self, model: str, channel: int, on: bool) -> Readback: ...
    def station_block(self, model: str, on: bool) -> Readback: ...


@runtime_checkable
class ManualPoolProtocol(Protocol):
    """手动/混合自管路由池操作协议（跨模块与开源适配层稳定契约）。

    约束成员增删、版本保护整体配置写与 marketplace pin 审计/清理的统一接口：
    - `read_pool`：读回含 `config_version`/`switches`/`members`/`auto_channels_raw` 的视图；
    - `write_config`：带 `expected_config_version` 整体替换，409 版本冲突抛 `ConfigVersionConflict`；
    - `add_member` / `remove_member`：增量维护单个成员并写后 GET 读回断言；
    - `audit_pins` / `unpin`：独立于池成员的 marketplace 固定记录审计与幂等取消。
    """

    def read_pool(self, model: str) -> dict: ...
    def write_config(
        self,
        model: str,
        *,
        switches: Mapping[str, object],
        expected_config_version: int | None = None,
        priorities: Mapping[int, int] | None = None,
    ) -> Readback: ...
    def add_member(self, model: str, channel_id: int) -> Readback: ...
    def remove_member(self, model: str, channel_id: int) -> Readback: ...
    def audit_pins(self, model: str | None = None, token_id: int | None = None) -> list[dict]: ...
    def unpin(self, pin: Mapping[str, object]) -> Readback: ...


# 402 价格保护签名（站方「固定路线因价格变化而暂停」）：与欠费不同类，禁止当资金事故。
PRICE_GUARD_SIGNATURES = a6api_http.PRICE_GUARD_SIGNATURES

# ---- 纯函数面 ----


def _opt_int(value: object) -> int | None:
    return value if isinstance(value, int) and not isinstance(value, bool) else None


def norm_row(row: dict) -> NormRow:
    """a6api 原始账面行 → NormRow（字段语义与 spend_watch.summarize 严格一致）。"""
    other = a6api_http.parse_other(row)
    content = str(row.get("content") or "")
    flags: list[str] = []
    if int(row.get("type") or 0) == 5:
        flags.append("fail")
    if a6api_http.DEBT_MARKER in content:
        flags.append("debt")
    if any(sig in content for sig in a6api_http.PRICE_GUARD_SIGNATURES):
        flags.append("402")
    return NormRow(
        row_id=int(row.get("id") or 0),
        created_at=int(row.get("created_at") or 0),
        model=str(row.get("model_name") or ""),
        channel=int(row.get("channel") or 0),
        tokens_in=int(row.get("prompt_tokens") or 0),
        tokens_cached=int(other.get("cache_tokens") or 0),
        tokens_out=int(row.get("completion_tokens") or 0),
        billed_usd=a6api_http.usd_charge(row.get("quota")) if int(row.get("type") or 0) == 2 else 0.0,
        settled_prices=SettledPrices(
            input=_opt_int(other.get("marketplace_price_input_micros")),
            cache_write=_opt_int(other.get("marketplace_price_cache_write_1h_micros")),
        ),
        flags=tuple(flags),
        content=content[:200],
    )


def cross_check_balance(
    prev_usd: float,
    cur_usd: float,
    wallet_charges_usd: float,
    recharge_usd: float = 0.0,
) -> dict:
    """运行时交叉不变量（校准测试③）：Δ余额 == −Σ扣费 + Σ充值（同单位 USD）。

    仅作调查提示——退款/结算调整可使余额回升，返回 verdict 只有 ok|suspect 两态，
    永不输出「死机/造假」结论（B/C 裁定口径）。噪声地板 NOISE_FLOOR_USD 以下不评判。
    """
    expected = prev_usd - wallet_charges_usd + recharge_usd
    deviation = abs(cur_usd - expected)
    return {
        "verdict": "ok" if deviation <= NOISE_FLOOR_USD else "suspect",
        "expected": round(expected, 6),
        "observed": cur_usd,
        "deviation": round(deviation, 6),
    }


# ---- 统一成本守卫（设计稿 §3，lazy 口径） ----

# eff_cost 统一判据：实付 USD 每 1M prompt tokens（含缓存效应）——缓存、listing 价、
# 写价陷阱、坍缩、假模型都是同一个数字的成因分流（reason 区分）。


def eff_cost_micros(billed_usd: float, prompt_tokens: int) -> float | None:
    """实付 USD/1M prompt tokens，micros 口径（1 USD = 1e6 micros）。"""
    if prompt_tokens <= 0:
        return None
    return billed_usd * 1e12 / prompt_tokens


def price_basis(rows: list[NormRow]) -> str:
    """分量对价硬门（B 反方定案）：Σ分量 vs billed 残差 ≤1% 才允许「输入侧计价」口径。

    分量价缺失（a6api 实证只暴露 input/cache_write_1h）或残差超限 → full_billed
    （全额计价、out 污染注明），不编造单价结论。残差方向 fail-safe：漏计 cache 写
    分量只会把残差推高 → 门失败回退全额，不会误放行。
    """
    billable = [r for r in rows if r.billed_usd > 0]
    if not billable:
        return "full_billed"
    for r in billable:
        sp = r.settled_prices
        if None in (sp.input, sp.output, sp.cache_read):
            return "full_billed"
        expected = (r.tokens_in * sp.input + r.tokens_out * sp.output
                    + r.tokens_cached * sp.cache_read) / 1e6
        if abs(expected - r.billed_usd) / r.billed_usd > 0.01:
            return "full_billed"
    return "decomposed_input"


def load_contract_anchor(models_yml: str, provider: str = "A6API") -> dict[str, int | None]:
    """models.yml 合同价锚（§1 合同层）：provider.models[].id → input micros/1M。

    严格 id 精确匹配（禁模糊匹配——错锚比没有锚更危险）；cost.input 缺失/非数字
    显式 None（缺锚是数据状态，不是零价）。
    """
    from pathlib import Path as _Path

    from scripts.libs import yaml_compat

    data = yaml_compat.safe_load(_Path(models_yml).read_text(encoding="utf-8"))
    models = (((data or {}).get("providers") or {}).get(provider) or {}).get("models") or []
    anchor: dict[str, int | None] = {}
    for m in models:
        if not isinstance(m, dict) or not m.get("id"):
            continue
        inp = (m.get("cost") or {}).get("input")
        anchor[str(m["id"])] = (
            round(inp * 1_000_000)
            if isinstance(inp, (int, float)) and not isinstance(inp, bool)
            else None
        )
    return anchor


def unified_cost_alerts(
    rows: list[NormRow],
    market_by_model: dict[str, list[ChannelView]],
    contract_anchor_micros: dict[str, int | None],
    *,
    active_since_ts: int | None = None,
    ratio_channel: float = 3.0,
    ratio_blended: float = 2.5,
    min_reqs: int = 10,
) -> list[dict]:
    """统一成本守卫（§3）：cost:model:channel / cost:model / cost:block:model。

    active_since_ts：lazy 门（用户裁定「只检测最近几分钟在用的模型」）——只查该
    时刻后仍有流量的模型；None=全量（预算族/人工校准用）。预算族烧速/余额永不
    lazy（§3.5），在 spend_watch 全量档跑。
    比价双基准（市场地板 + models.yml 合同绝对锚）；双基准全缺=不判（宁缺勿滥）。
    """
    alerts: list[dict] = []
    by_model: dict[str, list[NormRow]] = {}
    for r in rows:
        by_model.setdefault(r.model, []).append(r)
    if active_since_ts is not None:
        by_model = {
            m: rs for m, rs in by_model.items()
            if any(r.created_at >= active_since_ts for r in rs)
        }
    for model, rs in sorted(by_model.items()):
        # 事件口径：402 价格保护 / 欠费 → cost:block:model
        blocked = sorted({f for r in rs for f in r.flags if f in ("402", "debt")})
        if blocked:
            alerts.append({
                "kind": "cost", "key": f"cost:block:{model}", "reason": "+".join(blocked),
                "msg": f"{model} 触发阻断级事件（{'+'.join(blocked)}）：价格保护签名/欠费行在窗内",
            })
        billable = [r for r in rs if r.billed_usd > 0]
        basis = price_basis(billable)
        basis_note = "输入侧计价" if basis == "decomposed_input" else "全额 billed（out 污染未剔）"
        # 渠道级：eff_cost vs 池内地板
        by_ch: dict[int, list[NormRow]] = {}
        for r in billable:
            by_ch.setdefault(r.channel, []).append(r)
        effs: dict[int, float] = {}
        for ch, crs in by_ch.items():
            if len(crs) < min_reqs:
                continue
            prompt = sum(r.tokens_in for r in crs)
            if basis == "decomposed_input":
                eff = sum((r.settled_prices.input or 0) * r.tokens_in for r in crs) / max(prompt, 1)
            else:
                eff = eff_cost_micros(sum(r.billed_usd for r in crs), prompt)
            if eff is not None and eff > 0:
                effs[ch] = eff
        if effs:
            floor = min(effs.values())
            for ch, eff in sorted(effs.items()):
                if eff > ratio_channel * floor:
                    alerts.append({
                        "kind": "cost", "key": f"cost:{model}:{ch}",
                        "reason": f"channel_eff_x{eff / floor:.1f}",
                        "msg": (f"{model} 渠道 #{ch} eff_cost ${eff / 1e6:.4f}/1M prompt "
                                f"≥ {ratio_channel}× 池内地板 ${floor / 1e6:.4f}（{basis_note}）"),
                    })
        # 模型级：blended vs 双基准（市场地板 + 合同绝对锚）
        prompt = sum(r.tokens_in for r in billable)
        if len(billable) >= min_reqs and prompt > 0:
            blended = (
                sum((r.settled_prices.input or 0) * r.tokens_in for r in billable) / prompt
                if basis == "decomposed_input"
                else eff_cost_micros(sum(r.billed_usd for r in billable), prompt)
            )
            anchor = contract_anchor_micros.get(model)
            healthy = [
                v.input_micros for v in (market_by_model.get(model) or [])
                if (v.success_rate_bps or 0) >= a6api_http.HEALTHY_SUCCESS_BPS
                and v.input_micros is not None
            ]
            market_floor = None
            if healthy:
                # 价格下限 sanity（B 反方定案；p5×0.3 小池退化为 min 恒通过，2026-11-14
                # live 误报实锤后改为 0.3×池中位数）：低于池主体 3.3× 的挂牌价=可疑假价/
                # 引流价，不收带、不作基准——否则异常低价地板把含缓存的正常 blended 推成
                # 「超标」误报（实测 $0.0002/1M 假价地板 vs 正常 $0.0013/1M blended）。
                ps = sorted(healthy)
                lower = 0.3 * ps[len(ps) // 2]
                believed = [p for p in healthy if p >= lower]
                market_floor = min(believed) if believed else None
            legs: list[str] = []
            if anchor and blended >= ratio_blended * anchor:
                legs.append(f"合同锚 ${anchor / 1e6:.4f}")
            if market_floor and blended >= ratio_blended * market_floor:
                legs.append(f"市场地板 ${market_floor / 1e6:.4f}")
            if legs:
                missing = "" if anchor else "（合同锚缺失，仅市场基准）" if market_floor else ""
                alerts.append({
                    "kind": "cost", "key": f"cost:{model}",
                    "reason": "blended_high",
                    "msg": (f"{model} blended eff_cost ${blended / 1e6:.4f}/1M prompt "
                            f"≥ {ratio_blended}× {' & '.join(legs)}{missing}（{basis_note}）"),
                })
    return alerts


def channel_view(item: dict) -> ChannelView:
    """市场行 → ChannelView（未暴露字段=None，不编造）。

    cache_write 字段名以市场快照实测为准（cache_write_price_micros，2026-11-14
    a6api.channels.json 键面核对）；兼容旧别名 cache_write_1h_micros。
    """
    return ChannelView(
        channel_id=int(item.get("channel_id") or 0),
        input_micros=_opt_int(item.get("input_price_micros")),
        cache_write_micros=_opt_int(item.get("cache_write_price_micros"))
        or _opt_int(item.get("cache_write_1h_micros")),
        cache_hit_bps=_opt_int(item.get("cache_hit_rate_24h")),
        success_rate_bps=_opt_int(item.get("recent_success_rate")),
    )


# ---- A6API adapter（第一站样板） ----


class A6ApiAdapter:
    """A6API（New-API 面板）adapter。

    caps 口径（2026-11-14 证据）：pool_params/switch_channel 有 route_pin
    plan→apply→读回面即 True；station_block 未过 E4 毕业门（平台可验证+读回+
    拒绝边缘确认）→ False；probe_identity 指纹腿未接线 → False。
    """

    caps = AdapterCaps(
        pool_params=True,
        switch_channel=True,
        station_block=False,
        probe_identity=False,
    )
    min_poll_interval_s = 60  # 站方限速预算：tail 轮询下限（市场 fetch 的 5-15min TTL 另行）

    def __init__(
        self,
        base: str = a6api_http.DEFAULT_BASE,
        sess: str | None = None,
        uid: str | None = None,
        token_name: str = a6api_http.DEFAULT_TOKEN_NAME,
        *,
        console_token: str = "",
        model_token: str = "",
    ) -> None:
        if sess is None or uid is None:
            auth = a6api_http.require_account_credentials()
            sess = auth.session
            uid = auth.uid
            if not console_token:
                console_token = auth.token
            if not model_token:
                model_token = auth.model_token
        self._base = base
        self._sess = sess
        self._uid = uid
        self._console_token = console_token or ""
        self._model_token = model_token or ""
        self._token_name = token_name
        self._tid: int | None = None
        self._sub_id_cache: dict[str, int] = {}

    def _http_get(self, url: str, sess: str, uid: str) -> dict:
        if self._console_token and not sess:
            return a6api_http._get(url, "", uid, console_token=self._console_token)
        return a6api_http._get(url, sess, uid)

    def prime_sub_ids(self, subs: Sequence[Mapping[str, Any]]) -> None:
        """用本轮已拉取的订阅列表预热 `model -> 唯一 sub_id` 映射，避免重复拉全量列表。

        只缓存命中恰好 1 条的模型（重复订阅仍交由 `_resolve_sub` 触发归属失败）；
        绝不缓存订阅内容或成员，每次 `read_pool` 仍实时拉取 `/api/subscriptions/{sub_id}`。
        """
        counts: dict[str, list[int]] = {}
        for sub in subs or ():
            if not isinstance(sub, Mapping):
                continue
            name = sub.get("model_name")
            sid = sub.get("id")
            if isinstance(name, str) and name and _positive_int(sid):
                counts.setdefault(name, []).append(int(sid))
        for name, ids in counts.items():
            if len(ids) == 1:
                self._sub_id_cache[name] = ids[0]

    # —— 数据面 ——

    def fetch_ledger_tail(self, since_min: int) -> tuple[list[NormRow], bool]:
        """lazy 巡检用（分钟窗）。消费方按 row_id watermark 排空，勿只依赖窗边界。"""
        since_ts = int(time.time()) - since_min * 60
        return self._fetch_norm(since_ts)

    def fetch_ledger(self, since_day: int = 0) -> tuple[list[NormRow], bool]:
        """预算族用（自然日全量，永不 lazy）。since_day=0 表示当日起。"""
        now = datetime.datetime.now().astimezone()
        day_start = int(now.replace(hour=0, minute=0, second=0, microsecond=0).timestamp())
        return self._fetch_norm(day_start - since_day * 86400)

    def _fetch_norm(self, since_ts: int) -> tuple[list[NormRow], bool]:
        rows, truncated = a6api_http.fetch_rows(self._base, self._sess, self._uid, since_ts)
        return [norm_row(r) for r in rows], truncated

    def fetch_balance(self) -> BalanceView:
        """余额真源=/api/user/self 的 quota（stat.quota=累计消费，禁用——2026-11-14 实锤）。"""
        data = a6api_http.api_get(self._base, "/api/user/self", self._sess, self._uid).get("data") or {}
        quota = data.get("quota")
        if isinstance(quota, bool) or not isinstance(quota, (int, float)):
            raise MonitorDataError(f"余额字段缺失/非数字: {quota!r}（禁回落 0 伪造余额）")
        return BalanceView(
            raw_quota=quota,
            usd=a6api_http.usd_balance(quota),
            at=time.time(),
            source="/api/user/self.quota（余额字段；/api/log/self/stat.quota=累计消费，禁用）",
        )

    def fetch_market(self, model: str) -> list[ChannelView]:
        return [
            channel_view(r) for r in a6api_http.fetch_model_market(self._base, self._sess, self._uid, model)
            if isinstance(r, dict)
        ]

    def probe_model_identity(self, channel: int) -> dict | None:
        """指纹腿未接线（caps.probe_identity=False）：显式 None=无身份证据。"""
        return None

    # —— 站方操作面（plan→apply→GET 读回断言；执行闸/审批在调用方）——

    def _token_id(self) -> int:
        if self._tid is None:
            if self._console_token or self._model_token:
                self._tid = a6api_http.find_token_id(
                    self._base,
                    self._sess,
                    self._uid,
                    self._token_name,
                    console_token=self._console_token,
                    model_token=self._model_token,
                )
            else:
                self._tid = a6api_http.find_token_id(self._base, self._sess, self._uid, self._token_name)
        return self._tid

    def _resolve_sub(self, model: str) -> dict:
        """(token, model) → 唯一 live subscription dict（归属断言：命中≠1 停手，
        禁猜写面目标）。返回 dict 兼作 set_pool_params 的 live 配置底座。"""
        if self._console_token and not self._sess:
            subs = a6api_http.fetch_subscriptions(
                self._base, self._sess, self._uid, self._token_id(), getter=self._http_get
            )
        else:
            subs = a6api_http.fetch_subscriptions(self._base, self._sess, self._uid, self._token_id())
        mine = [s for s in subs if isinstance(s, dict) and s.get("model_name") == model]
        if len(mine) != 1:
            raise ReadbackError(f"subscription 归属解析失败: model={model!r} 命中 {len(mine)} 个 sub")
        return mine[0]

    def set_pool_params(self, model: str, params: dict) -> Readback:
        """E2（2026-11-23 迁移）：委托 write_config，停用旧合并式 PUT /api/subscriptions/{id}。

        旧实现以 desired_config 合并 live 字段后整订阅 PUT：既覆盖成员、也不带
        expected_config_version（会抹掉并发写）。现在一律走官方
        PUT /api/subscriptions/{id}/config 契约：完整成员 + 优先级 + caps + 版本。

        阈值写面只对普通自动池开放（``pool_preview.pool_mode == "auto"``）：
        ``min_ratio`` / ``max_ratio`` / ``min_cache_hit_rate_bps`` 在显式手动池、
        极严门（auto=true + 仓库钉死的严格签名）或未知门槛下一律显式拒绝——阈值由
        成员决策持有，旧自动池调参面退出。普通 auto 模式仍保留 E2 收紧断言与零写。
        """
        if not self.caps.pool_params:
            raise CapabilityUnavailable("pool_params")
        steps: list[str] = []
        unknown = sorted(k for k in params if k not in WRITABLE_PARAM_FIELDS)
        if unknown:
            return Readback(
                ok=False, steps=tuple(steps),
                error=f"未知参数: {unknown}（白名单: {sorted(WRITABLE_PARAM_FIELDS)}）")
        if "ratio_currency" in params:
            return Readback(
                ok=False, steps=tuple(steps),
                error="ratio_currency 由 live 保留，不在池开关面（write_config 六开关）")
        try:
            live = self.read_pool(model)
        except (ManualPoolApiError, ReadbackError, a6api_http.ApiError) as exc:
            return _api_error_readback(steps, exc)
        if live.get("member_defects"):
            return Readback(
                ok=False, steps=tuple(steps),
                error=(f"成员身份不可判定，停止 config 写: {live['member_defects'][:5]}"))
        switches = live["switches"]
        mode = live.get("pool_mode") or "unknown"
        auto_fields = sorted(
            k for k in params
            if k in ("min_ratio", "max_ratio", "min_cache_hit_rate_bps"))
        if auto_fields:
            if _strict_gate_signature(switches):
                return Readback(
                    ok=False, steps=tuple(steps),
                    error=f"极严门不按普通自动池调整阈值: {auto_fields}"
                          "（阈值由成员决策持有；只接受仓库钉死的严格签名）")
            if mode == "manual":
                return Readback(
                    ok=False, steps=tuple(steps),
                    error=f"手动池模式不调整自动池阈值: {auto_fields}"
                          "（阈值由成员决策持有，auto_pool_enabled=False）")
            if mode != "auto":
                return Readback(
                    ok=False, steps=tuple(steps),
                    error=f"池模式未知/非 auto 不调整自动池阈值: {auto_fields}"
                          f"（pool_mode={mode}；门槛现值不可读时只报告不写平台）")
        elif mode == "unknown":
            steps.append(f"pool_mode=unknown（门槛现值不可读）：本轮只写出显式开关")
        relax = tightening_violations(switches, params)
        if relax:
            steps.append(f"live sub={live['sub_id']}: 禁放松断言命中 {relax}")
            return Readback(
                ok=False, steps=tuple(steps),
                error=f"拒绝放松参数: {relax}（live 已更严，E2 只许收紧）")
        if all(_switch_same(k, params[k], switches.get(k)) for k in params):
            steps.append(f"sub={live['sub_id']}: 目标与 live 无差异，零写")
            return Readback(ok=True, steps=tuple(steps),
                            observed={"sub_id": live["sub_id"], "switches": switches})
        expected = live.get("config_version")
        if isinstance(expected, bool) or not isinstance(expected, int) or expected < 1:
            return Readback(
                ok=False, steps=tuple(steps),
                error="读回缺 config_version（整数 >= 1），/config 写面禁写")
        result = self.write_config(
            model, switches=params, expected_config_version=expected)
        return Readback(
            ok=result.ok, steps=tuple(steps) + result.steps,
            error=result.error, observed=result.observed)

    def switch_channel(self, model: str, channel: int, on: bool) -> Readback:
        """E3：**池成员**增/删（PATCH/DELETE /api/subscriptions/{sub}/channels），
        不是 marketplace pin。

        成员 = 订阅 channels 中 removed_at==0 的项；历史 removed_at 记录不算成员。
        写后 GET 读回断言成员加入/移除（读回缺 channels → 数据不完整失败，禁拿
        「空集合」假成功）。
        """
        if not self.caps.switch_channel:
            raise CapabilityUnavailable("switch_channel")
        return self.add_member(model, channel) if on else self.remove_member(model, channel)

    # —— 手动路由池成员写面（2026-11-23 A6API_MANUAL_ROUTE_PLAN；跨切片契约）——

    def _pool_request(self, method: str, url: str, body: dict | None = None) -> dict:
        """手动池 HTTP：与 route_pin._request 同认证头，但保留 HTTP 状态码与响应体
        分类——动作类端点成功响应可能没有 data（unpin），/config 用 409 表达版本冲突。"""
        if self._console_token and not self._sess:
            return _pool_json(method, url, "", self._uid, body, console_token=self._console_token)
        return _pool_json(method, url, self._sess, self._uid, body)

    def _fetch_sub(self, sub_id: int) -> dict:
        url = f"{self._base}/api/subscriptions/{sub_id}"
        try:
            if self._console_token and not self._sess:
                return a6api_http.fetch_subscription(
                    self._base, self._sess, self._uid, sub_id, getter=self._http_get
                )
            return a6api_http.fetch_subscription(self._base, self._sess, self._uid, sub_id)
        except a6api_http.ApiError as exc:
            raise ManualPoolApiError(str(exc), method="GET", url=url) from exc

    def read_pool(self, model: str) -> dict:
        """读目标令牌 + 模型的手动路由池（GET /api/subscriptions/{sub_id} 权威读）。

        返回 ``{sub_id, config_version, switches, switches_missing, pool_mode,
        members, member_defects, member_notes, priority_defects, channels_raw,
        caps, ratio_currency, health_status, model_name}``（跨切片契约键全部在列）。
        ``switches`` 固定六项：sort_strategy / auto_pool_enabled / min_ratio /
        max_ratio / min_cache_hit_rate_bps / fallback_enabled；``switches_missing``
        是本次 GET 没给出的项（整体替换禁止用默认值顶替）。
        ``pool_mode`` 来自 ``pool_preview.pool_mode``（manual/auto/unknown）：
        auto=true 但门槛是严格签名时返回 manual，unknown 只报告不写。
        ``members`` 只含 ``removed_at == 0`` 的当前成员，身份与优先级全部复用
        ``pool_preview.manual_members``（唯一真源），每项含 channel_id /
        removed_at / route_effective / priority / priority_field / raw。
        ``member_defects`` 非空 = 成员身份不可判定（removed_at 缺失/不可解析等），
        破坏性写面必须停手；``priority_defects`` 非空 = 优先级不可回传、整体替换
        会静默清掉；``member_notes`` 是不阻断判读的观察。
        """
        cached_sid = self._sub_id_cache.get(model)
        if cached_sid is not None:
            sub_id = cached_sid
        else:
            live = self._resolve_sub(model)  # 归属断言：命中 != 1 停手，禁猜写面目标
            sub_id = int(live["id"])
        return _pool_view(self._fetch_sub(sub_id), expected_id=sub_id)

    def _member_readback(self, sub_id: int, channel_id: int, *, want: bool,
                         steps: list[str]) -> Readback:
        url = f"{self._base}/api/subscriptions/{sub_id}"
        try:
            view = _pool_view(self._fetch_sub(sub_id), expected_id=sub_id)
        except (ManualPoolApiError, ReadbackError, a6api_http.ApiError) as exc:
            return _api_error_readback(steps, exc)
        if view.get("member_defects"):
            return Readback(
                ok=False, steps=tuple(steps),
                error=(f"读回成员身份不可判定，停止破坏性写: "
                       f"{view['member_defects'][:5]}（GET {url}）"))
        ids = [m["channel_id"] for m in view["members"]]
        if want and channel_id not in ids:
            return Readback(
                ok=False, steps=tuple(steps),
                error=(f"读回成员不一致: {channel_id} 未加入"
                       f"（GET {url} -> {_json_snippet(view)}）"))
        if not want and channel_id in ids:
            return Readback(
                ok=False, steps=tuple(steps),
                error=(f"读回成员不一致: {channel_id} 仍在集合"
                       f"（GET {url} -> {_json_snippet(view)}）"))
        route_effective = next(
            (m["route_effective"] for m in view["members"] if m["channel_id"] == channel_id),
            None)
        steps.append(f"verified: members={sorted(ids)}")
        return Readback(
            ok=True, steps=tuple(steps),
            observed={"sub_id": sub_id, "members": sorted(ids),
                      "route_effective": route_effective,
                      "config_version": view["config_version"]})

    def create_pool(self, body: Mapping[str, Any]) -> dict:
        """POST /api/subscriptions（创建手动路由池）。

        走 `_pool_json` 的结构化分类：409 的 ``subscription_duplicate_token_model``
        保留在 ``ManualPoolApiError.status/code`` 上，调用方据此幂等收养已存在订阅，
        不误判为失败。成功响应原样返回（含 data.id）。
        """
        return self._pool_request("POST", f"{self._base}/api/subscriptions", dict(body))

    def add_member(self, model: str, channel_id: int) -> Readback:
        """PATCH /api/subscriptions/{sub}/channels 添加池成员；写后 GET 断言存在。

        重复添加已有成员是平台 no-op；成功响应缺 data 不判失败，以 GET 读回为准。
        写响应 4xx/网络错误直接带出实际 URL 与响应体前 200 字符。
        """
        steps: list[str] = []
        if not _positive_int(channel_id):
            return Readback(ok=False, steps=tuple(steps),
                            error=f"channel_id 必须是正整数: {channel_id!r}")
        try:
            pool = self.read_pool(model)
            if pool.get("member_defects"):
                return Readback(
                    ok=False, steps=tuple(steps),
                    error=(f"成员身份不可判定，停止成员写: "
                           f"{pool['member_defects'][:5]}"))
            sub_id = pool["sub_id"]
            url = f"{self._base}/api/subscriptions/{sub_id}/channels"
            resp = self._pool_request("PATCH", url, {"channel_id": channel_id})
        except (ManualPoolApiError, ReadbackError, a6api_http.ApiError) as exc:
            # 成员端点没有文档化的版本冲突：任何 409 都是明确失败（带 URL/状态/code），
            # 不抛 ConfigVersionConflict，免得调用方误当「重读重放」信号。
            return _api_error_readback(steps, exc)
        steps.append(f"PATCH {url} channel={channel_id}")
        if "data" not in resp:
            steps.append("写响应缺 data：以 GET 读回为准")
        return self._member_readback(sub_id, channel_id, want=True, steps=steps)

    def remove_member(self, model: str, channel_id: int) -> Readback:
        """DELETE /api/subscriptions/{sub}/channels/{cid} 移除池成员；写后 GET 断言消失。

        只影响本订阅，不等于封禁：该渠道下次重新合格可正常再入池。
        """
        steps: list[str] = []
        if not _positive_int(channel_id):
            return Readback(ok=False, steps=tuple(steps),
                            error=f"channel_id 必须是正整数: {channel_id!r}")
        try:
            pool = self.read_pool(model)
            if pool.get("member_defects"):
                return Readback(
                    ok=False, steps=tuple(steps),
                    error=(f"成员身份不可判定，停止成员写: "
                           f"{pool['member_defects'][:5]}"))
            sub_id = pool["sub_id"]
            url = f"{self._base}/api/subscriptions/{sub_id}/channels/{channel_id}"
            resp = self._pool_request("DELETE", url)
        except (ManualPoolApiError, ReadbackError, a6api_http.ApiError) as exc:
            return _api_error_readback(steps, exc)
        steps.append(f"DELETE {url} channel={channel_id}")
        if "data" not in resp:
            steps.append("写响应缺 data：以 GET 读回为准")
        return self._member_readback(sub_id, channel_id, want=False, steps=steps)

    def write_config(self, model: str, *, switches: Mapping[str, object],
                     expected_config_version: int,
                     allow_calibrated_strict: bool = False,
                     priorities: Mapping[int, int] | None = None) -> Readback:
        """整体替换路由池配置（官方 PUT /api/subscriptions/{id}/config）。

        正文契约（2026-11-23 官方文档「整体替换路由池配置」）：
        - ``expected_config_version`` 必填且 >= 1；只有写响应/读回确认版本 +1 才算
          成功。409 只在 code == ``subscription_config_version_conflict`` 时抛
          ``ConfigVersionConflict``（调用方重读重算，禁覆盖别人的修改、禁静默降级）；
          其它 409（含成员端点语义）是普通 ``ManualPoolApiError``，明确失败；
        - ``channels`` 必填：**本次读到的全部 removed_at==0 成员 + user_priority**
          （写进 channels[].priority）；``priorities`` 按统一综合分覆盖对应成员，
          未覆盖的成员保留原值；历史 removed_at 记录绝不回传，优先级不可回传时
          拒绝整体替换（见 ``priority_defects``）；
        - ``min_cache_hit_rate_bps`` 必填（null 也要出现，键缺失 = 拒绝）；
        - ``caps`` 必须回传，否则平台按「不限价」重置；
        - ``auto_pool_enabled=False`` 时 min_ratio/max_ratio 必须是空字符串（规则 05）；
        - 读回缺任何开关现值都拒绝写，**不垫默认值**（旧实现会静默写 price_asc /
          fallback=false / null 门槛）；
        - 阈值改写只对 ``pool_mode == "auto"`` 开放；极严门/手动/unknown 只接受
          仓库钉死的严格签名（``pool_preview.STRICT_GATE_*``）。
        成功返回含写后 GET 读回；六开关、成员/优先级、caps 全一致。
        """
        steps: list[str] = []
        if not _positive_int(expected_config_version):
            return Readback(ok=False, steps=tuple(steps),
                            error="expected_config_version 必须是 >= 1 的整数")
        if not isinstance(switches, Mapping):
            return Readback(ok=False, steps=tuple(steps), error="switches 必须是映射")
        unknown = sorted(k for k in switches if k not in POOL_SWITCH_FIELDS)
        if unknown:
            return Readback(
                ok=False, steps=tuple(steps),
                error=f"未知开关: {unknown}（白名单: {list(POOL_SWITCH_FIELDS)}）")
        try:
            live = self.read_pool(model)
        except (ManualPoolApiError, ReadbackError, a6api_http.ApiError) as exc:
            return _api_error_readback(steps, exc)
        if live.get("member_defects"):
            return Readback(
                ok=False, steps=tuple(steps),
                error=(f"成员身份不可判定，停止 config 写: {live['member_defects'][:5]}"))
        if live.get("priority_defects"):
            return Readback(
                ok=False, steps=tuple(steps),
                error=(f"成员优先级不可回传（整体替换会静默清掉），停止 config 写: "
                       f"{live['priority_defects'][:5]}"))
        if not isinstance(live.get("caps"), dict):
            return Readback(ok=False, steps=tuple(steps),
                            error="读回缺 caps 字段：无法保留价格上限，拒绝整体替换")
        if not _positive_int(live.get("config_version")):
            return Readback(ok=False, steps=tuple(steps),
                            error="读回缺 config_version（整数 >= 1），拒绝整体替换")
        body, problem = _config_body(
            live, switches, allow_calibrated_strict=allow_calibrated_strict,
            priorities=priorities)
        if problem is not None or body is None:
            return Readback(ok=False, steps=tuple(steps), error=problem or "config 正文组装失败")
        body["expected_config_version"] = expected_config_version
        auto = body["auto_pool_enabled"] is True
        bad = [k for k in ("min_ratio", "max_ratio")
               if k in switches and switches.get(k) not in ("", None)]
        if not auto and bad:
            return Readback(
                ok=False, steps=tuple(steps),
                error=f"auto_pool_enabled=false 时 {bad} 必须是空字符串（规则 05）")
        if not body["channels"] and not auto and body.get("fallback_enabled") is not True:
            return Readback(
                ok=False, steps=tuple(steps),
                error="channels 为空且自动池/兜底均关闭（规则 04 subscription_channel_required）")
        sub_id = live["sub_id"]
        base_url = f"{self._base}/api/subscriptions/{sub_id}"
        url = f"{base_url}/config"
        try:
            resp = self._pool_request("PUT", url, body)
        except ConfigVersionConflict:
            raise
        except ManualPoolApiError as exc:
            return _api_error_readback(steps, exc)
        steps.append(
            f"PUT {url} expected_config_version={expected_config_version} "
            f"channels={sorted(m['channel_id'] for m in body['channels'])} "
            f"switches={sorted(switches)}")
        data = resp.get("data")
        if not isinstance(data, dict):
            steps.append("写响应缺 data：以 GET 读回为准")
        else:
            got_version = data.get("config_version")
            if not (_positive_int(got_version) and got_version == expected_config_version + 1):
                return Readback(
                    ok=False, steps=tuple(steps),
                    error=(f"写响应版本未按文档 +1: expected={expected_config_version + 1}, "
                           f"got={got_version!r}（{url}）"))
        try:
            readback = _pool_view(self._fetch_sub(sub_id), expected_id=sub_id)
        except (ManualPoolApiError, ReadbackError, a6api_http.ApiError) as exc:
            return _api_error_readback(steps, exc)
        if readback.get("member_defects"):
            return Readback(
                ok=False, steps=tuple(steps),
                error=(f"写后读回成员身份不可判定: {readback['member_defects'][:5]}"
                       f"（GET {base_url} -> {_json_snippet(readback)}）"))
        drift = _config_readback_drift(body, readback, expected_config_version)
        if drift:
            return Readback(
                ok=False, steps=tuple(steps),
                error=(f"读回 config 不一致: {drift}"
                       f"（GET {base_url} -> {_json_snippet(readback)}）"))
        steps.append(
            f"verified: config_version={readback['config_version']} "
            f"members={sorted(m['channel_id'] for m in readback['members'])}")
        return Readback(
            ok=True, steps=tuple(steps),
            observed={"sub_id": sub_id,
                      "config_version": readback["config_version"],
                      "switches": readback["switches"],
                      "members": sorted(m["channel_id"] for m in readback["members"]),
                      "caps": readback.get("caps")})

    def audit_pins(self, model: str | None = None,
                   token_id: int | None = None) -> list[dict]:
        """GET /api/marketplace/pins（默认本令牌，可选模型）→ 原样记录列表。

        过滤：``token_id`` 必带（默认本令牌），``model`` 可选——pin 独立于
        channels，每 token+model 至多一条。迁移前用它列出遗留固定（仓库代码从未
        写过 marketplace pin）；日常成员管理只走 subscriptions channels。
        """
        tid = self._token_id() if token_id is None else token_id
        url = f"{self._base}/api/marketplace/pins?token_id={tid}"
        if model:
            url += "&model=" + urllib.parse.quote(model, safe="")
        payload = self._pool_request("GET", url)
        data = payload.get("data")
        if not isinstance(data, list):
            raise ManualPoolApiError(
                f"GET {url} -> 响应 data 非 list: {_json_snippet(payload)}",
                method="GET", url=url)
        return data

    def unpin(self, pin: Mapping[str, object]) -> Readback:
        """POST /api/marketplace/unpin（取消固定；与池成员移除是两件事）。

        正文 token_id / model_name / channel_id 三者必填；无对应固定也返回成功
        （幂等）。成功响应可能只有 success/message（没有 data），因此不能套用
        route_pin._request 的「必须含 data」判据；写后 GET pins 读回断言已消失。
        """
        steps: list[str] = []
        if not isinstance(pin, Mapping):
            return Readback(ok=False, steps=tuple(steps), error="pin 必须是映射")
        token_id = pin.get("token_id")
        if token_id is None:
            try:
                token_id = self._token_id()
            except (a6api_http.ApiError, LookupError, OSError) as exc:
                return Readback(ok=False, steps=tuple(steps),
                                error=f"pin 缺 token_id 且令牌发现失败: {exc}")
        model_name = pin.get("model_name")
        channel_id = pin.get("channel_id")
        missing = [k for k, v in (("model_name", model_name), ("channel_id", channel_id))
                   if v in (None, "")]
        if missing:
            return Readback(ok=False, steps=tuple(steps),
                            error=f"unpin 缺必填字段: {missing}")
        body = {"token_id": token_id, "model_name": model_name, "channel_id": channel_id}
        url = f"{self._base}/api/marketplace/unpin"
        try:
            self._pool_request("POST", url, body)
        except ManualPoolApiError as exc:
            return _api_error_readback(steps, exc)
        steps.append(f"POST {url} token={token_id} model={model_name} channel={channel_id}")
        try:
            pin_token = token_id if (
                isinstance(token_id, int) and not isinstance(token_id, bool)
                and token_id >= 1) else None
            remaining = self.audit_pins(model=str(model_name), token_id=pin_token)
        except (ManualPoolApiError, a6api_http.ApiError) as exc:
            steps.append("unpin 写后读回失败")
            return _api_error_readback(steps, exc)
        same = [
            row for row in remaining
            if isinstance(row, dict)
            and row.get("token_id") == token_id
            and row.get("model_name") == model_name
        ]
        if same:
            return Readback(
                ok=False, steps=tuple(steps),
                error=(f"读回 pin 仍在: {_json_snippet(same[:3])}"
                       f"（GET {self._base}/api/marketplace/pins?token_id={token_id}）"))
        steps.append("verified: pin 已取消（幂等：无对应固定时平台也返回成功）")
        return Readback(ok=True, steps=tuple(steps),
                        observed={"token_id": token_id, "model_name": model_name,
                                  "channel_id": channel_id})

    def station_block(self, model: str, on: bool) -> Readback:
        """E4：站方阻断未过毕业门（可验证+读回+拒绝边缘确认），能力闸显式拒绝。"""
        raise CapabilityUnavailable("station_block：E4 毕业门未过，实现随真实拒绝验收一并落地")


# ---- 手动路由池成员写面：HTTP 分类 / 读回（2026-11-23 官方契约） ----

#: 手动/自动池开关（跨切片契约六项）。read_pool.switches 与 write_config.switches 同源。
POOL_SWITCH_FIELDS = ("sort_strategy", "auto_pool_enabled", "min_ratio", "max_ratio",
                      "min_cache_hit_rate_bps", "fallback_enabled")
#: 官方 sort_strategy 四个取值（2026-11-23 文档「新建路由池」）。
SORT_STRATEGIES = ("price_asc", "latency_asc", "success_desc", "user_priority_desc")
#: 官方错误码表里**唯一**的 config 版本冲突 code（409）。其它 409（如
#: subscription_duplicate_token_model）不得归成版本冲突。
CONFIG_VERSION_CONFLICT_CODE = "subscription_config_version_conflict"


class ManualPoolApiError(RuntimeError):
    """手动池 HTTP 失败：消息固定带实际 URL 与响应体前 200 字符。"""

    def __init__(self, message: str, *, method: str | None = None, url: str | None = None,
                 status: int | None = None, body: str | None = None,
                 code: object = None, field: object = None,
                 retry_after_s: float | None = None) -> None:
        super().__init__(message)
        self.method = method
        self.url = url
        self.status = status
        self.body = body
        self.code = code
        self.field = field
        self.retry_after_s = retry_after_s


class ConfigVersionConflict(ManualPoolApiError):
    """PUT /config 的 409 ``subscription_config_version_conflict``（文档化 code）。

    这是「有人先写过」的显式信号：调用方必须重读、按最新状态重算或留待下轮，
    禁重放旧正文覆盖别人的修改，禁降级成部分写。分类只看 code：其它 409（含
    成员端点）是普通 ``ManualPoolApiError``，不得被当成版本冲突重放。
    """


def _positive_int(value: object) -> bool:
    return isinstance(value, int) and not isinstance(value, bool) and value >= 1


def _cache_bps_ok(value: object) -> bool:
    return value is None or (
        isinstance(value, int) and not isinstance(value, bool) and value >= 0)


def _priority_ok(value: object) -> bool:
    return value is None or (
        isinstance(value, int) and not isinstance(value, bool) and 0 <= value <= 100)


def _ratio_text(value: object) -> str:
    """倍率正文值：字符串原样，数值转十进制字符串，None → ""（规则 05 的空串形态）。"""
    if value is None:
        return ""
    if isinstance(value, str):
        return value
    return str(value)


def _ratio_pair_error(min_ratio: object, max_ratio: object) -> str | None:
    """auto_pool_enabled=True 时的倍率范围校验（不小于 0、最小 ≤ 最大）。"""
    lo = _as_number(min_ratio)
    hi = _as_number(max_ratio)
    if lo is None or hi is None:
        return f"自动池倍率范围必须是数字: min_ratio={min_ratio!r} max_ratio={max_ratio!r}"
    if lo < 0 or hi < 0:
        return f"自动池倍率不能为负: min_ratio={min_ratio!r} max_ratio={max_ratio!r}"
    if lo > hi:
        return f"min_ratio 不能大于 max_ratio: {min_ratio!r} > {max_ratio!r}"
    return None


def _json_snippet(value: object, limit: int = 200) -> str:
    try:
        text = json.dumps(value, ensure_ascii=False, sort_keys=True, default=str)
    except (TypeError, ValueError):
        text = repr(value)
    return text[:limit]


def _api_error_readback(steps: list[str], exc: BaseException) -> Readback:
    """HTTP 错误 → Readback：保留 type/消息，并把 Retry-After 变成显式退避信号。

    ``observed`` 额外带 method/url/status/code/field：409 等状态只在分类层判一次，
    调用方要能用结构化字段区分「版本冲突」与「其它失败」，不靠解析错误文本。
    """
    observed: dict = {}
    for attr in ("method", "url", "status", "code", "field"):
        value = getattr(exc, attr, None)
        if value is not None:
            observed[attr] = value
    retry = getattr(exc, "retry_after_s", None)
    if isinstance(retry, (int, float)) and not isinstance(retry, bool):
        observed["retry_after_s"] = float(retry)
        steps.append(f"退避 {retry}s（Retry-After）")
    return Readback(ok=False, steps=tuple(steps),
                    error=f"{type(exc).__name__}: {exc}", observed=observed)


def _preview_members(sub: Mapping[str, object]) -> tuple[list[dict], list[str], list[str],
                                                          list[str]]:
    """成员读面 → read_pool 的成员 dict（身份/优先级解析全部复用 ``pool_preview``）。

    返回 ``(members, member_defects, member_notes, priority_defects)``。
    channel_id / removed_at / 重复 / 历史记录过滤 / ``user_priority`` 优先规则全部
    在 ``pool_preview.manual_members`` 里（唯一真源），本函数不复制解析逻辑；只把
    ``ManualMember`` 落成写面 dict，并补一个写面专用判据：``priority_defects``
    非空 = 平台回带了优先级键但解析不出 0–100 整数，整体替换会把它静默清掉，
    调用方必须停手（读回的 drift 断言发生在破坏性写之后，太晚）。
    """
    members: list[dict] = []
    priority_defects: list[str] = []
    for member in pool_preview.manual_members(sub):
        raw = member.raw
        if "user_priority" in raw:
            field = "user_priority"
        elif "priority" in raw:
            field = "priority"
        else:
            field = None
        priority = member.priority
        writable = priority is not None and _priority_ok(priority)
        if field is not None and raw.get(field) not in (None, "") and not writable:
            priority_defects.append(
                f"priority_unreadable:{member.channel_id}={raw.get(field)!r}")
        members.append({
            "channel_id": member.channel_id,
            "removed_at": member.removed_at,
            "route_effective": member.route_effective,
            "priority": priority,
            "priority_field": field,
            "raw": raw,
        })
    return (members, pool_preview.manual_member_defects(sub),
            pool_preview.manual_member_notes(sub), priority_defects)


def _pool_view(sub: object, *, expected_id: int | None = None) -> dict:
    """GET 订阅 → 手动池视图；残缺数据抛 ReadbackError（禁算成功）。

    ``config_version`` 只取顶层字段（官方 `/config` 契约的现值）；``auto_pool_preview``
    里的同名字段不是该契约的一部分，不拿来垫默认值。
    """
    if not isinstance(sub, dict):
        raise ReadbackError(f"路由池读回非 dict（{type(sub).__name__}）")
    sub_id = sub.get("id")
    if isinstance(sub_id, bool) or not isinstance(sub_id, int):
        raise ReadbackError(f"路由池读回缺 id/非整数: {sub_id!r}")
    defect = readback_defect(sub, sub_id if expected_id is None else expected_id)
    if defect:
        raise ReadbackError(f"读回数据不完整: {defect}")
    config_version = sub.get("config_version")
    if isinstance(config_version, bool) or not isinstance(config_version, int):
        config_version = None
    channels = sub["channels"]
    members, member_defects, member_notes, priority_defects = _preview_members(sub)
    return {
        "sub_id": sub_id,
        "model_name": sub.get("model_name"),
        "config_version": config_version,
        "switches": {field: sub.get(field) for field in POOL_SWITCH_FIELDS},
        "switches_missing": [field for field in POOL_SWITCH_FIELDS if field not in sub],
        "pool_mode": pool_preview.pool_mode(sub),
        "members": members,
        "member_defects": member_defects,
        "member_notes": member_notes,
        "priority_defects": priority_defects,
        "channels_raw": list(channels),
        "auto_channels_raw": (list(sub["auto_channels"])
                              if isinstance(sub.get("auto_channels"), list) else None),
        "caps": sub.get("caps") if isinstance(sub.get("caps"), dict) else None,
        "ratio_currency": sub.get("ratio_currency"),
        "health_status": sub.get("health_status"),
        "health_reason": sub.get("health_reason"),
    }


def _channel_entries(members: list[dict],
                     priorities: Mapping[int, int] | None = None) -> list[dict]:
    """成员 → /config 的 channels 正文：只写 channel_id + 有值的 priority。

    ``priorities`` 来自统一综合分排序；只覆盖匹配成员，未覆盖的保留读回值。
    """
    overrides = {}
    for raw_cid, raw_priority in (priorities or {}).items():
        try:
            overrides[int(raw_cid)] = int(raw_priority)
        except (TypeError, ValueError):
            continue
    out = []
    for member in members:
        cid = member["channel_id"]
        entry = {"channel_id": cid}
        priority = overrides.get(cid, member.get("priority"))
        if priority is not None and _priority_ok(priority):
            entry["priority"] = priority
        out.append(entry)
    return out


def _strict_gate_signature(values: Mapping[str, object]) -> bool:
    """是否为仓库钉死的严格门签名（auto=true + 最小倍率 + max_ratio/bps 常量）。

    常量直接取 ``pool_preview`` 的模式判据（唯一真源），不写字面量：两处一旦不同步，
    平台会把这组配置判成 ``auto``，本函数却还当它是严格门。
    这里只描述**平台能读出的那组配置值**，不主张它等价于关闭自动池。
    """
    if values.get("auto_pool_enabled") is not True:
        return False
    if _as_number(values.get("min_ratio")) != 0.0:
        return False
    max_ratio = _as_number(values.get("max_ratio"))
    if max_ratio is None or max_ratio != float(pool_preview.STRICT_GATE_MAX_RATIO):
        return False
    return values.get("min_cache_hit_rate_bps") == int(pool_preview.STRICT_GATE_MIN_BPS)


def _config_body(pool: dict, overrides: Mapping[str, object], *,
                 allow_calibrated_strict: bool = False,
                 priorities: Mapping[int, int] | None = None) -> tuple[dict | None, str | None]:
    """按官方整体替换配方组装正文；**缺现值就拒绝写，不垫默认值**。

    ``overrides`` 是调用方显式下发的开关；其余字段必须出现在本次 GET 读回里。
    旧实现在 ``sort_strategy`` / ``fallback_enabled`` / ``min_cache_hit_rate_bps``
    缺失时分别垫 ``price_asc`` / ``False`` / ``null``——整体替换会把这三处静默改写，
    其中 ``fallback_enabled`` 缺失会被平台当关闭兜底，``sort_strategy`` 会重置策略。
    """
    live = pool.get("switches") or {}
    missing_live = set(pool.get("switches_missing") or ())
    missing = [field for field in POOL_SWITCH_FIELDS
               if field not in overrides and field in missing_live]
    if missing:
        return None, (f"读回缺开关现值 {missing}：整体替换禁用默认值"
                      "（先补齐读回，或由调用方显式下发该字段）")
    merged = {field: (overrides[field] if field in overrides else live.get(field))
              for field in POOL_SWITCH_FIELDS}
    sort_strategy = merged["sort_strategy"]
    if sort_strategy not in SORT_STRATEGIES:
        return None, f"sort_strategy 非法/缺失: {sort_strategy!r}"
    auto = merged["auto_pool_enabled"]
    if not isinstance(auto, bool):
        return None, f"auto_pool_enabled 必须是布尔: {auto!r}"
    fallback = merged["fallback_enabled"]
    if not isinstance(fallback, bool):
        return None, f"fallback_enabled 必须是布尔: {fallback!r}"
    bps = merged["min_cache_hit_rate_bps"]
    if not _cache_bps_ok(bps):
        return None, f"min_cache_hit_rate_bps 非法: {bps!r}（整数或 null）"
    if auto:
        problem = _ratio_pair_error(merged["min_ratio"], merged["max_ratio"])
        if problem:
            return None, problem
        min_ratio = _ratio_text(merged["min_ratio"])
        max_ratio = _ratio_text(merged["max_ratio"])
    else:
        if "min_cache_hit_rate_bps" in overrides and bps is not None:
            return None, ("auto_pool_enabled=false 时 min_cache_hit_rate_bps 必须为 null"
                          "（阈值由成员决策持有）")
        min_ratio, max_ratio = "", ""
    touched = [field for field in ("min_ratio", "max_ratio", "min_cache_hit_rate_bps")
               if field in overrides and overrides[field] != live.get(field)]
    calibrated_strict_ok = (
        allow_calibrated_strict
        and auto
        and _as_number(min_ratio) == 0.0
        and (_as_number(max_ratio) or 0.0) > 0.0
        and bps == int(pool_preview.STRICT_GATE_MIN_BPS)
        and bool(pool.get("members"))
    )
    if auto and touched and not _strict_gate_signature(merged) and not calibrated_strict_ok:
        mode = pool.get("pool_mode") or "unknown"
        if mode != "auto":
            return None, (f"阈值改写只允许普通自动池: overrides={touched} "
                          f"pool_mode={mode}（极严门/显式手动/未知门槛由成员决策持有；"
                          "只接受仓库钉死的严格签名）")
    body = {
        "expected_config_version": pool.get("config_version"),
        "channels": _channel_entries(pool.get("members") or [], priorities),
        "sort_strategy": sort_strategy,
        "auto_pool_enabled": auto,
        "min_ratio": min_ratio,
        "max_ratio": max_ratio,
        "min_cache_hit_rate_bps": bps,
        "fallback_enabled": fallback,
    }
    caps = pool.get("caps")
    if isinstance(caps, dict):
        body["caps"] = caps
    ratio_currency = pool.get("ratio_currency")
    if auto and ratio_currency:
        body["ratio_currency"] = ratio_currency
    return body, None


def _member_pairs(rows: object) -> set[tuple[int, int | None]]:
    """成员身份判据：(channel_id, priority)。body channels 与读回 members 共用。"""
    out: set[tuple[int, int | None]] = set()
    if not isinstance(rows, list):
        return out
    for row in rows:
        if not isinstance(row, dict):
            continue
        channel_id = row.get("channel_id")
        if not _positive_int(channel_id):
            continue
        priority = row.get("priority")
        if not _priority_ok(priority):
            priority = None
        out.add((channel_id, priority))
    return out


def _pair_sort_key(pair: tuple[int, int | None]) -> tuple[int, int]:
    return pair[0], -1 if pair[1] is None else pair[1]


def _switch_same(field: str, want: object, got: object) -> bool:
    """开关读回比较（只容忍平台表达形态差异，不放宽语义）。"""
    if field in ("min_ratio", "max_ratio"):
        if want in ("", None):
            return got in ("", None)
        want_num, got_num = _as_number(want), _as_number(got)
        return (want_num is not None and got_num is not None
                and abs(want_num - got_num) <= 1e-9)
    if field == "min_cache_hit_rate_bps":
        if want is None or got is None:
            return want is None and got is None
        if isinstance(want, bool) or isinstance(got, bool):
            return False
        return _as_number(want) == _as_number(got)
    if field in ("auto_pool_enabled", "fallback_enabled"):
        return isinstance(got, bool) and got == (want is True)
    return want == got


def _config_readback_drift(body: dict, readback: dict, expected_version: int) -> list[str]:
    """写后读回断言：版本 +1、六开关、成员/优先级、caps（成员流失必须报错）。"""
    drift: list[str] = []
    version = readback.get("config_version")
    if not (_positive_int(version) and version == expected_version + 1):
        drift.append(f"config_version expected={expected_version + 1} got={version!r}")
    live_switches = readback.get("switches") or {}
    for field in POOL_SWITCH_FIELDS:
        if field not in live_switches:
            drift.append(f"{field} 读回缺失")
        elif not _switch_same(field, body.get(field), live_switches.get(field)):
            drift.append(
                f"{field} body={body.get(field)!r} live={live_switches.get(field)!r}")
    want_members = _member_pairs(body.get("channels"))
    live_members = _member_pairs(readback.get("members"))
    if want_members != live_members:
        drift.append(
            "members body="
            f"{sorted(want_members, key=_pair_sort_key)} live="
            f"{sorted(live_members, key=_pair_sort_key)}")
    if readback.get("caps") != body.get("caps"):
        drift.append(f"caps body={body.get('caps')!r} live={readback.get('caps')!r}")
    if "ratio_currency" in body and readback.get("ratio_currency") != body["ratio_currency"]:
        drift.append(
            f"ratio_currency body={body['ratio_currency']!r} "
            f"live={readback.get('ratio_currency')!r}")
    return drift


def _retry_after_s(value: object) -> float | None:
    """Retry-After → 秒数；支持整数/浮点秒与 HTTP-date；非法/负数 → None。"""
    if value is None:
        return None
    text = str(value).strip()
    if not text:
        return None
    try:
        seconds = float(text)
    except ValueError:
        try:
            when = email.utils.parsedate_to_datetime(text)
        except (TypeError, ValueError):
            return None
        if when is None:
            return None
        if when.tzinfo is None:
            when = when.replace(tzinfo=datetime.timezone.utc)
        now = datetime.datetime.now(datetime.timezone.utc)
        return max((when - now).total_seconds(), 0.0)
    return seconds if seconds >= 0 else None


def _http_exchange(method: str, url: str, sess: str, uid: str,
                   body: dict | None = None,
                   timeout: int = 45,
                   *,
                   console_token: str = "") -> tuple[int, str, float | None]:
    """原始 HTTP 交换 → (status, text, retry_after_s)。

    HTTP 4xx/5xx 不抛（保留响应体与 Retry-After 给分类层）；429/503 的退避值由
    调用方通过 ``ManualPoolApiError.retry_after_s`` 取得，绝不无脑重试。
    """
    headers = {"Accept": "application/json", "User-Agent": a6api_http.UA}
    if sess:
        headers["Cookie"] = f"session={sess}"
    elif console_token:
        headers["Authorization"] = f"Bearer {console_token}"
    if uid:
        headers["New-Api-User"] = uid
    data = None
    if body is not None:
        data = json.dumps(body).encode("utf-8")
        headers["Content-Type"] = "application/json"
    request = urllib.request.Request(url, data=data, headers=headers, method=method)
    # 仅对幂等 GET 的瞬态传输异常（如 TLS UNEXPECTED_EOF / 连接重置）做有限次重试；
    # 写请求与 HTTP 4xx/5xx（含 429/503）绝不自动重试。
    attempts = 3 if method.upper() == "GET" else 1
    for attempt in range(attempts):
        try:
            with a6api_http.open_url(request, timeout=timeout, default_open=urllib.request.urlopen) as resp:
                return (int(getattr(resp, "status", 200)),
                        resp.read().decode("utf-8", "replace"),
                        _retry_after_s(resp.headers.get("Retry-After")))
        except urllib.error.HTTPError as exc:
            detail = ""
            try:
                detail = exc.read().decode("utf-8", "replace")
            except OSError:
                pass
            exc_headers = getattr(exc, "headers", None)
            retry_after = _retry_after_s(
                exc_headers.get("Retry-After") if exc_headers else None)
            return int(exc.code), detail, retry_after
        except (urllib.error.URLError, OSError) as exc:
            if attempt + 1 < attempts:
                time.sleep(0.5 * (attempt + 1))
                continue
            raise ManualPoolApiError(
                f"{method} {url} -> {exc}", method=method, url=url) from exc


def _pool_json(method: str, url: str, sess: str, uid: str,
               body: dict | None = None,
               *,
               console_token: str = "") -> dict:
    """HTTP 交换 + JSON 分类：409 → ConfigVersionConflict，其余失败 → URL+body 错误。

    与 route_pin._request 的差异是有意为之（2026-11-23 实证）：动作端点
    （unpin）成功响应没有 data，/config 用 409 表达版本冲突——统一「必须含 data」
    的查询式判据会把成功当失败、把冲突当普通错误。
    """
    if console_token and not sess:
        status, raw, retry_after = _http_exchange(
            method, url, "", uid, body, console_token=console_token
        )
    else:
        status, raw, retry_after = _http_exchange(method, url, sess, uid, body)
    try:
        parsed = json.loads(raw) if raw.strip() else {}
    except ValueError as exc:
        raise ManualPoolApiError(
            f"{method} {url} -> HTTP {status} 非 JSON 响应: {raw[:200]}",
            method=method, url=url, status=status, body=raw,
            retry_after_s=retry_after) from exc
    if not isinstance(parsed, dict):
        raise ManualPoolApiError(
            f"{method} {url} -> HTTP {status} 响应非对象: {raw[:200]}",
            method=method, url=url, status=status, body=raw,
            retry_after_s=retry_after)
    code = parsed.get("code")
    field = parsed.get("field")
    failed = status >= 400 or parsed.get("success") is False
    if failed:
        message = f"{method} {url} -> HTTP {status}: {raw[:200]}"
        # 409 **不只**是版本冲突：官方错误码表里还有 409
        # subscription_duplicate_token_model（建池重复），成员 PATCH/DELETE 的
        # 409 也没有文档化的版本语义。只有文档化 code 才是版本冲突；其它 409 一律
        # 明确失败（带 URL/状态/code），绝不归成 ConfigVersionConflict 让调用方
        # 当成「重读重放」信号。
        if code == CONFIG_VERSION_CONFLICT_CODE:
            raise ConfigVersionConflict(
                message, method=method, url=url, status=status, body=raw,
                code=code, field=field, retry_after_s=retry_after)
        if status == 409:
            message += f"（409 非 config 版本冲突，code={code!r}）"
        raise ManualPoolApiError(
            message, method=method, url=url, status=status, body=raw,
            code=code, field=field, retry_after_s=retry_after)
    return parsed


class ManualPoolWriter(A6ApiAdapter):
    """手动路由池写面显式入口（跨切片契约名）。

    ``read_pool`` / ``write_config`` / ``add_member`` / ``remove_member`` /
    ``audit_pins`` / ``unpin`` 与迁移后的 ``set_pool_params`` / ``switch_channel``
    全部继承自 A6ApiAdapter（同一认证头、读回与 capability 骨架），本类只固定
    「A6API 手动成员集合」这一职责命名。
    """


# ---- 统一被动事件归一化与价格三栏证据（已正交拆出至 billing_event_norm.py；零破坏 re-export） ----
from .billing_event_norm import (  # noqa: E402, F401
    BILL_PRICE_KEYS,
    CANCEL_MARKERS,
    CLIENT_ERROR_STATUSES,
    CURRENCIES,
    ERROR_TEXT_LIMIT,
    EVENT_SCHEMA_VERSION,
    EVENT_SOURCES,
    EventInvalid,
    MAX_ATTEMPTS,
    PRICE_EVIDENCE_TTL_S,
    PRICE_FIELDS,
    PRICE_SOURCES,
    PROTOCOLS,
    STREAM_ERROR_MARKERS,
    _DEFAULT_PROTOCOL,
    _INVALID,
    _PARTITION_KEYS,
    _attempt_clean,
    _check_currency,
    _contract_age,
    _flag,
    _is_charge_line,
    _is_price_line,
    _is_route_line,
    _mentions,
    _observed_at_dt,
    _opt_int_field,
    _opt_str,
    _outcome_class,
    _partition_tokens,
    _price_value,
    _protocol_of,
    _required_price_missing,
    _route_attempt,
    _route_availability,
    _row_ref,
    _token_value,
    _usage_entry,
    comparable_cost,
    event_source_of,
    normalize_charge_event,
    normalize_price_observation,
    normalize_route_event,
    partition_cost_usd,
    price_evidence,
)
