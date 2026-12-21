#!/usr/bin/env python3
"""station_adapters — 三方中转站数据面共享适配层（查询/同步两 CLI 的公共底座）。

职责（只读）：
- 站点注册表：8 站一行一档（family / 端点 / key env / 归一化口径 / 能力档位）。
- 抓取封装：统一 UA（Cloudflare 1010 只拦 Python-urllib，见 SKILL §2）、超时、
  fetcher 可注入（测试零网络）。
- 归一化：按站口径（SKILL §3.1/§3.3/§4.2）把原始报价换算成统一 USD/1M schema。

硬约束：
- 本层永不写任何文件；凭据只从环境变量取、绝不打印、绝不落盘。
- 解析歧义 / 缺字段 → needs-verification 标注，绝不猜测数值。
- /v1/models 的模型集合不是价格或分组依据（kiro=awsq 同模型集不同倍率实证）。

用法（库）：
    from .station_adapters import STATIONS, fetch_billing, normalize_newapi_pricing
"""

from __future__ import annotations

import datetime
import json
import math
import os
import re
import urllib.request
from dataclasses import dataclass, field
from pathlib import Path
from typing import Any, Callable

from ._compat import env_get, load_stations_overlay

# 统一 UA：非 urllib 默认（Cloudflare 1010 拦 Python-urllib；SKILL §2 通用准则）。
USER_AGENT = "curl/8.7.1"
DEFAULT_TIMEOUT = 15

# fetcher 契约：(url, headers) -> (status, body_text)。测试注入 fake；默认 urllib。
Fetcher = Callable[[str, dict[str, str]], tuple[int, str]]


# ---------------------------------------------------------------- 站点注册表


@dataclass(frozen=True)
class StationSpec:
    """一行一档的站点能力登记（能力档位 A/B/C/D 见 docs/providers.md）。"""

    id: str
    name: str
    family: str  # newapi | sub2api | custom | private
    api_base: str  # 推理/计费 API 基址（不含 /v1/models 等后缀）
    console_base: str  # 控制台基址（/api/* 面）；与 api_base 可同可异
    key_envs: tuple[str, ...] = ()  # common.sh 中的 key 环境变量名
    group_source: str = ""  # 分组倍率真源描述（/api/pricing.group_ratio | trpc | 静态）
    price_rule: str = ""  # 归一化口径（人读注释；机器口径在 normalize_* 内实现）
    notes: str = ""
    # 余额/用量数据面协议（fetch_billing 分派真源）：
    #   newapi_billing  — New-API /v1/dashboard/billing/{usage,subscription}
    #   sub2api_usage   — Sub2API sk- key GET /v1/usage
    #   custom_usage    — 订阅站 sk- key GET /v1/usage (remaining field)
    #   unsupported     — 站方无该数据面（余额 UNLOCATED）：不发请求、显式标能力缺失，绝不伪造 0
    billing_protocol: str = "newapi_billing"
    billing_note: str = ""  # unsupported 时的结构说明（写给人看，进 error 行）
    usage_key_envs: tuple[str, ...] = ()  # 可选：usage 读面专用 key 环境变量名
    balance_url: str = ""  # 可选：覆盖默认 <api_base>/v1/usage
    recharge_k: float = 1.0  # 充值系数 K（USD = face * K / rmb_per_usd）
    rmb_per_usd: float = 6.72  # 站内 FX 汇率
    aliases: tuple[str, ...] = ()  # 站点别名
    internal: bool = False  # 场景固定/内网站
    no_price_optimization: bool = False  # 不参与自动价格寻优
    no_bill: bool = False  # 不计入预付预算
    private_model_prefix: str = ""  # 私有模型前缀
    domain: str = ""  # 看板 domain 分类


def _load_stations_from_env() -> dict[str, StationSpec]:
    """从 `MAGPIE_STATIONS_FILE` / `DOTAI_STATIONS_FILE` 或 `~/.config/magpie/stations.json` 加载站点规格。"""
    overlay = load_stations_overlay()
    specs: dict[str, StationSpec] = {}
    for item in overlay["stations"]:
        sid = item["id"]
        specs[sid] = StationSpec(
            id=sid,
            name=item["name"],
            family=item["family"],
            api_base=item["api_base"],
            console_base=item["console_base"],
            key_envs=item["key_envs"],
            group_source=item["group_source"],
            price_rule=item["price_rule"],
            notes=item["notes"],
            billing_protocol=item["billing_protocol"],
            billing_note=item["billing_note"],
            usage_key_envs=item["usage_key_envs"],
            balance_url=item["balance_url"],
            recharge_k=item["recharge_k"],
            rmb_per_usd=item["rmb_per_usd"],
            aliases=item["aliases"],
            internal=item["internal"],
            no_price_optimization=item["no_price_optimization"],
            no_bill=item["no_bill"],
            private_model_prefix=item["private_model_prefix"],
            domain=item["domain"],
        )
    return specs


STATIONS: dict[str, StationSpec] = _load_stations_from_env()


def reload_stations() -> dict[str, StationSpec]:
    """Reload STATIONS, recharge_k, and FX maps from the current environment and overlay file."""
    global _FX_RMB_PER_USD
    overlay = load_stations_overlay()
    new_specs = _load_stations_from_env()
    STATIONS.clear()
    STATIONS.update(new_specs)
    _FX_RMB_PER_USD = float(overlay.get("default_fx_rmb_per_usd", 6.72))
    _RECHARGE_K.clear()
    _RECHARGE_K.update(_load_recharge_k(overlay))
    _STATION_FX_RMB_PER_USD.clear()
    _STATION_FX_RMB_PER_USD.update(overlay.get("rmb_per_usd") or {})
    return STATIONS


# ---------------------------------------------------------------- 数据 schema


@dataclass
class NormalizedPrice:
    """统一归一化价格记录（USD per 1M tokens）。缺项 None + needs-verification。"""

    station: str
    provider_hint: str  # 对应 models.yml provider 候选（如 Relay-A）；仅提示非绑定
    model: str
    group: str  # 分组/渠道名（真实名；rate-* 假名禁止进入）
    input_usd: float | None
    output_usd: float | None
    cache_read_usd: float | None
    cache_write_usd: float | None
    billing_mode: str  # simple | tiered_expr | raw-unit
    note: str = ""  # 政策注释（组归属/促销/ctx 压档/峰谷）——提案三件套之一
    needs_verification: bool = False
    raw_ref: str = ""  # 证据指针（evidence 文件 + 字段路径）


@dataclass
class BillingSnapshot:
    """一次余额/用量读数（real USD=面值×K÷6.72；hard_limit_usd=1e8 是占位，禁止解读为真余额）。

    两个数据面（`protocol` 标注来源，调用方据此决定字段语义）：
    - `newapi_billing`：`total_usage`/`hard_limit_usd` 来自 /v1/dashboard/billing/*（累计用量口径）；
    - `sub2api_usage`/`custom_usage`：`balance_usd`（钱包/周期剩余额度）与 `usage_today_usd`
      （北京日界当天的实扣）来自 sk- key 面 GET /v1/usage——**没有**累计用量与硬限，
      两个 `/v1/dashboard/billing/*` 字段保持 None（未知，绝不补 0）；
    - `unsupported`：站方无该数据面（余额 UNLOCATED），`ok=False` + 显式能力缺失说明，
      不发出任何请求。
    """

    station: str
    key_env: str
    ok: bool
    total_usage: float | None = None  # /v1/dashboard/billing/usage.total_usage（已换算 real USD）
    hard_limit_usd: float | None = None
    fetched_at: str = ""
    error: str = ""
    raw: dict[str, Any] = field(default_factory=dict, repr=False)
    protocol: str = ""  # 数据面协议（newapi_billing | sub2api_usage | custom_usage | unsupported）
    balance_usd: float | None = None  # /v1/usage.balance 或 .remaining，real USD
    usage_today_usd: float | None = None  # /v1/usage.daily_usage[末行=北京今天].actual_cost，real USD
    hard_limit_known: bool = False  # True 仅当站方真给了硬限


# ---------------------------------------------------------------- 抓取封装


def default_fetcher(url: str, headers: dict[str, str]) -> tuple[int, str]:
    """urllib 实现；UA 统一为 curl 风格规避 Cloudflare 1010。"""
    req = urllib.request.Request(url, headers={"User-Agent": USER_AGENT, **headers})
    try:
        with urllib.request.urlopen(req, timeout=DEFAULT_TIMEOUT) as resp:
            return resp.status, resp.read().decode("utf-8", "replace")
    except urllib.error.HTTPError as e:  # type: ignore[attr-defined]
        return e.code, e.read().decode("utf-8", "replace")


def _now() -> str:
    return datetime.datetime.now(datetime.timezone.utc).isoformat(timespec="seconds")


# ---- 余额数据面协议（fetch_billing 唯一分派真源，声明在 StationSpec.billing_protocol）----
NEWAPI_BILLING = "newapi_billing"  # /v1/dashboard/billing/{usage,subscription}
SUB2API_USAGE = "sub2api_usage"  # sk- key GET /v1/usage：balance 面（usage.mjs::sub2apiUsage）
CUSTOM_USAGE = "custom_usage"  # sk- key GET /v1/usage：remaining 面
BILLING_UNSUPPORTED = "unsupported"  # 站方无该数据面（余额 UNLOCATED）：不发请求，显式标缺失
USAGE_FACE_PROTOCOLS = (SUB2API_USAGE, CUSTOM_USAGE)
# /v1/usage 余额字段名
_USAGE_BALANCE_FIELD = {SUB2API_USAGE: "balance", CUSTOM_USAGE: "remaining"}
# unsupported 行的错误前缀：稳定可 grep，`provider_status.row_status` 应把它计入 skip
# （结构不可查≠读数失败），绝不是 0 读数。
UNSUPPORTED_PREFIX = "BILLING_UNSUPPORTED"

_BJ_TZ = datetime.timezone(datetime.timedelta(hours=8))


def _opt_number(value: object) -> float | None:
    """有限数值才认；bool/NaN/inf/字符串/缺键一律 None（未知不补 0）。"""
    if isinstance(value, bool) or not isinstance(value, (int, float)):
        return None
    num = float(value)
    return num if math.isfinite(num) else None


def beijing_today() -> str:
    """北京时区当天日期串（YYYY-MM-DD）——与 usage.mjs::beijingDate 同口径。"""
    return datetime.datetime.now(_BJ_TZ).date().isoformat()


def _body_kind(body: str) -> str:
    """非 JSON 响应体的粗分类（不落原文：响应体可能回显凭据/会话）。"""
    head = (body or "").lstrip()[:200].lower()
    if not head:
        return "空响应体"
    if head.startswith("<"):
        return "HTML 页面"
    return "非 JSON 文本"


# 上游错误串里可能出现的钥匙形态（`sk-` 前缀族；不含裸短词，避免误伤正常英文）。
_SK_TOKEN_RE = re.compile(r"sk-[A-Za-z0-9_\-*.…]{4,}")
REDACTED = "<redacted>"


def _sanitize_message(msg: str, key: str = "") -> str:
    """外部错误串脱敏：真 key 精确替换，再兜底 `sk-` 形态；绝不返回原文钥匙。"""
    out = msg
    if key:
        out = out.replace(key, REDACTED)
        # 上游常回显掩码变体（`sk-ab…yz` / `sk-***`）：按首尾片段再兜一层。
        for frag in (key[:12], key[-8:]):
            if len(frag) >= 8:
                out = out.replace(frag, REDACTED)
    return _SK_TOKEN_RE.sub(REDACTED, out)


def _has_error_envelope(data: dict) -> bool:
    """显式错误信封判定（usage.mjs 同口径：`body.isValid === false` 即失败，
    这里再补 200 body 里的 `error` / `success:false` 两种站方常见形态）。

    只认真值：`error: null/""/false/0/{}/[]` 都是「无错」形态（空容器常见于成功响应）。
    """
    if data.get("error"):
        return True
    return data.get("success") is False


def _envelope_message(data: dict, key: str = "") -> str:
    """站方信封错误短语（`{error:{message}}` 或 `{message}`），**先脱敏再截断**。

    上游可能把 key echo 回错误串（`"message":"invalid key sk-xxx"`）——message 属外部输入，
    不能直接进 error 字段。两层脱敏：按本次真 key 精确替换，再按 `sk-` 形态兜底（覆盖
    上游返回掩码变体/另一个 key 的情形）。截断放在脱敏之后，避免把 key 前缀切出来。
    """
    err = data.get("error")
    msg = err.get("message") if isinstance(err, dict) else None
    if not isinstance(msg, str) or not msg.strip():
        msg = data.get("message") if isinstance(data.get("message"), str) else ""
    return _sanitize_message(msg.strip(), key)[:120]


def _read_usage_face(spec: StationSpec, key: str, fx: Fetcher, snap: BillingSnapshot) -> None:
    """sk- key 面 GET <api_base>/v1/usage（Sub2API/自定义订阅站 schema）。

    只取三样：`isValid`（有效性闸，**必须为 true** 才算有效读数）、余额字段
    （`balance` / `remaining`）、`daily_usage` 末行当天的 `actual_cost`。其余字段
    不读、不进 `raw`（响应体可能带 key/user 身份；本层永不外泄凭据）。缺字段=未知（None），
    绝不补 0。失败判定顺序：显式错误信封（error/success=false，含 HTTP 200 的 body 错误）
    → 非 200 → isValid 非 true（缺键也算未确认）。所有上游 message 先脱敏再入 error。
    """
    url = spec.balance_url or (spec.api_base + "/v1/usage")
    try:
        status, body = fx(url, {"Authorization": f"Bearer {key}", "Accept": "application/json"})
    except Exception as e:  # noqa: BLE001 — 网络级失败降级为 error 字段（不吞、不外泄）
        snap.ok = False
        snap.error = f"/v1/usage -> {type(e).__name__}"
        return
    try:
        data = json.loads(body)
    except (json.JSONDecodeError, ValueError):
        snap.ok = False
        snap.error = f"/v1/usage -> {status}: 非 JSON 响应（{_body_kind(body)}）"
        return
    if not isinstance(data, dict):
        snap.ok = False
        snap.error = f"/v1/usage -> {status}: 响应体不是对象（{type(data).__name__}）"
        return
    if _has_error_envelope(data):
        # 显式错误信封：即便 HTTP 200 也是失败（上游常把错误放在 200 body 里）。
        snap.ok = False
        detail = _envelope_message(data, key)
        snap.error = f"/v1/usage -> {status}: " + (detail or "错误信封（error/success=false）")
        return
    if status != 200:
        snap.ok = False
        detail = _envelope_message(data, key)
        snap.error = f"/v1/usage -> {status}" + (f": {detail}" if detail else "")
        return
    # 有效性闸 fail-closed：只有 `isValid === true` 才算一次有效读数。缺 isValid / 非 true
    # （null、字符串、缺键）都是「有效性未确认」，不能当成功——否则余额 None 会以 ok=True
    # 落地成一次「成功但空」的读数，把未知洗成新鲜证据。
    if data.get("isValid") is not True:
        snap.ok = False
        detail = _envelope_message(data, key)
        if data.get("isValid") is False:
            snap.error = f"/v1/usage -> {status}: " + (detail or "isValid=false")
        else:
            got = data.get("isValid")
            label = "缺键" if got is None else type(got).__name__
            snap.error = f"/v1/usage -> {status}: isValid 未确认（{label}）" + (f": {detail}" if detail else "")
        return
    # 余额：站内面值 → real USD（与 usage.mjs 的 ×usdPerToken 同源同值）。
    face = _opt_number(data.get(_USAGE_BALANCE_FIELD[spec.billing_protocol]))
    if face is not None:
        snap.balance_usd = station_face_to_usd(spec.id, face)
    # 今日实扣：末行日期必须是北京今天（旧日期不冒充今天，卡片同口径显示 —）。
    days = data.get("daily_usage")
    days = days if isinstance(days, list) else []
    last = days[-1] if days and isinstance(days[-1], dict) else None
    last_date = str(last.get("date") or "") if last else ""
    cost = _opt_number(last.get("actual_cost")) if last else None
    if cost is not None and last_date.startswith(beijing_today()):
        snap.usage_today_usd = station_face_to_usd(spec.id, cost)
    # 硬限：/v1/usage schema 不含硬限 → 恒未知。
    snap.hard_limit_known = False
    snap.raw["/v1/usage"] = {
        "isValid": data.get("isValid"),
        "balance": _opt_number(data.get("balance")),
        "remaining": _opt_number(data.get("remaining")),
        "daily_rows": len(days),
        "last_date": last_date,
    }


def _clean_secret(val: object) -> str:
    if not isinstance(val, str):
        return ""
    s = val.strip()
    if not s or s.startswith("__") or (s.startswith("${") and s.endswith("}")):
        return ""
    return s


def _probe_billing_key(
    station_id: str,
    spec: StationSpec,
    label: str,
    key: str,
    fx: Fetcher,
) -> BillingSnapshot:
    snap = BillingSnapshot(station_id, label, True, fetched_at=_now(), protocol=spec.billing_protocol)
    if spec.billing_protocol in USAGE_FACE_PROTOCOLS:
        _read_usage_face(spec, key, fx, snap)
        return snap
    for ep, field_name in (
        ("/v1/dashboard/billing/usage", "total_usage"),
        ("/v1/dashboard/billing/subscription", "hard_limit_usd"),
    ):
        try:
            status, body = fx(
                spec.api_base + ep, {"Authorization": f"Bearer {key}", "Accept": "application/json"}
            )
            data = json.loads(body)
            if status != 200 or not isinstance(data, dict) or "error" in data:
                snap.ok = False
                snap.error = f"{ep} -> {status}"
                continue
            setattr(snap, field_name, data.get(field_name if field_name != "total_usage" else "total_usage"))
            snap.raw[ep] = data
        except Exception as e:  # noqa: BLE001 — 读数失败降级为 error 字段，不吞
            snap.ok = False
            snap.error = f"{ep} -> {type(e).__name__}"
    # 站内面值 → real USD（显示/告警口径统一；1e8 站方占位哨兵保持原值不换算，
    # 与 provider_status.HARD_LIMIT_PLACEHOLDER 过滤配套）
    #（1 RMB=10 token，K=0.1）曾被当 USD 直显（2026-11-01 修正）。
    if snap.total_usage is not None:
        snap.total_usage = station_face_to_usd(station_id, float(snap.total_usage))
    if snap.hard_limit_usd is not None and float(snap.hard_limit_usd) < 1e8:
        snap.hard_limit_usd = station_face_to_usd(station_id, float(snap.hard_limit_usd))
        snap.hard_limit_known = True
    return snap


def fetch_billing(
    station_id: str,
    api_key: str,
    fetcher: Fetcher | None = None,
) -> list[BillingSnapshot]:
    """纯 sk- key 的用量/余额读数，按 StationSpec.billing_protocol 分派。

    - `newapi_billing`：/v1/dashboard/billing/{usage,subscription}；
    - `sub2api_usage`/`custom_usage`：GET /v1/usage（sk- key 面）；
    - `unsupported`：站方无该数据面 → 每 key env 一行显式能力缺失（不发任何请求、不读环境变量），
      未知保持未知，绝不伪造 0 读数。

    只读 GET；凭据仅取自调用方（Magpie 插件 `options.env`）注入的进程环境变量，绝不读 `common.sh` 或 Magpie 配置文件。
    """
    spec = STATIONS[station_id]
    fx = fetcher or default_fetcher
    if spec.billing_protocol == BILLING_UNSUPPORTED:
        return [
            BillingSnapshot(
                station_id,
                env,
                False,
                error=f"{UNSUPPORTED_PREFIX}: {spec.billing_note or '站方无余额/用量数据面（UNLOCATED）'}",
                fetched_at=_now(),
                protocol=BILLING_UNSUPPORTED,
            )
            for env in spec.key_envs
        ]

    out: list[BillingSnapshot] = []
    for env in (spec.usage_key_envs or spec.key_envs):
        key = _clean_secret(os.environ.get(env, ""))
        if not key:
            out.append(BillingSnapshot(station_id, env, False, error="NO_KEY", protocol=spec.billing_protocol))
            continue
        out.append(_probe_billing_key(station_id, spec, env, key, fx))
    return out


def fetch_console_json(
    station_id: str,
    path: str,
    token: str,
    fetcher: Fetcher | None = None,
) -> tuple[int, Any]:
    """控制台 JSON 读数（/api/user/self、/api/token/ 等）；token 为 access token/内存 Bearer。

    凭据边界：调用方保证 token 不落盘、结果不进 git（SKILL §8.2）。
    """
    spec = STATIONS[station_id]
    fx = fetcher or default_fetcher
    status, body = fx(
        spec.console_base + path,
        {"Authorization": f"Bearer {token}", "Accept": "application/json"},
    )
    try:
        return status, json.loads(body)
    except json.JSONDecodeError:
        return status, {"_nonjson": body[:200]}


# ---------------------------------------------------------------- 归一化（New-API 族）

# simple 模式 New API 基准：ratio 1 = $2/1M（SKILL §3.3）。
_SIMPLE_BASE = 2.0
# 各站充值系数：可经 `MAGPIE_STATION_RECHARGE_K` JSON 对象覆盖（默认空 dict）。
def _load_recharge_k(overlay: dict[str, Any] | None = None) -> dict[str, float]:
    out: dict[str, float] = {}
    src = load_stations_overlay() if overlay is None else overlay
    for k, v in (src.get("recharge_k") or {}).items():
        try:
            out[str(k).strip().lower()] = float(v)
        except (ValueError, TypeError):
            continue
    raw = env_get("MAGPIE_STATION_RECHARGE_K", "DOTAI_STATION_RECHARGE_K")
    if raw:
        try:
            parsed = json.loads(raw)
            if isinstance(parsed, dict):
                for k, v in parsed.items():
                    out[str(k).strip().lower()] = float(v)
        except (ValueError, TypeError):
            pass
    return out


_INITIAL_OVERLAY = load_stations_overlay()
_RECHARGE_K: dict[str, float] = _load_recharge_k(_INITIAL_OVERLAY)
_FX_RMB_PER_USD = float(_INITIAL_OVERLAY.get("default_fx_rmb_per_usd", 6.72))  # 默认汇率
_STATION_FX_RMB_PER_USD: dict[str, float] = dict(_INITIAL_OVERLAY.get("rmb_per_usd") or {})


def station_face_to_usd(station_id: str, face: float) -> float:
    """站内面值 → real USD（与计价侧同源）：面值 × K ÷ FX。"""
    sid = str(station_id or "").strip().lower()
    fx = _STATION_FX_RMB_PER_USD.get(sid, _FX_RMB_PER_USD)
    return face * _RECHARGE_K.get(sid, 1.0) / fx


def station_usd_per_token(station_id: str) -> float:
    """单 token 面值的 USD 折算系数（JS 账号卡元数据 usdPerToken 用）。"""
    sid = str(station_id or "").strip().lower()
    fx = _STATION_FX_RMB_PER_USD.get(sid, _FX_RMB_PER_USD)
    return _RECHARGE_K.get(sid, 1.0) / fx

# tiered_expr 系数提取：p*<a> + c*<b> + cr*<d>（SKILL §3.3 表达式结构）。
_COEF_RE = re.compile(r"\b(p|c|cr|cc)\s*\*\s*([0-9.]+)")
_TIER_RE = re.compile(r"tier\([^,()]*,\s*([^()]*?)\)")


def extract_expr_coefficients(expr: str) -> dict[str, float]:
    """从 billing_expr 提取 p/c/cr 系数（取 p 最小的基础档分支）。

    登记口径=基础档：ctx 分档取便宜档、峰谷取 off_peak、单档取 standard——
    与 models.yml 登记约定一致（高档倍率由登记注释承载）。

    自检：input/output 系数比应等于 completion_ratio（SKILL §3.3-2）；不等则
    needs-verification 由调用方标出，本函数不猜。
    """
    branches = _TIER_RE.findall(expr) or [expr.split(":", 1)[0]]
    best: dict[str, float] = {}
    best_p: float | None = None
    for branch in branches:
        found: dict[str, float] = {}
        for name, val in _COEF_RE.findall(branch):
            found.setdefault(name, float(val))
        if not found:
            continue
        p = found.get("p")
        if p is not None and p > 0 and (best_p is None or p < best_p):
            best, best_p = found, p
    return best


def normalize_newapi_pricing_generic(
    display_name: str,
    k: float,
    raw: dict[str, Any],
    evidence_ref: str = "",
) -> list[NormalizedPrice]:
    """未注册站的 New-API /api/pricing 归一化入口（station_onboard 用）。

    与 normalize_newapi_pricing 同口径（SKILL §3.1/§3.3），差异仅在站点侧参数来源：
    已注册站从 STATIONS 查表（name/K），未注册站由调用方显式传入 display_name 与
    充值系数 K（K 无法从 API 判定，必须人工给出——SKILL §4.2 准入门槛）。
    站点侧字段 station 填 display_name 的小写 slug（仅提示用，非 registry id）。
    """
    return _normalize_newapi(display_name, k, raw, evidence_ref)


def normalize_newapi_pricing(
    station_id: str,
    raw: dict[str, Any],
    evidence_ref: str = "",
) -> list[NormalizedPrice]:
    """把 New-API /api/pricing 响应归一化为 USD/1M 记录（已注册站；薄壳委托 generic）。

    raw 形态：{data: [...], group_ratio: {...}, usable_group: [...], ...}（探查实证）。
    分组倍率取 group_ratio；无 group 信息的条目 needs-verification。
    """
    spec = STATIONS[station_id]
    k = _RECHARGE_K.get(station_id, 1.0)
    return _normalize_newapi(spec.name, k, raw, evidence_ref, station_label=station_id)


def _normalize_newapi(
    display_name: str,
    k: float,
    raw: dict[str, Any],
    evidence_ref: str = "",
    station_label: str | None = None,
) -> list[NormalizedPrice]:
    """归一化共享实现（注册站/未注册站唯一差异=站点侧参数来源）。"""
    sid = station_label if station_label is not None else display_name.lower().replace(" ", "-")
    group_ratio: dict[str, float] = {
        g: float(r) for g, r in (raw.get("group_ratio") or {}).items() if not str(g).startswith("rate-")
    }
    rate_only = {g for g in (raw.get("group_ratio") or {}) if str(g).startswith("rate-")}
    out: list[NormalizedPrice] = []
    for item in raw.get("data") or []:
        model = str(item.get("model_name") or item.get("model") or "")
        if not model:
            continue
        groups = [str(g) for g in (item.get("enable_groups") or []) if g in group_ratio]
        if not groups:
            groups = [g for g, _ in list(group_ratio.items())[:1]] or ["default"]
            nv = True
            note = "无 enable_groups 信息，倍率待核"
        else:
            nv = bool(rate_only)
            note = "公开口仅 rate-* 假名，需登录态核准" if rate_only else ""
        for g in groups:
            gr = group_ratio.get(g, 1.0)
            mode = str(item.get("billing_mode") or "simple")
            p = NormalizedPrice(
                station=sid,
                provider_hint=f"{display_name}-{g}",
                model=model,
                group=g,
                input_usd=None,
                output_usd=None,
                cache_read_usd=None,
                cache_write_usd=None,
                billing_mode=mode,
                note=note,
                needs_verification=nv,
                raw_ref=evidence_ref,
            )
            if mode == "tiered_expr" and item.get("billing_expr"):
                coef = extract_expr_coefficients(str(item["billing_expr"]))
                base = gr * k / _FX_RMB_PER_USD
                if "p" in coef:
                    p.input_usd = coef["p"] * base
                if "c" in coef:
                    p.output_usd = coef["c"] * base
                if "cr" in coef:
                    p.cache_read_usd = coef["cr"] * base
                if "cc" in coef:
                    p.cache_write_usd = coef["cc"] * base
                if not coef:
                    p.needs_verification = True
                    p.note = (p.note + "；" if p.note else "") + "billing_expr 系数解析失败"
                else:
                    p.billing_mode = "tiered_expr"
                    p.note = (p.note + "；" if p.note else "") + "含 ctx 分档，档位阈值见证据"
            else:
                mr = float(item.get("model_ratio") or 0) * _SIMPLE_BASE * gr * k / _FX_RMB_PER_USD
                p.input_usd = mr
                cr = item.get("completion_ratio")
                p.output_usd = mr * float(cr) if cr is not None else None
                cch = item.get("cache_ratio")
                p.cache_read_usd = mr * float(cch) if cch is not None else None
                ccw = item.get("create_cache_ratio")
                # 缺 create_cache_ratio 不等于免费（SKILL §3.3-3）：留 None+标注。
                p.cache_write_usd = mr * float(ccw) if ccw is not None else None
                if ccw is None:
                    p.note = (p.note + "；" if p.note else "") + "无 create_cache_ratio，cacheWrite 待核"
            out.append(p)
    return out


def probe_models(station_id: str, api_key: str, fetcher: Fetcher | None = None) -> list[str]:
    """/v1/models 模型 id 列表（仅作存在性/覆盖面证据；无价格、不作分组依据）。"""
    spec = STATIONS[station_id]
    fx = fetcher or default_fetcher
    status, body = fx(
        spec.api_base + "/v1/models", {"Authorization": f"Bearer {api_key}", "Accept": "application/json"}
    )
    if status != 200:
        return []
    try:
        data = json.loads(body)
        return sorted(str(m.get("id")) for m in (data.get("data") or []) if m.get("id"))
    except json.JSONDecodeError:
        return []
