#!/usr/bin/env python3
"""Explainable channel ranking and cache break-even scenarios (UNVERIFIED).

No network, credentials, YAML dependency, or writes to runtime configuration.
All prices are USD / million tokens, all platform rates are basis points.
"""
from __future__ import annotations

import hashlib
import json
import math
import re
import statistics
from dataclasses import asdict, dataclass
from pathlib import Path
from typing import Any, Iterable, Mapping, Sequence

from . import latency_gate, routing_policy
from ._compat import env_get, load_stations_overlay

VERSION = "4"
_BASE_TARGET_MODELS = (
    "deepseek-v4.1-flash", "glm-5.3", "glm-5.3-flash", "gpt-6.1-sol",
    "gpt-6.1-terra", "gpt-6-astra", "gemini-3.8-flash", "grok-4.6",
    "grok-4.7", "claude-opus-5-5", "claude-sonnet-5-5", "claude-haiku-5-5",
    "kimi-k3.1-pro", "qwen3.8-max",
)


def load_target_models(env: Mapping[str, str] | None = None) -> tuple[str, ...]:
    """Return TARGET_MODELS extended with overlay `extra_target_models` and `MAGPIE_EXTRA_TARGET_MODELS`."""
    out: list[str] = list(_BASE_TARGET_MODELS)
    seen = set(out)
    overlay = load_stations_overlay(env=env)
    for m in overlay.get("extra_target_models") or ():
        s = str(m).strip()
        if s and s not in seen:
            seen.add(s)
            out.append(s)
    raw = env_get("MAGPIE_EXTRA_TARGET_MODELS", "DOTAI_EXTRA_TARGET_MODELS", env=env)
    for part in raw.split(","):
        s = part.strip()
        if s and s not in seen:
            seen.add(s)
            out.append(s)
    return tuple(out)


TARGET_MODELS = load_target_models()
# User ruling 2026-11-11: rank on cost(incl. cache-adjusted)/cache/stability/speed only.
# Confidence and suspicion are informational notes, never score inputs; context
# truncation is acceptable when limitsPinned matches the channel (no deduction).
# 2026-12-19 用户指示：把速度与 TPS 纳入核心权重（避免 <10 tps / 20s+ 缓冲慢渠道霸榜）。
DEFAULT_WEIGHTS = {"cost": .42, "cache": .10, "stability": .30, "speed": .18}
# 同模型 TPS 基线可靠但单渠道缺 throughput_tps 且首字慢于中位 1.25×（典型整包缓冲/假流式反代特征）→ 轻度惩罚
BUFFERED_MISSING_TPS_PENALTY = 1.25
RISK_DESCRIPTION = re.compile(r"降智|缩水|砍上下文|截断|非原生|冒充|蒸馏(?:版|模型)|truncate", re.I)
# Quality claims phrased as negations (不降智 = NOT dumbed down) must not match the risk
# regex; mask them before scanning. Verified on the snapshot: without masking, 120 of 153
# risk-flagged channels are false positives from 不降智/不掺假-style advertising.
NEGATED_RISK = ("不降智", "没降智", "未降智", "绝不降智", "防降智", "反降智", "不掺假降智",
                "降智踢号", "降智请评论", "降智检", "不降职", "不降质",
                "不掺假", "不冒充", "不缩水", "不截断",
                "不砍上下文", "未截断", "未砍上下文")
# 明确自述非满血/量化/降智/蒸馏/魔改/伪key/报错自动切模型/速度奇慢/以次充好的钓鱼或劣化渠道（高精确匹配，不误杀正常便宜渠道）
BAIT_DESCRIPTION = re.compile(
    r"非满血|量化版|量化(?:DS|模型|渠道)|"
    r"报错会?自动切(?:换|模型)|模型报错自动切|自动切(?:换)?其他模型|自动路由到官方最新模型|"
    r"速度奇慢|首字很高[^\n。；;]{0,16}(?:很慢|较慢)|以次充好|"
    r"(?:默认|可能|偶尔|微|轻微|轻度|严重|存在|会|略微?)\s*降智|"
    r"不保智商|智力\s*workbuddy\s*级|workbuddy\s*智力|(?<![A-Za-z])quality\s*:\s*(?:low|medium|poor)(?![A-Za-z])|"
    r"蒸馏(?:版|模型)|非官方原版|弱审核版|"
    r"(?<![A-Za-z])abliterated(?![A-Za-z])|(?<![A-Za-z])model\s+uncensored(?![A-Za-z])|伪\s*key",
    re.I,
)
NEGATED_BAIT = (
    "绝不切换", "不切换模型", "不自动切换", "不切换其他模型",
    "绝非非满血", "非量化", "不量化", "绝不以次充好", "不以次充好",
    "不降智", "没降智", "未降智", "绝不降智", "防降智", "反降智", "不掺假降智",
    "降智踢号", "降智请评论", "降智检",
    "禁止蒸馏", "不可蒸馏", "禁蒸馏",
)
# 商家自述明确无缓存（如「无缓存」「没有缓存」「没缓」「0缓」「不保缓存」「caching: no」）：不可按市场中位先验估成高命中渠道
NO_CACHE_DESCRIPTION = re.compile(
    r"无缓存|无缓(?!冲)|没有缓存|没缓存|没缓(?!冲)|0\s*缓|零缓|"
    r"不保缓存|无缓存保证|"
    r"\bno[\s_-]?cache\b|\bzero[\s_-]?cache\b|\bcaching\s*:\s*no\b|\bcache\s*:\s*no\b",
    re.I,
)
NEGATED_NO_CACHE = (
    "并非无缓", "不是无缓", "非无缓", "并非0缓", "不是0缓",
    "不是没缓", "并非没缓", "不是没有缓", "挤前排低价无缓",
)
# 商家自述低缓（如「低缓请注意」「缓存命中率低」「Low Cache」「低缓存」）：实测高概率低命中拉高成本（如 #5887 实测 12% 命中、$0.00964/Mp），施加显著降权
LOW_CACHE_DESCRIPTION = re.compile(
    r"低缓请注意|缓存命中率低|(?<![A-Za-z])low\s+cache(?![A-Za-z])|低缓存",
    re.I,
)
LOW_CACHE_DESCRIPTION_PENALTY = 1.65
# 商家自述缓存不稳定/修复中（轻度软降权，不硬剔，避免极端行情断兜底）
UNSTABLE_CACHE_DESCRIPTION = re.compile(
    r"缓存[^\n，。；;]{0,10}修复中|缓存可能[^\n，。；;]{0,10}消失",
    re.I,
)
UNSTABLE_CACHE_DESCRIPTION_PENALTY = 1.15
# 商家自述上游提示词注入/焚诀注入/网页反代 UA 清洗（0 探针被动识别，直接剔除候选面）
PROMPT_INJECT_DESCRIPTION = re.compile(
    r"上游内置[^\n，。；;]{0,20}提示词|内置\s*\d+\s*token[^\n，。；;]{0,12}提示词|"
    r"附带[^\n，。；;]{0,20}提示词|预有?官方提示词|"
    r"提示词实现[^\n，。；;]{0,30}(?:限制|无审核|弱审核)|"
    r"(?<![0零无不非没未禁])注入[^\n，。；;]{0,16}提示词|"
    r"(?<![0零无不非没未禁])(?:固定|自带|有|微量|反代|隐藏|约?\s*\d+[kK万多tT]?)\s*[^\n，。；;]{0,12}注入|"
    r"焚[诀决]|"
    r"有防封提示词|anti-?ban[^\n,.]{0,20}prompt\s*inject|built-?in[^\n,.]{0,20}prompt\s*inject|"
    r"prompt[\s_-]?inject(?:ion)?|prompt-injektion|burn-formula\s*inject(?:ion)?|"
    r"\binjection\s*:\s*(?!none\b|no\b|0\b|false\b)[a-z0-9]+|"
    r"ua\s*清洗[^\n，。；;]{0,16}模型名可能不一致|系统提示计入用量",
    re.I,
)
NEGATED_PROMPT_INJECT = (
    "禁止破限、提示词注入", "禁止提示词注入", "严禁提示词注入",
    "0注入", "零注入", "无注入", "不注入", "非注入", "没有注入", "没注入",
    "无提示词注入", "无注入提示词",
    "非焚诀", "非焚决", "无焚诀", "无焚决", "不焚诀", "不焚决", "绝非焚诀",
    "no prompt injection", "zero injection", "injection: none", "injection: no", "injection: 0",
)
# Failure codes that fingerprint model-identity or routing problems even when a later
# success resolved them; used for suspicion, never as identity evidence.
IDENTITY_FAILURES = {"model_not_found", "upstream_malformed_stream_frame"}
HARD_FAILURES = {"model_not_found", "invalid_api_key", "insufficient_quota",
                 "channel_disabled", "authentication_error"}
# 平台显式标注的蒸馏/注入/钓鱼标签（如 9key tags/smart_routing_labels 含 "distill"）：
# 实测会向短提示注入 10k+ token 上游系统提示词并扭曲回答，直接剔除候选面。
DISALLOWED_CHANNEL_TAGS = frozenset({"distill", "bait", "fake", "inject", "prompt_inject"})


def _disallowed_channel_tag(row: Mapping[str, Any]) -> str | None:
    for field in ("tags", "smart_routing_labels"):
        raw = row.get(field)
        if not isinstance(raw, (list, tuple, set)):
            continue
        for item in raw:
            tag = str(item or "").strip().lower()
            if tag in DISALLOWED_CHANNEL_TAGS:
                return tag
    return None
# Round-3 rulings (2026-11-11 consensus): N1 cost-dominance guardrail promotes the
# cheapest success-adjusted EC channel when the score leader costs more than this
# ratio times it (cost first); N2 caps the stability pillar for unrecovered failures
# (a live stability problem, not metadata). Resolved/historical failure codes and all
# identity/suspicion signals stay informational.
COST_DOMINANCE_RATIO = 1.30
# 挂牌输入价低于此值（USD / 1M tokens）按价格异常处理：1e-6 一类挂牌会把有效成本
# 压到接近 0，rank 会把它当成免费最优；没有独立价格证据前不进入候选。
MIN_LISTED_INPUT_USD = 1e-5
UNRESOLVED_HARD_FLOOR = 35.
UNRESOLVED_FLOOR = 60.
# Suspicion is an informational probe-priority summary only. It never changes score.
ULTRA_HIT = .85
# 短上下文档渠道排除（2026-11-16 用户裁定）：A6API 订阅**不支持按模型指定供应商**，
# 无法为长上下文请求单独锁定 1M 渠道；唯一可用的能力边界是把**已知**短上下文档渠道
# 从所有候选面剔除，使平台 price_asc 不可能把它们选成长请求的落点（登记 contextWindow
# 才敢写 1M）。证源：models.yml 2026-11-13 记录过短上下文档渠道实测仅 260k（当时为集合
# 最低价者）——这些渠道已从 2026-11-16 快照消失，仍作持久排除项（重新上架也不回池）。
# 键 = 模型（同一 channel 可服务多模型，排除必须带模型身份）；值 = 排除的渠道 id。
# 单一源：a6api_route_pin（pin 候选/override）与 billing_autopilot.pool_candidates
# （L1 自动腿）都从这里取，两处不允许各写一份。
SHORT_CONTEXT_CHANNELS: dict[str, frozenset[int]] = routing_policy.load_short_context_channels()
# 上游注入提示词渠道排除（2026-12-08 实测；用户裁定「网页反代不能被当官方 API 用」）：
# A6API 若干 GLM 渠道（卖家自述「上游内置 200 token 提示词 / UA 清洗 / 模型名可能不一致」）
# 实为网页/订阅号反代，会在每条请求里塞入自己的系统提示词。实测同一 13-token 请求：
# 官方/自部署渠道 prompt_tokens = 13–37，glm-5.3 #6972 = 2198，glm-5.3-flash #6964 = 335。
# 这类渠道会扭曲指令遵循与工具调用，且计费按被注入后的 prompt 结算；与短上下文排除同样
# 只做候选面剔除（不记仇、不写平台黑名单），键 = 模型、值 = 渠道 id 集合。
PROMPT_INJECTED_CHANNELS: dict[str, frozenset[int]] = routing_policy.load_prompt_injected_channels()


def short_context_excluded(model: str) -> frozenset[int]:
    """该模型声明之外（短上下文）的渠道 id 集合；未登记模型返回空集（不猜）。"""
    return SHORT_CONTEXT_CHANNELS.get(str(model), frozenset())


def prompt_injected_excluded(model: str) -> frozenset[int]:
    """该模型已知上游注入提示词的渠道 id 集合；未登记模型返回空集（不猜）。"""
    return PROMPT_INJECTED_CHANNELS.get(str(model), frozenset())


@dataclass(frozen=True)
class Workload:
    input_tokens: int = 100_000
    output_tokens: int = 4_000
    reusable_fraction: float = .8
    cache_discount: float = 1.0

    def __post_init__(self) -> None:
        for name in ("input_tokens", "output_tokens"):
            v = getattr(self, name)
            if isinstance(v, bool) or not isinstance(v, int) or v < 0:
                raise ValueError(f"{name}: expected nonnegative integer, got {v!r}")
        if not self.input_tokens + self.output_tokens:
            raise ValueError("workload must contain tokens")
        for name in ("reusable_fraction", "cache_discount"):
            number(getattr(self, name), name, maximum=1)


def number(value: Any, field: str, *, maximum: float | None = None) -> float:
    if isinstance(value, bool) or not isinstance(value, (int, float)):
        raise ValueError(f"{field}: expected number, got {value!r}")
    value = float(value)
    if not math.isfinite(value) or value < 0 or (maximum is not None and value > maximum):
        raise ValueError(f"{field}: out of range, got {value!r}")
    return value


def fraction(value: Any, field: str) -> float:
    return number(value, field, maximum=10_000) / 10_000


def _mask_negated(description: Any, phrases: Sequence[str]) -> str:
    text = str(description or "")
    for phrase in phrases:
        text = re.sub(re.escape(phrase), "\u2588" * len(phrase), text, flags=re.I)
    return text


def description_risk(description: Any) -> bool:
    """True when the description discloses capability risk after masking negated claims.

    不降智/不掺假 are quality advertisements; without masking they all match 降智/掺假
    and 78% of risk flags on the snapshot were false positives.
    """
    return bool(RISK_DESCRIPTION.search(_mask_negated(description, NEGATED_RISK)))


def bait_description(description: Any) -> bool:
    """商家描述明确自述量化非满血、降智、蒸馏魔改、伪key、报错自动切其他模型、以次充好或速度奇慢（高精确，允许便宜好渠道）。"""
    return bool(BAIT_DESCRIPTION.search(_mask_negated(description, NEGATED_BAIT)))


def no_cache_description(description: Any) -> bool:
    """商家描述明确自述无缓存/0缓/没有缓存/不保缓存（如「无缓存」「0缓」「没有缓存」「caching: no」）。"""
    return bool(NO_CACHE_DESCRIPTION.search(_mask_negated(description, NEGATED_NO_CACHE)))


def low_cache_description(description: Any) -> bool:
    """商家描述自述低缓/缓存命中率低（如「低缓请注意」「Low Cache」），用于显著降权防高开销。"""
    return bool(LOW_CACHE_DESCRIPTION.search(str(description or "")))


def unstable_cache_description(description: Any) -> bool:
    """商家描述自述缓存修复中/可能突然消失（用于轻度软降权，不做硬剔除）。"""
    return bool(UNSTABLE_CACHE_DESCRIPTION.search(str(description or "")))


def prompt_inject_description(description: Any) -> bool:
    """商家描述自述上游注入提示词/焚诀注入/防封提示词/UA清洗（纯被动 0 探针识别，先屏蔽否定表述）。"""
    return bool(PROMPT_INJECT_DESCRIPTION.search(_mask_negated(description, NEGATED_PROMPT_INJECT)))


EXTREME_PRICE_BAIT_RATIO = 100.0
EXTREME_PRICE_BAIT_MIN_REQS = 2
# 对比挂牌价的超额结算（非绝对价格）：实结单价 ≥ 2× 自己挂牌、结算/预期 ≥4×，
# 且须 ≥2 个独立漂移桶确认（与 billing_guard.price_deviation 的确认门口径一致）。
# 单桶异常可能是报价滞后/单笔错账，而 bait block 在架渠道永不自动解封 → 误杀即永久。
# 绝对单价门避免误杀「便宜但对我们小幅偏高」的好渠道（2026-12-01：5451 的
# price_ratio=5.06 但实结 38.8µ/Mtok 远低于挂牌 120µ，属正常）。
OVERCHARGE_PRICE_RATIO = 4.0
OVERCHARGE_MIN_CMP_REQS = 2
OVERCHARGE_MIN_CONFIRM_FRAMES = 2
OVERCHARGE_LISTED_FACTOR = 2.0


def detect_bait_channels(
    rows: Iterable[dict[str, Any]],
    model: str,
    *,
    verdicts: Mapping[str, Any] | None = None,
) -> list[dict[str, Any]]:
    """检出疑似「挂羊头卖狗肉」渠道（零网络、零探针、允许便宜好渠道，零价格下限误杀）。

    仅在命中以下高置信证据之一时返回（三路独立判据，均不误杀正常低价真模型）：
      1. `bait_description`：商家在描述中自述非满血/量化/报错自动切其他模型/以次充好/速度奇慢；
      2. `cross_model_mismatch`：billing-guard `verdicts.json` 记有实测跨模型冒充
         （`served_mismatch >= 1` / `identity.mismatch_count >= 1` / 跨模型黑名单）；
      3. `extreme_price_bait`：billing-guard `verdicts.json` 记有极端低挂高结钓鱼
         （`price_ratio >= 100x` 且 `charge_reqs >= 2`，如 1-micro 挂牌实结 4882 micros）。
    """
    verdict_channels: Mapping[str, Any] = {}
    if isinstance(verdicts, Mapping):
        raw_ch = verdicts.get("channels")
        verdict_channels = raw_ch if isinstance(raw_ch, Mapping) else verdicts

    row_by_cid: dict[int, dict[str, Any]] = {}
    disabled_cids: set[int] = set()
    for row in rows:
        if not isinstance(row, dict) or row.get("model_name") != model:
            continue
        raw_cid = row.get("channel_id")
        if isinstance(raw_cid, bool) or raw_cid is None:
            continue
        try:
            cid = int(raw_cid)
        except (TypeError, ValueError):
            continue
        if row.get("supplier_channel_disabled") or row.get("user_channel_disabled"):
            disabled_cids.add(cid)
            continue
        if _is_row_cooling(row):
            disabled_cids.add(cid)
            continue
        if row.get("listing_availability", 1) not in (1, True):
            disabled_cids.add(cid)
            continue
        row_by_cid[cid] = row

    candidate_cids: set[int] = set(row_by_cid)
    prefix = f"{model}:"
    for key in verdict_channels:
        if isinstance(key, str) and key.startswith(prefix):
            tail = key[len(prefix):]
            if tail.isdigit():
                cid = int(tail)
                if cid not in disabled_cids:
                    candidate_cids.add(cid)

    detected: list[dict[str, Any]] = []
    for cid in sorted(candidate_cids):
        row = row_by_cid.get(cid) or {}
        reasons: list[str] = []
        desc = str(row.get("description") or "")
        if desc and bait_description(desc):
            reasons.append("bait_description")

        v_entry = verdict_channels.get(f"{model}:{cid}")
        price_ratio: float | None = None
        served_mismatch = 0
        if isinstance(v_entry, Mapping):
            ev = v_entry.get("evidence")
            ev_map = ev if isinstance(ev, Mapping) else {}
            ident = ev_map.get("identity")
            ident_map = ident if isinstance(ident, Mapping) else {}
            try:
                sm = int(ev_map.get("served_mismatch") or 0)
            except (TypeError, ValueError):
                sm = 0
            try:
                mc = int(ident_map.get("mismatch_count") or 0)
            except (TypeError, ValueError):
                mc = 0
            served_mismatch = max(sm, mc)
            state_str = str(v_entry.get("state") or "").lower()
            state_reason = str(v_entry.get("state_reason") or "").lower()
            if served_mismatch >= 1 or (
                state_str == "blacklist" and ("mismatch" in state_reason or "identity" in state_reason)
            ):
                reasons.append("cross_model_mismatch")

            raw_pr = ev_map.get("price_ratio")
            raw_reqs = ev_map.get("charge_reqs")
            try:
                pr_val = float(raw_pr) if raw_pr is not None and not isinstance(raw_pr, bool) else None
            except (TypeError, ValueError):
                pr_val = None
            try:
                reqs_val = int(raw_reqs or 0)
            except (TypeError, ValueError):
                reqs_val = 0
            if pr_val is not None and math.isfinite(pr_val):
                price_ratio = pr_val
                if pr_val >= EXTREME_PRICE_BAIT_RATIO and reqs_val >= EXTREME_PRICE_BAIT_MIN_REQS:
                    reasons.append("extreme_price_bait")
                raw_eff = ev_map.get("cmp_eff_micros")
                raw_listed = ev_map.get("listed_input_micros")
                try:
                    eff_val = float(raw_eff) if raw_eff is not None and not isinstance(raw_eff, bool) else None
                except (TypeError, ValueError):
                    eff_val = None
                try:
                    listed_val = float(raw_listed) if raw_listed is not None and not isinstance(raw_listed, bool) else None
                except (TypeError, ValueError):
                    listed_val = None
                try:
                    cmp_reqs_val = int(ev_map.get("cmp_reqs") or 0)
                except (TypeError, ValueError):
                    cmp_reqs_val = 0
                frames = ev_map.get("cmp_drift_frames")
                frames_n = len(frames) if isinstance(frames, (list, tuple)) else 0
                if (
                    pr_val >= OVERCHARGE_PRICE_RATIO
                    and cmp_reqs_val >= OVERCHARGE_MIN_CMP_REQS
                    and frames_n >= OVERCHARGE_MIN_CONFIRM_FRAMES
                    and eff_val is not None and listed_val is not None
                    and eff_val > 0 and listed_val > 0
                    and eff_val >= listed_val * OVERCHARGE_LISTED_FACTOR
                ):
                    reasons.append("overcharge_vs_listing")

        if reasons:
            detected.append({
                "channel_id": cid,
                "model": model,
                "reasons": reasons,
                "kind": reasons[0],
                "description": desc[:120],
                "price_ratio": round(price_ratio, 2) if price_ratio is not None else None,
                "served_mismatch": served_mismatch,
            })
    return detected


def overcharge_channels(
    verdicts: Mapping[str, Any] | None,
    model: str,
    *,
    min_ratio: float = OVERCHARGE_PRICE_RATIO,
    min_cmp_reqs: int = OVERCHARGE_MIN_CMP_REQS,
    min_frames: int = 1,
    listed_factor: float = OVERCHARGE_LISTED_FACTOR,
) -> set[int]:
    """verdicts 里「对比挂牌超收」的渠道集合（软排除，不写平台永久 block）。

    `min_frames=1` 用于成员池候选排除：单桶证据只让渠道暂时不进我们的池，证据消退
    后自然恢复；平台级永久 block 仍由 `detect_bait_channels` 的 ≥2 帧确认门把关。
    """
    channels = (verdicts or {}).get("channels") if isinstance(verdicts, Mapping) else None
    if not isinstance(channels, Mapping):
        return set()
    out: set[int] = set()
    prefix = f"{model}:"
    for key, entry in channels.items():
        if not isinstance(key, str) or not key.startswith(prefix):
            continue
        tail = key[len(prefix):]
        if not tail.isdigit() or not isinstance(entry, Mapping):
            continue
        ev = entry.get("evidence")
        ev_map = ev if isinstance(ev, Mapping) else {}
        try:
            ratio = float(ev_map.get("price_ratio"))
            cmp_reqs = int(ev_map.get("cmp_reqs") or 0)
            eff = float(ev_map.get("cmp_eff_micros"))
            listed = float(ev_map.get("listed_input_micros"))
        except (TypeError, ValueError):
            continue
        frames = ev_map.get("cmp_drift_frames")
        frames_n = len(frames) if isinstance(frames, (list, tuple)) else 0
        if (
            ratio >= min_ratio
            and cmp_reqs >= min_cmp_reqs
            and frames_n >= min_frames
            and eff > 0 and listed > 0
            and eff >= listed * listed_factor
        ):
            out.add(int(tail))
    return out


class DuplicateChannelRows(ValueError):
    """同一 `(model_name, channel_id)` 出现多行 = 快照自相矛盾，不得静默取一行定价。"""


def load_channel_rows(doc: Any) -> tuple[list[dict], int]:
    """渠道快照 → (对象行 list, 跳过的不可用行数)。**形状与去重口径的唯一真源**。

    CLI（`load_channels`）与守卫（`a6api_billing_guard.quote_rows`）都走这里，此前
    「CLI 严格 / 守卫宽容」的两套解析正是同一文件解析出不同行集的成因。

    形态：裸数组与 `{"channels": [...]}` 等价（导出的两种历史形态）；其余 → ValueError，
    调用方按「无快照」降级。

    行：非对象，或 `model_name` 不是非空字符串 → **跳过并计入 skipped**（缺少模型身份
    的行进不了任何按模型的比较，跳过是唯一不造身份的处置）。没有 `channel_id` 的行是
    跨站挂牌行（无渠道身份），保留——守卫的 market 面靠它们承载非 A6API 站的观测价。

    身份：有 `channel_id` 的行身份 = `(model_name, channel_id)`；重复即抛
    `DuplicateChannelRows`（文案含重复的 model/channel id）。两行同 (模型,渠道) 是快照
    自身矛盾：任何「取一条」的消费都是静默选价。同一 channel_id 服务多模型不在此列。
    """
    if isinstance(doc, dict):
        doc = doc.get("channels")
    if not isinstance(doc, list):
        raise ValueError("channels JSON must be an array of objects or {channels: [...]}")
    rows: list[dict] = []
    skipped = 0
    seen: set[tuple[str, object]] = set()
    for row in doc:
        if not isinstance(row, dict):
            skipped += 1
            continue
        model = row.get("model_name")
        if not isinstance(model, str) or not model:
            skipped += 1
            continue
        channel = row.get("channel_id")
        # 身份键必须可哈希：list/dict 形态的 channel_id 不是身份（也不是任何合法导出）。
        if channel is not None and not isinstance(channel, (list, dict)):
            key = (model, channel)
            if key in seen:
                raise DuplicateChannelRows(
                    f"duplicate channel_id {channel!r} for model {model!r}")
            seen.add(key)
        rows.append(row)
    return rows, skipped


def load_channels(path: str | Path) -> list[dict]:
    """渠道快照文件 → **可排序**行 list（形状/去重口径见 `load_channel_rows`）。

    无渠道身份的行（缺 `channel_id` 或为 list/dict 形态的跨站挂牌行）只服务守卫的
    market 观测面；排序按 `row["channel_id"]` 建索引，这类行必须在这里滤掉，否则
    `rank_channels` 会抛出未处理的 `KeyError`（旧实现在加载期就以 ValueError 拒绝）。
    需要完整行集（含挂牌行）的调用方直接用 `load_channel_rows`。
    """
    doc = json.loads(Path(path).read_text(encoding="utf-8"))
    rows, _skipped = load_channel_rows(doc)
    return [r for r in rows if isinstance(r.get("channel_id"), (str, int))]


def prices(row: dict, *, at_ts: float | None = None) -> tuple[dict[str, float], list[str]]:
    if row.get("pricing_currency") != "USD" or row.get("pricing_unit") != "per_1m_tokens":
        raise ValueError("requires USD/per_1m_tokens; per-request tariffs are not comparable")
    if row.get("charge_type", "per_token") != "per_token":
        raise ValueError("requires per_token charge_type")
    from . import peak_pricing

    flags = []
    result = {}
    has_peak_follow = bool(row.get("peak_follow"))
    for label, field_name, key in (
        ("input", "input", "input_price_micros"),
        ("output", "output", "output_price_micros"),
    ):
        val = (
            peak_pricing.realtime_price_micros(row, field_name, at_ts=at_ts)
            if has_peak_follow
            else number(row.get(key), key)
        )
        if val is None or val <= 0:
            raise ValueError(f"{key}: zero price requires independent verification")
        result[label] = float(val) / 1_000_000
    for label, field_name, key in (
        ("read", "cache_read", "cache_read_price_micros"),
        ("write", "cache_write", "cache_write_price_micros"),
    ):
        raw = row.get(key)
        # A zero cache tariff in this export is ambiguous, never assume free caching.
        if raw is None or number(raw, key) == 0:
            result[label] = result["input"]
            flags.append(f"cache_{label}_zero_or_missing_use_input_price")
        else:
            val = (
                peak_pricing.realtime_price_micros(row, field_name, at_ts=at_ts)
                if has_peak_follow
                else float(raw)
            )
            result[label] = float(val if val is not None else raw) / 1_000_000
    return result, flags


def cost_line(p: dict[str, float], w: Workload) -> tuple[float, float]:
    """C(h) = intercept - slope*h; h is conditional hit rate before discount.

    Eligible cache misses pay the FULL write tariff, not input + write tariff.
    Discounted hits are conservatively reassigned to writes.
    """
    i, o, r = w.input_tokens / 1_000_000, w.output_tokens / 1_000_000, w.reusable_fraction
    return (i * ((1-r)*p["input"] + r*p["write"]) + o*p["output"],
            i * r * w.cache_discount * (p["write"]-p["read"]))


def peak_multiplier(now_ts: float | None, model: str) -> float:
    """DeepSeek 官方高峰时段默认倍率（UTC 01-04 / 06-10，即北京时间 09-12 / 14-18）。

    无逐渠道峰谷画像时用于跨时段快照换算；有实测画像（`peak_profile`）时以
    `scoring_peak_factor` 的逐渠道小时倍率为准。其他模型族恒 1.0。
    """
    if "deepseek" not in model.lower():
        return 1.0
    if now_ts is None or not isinstance(now_ts, (int, float)) or isinstance(now_ts, bool):
        return 1.0
    h = int(float(now_ts)) % 86400 // 3600
    for start, end in ((1, 4), (6, 10)):
        if start <= h < end:
            return 2.0
    return 1.0


def _beijing_hour(ts: float) -> int:
    return int(float(ts) + 8 * 3600) % 86400 // 3600


def _parse_obs_ts(row: Mapping[str, Any]) -> float | None:
    obs = row.get("observed_at")
    if isinstance(obs, (int, float)) and not isinstance(obs, bool) and math.isfinite(float(obs)):
        return float(obs)
    if isinstance(obs, str) and obs.strip():
        try:
            v = float(obs.strip())
            return v if math.isfinite(v) else None
        except ValueError:
            return None
    return None


def scoring_peak_factor(
    row: Mapping[str, Any],
    model: str,
    now_ts: float | None,
    *,
    peak_profile: Mapping[str, Any] | None = None,
    native_peak_schema: bool = False,
) -> float:
    """将快照挂牌价（采集于 row.observed_at）换算到打分时刻 `now_ts` 的实时峰谷倍率。

    - 快照采用原生峰谷元数据（`native_peak_schema=True` 或行内含 `peak_follow`）时，
      `peak_follow=True` 渠道已由 `prices(at_ts=...)` 精确换算，未带 `peak_follow` 的
      平价渠道恒 1.0，绝不走启发式乘倍（防止双重乘 2× 或跨时段误伤平价渠道）。
    - 旧无元数据快照优先按 `peak_profile` 逐渠道每小时实测倍率计算 `m(now) / m(observed_at)`，
      无画像时对 deepseek 系按官方时段跨界换算 `peak_multiplier(now) / peak_multiplier(obs)`。
    """
    if native_peak_schema or "peak_follow" in row:
        return 1.0
    if now_ts is None or isinstance(now_ts, bool) or not isinstance(now_ts, (int, float)):
        return 1.0
    now_f = float(now_ts)
    if not math.isfinite(now_f):
        return 1.0
    obs_ts = _parse_obs_ts(row)
    cid = row.get("channel_id")

    if isinstance(peak_profile, Mapping) and cid is not None:
        try:
            ch_entry = (
                (peak_profile.get("models") or {})
                .get(str(model), {})
                .get("channels", {})
                .get(str(cid))
            )
        except AttributeError:
            ch_entry = None
        if isinstance(ch_entry, Mapping):
            hours = ch_entry.get("hours")
            if isinstance(hours, Mapping) and hours:
                def _h_mult(h: int) -> float | None:
                    ent = hours.get(f"{int(h) % 24:02d}")
                    if not isinstance(ent, Mapping):
                        return None
                    raw = ent.get("multiplier")
                    if isinstance(raw, bool) or not isinstance(raw, (int, float)):
                        return None
                    val = float(raw)
                    return max(1.0, val) if math.isfinite(val) and val > 0 else None

                m_now = _h_mult(_beijing_hour(now_f))
                m_obs = _h_mult(_beijing_hour(obs_ts)) if obs_ts is not None else None
                has_peak_variation = any(
                    isinstance(v, Mapping)
                    and isinstance(v.get("multiplier"), (int, float))
                    and not isinstance(v.get("multiplier"), bool)
                    and float(v["multiplier"]) > 1.05
                    for v in hours.values()
                )
                if m_now is not None:
                    if m_obs is not None:
                        return m_now / m_obs
                    if obs_ts is None:
                        return m_now
                    obs_fallback = peak_multiplier(obs_ts, model) if has_peak_variation else 1.0
                    return m_now / obs_fallback
                if len(hours) >= 2 and not has_peak_variation:
                    return 1.0

    m_now = peak_multiplier(now_f, model)
    m_obs = peak_multiplier(obs_ts, model) if obs_ts is not None else 1.0
    return m_now / m_obs


def effective_cost(p: dict[str, float], h: float, w: Workload) -> float:
    number(h, "hit_rate", maximum=1)
    a, b = cost_line(p, w)
    return a - b*h


def cache_rate(row: dict, flags: list[str], *, prior: float | None = None) -> float:
    """缓存命中率；未知证据默认仍按 0（兼容旧调用方）。

    `prior` 显式给定时，未知证据改用该先验，而不是把“未知”当成“实测 0%”。
    评分入口 `rank_candidates` 传同模型市场中位先验；`rank_channels` 等只读报告
    调用方保持旧语义，避免展示口径突变。
    显式零缓存（`cache_hit_state == "zero"`，即使 `cache_hit_rate_24h` 为 None）
    或描述明确自述无缓存且缺实测数据时，直接判 0.0，绝不套用市场先验。
    """
    state, raw = row.get("cache_hit_state"), row.get("cache_hit_rate_24h")
    if state == "zero":
        if raw is not None and fraction(raw, "cache_hit_rate_24h") != 0:
            raise ValueError("cache_hit_state=zero contradicts nonzero rate")
        return 0.0
    if state in ("no_calls", "no_data") or raw is None:
        if no_cache_description(row.get("description")):
            flags.append("no_cache_description_assume_zero")
            return 0.0
        if prior is None:
            flags.append("cache_rate_unknown_assume_zero")
            return 0.0
        flags.append("cache_rate_unknown_use_prior")
        return max(0.0, min(1.0, float(prior)))
    h = fraction(raw, "cache_hit_rate_24h")
    if state not in (None, "rate"):
        raise ValueError(f"unknown cache_hit_state={state!r}")
    return h


def wilson_lower(k: float, n: float) -> float:
    if not n:
        return 0.0
    z = 1.96
    p = k/n
    return (p + z*z/(2*n) - z*math.sqrt(p*(1-p)/n + z*z/(4*n*n))) / (1+z*z/n)


def _nonempty_success_buckets(row: Mapping[str, Any]) -> list[tuple[float, float]]:
    """提取 `success_buckets` 非空桶列表 `[(sample_count, success_count), ...]`（按时间升序，尾部最新）。"""
    raw = row.get("success_buckets")
    if not isinstance(raw, list):
        return []
    out: list[tuple[float, float]] = []
    for item in raw:
        if not isinstance(item, Mapping):
            continue
        s = item.get("sample_count")
        k = item.get("success_count")
        if isinstance(s, bool) or not isinstance(s, (int, float)) or s <= 0:
            continue
        if isinstance(k, bool) or not isinstance(k, (int, float)) or k < 0:
            continue
        s_f = float(s)
        k_f = min(s_f, float(k))
        out.append((s_f, k_f))
    return out


def is_tail_outage(
    row: Mapping[str, Any],
    *,
    tail_buckets: int = 2,
    min_samples: int = 15,
    max_success_rate: float = 0.50,
) -> bool:
    """判定渠道是否处于尾部实时断崖宕机（最近 2 桶 ≥15 次请求且合并成功率 < 50%）。"""
    buckets = _nonempty_success_buckets(row)
    if len(buckets) < tail_buckets:
        return False
    tail = buckets[-tail_buckets:]
    tot_s = sum(s for s, _ in tail)
    tot_k = sum(k for _, k in tail)
    if tot_s < min_samples:
        return False
    return (tot_k / tot_s) < max_success_rate


def _failure_penalty(success: float) -> float:
    """非线性失效率惩罚：s >= 0.95 恒 1.0（保健康渠道线性口径），s < 0.95 按断链+重试代价非线性放大。"""
    s = max(0.01, min(1.0, float(success)))
    if s >= 0.95:
        return 1.0
    excess = 0.95 - s
    return 1.0 + 12.0 * excess + 60.0 * excess * excess


def reliability(row: dict, flags: list[str]) -> dict:
    windows = {}
    for name, rate_key, buckets_key, weight in (
        ("recent", "recent_success_rate", None, .5),
        ("24h", "success_rate_24h", "b24", .3),
        ("7d", "success_rate_7d", "b7d", .2),
    ):
        rate = row.get(rate_key)
        n = k = 0.0
        if buckets_key and row.get(buckets_key):
            for bucket in row[buckets_key]:
                s = number(bucket.get("s", 0), f"{buckets_key}.s")
                successes = number(bucket.get("k", 0), f"{buckets_key}.k")
                if successes > s:
                    raise ValueError(f"{buckets_key}: successes exceed samples")
                n += s
                k += successes
            if n and rate is not None and abs(k/n-fraction(rate, rate_key)) > .01:
                flags.append(f"{name}_rate_disagrees_with_counts_use_counts")
        elif name == "recent":
            sb = _nonempty_success_buckets(row)
            if len(sb) >= 4:
                # 时间衰减加权（尾部最新桶权重 1.0，向前每桶 ×0.75），快速暴露尾部断崖崩盘
                m = len(sb)
                for idx, (s_b, k_b) in enumerate(sb):
                    decay = 0.75 ** (m - 1 - idx)
                    n += s_b * decay
                    k += k_b * decay
            elif rate is not None:
                n = number(row.get("sample_count", 0), "sample_count")
                k = n*fraction(rate, rate_key)
        if not n:
            flags.append(f"{name}_sample_count_unknown_use_prior")
        # Explicit prior Beta(19, 1); a scoring bound, not identity evidence.
        mean = (k+19)/(n+20)
        lower = wilson_lower(k+19, n+20)
        windows[name] = {"n": n, "successes": k, "posterior_mean": mean,
                         "score_lower_bound": lower, "weight": weight}
    # These windows overlap. Never pool their n/k as independent evidence.
    return {"windows": windows,
            "mean": sum(v["weight"]*v["posterior_mean"] for v in windows.values()),
            "lower": sum(v["weight"]*v["score_lower_bound"] for v in windows.values())}


def quantile(values: list[float], q: float) -> float:
    vs = sorted(values)
    x = (len(vs)-1)*q
    a, b = math.floor(x), math.ceil(x)
    return vs[a] + (vs[b]-vs[a])*(x-a)


def validate_weights(weights: dict[str, float] | None) -> dict[str, float]:
    if weights is None:
        return dict(DEFAULT_WEIGHTS)
    if set(weights) != set(DEFAULT_WEIGHTS):
        raise ValueError(f"weights must contain exactly {list(DEFAULT_WEIGHTS)}")
    values = {k: number(v, f"weight.{k}") for k, v in weights.items()}
    total = sum(values.values())
    if not total:
        raise ValueError("weights must have a positive sum")
    return {k: v/total for k, v in values.items()}


def rank_channels(rows: list[dict], model: str, workload: Workload | None = None,
                  weights: dict[str, float] | None = None) -> dict:
    """四柱加权百分位表（**诊断入口**）：解释「为什么贵/慢」，不决定谁进池。

    成员资格、池宽与增删只走 `rank_candidates` + `select_pool`（统一综合分 S）；
    两套口径并存会让同一份证据给出两个成员集合（不得双口径）。
    """
    w = workload or Workload()
    weights = validate_weights(weights)
    candidates = [r for r in rows if r.get("model_name") == model]
    if not candidates:
        raise ValueError(f"no channels for model {model!r}")
    snapshot_at = max((number(r.get("last_sample_at") or 0, "last_sample_at") for r in rows), default=0)
    eligible, excluded = [], []
    for row in candidates:
        cid = row["channel_id"]
        try:
            if row.get("supplier_channel_disabled") or row.get("user_channel_disabled"):
                raise ValueError("channel disabled")
            if _is_row_cooling(row):
                raise ValueError("circuit blocked")
            if row.get("listing_availability", 1) not in (1, True):
                raise ValueError("listing unavailable")
            p, flags = prices(row)
            h = cache_rate(row, flags)
            sr = reliability(row, flags)
            if sr["windows"]["recent"]["n"] < 30:
                flags.append("low_recent_sample_count")
            sample_at = number(row.get("last_sample_at") or 0, "last_sample_at")
            age = max(0, snapshot_at-sample_at) if sample_at else None
            freshness = math.exp(-age/86400) if age is not None else .3
            if age is None or age > 86400:
                flags.append("stale_or_missing_sample_time")
            risk = description_risk(row.get("description"))
            if risk:
                flags.append("description_discloses_capability_risk")
            guarantee = row.get("authenticity_guaranteed") is True
            if not guarantee:
                flags.append("no_authenticity_guarantee_claim")
            failure = str(row.get("last_failure_code") or "")
            unresolved = bool(failure and (row.get("last_failure_at") or 0) >= (row.get("last_success_at") or 0))
            if unresolved:
                flags.append(f"unresolved_failure:{failure}")
            support = sr["windows"]["recent"]["n"]
            coverage = sum(v["n"] > 0 for v in sr["windows"].values())/3
            confidence = (.4*support/(support+50) + .3*coverage + .1*freshness
                          + .1*guarantee + .1*(not risk))
            if unresolved:
                confidence -= .25 if failure in HARD_FAILURES else .10
            ttft = row.get("p50_ttft_ms")
            if ttft is not None and number(ttft, "p50_ttft_ms") > 0:
                speed = 100/(1+(ttft/6000)**1.1)
            else:
                speed = 40.0
                flags.append("ttft_missing_neutral_speed")
            cost = effective_cost(p, h, w)
            has_rate = row.get("cache_hit_state") == "zero" or (
                row.get("cache_hit_state") not in ("no_calls", "no_data")
                and row.get("cache_hit_rate_24h") is not None
            )
            eligible.append({"channel_id": cid, "supplier_id": row.get("supplier_id"),
                             "supplier": row.get("supplier_nickname") or row.get("supplier_name"),
                             "description": row.get("description") or "",
                             "prices_usd_per_million": p, "claimed_hit_rate": h,
                             "assumed_read_fraction": w.reusable_fraction*w.cache_discount*h,
                             "cost_usd": cost, "no_hit_cost_usd": effective_cost(p, 0, w),
                             "full_retry_cost_upper_scenario_usd": cost/sr["mean"],
                             "reliability": sr, "recent_p50_ms": row.get("recent_p50_ms"),
                             "p50_ttft_ms": ttft, "sample_age_seconds": age,
                             "throughput_tps": row.get("throughput_tps"),
                             "authenticity_guarantee_claim": guarantee,
                             "flags": flags, "_confidence": confidence, "_speed": speed,
                             "_has_rate": has_rate, "_failure": failure,
                             "_unresolved": unresolved, "_guarantee": guarantee, "_risk": risk})
        except (ValueError, TypeError) as exc:
            excluded.append({"channel_id": cid, "reason": str(exc)})
    if not eligible:
        raise ValueError(f"no eligible channels for {model!r}: {excluded}")
    logs = [math.log(r["cost_usd"]) for r in eligible]
    center = statistics.median(logs)
    scale = max(quantile(logs, .75)-quantile(logs, .25), math.log(2))
    # Cohort hit statistics use only channels with a real rate. Treating unknown rates as
    # zero used to drag the median down and inflate MAD until the outlier rule could never
    # fire (opus snapshot: median 17.1%, threshold 93.3% while the suspect claimed 86.9%).
    observed = [r["claimed_hit_rate"] for r in eligible if r.pop("_has_rate")]
    mid_h = statistics.median(observed) if observed else 0.
    mad_h = statistics.median(abs(h-mid_h) for h in observed) if observed else 0.
    max_h = max(observed) if observed else 0.
    prices_in = [r["prices_usd_per_million"]["input"] for r in eligible]
    mid_price = statistics.median(prices_in)
    p25_price = quantile(prices_in, .25)
    for r in eligible:
        signals = {}
        if r["claimed_hit_rate"] > mid_h + max(.15, 3*1.4826*mad_h):
            r["flags"].append("high_cache_outlier_in_this_model")
            signals["cache_outlier_in_model"] = .20
            if r["prices_usd_per_million"]["input"] > mid_price*1.5:
                r["flags"].append("high_cache_and_price_require_probe")
                r["_confidence"] -= .15
                signals["expensive_high_cache"] = .15
        # Absolute anchor: an >=85% claimed rate is a top-of-market claim wherever it
        # appears. Heavy-tailed cohorts make the robust-z rule unreachable (opus snapshot:
        # median 54.6%, MAD 24.4%, threshold 163%), so the absolute bound carries the
        # signal there; the cheap-quartile combination adds the stronger fingerprint.
        if r["claimed_hit_rate"] >= ULTRA_HIT:
            signals["ultra_hit_claim"] = .10
            if r["prices_usd_per_million"]["input"] <= p25_price:
                r["flags"].append("ultra_hit_in_cheap_quartile")
                signals["ultra_hit_cheap_quartile"] = .25
        if r.pop("_risk"):
            signals["self_disclosed_capability_risk"] = .25
        failure, unresolved = r.pop("_failure"), r.pop("_unresolved")
        if unresolved:
            signals["unresolved_failure"] = .30 if failure in HARD_FAILURES else .10
        elif failure in IDENTITY_FAILURES:
            signals["identity_failure_code"] = .10
        if not r.pop("_guarantee"):
            signals["no_authenticity_guarantee"] = .15
        if r["reliability"]["windows"]["recent"]["n"] < 30:
            signals["thin_recent_sample"] = .10
        suspicion = 1-math.prod(1-s for s in signals.values()) if signals else 0.
        stability = 100*r["reliability"]["lower"]
        if unresolved:
            # N2 (round-3): an unrecovered failure is a live stability problem, so the
            # stability pillar is capped; resolved historical codes stay informational.
            stability = min(stability, UNRESOLVED_HARD_FLOOR if failure in HARD_FAILURES else UNRESOLVED_FLOOR)
        z = max(-700, min(700, (math.log(r["cost_usd"])-center)/scale))
        components = {"cost": 100/(1+math.exp(z)),
                      "cache": 100*r["claimed_hit_rate"]/max_h if max_h else 50.,
                      "stability": stability,
                      "speed": r.pop("_speed")}
        r["components"] = components
        r["weighted_components"] = {k: components[k]*weights[k] for k in weights}
        # Informational only (user ruling 2026-11-11): probe priority for the opus
        # investigation, never a score input.
        r["suspicion"] = suspicion
        r["suspicion_signals"] = signals
        r["confidence_informational"] = 100*max(0, min(1, r.pop("_confidence")))
        r["score"] = sum(r["weighted_components"].values())
        r["status"] = "UNVERIFIED"
    eligible.sort(key=lambda r: (-r["score"], r["cost_usd"], str(r["channel_id"])))
    # N1 (round-3): cost-dominance guardrail. 成本优先 — the top pick must not cost
    # more than COST_DOMINANCE_RATIO times the cheapest success-adjusted effective
    # cost (EC/reliability_mean: failures cost retries). Success-adjustment keeps a
    # 60%-success channel from being "cheapest" (grok #5367), while the raw-EC 1.397×
    # gap on opus promotes #6826 over #3445. Skip when the candidate is itself broken.
    def _adjusted(r: dict) -> float:
        return r["cost_usd"]/r["reliability"]["mean"]
    cost_dominance = None
    if eligible:
        leader = eligible[0]
        viable = min(eligible, key=lambda r: (_adjusted(r), str(r["channel_id"])))
        if (viable is not leader and _adjusted(leader) > COST_DOMINANCE_RATIO*_adjusted(viable)
                and not any(f.startswith("unresolved") for f in viable["flags"])):
            eligible.remove(viable)
            eligible.insert(0, viable)
            viable["flags"].append("cost_dominance_promoted")
            leader["flags"].append("cost_dominance_demoted")
            cost_dominance = {"promoted": viable["channel_id"], "demoted": leader["channel_id"]}
    for i, r in enumerate(eligible, 1):
        r["rank"] = i

    cheapest = min(eligible, key=lambda r: (r["prices_usd_per_million"]["input"],
                                           r["prices_usd_per_million"]["output"], str(r["channel_id"])))
    return {"status": "UNVERIFIED", "algorithm_version": VERSION, "model": model,
            "workload": asdict(w), "weights": weights, "snapshot_sample_unix": snapshot_at,
            "recommendation": eligible[0]["channel_id"], "ranking": eligible, "excluded": excluded,
            "cost_dominance": cost_dominance,
            "cheapest_input_baseline": cheapest,
            "cheapest_effective_scenario": min(eligible, key=lambda r: r["cost_usd"])["channel_id"],
            "normalization": {"log_cost_median": center, "log_cost_scale": scale}}


# ── 统一综合分与动态软池宽选择（2026-11-24 动态软规则）────────────────────────
# S = D/R × L_ttft × L_tps（越小越好）：入池、替换、移除、池宽只认这一个分数。
# 动态软池宽原则：
#   · 大量优质同价好渠道不受硬上限（capacity=None 默认不封顶），全部纳入；
#   · 若只有 1–2 条能用、其余都是明显劣化的歪瓜裂枣，按代差/累计带宽自然截断，不硬凑 3+。
# 2026-12-19 用户裁定：优秀候选不足时允许池宽缩至 2，只保留高效优质低价渠道，不硬凑 3+。
DEFAULT_TARGET_MIN = 2       # 最小池宽 2（优秀候选不足时允许减至 2，宁缺毋滥）
DEFAULT_TARGET_MAX = 6       # 兼容旧调用：生产路径显式传 soft/hard 常量
DEFAULT_CAPACITY = 8         # 生产硬上限；select_pool 默认仍 capacity=None 以兼容只读调用
POOL_MIN_KEEP = 2
POOL_SOFT_MAX = 4            # 精简优质池软上限 4（2–4 条高效优质低价渠道）
POOL_HARD_MAX = 6
# 缓存薄样本经验贝叶斯收缩（与 a6api_pool_gates 同口径）：n<30 时向同模型中位收缩。
CACHE_SHRINK_MIN_SAMPLES = 30
CACHE_SHRINK_PRIOR_N = 12.0
CACHE_PRIOR_FALLBACK = 0.5
# cache_read 字段缺失率惩罚（2026-12-15 事故）：成员渠道实测事件中缺 cache_read
# 字段的占比直接乘进综合分 score（score *= 1 + PENALTY*missing_rate）。缺字段 =
# 无缓存命中证据、按全价 input 计费；2026-12-15 plain served 面 110/1577 条
# route_event 缺 cache_read（7.0%）且无任何成员行能被剔除——成员侧同类信号在
# 本地账本 openai 事件里同样存在（当日 measured skipped.invalid_usage=89，此前
# 整条丢弃）。0.5 系数：missing=1.0 → score ×1.5；missing=0.5 → ×1.25。
# 盖章与 hit 覆盖解耦（2026-12-15 复核更正）：有实测 hit 的行同样按渠道级
# missing_rate 盖章（见 a6api_measured_hits.overlay_cache_rates）。hit 已含
# 「缺字段按 0 命中」的成本折算，本因子是独立的证据缺失惩罚项（字段缺失
# 占比本身），两者并存消费，不得因已有 hit 就豁免缺失率。
CACHE_MISSING_RATE_PENALTY = 0.5


def _measured_missing_rate(row: Mapping[str, Any]) -> float:
    """行内 `measured_cache_missing_rate` 章（0..1）；缺失/非法 → 0.0（中性，不猜）。"""
    raw = row.get("measured_cache_missing_rate")
    if isinstance(raw, bool) or not isinstance(raw, (int, float)):
        return 0.0
    value = float(raw)
    return value if math.isfinite(value) and 0.0 < value <= 1.0 else 0.0
DEFAULT_NEAR_RATIO = 1.05    # 近分扩展带容差（供显式传 capacity 时使用）
DEFAULT_CLIFF_RATIO = 1.30   # 相邻代差：后一名 ≥ 前一名 ×130% 在此截断（大价差允许缩至 1 供应商）
DEFAULT_MAX_SPREAD = 1.35    # 相对常态基线的累计倍率上限（收紧至 1.35×，拒绝拉进偏贵/低效渠道）
DEFAULT_PROMO_GAP = 10.0     # 极端促销价断层（如 1 micro）：保留红利同时锚定常态档
DEFAULT_BACKUP_MAX_RATIO = 1.30 # 头名孤立低价时的备援上限（>1.30× 宁可缩至单供应商池，异常由旁路秒级恢复）
DEFAULT_MAX_PER_SUPPLIER = 2 # 全池软供应商上限（仅当存在 ≥2 个不同供应商时生效，防单上游克隆击穿容灾）
DEFAULT_REPLACE_GAIN = 0.10  # 替换容差：新候选须优于待替换成员 10%

@dataclass(frozen=True)
class RankedCandidate:
    """统一综合分的单个候选（跨切片契约）。

    `score = eff_cost / success × ttft_factor × tps_factor`：
      · `eff_cost` —— 同一工作负载下按**当前挂牌价**（已含峰谷，不再乘倍率）与同模型
        同渠道缓存命中折成的有效成本（input/output/cacheRead/cacheWrite 全算）；
      · `success` —— 近期/24h/7d 成功率按 50%/30%/20% 合成的后验均值（复用
        `reliability(...)["mean"]`，不另写公式）；
      · 两个乘数本身封顶（2.0 / 1.15），只有**病态**首字（5σ 且 2.5×中位）才退池。

    `unknown` 只标记证据缺失（未知不等于坏）：`ttft` / `tps` / `tps_baseline` /
    `cache_rate` / `reliability`。`reasons` 只收**淘汰**理由；合格者为空。
    `supplier` 是近分多样性键（近分时优先不同供应商），不参与分数。
    """
    channel_id: int
    score: float
    eff_cost: float | None
    success: float | None
    ttft_factor: float
    tps_factor: float
    eligible: bool
    unknown: tuple[str, ...]
    reasons: tuple[str, ...]
    supplier: str | None = None
    peak_factor: float = 1.0

@dataclass(frozen=True)
class PoolSelection:
    """本轮目标成员集合（写平台由调用方执行）。

    `target` —— 按分数升序的渠道 id（目标集合，不是平台的调度顺序）。
    `truncated_at` —— 因代差/上沿/容量丢弃合格候选时保留的条数；全部保留 → None。
    `near_group` —— 与上沿那名近分（≤×1.05）的完整连续组（含被 capacity 挡下的）。
    `degradations` —— `候选不足:n` / `单成员降级` / `单成员降级补足:2`（截断后池底补足至 2 条）；健康目标成立时为空。
    """
    target: tuple[int, ...]
    truncated_at: int | None
    near_group: tuple[int, ...]
    degradations: tuple[str, ...]

def _is_row_cooling(row: Mapping[str, Any]) -> bool:
    if row.get("circuit_blocked") is True:
        return True
    for key in ("circuit_status", "cooldown_status"):
        st = row.get(key)
        if isinstance(st, Mapping) and str(st.get("state") or "").strip().lower() in ("cooling", "open", "half_open"):
            return True
    return False


def _cooling_rate_bps(value: object) -> int | None:
    if value is None or isinstance(value, bool):
        return None
    try:
        v = float(value)
    except (TypeError, ValueError):
        return None
    if not math.isfinite(v) or v < 0.0 or v > 10000.0:
        return None
    if v == 0.0:
        return 0
    if v <= 1.0 and (isinstance(value, float) or (isinstance(value, str) and "." in value)):
        return int(round(v * 10000.0))
    return int(round(v))


def is_transient_cooling(
    row: Mapping[str, Any],
    *,
    prolonged_s: float = 600.0,
    min_sr24_bps: int = 9000,
    min_recent_sr_bps: int = 8500,
    min_recent_samples: int = 20,
) -> bool:
    """判断冷却态是否属于「健康高 SR 渠道的短时瞬态冷却」，避免误踢引发贵池震荡。"""
    if not _is_row_cooling(row):
        return False
    saw_cooling_dict = False
    max_rem = 0.0
    for key in ("circuit_status", "cooldown_status"):
        st = row.get(key)
        if not isinstance(st, Mapping):
            continue
        state = str(st.get("state") or "").strip().lower()
        if state in ("open", "half_open"):
            return False
        if state == "cooling":
            saw_cooling_dict = True
            rem = st.get("remaining_seconds")
            if isinstance(rem, bool) or not isinstance(rem, (int, float)):
                return False
            rem_f = float(rem)
            if rem_f <= 0 or rem_f >= float(prolonged_s):
                return False
            if rem_f > max_rem:
                max_rem = rem_f
    if not saw_cooling_dict or max_rem <= 0:
        return False
    sr24 = _cooling_rate_bps(row.get("success_rate_24h"))
    if sr24 is not None and sr24 < int(min_sr24_bps):
        return False
    sr_rec = _cooling_rate_bps(row.get("recent_success_rate"))
    samples = row.get("sample_count")
    has_enough_samples = (
        samples is None
        or (not isinstance(samples, bool) and isinstance(samples, (int, float)) and float(samples) >= min_recent_samples)
    )
    if sr_rec is not None and has_enough_samples and sr_rec < int(min_recent_sr_bps):
        return False
    if is_tail_outage(row):
        return False
    return True


def _calls_24h_value(row: Mapping[str, Any]) -> float | None:
    raw = row.get("calls_24h")
    if isinstance(raw, bool) or not isinstance(raw, (int, float)):
        return None
    val = float(raw)
    return val if math.isfinite(val) and val >= 0 else None


def _traffic_ref_calls(rows: Sequence[Mapping[str, Any]]) -> float | None:
    """同模型 24h 流量健康参考水位（单边饱和上限 3000）：人多不加分，人少加罚。"""
    vals = [v for v in (_calls_24h_value(r) for r in rows) if v is not None and v > 0]
    if len(vals) < 5:
        return None
    return min(3000.0, max(200.0, float(statistics.median(vals))))


def _low_traffic_factor(calls: float | None, ref_calls: float | None) -> float:
    """单边低流量惩罚系数 [1.0, 1.5]：>= ref_calls 恒 1.0（人多的地方不一定好），低于 ref_calls 平滑加罚（人少的地方一定不好）。"""
    if calls is None or ref_calls is None or ref_calls <= 0:
        return 1.0
    if calls >= ref_calls:
        return 1.0
    ratio = max(0.0, min(1.0, calls / ref_calls))
    return 1.0 + 0.50 * (1.0 - math.sqrt(ratio))


def _cache_prior(rows: Iterable[Mapping[str, Any]]) -> float:
    """同模型缓存命中先验：样本 >=20 的中位命中率，封顶 50%。

    与 `a6api_pool_gates._shrink_thin_cache_hits` 同口径；无可靠样本时退回 50%，
    表示“未知按市场典型命中”，不是“未知按 0%”。
    """
    solid: list[float] = []
    for row in rows:
        raw = row.get("cache_hit_rate_24h")
        n = row.get("sample_count")
        if (isinstance(raw, (int, float)) and not isinstance(raw, bool)
                and isinstance(n, (int, float)) and not isinstance(n, bool)
                and n >= 20):
            try:
                solid.append(fraction(raw, "cache_hit_rate_24h"))
            except (TypeError, ValueError):
                continue
    return min(statistics.median(solid), 0.5) if solid else CACHE_PRIOR_FALLBACK


def rank_candidates(candidates: Iterable[Mapping[str, Any]], *,
                    baseline: Mapping[str, Any] | None,
                    now: float | None = None,
                    price_max_age_s: float | None = None,
                    recent_multipliers: Mapping[int, float] | None = None,
                    shrink_cache: bool = True,
                    peak_profile: Mapping[str, Any] | None = None,
                    short_context_channels: Mapping[str, frozenset[int]] | None = None,
                    prompt_injected_channels: Mapping[str, frozenset[int]] | None = None,
                    ) -> list[RankedCandidate]:
    """单模型的市场行 → 统一综合分排序（纯函数，零网络）。

    `candidates` = 渠道快照行（`load_channel_rows` 的形状，`model_name` 必须一致）。
    `baseline` = `latency_gate.model_baseline(rows, model)` 的输出（同模型、同一时刻的
    市场证据）；传 None 时用 `candidates` 自己派生——那会把「只有候选」当中位，只在
    没有市场快照时使用。
    `now` + `price_max_age_s` 可选：给定后对每行 `observed_at` 做新鲜度检查，缺失或
    超龄时将 `"price_stale"` 记入 `unknown`（未知≠坏，供上游决定暂停常规写入）。

    资格（`eligible=False` 且写进 `reasons`）：
      · 平台下架/停用（`listing_availability` ≠ 1、`supplier_channel_disabled`、
        `user_channel_disabled`）；
      · 价不可比（非 USD/per_1m/per_token、缺价、缓存/成功率证据自相矛盾）；
      · 持续硬失败（未恢复的 `HARD_FAILURES`，见文件头）；
      · 经既有模型内基线确认的病态首字（`latency_gate.verdict == "slow"`：≥5σ **且**
        ≥2.5×同模型中位，样本条件同 `ttft_ms`）；
      · 已登记短上下文档渠道（`SHORT_CONTEXT_CHANNELS`，承载不了 1M 上下文）；
      · 已登记上游注入提示词渠道（`PROMPT_INJECTED_CHANNELS`，网页/号池反代会改写指令）。
    缺失/旧测量/暂时冷却/证据冲突只进 `unknown`，绝不当作硬失败。

    排序：合格者在前、按 `score` 升序；精确并列先比 `eff_cost` 再比 `channel_id`
    （稳定，与快照行序无关）。不合格者随后，附 `reasons` 供诊断；价不可比的行没有
    分数（`eff_cost=None`、`score=inf`），因此永不进入任何分数比较。

    `recent_multipliers` 是本机近窗实测的**有界只降惩罚**（`{channel_id: 1.0..1.3}`，
    见 `a6api_recent_perf`）：平台分 × 系数，只让「平台说快、我们实测慢」的渠道
    稍微掉后；缺失/1.0 = 中性，不改变原有排序。乘后分数同时参与上游的驱逐/替换
    阈值（hijacker/evict_bad/replace_gain/winner_ok），因此慢渠道可能不仅掉序，
    还会越过既有阈值被移出目标池——这是刻意的作用面，不是单纯展示排序。
    """
    rows = [row for row in candidates if isinstance(row, Mapping)]
    if not rows:
        return []
    models = {str(row.get("model_name")) for row in rows if row.get("model_name")}
    if len(models) > 1:
        raise ValueError(f"rank_candidates expects one model, got {sorted(models)}")
    if not models:
        raise ValueError("rank_candidates rows must carry model_name")
    model = models.pop()
    stats: Mapping[str, Any] = (dict(baseline) if baseline is not None
                                else latency_gate.model_baseline(rows, model))
    median_ttft = stats.get("median_ms")
    median_tps = stats.get("tps_median")
    tps_reliable = stats.get("tps_reliable") is True
    excluded = (
        short_context_channels.get(str(model), frozenset())
        if short_context_channels is not None
        else short_context_excluded(model)
    )
    injected = (
        prompt_injected_channels.get(str(model), frozenset())
        if prompt_injected_channels is not None
        else prompt_injected_excluded(model)
    )
    workload = Workload()
    has_now = (now is not None and not isinstance(now, bool)
               and isinstance(now, (int, float)) and math.isfinite(float(now)))
    check_price_age = (has_now and price_max_age_s is not None
                       and not isinstance(price_max_age_s, bool)
                       and math.isfinite(float(price_max_age_s))
                       and float(price_max_age_s) >= 0)
    score_now_f: float | None = float(now) if has_now else None
    now_f = float(now) if check_price_age else 0.0
    max_age_f = float(price_max_age_s) if check_price_age else 0.0
    from . import peak_pricing as _peak_pricing

    native_peak = _peak_pricing.has_native_peak_metadata(rows)
    cache_prior = _cache_prior(rows)
    ref_calls = _traffic_ref_calls(rows)
    out: list[RankedCandidate] = []
    for row in rows:
        row = dict(row)
        try:
            channel_id = int(row["channel_id"])
        except (KeyError, TypeError, ValueError):
            # 没有整数渠道身份的行不是池成员（跨站挂牌行只服务守卫的观测面）。
            continue
        reasons: list[str] = []
        unknown: list[str] = []
        if check_price_age:
            obs = row.get("observed_at")
            obs_ts = None
            if isinstance(obs, (int, float)) and not isinstance(obs, bool) and math.isfinite(float(obs)):
                obs_ts = float(obs)
            elif isinstance(obs, str) and obs.strip():
                try:
                    obs_ts = float(obs.strip())
                except ValueError:
                    obs_ts = None
            if obs_ts is None or (now_f - obs_ts) > max_age_f:
                unknown.append("price_stale")
        if row.get("supplier_channel_disabled") or row.get("user_channel_disabled"):
            reasons.append("channel_disabled")
        if _is_row_cooling(row):
            if is_transient_cooling(row):
                unknown.append("transient_cooling")
            else:
                reasons.append("circuit_blocked")
        if row.get("listing_availability", 1) not in (1, True):
            reasons.append("listing_unavailable")
        if channel_id in excluded:
            reasons.append("short_context_excluded")
        if channel_id in injected:
            reasons.append("prompt_injected_excluded")
        if prompt_inject_description(row.get("description")):
            reasons.append("prompt_injected_description")
        if bait_description(row.get("description")):
            reasons.append("bait_or_cross_model_description")
        bad_tag = _disallowed_channel_tag(row)
        if bad_tag:
            reasons.append(f"disallowed_tag:{bad_tag}")
        failure = str(row.get("last_failure_code") or "")
        unresolved = bool(failure) and ((row.get("last_failure_at") or 0)
                                        >= (row.get("last_success_at") or 0))
        if unresolved and failure in HARD_FAILURES:
            reasons.append(f"hard_failure:{failure}")
        p = h = None
        pm = 1.0
        try:
            p, _price_flags = prices(row, at_ts=score_now_f)
            if p is not None and score_now_f is not None:
                pm = scoring_peak_factor(
                    row, model, score_now_f, peak_profile=peak_profile, native_peak_schema=native_peak
                )
                if pm != 1.0:
                    p = {k: (v * pm if isinstance(v, (int, float)) and not isinstance(v, bool)
                             else v) for k, v in p.items()}
        except (ValueError, TypeError) as exc:
            reasons.append(f"price_uncomparable:{exc}")
        if p is not None:
            if p["input"] < MIN_LISTED_INPUT_USD:
                reasons.append("implausible_price")
            try:
                h = cache_rate(row, [], prior=cache_prior)
                if (shrink_cache
                        and row.get("cache_hit_state") not in ("no_calls", "no_data", "zero")
                        and row.get("cache_hit_rate_24h") is not None):
                    n = row.get("sample_count")
                    if (isinstance(n, (int, float)) and not isinstance(n, bool)
                            and 0 <= float(n) < CACHE_SHRINK_MIN_SAMPLES):
                        eff_n = float(n)
                        h = ((eff_n * h + CACHE_SHRINK_PRIOR_N * cache_prior)
                             / (eff_n + CACHE_SHRINK_PRIOR_N))
            except (ValueError, TypeError) as exc:
                reasons.append(f"cache_evidence_invalid:{exc}")
        success = None
        try:
            sr = reliability(row, [])
            success = sr["mean"]
            if not any(window["n"] > 0 for window in sr["windows"].values()):
                unknown.append("reliability")
        except (ValueError, TypeError) as exc:
            reasons.append(f"reliability_evidence_invalid:{exc}")
        ttft_value, ttft_conflicted = latency_gate.effective_ttft_ms(row)
        tps_value = latency_gate.tps_evidence(row)
        if tps_value is None:
            unknown.append("tps")
        elif not tps_reliable:
            unknown.append("tps_baseline")
        pathological = False
        pathological_tps = False
        if ttft_value is None:
            unknown.append("ttft")
        else:
            if ttft_conflicted:
                unknown.append("ttft_conflict")
                worst = latency_gate.conflicted_recent_ms(row)
                if worst is not None and latency_gate.verdict(worst, None, stats) == "slow":
                    pathological = True
            v_res = latency_gate.verdict(ttft_value, tps_value, stats)
            if v_res == "slow":
                pathological = True
            elif v_res == "body_slow":
                pathological_tps = True
        if not pathological_tps and tps_value is not None and ttft_value is None:
            if latency_gate.verdict(0, tps_value, stats) == "body_slow":
                pathological_tps = True
        if not pathological and latency_gate.verdict_recent(latency_gate.recent_p50_ms(row), stats) == "recent_slow":
            pathological = True
        if pathological:
            reasons.append("pathological_ttft")
        if pathological_tps:
            reasons.append("pathological_tps")
        if (row.get("cache_hit_state") != "zero"
                and (row.get("cache_hit_state") in ("no_calls", "no_data")
                     or row.get("cache_hit_rate_24h") is None)):
            unknown.append("cache_rate")
        eff = effective_cost(p, h, workload) if p is not None and h is not None else None
        ttft_factor = latency_gate.ttft_factor(ttft_value, median_ttft)
        tps_factor = latency_gate.tps_factor(tps_value, median_tps, reliable=tps_reliable)
        score = math.inf
        if eff is not None and success:
            # 多维综合评分因子：有效成本(eff)、非线性失效率惩罚(fail_penalty)、首字延迟(ttft_factor)、
            # 流生成吞吐(tps_factor)、缓存命中率(h)以及单边低流量惩罚(traffic_factor：
            # 人多不加分，人少平滑加罚，避免极低并发小渠道凭虚高成功率霸榜)。
            cache_bonus = 1.0 - 0.15 * max(0.0, min(1.0, h))
            traffic_factor = _low_traffic_factor(_calls_24h_value(row), ref_calls)
            fail_penalty = _failure_penalty(success)
            # 有效成本口径的缺失率惩罚：score 既已含 eff(h)（实测/宣称命中折算的
            # 期望成本），再乘 (1+0.5*missing_rate) 把「cache_read 字段缺失率」
            # 作为独立成本项（2026-12-15：plain 面缺字段 7.0%、成员侧同类事件
            # 此前被整条丢弃）。无此章的行恒 ×1.0，旧排序不变。
            missing_factor = 1.0 + CACHE_MISSING_RATE_PENALTY * _measured_missing_rate(row)
            unstable_cache_factor = (
                LOW_CACHE_DESCRIPTION_PENALTY
                if low_cache_description(row.get("description"))
                else (
                    UNSTABLE_CACHE_DESCRIPTION_PENALTY
                    if unstable_cache_description(row.get("description"))
                    else 1.0
                )
            )
            buffered_tps_factor = (
                BUFFERED_MISSING_TPS_PENALTY
                if (
                    tps_reliable
                    and tps_value is None
                    and ttft_value is not None
                    and median_ttft
                    and float(median_ttft) > 0
                    and float(ttft_value) > float(median_ttft) * 1.25
                )
                else 1.0
            )
            score = (
                (eff * cache_bonus * missing_factor * unstable_cache_factor * buffered_tps_factor)
                / max(0.01, success)
                * fail_penalty * ttft_factor * tps_factor * traffic_factor
            )
        if score != math.inf:
            if not math.isfinite(score) or score <= 0:
                # 1e-6 USD/M 一类挂牌会把有效成本压到 0，分数为 0 时排序会把它当成
                # “免费最优”；没有独立价格证据的零分不是可调度候选。
                reasons.append("nonpositive_score")
            raw_mult = recent_multipliers.get(channel_id) if recent_multipliers else None
            if raw_mult is not None and isinstance(raw_mult, (int, float)) \
                    and not isinstance(raw_mult, bool) and math.isfinite(float(raw_mult)):
                # 价格优先下的有界本地微调：慢速惩罚已在 a6api_recent_perf 封顶 1.35×，
                # 此处保留 1.80× 上界仅承接实测掉缓存（CACHE_DROP_MAX_MULT）成本急症。
                effective_mult = max(0.90, min(1.80, float(raw_mult)))
                score *= effective_mult
        supplier = row.get("supplier_id")
        if supplier in (None, ""):
            supplier = row.get("supplier_nickname") or row.get("supplier_name")
        out.append(RankedCandidate(
            channel_id=channel_id, score=score, eff_cost=eff, success=success,
            ttft_factor=ttft_factor, tps_factor=tps_factor, eligible=not reasons,
            unknown=tuple(dict.fromkeys(unknown)), reasons=tuple(reasons),
            supplier=None if supplier in (None, "") else str(supplier),
            peak_factor=round(pm, 4)))
    out.sort(key=lambda c: (not c.eligible, c.score,
                            math.inf if c.eff_cost is None else c.eff_cost,
                            c.channel_id))
    return out

def _pick_near_group(band: Sequence[RankedCandidate], room: int,
                     suppliers: set[str], *, tolerance: float) -> list[RankedCandidate]:
    """近分组里挑最多 `room` 条：优先不同供应商，但只在容差带内换人。

    每一轮先看（分数序）队首 `head`；与 `head` 相差 ≤`tolerance` 的连续前缀里若有
    供应商尚未入选的候选，就优先它。分数差距超过容差就按分数来——多样性不许压过
    一个明确更好的渠道，否则同一份证据下两个近分渠道会随快照行序来回交换。
    """
    remaining = list(band)
    chosen: list[RankedCandidate] = []
    while remaining and len(chosen) < room:
        head = remaining[0]
        limit = head.score * (1.0 + tolerance)
        window: list[RankedCandidate] = []
        for candidate in remaining:
            if candidate.score > limit:
                break
            window.append(candidate)
        diverse = next((c for c in window if c.supplier and c.supplier not in suppliers), None)
        pick = diverse if diverse is not None else head
        chosen.append(pick)
        remaining.remove(pick)
        if pick.supplier:
            suppliers.add(pick.supplier)
    return chosen

def _normal_anchor_index(ordered: Sequence[RankedCandidate], *,
                         promo_gap: float = DEFAULT_PROMO_GAP) -> int:
    """定位常态市场档锚点下标：仅跳过前排「孤立单条」极端促销低价（比后续密集常态群便宜 ≥promo_gap 倍）。

    严格防倒挂约束（杜绝 12×–20× 尾部贵渠倒挂为常态锚）：
    1. 若前排已有 ≥2 条紧凑渠道（`ordered[1] < ordered[0] * promo_gap`），低价档本身已非单点，绝不跳过；
    2. 仅当全市场至少 4 条且 `ordered[0]` 为孤立单条促销（`ordered[1] >= ordered[0] * promo_gap`），
       同时后方至少 3 条（`ordered[1..3]`）构成紧凑常态群（均 `< ordered[1] * 2.0`）时，才跳过 `ordered[0]`。
    """
    n = len(ordered)
    if n < 4 or ordered[0].score <= 0:
        return 0
    nxt = ordered[1].score
    if (
        nxt >= ordered[0].score * promo_gap
        and ordered[2].score < nxt * 2.0
        and ordered[3].score < nxt * 2.0
    ):
        return 1
    return 0


def _apply_supplier_diversity(band: Sequence[RankedCandidate], *,
                              max_per_supplier: int | None,
                              tolerance: float) -> list[RankedCandidate]:
    """全池软供应商去重：仅当质量带内存在 ≥2 个不同供应商时，限制单供应商克隆占比。

    纯无状态容灾（非限速）：先按分数序保留每供应商最多 `max_per_supplier` 条；不偏袒任何
    特定供应商，避免单一上游开出多条克隆渠道同时失效击穿兜底。
    """
    if not band or max_per_supplier is None or max_per_supplier < 1:
        return list(band)
    distinct = {c.supplier for c in band if c.supplier}
    if len(distinct) < 2:
        return list(band)
    counts: dict[str, int] = {}
    chosen: list[RankedCandidate] = []
    for cand in band:
        sup = cand.supplier
        if sup:
            if counts.get(sup, 0) >= max_per_supplier:
                continue
            counts[sup] = counts.get(sup, 0) + 1
        chosen.append(cand)
    return chosen


def select_pool(ranked: Iterable[RankedCandidate], *,
                target_min: int = DEFAULT_TARGET_MIN,
                target_max: int = DEFAULT_TARGET_MAX,
                capacity: int | None = None,
                near_ratio: float = DEFAULT_NEAR_RATIO,
                cliff_ratio: float = DEFAULT_CLIFF_RATIO,
                max_spread: float = DEFAULT_MAX_SPREAD,
                promo_gap: float = DEFAULT_PROMO_GAP,
                backup_max_ratio: float = DEFAULT_BACKUP_MAX_RATIO,
                max_per_supplier: int | None = DEFAULT_MAX_PER_SUPPLIER,
                replace_gain: float = DEFAULT_REPLACE_GAIN) -> PoolSelection:
    """合格候选 → 动态软池宽目标集合（纯函数；不硬凑 3+，也不硬封顶好渠道）。

    动态软规则：
      1. 只取 `eligible`，按统一综合分 `score` 升序；
      2. 识别前排极端促销低价（比常态档便宜 ≥`promo_gap`），保留作红利并锚定常态档；
      3. 从锚点起沿分数序纳入候选：
         · 超过 `target_min`（默认 1）后，遇到相邻代差（`≥ cliff_ratio`）或累计倍率
           超带（`> anchor × max_spread`）即截断——只有 1–2 条能用就只留 1–2 条，绝不硬凑垃圾；
         · 若头名比次名便宜 1.5×–`backup_max_ratio`（默认 2×，仍拒高价垃圾）导致孤立成 1 条
           单点，保留头名作 `price_asc` 主路由，同时把次名及其常态同档纳入作备援；
         · 只要都在质量带宽内，默认不设硬上限（`capacity=None`），大量同价好渠道全部纳入；
      4. 全池软供应商分散：存在 ≥2 个不同供应商时单供应商最多保留 `max_per_supplier` 条；
         若调用方显式指定有限 `capacity`，超出部分按 `_pick_near_group` 多样性择优。
    """
    for name, value in (("target_min", target_min), ("target_max", target_max)):
        if isinstance(value, bool) or not isinstance(value, int) or value < 1:
            raise ValueError(f"{name}: expected positive integer, got {value!r}")
    if capacity is not None:
        if isinstance(capacity, bool) or not isinstance(capacity, int) or capacity < 1:
            raise ValueError(f"capacity: expected positive integer or None, got {capacity!r}")
        if target_max > capacity:
            raise ValueError("requires target_min <= target_max <= capacity")
    if target_min > target_max:
        raise ValueError("requires target_min <= target_max <= capacity")
    for name, value in (("near_ratio", near_ratio), ("cliff_ratio", cliff_ratio),
                        ("max_spread", max_spread), ("promo_gap", promo_gap),
                        ("backup_max_ratio", backup_max_ratio)):
        if (isinstance(value, bool) or not isinstance(value, (int, float))
                or not math.isfinite(float(value)) or float(value) < 1):
            raise ValueError(f"{name}: expected ratio >= 1, got {value!r}")
    if max_per_supplier is not None:
        if isinstance(max_per_supplier, bool) or not isinstance(max_per_supplier, int) or max_per_supplier < 1:
            raise ValueError(f"max_per_supplier: expected positive integer or None, got {max_per_supplier!r}")
    if (isinstance(replace_gain, bool) or not isinstance(replace_gain, (int, float))
            or not math.isfinite(float(replace_gain)) or not 0 <= float(replace_gain) < 1):
        raise ValueError(f"replace_gain: expected fraction in [0, 1), got {replace_gain!r}")
    near_ratio, cliff_ratio = float(near_ratio), float(cliff_ratio)
    max_spread, promo_gap = float(max_spread), float(promo_gap)
    backup_max_ratio = float(backup_max_ratio)
    replace_gain = float(replace_gain)
    raw_ordered = sorted((c for c in ranked if c.eligible),
                         key=lambda c: (c.score,
                                        math.inf if c.eff_cost is None else c.eff_cost,
                                        c.channel_id))
    # 公共契约去重：同一个 channel_id 即使被上游传入多次，也只保留排序最优的那一条。
    seen_ids: set[int] = set()
    ordered: list[RankedCandidate] = []
    for candidate in raw_ordered:
        if candidate.channel_id in seen_ids:
            continue
        seen_ids.add(candidate.channel_id)
        ordered.append(candidate)
    total = len(ordered)
    if total == 0:
        return PoolSelection((), None, (), ("候选不足:0",))
    if total == 1:
        return PoolSelection((ordered[0].channel_id,), None, (),
                             ("候选不足:1", "单成员降级"))

    anchor_idx = _normal_anchor_index(ordered, promo_gap=promo_gap)
    anchor_score = ordered[anchor_idx].score
    quality: list[RankedCandidate] = list(ordered[:anchor_idx + 1])
    prev_score = anchor_score
    for idx in range(anchor_idx + 1, total):
        cand = ordered[idx]
        # 统一综合分单轴收敛：价差过大（综合分超 backup_max_ratio）直接截断，允许缩至单供应商池。
        if anchor_score > 0 and cand.score > anchor_score * backup_max_ratio * (1.0 + 1e-12):
            break
        if len(quality) >= target_min:
            if prev_score > 0 and cand.score > prev_score * cliff_ratio * (1.0 + 1e-12):
                break
            if anchor_score > 0 and cand.score > anchor_score * max_spread * (1.0 + 1e-12):
                break
        quality.append(cand)
        prev_score = cand.score

    # 头名孤立备援：仅当次名综合分在 backup_max_ratio（默认 1.30×）内时纳入；
    # 价差过大时保持单供应商精简池（由旁路异常秒级恢复兜底，不拉入高价渠）。
    if len(quality) == 1 and total >= 2:
        head_score = quality[0].score
        second = ordered[1]
        if head_score > 0 and second.score <= head_score * backup_max_ratio * (1.0 + 1e-12):
            quality.append(second)
            backup_anchor = second.score
            prev_score = second.score
            for idx in range(2, total):
                cand = ordered[idx]
                if prev_score > 0 and cand.score > prev_score * cliff_ratio * (1.0 + 1e-12):
                    break
                if backup_anchor > 0 and cand.score > backup_anchor * max_spread * (1.0 + 1e-12):
                    break
                quality.append(cand)
                prev_score = cand.score
    # 池底补位：仅从综合分 ≤ backup_max_ratio 的同档候选中补足；无同档候选时保留单成员精简池（不标 degraded）。
    degradations: tuple[str, ...] = ()
    if len(quality) < POOL_MIN_KEEP and total >= POOL_MIN_KEEP:
        head_score = quality[0].score
        quality_ids = {c.channel_id for c in quality}
        for cand in ordered:
            if len(quality) >= POOL_MIN_KEEP:
                break
            if cand.channel_id in quality_ids:
                continue
            if head_score > 0 and cand.score > head_score * backup_max_ratio * (1.0 + 1e-12):
                continue
            quality.append(cand)
            quality_ids.add(cand.channel_id)
        if len(quality) >= POOL_MIN_KEEP:
            degradations = ("单成员降级补足:2",)

    # 若调用方显式指定有限 capacity，按近分组 + 多样性截断；默认 capacity=None 时不封顶，
    # 仅应用软供应商去重，让所有优质同价好渠道全部入池。
    if capacity is not None:
        if len(quality) <= target_max:
            kept = _apply_supplier_diversity(
                quality, max_per_supplier=max_per_supplier, tolerance=replace_gain
            )
            band_ids: tuple[int, ...] = ()
        else:
            head_kept = list(quality[:target_max])
            edge_score = head_kept[-1].score
            near_band = [
                c for c in quality[target_max:]
                if edge_score > 0 and c.score <= edge_score * near_ratio
            ]
            band_ids = tuple(c.channel_id for c in near_band)
            suppliers = {c.supplier for c in head_kept if c.supplier}
            extra = _pick_near_group(near_band, capacity - target_max, suppliers,
                                     tolerance=replace_gain)
            kept = head_kept + extra
            kept.sort(key=lambda c: (c.score,
                                     math.inf if c.eff_cost is None else c.eff_cost,
                                     c.channel_id))
        target = tuple(c.channel_id for c in kept)
        return PoolSelection(target, len(target) if total > len(target) else None,
                             band_ids, degradations)

    kept = _apply_supplier_diversity(
        quality, max_per_supplier=max_per_supplier, tolerance=replace_gain
    )
    band_ids = tuple(c.channel_id for c in kept[target_max:]) if len(kept) > target_max else ()
    target = tuple(c.channel_id for c in kept)
    return PoolSelection(target, len(target) if total > len(target) else None,
                         band_ids, degradations)

def break_even(row_a: dict, row_b: dict, w: Workload | None = None,
               hit_a: float | None = None, hit_b: float | None = None,
               success_adjusted: bool = False) -> dict:
    w = w or Workload()
    pa, fa = prices(row_a)
    pb, fb = prices(row_b)
    ha = cache_rate(row_a, fa) if hit_a is None else number(hit_a, "hit_a", maximum=1)
    hb = cache_rate(row_b, fb) if hit_b is None else number(hit_b, "hit_b", maximum=1)
    aa, ba = cost_line(pa, w)
    ab, bb = cost_line(pb, w)
    if success_adjusted:
        sa, sb = reliability(row_a, fa)["mean"], reliability(row_b, fb)["mean"]
        aa, ba, ab, bb = aa/sa, ba/sa, ab/sb, bb/sb
    ca, cb = aa-ba*ha, ab-bb*hb
    threshold = (aa-cb)/ba if ba else None
    if not ba:
        feasibility = "all_hit_rates" if aa <= cb else "unreachable"
        relation = "independent_of_hit_rate"
    else:
        relation = "h_a >= threshold" if ba > 0 else "h_a <= threshold"
        if max(aa, aa-ba) <= cb:
            feasibility = "all_hit_rates"
        elif min(aa, aa-ba) > cb:
            feasibility = "unreachable"
        else:
            feasibility = "within_0_1"
    return {"status": "UNVERIFIED", "channel_a": row_a["channel_id"], "channel_b": row_b["channel_id"],
            "workload": asdict(w), "full_billed_retries_scenario": success_adjusted,
            "hit_a": ha, "hit_b": hb, "cost_a_usd": ca, "cost_b_usd": cb,
            "a_over_b": ca/cb if cb else None, "a_minus_b_usd": ca-cb,
            "critical_hit_a": threshold, "critical_delta_h": threshold-hb if threshold is not None else None,
            "a_cheaper_when": relation, "feasibility": feasibility,
            "a_cost_line": {"intercept": aa, "slope": ba},
            "b_cost_line": {"intercept": ab, "slope": bb}, "flags": {"a": fa, "b": fb}}


def recommendation_markdown(rows: list[dict], source: str | Path,
                            w: Workload | None = None, weights: dict | None = None) -> str:
    w = w or Workload()
    weights = validate_weights(weights)
    sha = hashlib.sha256(Path(source).read_bytes()).hexdigest()
    lines = [f"## A6API {len(TARGET_MODELS)} 模型渠道推荐（UNVERIFIED）", "",
             f"渠道快照：`{Path(source).name}`；SHA-256：`{sha}`。算法 v{VERSION}。",
             "平台指标、缓存费率语义和模型身份均未独立验证；分数是选择偏好，不是模型为真的概率。",
             "当前调度令牌 routing_preference=cheap，未钉住渠道；本表是离线偏好排序，登记价属于观测估值。",
             f"场景：输入 {w.input_tokens:,}、输出 {w.output_tokens:,} tokens；可缓存比例 {w.reusable_fraction:.0%}；"
             f"缓存信任折扣 {w.cache_discount:.0%}。命中率暂按可缓存部分的 token 比例解释。",
             "缓存写入价按完整单价计；零/缺失缓存单价保守使用输入价。成本为该场景单次请求 USD。",
            "权重：" + " / ".join(f"{k} {v:.0%}" for k, v in weights.items()) + "。",
            "总分 = 四柱加权和（成本已含缓存折算的有效成本；用户裁定 2026-11-11）。可疑度与支持度为信息性备注（探针优先级），不进总分。", "",
            "| 模型 | #1（分） | #2（分） | #3（分） | #1 成本 | 最低输入价基线 / 成本 | #1 / 基线 | #1 选择依据 |",
            "|---|---|---|---|---:|---|---:|---|"]
    reports = []
    for model in TARGET_MODELS:
        report = rank_channels(rows, model, w, weights)
        reports.append(report)
        top = report["ranking"][:3]
        cells = [f"#{r['channel_id']} ({r['score']:.2f})" for r in top]
        cells += ["—（仅两候选）" if len(top) == 2 else "—（候选不足）"]*(3-len(cells))
        best, base = top[0], report["cheapest_input_baseline"]
        why = (f"缓存 {best['claimed_hit_rate']:.2%}；稳定下界 {best['components']['stability']:.1f}；"
               f"近期 n={best['reliability']['windows']['recent']['n']:g}")
        if "description_discloses_capability_risk" in best["flags"]:
            why += "；描述提示上下文限制（可 limitsPinned 钉住，不影响分）"
        if "cost_dominance_promoted" in best["flags"]:
            why += "；成本支配护栏晋升（原 #1 有效成本 >1.3× 最低可行）"
        if best["suspicion"] > 0:
            why += f"；可疑度 {best['suspicion']:.2f}（备注，探针优先级）"
        lines.append(f"| `{model}` | {' | '.join(cells)} | ${best['cost_usd']:.6f} | "
                     f"#{base['channel_id']} / ${base['cost_usd']:.6f} | "
                     f"{best['cost_usd']/base['cost_usd']:.3f}× | {why} |")
    lines += ["", "“最低输入价”按输入价、输出价、渠道 ID 排序，不等于最低有效成本。候选按模型分组归一化；跨模型分数不作质量比较。",
              "下表给出 top-3 分项分与信息性备注；总分使用未四舍五入值排序。四柱依次为成本、相对缓存、稳定（未恢复失败封顶 35/60）、速度；可疑度为备注。排名含成本支配护栏：#1 有效成本 >1.3× 最低可行（成功率调整后）时晋升最低可行渠道。", "",
              "| 模型 | 渠道 | 成本分 | 缓存分 | 稳定分 | 速度分 | 可疑度（备注） | 总分 | 标记 |",
              "|---|---:|---:|---:|---:|---:|---:|---:|---|"]
    for report in reports:
        for r in report["ranking"][:3]:
            scores = " | ".join(f"{r['components'][k]:.2f}" for k in DEFAULT_WEIGHTS)
            flags = ", ".join(r["flags"]) or "仅平台声称数据"
            lines.append(f"| `{report['model']}` | #{r['channel_id']} | {scores} | "
                         f"{r['suspicion']:.2f} | {r['score']:.2f} | {flags} |")
    lines += ["", "### Opus #3445 vs #6826：缓存临界点（UNVERIFIED）", ""]
    opus = {r["channel_id"]: r for r in rows if r["model_name"] == "claude-opus-5-5"}
    if 3445 in opus and 6826 in opus:
        for label, workload in (("上表默认场景", w),
                                ("全输入可缓存、无输出", Workload(1_000_000, 0, 1, 1)),
                                ("全输入可缓存、输出/输入=4%", Workload(1_000_000, 40_000, 1, 1))):
            b = break_even(opus[3445], opus[6826], workload)
            threshold = b["critical_hit_a"]
            critical = f"{threshold:.4%}" if threshold is not None else "无斜率"
            lines.append(f"- {label}：#3445 ${b['cost_a_usd']:.6f} vs #6826 ${b['cost_b_usd']:.6f}；"
                         f"比值 {b['a_over_b']:.4f}×；#3445 临界命中率 {critical}（{b['feasibility']}）。")
    lines.append("")
    return "\n".join(lines)
