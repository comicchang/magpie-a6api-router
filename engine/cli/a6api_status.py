#!/usr/bin/env python3
"""a6api_status — A6API（Next-Gen Router 聚合路由）关键信息聚合（只读）。

独立于中转站插件体系（a6api 是全网比价聚合市场，渠道/缓存率形态特殊，用户裁定单列）。
数据面三块（key/token 从环境读，绝不落盘、绝不进输出）：
1. 模型目录/底价：GET {base}/api/pricing（A6API_API_KEY）→ 目录 + model_ratio 面。
2. token 配额：console 面 GET {base}/api/token/（Authorization: Bearer <A6API_CONSOLE_TOKEN> +
   New-Api-User 头）→ remain_quota/used_quota（账面）。
3. 渠道市场：GET {base}/api/marketplace/channels/search（同 Bearer + New-Api-User）→
   渠道数 / 成功率 / 缓存命中率 leaders / 各模型最便宜渠道 / 可疑指纹
   （低价 p25 以下 + 命中 ≥85% = ultra_hit_cheap_quartile，见 channel_ranker v4 信号）。

降级纪律（同 station_onboard 档位逻辑）：缺 A6API_CONSOLE_TOKEN → 只出目录面并标注
console-auth-required；网络/解析失败 → 对应面 error 字段，不中断其他面。

用法：python3 scripts/a6api_status.py --json [--base https://cf.a6api.net] [--pages 6]
      python3 scripts/a6api_status.py --write-snapshot [--snapshot-dir DIR] [--pages 1] [--log-pages 3]

本机快照（--write-snapshot，人工显式刷新才用，自动链绝不隐式调用；契约 §5）：
- balance_snapshot.json：只写 station=a6api；余额 = token face 有限 remain_quota 之和 ÷500000
  （全 unlimited/不可读 → null，不造假 0），rows=token face 白名单身份/额度字段。
- charge_snapshot.json：rows = 控制台日志行（GET /api/log/self，--log-pages 页）在前、
  渠道市场 listing 行在后；两者只保留白名单键
  （id/type/channel/model_name/quota/prompt_tokens/completion_tokens/created_at/other
    + marketplace_price_* 前缀，渠道行 channel_id 归一成 channel）。
  other 压成扁平标量 JSON（嵌套结构/凭据/header/原始请求体一律不落盘）。
  带 type 的日志行是唯一 charge 证据（账本 settled_usd=quota/500000，type 1/5 不伪造付款）；
  listing 行无 type 不产生 settled。
- 写失败 exit 2，原快照不变（先校验后原子替换）；按 station 合并，保留其它站条目
  （provider_status 共用同一 state_dir，整文件覆盖会互相抹掉读数）。
- usage-snapshots.json（§5.1，relay 账号卡的本地读数面）：钱包余额/token 数复用同一次刷新
  已取到的读数；「今日消耗」额外调 1 次 `/api/log/self/stat` 取当日全量合计（日志行分页
  默认仅 300 行，行求和在高流量日会低报一个数量级）；stat 失败时今日消耗置未知（禁回落
  截断行求和），本次读数失败则保留上次成功卡面并标 last_error/stale（不把旧值冒充新鲜，
  首次失败落失败卡面报因）。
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
import datetime
import json
import math
import os
import statistics
import sys
import time
import urllib.error
import urllib.request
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

# 快照写入复用 provider_status 的校验/原子写实现（单一份 0600 + 白名单校验，无第二套约定）。
from .._host_bridge import get_usage_snapshot as _get_usage_snapshot  # noqa: E402

usage_snap = _get_usage_snapshot()
from .provider_status import (  # noqa: E402
    BALANCE_SNAPSHOT_NAME,
    CHARGE_SNAPSHOT_NAME,
    SNAPSHOT_SCHEMA_VERSION,
    SnapshotInvalid,
    snapshot_dir,
    write_snapshot_documents,
)
# 余额/充值行口径与扣费行同源（50 万 quota/$1）；钱包面 /api/user/self.quota 用它换算。
from .a6api_spend_watch import QUOTA_PER_USD_BALANCE  # noqa: E402
from .. import load_engine_module as _load_engine_module  # noqa: E402

_accounts_mod = _load_engine_module("a6api_accounts")
_http_mod = _load_engine_module("a6api_http")
_pool_preview = _load_engine_module("pool_preview")
_ranker = _load_engine_module("channel_ranker")
_pool_gates = _load_engine_module("a6api_pool_gates")
_pool_ops = _load_engine_module("a6api_pool_ops")
_measured_hits = _load_engine_module("a6api_measured_hits")
_recent_perf = _load_engine_module("a6api_recent_perf")
_scope_mod = _load_engine_module("a6api_scope")

UA = "curl/8.7.1"
DEFAULT_BASE = "https://cf.a6api.net"
A6API_STATION_ID = "a6api"
SNAPSHOT_SOURCE = "a6api_status"
# 额度口径：扣费行与余额/充值行同单位 500,000 单位/USD（a6api_spend_watch 2026-11-14 金样校准）。
QUOTA_PER_USD = 500_000
# 契约 §5 白名单：账单单行键 + marketplace_price_* 前缀；其余键（凭据/描述/成功率等）不落盘。
# type 必须一并保留：账本靠它区分扣费(2)/失败(5)/充值(1)，缺 type 的账单行会被判 invalid。
# content 必须保留：站方欠费/价格保护的失败类别**只**写在 content 里——spend_watch 用
# parse_other 解析 other，而 billing_guard/billing_adapter 从 content 读债务标记，
# 丢这一键会让「余额不足/402」行退化成普通不可比行（欠费证据整类消失）。
# request_id 必须保留：账本用它做**站内稳定的账单身份**（跨导入/翻页/换查询窗口不变）。
# `id` 是面板本次查询内的位置序号（固定窗口恒为 1..N，换窗口整体漂移），拿它当身份会把
# 不同扣费折成同一条、又把同一笔当成新账（2026-11-15 实测 300 条新账单被旧序号吞掉）。
_CHARGE_ROW_KEYS = (
    "id",
    "request_id",
    "type",
    "channel",
    "model_name",
    "quota",
    "prompt_tokens",
    "completion_tokens",
    "created_at",
    "content",
)
# content 单行上限：站方可能把整段 HTML/报错堆栈塞进 content，白名单落盘必须限长；
# 超长截断保留前缀（失败类别写在头部），并置 truncated=true 外显「这不是全文」。
CHARGE_CONTENT_LIMIT = 2000
_CHARGE_ROW_PREFIXES = ("marketplace_price_",)
# 账单身份键：只在行本体带 type（可解释的账单行）时才保留，避免半截行被账本判 invalid。
_BILL_ROW_KEYS = (
    "id", "request_id", "type", "quota", "prompt_tokens", "completion_tokens", "created_at",
)
# 控制台账面（/api/log/self）分页：一页 100 行是接口实测上限。
LOG_PAGE_SIZE = 100
DEFAULT_LOG_PAGES = 3  # --write-snapshot 默认抓最近 300 行（账本按 event_id 去重，重复导入不双计）
# 渠道市场行用 channel_id 标识渠道（a6api_spend_watch 同款别名），快照统一成 channel。
_CHARGE_ROW_ALIASES = {"channel_id": "channel"}
# 余额面白名单：token face 的数值/身份字段（token 值本身不在 token_face 输出面，也不复制）。
_BALANCE_ROW_KEYS = (
    "name",
    "status",
    "unlimitedQuota",
    "remainQuota",
    "usedQuota",
    "routingEnabled",
    "routingPreference",
)


def _get_json(url: str, token: str | None = None, uid: str | None = None,
              timeout: int = 15):
    headers = {"Accept": "application/json", "User-Agent": UA}
    if token:
        headers["Authorization"] = f"Bearer {token}"
    if uid:
        headers["New-Api-User"] = uid
    req = urllib.request.Request(url, headers=headers)
    with urllib.request.urlopen(req, timeout=timeout) as resp:
        return json.loads(resp.read().decode("utf-8", "replace"))


def pricing_face(base: str, key: str | None) -> dict:
    try:
        data = _get_json(f"{base}/api/pricing", token=key)
    except (urllib.error.URLError, OSError, ValueError) as exc:
        return {"error": str(exc)[:160]}
    models = data.get("data") or []
    return {
        "modelCount": len(models),
        "models": sorted({m.get("model_name", "?") for m in models})[:200],
    }


def token_face(base: str, sess: str | None, token: str | None, uid: str | None) -> dict:
    eff = token or sess
    if not eff:
        return {"error": "console-auth-required（A6API_CONSOLE_TOKEN 未配置）"}
    try:
        data = _get_json(f"{base}/api/token/?p=1&size=20", token=eff, uid=uid)
    except (urllib.error.URLError, OSError, ValueError) as exc:
        return {"error": str(exc)[:160]}
    items = (data.get("data") or {}).get("items") or []
    keys = []
    for it in items:
        keys.append({
            "id": it.get("id"),
            "name": it.get("name"),
            "status": it.get("status"),
            "unlimitedQuota": it.get("unlimited_quota"),
            "remainQuota": it.get("remain_quota"),
            "usedQuota": it.get("used_quota"),
            "routingEnabled": it.get("routing_enabled"),
            "routingPreference": it.get("routing_preference"),
        })
    return {"tokens": keys}


def _market_items(base: str, sess: str | None, token: str | None, uid: str | None,
                  pages: int) -> tuple[list[dict], str | None]:
    """渠道市场原始 items（分页到尽头）；返回 (items, error)。error 非空时 items 是已取到部分。"""
    channels: list[dict] = []
    try:
        for p in range(1, max(1, pages) + 1):
            url = f"{base}/api/marketplace/channels/search?page={p}&page_size=100&sort=default&token_id=0&include_user_disabled=false"
            data = _get_json(url, token=token or sess, uid=uid)
            items = (data.get("data") or {}).get("items") or []
            channels.extend(items)
            if len(items) < 100:
                break
    except (urllib.error.URLError, OSError, ValueError) as exc:
        return channels, str(exc)[:160]
    return channels, None


def _local_channel_rows() -> list[dict]:
    """本地渠道快照（a6api-channels 阶段写入）：补齐市场列表未返回的在池渠道。

    平台 `/api/marketplace/channels/search` 的默认列表只给当前可售的有限行；订阅池里
    仍可能有列表外的渠道（冷却、用户级状态、分页边界）。没有这些行就无法给池内成员
    打分，偏差只能显示 unknown。这里只读本地快照，不发请求。
    """
    from .._compat import resolve_state_path

    path = resolve_state_path("pricing-evidence", "a6api.channels.json")
    if not path.is_file():
        return []
    try:
        doc = json.loads(path.read_text(encoding="utf-8"))
    except (OSError, ValueError):
        return []
    rows = doc.get("channels") if isinstance(doc, dict) else doc
    return [row for row in rows if isinstance(row, dict)] if isinstance(rows, list) else []


def market_face(base: str, sess: str | None, token: str | None, uid: str | None, pages: int,
                raw_sink: dict | None = None) -> dict:
    if not sess and not token:
        return {"error": "console-auth-required（A6API_CONSOLE_TOKEN / A6API_CONSOLE_API_KEY 未配置）"}
    channels, error = _market_items(base, sess, token, uid, pages)
    if not error:
        seen = {(item.get("model_name"), item.get("channel_id")) for item in channels}
        for item in _local_channel_rows():
            key = (item.get("model_name"), item.get("channel_id"))
            if key not in seen:
                channels.append(item)
                seen.add(key)
    # 快照层旁路取原始行（不改变本函数返回面）：--write-snapshot 时复用同一次抓取。
    if raw_sink is not None:
        raw_sink["items"] = channels
    if error is not None:
        return {"error": error, "partial": len(channels)}

    def row(x: dict) -> dict:
        def _price(key: str) -> float | None:
            raw = x.get(key)
            if isinstance(raw, bool) or not isinstance(raw, (int, float)) or not math.isfinite(float(raw)):
                return None
            return float(raw) / 1e6

        def _pct(key: str) -> float | None:
            raw = x.get(key)
            if isinstance(raw, bool) or not isinstance(raw, (int, float)) or not math.isfinite(float(raw)):
                return None
            return min(100.0, max(0.0, float(raw) / 100))

        # 0 样本的 0% / 0ms 是“没有证据”，不是“测到 0”；UI 必须显示 —。
        samples = x.get("sample_count")
        no_samples = (isinstance(samples, (int, float))
                      and not isinstance(samples, bool) and float(samples) <= 0)
        ttft = x.get("p50_ttft_ms")
        if isinstance(ttft, (int, float)) and not isinstance(ttft, bool) and float(ttft) <= 0:
            ttft = None
        from .. import peak_pricing as _pp

        def _rt_price(field: str, fallback_key: str) -> float | None:
            rt = _pp.realtime_price_micros(x, field)
            if rt is not None:
                return float(rt) / 1e6
            return _price(fallback_key)

        return {
            "model": x.get("model_name"),
            "channel": x.get("channel_id"),
            "supplier": (x.get("supplier_nickname") or x.get("supplier_name") or "")[:24],
            "desc": (x.get("description") or "")[:40],
            "in": _rt_price("input", "input_price_micros"),
            "out": _rt_price("output", "output_price_micros"),
            "cacheRead": _rt_price("cache_read", "cache_read_price_micros"),
            "hit24": None if no_samples else _pct("cache_hit_rate_24h"),
            "succ": None if no_samples else _pct("recent_success_rate"),
            "ttft": None if no_samples else ttft,
            "sampleCount": samples,
        }

    rows = [row(x) for x in channels]
    # listing 按 token 维度重复（token_id=0 聚合视图下同 model+channel 多行）→ 去重取首个
    seen: set = set()
    uniq = []
    for r in rows:
        key = (r["model"], r["channel"])
        if key not in seen:
            seen.add(key)
            uniq.append(r)
    rows = uniq
    raw_by_model: dict[str, list[dict]] = {}
    for item in channels:
        model = item.get("model_name")
        if isinstance(model, str) and model:
            raw_by_model.setdefault(model, []).append(item)
    by_model: dict[str, list] = {}
    for r in rows:
        by_model.setdefault(r["model"], []).append(r)
    cheapest = {}
    for m, lst in by_model.items():
        priced = [r for r in lst if isinstance(r["in"], (int, float))]
        priced.sort(key=lambda r: r["in"])
        if priced:
            cheapest[m] = priced[0]
    hit_leaders = sorted(
        (r for r in rows
         if isinstance(r["hit24"], (int, float)) and isinstance(r["succ"], (int, float))
         and r["hit24"] >= 70 and r["succ"] >= 95),
        key=lambda r: -r["hit24"])[:10]
    # 可疑指纹：命中 ≥85% 且输入价位于该模型 p25 以下（ultra_hit_cheap_quartile，v4 信号）
    suspicious = []
    for m, lst in by_model.items():
        priced = [r for r in lst if isinstance(r["in"], (int, float))]
        if len(priced) < 4:
            continue
        prices = sorted(r["in"] for r in priced)
        p25 = statistics.quantiles(prices, n=4)[0]
        for r in lst:
            if isinstance(r["hit24"], (int, float)) and isinstance(r["in"], (int, float)) \
                    and r["hit24"] >= 85 and r["in"] <= p25:
                suspicious.append(r)
    # 决策分必须与实盘同源：channel-health deny / 实测命中 / 近窗慢渠道 / 本地失败信号
    # 都进入 member_target；只拿裸 rank_candidates 会把 price-bait 当成“最优”。
    try:
        measured_raw = _measured_hits.load_measured_hits()
    except Exception:  # noqa: BLE001
        measured_raw = None
    # 保留完整 measured 报告（hits+missing）：只传 hits 会剥掉 cache_read
    # 缺失率证据，member_target 的 overlay 盖章随之失效。
    measured = measured_raw
    try:
        recent = _recent_perf.load_recent_perf()
    except Exception:  # noqa: BLE001
        recent = {}
    verdicts = _verdicts_snapshot()
    suspicious_by_model: dict[str, set[int]] = {}
    for r in suspicious:
        model = r.get("model")
        channel = r.get("channel")
        if isinstance(model, str) and isinstance(channel, int) and not isinstance(channel, bool):
            suspicious_by_model.setdefault(model, set()).add(channel)

    scored_models: dict[str, dict] = {}
    for model, lst in by_model.items():
        ranked: dict[int, object] = {}
        candidates: list[dict] = []
        try:
            for item in raw_by_model.get(model, []):
                cand = dict(item)
                cand.setdefault("pricing_currency", "USD")
                cand.setdefault("pricing_unit", "per_1m_tokens")
                cand.setdefault("charge_type", "per_token")
                hit = cand.get("cache_hit_rate_24h")
                if hit is None:
                    cand["cache_hit_state"] = "no_data"
                elif not cand.get("cache_hit_state"):
                    cand["cache_hit_state"] = "zero" if float(hit) == 0 else "rate"
                candidates.append(cand)
            for rank, candidate in enumerate(_ranker.rank_candidates(candidates, baseline=None), 1):
                ranked[candidate.channel_id] = (rank, candidate)
        except (ValueError, TypeError, KeyError):
            ranked = {}

        overcharge_ids: set[int] = set()
        try:
            overcharge_ids = _ranker.overcharge_channels(verdicts, model)
        except (TypeError, ValueError):
            overcharge_ids = set()
        slow_ids: set[int] = set()
        try:
            slow_ids = set(_recent_perf.slow_channels_for(recent, model))
        except (TypeError, ValueError):
            slow_ids = set()
        local_mults: dict[int, float] = {}
        local_soft: set[int] = set()
        try:
            local_mults, local_soft = _pool_ops.channel_local_failure_signals(model)
        except Exception:  # noqa: BLE001
            local_mults, local_soft = {}, set()
        soft_deny = overcharge_ids | slow_ids | local_soft
        recent_mults = dict(_recent_perf.multipliers_for(recent, model))
        for lcid, lmult in local_mults.items():
            if lmult > recent_mults.get(lcid, 1.0):
                recent_mults[lcid] = lmult
        decision: dict | None = None
        try:
            decision = _pool_gates.member_target(
                model,
                candidates,
                denylist=None,
                measured_hit=measured,
                deny_fn=_pool_ops.channel_deny_channels,
                recent_multipliers=recent_mults,
                soft_deny=soft_deny,
            )
        except Exception:  # noqa: BLE001 — 决策面不可用则退回展示面
            decision = None
        decision_scores: dict[int, float] = {}
        blocked: set[int] = set()
        ineligible_reasons: dict[int, list[str]] = {}
        if isinstance(decision, dict):
            raw_scores = decision.get("scores")
            if isinstance(raw_scores, dict):
                for key, value in raw_scores.items():
                    try:
                        cid = int(key)
                    except (TypeError, ValueError):
                        continue
                    if isinstance(value, (int, float)) and not isinstance(value, bool) and math.isfinite(float(value)):
                        decision_scores[cid] = float(value)
            for cid in decision.get("hard_unhealthy") or []:
                try:
                    blocked.add(int(cid))
                except (TypeError, ValueError):
                    continue
            for cid in decision.get("hijackers") or []:
                try:
                    hcid = int(cid)
                except (TypeError, ValueError):
                    continue
                blocked.add(hcid)
                ineligible_reasons.setdefault(hcid, []).append("price_asc_hijacker")
            for row in decision.get("ineligible") or []:
                if not isinstance(row, dict):
                    continue
                try:
                    cid = int(row.get("channel_id"))
                except (TypeError, ValueError):
                    continue
                blocked.add(cid)
                reasons = [str(x) for x in (row.get("reasons") or []) if x]
                if reasons:
                    ineligible_reasons.setdefault(cid, []).extend(reasons)

        raw_by_channel = {item.get("channel_id"): item for item in raw_by_model.get(model, [])}
        bait_ids = suspicious_by_model.get(model, set())
        display: list[dict] = []
        for item in lst:
            channel = item.get("channel")
            try:
                cid = int(channel)
            except (TypeError, ValueError):
                cid = 0
            rank, candidate = ranked.get(cid, (None, None))
            raw = raw_by_channel.get(channel, {})
            score = None if candidate is None or not math.isfinite(candidate.score) else round(candidate.score, 6)
            # 分数来源必须外显：决策分（member_target，含 denylist/实测/近窗惩罚）与
            # 裸展示分（rank_candidates）混在同一列会让 price-bait 行看起来像最优。
            score_source = "display"
            if cid in decision_scores:
                score = round(decision_scores[cid], 6)
                score_source = "decision"
            eligible = None if candidate is None else bool(candidate.eligible)
            reasons = [] if candidate is None else list(candidate.reasons)
            if cid in blocked:
                eligible = False
                extra = ineligible_reasons.get(cid) or []
                reasons.extend(x for x in extra if x not in reasons)
                if not extra:
                    reasons.append("decision_ineligible")
            # ultra_hit_cheap_quartile 在 channel_ranker 中仅是软风险提示信号，不是硬排除条件；
            # 不可据此将健康低价高命中渠道（如 high-volume 官方直连）误标为 ineligible。
            if cid in bait_ids:
                if "ultra_hit_cheap_quartile" not in reasons:
                    reasons.append("ultra_hit_cheap_quartile")
            if cid in overcharge_ids:
                eligible = False
                if "overcharge_soft_deny" not in reasons:
                    reasons.append("overcharge_soft_deny")
            if cid in slow_ids:
                eligible = False
                if "slow_soft_deny" not in reasons:
                    reasons.append("slow_soft_deny")
            if cid in local_soft:
                eligible = False
                if "local_failure_soft_deny" not in reasons:
                    reasons.append("local_failure_soft_deny")
            display.append({
                **item,
                "score": score,
                "scoreSource": score_source,
                "rank": rank,
                "eligible": eligible,
                "effCost": None if candidate is None or candidate.eff_cost is None else round(candidate.eff_cost, 6),
                "success": None if candidate is None or candidate.success is None else round(candidate.success, 4),
                "ttftFactor": None if candidate is None else round(candidate.ttft_factor, 4),
                "tpsFactor": None if candidate is None else round(candidate.tps_factor, 4),
                "reasons": reasons,
                "unknown": [] if candidate is None else list(candidate.unknown),
                "supplier": item.get("supplier") or raw.get("supplier_nickname") or raw.get("supplier_name") or "",
                "supplierId": raw.get("supplier_id"),
                "tps": raw.get("throughput_tps"),
                "sampleCount": raw.get("sample_count"),
                "listingAvailability": raw.get("listing_availability"),
                "lastFailureCode": raw.get("last_failure_code"),
            })
        def _sort_key(r: dict) -> tuple:
            return (
                r["eligible"] is False,
                math.inf if r["score"] is None else r["score"],
                r["in"] if isinstance(r["in"], (int, float)) else math.inf,
                r["channel"],
            )

        display.sort(key=_sort_key)
        for idx, row in enumerate(display, 1):
            row["rank"] = idx if row["score"] is not None else None
        eligible = [r for r in display if r["eligible"] is not False and r["score"] is not None]
        best = eligible[0] if eligible else None
        cheapest_row = min(display, key=lambda r: (
            r["in"] if isinstance(r["in"], (int, float)) else math.inf,
            r["channel"],
        )) if display else None
        cache_pool = [r for r in display if isinstance(r.get("hit24"), (int, float))]
        best_cache = max(cache_pool, key=lambda r: (r["hit24"], r.get("succ") or 0)) if cache_pool else None
        fast_pool = [r for r in display if isinstance(r.get("ttft"), (int, float)) and r["ttft"] > 0]
        fastest = min(fast_pool, key=lambda r: r["ttft"]) if fast_pool else None
        inputs = sorted(r["in"] for r in display if isinstance(r["in"], (int, float)))
        hits = sorted(r["hit24"] for r in display if isinstance(r.get("hit24"), (int, float)))
        successes = sorted(r["succ"] for r in display if isinstance(r.get("succ"), (int, float)))
        ecs = sorted(r["effCost"] for r in display if isinstance(r.get("effCost"), (int, float)))
        ttfts = sorted(r["ttft"] for r in display if isinstance(r.get("ttft"), (int, float)) and r["ttft"] > 0)
        scored_models[model] = {
            "count": len(display),
            "eligibleCount": len(eligible),
            "channels": display,
            "scores": {
                str(r["channel"]): {"s": r["score"], "r": r["rank"], "e": r["eligible"]}
                for r in display
            },
            "best": best,
            "cheapest": cheapest_row,
            "bestCache": best_cache,
            "fastest": fastest,
            "stats": {
                "medianInput": statistics.median(inputs) if inputs else None,
                "p25Input": statistics.quantiles(inputs, n=4)[0] if len(inputs) >= 4 else (inputs[0] if inputs else None),
                "medianHit": statistics.median(hits) if hits else None,
                "medianSuccess": statistics.median(successes) if successes else None,
                "ecMin": ecs[0] if ecs else None,
                "ecMedian": statistics.median(ecs) if ecs else None,
                "medianTtft": statistics.median(ttfts) if ttfts else None,
            },
        }

    return {
        "channelCount": len(rows),
        "modelCount": len(by_model),
        "updatedAt": int(__import__("time").time()),
        "cheapestByModel": dict(sorted(cheapest.items())[:40]),
        "cacheHitLeaders": hit_leaders,
        "suspicious": suspicious[:10],
        "byModel": scored_models,
    }


# ---- 订阅池 / 当前路由面：把“市场最优”与“我们实际池子”放在同一把尺子上 ----

def _subscriptions(base: str, sess: str | None, token: str | None, uid: str | None,
                   token_id: int, *, page_size: int = 100, max_pages: int = 10) -> list[dict]:
    collected: list[dict] = []
    seen_ids: set[int | str] = set()
    for page in range(1, max(1, int(max_pages)) + 1):
        data = _get_json(
            f"{base}/api/subscriptions?p={page}&page_size={page_size}&token_id={token_id}",
            token=token or sess,
            uid=uid,
        )
        items = (data.get("data") or {}).get("items")
        if not isinstance(items, list):
            raise ValueError("subscriptions 响应 items 非 list")
        page_dicts = [item for item in items if isinstance(item, dict)]
        added_in_page = 0
        for item in page_dicts:
            sid = item.get("id")
            dedup_key: int | str | None = None
            if isinstance(sid, int) and not isinstance(sid, bool):
                dedup_key = sid
            elif isinstance(sid, str) and sid.strip():
                dedup_key = sid.strip()
            if dedup_key is not None:
                if dedup_key in seen_ids:
                    continue
                seen_ids.add(dedup_key)
            collected.append(item)
            added_in_page += 1
        if len(page_dicts) < int(page_size) or added_in_page == 0:
            break
    return collected


def _num(value: object) -> float | None:
    if isinstance(value, bool) or not isinstance(value, (int, float)):
        return None
    number = float(value)
    return number if math.isfinite(number) else None


def _row_score(scores: dict, channel: int) -> float | None:
    entry = scores.get(str(channel)) if isinstance(scores, dict) else None
    if not isinstance(entry, dict):
        return None
    value = entry.get("s")
    return float(value) if isinstance(value, (int, float)) and math.isfinite(float(value)) else None


def _row_eligible(scores: dict, channel: int) -> bool | None:
    entry = scores.get(str(channel)) if isinstance(scores, dict) else None
    if not isinstance(entry, dict):
        return None
    value = entry.get("e")
    return bool(value) if isinstance(value, bool) else None


def _verdicts_snapshot() -> dict:
    """billing-guard verdicts.json（30 分钟新鲜度）→ 超收软排除证据。

    与 `a6api_route_pin.member_targets` 同源；状态看板不另造第二套名单。
    """
    try:
        from .. import billing_events as _be
        path = Path(_be.state_dir()) / "verdicts.json"
        if time.time() - path.stat().st_mtime > 1800:
            return {}
        data = json.loads(path.read_text(encoding="utf-8"))
        return data if isinstance(data, dict) else {}
    except (ImportError, ValueError, OSError):
        return {}


def routing_face(
    base: str,
    sess: str | None,
    token: str | None,
    uid: str | None,
    acct,
    market: dict,
    account: dict | None = None,
) -> dict:
    """当前订阅池 vs 全市场最优：每模型给 mode/members/门槛/偏差。

    `dev = 池内最优分 / 全市场最优分`（>=1）。1.05 内视为最优带（同
    `channel_ranker.DEFAULT_NEAR_RATIO`），1.30 内可接受（同 `COST_DOMINANCE_RATIO`），
    再高为偏离。缺证据的模型标 unknown，绝不标红。
    """
    by_model = (market or {}).get("byModel") or {}
    if not sess and not token:
        return {"error": "console-auth-required（A6API_CONSOLE_TOKEN / A6API_CONSOLE_API_KEY 未配置）"}
    tokens = (account or {}).get("tokens") if isinstance(account, dict) else None
    token_ids: list[int] = []
    if isinstance(tokens, list):
        for item in tokens:
            if not isinstance(item, dict):
                continue
            value = item.get("id")
            if isinstance(value, int) and not isinstance(value, bool) and int(value) not in token_ids:
                token_ids.append(int(value))
    if not token_ids:
        return {"error": "token_id_missing（/api/token/ 未返回 id）"}

    # `/api/subscriptions` 按 token 隔离：只读第一个 token 会把其它 key 的池当成不存在，
    # 池外最优就被误报成偏差。逐个可读 token 合并，同一 (model, subscription id) 只认一份，
    # 再按模型取 `canonical_subscription`（min(id)），与 plan/守卫的读面保持同一规范。
    token_counts: dict[str, int] = {}
    token_errors: list[dict] = []
    subs_by_model: dict[str, list[dict]] = {}
    seen_subs: set[tuple] = set()
    for tid in token_ids:
        try:
            token_subs = _subscriptions(base, sess, token, uid, tid)
        except Exception as exc:  # noqa: BLE001 — 单 token 失败不拖垮其它 token 的证据
            token_errors.append({"tokenId": tid, "error": str(exc)[:180]})
            continue
        token_counts[str(tid)] = len(token_subs)
        for sub in token_subs:
            model = sub.get("model_name")
            if not isinstance(model, str) or not model:
                continue
            try:
                dedupe_key = (model, sub.get("id"))
                if dedupe_key in seen_subs:
                    continue
                seen_subs.add(dedupe_key)
            except TypeError:  # 非标量 id 不参与去重（不可哈希）
                pass
            subs_by_model.setdefault(model, []).append(sub)

    out: dict[str, dict] = {}
    for model, model_subs in subs_by_model.items():
        sub = _pool_preview.canonical_subscription(model_subs)
        if sub is None:
            continue
        info = by_model.get(model) or {}
        scores = info.get("scores") or {}
        members = _pool_preview.manual_member_ids(sub)
        gate = _pool_preview.live_gate(sub)
        member_rows = []
        member_scores = []
        if members is not None:
            for channel in members:
                score = _row_score(scores, channel)
                eligible = _row_eligible(scores, channel)
                if score is not None and eligible is not False:
                    member_scores.append(score)
                member_rows.append({
                    "channel": channel,
                    "score": score,
                    "eligible": eligible,
                    "inMarket": score is not None,
                })
        pool_best = min(member_scores) if member_scores else None
        pool_best_channel = None
        if member_scores:
            pool_best_channel = min(
                (row for row in member_rows
                 if row["score"] is not None and row.get("eligible") is not False),
                key=lambda row: row["score"],
            )["channel"]
        best = info.get("best") or {}
        optimal = _num(best.get("score")) if isinstance(best, dict) else None
        dev = (pool_best / optimal) if pool_best is not None and optimal and optimal > 0 else None
        if dev is not None and dev < 1:
            # 池内成员被市场面标成不合格时，池内最优不应低于全市场最优；
            # 出现这个序关系只能说明两侧证据不一致，不能把 0.84× 当成“最优”。
            dev = None
        # g = S_pool / S_opt - 1. R = 1 - S_opt / S_pool is the replacement gain the
        # engine actually gates on (10%), so 10% R means g >= 11.11%, not 10%.
        gap_ratio = (dev - 1) if dev is not None else None
        replacement_gain = (1 - (1 / dev)) if dev is not None and dev > 0 else None
        if dev is None:
            verdict = "unknown"
        elif gap_ratio is not None and gap_ratio <= 0.05:
            verdict = "optimal"
        elif replacement_gain is not None and replacement_gain < 0.10:
            verdict = "acceptable"
        else:
            verdict = "deviated"
        reasons: list[str] = []
        health = "ok"
        health_reasons: list[str] = []
        if members is None:
            reasons.append("member_face_unreadable")
            health = "unknown"
            health_reasons.append("member_face_unreadable")
        elif not member_rows:
            reasons.append("empty_pool")
            health = "empty"
            health_reasons.append("empty_pool")
        else:
            missing = [row["channel"] for row in member_rows if not row["inMarket"]]
            if missing:
                health = "partial"
                health_reasons.append(f"members_not_in_market:{','.join(str(c) for c in missing[:5])}")
            ineligible = [row["channel"] for row in member_rows if row.get("eligible") is False]
            if ineligible:
                health = "partial"
                health_reasons.append(f"members_ineligible:{','.join(str(c) for c in ineligible[:5])}")
        if dev is None and members is not None:
            reasons.append("score_incomplete")
            if not member_scores and member_rows:
                reasons.append("pool_members_ineligible")
        elif verdict != "optimal":
            optimal_channel = best.get("channel") if isinstance(best, dict) else None
            in_pool = any(row["channel"] == optimal_channel for row in member_rows)
            reasons.append("optimal_not_in_pool" if not in_pool else "pool_order_gap")
        out[model] = {
            "subscriptionId": sub.get("id"),
            "mode": _pool_preview.pool_mode(sub),
            "autoPoolEnabled": sub.get("auto_pool_enabled"),
            "autoMatched": _pool_preview.observed_matched(sub),
            "maxRatio": str(gate.max_ratio) if gate is not None else None,
            "minCacheHitBps": gate.min_cache_hit_rate_bps if gate is not None else None,
            "members": member_rows,
            "memberCount": len(members) if members is not None else None,
            "poolBestScore": pool_best,
            "poolBestChannel": pool_best_channel,
            "optimalChannel": best.get("channel") if isinstance(best, dict) else None,
            "optimalScore": optimal,
            "deviation": round(dev, 4) if dev is not None else None,
            "gapPct": round(gap_ratio * 100, 2) if gap_ratio is not None else None,
            "replacementGain": round(replacement_gain, 4) if replacement_gain is not None else None,
            "replacementGainPct": round(replacement_gain * 100, 2) if replacement_gain is not None else None,
            "verdict": verdict,
            "health": health,
            "healthReasons": health_reasons,
            "reasons": reasons,
        }
    return {
        "tokenId": token_ids[0],  # 兼容旧读面：首个 token
        "tokenIds": token_ids,
        "tokenCounts": token_counts,
        "tokenErrors": token_errors,
        "byModel": out,
    }


# ---- 实际调用面：控制台账单行按模型/渠道聚合（24h 与 7d） ----

def _other_map(row: dict) -> dict:
    raw = row.get("other")
    if isinstance(raw, dict):
        return raw
    if isinstance(raw, str):
        try:
            parsed = json.loads(raw)
        except ValueError:
            return {}
        return parsed if isinstance(parsed, dict) else {}
    return {}


def _usage_window(rows: list[dict], *, window_s: float, now: float) -> dict:
    models: dict[str, dict] = {}
    latest: dict[str, tuple[float, int | None]] = {}
    first_ts: float | None = None
    window_start = now - window_s
    for row in rows:
        if row.get("type") != 2:
            continue
        ts = _epoch_seconds(row.get("created_at"))
        if ts is None or ts < window_start:
            continue
        if first_ts is None or ts < first_ts:
            first_ts = ts
        other = _other_map(row)
        model = str(row.get("model_name") or "unknown")
        channel = row.get("channel")
        try:
            channel_id: int | None = int(channel)
        except (TypeError, ValueError):
            channel_id = None
        prev = latest.get(model)
        if prev is None or ts > prev[0]:
            latest[model] = (ts, channel_id)
        quota = _num(row.get("quota")) or 0.0
        prompt = _num(row.get("prompt_tokens")) or 0.0
        completion = _num(row.get("completion_tokens")) or 0.0
        cache_tokens = _num(other.get("cache_tokens")) or 0.0
        frt = _num(other.get("frt")) or _num(other.get("upstream_header_ms"))
        bucket = models.setdefault(model, {
            "calls": 0, "costUsd": 0.0, "inputTokens": 0.0, "outputTokens": 0.0,
            "cacheTokens": 0.0, "ttft": [], "channels": {},
        })
        bucket["calls"] += 1
        bucket["costUsd"] += quota / QUOTA_PER_USD
        bucket["inputTokens"] += prompt
        bucket["outputTokens"] += completion
        bucket["cacheTokens"] += cache_tokens
        if frt is not None and frt > 0:
            bucket["ttft"].append(frt)
        ch = bucket["channels"].setdefault(channel_id or 0, {
            "channel": channel_id, "calls": 0, "costUsd": 0.0, "cacheTokens": 0.0,
            "inputTokens": 0.0, "ttft": [],
        })
        ch["calls"] += 1
        ch["costUsd"] += quota / QUOTA_PER_USD
        ch["cacheTokens"] += cache_tokens
        ch["inputTokens"] += prompt
        if frt is not None and frt > 0:
            ch["ttft"].append(frt)

    def pct(values: list[float], q: float) -> float | None:
        if not values:
            return None
        return statistics.quantiles(values, n=100)[min(99, max(0, int(q * 100) - 1))] if len(values) > 1 else values[0]

    out_models = {}
    for model, bucket in models.items():
        hits = (bucket["cacheTokens"] / bucket["inputTokens"] * 100) if bucket["inputTokens"] > 0 else None
        for ch in bucket["channels"].values():
            ch["cacheHitPct"] = (ch["cacheTokens"] / ch["inputTokens"] * 100) if ch["inputTokens"] > 0 else None
            ch["ttftP50"] = pct(ch.pop("ttft"), 0.5)
            ch["costUsd"] = round(ch["costUsd"], 6)
        last = latest.get(model)
        out_models[model] = {
            "calls": bucket["calls"],
            "costUsd": round(bucket["costUsd"], 6),
            "inputTokens": int(bucket["inputTokens"]),
            "outputTokens": int(bucket["outputTokens"]),
            "cacheTokens": int(bucket["cacheTokens"]),
            "cacheHitPct": round(hits, 1) if hits is not None else None,
            "ttftP50": pct(bucket.pop("ttft"), 0.5),
            "lastChannel": last[1] if last is not None else None,
            "lastAt": int(round(last[0])) if last is not None else None,
            "channels": sorted(bucket["channels"].values(), key=lambda c: (-c["calls"], c["channel"])),
        }
    total_cache = sum(m["cacheTokens"] for m in models.values())
    total_input = sum(m["inputTokens"] for m in models.values())
    return {
        "calls": sum(m["calls"] for m in out_models.values()),
        "costUsd": round(sum(m["costUsd"] for m in out_models.values()), 6),
        "cacheHitPct": round(total_cache / total_input * 100, 1) if total_input > 0 else None,
        "coverageFrom": int(round(first_ts)) if first_ts is not None else None,
        "coverageSeconds": int(round(now - first_ts)) if first_ts is not None else None,
        "models": out_models,
    }


def _local_usage_windows(now: float) -> dict[str, dict]:
    """读本地 usage.jsonl 尾部，按 1h/6h/24h/7d 聚合真实请求的缓存与 TTFT。

    控制台账单行的 `other.cache_tokens` 在部分模型上恒 0；本地 usage.jsonl 的
    `cache_read` 才是我们真实请求的缓存读数。这里只读文件，不发请求。
    """
    path_text = (os.environ.get("MAGPIE_USAGE_PATH") or "").strip()
    path = Path(path_text).expanduser() if path_text else Path.home() / ".config" / "magpie" / "usage.jsonl"
    windows = {
        key: {"calls": 0, "inputTokens": 0.0, "cacheTokens": 0.0, "models": {}}
        for key, _ in (("1h", 3600), ("6h", 6 * 3600), ("24h", 86400), ("7d", 7 * 86400))
    }
    try:
        with open(path, "rb") as fh:
            fh.seek(0, os.SEEK_END)
            size = fh.tell()
            fh.seek(max(0, size - 8 * 1024 * 1024))
            text = fh.read().decode("utf-8", "ignore")
    except OSError:
        # 文件缺失/不可读 ≠ 调用面没有本地读数：仍返回同一形状（cacheHitPct 等键齐全），
        # 否则 usage_face 读 `lw["cacheHitPct"]` 会直接崩掉整个用量面。
        text = ""
    lines = text.splitlines()
    if lines and not text.endswith("\n"):
        lines = lines[:-1]  # 最后一行可能正在写；不解析半行
    for line in lines:
        try:
            rec = json.loads(line)
        except ValueError:
            continue
        if str(rec.get("provider") or "").lower() != "a6api":
            continue
        raw_t = str(rec.get("t") or "").strip()
        if not raw_t:
            continue
        try:
            ts = datetime.datetime.fromisoformat(raw_t.replace("Z", "+00:00")).timestamp()
        except ValueError:
            continue
        if ts > now + 3600:
            continue
        model = str(rec.get("model") or "unknown")
        in_tok = _num(rec.get("in")) or 0.0
        cache_read = _num(rec.get("cache_read")) or 0.0
        for key, seconds in (("1h", 3600), ("6h", 6 * 3600), ("24h", 86400), ("7d", 7 * 86400)):
            if ts < now - seconds:
                continue
            w = windows[key]
            w["calls"] += 1
            w["inputTokens"] += in_tok + cache_read
            w["cacheTokens"] += cache_read
            bucket = w["models"].setdefault(model, {
                "calls": 0, "inputTokens": 0.0, "cacheTokens": 0.0, "ttft": [],
            })
            bucket["calls"] += 1
            bucket["inputTokens"] += in_tok + cache_read
            bucket["cacheTokens"] += cache_read
            ttft = _num(rec.get("ttft_ms"))
            if ttft is not None and ttft > 0:
                bucket["ttft"].append(ttft)
    for w in windows.values():
        for model, bucket in w["models"].items():
            bucket["cacheHitPct"] = round(bucket["cacheTokens"] / bucket["inputTokens"] * 100, 1) if bucket["inputTokens"] > 0 else None
            values = sorted(bucket.pop("ttft"))
            bucket["ttftP50"] = values[len(values) // 2] if values else None
        w["cacheHitPct"] = round(w["cacheTokens"] / w["inputTokens"] * 100, 1) if w["inputTokens"] > 0 else None
    return windows


def usage_face(log_rows: list[dict] | None, *, error: str | None = None, now: float | None = None) -> dict:
    now_ts = float(now if now is not None else __import__("time").time())
    if error:
        return {"error": error}
    rows = [row for row in (log_rows or []) if isinstance(row, dict)]
    window_seconds = {"1h": 3600, "6h": 6 * 3600, "24h": 86400, "7d": 7 * 86400}
    charge = {
        key: _usage_window(rows, window_s=seconds, now=now_ts)
        for key, seconds in window_seconds.items()
    }
    # 已取到账单历史里最旧的一条扣费行：比窗口起点还新 = 抓取被分页截断，
    # 该窗口的 costUsd 只是下限（不是「窗口内最早一行」，那恒晚于起点）。
    oldest_charge: float | None = None
    for row in rows:
        if row.get("type") != 2:
            continue
        ts = _epoch_seconds(row.get("created_at"))
        if ts is not None and (oldest_charge is None or ts < oldest_charge):
            oldest_charge = ts
    local = _local_usage_windows(now_ts)
    for key, seconds in window_seconds.items():
        lw = local.get(key) or {
            "calls": 0, "inputTokens": 0, "cacheTokens": 0, "cacheHitPct": None, "models": {},
        }
        cw = charge.get(key) or {}
        models = {}
        for model, lv in (lw.get("models") or {}).items():
            cv = (cw.get("models") or {}).get(model) or {}
            models[model] = {
                "calls": lv["calls"],
                "costUsd": cv.get("costUsd"),
                "inputTokens": int(lv["inputTokens"]),
                "cacheTokens": int(lv["cacheTokens"]),
                "cacheHitPct": lv["cacheHitPct"],
                "ttftP50": lv["ttftP50"],
                "lastChannel": cv.get("lastChannel"),
                "lastAt": cv.get("lastAt"),
                "channels": cv.get("channels") or [],
            }
        for model, cv in (cw.get("models") or {}).items():
            if model not in models:
                models[model] = cv
        calls_local = int(lw.get("calls") or 0)
        calls_console = int(cw.get("calls") or 0)
        if calls_local > 0 and calls_console == 0:
            # 本地确有调用、窗口内却没有任何扣费行 → 费用未知（账单滞后/未结算）。
            cost_partial = True
        elif oldest_charge is not None:
            cost_partial = oldest_charge > now_ts - seconds
        else:
            cost_partial = False
        # costUsd 只来自控制台扣费行（唯一实付口径）；本地 usage 不产生费用。
        charge[key] = {
            "calls": calls_local if calls_local > 0 else calls_console,
            "callsLocal": calls_local,
            "callsConsole": calls_console,
            "callsSource": "local" if calls_local > 0 else "console",
            "costUsd": cw.get("costUsd"),
            "costPartial": cost_partial,
            "coverageFrom": cw.get("coverageFrom"),
            "coverageSeconds": cw.get("coverageSeconds"),
            "inputTokens": int(lw["inputTokens"]),
            "cacheTokens": int(lw["cacheTokens"]),
            "cacheHitPct": lw["cacheHitPct"],
            "models": models,
        }
    return {
        "source": "usage.jsonl+console_log",
        "generatedAt": int(now_ts),
        "windows": charge,
    }


def _resolve_account(account_id: str | None = None):
    """按多账号注册表解析目标/活跃 A6API 账号（兼容单账号旧环境变量，零明文输出）。"""
    return _accounts_mod.resolve_active_account(requested_account=account_id)


def _creds(
    account_id: str | None = None,
) -> tuple[str | None, str | None, str | None, str | None]:
    """(api key, None, console token, console uid)：只从注册表/环境读，绝不回显/落盘。"""
    res = _resolve_account(account_id)
    acct = res.account
    if acct is None:
        return (None, None, None, None)
    return (
        acct.model_token or None,
        None,
        acct.console_api_key or None,
        acct.console_uid or None,
    )


def collect_log_rows(base: str, sess: str | None, token: str | None, uid: str | None,
                     pages: int) -> tuple[list[dict], str | None]:
    """控制台账面行（`/api/log/self`，新→旧）：唯一能产生 settled_usd 的 charge 证据来源。

    返回 (rows, error)：error 非空时 rows 是已取到的部分（不假装完整）；缺凭据/pages<=0 → 空表。
    """
    eff = token or sess
    if not eff:
        return [], "console-auth-required（A6API_CONSOLE_TOKEN / A6API_CONSOLE_API_KEY 未配置）"
    if pages <= 0:
        return [], None
    rows: list[dict] = []
    try:
        for p in range(1, pages + 1):
            data = _get_json(
                f"{base}/api/log/self?p={p}&page_size={LOG_PAGE_SIZE}",
                token=eff, uid=uid,
            )
            items = (data.get("data") or {}).get("items") or []
            rows.extend(it for it in items if isinstance(it, dict))
            if len(items) < LOG_PAGE_SIZE:
                break
    except (urllib.error.URLError, OSError, ValueError) as exc:
        return rows, str(exc)[:160]
    return rows, None


def wallet_face(
    base: str,
    sess: str | None,
    uid: str | None,
    *,
    token: str | None = None,
) -> dict:
    """钱包余额面（`/api/user/self`）：quota 是钱包字段。

    token face 的 `remain_quota` 在“按量扣钱包”的账号上恒 0，用它算余额会把
    真实余额读成 0/未知（2026-11-14 事故同源）。钱包面优先，token 面只作明细。
    使用 Bearer (console_token) + New-Api-User 认证。
    """
    eff = token or sess
    if not eff:
        return {"error": "console-auth-required（A6API_CONSOLE_TOKEN / A6API_CONSOLE_API_KEY 未配置）"}
    try:
        data = _get_json(
            f"{base}/api/user/self",
            token=eff,
            uid=uid,
        )
    except (urllib.error.URLError, OSError, ValueError) as exc:
        return {"error": str(exc)[:160]}
    body = data.get("data") if isinstance(data, dict) else None
    if not isinstance(body, dict):
        return {"error": "user/self 无 data"}
    quota = body.get("quota")
    used = body.get("used_quota")
    usd = None
    if isinstance(quota, (int, float)) and not isinstance(quota, bool) and math.isfinite(float(quota)):
        usd = float(quota) / QUOTA_PER_USD_BALANCE
    return {"quota": quota, "usedQuota": used, "balanceUsd": usd}


def build(
    base: str,
    pages: int,
    *,
    raw_sink: dict | None = None,
    account_id: str | None = None,
) -> dict:
    res = _resolve_account(account_id)
    acct = res.account
    key = (acct.model_token or None) if acct is not None else None
    sess = None
    token = (acct.console_api_key or None) if acct is not None else None
    uid = (acct.console_uid or None) if acct is not None else None
    catalog_doc = pricing_face(base, key)
    account_doc = token_face(base, sess, token, uid)
    wallet_doc = wallet_face(base, sess, uid, token=token)
    market = market_face(base, sess, token, uid, pages, raw_sink)
    return {
        "base": base,
        "accountId": acct.id if acct is not None else None,
        "multiAccount": {
            "active": acct.id if acct is not None else None,
            "label": acct.label if acct is not None else None,
            "consoleAuthMode": acct.console_auth_mode if acct is not None else "none",
            "reason": res.reason,
            "allExhausted": bool(res.all_exhausted),
            "standby": list(res.standby_accounts),
            "accounts": [a.id for a in res.all_accounts],
        },
        "catalog": catalog_doc,
        "account": account_doc,
        "wallet": wallet_doc,
        "market": market,
        "routing": routing_face(base, sess, token, uid, acct, market, account_doc),
    }


# ---------------------------------------------------------------- 本地快照导入（契约 §5）


def _scalar(value: object) -> bool:
    """快照行只收标量（字符串/有限数值）；嵌套对象与 NaN/inf 一律丢弃。"""
    if isinstance(value, bool):
        return False
    if isinstance(value, (int, float)):
        return math.isfinite(float(value))
    return isinstance(value, str)


def _balance_usd(account: dict, wallet: dict | None = None) -> float | None:
    """余额优先取钱包面 `/api/user/self.quota`（充值单位 ÷ 50 万），退回 token 面。

    按量扣钱包的账号 token `remain_quota` 恒 0，只用 token 面会把真实余额读成 0；
    两处都不可读 → None（不造假 0）。
    """
    if isinstance(wallet, dict) and not wallet.get("error"):
        usd = wallet.get("balanceUsd")
        if isinstance(usd, (int, float)) and not isinstance(usd, bool) and math.isfinite(float(usd)):
            return float(usd)
    if account.get("error"):
        return None
    remains: list[float] = []
    for item in account.get("tokens") or []:
        if not isinstance(item, dict) or item.get("unlimitedQuota"):
            continue
        quota = item.get("remainQuota")
        if isinstance(quota, bool) or not isinstance(quota, (int, float)):
            continue
        num = float(quota)
        if math.isfinite(num):
            remains.append(num)
    if not remains:
        return None
    return sum(remains) / QUOTA_PER_USD


def _balance_rows(account: dict) -> list[dict]:
    """token face → 白名单行（无 remain/used 的 token 也保留身份面，缺键不补 null）。"""
    rows: list[dict] = []
    for item in account.get("tokens") or []:
        if not isinstance(item, dict):
            continue
        row = {k: item[k] for k in _BALANCE_ROW_KEYS if k in item and _scalar(item[k])}
        if row:
            rows.append(row)
    return rows


def _other_field(value: object) -> str | None:
    """日志行 other（dict 或 JSON 字符串）→ 扁平标量 JSON 字符串（账本 parse_other 两种形态都认）。

    嵌套对象/数组与非标量一律丢弃：other 只应承载缓存/市场价元数据，不复制未知结构。
    """
    raw = value
    if isinstance(raw, str):
        try:
            raw = json.loads(raw)
        except ValueError:
            return None
    if not isinstance(raw, dict):
        return None
    flat = {k: v for k, v in raw.items() if isinstance(k, str) and _scalar(v)}
    if not flat:
        return None
    return json.dumps(flat, ensure_ascii=False, sort_keys=True, separators=(",", ":"))


def _charge_row(item: dict) -> dict:
    """账单/渠道行 → charge_snapshot 白名单行；listing 价不是实扣，缺白名单键就不落（不猜键名）。

    ledger 契约：缺 ``id`` 又带 ``quota``/``created_at`` 的行会记 invalid，缺 ``type`` 同样 invalid；
    故账单身份键只在行本体带 type 时保留——listing 行退化成纯身份/价格元数据，不产生 settled。
    带 type 的控制台日志行（/api/log/self）原样保留 id/quota/other/content 等，账本据此算
    settled_usd 并读欠费/价格保护标记。

    ``content`` 限长 ``CHARGE_CONTENT_LIMIT``：超长截断保留前缀，另置 ``truncated=true``
    外显全文未落盘（截断不静默）。其余未知键（凭据/描述/成功率）一律不落。
    """
    row: dict = {}
    for key in _CHARGE_ROW_KEYS:
        if key in item and _scalar(item[key]):
            row[key] = item[key]
    for alias, target in _CHARGE_ROW_ALIASES.items():
        if target not in row and alias in item and _scalar(item[alias]):
            row[target] = item[alias]
    other = _other_field(item.get("other"))
    if other is not None:
        row["other"] = other
    for key, value in item.items():
        if isinstance(key, str) and key.startswith(_CHARGE_ROW_PREFIXES) and _scalar(value):
            row[key] = value
    content = row.get("content")
    if isinstance(content, str) and len(content) > CHARGE_CONTENT_LIMIT:
        row["content"] = content[:CHARGE_CONTENT_LIMIT]
        row["truncated"] = True
    if "type" not in row:
        for key in _BILL_ROW_KEYS:
            row.pop(key, None)
    return row


def build_snapshots(doc: dict, raw_items: list[dict], log_rows: list[dict] | None = None,
                    *, imported_at: str | None = None) -> dict[str, dict]:
    """三面读数 → 两个快照文档（只写 a6api 站条目；余额取 token face，账单行只白名单）。

    ``log_rows`` 是控制台日志行（可结算来源，排在前）；``raw_items`` 是渠道市场 listing 行
    （无 type → 账本 skip，只作渠道/价格对照）。两者都过同一白名单。
    """
    ts = imported_at or datetime.datetime.now(datetime.timezone.utc).isoformat(timespec="seconds")
    account = doc.get("account") or {}
    charge_rows = [_charge_row(it) for it in log_rows or [] if isinstance(it, dict)]
    charge_rows += [_charge_row(it) for it in raw_items if isinstance(it, dict)]
    return {
        BALANCE_SNAPSHOT_NAME: {
            "schema_version": SNAPSHOT_SCHEMA_VERSION,
            "stations": {
                A6API_STATION_ID: {
                    "imported_at": ts,
                    "source": SNAPSHOT_SOURCE,
                    "balance_usd": _balance_usd(account, doc.get("wallet")),
                    "rows": _balance_rows(account),
                }
            },
        },
        CHARGE_SNAPSHOT_NAME: {
            "schema_version": SNAPSHOT_SCHEMA_VERSION,
            "stations": {
                A6API_STATION_ID: {
                    "imported_at": ts,
                    "source": SNAPSHOT_SOURCE,
                    "balance_usd": None,  # 账单面不带余额；settled 只由独立账单行产生
                    "rows": [r for r in charge_rows if r],
                }
            },
        },
    }


# ---- relay 账号卡本地用量快照（§5.1）：复用本次已取的 wallet/token/log 行，零额外 HTTP ----

A6API_DISPLAY_NAME = "A6API"


def _epoch_seconds(value: object) -> float | None:
    """日志行 created_at → epoch 秒（>1e12 视为毫秒）；非有限数 → None（不猜时间）。"""
    if isinstance(value, bool) or not isinstance(value, (int, float)):
        return None
    num = float(value)
    if not math.isfinite(num):
        return None
    return num / 1000.0 if num > 1e12 else num


def _row_type(value: object) -> int | None:
    """账单行 type 归一（站方恒为整数；缺失/非数 → None，绝不按 0 猜）。"""
    if isinstance(value, bool) or not isinstance(value, (int, float)):
        return None
    num = float(value)
    return int(num) if math.isfinite(num) else None


def today_spend_usd(log_rows: list[dict] | None, *, now: object = None) -> float | None:
    """今日（北京日界）已结算消耗：只累加 type=2 扣费行的 quota ÷ 50 万。

    type 1（充值）/type 5（失败台账）不计数——settled 与 credits 永不混算；没抓到日志行 →
    None（「没抓」不等于「今日 0」，未知保持未知）。
    """
    if not log_rows:
        return None
    day_start = usage_snap.bj_day_start(now=now)
    total = 0.0
    for row in log_rows:
        if not isinstance(row, dict) or _row_type(row.get("type")) != 2:
            continue
        created = _epoch_seconds(row.get("created_at"))
        if created is None or created < day_start:
            continue
        quota = row.get("quota")
        if isinstance(quota, bool) or not isinstance(quota, (int, float)):
            continue
        amount = float(quota)
        if math.isfinite(amount):
            total += amount
    return total / QUOTA_PER_USD

def fetch_today_spend_usd(base: str, token: str, uid: str | None, *, now: object = None) -> float:
    """当日全量扣费（USD）：`/api/log/self/stat` 自北京零点起的 quota 合计（÷50 万）。

    与 a6api_spend_watch 的账户全量口径同源：日志行分页（默认 300 行）在高流量日
    只覆盖最近一小段窗口，行求和会把今日消耗低报一个数量级，故卡面今日值只能走
    本接口。失败抛错由调用方转未知——禁回落截断行求和冒充全量。
    """
    since = int(usage_snap.bj_day_start(now=now))
    totals = _scope_mod.fetch_usage_totals(base, token, uid or "", since, console_token=token)
    charge = totals.get("charge_usd") if isinstance(totals, dict) else None
    if isinstance(charge, bool) or not isinstance(charge, (int, float)) or not math.isfinite(float(charge)):
        raise RuntimeError(f"stat 当日合计缺失或非数字: {charge!r}（禁回落 0 伪造今日消耗）")
    return float(charge)


def usage_card(doc: dict, log_rows: list[dict] | None, *,
               log_error: str | None = None, now: object = None,
               today_usd_override: float | None = None,
               today_error: str | None = None) -> tuple[dict | None, str | None]:
    """本次刷新已取到的三面 → (relay 账号卡 payload, 失败原因)。

    - `(card, None)` 拿到可用读数（余额或今日至少一项）→ 成功刷新；
    - `(None, 原因)` 读数失败（网络/HTTP/解析）→ 写者保留上次成功卡面并标 `stale`；
    - `(None, None)` 结构性不可查（缺 console 会话）或没有任何可用读数 → 不改档。

    `log_error` 非空且无 `today_usd_override` 时「今日消耗」置未知：半截分页求和会低报今日
    （漏掉 <3h 告警证据）；`today_usd_override`（stat 当日全量）优先，stat 失败
    （`today_error` 非空）时同样置未知，绝不拿截断的 3 页日志行求和冒充全天消费。
    余额/keys 面照旧可写。余额只取钱包/token 面（credits），绝不把账单 settled 混进来。
    """
    wallet = doc.get("wallet") if isinstance(doc.get("wallet"), dict) else {}
    account = doc.get("account") if isinstance(doc.get("account"), dict) else {}
    balance = _balance_usd(account, wallet)
    tokens = account.get("tokens") if isinstance(account.get("tokens"), list) else None
    if today_usd_override is not None:
        today = today_usd_override
    elif log_error or today_error:
        today = None
    else:
        today = today_spend_usd(log_rows, now=now)
    if balance is None and today is None:
        reasons = [
            str(face.get("error"))
            for face in (wallet, account)
            if isinstance(face.get("error"), str) and face.get("error").strip()
        ]
        if not reasons or all(r.startswith("console-auth-required") for r in reasons):
            return None, None
        return None, "; ".join(reasons)[:300]
    rate, eta = usage_snap.rate_and_eta(balance, today, now=now)
    card = usage_snap.build_card(
        plan=A6API_DISPLAY_NAME,
        user="{0} keys".format(len(tokens)) if tokens else "",
        balance_usd=balance,
        today_usd=today,
        keys=len(tokens) if tokens is not None else None,
        rate_usd_per_h=rate,
        eta_hours=eta,
    )
    return card, None


def write_usage_snapshot(doc: dict, log_rows: list[dict] | None, *,
                         log_error: str | None = None,
                         snapshot_dir_override: str | Path | None = None,
                         now: object = None,
                         account_id: str | None = None,
                         key_tail: str | None = None,
                         today_usd_override: float | None = None,
                         today_error: str | None = None) -> tuple[Path, bool]:
    """写 a6api 站的 relay 账号卡快照；返回 (档案路径, 本次是否真的写了)。

    多账号隔离（严禁不同账号互相覆写余额）：
    - 默认/主账号（`default` 或未指定）：写入 `a6api`（向后兼容）与 `a6api#default`；
    - 非默认账号（如 `google2` / `swwstm`）：只写入 `a6api#<account_id>`（及可选
      `a6api#key-<tail>`），绝不覆盖 `a6api` 主槽快照——relay 的默认账号卡不会把
      别的账号余额当成自己的。
    """
    card, error = usage_card(doc, log_rows, log_error=log_error, now=now,
                             today_usd_override=today_usd_override, today_error=today_error)
    path = usage_snap.snapshot_path(snapshot_dir(snapshot_dir_override))
    if card is None and error is None:
        return path, False
    eff_id = str(account_id or doc.get("accountId") or "default").strip().lower() or "default"
    payload = dict(card) if card is not None else usage_snap.failure_card(error)
    if card is not None and eff_id:
        payload["accountId"] = eff_id
    targets: list[str] = []
    if eff_id == "default":
        targets.append(A6API_STATION_ID)
        targets.append(f"{A6API_STATION_ID}#default")
    else:
        targets.append(f"{A6API_STATION_ID}#{eff_id}")
    if key_tail:
        tail = str(key_tail).strip().lower()
        if len(tail) >= 4:
            targets.append(f"{A6API_STATION_ID}#key-{tail[-4:]}")
    state_target = snapshot_dir(snapshot_dir_override)
    for carrier_key in dict.fromkeys(targets):
        usage_snap.write_snapshot(
            carrier_key,
            payload,
            error=error,
            state_dir=state_target,
            now=now,
        )
    return path, True


def _default_status_snapshot_path() -> Path:
    explicit = (os.environ.get("A6API_ROUTER_STATUS_SNAPSHOT") or "").strip()
    if explicit:
        return Path(explicit).expanduser()
    from .._compat import resolve_cache_path

    return resolve_cache_path("a6api-router", "status.json")


def write_status_snapshot(doc: dict, path: str | Path | None = None) -> Path:
    """原子写页面读取的 status.json（0600）；后台阶段与人工刷新共用同一份契约。"""
    target = Path(path).expanduser() if path else _default_status_snapshot_path()
    target.parent.mkdir(parents=True, exist_ok=True, mode=0o700)
    tmp = target.with_name(f"{target.name}.tmp-{os.getpid()}-{int(time.time() * 1000)}")
    try:
        with open(tmp, "w", encoding="utf-8") as fh:
            json.dump(doc, fh, ensure_ascii=False)
            fh.flush()
            os.fsync(fh.fileno())
        os.chmod(tmp, 0o600)
        os.replace(tmp, target)
    finally:
        if tmp.exists():
            try:
                tmp.unlink()
            except OSError:
                pass
    return target


def main(argv: list[str] | None = None) -> int:
    ap = argparse.ArgumentParser(description="A6API 关键信息聚合（只读）")
    ap.add_argument("--base", default=DEFAULT_BASE)
    ap.add_argument("--account", default=None, help="指定 A6API 账号 id（默认自动解析当前活跃账号）")
    ap.add_argument("--pages", type=int, default=6, help="渠道市场抓取页数（每页 100）")
    ap.add_argument("--json", action="store_true", help="输出 JSON（默认即 JSON）")
    ap.add_argument(
        "--write-snapshot",
        action="store_true",
        help=(
            "刷新成功后把白名单余额/账单快照原子写入 billing-guard 状态目录（默认关；"
            "写失败 exit 2 且原快照不变），并写 relay 账号卡本地快照 usage-snapshots.json"
            "（今日消耗额外 1 次 stat 全量合计）。自动链绝不隐式启用该模式。"
        ),
    )
    ap.add_argument(
        "--write-status-snapshot",
        action="store_true",
        help=(
            "把本次 JSON 原子写入页面读取的 status.json（默认 "
            "A6API_ROUTER_STATUS_SNAPSHOT 或 <cache>/a6api-router/status.json）。"
            "后台 a6api-status 阶段使用；测试不传即不触碰真实缓存。"
        ),
    )
    ap.add_argument(
        "--status-snapshot",
        default=None,
        metavar="PATH",
        help="--write-status-snapshot 的目标路径（默认见上）",
    )
    ap.add_argument(
        "--snapshot-dir",
        default=None,
        metavar="DIR",
        help=(
            f"快照目录覆盖（默认 {snapshot_dir()}；"
            "env MAGPIE_BILLING_STATE_DIR / BILLING_GUARD_STATE_DIR 优先）"
        ),
    )
    ap.add_argument(
        "--log-pages",
        type=int,
        default=DEFAULT_LOG_PAGES,
        metavar="N",
        help=(
            f"仅 --write-snapshot 生效：控制台日志（/api/log/self）抓取页数，每页 {LOG_PAGE_SIZE} 行，"
            "默认 %(default)s；0 表示不抓（快照只剩 listing 行，不产生 settled；"
            "账号卡「今日消耗」仍走 stat 全量合计，与日志分页无关）"
        ),
    )
    args = ap.parse_args(argv)
    base = args.base.rstrip("/")
    raw: dict = {}
    try:
        doc = build(base, args.pages, raw_sink=raw, account_id=args.account)
    except LookupError as exc:
        print(f"[error] {exc}", file=sys.stderr)
        return 2
    log_rows: list[dict] = []
    log_error: str | None = None
    today_usd_override: float | None = None
    today_error: str | None = None
    if args.write_snapshot:
        _, sess, token, uid = _creds(args.account)
        log_rows, log_error = collect_log_rows(base, sess, token, uid, args.log_pages)
        if log_error:
            print(
                f"[warn] 控制台日志行读取失败（本次快照不含 charge 证据，卡片今日消耗置未知）: {log_error}",
                file=sys.stderr,
            )
        doc["usage"] = usage_face(log_rows, error=log_error)
        eff_token = token or sess
        if eff_token:
            try:
                today_usd_override = fetch_today_spend_usd(base, eff_token, uid)
            except (RuntimeError, OSError, ValueError, TypeError) as exc:
                today_error = str(exc)[:160]
                print(
                    f"[warn] 当日 stat 全量合计读取失败（卡片今日消耗置未知，不回落截断行求和）: {today_error}",
                    file=sys.stderr,
                )
    try:
        from .. import peer_sync as _peer_sync
        doc["peerSync"] = _peer_sync.cluster_summary()
    except Exception:  # noqa: BLE001
        pass
    print(json.dumps(doc, ensure_ascii=False))
    if args.write_status_snapshot:
        try:
            status_path = write_status_snapshot(doc, args.status_snapshot)
        except OSError as exc:
            print(f"[error] status 快照写入失败（原快照保持不变）: {exc}", file=sys.stderr)
            return 2
        print(f"[snapshot] status->{status_path}", file=sys.stderr)
    if args.write_snapshot:
        try:
            paths = write_snapshot_documents(
                build_snapshots(doc, raw.get("items") or [], log_rows),
                snapshot_dir_override=args.snapshot_dir,
            )
        except (SnapshotInvalid, OSError) as exc:
            print(f"[error] 快照写入失败（原快照保持不变）: {exc}", file=sys.stderr)
            return 2
        print(
            "[snapshot] " + " ".join(f"{name}->{path}" for name, path in paths.items()),
            file=sys.stderr,
        )
        # 账号卡用量快照：同一次刷新、同一 state_dir；今日消耗走 stat 全量合计（见上），
        # 失败只影响卡片读数，已写成的 balance/charge 不回滚（账本证据优先）。
        try:
            acct_key, _, _, _ = _creds(args.account)
            usage_path, usage_written = write_usage_snapshot(
                doc,
                log_rows,
                log_error=log_error,
                snapshot_dir_override=args.snapshot_dir,
                account_id=doc.get("accountId") or args.account,
                key_tail=(acct_key[-4:] if isinstance(acct_key, str) and len(acct_key) >= 4 else None),
                today_usd_override=today_usd_override,
                today_error=today_error,
            )
        except (OSError, usage_snap.UsageSnapshotError) as exc:
            print(f"[error] usage 快照写入失败（balance/charge 已写入）: {exc}", file=sys.stderr)
            return 2
        print(
            "[snapshot] usage->{0}{1}".format(
                usage_path, "" if usage_written else "（无可用读数，未改动档案）"
            ),
            file=sys.stderr,
        )
    return 0


if __name__ == "__main__":
    sys.exit(main())
