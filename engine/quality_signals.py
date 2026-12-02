#!/usr/bin/env python3
"""quality_signals — 被动质量信号（自动链唯一允许的「质量」证据面）。

定位（2026-11-15 上游 mu-zi-lee/magpie-intelligence-check 调研后的裁定）：
- **自动链禁止主动探针**。本模块只消费 agent 真实对话**已经产生**的 route_event
  （`billing_adapter.normalize_route_event()` 归一后的 routing 事件包：usage / route /
  evidence_ref / occurred_at），纯函数、零 IO、零网络；不发 completion、不读控制台、
  不跑 LLM、不答题。上游「智商检测」里的人工题库不进任何自动门禁。
- 主动答题只在人工命令 `scripts/quality_probe.py`（另有 `active_channel_fingerprint.py`）
  里执行；本模块既不开子进程也不 import 它们——自动链拿不到任何需要新请求的证据。
- 本模块只产 **finding 字典**（reason/severity/note），**不产动作、不写状态、不改
  verdicts**：换路/熔断的决策与台账仍是 `billing_guard.gate()` 与其执行器单写者。

判据口径（保守，宁可漏报不可误伤）：
- 失败分类闭集 `ok/client/rate_limit/auth/unavailable/fail/unknown`：检测本身不可用
  （超时/连接失败/5xx 网关）**不是质量差**，只用来把该窗样本判为不可信；客户端自身错误
  （400/422/499 取消）不罚站；429 独立退避；欠费是资金事实、不算质量。
- `completion_shrink` 必须与**同模型的其他站或历史窗**基线比较，且该组 ok 样本
  ≥ min_requests 才成立；单次/小样本永不判。
- `output_truncated` 必须事件里真有 `finish_reason`；缺字段即 unknown（None），
  **绝不**当 0 处理，也不据此推断任何模型身份。
- 缓存命中一律用 token 分区自算（anthropic：prompt 不含 cache → 相加作分母；
  openai/gemini：总输入已含 cache → prompt 即分母），不用平台宣传值。
"""

from __future__ import annotations

import datetime
import statistics
from typing import Any, Iterable

# ---- 常量（单一真源，供 CLI/卡片复用） ----

# 默认统计窗：7 天（与 billing_guard 的 168 帧/7 天窗同口径）。
WINDOW_SECONDS = 7 * 86400
# 样本门：低于该请求数只 finding 之外的沉默（不评判质量）。
MIN_REQUESTS = 20
# 检测不可用占比达到该比例 → 该组证据不可信，不做质量评判。
UNAVAILABLE_DOMINANCE = 0.5
# completion 腰斩阈值：低于基线的 50% 才算 shrunk。
SHRINK_RATIO = 0.5
# 截断率告警阈值。
TRUNCATION_RATIO = 0.3

# 失败分类闭集（= 契约 §2.7 的可用性面；station_balance/route_price_guard 等资金/价格
# 事实由 billing_guard 承载，这里统一并入 fail/unknown，避免两套重复语义）。
OUTCOME_OK = "ok"
OUTCOME_CLIENT = "client"
OUTCOME_RATE_LIMIT = "rate_limit"
OUTCOME_AUTH = "auth"
OUTCOME_UNAVAILABLE = "unavailable"
OUTCOME_FAIL = "fail"
OUTCOME_UNKNOWN = "unknown"
OUTCOMES = (
    OUTCOME_OK,
    OUTCOME_CLIENT,
    OUTCOME_RATE_LIMIT,
    OUTCOME_AUTH,
    OUTCOME_UNAVAILABLE,
    OUTCOME_FAIL,
    OUTCOME_UNKNOWN,
)

# 传输/网关型不可用标记（检测不可用 ≠ 站点质量差）。
_UNAVAILABLE_MARKERS = (
    "timeout",
    "timed out",
    "deadline exceeded",
    "connection reset",
    "connection refused",
    "connection aborted",
    "connection closed",
    "socket hang up",
    "network error",
    "network is unreachable",
    "dial tcp",
    "no route to host",
    "tls handshake",
    "upstream connect",
    "http2",
    "stream error",
    "eof",
)
# 调用方自身造成的失败（取消/非法请求），不罚站。
_CLIENT_MARKERS = (
    "context canceled",
    "context cancelled",
    "canceled",
    "cancelled",
    "invalid_request",
    "invalid request",
    "bad request",
)
# 明确账户欠费/额度耗尽：真实失败但归属资金面，不判质量差。
_DEBT_MARKERS = ("余额不足", "欠费", "insufficient", "no credit", "payment required")

# finish_reason 可能的落点（route_event 包目前没有该字段；有就统计，没有即 None）。
_FINISH_REASON_PATHS = (
    ("route", "finish_reason"),
    ("evidence_ref", "finish_reason"),
    ("finish_reason",),
)


# ---- 基础取值助手（全部容忍脏数据：未知即 None，不猜） ----


def _as_int(value: Any) -> int | None:
    """非负整数取值；bool/负数/非数字 → None（脏数据不猜）。"""
    if isinstance(value, bool) or value is None:
        return None
    if isinstance(value, int):
        return value if value >= 0 else None
    if isinstance(value, float):
        if value != value or value < 0 or value != int(value):  # NaN/负数/非整
            return None
        return int(value)
    if isinstance(value, str) and value.strip():
        try:
            parsed = float(value)
        except ValueError:
            return None
        if parsed < 0 or parsed != int(parsed):
            return None
        return int(parsed)
    return None


def _parse_ts(value: Any) -> float | None:
    """事件时间 → epoch 秒；非法/缺失 → None。支持 epoch 数与 ISO8601。"""
    if isinstance(value, bool) or value is None:
        return None
    if isinstance(value, (int, float)):
        return float(value) if value == value else None
    if isinstance(value, str) and value.strip():
        text = value.strip().replace("Z", "+00:00")
        try:
            return datetime.datetime.fromisoformat(text).timestamp()
        except ValueError:
            return None
    return None


def _sub(event: Any, key: str) -> dict:
    """取子字典（缺失/类型不对 → 空字典，调用方按缺字段处理）。"""
    if not isinstance(event, dict):
        return {}
    value = event.get(key)
    return value if isinstance(value, dict) else {}


def _text(event: dict, *path: str) -> str | None:
    """按字段路径取字符串（大小写保留）；缺失/非字符串 → None。"""
    cur: Any = event
    for key in path:
        if not isinstance(cur, dict):
            return None
        cur = cur.get(key)
    if isinstance(cur, str) and cur.strip():
        return cur.strip()
    return None


def _has_marker(text: str | None, markers: tuple[str, ...]) -> bool:
    if not text:
        return False
    lowered = text.lower()
    return any(marker in lowered for marker in markers)


# ---- 事件访问器（route_event 包结构固定，见 billing_adapter） ----


def _usage(event: dict) -> dict:
    return _sub(event, "usage")


def _route(event: dict) -> dict:
    return _sub(event, "route")


def _evidence(event: dict) -> dict:
    return _sub(event, "evidence_ref")


def event_identity(event: dict) -> tuple[str | None, str | None, str | None]:
    """事件身份三元组 (station_id, provider_id, model)；缺项即 None，不造空模型。"""
    if not isinstance(event, dict):
        return (None, None, None)
    def _norm(value: Any) -> str | None:
        if isinstance(value, str) and value.strip():
            return value.strip()
        return None
    return (_norm(event.get("station_id")), _norm(event.get("provider_id")), _norm(event.get("model")))


def status_of(event: dict) -> int | None:
    """事件状态码（route.status）；缺失/非法 → None（= 无法确认成功）。"""
    return _as_int(_route(event).get("status"))


def error_text_of(event: dict) -> str | None:
    """事件携带的错误文本（仅本地诊断用；route_event 只存截断后的 error 摘要）。"""
    return _text(event, "evidence_ref", "error")


# ---- ① 失败分类 ----


def classify_outcome(event: dict) -> str:
    """把一条 route_event 归入失败闭集（`OUTCOMES` 之一）。

    被动信号：只读已经发生的路由事件，**不发起任何探测**。

    语义（契约 §2.7）：
    - 2xx → ok；
    - 429 → rate_limit（独立退避，不作缓存/价格证据）；
    - 400/408/422/499（含 error 里的 canceled/invalid_request）→ client（调用方问题，不罚站）；
    - 401/403/404 → auth（认证/配置/模型不可用：告警，不当欺诈）；
    - 502/503/504、status 缺失、5xx 且 error 含 timeout/connection 类 → unavailable
      （**检测不可用 ≠ 质量差**，只让该窗样本失去可信度）；
    - 其它 5xx 无传输标记 → fail；明确欠费 → fail（资金事实，不判质量）；
    - 其余 → unknown（不猜）。
    """
    status = status_of(event)
    error = error_text_of(event)

    if status is not None:
        if 200 <= status < 300:
            return OUTCOME_OK
        if status == 429:
            return OUTCOME_RATE_LIMIT
        if status in (401, 403, 404):
            return OUTCOME_AUTH
        if status in (400, 408, 422, 499):
            return OUTCOME_CLIENT
        if status in (502, 503, 504):
            return OUTCOME_UNAVAILABLE
        if 500 <= status < 600:
            return OUTCOME_UNAVAILABLE if _has_marker(error, _UNAVAILABLE_MARKERS) else OUTCOME_FAIL
        if 400 <= status < 500:
            # 4xx 兜底：明确是调用方问题才归 client，否则不猜。
            if _has_marker(error, _CLIENT_MARKERS):
                return OUTCOME_CLIENT
            return OUTCOME_UNKNOWN
        return OUTCOME_UNKNOWN

    # status 缺失：先看错误文本能否归因，否则一律视为「无法确认可用性」。
    if _has_marker(error, _DEBT_MARKERS):
        return OUTCOME_FAIL
    if _has_marker(error, _CLIENT_MARKERS):
        return OUTCOME_CLIENT
    return OUTCOME_UNAVAILABLE


# ---- ② 聚合 ----


def input_partitions(event: dict) -> tuple[int, int] | None:
    """按协议归一 token 分区，返回 (total_input, cache_read)；不可比 → None。

    被动信号：只用事件自带的 usage 分区，不额外请求任何东西。
    - anthropic（routing 的 `in` 不含 cache 分区）：total = prompt+read+write+write_1h；
    - openai/gemini（总输入已含 cache）：total = prompt；
    - 缺失分量按 0 计，但总量为 0 → None（无法算比例，不用 0 冒充）。
    """
    usage = _usage(event)
    protocol = _text(event, "evidence_ref", "usage_protocol") or "anthropic"
    keys = ("prompt", "cache_read", "cache_write", "cache_write_1h")
    counts: dict[str, int] = {}
    for key in keys:
        value = _as_int(usage.get(key))
        counts[key] = 0 if value is None else value
    cache_read = counts["cache_read"]
    if protocol == "anthropic":
        total = counts["prompt"] + cache_read + counts["cache_write"] + counts["cache_write_1h"]
    else:
        total = counts["prompt"]
    if total <= 0:
        return None
    if cache_read > total:
        # 计数不守恒 = unknown，禁猜（与 billing_adapter 同一不变量）。
        return None
    return (total, cache_read)


def finish_reason_of(event: dict) -> str | None:
    """事件里的 finish_reason（若 relay/路由日志带了该字段）；没有 → None（= unknown）。"""
    for path in _FINISH_REASON_PATHS:
        value = _text(event, *path)
        if value is not None:
            return value.lower()
    return None


def _p50(values: list[int]) -> float | None:
    return float(statistics.median(values)) if values else None


def summarize(
    events: Iterable[dict],
    *,
    now: float,
    window_s: float = WINDOW_SECONDS,
) -> dict:
    """把 route_event 流按 (station_id, provider_id, model) 聚合成质量视图。

    被动信号：只做已发生事件的统计，**不发起任何探测**、不读文件、不写状态。

    返回 `{"window_s", "now", "min_requests", "events": {total,counted,outside_window,invalid},
    "groups": [row...]}`；每行含 requests / outcomes / ok / fail / unavailable /
    completion_mean / completion_p50 / completion_zero_ratio / truncation_ratio /
    cache_hit / sample_ok（sample_ok 以 MIN_REQUESTS 为门）。completion 三项统计只取
    ok 事件（失败事件的 0 不是质量证据）；truncation 只统计带 finish_reason 的事件，
    无字段即 None。窗口外（早于 now-window_s 或晚于 now，后者为时钟漂移）事件只计数，
    不进聚合；身份全缺（既无 provider 也无 model）的事件记 invalid。
    `station_id` 可能为 None（routing 日志本身不带站归属，站维度由上层注入或按
    provider 映射；本模块**不猜**：None 就是 None，绝不按 provider 名反推站）。
    """
    window_s = float(window_s)
    lower = float(now) - window_s
    groups: dict[tuple[str | None, str | None, str | None], dict[str, Any]] = {}
    total = counted = outside = invalid = 0

    for event in events:
        total += 1
        if not isinstance(event, dict):
            invalid += 1
            continue
        ts = _parse_ts(event.get("occurred_at"))
        if ts is None:
            invalid += 1
            continue
        if ts < lower or ts > float(now):
            outside += 1
            continue
        station, provider, model = event_identity(event)
        if provider is None and model is None:
            invalid += 1
            continue
        key = (station, provider, model)
        row = groups.get(key)
        if row is None:
            row = groups[key] = {
                "station_id": station,
                "provider_id": provider,
                "model": model,
                "requests": 0,
                "outcomes": {name: 0 for name in OUTCOMES},
                "completions": [],
                "cache_total_input": 0,
                "cache_read": 0,
                "finish_known": 0,
                "finish_length": 0,
            }
        counted += 1
        row["requests"] += 1
        outcome = classify_outcome(event)
        row["outcomes"][outcome] += 1

        completion = _as_int(_usage(event).get("completion"))
        if completion is not None:
            row["completions"].append((completion, outcome == OUTCOME_OK))

        parts = input_partitions(event)
        if parts is not None:
            row["cache_total_input"] += parts[0]
            row["cache_read"] += parts[1]

        finish = finish_reason_of(event)
        if finish is not None:
            row["finish_known"] += 1
            if finish == "length":
                row["finish_length"] += 1

    out_groups: list[dict[str, Any]] = []
    for row in sorted(
        groups.values(),
        key=lambda r: (r["station_id"] or "", r["provider_id"] or "", r["model"] or ""),
    ):
        # completion 统计只取 **ok 事件**：失败/不可用事件的 completion 常为 0，
        # 混进来会把 p50 直接砸成 0，等于把「检测不可用」当成质量差。
        ok_completions = [value for value, is_ok in row["completions"] if is_ok]
        zero_hits = [1 for value in ok_completions if value == 0]
        requests = row["requests"]
        entry = {
            "station_id": row["station_id"],
            "provider_id": row["provider_id"],
            "model": row["model"],
            "requests": requests,
            "outcomes": dict(row["outcomes"]),
            "ok": row["outcomes"][OUTCOME_OK],
            "client": row["outcomes"][OUTCOME_CLIENT],
            "rate_limit": row["outcomes"][OUTCOME_RATE_LIMIT],
            "auth": row["outcomes"][OUTCOME_AUTH],
            "unavailable": row["outcomes"][OUTCOME_UNAVAILABLE],
            "fail": row["outcomes"][OUTCOME_FAIL],
            "unknown": row["outcomes"][OUTCOME_UNKNOWN],
            "unavailable_ratio": (row["outcomes"][OUTCOME_UNAVAILABLE] / requests) if requests else 0.0,
            "completion_mean": (statistics.fmean(ok_completions) if ok_completions else None),
            "completion_p50": _p50(ok_completions),
            "completion_zero_ratio": (
                (len(zero_hits) / len(ok_completions)) if ok_completions else None
            ),
            "truncation_ratio": (
                (row["finish_length"] / row["finish_known"]) if row["finish_known"] else None
            ),
            "truncation_known": row["finish_known"],
            "cache_hit": (
                (row["cache_read"] / row["cache_total_input"]) if row["cache_total_input"] else None
            ),
            "cache_input_tokens": row["cache_total_input"],
            "cache_read_tokens": row["cache_read"],
            "sample_ok": requests >= MIN_REQUESTS,
        }
        out_groups.append(entry)

    return {
        "window_s": window_s,
        "now": float(now),
        "min_requests": MIN_REQUESTS,
        "events": {
            "total": total,
            "counted": counted,
            "outside_window": outside,
            "invalid": invalid,
        },
        "groups": out_groups,
    }


# ---- ③ finding（不产动作、不写状态） ----


def _baseline_rows(baseline: Any) -> list[dict]:
    """把基线输入摊平成行列表；支持 summary dict / 行列表 / {key: 行或 p50} 映射。"""
    if baseline is None:
        return []
    if isinstance(baseline, dict):
        rows = baseline.get("groups")
        if isinstance(rows, list):
            return [row for row in rows if isinstance(row, dict)]
        out: list[dict] = []
        for key, value in baseline.items():
            if isinstance(value, dict):
                out.append(value)
            elif isinstance(value, (int, float)) and not isinstance(value, bool):
                if isinstance(key, tuple) and len(key) == 3:
                    out.append(
                        {
                            "station_id": key[0],
                            "provider_id": key[1],
                            "model": key[2],
                            "completion_p50": float(value),
                        }
                    )
                else:
                    out.append({"model": key if isinstance(key, str) else None,
                                "completion_p50": float(value)})
        return out
    if isinstance(baseline, (list, tuple)):
        return [row for row in baseline if isinstance(row, dict)]
    return []


def baseline_p50(baseline: Any, group: dict) -> float | None:
    """取该组的对照基线 p50：优先**同模型的其他站**，其次同站历史窗。

    被动信号：基线只来自调用方注入的历史汇总（同样是被动证据），不发探针。
    """
    rows = _baseline_rows(baseline)
    model = group.get("model")
    same_model = [row for row in rows if row.get("model") == model]
    if not same_model:
        return None
    identity = (group.get("station_id"), group.get("provider_id"))
    others = [
        row
        for row in same_model
        if (row.get("station_id"), row.get("provider_id")) != identity
    ]
    pool = others or same_model
    values = [
        float(row["completion_p50"])
        for row in pool
        if isinstance(row.get("completion_p50"), (int, float))
        and not isinstance(row.get("completion_p50"), bool)
    ]
    return float(statistics.median(values)) if values else None


def quality_findings(
    summary: dict,
    *,
    baseline: Any = None,
    min_requests: int = MIN_REQUESTS,
    min_ratio: float = SHRINK_RATIO,
) -> list[dict]:
    """从被动汇总里挑出质量 finding（只读、纯函数、**不发起任何探测**）。

    规则（全部要求足量真实样本）：
    - 样本不足（requests < min_requests）或 unavailable 占比 ≥ 一半 → 该组不出 finding：
      检测不可用 ≠ 质量差；宁可沉默也不误伤。
    - `completion_shrink`（P2）：ok 样本 ≥ min_requests，且 completion_p50 低于同模型
      基线（其他站优先/历史窗回落）的 min_ratio（默认 50%）。
    - `output_truncated`（P2）：finish_reason 已知样本里 length 占比 > 30%（已知样本数
      写进 note，由消费方自行权衡）；该字段缺失时 truncation_ratio 为 None，永不判。

    返回 finding 字典列表（reason/severity/note + 身份与观测值）；**不产动作、不写状态**，
    换路/熔断由 billing_guard.gate() 与执行器决定。
    """
    groups = summary.get("groups") if isinstance(summary, dict) else None
    if not isinstance(groups, list):
        return []

    findings: list[dict] = []
    for group in groups:
        if not isinstance(group, dict):
            continue
        requests = group.get("requests")
        if not isinstance(requests, int) or requests < min_requests:
            continue
        unavailable = group.get("unavailable")
        unavailable_ratio = (unavailable / requests) if isinstance(unavailable, int) and requests else 0.0
        if unavailable_ratio >= UNAVAILABLE_DOMINANCE:
            continue

        identity = {
            "scope": "quality",
            "station_id": group.get("station_id"),
            "provider_id": group.get("provider_id"),
            "model": group.get("model"),
            "requests": requests,
        }

        ok_samples = group.get("ok")
        observed = group.get("completion_p50")
        if isinstance(ok_samples, int) and ok_samples >= min_requests and isinstance(observed, (int, float)):
            base = baseline_p50(baseline, group)
            if base is not None and base > 0 and observed < base * min_ratio:
                findings.append(
                    {
                        "reason": "completion_shrink",
                        "severity": "P2",
                        **identity,
                        "ok_samples": ok_samples,
                        "observed_p50": float(observed),
                        "baseline_p50": float(base),
                        "threshold_ratio": float(min_ratio),
                        "note": (
                            f"completion_p50 {float(observed):.1f} 低于同模型基线 "
                            f"{float(base):.1f} 的 {float(min_ratio):.0%}（ok 样本 {ok_samples}）；"
                            "仅提示，不产动作"
                        ),
                    }
                )

        truncation = group.get("truncation_ratio")
        known = group.get("truncation_known")
        if (
            isinstance(truncation, (int, float))
            and not isinstance(truncation, bool)
            and isinstance(known, int)
            and known > 0
            and float(truncation) > TRUNCATION_RATIO
        ):
            findings.append(
                {
                    "reason": "output_truncated",
                    "severity": "P2",
                    **identity,
                    "truncation_ratio": float(truncation),
                    "truncation_known": known,
                    "note": (
                        f"finish_reason=length 占比 {float(truncation):.2f} > "
                        f"{TRUNCATION_RATIO:.0%}（已知样本 {known}）；仅提示，不产动作"
                    ),
                }
            )
    return findings
