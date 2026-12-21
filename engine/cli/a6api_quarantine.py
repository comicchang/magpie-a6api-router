#!/usr/bin/env python3
"""A6API 失效渠道的精确归因与剔除（事后账本，零探针）。

数据链（全部是已发生的真实请求，不额外发探活）：
  1. `~/Library/Logs/magpie/app.log` 的网关失败行
     `gateway: <who>'s call to <provider>/<model> on <station> failed: <status> after <ms>ms: <msg>`
     → 提取模型、状态码、消息里的上游 request_id（UUID）。
  2. `GET /api/log/self?request_ids=<uuid,...>`（A6API 控制台）把 request_id 映射到
     真正服务的渠道：`items[].channel_id / model_name / type`（type=5 错误、2 消费）。
  3. `POST /api/marketplace/channels/<channel_id>/disable?model=<model>`（body 需非空
     reason）把该 (渠道, 模型) 加入用户黑名单 —— 渠道随即从候选集合消失，后续请求
     不再派发到它；`POST .../channels/<channel_id>/restore?model=<model>` 可撤销。

CLI：
  quarantine --models a6api/x [--apply] [--window-min 30] [--min-failures 2]
  unblock    --models a6api/x [--apply] [--reason-prefix auto-quarantine]

默认 dry-run（只打印计划）；`--apply` 才写平台。凭据只从环境变量
`A6API_CONSOLE_TOKEN` + `A6API_CONSOLE_UID` 读取（与 a6api_route_pin 同口径）。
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
import json
import os
import re
import sys
import tempfile
import time
import urllib.error
import urllib.parse
import urllib.request
from datetime import datetime, timezone
from pathlib import Path
from typing import Any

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
if str(REPO_ROOT) not in sys.path:  # 允许 `python3 scripts/a6api_quarantine.py`
    sys.path.insert(0, str(REPO_ROOT))

from . import a6api_route_pin as rp  # noqa: E402
from .. import a6api_scope, channel_ranker, latency_gate, pool_preview  # noqa: E402
from .a6api_route_pin import (  # noqa: E402
    ApiError,
    DEFAULT_BASE,
    _request,
    require_credentials,
)
from .. import load_engine_module as _load_engine_module  # noqa: E402

_http_mod = _load_engine_module("a6api_http")
_DEFAULT_REQUIRE_CREDENTIALS = require_credentials
_ACTIVE_CONSOLE_TOKEN: str = ""


def _resolve_auth(account_id: str | None = None):
    if require_credentials is not _DEFAULT_REQUIRE_CREDENTIALS:
        tok, uid = require_credentials()
        return _http_mod.ConsoleAuth(
            mode="bearer",
            token=tok,
            uid=uid,
            account_id=account_id or "default",
            token_name=rp.DEFAULT_TOKEN_NAME,
        )
    return _http_mod.require_account_credentials(account_id)


@contextlib.contextmanager
def _auth_context(auth):
    global _ACTIVE_CONSOLE_TOKEN
    prev = _ACTIVE_CONSOLE_TOKEN
    _ACTIVE_CONSOLE_TOKEN = (
        getattr(auth, "token", "") or ""
        if getattr(auth, "mode", "") == "bearer"
        else ""
    )
    with rp._account_context(auth):
        try:
            yield auth
        finally:
            _ACTIVE_CONSOLE_TOKEN = prev


def _expand_models_arg(raw_models: list[str] | None) -> list[str]:
    out: list[str] = []
    seen: set[str] = set()
    for item in raw_models or []:
        for part in str(item or "").split(","):
            name = part.strip()
            if name and name not in seen:
                seen.add(name)
                out.append(name)
    return out

from .._compat import env_get, resolve_cache_path, resolve_state_path

DEFAULT_LOG = Path.home() / "Library/Logs/magpie/app.log"
DEFAULT_VERDICTS = resolve_state_path("billing-guard", "verdicts.json")
REASON_PREFIX = "auto-quarantine"
BAIT_REASON_PREFIX = "auto-bait:v1"
BAIT_WRITE_BATCH = 6
#: 仅当 pool_mode == "unknown" 时，延迟链路不写平台（auto 与 Strategy B manual 池均按 2026-11-26 裁定允许平台级 block 病态慢渠道）。
MANUAL_POOL_NOTE = "池模式不可判定：本链路只报告，不写平台"
LOOKBACK_S = 900          # request_ids 查询窗口（≤15 天平台限制，这里只看近 15 分钟）

_LINE_RE = re.compile(
    r"^(?P<date>\d{4}/\d{2}/\d{2} \d{2}:\d{2}:\d{2}) gateway: .*?call to "
    r"(?P<provider>[^\s/]+)/(?P<model>\S+) on (?P<station>\S+) failed: "
    r"(?P<status>\d{3}) after (?P<latency>\d+)ms: (?P<message>.*)$"
)
_UUID_RE = re.compile(r"[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}", re.I)


def parse_gateway_failures(text: str, *, now: float | None = None,
                           window_s: float = 3600.0) -> list[dict[str, object]]:
    """app.log 文本 → 网关失败记录（只保留 window 内、status ≥ 400 的行）。"""
    now_ts = now if now is not None else datetime.now(timezone.utc).timestamp()
    out: list[dict[str, object]] = []
    for raw in text.splitlines():
        match = _LINE_RE.match(raw.strip())
        if match is None:
            continue
        try:
            # app.log 的时间戳是**本机本地时间**（不是 UTC）：naive 解析后按本机时区
            # 归一成 epoch，否则窗口判定会整体偏 8h（历史行被当未来/新行被当过期）。
            at = datetime.strptime(match.group("date"), "%Y/%m/%d %H:%M:%S").astimezone().timestamp()
        except ValueError:
            continue
        if at > now_ts + 60:      # 未来时间（时钟/时区坏档）拒绝，避免把历史行算成新鲜
            continue
        if now_ts - at > window_s:
            continue
        try:
            status = int(match.group("status"))
        except ValueError:
            continue
        if status < 400:
            continue
        message = match.group("message")
        rid = _UUID_RE.search(message)
        out.append({
            "at": at,
            "provider": match.group("provider"),
            "model": match.group("model"),
            "station": match.group("station"),
            "status": status,
            "latency_ms": int(match.group("latency")),
            "request_id": rid.group(0) if rid else None,
            "message": message[:200],
        })
    return out


def failing_models(records: list[dict[str, object]], *, window_s: float, min_failures: int,
                   now: float | None = None) -> dict[str, list[dict[str, object]]]:
    """按 `provider/model` 聚合最近窗口内的失败；达到阈值才返回（未达阈值的模型不动）。"""
    now_ts = now if now is not None else datetime.now(timezone.utc).timestamp()
    grouped: dict[str, list[dict[str, object]]] = {}
    for rec in records:
        if now_ts - rec["at"] > window_s:
            continue
        grouped.setdefault(f"{rec['provider']}/{rec['model']}", []).append(rec)
    return {key: rows for key, rows in grouped.items() if len(rows) >= min_failures}


def _parse_row_other(row: dict[str, Any]) -> dict[str, Any] | None:
    raw_other = row.get("other")
    if isinstance(raw_other, dict):
        return raw_other
    if isinstance(raw_other, str) and raw_other.strip().startswith("{"):
        try:
            parsed = json.loads(raw_other)
            if isinstance(parsed, dict):
                return parsed
        except (TypeError, ValueError):
            return None
    return None


def _extract_row_attempted_channel_ids(row: dict[str, Any]) -> list[int]:
    """提取 A6API 智能路由失败行 `other.smart_route_attempts` 中的去重保序正整数渠道 ID。"""
    other = _parse_row_other(row)
    if other is None:
        return []
    raw_attempts = other.get("smart_route_attempts")
    if not isinstance(raw_attempts, list):
        return []
    out: list[int] = []
    for item in raw_attempts:
        if not isinstance(item, dict):
            continue
        val = item.get("channel_id")
        if isinstance(val, int) and not isinstance(val, bool) and val > 0 and val not in out:
            out.append(val)
    return out


def _extract_row_channel_id(row: dict[str, Any]) -> int | None:
    """从 A6API /api/log/self 日志行提取真实上游渠道 ID。

    A6API 智能路由日志（尤其 type=5 失败行）常把顶层 channel 填 0、channel_name 留空，
    将真实渠道写入 other.actual_channel_id / other.smart_route_attempts / channel_name。
    按 顶层 → other 单渠道字段 → smart_route_attempts（唯一渠道）→ channel_name 顺序解析。
    """
    for key in ("channel_id", "channel"):
        val = row.get(key)
        if isinstance(val, int) and not isinstance(val, bool) and val > 0:
            return val
    other = _parse_row_other(row)
    if other is not None:
        for key in ("actual_channel_id", "channel_id"):
            val = other.get(key)
            if isinstance(val, int) and not isinstance(val, bool) and val > 0:
                return val
        snap = other.get("channel_ratio_snapshot")
        if isinstance(snap, dict):
            val = snap.get("channel_id")
            if isinstance(val, int) and not isinstance(val, bool) and val > 0:
                return val
        attempts = _extract_row_attempted_channel_ids(row)
        if len(attempts) == 1:
            return attempts[0]
    cname = row.get("channel_name")
    if isinstance(cname, str):
        m = re.search(r"\bChannel\s+ID\s+(\d+)\b", cname, re.IGNORECASE)
        if m:
            cid = int(m.group(1))
            if cid > 0:
                return cid
    return None


def resolve_channels(request_ids: list[str], *, base: str, sess: str, uid: str,
                     console_token: str = "",
                     now: float | None = None,
                     lookback_s: float = LOOKBACK_S) -> dict[str, dict[str, object]]:
    """request_id → {channel_id, model_name, type}；未命中（平台未记录）不出现在结果里。"""
    ids = [rid for rid in dict.fromkeys(request_ids) if rid]
    if not ids:
        return {}
    now_ts = now if now is not None else datetime.now(timezone.utc).timestamp()
    out: dict[str, dict[str, object]] = {}
    items: list = []
    effective_token = console_token or ("" if sess else _ACTIVE_CONSOLE_TOKEN)
    # 平台单次最多 100 个 request_ids：分批查询后合并，绝不静默丢弃后面的 id。
    for start in range(0, len(ids), 100):
        chunk = ids[start:start + 100]
        query = urllib.parse.urlencode({
            "start_timestamp": int(now_ts - lookback_s),
            "end_timestamp": int(now_ts + 60),
            "p": 1,
            "page_size": 100,
            "request_ids": ",".join(chunk),
        })
        payload = (
            _request("GET", f"{base}/api/log/self?{query}", sess, uid,
                     console_token=effective_token)
            if (effective_token and not sess)
            else _request("GET", f"{base}/api/log/self?{query}", sess, uid)
        )
        items.extend((payload.get("data") or {}).get("items") or [])
    for row in items:
        if not isinstance(row, dict):
            continue
        rid = row.get("request_id")
        if not isinstance(rid, str) or rid not in ids:
            continue
        channel = _extract_row_channel_id(row)
        attempted = _extract_row_attempted_channel_ids(row)
        model = row.get("model_name")
        if (channel is not None or attempted) and model:
            entry: dict[str, object] = {"channel_id": channel, "model_name": model, "type": row.get("type")}
            if attempted:
                entry["attempted_channel_ids"] = attempted
            out[rid] = entry
    return out


def _action_request(url: str, sess: str, uid: str,
                    body: dict[str, Any] | None = None,
                    *, console_token: str = "") -> dict[str, Any]:
    """marketplace 动作端点（disable/restore）的 POST。

    这类端点回 `{"message":"","success":true}`（**没有** `data` 包装），与
    `/api/subscriptions` 的 `{"data": …}` 契约不同；用 `_request` 会被判成「响应缺 data」
    并把一次成功的写报成失败（2026-11-23 实测：disable 已落库却报错）。这里按
    `success == true` 或存在 `data` 判定成功，其余一律 ApiError。
    """
    tok = console_token or sess or _ACTIVE_CONSOLE_TOKEN
    headers = {"Accept": "application/json", "User-Agent": "curl/8.7.1"}
    if tok:
        headers["Authorization"] = f"Bearer {tok}"
    if uid:
        headers["New-Api-User"] = uid
    data = None
    if body is not None:
        data = json.dumps(body).encode("utf-8")
        headers["Content-Type"] = "application/json"
    req = urllib.request.Request(url, data=data, headers=headers, method="POST")
    raw = ""
    for attempt in range(2):
        try:
            with _http_mod.open_url(req, timeout=20, default_open=urllib.request.urlopen) as resp:
                raw = resp.read().decode("utf-8", "replace")
            break
        except urllib.error.HTTPError as exc:
            detail = ""
            try:
                detail = exc.read().decode("utf-8", "replace")[:200]
            except OSError:
                pass
            raise ApiError(f"POST {url} -> HTTP {exc.code}: {detail}") from exc
        except (urllib.error.URLError, OSError) as exc:
            if attempt == 0:
                time.sleep(0.5)
                continue
            raise ApiError(f"POST {url} -> {exc}") from exc
    try:
        parsed = json.loads(raw)
    except ValueError as exc:
        raise ApiError(f"POST {url} -> 非 JSON 响应: {raw[:120]!r}") from exc
    if not isinstance(parsed, dict):
        raise ApiError(f"POST {url} -> 响应非对象: {raw[:120]!r}")
    if parsed.get("success") is True or "data" in parsed:
        return parsed
    raise ApiError(f"POST {url} -> 平台未确认成功: {raw[:200]!r}")


_IDEMPOTENT_DISABLE_CODES = (
    "model_not_in_channel_marketplace",
    "channel_not_found",
    "already_disabled",
)


def block_channel(channel_id: int, model: str, *, base: str, sess: str, uid: str,
                  reason: str) -> None:
    """用户级禁用 (渠道, 模型)：渠道从候选集合消失（reason 必填，空串被平台拒绝）。

    平台返回 `model_not_in_channel_marketplace` / `channel_not_found` / `already_disabled`
    表明该渠道/模型组合已不在市场或已被禁用（期望后置条件已成立），按幂等成功处理而非报错卡死。
    """
    query = urllib.parse.urlencode({"model": model})
    try:
        _action_request(f"{base}/api/marketplace/channels/{int(channel_id)}/disable?{query}",
                        sess, uid, {"reason": reason})
    except ApiError as exc:
        msg = str(exc)
        if any(code in msg for code in _IDEMPOTENT_DISABLE_CODES):
            print(f"  ℹ channel {channel_id} / {model} 已不在市场或已禁用（幂等跳过）", file=sys.stderr)
            return
        raise


def restore_channel(channel_id: int, model: str, *, base: str, sess: str, uid: str) -> None:
    query = urllib.parse.urlencode({"model": model})
    _action_request(f"{base}/api/marketplace/channels/{int(channel_id)}/restore?{query}",
                    sess, uid)


def list_blocked(*, base: str, sess: str, uid: str,
                 page_size: int = 100, max_pages: int = 20) -> list[dict[str, object]]:
    """用户被禁渠道全量（分页）：只读第一页会让第 101+ 条永远得不到自动释放。"""
    out: list[dict[str, object]] = []
    for page in range(1, max_pages + 1):
        url = (
            f"{base}/api/marketplace/my-blocks?supplier_p=1&channel_p={page}"
            f"&page_size={page_size}"
        )
        payload = (
            _request("GET", url, sess, uid, console_token=_ACTIVE_CONSOLE_TOKEN)
            if (_ACTIVE_CONSOLE_TOKEN and not sess)
            else _request("GET", url, sess, uid)
        )
        data = payload.get("data") or {}
        channels = data.get("channels") or []
        rows = [row for row in channels if isinstance(row, dict)]
        out.extend(rows)
        if len(rows) < page_size:
            break
    return out


BALANCE_MESSAGE_RE = re.compile(r"insufficient|balance|欠费|余额", re.I)


def _is_balance_failure(rec: dict[str, object]) -> bool:
    """只有资金/额度类失败才进永久渠道黑名单；429/5xx 瞬态失败只作诊断。

    402 = 平台明确的余额/额度拒绝；401/403 等**必须**带余额措辞才算资金失败——
    `403 Access denied` 是渠道权限/风控，不能因为状态码就永久禁用渠道
    （2026-11-21 复核 P1：一次 403 就拉黑 24h）。
    """
    status = rec.get("status")
    if isinstance(status, int):
        if status == 402:
            return True
        if status == 429 or status >= 500:
            return False
    return bool(BALANCE_MESSAGE_RE.search(str(rec.get("message") or "")))


def plan_quarantine(records: list[dict[str, object]], resolutions: dict[str, dict[str, object]], *, models: list[str],
                    now: float | None = None, window_s: float = 1800.0,
                    min_failures: int = 2) -> dict[str, object]:
    """纯函数：失败记录 + request_id 归因 → 待禁用 (channel, model) 与未归因计数。"""
    now_ts = now if now is not None else datetime.now(timezone.utc).timestamp()
    chosen = failing_models(records, window_s=window_s, min_failures=min_failures, now=now_ts)
    targets: dict[tuple[int, str], int] = {}
    unattributed: dict[str, int] = {}
    for key, rows in chosen.items():
        provider, _, model = key.partition("/")
        if models and f"{provider}/{model}" not in models and model not in models:
            continue
        for rec in rows:
            if not _is_balance_failure(rec):
                # 429/5xx 等瞬态失败不进永久黑名单（平台 disable 无 TTL）：只留诊断。
                continue
            rid = rec.get("request_id")
            # 只有 a6api 源站的请求才会出现在 A6API 日志里；其它站（codex/relay/...）
            # 的失败没有 A6API request_id 可查，直接计未归因，不做无意义查询。
            hit = resolutions.get(rid) if (rid and provider == "a6api") else None
            if hit is None:
                unattributed[key] = unattributed.get(key, 0) + 1
                continue
            pair = (int(hit["channel_id"]), str(hit["model_name"]))
            targets[pair] = targets.get(pair, 0) + 1
    # 归因后的**单渠道**同样要过阈值：模型级 2 次失败分散到两个渠道 ≠ 任一渠道坏，
    # 否则一次 Access denied + 一次别的渠道失败就能禁用渠道（2026-11-21 复核 P1）。
    if min_failures > 0:
        targets = {pair: n for pair, n in targets.items() if n >= int(min_failures)}
    return {
        "window_s": window_s,
        "min_failures": min_failures,
        "targets": [{"channel_id": cid, "model": model, "failures": n,
                     "reason": f"{REASON_PREFIX}: {n} gateway failures"}
                    for (cid, model), n in sorted(targets.items())],
        "unattributed": unattributed,
        "models": sorted(chosen),
    }


def _cmd_quarantine(args: argparse.Namespace) -> int:
    log = Path(args.log).expanduser()
    if not log.is_file():
        raise SystemExit(f"日志不存在: {log}")
    now = datetime.now(timezone.utc).timestamp()
    window_s = args.window_min * 60
    records = parse_gateway_failures(log.read_text(encoding="utf-8", errors="replace"),
                                     now=now, window_s=window_s)
    ids = [rec["request_id"] for rec in records if rec.get("request_id")]
    auth = _resolve_auth(getattr(args, "account", None))
    sess, uid = auth.token, auth.uid
    base = DEFAULT_BASE
    models_filter = _expand_models_arg(args.models)
    with _auth_context(auth):
        resolutions = resolve_channels(ids, base=base, sess=sess, uid=uid, now=now,
                                       lookback_s=window_s + 300)
        plan = plan_quarantine(records, resolutions, models=models_filter,
                               now=now, window_s=window_s, min_failures=args.min_failures)
        print(f"窗口 {args.window_min}min 内失败 {len(records)} 条；命中模型 {len(plan['models'])} 个；"
              f"可归因渠道 {len(plan['targets'])} 个")
        for target in plan["targets"]:
            print(f"  channel {target['channel_id']} model {target['model']} "
                  f"failures={target['failures']}")
        for model, count in sorted(plan["unattributed"].items()):
            print(f"  未归因（平台无该 request_id 记录，通常是跨站改派）{model}: {count}")
        if not plan["targets"]:
            print("无需要剔除的渠道")
            return 0
        if not args.apply:
            print("DRY：未写平台（--apply 才禁用）")
            return 0
        for target in plan["targets"]:
            try:
                block_channel(target["channel_id"], target["model"], base=base, sess=sess,
                              uid=uid, reason=target["reason"])
                print(f"  已禁用 channel {target['channel_id']} / {target['model']}")
            except ApiError as exc:
                print(f"  禁用失败 channel {target['channel_id']}: {exc}")
        return 0


def _cmd_unblock(args: argparse.Namespace) -> int:
    auth = _resolve_auth(getattr(args, "account", None))
    sess, uid = auth.token, auth.uid
    base = DEFAULT_BASE
    models_filter = _expand_models_arg(args.models)
    with _auth_context(auth):
        rows = list_blocked(base=base, sess=sess, uid=uid)
        prefix = args.reason_prefix
        cutoff = None
        if args.max_age_hours:
            cutoff = datetime.now(timezone.utc).timestamp() - args.max_age_hours * 3600
        picked = [row for row in rows
                  if str(row.get("reason") or "").startswith(prefix)
                  and (not models_filter or row.get("model_name") in models_filter)
                  and (cutoff is None or float(row.get("created_at") or 0) <= cutoff)]
        for row in picked:
            print(f"  待撤销 channel {row.get('channel_id')} / {row.get('model_name')} "
                  f"reason={row.get('reason')!r}")
        if not args.apply:
            print("DRY：未写平台（--apply 才恢复）")
            return 0
        for row in picked:
            try:
                restore_channel(int(row["channel_id"]), str(row["model_name"]),
                                base=base, sess=sess, uid=uid)
                print(f"  已恢复 channel {row['channel_id']} / {row['model_name']}")
            except ApiError as exc:
                print(f"  恢复失败 channel {row.get('channel_id')}: {exc}")
        return 0


# 批量上限（红宝书 §6.6：不做 1800s 时间门与每日次数限制；lazy 语义由「确认窗
# （平台重新测量）+ 爆炸半径 + 每轮条数」承担，不是靠时间窗限流）。
LATENCY_WRITE_BATCH = 2
# 解封数据源：**匿名**市场面 `GET /api/marketplace/public/channels/search`。
# 前端未登录时走的就是它（bundle：`"channels/search" === e && !vt()` →
# `e = "public/channels/search"`，请求标 `anonymous: true`）。它与账号面唯一的差别
# 是**不按本账号黑名单过滤**（账号面强制 `include_user_disabled: false`）——所以封禁
# 中的渠道在这里照样有行，且带市场聚合统计（p50_ttft_ms / throughput_tps /
# sample_count / last_sample_at）。实测：主账号封掉的 deepseek 渠道在账号面 192 行里
# 0 条可见，匿名面第一页全部可见。由此解封不需要观察者账号、不需要自测请求、不花钱。
# 只翻**第一页**（用户 2026-11-23 裁定）：廉价/优质的渠道本来就在第一页，被封禁后若它
# 仍在被调用，也基本落在第一页；翻完全部页只是多花几倍请求读同一批「不可能恢复」的长尾。
PUBLIC_MARKET_PAGES = 1
PUBLIC_MARKET_PAGE_SIZE = 100


def fetch_public_market(model: str, *, base: str,
                        pages: int = PUBLIC_MARKET_PAGES,
                        page_size: int = PUBLIC_MARKET_PAGE_SIZE) -> list[dict[str, Any]]:
    """匿名拉该模型的市场行（无凭据）。失败的页只告警；拿不到行 = 没有证据。"""
    out: list[dict[str, Any]] = []
    for page in range(1, max(1, int(pages)) + 1):
        url = (f"{base}/api/marketplace/public/channels/search"
               f"?model={urllib.parse.quote(str(model))}&sort=default"
               f"&page={page}&page_size={int(page_size)}")
        req = urllib.request.Request(
            url,
            headers={"Accept": "application/json", "User-Agent": _http_mod.UA},
        )
        try:
            with _http_mod.open_url(req, timeout=30, default_open=urllib.request.urlopen) as resp:
                payload = json.loads(resp.read().decode("utf-8", "replace"))
        except (urllib.error.URLError, OSError, ValueError) as exc:
            print(f"  ⚠ 匿名市场面读取失败（{model} page {page}：{exc}）",
                  file=sys.stderr)
            break
        items = ((payload.get("data") or {}).get("items") or [])
        if not isinstance(items, list):
            break
        # 盖抓取时刻：`ttft_ms()` 用 `observed_at` 判样本新鲜度与坏行（样本晚于抓取
        # 时刻）。匿名面不带这个字段，但它就是**此刻**读到的行，所以等于抓取时刻。
        stamp = int(time.time())
        out.extend(dict(row, observed_at=row.get("observed_at") or stamp)
                   for row in items if isinstance(row, dict))
        if len(items) < int(page_size):
            break
    return [row for row in out if row.get("model_name") == model]


def _latency_state_path() -> Path:
    override = env_get("MAGPIE_A6_ROUTER_STATE_DIR", "DOTAI_A6_ROUTER_STATE_DIR")
    root = Path(override).expanduser() if override else resolve_cache_path("a6api-router")
    return root / "latency-guard.json"


def load_pending(path: Path | None = None) -> dict[str, dict[str, Any]]:
    """上一轮的「待确认」延迟剔除候选（本机状态；畸形/缺失 → 空）。"""
    p = path or _latency_state_path()
    try:
        doc = json.loads(p.read_text(encoding="utf-8"))
    except (OSError, ValueError):
        return {}
    pending = doc.get("pending") if isinstance(doc, dict) else None
    if not isinstance(pending, dict):
        return {}
    return {str(k): v for k, v in pending.items() if isinstance(v, dict)}


def save_pending(pending: dict[str, dict[str, Any]], path: Path | None = None) -> None:
    """原子写待确认状态（0600）。可重建的派生状态，写不进只告警不阻断。"""
    p = path or _latency_state_path()
    p.parent.mkdir(parents=True, exist_ok=True)
    fd, tmp = tempfile.mkstemp(dir=str(p.parent), suffix=".tmp")
    try:
        with os.fdopen(fd, "w", encoding="utf-8") as fh:
            json.dump({"pending": pending}, fh, ensure_ascii=False, indent=1)
        os.chmod(tmp, 0o600)
        os.replace(tmp, p)
    except OSError as exc:
        try:
            os.unlink(tmp)
        except OSError:
            pass
        print(f"  ⚠ 待确认状态写不进（{exc}）：本轮确认窗从零开始", file=sys.stderr)


def _fmt_ttft(value: int | None) -> str:
    if value is None:
        return "—"
    return (f"{value}ms(平台高频桶†)" if latency_gate.is_censored(value)
            else f"{value}ms")


def _latency_report(plan: dict[str, Any], *, applied: bool, writable: bool,
                    note: str | None = None,
                    ratios: dict[int, float] | None = None) -> None:
    """单模型报告：竞争圈分布（判读用）+ 池内逐渠道决议（判定用）。

    全部判据都是**该模型竞争圈内**的分布量：没有任何跨模型绝对阈值。
    """
    model = plan["model"]
    if plan["threshold_ms"] is None:
        print(f"[{model}] 竞争圈基线不可用（有效 ttft 行 {plan['known']}"
              f" < {latency_gate.TTFT_MIN_MODEL_ROWS}），本模型不判")
        return
    ratios = ratios or {}
    blocked_now = {item["channel_id"] for item in plan["to_block"]}
    blocked_all = set(plan["blocked"]) | blocked_now
    surviving = [ratios[c] for c in ratios if c not in blocked_all]
    floor_ratio = min(surviving) if surviving else None
    sigma = plan.get("sigma_ms")
    head = (f"[{model}] 竞争圈 {plan['window']}（n={plan['known']}"
            f"/{plan['window_size']} 条有 ttft）：中位 {plan['median_ms']:g}ms"
            f" · σ {sigma:g}ms（下侧 (中位−P25)/0.674）· P25 {plan['p25_ms']:g}"
            f" · P75 {plan['p75_ms']:g}")
    if plan.get("degenerate"):
        head += "  ⚠σ 退化（整窗同桶）"
    if not writable and note:
        head += f"（{note}：本轮只报告，不写平台）"
    print(head)
    print(f"  判据：封 z≥{latency_gate.Z_BLOCK:g}σ **且** ≥{latency_gate.MEDIAN_BLOCK_MULT:g}×中位"
          f"（5σ 线 ≈ {plan['threshold_ms']}ms）；解封=匿名市场首字"
          f" ≤{latency_gate.MEDIAN_RELEASE_MULT:g}×中位 **且** z≤{latency_gate.Z_RELEASE:g}σ"
          f"（样本≥{latency_gate.TTFT_RELEASE_MIN_SAMPLES}、≤"
          f"{latency_gate.TTFT_RELEASE_MAX_AGE_S // 3600}h 内测过）"
          f"；掺水 z≤-{latency_gate.Z_SUSPECT:g}σ 仅记录")
    top10 = (plan.get("windows") or {}).get(10) or {}
    if top10.get("median_ms"):
        print(f"  Top10 窗口（n={top10.get('known', 0)}）：中位 {top10['median_ms']:g}ms"
              f" · σ {top10.get('sigma_ms') or 0:g}ms · P25 {top10.get('p25_ms'):g}"
              f" · P75 {top10.get('p75_ms'):g}")
    censored_pct = plan["censored"] / plan["known"] if plan["known"] else 0.0
    market = plan.get("market") or {}
    if market.get("priced"):
        cache_median = market.get("cache_median_bps")
        print(f"  市场在售 {market['total']} 条（可评价 {market['priced']}）："
              f"价格中位 ×{market['price_median']:.4f}（均值 ×{market['price_mean']:.4f}）"
              f" · 缓存中位 {cache_median / 100:.1f}%（均值 "
              f"{(market.get('cache_mean_bps') or 0) / 100:.1f}%）"
              f" · 首字中位 {market.get('ttft_median_ms') or 0:g}ms"
              f"（均值 {market.get('ttft_mean_ms') or 0:g}ms，n={market.get('known')}）"
              f" · 窗口 Top{plan['window_size'] or 0} 价格中位 "
              f"×{plan['price_median'] or 0:.4f} / 缓存中位 "
              f"{(plan['cache_median_bps'] or 0) / 100:.1f}%")
    print(f"  截尾≥12.8s 桶 {plan['censored']} 条 = {censored_pct:.0%}；"
          f"tps n={plan['tps_known']}（覆盖 {plan['tps_known'] / max(1, plan['rows']):.0%}）"
          f"中位 {plan['tps_median'] if plan['tps_median'] is not None else '—'}"
          f"{'' if plan['tps_reliable'] else '（不可靠：吞吐腿不生效）'}")
    print(f"  池成员 {plan['members']}；本链路已封 {len(plan['blocked'])}"
          f"（人工 {len(plan['manual_blocked'])}）；本轮后封禁占比 {plan['block_share']:.0%}")
    if plan["block_share"] > latency_gate.TTFT_WARN_BLOCK_SHARE:
        print(f"  ⚠ 封禁占比 {plan['block_share']:.0%} > "
              f"{latency_gate.TTFT_WARN_BLOCK_SHARE:.0%}：池子在向「贵而快」漂移，"
              f"考虑放宽 max_ratio 或换模型")
    # 逐渠道：池内**全部**成员（健康成员也要可见），按 ttft 降序。
    rows = []
    for item in plan["vetoes"]:
        rows.append((item, "veto"))
    seen = {item["channel_id"] for item in plan["vetoes"]}
    for channel in plan["unknown"]:
        if channel not in seen:
            rows.append(({"channel_id": channel,
                          "ttft_ms": plan.get("member_ttft", {}).get(channel),
                          "tps": plan.get("member_tps", {}).get(channel),
                          "arm": "unknown"}, "unknown"))
            seen.add(channel)
    for channel in plan.get("members_list") or []:
        if channel in seen:
            continue
        rows.append(({"channel_id": channel,
                      "ttft_ms": plan.get("member_ttft", {}).get(channel),
                      "tps": plan.get("member_tps", {}).get(channel),
                      "arm": "ok"}, "ok"))
    suspects = {item["channel_id"]: item for item in plan.get("suspects") or []}
    medium = float(plan["median_ms"])
    for item, kind in rows:
        channel = item["channel_id"]
        cost = ratios.get(channel)
        ttft = item["ttft_ms"]
        parts = [f"#{channel}"]
        parts.append(f"×{cost:.4f}" if cost else "×—")
        parts.append(_fmt_ttft(ttft))
        if ttft is not None:
            parts.append(f"{ttft / medium:.1f}×中位")
            z = item.get("z")
            if z is None:
                z = ((ttft - medium) / sigma) if sigma else None
            if z is not None:
                parts.append(f"z={z:+.1f}")
        tps_value = item.get("tps")
        parts.append(f"tps={tps_value:g}" if tps_value else "tps=—")
        arm = item.get("arm") or "unknown"
        if arm in ("slow", "body_slow", "conflict_slow"):
            if channel in blocked_now:
                if plan.get("pool_source") == "manual":
                    # 手动池不写 marketplace 黑名单：结论交给成员调整（add/remove）。
                    verb = "→ 应移出池（成员 add/remove 处理）"
                else:
                    verb = "→ disable" if applied else "→ disable（DRY）"
            elif channel in plan["blocked"]:
                verb = "已封（等市场统计回落）"
            else:
                pending = plan.get("pending_reason", {}).get(channel, "待确认")
                verb = f"· {pending}"
            impact = (f"；禁后池底更贵 ×{floor_ratio / cost:.2f}"
                      if cost and floor_ratio and floor_ratio > cost * 1.01 else "")
            print(f"  {'  '.join(parts)}  {arm}  {verb}{impact}")
        elif arm == "unknown":
            conflict = ("  ⚠证据冲突(首字>整请求)" if channel in plan.get("conflicted", ())
                        else "  证据不足（未审：不判快也不判慢）")
            print(f"  {'  '.join(parts)}  unknown{conflict}")
        elif channel in suspects:
            print(f"  {'  '.join(parts)}  ⚠掺水怀疑（优于竞争圈 "
                  f"{medium / ttft:.1f}×，z={suspects[channel]['z']:+.1f}；仅记录）")
        else:
            print(f"  {'  '.join(parts)}  健康")
    for item in plan["suppressed"]:
        print(f"  · #{item['channel_id']} {_fmt_ttft(item['ttft_ms'])} {item['arm']}"
              f" 超线但保留（池下限 {latency_gate.TTFT_POOL_MIN_KEEP} 条：再禁就空池）")
    if plan.get("at_floor"):
        print(f"  ⚠ 池已触底（{plan['members']} 条 ≤ 下限 "
              f"{latency_gate.TTFT_POOL_MIN_KEEP}）：本轮不裁"
              + ("，超线渠道只能保留" if plan["suppressed"] else ""))
    if plan["halted"]:
        print(f"  ⚠ 停写：{plan['halted']}（爆炸半径闸；先人工核查是否整族都慢）")
    for item in plan["to_release"]:
        verb = "← restore" if applied else "← restore（DRY）"
        print(f"  {verb} #{item['channel_id']} 挂牌已下架（still_listed=false）")
    for item in plan.get("to_release_market") or []:
        verb = "← restore" if applied else "← restore（DRY）"
        z_text = f" z={item['z']:+.1f}" if item.get("z") is not None else ""
        print(f"  {verb} #{item['channel_id']} 市场首字已回落"
              f"（{_fmt_ttft(item['ttft_ms'])} ≤ "
              f"{latency_gate.MEDIAN_RELEASE_MULT:g}×中位 "
              f"{_fmt_ttft(item.get('median_ms'))}{z_text}，"
              f"样本 {item.get('samples', 0)}）")


def _pct(value: float | None) -> str:
    return "—" if value is None else f"{value:.0%}"


def _report_candidates(rows: list[dict], model: str, top: int) -> None:
    """三通道候选（只读）：价格 / 缓存 / 首字百分位门 + 软门扩充。

    三个通道**相互独立**：价格与缓存交给平台池策略（`max_ratio` /
    `min_cache_hit_rate_bps`），首字交给用户级黑名单；本表只做交集展示。
    """
    cand = latency_gate.candidate_list(rows, model, top=top)
    gates = cand["gates"]
    counts = cand.get("counts") or {"hard": 0, "soft": 0}
    print(f"[{model}] 候选 硬 {counts['hard']} / 软 {counts['soft']} 条"
          f"（在售 {cand['total']}，可评价 {gates['priced_rows']}；门：价格前 "
          f"{gates['price_pct']:.0%} / 缓存前 {gates['cache_pct']:.0%} / 首字不在最差 "
          f"{1 - gates['ttft_pct']:.0%}；软门各 +{gates['soft_margin']:.0%}）")
    for bucket in ("hard", "soft"):
        for item in cand[bucket][:top]:
            flags = "".join(f" ⚠{flag}" for flag in item["flags"])
            tps_text = f"{item['tps']:g}" if item["tps"] else "—"
            tag = "硬" if bucket == "hard" else "软"
            print(f"  {tag} #{item['channel_id']}  ×{item['ratio']:.4f}"
                  f"  价{_pct(item['price_pct'])} 缓{_pct(item['cache_pct'])}"
                  f" 首{_pct(item['ttft_pct'])} tps={tps_text}{flags}"
                  f"  {item['supplier']}")


def _latency_decision_log(entries: list[dict[str, Any]]) -> None:
    """决策台账（append-only JSONL）：事后归因「上周二为什么封了 #X」。"""
    if not entries:
        return
    path = _latency_state_path().parent / "latency_decisions.jsonl"
    try:
        path.parent.mkdir(parents=True, exist_ok=True)
        with path.open("a", encoding="utf-8") as fh:
            for entry in entries:
                fh.write(json.dumps(entry, ensure_ascii=False) + "\n")
    except OSError as exc:
        print(f"  ⚠ 决策台账写不进（{exc}）：本次决议未留档", file=sys.stderr)


def _cmd_latency_guard(args: argparse.Namespace) -> int:
    """首字延迟/出字吞吐剔除面（平台池策略没有延迟字段，只能看成员与判据）。

    成员口径按 `pool_preview.pool_mode` 分派（同一订阅只认一套）：manual（含极严门
    0.0001/9000）= `sub.channels` 过滤 `removed_at`（并集 `auto_pool_preview` 漏网项）；
    auto（门槛真宽松）= 平台 `auto_pool_preview` 命中集。2026-11-26 起二者对确认病态慢渠道
    均走 marketplace 黑名单写面（匿名市场恢复后自动解封）；unknown（签名残缺）= 只报告。
    """
    now = int(time.time())
    auth = _resolve_auth(getattr(args, "account", None))
    sess, uid = auth.token, auth.uid
    token_name = rp.resolve_token_name(args, auth)
    base = args.base or DEFAULT_BASE
    with _auth_context(auth):
        return _run_latency_guard_with_auth(
            args,
            now=now,
            base=base,
            sess=sess,
            uid=uid,
            token_name=token_name,
            model_token=getattr(auth, "model_token", "") or "",
        )


def _run_latency_guard_with_auth(
    args: argparse.Namespace,
    *,
    now: int,
    base: str,
    sess: str,
    uid: str,
    token_name: str,
    model_token: str = "",
) -> int:
    rows = rp.load_channels(rp._read_channels_path(args.channels))
    wanted = set(_expand_models_arg(args.models))
    if not wanted and not getattr(args, "all_models", False):
        try:
            wanted = set(a6api_scope.our_models())
        except RuntimeError as exc:
            print(f"error[latency-guard]: {exc}", file=sys.stderr)
            return 2
    # 证据新鲜度按本轮实际巡检的目标模型切片判定：a6api-channels 增量刷新只更新近期活跃
    # 模型，长尾冷门模型的旧 observed_at 不应把活跃模型的延迟写面整轮误判为 stale。
    scoped_rows = [
        row for row in rows
        if isinstance(row, dict) and str(row.get("model_name") or "") in wanted
    ] if wanted else rows
    evidence_rows = scoped_rows if scoped_rows else rows
    stale, note = rp.gates_evidence_stale(evidence_rows, now=now)
    observed_values = [_num_of(row.get("observed_at")) for row in evidence_rows
                       if isinstance(row, dict)]
    observed_list = [int(value) for value in observed_values if value is not None]
    observed_at = max(observed_list) if observed_list else None
    snapshot_age = int(now - observed_at) if observed_at else None
    if model_token:
        token_id = rp.find_token_id(base, sess, uid, token_name, model_token=model_token)
    else:
        token_id = rp.find_token_id(base, sess, uid, token_name)
    subs = rp.fetch_subscriptions(base, sess, uid, token_id)
    blocks = list_blocked(base=base, sess=sess, uid=uid)
    pending = load_pending()
    # 读入近期真实消费日志聚合的实测慢渠道（a6api_log_health 写入，1h 内有效）
    observed_slow_by_model: dict[str, dict[str, Any]] = {}
    try:
        from . import a6api_log_health as _log_health
        health_doc = _log_health.load_health(max_age_s=3600)
        if isinstance(health_doc, dict) and isinstance(health_doc.get("slow"), dict):
            observed_slow_by_model = health_doc["slow"]
    except Exception as exc:  # noqa: BLE001 — 消费日志侧读错不阻断主巡检，但显式告警不静默
        print(
            f"  ⚠ 读取 channel-health.json 失败（{type(exc).__name__}: {exc}）：本轮跳过消费日志慢渠道叠加",
            file=sys.stderr,
        )
        observed_slow_by_model = {}
    # 只读候选列表：三通道（价格/缓存/首字）交集展示，**绝不写平台**。因此必须
    # 位于任何 block_channel / restore_channel / save_pending / _verify_blocks 之前。
    # 手动池同样要出候选（成员由 add/remove 维护，这份列表是调整成员的证据面）。
    if getattr(args, "candidates", False):
        top = getattr(args, "candidate_top", latency_gate.CANDIDATE_TOP)
        for sub in subs:
            model = str(sub.get("model_name") or "")
            if not model or (wanted and model not in wanted):
                continue
            _report_candidates(rows, model, top)
        return 0
    # 账号级节流：blacklist 是账号共享的，每轮的「2 条」上限必须是**每账号**而不是
    # 每机（N 台机各自封 2 条 = 每 30min 2N 条）。平台 my-blocks 的 createdAt 就是
    # 天然共享账本，不需要任何锁。
    # 无时间窗节流：只看「本轮还能写几条」。重复写同一条由 blocked_set 去重，
    # 平台 created_at 仍是跨机共享账本（不需要锁/owner）。
    plans: list[tuple[dict[str, Any], dict[int, float], list[int]]] = []
    next_pending: dict[str, dict[str, Any]] = {}
    for sub in subs:
        model = str(sub.get("model_name") or "")
        if not model or (wanted and model not in wanted):
            continue
        # 成员口径（同一订阅只认一套，禁混用）：模式判定唯一真源是
        # `pool_preview.pool_mode`（读门槛签名——平台没有模式字段）。
        #  · manual（auto 关，或极严门 0.0001/9000）= `sub.channels` 过滤 `removed_at`；
        #    preview 只提供实时倍率——**空 preview ≠ 空池**。
        #  · auto（门槛真宽松）= 平台 `auto_pool_preview` 的逐条命中判定。
        #  · unknown（签名残缺）= 只报告，不写平台。
        mode = pool_preview.pool_mode(sub)
        if mode == "unknown":
            print(f"  ⚠ {model}：池模式不可判定（门槛签名残缺）：只报告，不写平台",
                  file=sys.stderr)
        manual_mode = mode != "auto"
        items = pool_preview.preview_items(sub)
        calibrated = True
        if manual_mode:
            members = pool_preview.platform_members(sub)
            if members is None:
                calibrated = False
                defects = ", ".join(pool_preview.manual_member_defects(sub)) or "来源不明"
                print(f"  ⚠ {model}：手动成员面不可判定（{defects}）：本轮只报告",
                      file=sys.stderr)
                members = []
            elif sub.get("auto_pool_enabled"):
                # Strategy B（auto_pool_enabled=True + max_ratio=0.0001）：若 1-micro 慢渠道
                # 穿透极严门进入 auto_pool_preview，同样纳入巡检并允许拉黑，堵住自动池漏网。
                auto_hits = pool_preview.autopool_preview_members(items) or []
                members = sorted(set(members) | set(auto_hits))
        else:
            members = pool_preview.autopool_preview_members(items)
            if members is None:
                # 旧 payload / 字段改名：只有本地模拟**与平台计数一致**时才回退，
                # 否则宁可只报告（把 veto 施加到错对象上比不封更糟）。
                gate = pool_preview.live_gate(sub)
                observed = pool_preview.observed_matched(sub)
                calibrated = bool(gate is not None
                                  and pool_preview.sim_calibrated(items, gate, observed))
                members = pool_preview.simulate_items(items, gate) if calibrated and gate else []
        # 解封数据源：匿名市场面（免费、别人流量汇总）。只在该模型有自动封禁时才拉，
        # 且只用它判「恢复没有」——封禁判据仍用平台池成员 + 本地快照，两者互不干扰。
        blocked_for_model = [b for b in blocks
                             if latency_gate.parse_reason(b.get("reason")) is not None
                             and b.get("model_name") in (None, model)
                             and latency_gate._int(b.get("channel_id")) is not None]
        release_rows: list[dict[str, Any]] = []
        release_base: dict[str, Any] = {}
        if blocked_for_model:
            release_rows = fetch_public_market(model, base=base)
            release_base = latency_gate.model_baseline(release_rows, model)
        plan = latency_gate.plan_model(
            rows, model, members, blocks, now=now, observed_at=observed_at,
            pending=pending, release_rows=release_rows or None,
            release_base=release_base or None)
        # 叠加近期消费日志实测慢渠道（如市场挂牌滞后但真实流量反复 ≥35s 的渠道），
        # 仍严格遵守池硬下限（TTFT_POOL_MIN_KEEP_HARD）与已封去重。
        obs_slow_map = observed_slow_by_model.get(model) if isinstance(observed_slow_by_model, dict) else None
        if isinstance(obs_slow_map, dict) and obs_slow_map and plan["halted"] is None:
            already = (set(plan.get("blocked") or ())
                       | set(plan.get("manual_blocked") or ())
                       | {int(x["channel_id"]) for x in (plan.get("to_block") or ())})
            remaining_after = len(set(members)) - len(plan.get("to_block") or ())
            for raw_cid, info in sorted(obs_slow_map.items()):
                try:
                    cid_i = int(raw_cid)
                except (TypeError, ValueError):
                    continue
                if cid_i in already or cid_i not in set(members):
                    continue
                if remaining_after <= latency_gate.TTFT_POOL_MIN_KEEP_HARD:
                    break
                p50_frt = int((info or {}).get("p50_frt_ms") or 0)
                if p50_frt <= 0:
                    continue
                plan["to_block"].append({
                    "channel_id": cid_i,
                    "model": model,
                    "ttft_ms": p50_frt,
                    "tps": None,
                    "arm": "observed_slow",
                    "why": "observed_slow",
                })
                already.add(cid_i)
                remaining_after -= 1
        plan["release_rows"] = len(release_rows)
        plan["calibrated"] = calibrated
        # 2026-11-26 用户裁定：定期巡检对慢渠道直接平台级 block（覆盖 auto 与 Strategy B manual 池）；
        # unknown 模式仍只报告不写。
        plan["pool_source"] = "manual" if manual_mode else "auto"
        plan["pool_mode"] = mode
        if mode != "unknown":
            next_pending.update(plan["next_pending"])
        member_ids = set(members)
        ratios = {int(item["channel_id"]): float(item["realtime_ratio_usd"])
                  for item in items
                  if item.get("channel_id") in member_ids
                  and isinstance(item.get("realtime_ratio_usd"), (int, float))}
        plans.append((plan, ratios, sorted(member_ids)))
    # auto 与 Strategy B manual 池均可走平台级慢渠道黑名单写面；unknown 仅报告不写。
    writable_models = [plan for plan, _r, _m in plans if plan.get("pool_mode") in ("auto", "manual")]
    print(f"token_id={token_id}（name={token_name}）模型 {len(plans)} 个；"
          f"快照行 {len(rows)}（龄 {snapshot_age // 60 if snapshot_age else -1}min）；"
          f"黑名单 {len(blocks)} 条；范围 "
          f"{'--models' if args.models else ('全部' if getattr(args, 'all_models', False) else 'models.yml')}")
    blocked_reasons = []
    if stale:
        blocked_reasons.append(f"报价/样本证据不足（{note}）")
    if snapshot_age is not None and snapshot_age > latency_gate.TTFT_SNAPSHOT_MAX_AGE_S:
        blocked_reasons.append(f"快照龄 {snapshot_age // 60}min > "
                               f"{latency_gate.TTFT_SNAPSHOT_MAX_AGE_S // 60}min")
    if blocked_reasons:
        print(f"  ⚠ {'；'.join(blocked_reasons)}：本轮只报告，不写平台", file=sys.stderr)
    for plan, _ratios, _members in plans:
        plan["member_ttft"] = {int(row["channel_id"]): latency_gate.ttft_ms(row)
                               for row in rows
                               if row.get("model_name") == plan["model"]
                               and row.get("channel_id") in set(_members)}
        plan["member_tps"] = {int(row["channel_id"]): latency_gate.tps(row)
                              for row in rows
                              if row.get("model_name") == plan["model"]
                              and row.get("channel_id") in set(_members)}
        plan["members_list"] = list(_members)
        plan["conflicted"] = {int(row["channel_id"]) for row in rows
                              if row.get("model_name") == plan["model"]
                              and row.get("channel_id") in set(_members)
                              and latency_gate.quality_conflict(row)}
        plan["pending_reason"] = {
            int(key.partition("|")[2]): (f"待确认（需平台重新测量后仍 z≥{latency_gate.Z_BLOCK:g}σ，"
                                         f"或单次 z≥{latency_gate.EXTREME_Z_MULT * latency_gate.Z_BLOCK:g}σ）")
            for key in plan["next_pending"] if key.partition("|")[0] == plan["model"]}
    writable_global = not blocked_reasons
    failures = 0
    written: list[dict[str, Any]] = []
    # 账号级预算：窗口内已用的自动封禁数扣掉后才是本轮的余量，**每写一条就减一**
    # （旧实现只在循环前算一次，于是每个模型各自还能再写 2 条 = 实际上限失效）。
    budget_left = LATENCY_WRITE_BATCH
    for plan, _ratios, _members in plans:
        if not plan.get("calibrated", True):
            plan["halted"] = plan["halted"] or (
                "成员面不可判定（手动池 channels 字段残缺 / 自动池 preview 缺失或字段改名）")
        # 2026-11-26 用户裁定：定期巡检对 auto 与 Strategy B manual 池的确认慢渠道均执行平台级 block；
        # 仅 unknown 模式仍只报告不写。
        writable = (writable_global and plan.get("pool_mode") in ("auto", "manual")
                    and plan["halted"] is None and budget_left > 0)
        if args.apply and writable:
            for item in plan["to_block"]:
                if budget_left <= 0:
                    break
                budget_left -= 1          # 每次尝试都占一个账号级名额（可能已半生效）
                reason = latency_gate.encode_reason(
                    item["ttft_ms"], plan["threshold_ms"] or item["ttft_ms"], ts=now,
                    tps_value=item.get("tps"), arm=item.get("arm"))
                if _write("禁用失败", block_channel, item["channel_id"], plan["model"],
                          base=base, sess=sess, uid=uid, reason=reason):
                    written.append({"ts": now, "model": plan["model"],
                                    "channel_id": item["channel_id"], "action": "block",
                                    "arm": item.get("arm"), "ttft_ms": item["ttft_ms"],
                                    "tps": item.get("tps"),
                                    "threshold_ms": plan["threshold_ms"],
                                    "observed_at": observed_at})
                else:
                    failures += 1
            # 唯一允许的自动清理：挂牌已下架（`still_listed == false`）。这既是事实性
            # 判据（平台自己算的，与「我们封没封」无关），也不会跨机互踢。
            # 解封（用户口径）：匿名市场统计显示它回到大众线就放。加黑/解黑都是
            # 原子平台操作，反复执行无副作用；放回后是否落进候选三维框由价格/缓存门
            # 决定。判据全部来自由别人流量汇总的 p50_ttft，不花我们自己的钱。
            for item in plan.get("to_release_market") or []:
                if _write("解封失败", restore_channel, item["channel_id"],
                          plan["model"], base=base, sess=sess, uid=uid):
                    written.append({"ts": now, "model": plan["model"],
                                    "channel_id": item["channel_id"],
                                    "action": "restore_market",
                                    "ttft_ms": item.get("ttft_ms"),
                                    "median_ms": item.get("median_ms"),
                                    "samples": item.get("samples"),
                                    "observed_at": observed_at})
                else:
                    failures += 1
            for item in plan["to_release"]:
                if _write("清理失败", restore_channel, item["channel_id"],
                          plan["model"], base=base, sess=sess, uid=uid):
                    written.append({"ts": now, "model": plan["model"],
                                    "channel_id": item["channel_id"],
                                    "action": "restore_delisted",
                                    "observed_at": observed_at})
                else:
                    failures += 1
        if plan.get("pool_mode") == "unknown":
            note = "池模式不可判定（门槛签名残缺）：只报告，不写平台"
        elif writable_global:
            note = None
        else:
            note = "；".join(blocked_reasons)
        _latency_report(plan, applied=bool(args.apply) and writable,
                        writable=writable, note=note, ratios=_ratios)
    if not args.apply:
        print("DRY：未写平台（--apply 才禁用/清理下架条目）")
    elif writable_global and writable_models:
        save_pending(next_pending)
        _verify_blocks(base, sess, uid, plans)
    _latency_decision_log(written)
    # 完成包一行（维护链 `_summary_of` 取最后一行；runtime_health 可据此断言）：
    # blocked/dry/pending 是观测，halted 是需要人看的状态。
    halted = [plan["model"] for plan, _r, _m in plans if plan.get("halted")]
    pendings = sum(len(plan["next_pending"]) for plan, _r, _m in plans)
    writable_names = [plan["model"] for plan in writable_models]
    manual_models = len(plans) - len(writable_names)
    print(f"latency-guard: models={len(plans)} blocked={len(written)} "
          f"pending={pendings} halted={len(halted)} manual_report_only={manual_models} "
          f"mode={'apply' if args.apply and writable_global and writable_names else 'dry-run'}")
    return 1 if (failures or halted) else 0


def _write(message: str, fn, channel_id: int, model: str, **kwargs) -> bool:
    """单条写平台；失败只上报不中断（其余渠道照常处理）。"""
    try:
        fn(int(channel_id), model, **kwargs)
        return True
    except (ApiError, OSError, TypeError, ValueError) as exc:
        print(f"  {message} channel {channel_id} / {model}: {exc}", file=sys.stderr)
        return False


def _num_of(value: Any) -> float | None:
    if isinstance(value, bool) or not isinstance(value, (int, float)):
        return None
    out = float(value)
    return out if out == out and abs(out) != float("inf") else None


def _verify_blocks(base: str, sess: str, uid: str,
                   plans: list[tuple[dict[str, Any], dict[int, float], list[int]]]) -> None:
    """写后读回：本轮 disable 的 (model, channel) 必须真实出现在 my-blocks 里。"""
    try:
        after = list_blocked(base=base, sess=sess, uid=uid)
    except (ApiError, OSError, TypeError, ValueError) as exc:
        print(f"  ⚠ 写后读回失败（{exc}）：本轮写入未经确认", file=sys.stderr)
        return
    live = {(str(row.get("model_name")), row.get("channel_id")) for row in after
            if latency_gate.parse_reason(row.get("reason")) is not None}
    for plan, _ratios, _members in plans:
        mode = plan.get("pool_mode") or plan.get("pool_source")
        if mode not in ("auto", "manual") or plan.get("halted") is not None:
            # unknown 模式或 halted 未执行写面，跳过读回核验。
            continue
        for item in plan["to_block"]:
            if (plan["model"], item["channel_id"]) not in live:
                print(f"  ⚠ 读回未见 channel {item['channel_id']} / {plan['model']}"
                      f"：disable 未生效", file=sys.stderr)


def encode_bait_reason(kind: str, *, ts: int, detail: str = "") -> str:
    """编码挂羊头卖狗肉自动封禁理由（严格带 `auto-bait:v1;` 前缀，永不触发慢渠道自动解封）。"""
    clean_kind = re.sub(r"[^A-Za-z0-9_+-]+", "_", str(kind or "bait")).strip("_") or "bait"
    base = f"{BAIT_REASON_PREFIX};ts={int(ts)};kind={clean_kind}"
    if detail:
        compact = re.sub(r"\s+", " ", str(detail)).strip()[:80]
        if compact:
            return f"{base};{compact}"
    return base


def parse_bait_reason(reason: Any) -> dict[str, Any] | None:
    """解析 `auto-bait:v1;...` 理由；非本前缀返回 None（绝不碰人工拉黑或 auto-latency）。"""
    text = str(reason or "").strip()
    if not text.startswith(f"{BAIT_REASON_PREFIX};"):
        return None
    out: dict[str, Any] = {"prefix": BAIT_REASON_PREFIX}
    for part in text[len(BAIT_REASON_PREFIX) + 1:].split(";"):
        if "=" in part:
            k, _, v = part.partition("=")
            if k in ("ts", "kind"):
                out[k] = int(v) if k == "ts" and v.isdigit() else v
    return out


def load_verdicts(path: str | Path | None = None) -> tuple[dict[str, Any], str | None]:
    """读取 billing-guard `verdicts.json`；文件不存在返回 ({}, None)，损坏/读取失败显式返回错误。"""
    target = Path(path) if path is not None else DEFAULT_VERDICTS
    if not target.exists():
        return {}, None
    try:
        doc = json.loads(target.read_text(encoding="utf-8"))
    except (OSError, json.JSONDecodeError) as exc:
        return {}, f"读取 verdicts.json 失败（{type(exc).__name__}: {exc}）"
    if not isinstance(doc, dict):
        return {}, f"verdicts.json 顶层非对象：{type(doc).__name__}"
    return doc, None


def plan_bait_guard(
    rows: list[dict[str, Any]],
    models: list[str],
    blocks: list[dict[str, Any]],
    *,
    verdicts: dict[str, Any] | None = None,
) -> dict[str, Any]:
    """挂羊头卖狗肉自动巡检计划（纯函数）：全市场扫描活跃模型，堵住 1-micro 钓鱼渠道穿透自动池。"""
    blocked_all: set[tuple[str | None, int]] = set()
    auto_bait_blocks: list[dict[str, Any]] = []
    for entry in blocks or []:
        if not isinstance(entry, dict):
            continue
        raw_cid = entry.get("channel_id")
        if isinstance(raw_cid, bool) or raw_cid is None:
            continue
        try:
            cid = int(raw_cid)
        except (TypeError, ValueError):
            continue
        mname = entry.get("model_name")
        m_key = str(mname) if mname else None
        blocked_all.add((m_key, cid))
        if parse_bait_reason(entry.get("reason")) is not None:
            auto_bait_blocks.append({**entry, "channel_id": cid, "model_name": m_key})

    detected: list[dict[str, Any]] = []
    to_block: list[dict[str, Any]] = []
    already_blocked: list[dict[str, Any]] = []
    wanted_set = set(models)
    for model in models:
        hits = channel_ranker.detect_bait_channels(rows, model, verdicts=verdicts)
        for item in hits:
            detected.append(item)
            cid = int(item["channel_id"])
            if (model, cid) in blocked_all or (None, cid) in blocked_all:
                already_blocked.append(item)
            else:
                to_block.append(item)

    # 仅清理平台明确已下架（still_listed is False）的 auto-bait:v1 条目；在架钓鱼渠道永不自动解封
    to_release: list[dict[str, Any]] = []
    for entry in auto_bait_blocks:
        m_key = entry.get("model_name")
        if m_key and wanted_set and m_key not in wanted_set:
            continue
        if entry.get("still_listed") is False and m_key:
            to_release.append({"channel_id": int(entry["channel_id"]), "model": m_key})

    return {
        "models": list(models),
        "detected": detected,
        "to_block": to_block,
        "already_blocked": already_blocked,
        "to_release": to_release,
    }


def _bait_decision_log(entries: list[dict[str, Any]]) -> None:
    if not entries:
        return
    path = _latency_state_path().parent / "bait_decisions.jsonl"
    try:
        path.parent.mkdir(parents=True, exist_ok=True)
        with path.open("a", encoding="utf-8") as fh:
            for entry in entries:
                fh.write(json.dumps(entry, ensure_ascii=False) + "\n")
    except OSError as exc:
        print(f"  ⚠ 钓鱼渠道台账写不进（{exc}）：本次决议未留档", file=sys.stderr)


def _cmd_bait_guard(args: argparse.Namespace) -> int:
    """挂羊头卖狗肉自动巡检：全市场扫描活跃模型，检出并平台级 block 钓鱼/冒充/极端低挂高结渠道。"""
    now = int(time.time())
    auth = _resolve_auth(getattr(args, "account", None))
    sess, uid = auth.token, auth.uid
    base = args.base or DEFAULT_BASE
    with _auth_context(auth):
        rows = rp.load_channels(rp._read_channels_path(args.channels))
        verdicts_doc, verdicts_err = load_verdicts(getattr(args, "verdicts", None))
        if verdicts_err:
            print(f"  ⚠ {verdicts_err}", file=sys.stderr)
        wanted = _expand_models_arg(args.models)
        if not wanted:
            if getattr(args, "all_models", False):
                wanted = sorted({str(r.get("model_name")) for r in rows if r.get("model_name")})
            else:
                try:
                    wanted = sorted(set(a6api_scope.our_models()))
                except RuntimeError as exc:
                    print(f"error[bait-guard]: {exc}", file=sys.stderr)
                    return 2
        blocks = list_blocked(base=base, sess=sess, uid=uid)
        plan = plan_bait_guard(rows, wanted, blocks, verdicts=verdicts_doc)

        failures = 0
        written: list[dict[str, Any]] = []
        released = 0
        budget_left = BAIT_WRITE_BATCH
        for item in plan["detected"]:
            tag = "已拉黑" if item in plan["already_blocked"] else ("待拉黑" if not args.apply else "拉黑")
            reasons_s = ",".join(item["reasons"])
            extra = f" ratio={item['price_ratio']}x" if item.get("price_ratio") is not None else ""
            desc_s = f" desc={item['description'][:50]!r}" if item.get("description") else ""
            print(f"  [{tag}] {item['model']} #{item['channel_id']} ({reasons_s}{extra}{desc_s})")

        if args.apply:
            for item in plan["to_block"]:
                if budget_left <= 0:
                    print(f"  ⚠ 达到本轮写入上限（{BAIT_WRITE_BATCH}），剩余待下轮继续", file=sys.stderr)
                    break
                budget_left -= 1
                detail = "+".join(item["reasons"])
                if item.get("price_ratio") is not None:
                    detail = f"{detail};ratio={item['price_ratio']}x"
                reason = encode_bait_reason(item["kind"], ts=now, detail=detail)
                if _write("禁用钓鱼渠道失败", block_channel, item["channel_id"], item["model"],
                          base=base, sess=sess, uid=uid, reason=reason):
                    written.append({
                        "ts": now,
                        "action": "block",
                        "model": item["model"],
                        "channel_id": item["channel_id"],
                        "reasons": item["reasons"],
                        "price_ratio": item.get("price_ratio"),
                    })
                else:
                    failures += 1
            for item in plan["to_release"]:
                if _write("清理已下架钓鱼条目失败", restore_channel, item["channel_id"], item["model"],
                          base=base, sess=sess, uid=uid):
                    released += 1
                    written.append({
                        "ts": now,
                        "action": "restore_delisted",
                        "model": item["model"],
                        "channel_id": item["channel_id"],
                    })
                else:
                    failures += 1
        elif plan["to_block"] or plan["to_release"]:
            print("DRY：未写平台（--apply 才禁用钓鱼渠道/清理下架条目）")

        _bait_decision_log(written)
        blocked_now = sum(1 for e in written if e["action"] == "block")
        mode = "apply" if args.apply else "dry-run"
        print(
            f"bait-guard: models={len(wanted)} detected={len(plan['detected'])} "
            f"to_block={len(plan['to_block'])} blocked={blocked_now} "
            f"released={released} failures={failures} mode={mode}"
        )
        if failures > 0:
            return 2
        if verdicts_err or (not args.apply and plan["to_block"]):
            return 1
        return 0


# ── 提示词注入（网页/号池反代）严格旁路自动 block（仅真实流量，零主动请求）──────
# 数据源严格限定为「已发生的真实流量」，绝不主动发请求、也绝不扫描未使用的模型快照：
#   - provider.mjs 在真实请求响应回调中零开销记录 `req_bytes`、`prompt_tokens`、`upstream_request_id`
#     到 `observations-a6api-*.jsonl`；
#   - 若真实请求出现 `prompt_tokens >= max(250, req_bytes * 1.0)`（token 数反超原始请求字节数，
#     无注入时数学上不可能成立），再通过只读 `GET /api/log/self?request_ids=` 归因到真实 `channel_id`，
#     连续两轮确认后封禁；没用过的模型零记录、零查询、零拉黑、零弹窗。
#   （市场快照描述自述过滤留在 channel_ranker.rank_candidates 选池阶段静默过滤，不在此处主动拉黑。）
PROMPT_INJECT_REASON_PREFIX = "auto-prompt-inject:v1"
DEFAULT_OBS_DIR = resolve_state_path("billing-guard")
PROMPT_INJECT_PASSIVE_FLOOR = 250    # 真实流量膨胀最低 prompt_tokens 下限
PROMPT_INJECT_BYTES_RATIO = 1.0      # prompt_tokens >= req_bytes * ratio 才判数学不可能膨胀
PROMPT_INJECT_OBS_WINDOW_S = 86400   # 旁路观察回看窗口（24h）
PROMPT_INJECT_FLOOR = 150            # 兼容纯函数阈值下限
PROMPT_INJECT_RATIO = 5
PROMPT_INJECT_DEFAULT_BASELINE = 64
PROMPT_INJECT_CONFIRM_HITS = 2       # 连续命中轮数才写平台
PROMPT_INJECT_MAX_GAP_S = 86400      # 两次命中间隔上限，超时 hits 归 1
PROMPT_INJECT_MAX_CONSEC_FAILURES = 2


def prompt_state_key(model: str, channel_id: Any) -> str:
    """状态文件键：`{model}:{channel_id}`（disable 粒度就是这一对）。"""
    return f"{str(model)}:{int(channel_id)}"


def prompt_inject_baseline(observations: list[dict[str, Any]]) -> int:
    """控制组基线：成功样本的最小 prompt_tokens；无样本 → 64（交给阈值下限兜底）。"""
    values = [
        int(item["prompt_tokens"]) for item in observations or []
        if isinstance(item, dict) and item.get("ok")
        and isinstance(item.get("prompt_tokens"), int)
        and not isinstance(item.get("prompt_tokens"), bool)
    ]
    return min(values) if values else PROMPT_INJECT_DEFAULT_BASELINE


def prompt_inject_threshold(baseline: Any) -> int:
    """判定阈值 = max(150, 5 × baseline)：跟着控制组漂移，而不是魔法常数。"""
    value = _num_of(baseline)
    usable = int(value) if value is not None and value > 0 else PROMPT_INJECT_DEFAULT_BASELINE
    return max(PROMPT_INJECT_FLOOR, PROMPT_INJECT_RATIO * usable)


def update_prompt_state(
    state: dict[str, dict[str, Any]] | None,
    observations: list[dict[str, Any]],
    *,
    now: float,
    threshold: int,
    blocked_keys: set[tuple[str, int]] | None = None,
    max_gap_s: float = PROMPT_INJECT_MAX_GAP_S,
) -> dict[str, dict[str, Any]]:
    """纯函数：命中累计（连续两轮确认，间隔 >24h 或中间一轮干净则归零）。

    403/429/无法探测（ok=False 或缺 prompt_tokens）**不计数也不清零**：探测失败
    不代表渠道变干净；清零会把两轮确认变成永动机。
    """
    live = {(str(model), int(cid)) for model, cid in (blocked_keys or ())}
    out: dict[str, dict[str, Any]] = {
        str(key): dict(record) for key, record in (state or {}).items()
        if isinstance(record, dict)
    }
    for obs in observations or []:
        if not isinstance(obs, dict) or not obs.get("ok"):
            continue
        tokens = obs.get("prompt_tokens")
        if isinstance(tokens, bool) or not isinstance(tokens, int):
            continue
        model = str(obs.get("model") or "")
        raw_cid = obs.get("channel_id")
        if not model:
            continue
        try:
            cid = int(raw_cid)
        except (TypeError, ValueError):
            continue
        key = prompt_state_key(model, cid)
        prev = out.get(key) or {}
        prev_hits = _num_of(prev.get("hits")) or 0.0
        prev_ts = _num_of(prev.get("last_ts"))
        is_blocked = (model, cid) in live
        if tokens >= int(threshold):
            if prev_hits > 0 and prev_ts is not None and now - prev_ts <= max_gap_s:
                hits = int(prev_hits) + 1
            else:
                hits = 1
            out[key] = {"hits": hits, "last_ts": int(now),
                        "last_prompt_tokens": tokens, "blocked": is_blocked}
        else:
            # 干净一轮：确认进度归零（渠道可能已换接入方式），blocked 以平台为准。
            out[key] = {"hits": 0, "last_ts": int(now),
                        "last_prompt_tokens": tokens, "blocked": is_blocked}
    return {
        key: record for key, record in out.items()
        if int(_num_of(record.get("hits")) or 0) > 0 or bool(record.get("blocked"))
    }


def plan_prompt_inject(
    observations: list[dict[str, Any]],
    *,
    threshold: int,
    state: dict[str, dict[str, Any]] | None = None,
    blocked_keys: set[tuple[str, int]] | None = None,
    required_hits: int = PROMPT_INJECT_CONFIRM_HITS,
) -> dict[str, Any]:
    """纯函数：探测结果 + 累计状态 → 本轮 flagged / confirmed / pending / already_blocked。"""
    live = {(str(model), int(cid)) for model, cid in (blocked_keys or ())}
    records = state or {}
    plan: dict[str, Any] = {
        "flagged": [], "confirmed": [], "pending": [], "already_blocked": [],
        "errors": [], "probed": 0,
    }
    for obs in observations or []:
        if not isinstance(obs, dict):
            continue
        tokens = obs.get("prompt_tokens")
        raw_cid = obs.get("channel_id")
        try:
            cid = int(raw_cid)
        except (TypeError, ValueError):
            plan["errors"].append({"model": obs.get("model"), "channel_id": raw_cid,
                                   "error": obs.get("error") or "缺 channel_id"})
            continue
        if not obs.get("ok") or isinstance(tokens, bool) or not isinstance(tokens, int):
            plan["errors"].append({"model": obs.get("model"), "channel_id": cid,
                                   "error": obs.get("error") or "无 prompt_tokens"})
            continue
        plan["probed"] += 1
        model = str(obs.get("model") or "")
        if not model or tokens < int(threshold):
            continue
        record = records.get(prompt_state_key(model, cid)) or {}
        item = {
            "model": model,
            "channel_id": cid,
            "prompt_tokens": tokens,
            "latency_ms": obs.get("latency_ms"),
            "text": obs.get("text"),
            "hits": int(_num_of(record.get("hits")) or 0),
        }
        plan["flagged"].append(item)
        if (model, cid) in live:
            plan["already_blocked"].append(item)
        elif item["hits"] >= int(required_hits):
            plan["confirmed"].append(item)
        else:
            plan["pending"].append(item)
    return plan


def encode_prompt_inject_reason(*, ts: int, tokens: int) -> str:
    """编码提示词注入自动 block 理由（严格带 `auto-prompt-inject:v1;` 前缀）。"""
    return f"{PROMPT_INJECT_REASON_PREFIX};ts={int(ts)};tokens={int(tokens)}"


def parse_prompt_inject_reason(reason: Any) -> dict[str, Any] | None:
    """解析 `auto-prompt-inject:v1;...` 理由；其余前缀（含 auto-bait/auto-latency）返回 None。"""
    text = str(reason or "").strip()
    if not text.startswith(f"{PROMPT_INJECT_REASON_PREFIX};"):
        return None
    out: dict[str, Any] = {"prefix": PROMPT_INJECT_REASON_PREFIX}
    for part in text[len(PROMPT_INJECT_REASON_PREFIX) + 1:].split(";"):
        key, sep, value = part.partition("=")
        if not sep or key not in ("ts", "tokens"):
            continue
        out[key] = int(value) if value.isdigit() else value
    return out


def _prompt_state_path() -> Path:
    override = env_get("MAGPIE_A6_ROUTER_STATE_DIR", "DOTAI_A6_ROUTER_STATE_DIR")
    root = Path(override).expanduser() if override else resolve_cache_path("a6api-router")
    return root / "prompt-inject-guard.json"


def load_prompt_state(path: Path | None = None) -> dict[str, dict[str, Any]]:
    """连续命中状态（本机）；缺失/畸形 → 空（本轮从 1 重新累计）。"""
    p = path or _prompt_state_path()
    try:
        doc = json.loads(p.read_text(encoding="utf-8"))
    except FileNotFoundError:
        return {}
    except (OSError, ValueError) as exc:
        print(f"  ⚠ 注入确认状态读取失败（{exc}）：本轮从 1 重新累计", file=sys.stderr)
        return {}
    if not isinstance(doc, dict):
        return {}
    return {str(key): dict(record) for key, record in doc.items() if isinstance(record, dict)}


def save_prompt_state(state: dict[str, dict[str, Any]], path: Path | None = None) -> bool:
    """原子写确认状态（0600）。可重建的派生状态：写不进只告警（退化为单轮确认）。"""
    p = path or _prompt_state_path()
    try:
        p.parent.mkdir(parents=True, exist_ok=True)
        fd, tmp = tempfile.mkstemp(dir=str(p.parent), suffix=".tmp")
    except OSError as exc:
        print(f"  ⚠ 注入确认状态写不进（{exc}）：确认进度未落盘", file=sys.stderr)
        return False
    try:
        with os.fdopen(fd, "w", encoding="utf-8") as fh:
            json.dump(state, fh, ensure_ascii=False, indent=1, sort_keys=True)
        os.chmod(tmp, 0o600)
        os.replace(tmp, p)
        return True
    except OSError as exc:
        try:
            os.unlink(tmp)
        except OSError:
            pass
        print(f"  ⚠ 注入确认状态写不进（{exc}）：确认进度未落盘", file=sys.stderr)
        return False


def _blocked_key_set(rows: list[dict[str, Any]] | None) -> set[tuple[str, int]]:
    """平台黑名单行 → {(model, channel_id)}（disable 的粒度是这一对）。"""
    out: set[tuple[str, int]] = set()
    for row in rows or []:
        if not isinstance(row, dict):
            continue
        model = row.get("model_name")
        raw_cid = row.get("channel_id")
        if not model:
            continue
        try:
            out.add((str(model), int(raw_cid)))
        except (TypeError, ValueError):
            continue
    return out


def _load_snapshot(path: str | Path | None = None) -> list[dict[str, Any]]:
    """市场渠道快照（候选来源，纯本地只读）；读失败只告警。"""
    target = Path(path).expanduser() if path else Path(rp.DEFAULT_CHANNELS)
    try:
        data = json.loads(target.read_text(encoding="utf-8"))
    except (OSError, ValueError) as exc:
        print(f"  ⚠ 渠道快照读取失败（{target}：{exc}）", file=sys.stderr)
        return []
    rows = data.get("channels") if isinstance(data, dict) else data
    return [r for r in rows if isinstance(r, dict)] if isinstance(rows, list) else []


def scan_passive_observation_inflations(
    obs_dir: str | Path,
    models: list[str] | None = None,
    *,
    now: float | None = None,
    window_s: float = PROMPT_INJECT_OBS_WINDOW_S,
) -> list[dict[str, Any]]:
    """严格旁路：仅扫描真实流量 observations-a6api-*.jsonl 中 prompt_tokens 异常反超 req_bytes 的样本。"""
    root = Path(obs_dir).expanduser()
    if not root.is_dir():
        return []
    now_ts = float(time.time() if now is None else now)
    scope = {str(m) for m in (models or []) if str(m).strip()}
    anomalies: list[dict[str, Any]] = []
    for path in sorted(root.glob("observations-a6api-*.jsonl"))[-2:]:
        try:
            text = path.read_text(encoding="utf-8")
        except OSError:
            continue
        for raw in text.splitlines():
            if not raw.strip():
                continue
            try:
                rec = json.loads(raw)
            except ValueError:
                continue
            if not isinstance(rec, dict):
                continue
            model = str(rec.get("model") or "").strip()
            if not model or (scope and model not in scope):
                continue
            req_bytes = rec.get("req_bytes")
            pt = rec.get("prompt_tokens")
            if (isinstance(req_bytes, bool) or not isinstance(req_bytes, (int, float)) or req_bytes <= 0
                    or isinstance(pt, bool) or not isinstance(pt, int)):
                continue
            ts_raw = rec.get("t")
            if isinstance(ts_raw, str) and ts_raw:
                try:
                    ts = datetime.fromisoformat(ts_raw.replace("Z", "+00:00")).timestamp()
                    if now_ts - ts > window_s:
                        continue
                except ValueError:
                    pass
            limit = max(PROMPT_INJECT_PASSIVE_FLOOR, int(float(req_bytes) * PROMPT_INJECT_BYTES_RATIO))
            if pt < limit:
                continue
            req_id = rec.get("upstream_request_id") or rec.get("upstream_id")
            if not isinstance(req_id, str) or not req_id.strip():
                continue
            anomalies.append({
                "model": model,
                "request_id": req_id.strip(),
                "prompt_tokens": int(pt),
                "req_bytes": int(req_bytes),
            })
    return anomalies


def collect_passive_prompt_inject_observations(
    rows: list[dict[str, Any]] | None = None,
    models: list[str] | None = None,
    *,
    obs_dir: str | Path = DEFAULT_OBS_DIR,
    base: str = DEFAULT_BASE,
    sess: str = "",
    uid: str = "",
    now: float | None = None,
) -> dict[str, Any]:
    """严格旁路收集真实流量提示词注入证据：仅消费 observations-a6api-*.jsonl，不扫未使用的市场快照。"""
    del rows  # 严格旁路：不使用全市场快照主动检测未调用模型
    anomalies = scan_passive_observation_inflations(obs_dir, models, now=now)
    observations: list[dict[str, Any]] = []
    if anomalies and (sess or _ACTIVE_CONSOLE_TOKEN):
        req_ids = list(dict.fromkeys(a["request_id"] for a in anomalies))[:50]
        try:
            log_map = resolve_channels(
                req_ids, base=base, sess=sess, uid=uid,
                now=now, lookback_s=PROMPT_INJECT_OBS_WINDOW_S,
            )
        except (ApiError, OSError, TypeError, ValueError) as exc:
            print(f"  ⚠ 真实流量归因查询失败（{exc}）：本轮跳过", file=sys.stderr)
            log_map = {}
        by_pair: dict[tuple[str, int], int] = {}
        for item in anomalies:
            log_row = log_map.get(item["request_id"])
            if not isinstance(log_row, dict):
                continue
            cid = log_row.get("channel_id")
            if cid is None:
                continue
            model = str(log_row.get("model_name") or item["model"])
            key = (model, int(cid))
            by_pair[key] = max(by_pair.get(key, 0), int(item["prompt_tokens"]))
        for (model, cid), max_pt in sorted(by_pair.items()):
            observations.append({
                "model": model,
                "channel_id": cid,
                "ok": True,
                "prompt_tokens": max_pt,
                "source": "passive_traffic",
            })
    return {
        "threshold": PROMPT_INJECT_FLOOR,
        "observations": observations,
        "anomalies_scanned": len(anomalies),
    }


def _cmd_prompt_inject_guard(args: argparse.Namespace) -> int:
    """严格旁路提示词注入自动 block：仅处理真实流量膨胀样本；无异常时零网络、零写入、零弹窗。"""
    now = int(time.time())
    applied = bool(getattr(args, "apply", False)) and not bool(getattr(args, "dry_run", False))
    models = _expand_models_arg(getattr(args, "models", []))
    try:
        auth = _resolve_auth(getattr(args, "account", None))
    except (RuntimeError, LookupError, OSError) as exc:
        print(f"error[prompt-inject-guard]: 凭据解析失败：{exc}", file=sys.stderr)
        return 2
    sess, uid = auth.token, auth.uid
    base = getattr(args, "base", None) or DEFAULT_BASE
    obs_dir = getattr(args, "obs_dir", None) or DEFAULT_OBS_DIR
    mode = "apply" if applied else "dry-run"
    with _auth_context(auth):
        passive = collect_passive_prompt_inject_observations(
            None, models, obs_dir=obs_dir, base=base, sess=sess, uid=uid, now=now,
        )
        threshold = int(passive["threshold"])
        observations = passive["observations"]
        if not observations:
            print(f"prompt-inject-guard: models={len(models)} probed=0 flagged=0 "
                  f"pending=0 blocked=0 mode={mode}")
            return 0
        observed_models = sorted({str(o.get("model") or "") for o in observations if o.get("model")})
        model_count = len(models) if models else len(observed_models)
        state_path = _prompt_state_path()
        prev_state = load_prompt_state(state_path)
        try:
            blocked_rows = list_blocked(base=base, sess=sess, uid=uid)
            blocked_err: BaseException | None = None
        except (ApiError, OSError, TypeError, ValueError) as exc:
            print(f"  ⚠ 黑名单读取失败（{exc}）：本轮不写平台（幂等检查无法完成）",
                  file=sys.stderr)
            blocked_rows, blocked_err = [], exc
        blocked_keys = _blocked_key_set(blocked_rows)

        state = update_prompt_state(prev_state, observations,
                                    now=now, threshold=threshold,
                                    blocked_keys=blocked_keys)
        save_prompt_state(state, state_path)
        plan = plan_prompt_inject(observations, threshold=threshold, state=state,
                                  blocked_keys=blocked_keys)

        already_keys = {prompt_state_key(i["model"], i["channel_id"])
                        for i in plan["already_blocked"]}
        confirmed_keys = {prompt_state_key(i["model"], i["channel_id"])
                          for i in plan["confirmed"]}
        for item in plan["flagged"]:
            key = prompt_state_key(item["model"], item["channel_id"])
            tag = ("已拉黑" if key in already_keys
                   else "确认" if key in confirmed_keys else "待确认")
            print(f"  [{tag}] {item['model']} #{item['channel_id']} "
                  f"prompt={item['prompt_tokens']} hits={item['hits']}/{PROMPT_INJECT_CONFIRM_HITS}")

        failures = 0
        written: list[dict[str, Any]] = []
        if applied and blocked_err is not None:
            failures += 1
        elif applied:
            consecutive = 0
            for item in plan["confirmed"]:
                reason = encode_prompt_inject_reason(ts=now, tokens=item["prompt_tokens"])
                if _write("禁用注入渠道失败", block_channel, item["channel_id"],
                          item["model"], base=base, sess=sess, uid=uid, reason=reason):
                    written.append(item)
                    consecutive = 0
                else:
                    failures += 1
                    consecutive += 1
                    if consecutive >= PROMPT_INJECT_MAX_CONSEC_FAILURES:
                        print("  ⚠ 连续写入失败，停止本轮后续写入", file=sys.stderr)
                        break

        missing = 0
        if written:
            try:
                after = list_blocked(base=base, sess=sess, uid=uid)
            except (ApiError, OSError, TypeError, ValueError) as exc:
                print(f"  ⚠ 写后读回失败（{exc}）：本轮写入未经确认", file=sys.stderr)
                failures += 1
                after = None
            if after is not None:
                live = _blocked_key_set(after)
                for item in written:
                    key = prompt_state_key(item["model"], item["channel_id"])
                    if (item["model"], int(item["channel_id"])) in live:
                        state.setdefault(key, {})["blocked"] = True
                        print(f"  [已拉黑-本轮] {item['model']} #{item['channel_id']} "
                              f"prompt={item['prompt_tokens']}")
                    else:
                        missing += 1
                        print(f"  ⚠ 读回未见 channel {item['channel_id']} / "
                              f"{item['model']}：disable 未生效", file=sys.stderr)
                save_prompt_state(state, state_path)

        flagged = len(plan["flagged"])
        pending = max(0, flagged - len(plan["already_blocked"]) - len(written))
        if not applied and pending:
            print("DRY：未写平台（--apply 才禁用注入渠道）")
        print(f"prompt-inject-guard: models={model_count} probed={plan['probed']} "
              f"flagged={flagged} pending={pending} blocked={len(written)} mode={mode}")
        if failures or missing:
            return 2
        if pending:
            return 1
        return 0


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(prog="a6api_quarantine")
    sub = parser.add_subparsers(dest="cmd", required=True)
    q = sub.add_parser("quarantine", help="按网关失败账本归因并禁用失效渠道")
    q.add_argument("--models", nargs="*", default=[],
                   help="限定模型（provider/model 或裸模型名）；缺省=窗口内全部")
    q.add_argument("--apply", action="store_true", help="真正写平台（默认 dry-run）")
    q.add_argument("--window-min", type=int, default=30)
    q.add_argument("--min-failures", type=int, default=2)
    q.add_argument("--log", default=str(DEFAULT_LOG))
    q.add_argument("--account", default=None, help="指定 A6API 账号 id（默认活跃账号）")
    q.set_defaults(func=_cmd_quarantine)
    u = sub.add_parser("unblock", help="撤销本工具写入的黑名单条目")
    u.add_argument("--models", nargs="*", default=[])
    u.add_argument("--apply", action="store_true")
    u.add_argument("--reason-prefix", default=REASON_PREFIX)
    u.add_argument("--max-age-hours", type=float, default=24.0,
                   help="只恢复早于该时长的自动黑名单条目（默认 24h）")
    u.add_argument("--account", default=None, help="指定 A6API 账号 id（默认活跃账号）")
    u.set_defaults(func=_cmd_unblock)
    lg = sub.add_parser("latency-guard", help="首字延迟剔除：慢渠道 disable / 恢复")
    lg.add_argument("--models", nargs="*", default=[],
                    help="限定模型（裸模型名）；缺省=models.yml 的 A6API 清单")
    lg.add_argument("--all-models", action="store_true",
                    help="不按 models.yml 收窄（含外来订阅）")
    lg.add_argument("--apply", action="store_true", help="真正写平台（默认 dry-run）")
    lg.add_argument("--candidates", action="store_true",
                    help="只输出三通道候选列表，不写平台")
    lg.add_argument("--candidate-top", type=int, default=latency_gate.CANDIDATE_TOP,
                    help=f"候选列表每档条数（默认 {latency_gate.CANDIDATE_TOP}）")
    lg.add_argument("--channels", default=str(rp.DEFAULT_CHANNELS))
    lg.add_argument("--token-name", default=rp.DEFAULT_TOKEN_NAME)
    lg.add_argument("--account", default=None, help="指定 A6API 账号 id（默认活跃账号）")
    lg.add_argument("--base", default=DEFAULT_BASE)
    lg.set_defaults(func=_cmd_latency_guard)
    bg = sub.add_parser("bait-guard", help="挂羊头卖狗肉自动巡检：钓鱼/冒充/极端低挂高结渠道 disable")
    bg.add_argument("--models", nargs="*", default=[],
                    help="限定模型（裸模型名）；缺省=models.yml 的 A6API 清单")
    bg.add_argument("--all-models", action="store_true",
                    help="扫描快照中的全部模型")
    bg.add_argument("--apply", action="store_true", help="真正写平台（默认 dry-run）")
    bg.add_argument("--channels", default=str(rp.DEFAULT_CHANNELS))
    bg.add_argument("--verdicts", default=str(DEFAULT_VERDICTS))
    bg.add_argument("--account", default=None, help="指定 A6API 账号 id（默认活跃账号）")
    bg.add_argument("--base", default=DEFAULT_BASE)
    bg.set_defaults(func=_cmd_bait_guard)
    pg = sub.add_parser(
        "prompt-inject-guard",
        help="纯旁路提示词注入巡检（零主动发请求）：市场描述自述 + 真实流量膨胀 → 两轮确认后 disable",
    )
    pg.add_argument("--models", nargs="*", default=[],
                    help="限定模型（裸模型名，逗号分隔；缺省=扫描快照内全部模型）")
    pg.add_argument("--apply", action="store_true", help="真正写平台（默认 dry-run）")
    pg.add_argument("--dry-run", action="store_true",
                    help="显式 dry-run（默认行为；与 --apply 同时给出时按 dry-run）")
    pg.add_argument("--account", default=None, help="指定 A6API 账号 id（默认活跃账号）")
    pg.add_argument("--base", default=DEFAULT_BASE)
    pg.add_argument("--channels", default=None,
                    help=f"渠道快照路径（默认 {rp.DEFAULT_CHANNELS}）")
    pg.add_argument("--obs-dir", default=str(DEFAULT_OBS_DIR),
                    help=f"真实流量 observations 目录（默认 {DEFAULT_OBS_DIR}）")
    pg.set_defaults(func=_cmd_prompt_inject_guard)
    args = parser.parse_args(argv)
    return args.func(args)


if __name__ == "__main__":
    sys.exit(main())
