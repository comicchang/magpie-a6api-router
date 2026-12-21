"""A6API 渠道市场便宜端抓取与快照原子刷新模块（从 a6api_route_pin.py 正交拆出）。

职责单一：
- 逐模型并发拉取 `/api/marketplace/channels/search` 便宜端页（按缓存折合有效成本锚 p25 截断）；
- 逐行盖观测时间戳 `_stamp_observed_at` 与按 `(model_name, channel_id)` 保序去重；
- 字节无变化零写 + 原子 rename 刷新本地渠道快照文件。
"""
from __future__ import annotations

from concurrent.futures import ThreadPoolExecutor
import contextlib
import json
import os
from pathlib import Path
import time
from typing import Any, Callable

from . import a6api_http
from . import a6api_pool_ops as _pool_ops
from . import a6api_scope

ApiError = a6api_http.ApiError


def _stamp_observed_at(rows: list, fetched_at: float) -> list:
    """给本次抓取的行盖真实抓取时刻（逐行 observed_at；已有值不覆盖）。"""
    stamp = float(fetched_at)
    out: list = []
    for row in rows or []:
        if isinstance(row, dict) and row.get("observed_at") is None:
            out.append(dict(row, observed_at=stamp))
        else:
            out.append(row)
    return out


def dedupe_market_rows(rows: list[dict]) -> list[dict]:
    """按 (model_name, channel_id) 去重，保持首次出现顺序。"""
    seen: set[tuple] = set()
    out: list[dict] = []
    for row in rows:
        key = (row.get("model_name"), row.get("channel_id"))
        if key in seen:
            continue
        seen.add(key)
        out.append(row)
    return out


def _same_bytes(dest: Path, payload: str) -> bool:
    """目标文件内容是否与新 payload 逐字节相同；读不到/解码失败一律返回 False。"""
    try:
        return dest.read_text(encoding="utf-8") == payload
    except (OSError, UnicodeDecodeError):
        return False


def fetch_model_rows(
    base: str,
    sess: str,
    uid: str,
    model: str,
    pages_per_model: int,
    price_cap_ratio: float,
    measured_hit: Any,
    *,
    workload: Any = None,
    getter: Callable[[str, str, str], dict] = a6api_http._get,
    workload_fn: Callable[[Any], Any],
    page_bound_fn: Callable[..., float | None],
    effective_cost_fn: Callable[..., float | None],
) -> list[dict]:
    """单个模型的便宜端翻页（线程池 worker，也可单模型直调）。"""
    w = workload_fn(workload)
    rows: list[dict] = []
    seen: list[dict] = []
    for page in range(1, pages_per_model + 1):
        payload = getter(
            f"{base}/api/marketplace/channels/search?page={page}&page_size=100"
            f"&sort=price_asc&model={model}&token_id=0&include_user_disabled=false",
            sess,
            uid,
        )
        data = payload.get("data") or {}
        items = data.get("items")
        if not isinstance(items, list):
            raise ApiError(f"marketplace model={model} page {page}: data.items 缺失或非列表")
        items = _stamp_observed_at(items, time.time())
        rows.extend(items)
        seen.extend(items)
        if len(items) < 100:
            break
        bound = page_bound_fn(seen, model, price_cap_ratio, w, measured_hit)
        if bound is None:
            continue
        page_costs = [
            c for c in (effective_cost_fn(it, w, measured_hit) for it in items)
            if c is not None
        ]
        if page_costs and not any(cost <= bound for cost in page_costs):
            break
    return rows


def fetch_market_channels(
    base: str,
    sess: str,
    uid: str,
    models: list[str],
    *,
    pages_per_model: int,
    price_cap_ratio: float,
    workload: Any = None,
    measured_hit: Any = None,
    workers: int = 4,
    workload_fn: Callable[[Any], Any],
    fetch_one_fn: Callable[..., list[dict]],
) -> list[dict]:
    """逐模型并发拉取渠道市场便宜端行，按 models 入参保序拼接。"""
    if not models:
        return []
    w = workload_fn(workload)
    if len(models) == 1:
        return fetch_one_fn(
            base, sess, uid, models[0], pages_per_model, price_cap_ratio,
            measured_hit, workload=w,
        )
    with ThreadPoolExecutor(
        max_workers=min(workers, len(models)),
        thread_name_prefix="market-fetch",
    ) as pool:
        per_model = list(pool.map(
            lambda model: fetch_one_fn(
                base, sess, uid, model, pages_per_model, price_cap_ratio,
                measured_hit, workload=w,
            ),
            models,
        ))
    rows: list[dict] = []
    for part in per_model:
        rows.extend(part)
    return rows


def _parse_models_csv(raw: str) -> list[str]:
    out: list[str] = []
    seen: set[str] = set()
    for part in raw.split(","):
        mid = part.strip()
        if not mid or mid in seen:
            continue
        seen.add(mid)
        out.append(mid)
    return out


def _load_existing_snapshot_rows(dest: Path) -> list[dict]:
    """读取本机共享快照已有行（文件缺失或损坏时安全回落空列表）。"""
    if not dest.is_file():
        return []
    try:
        parsed = json.loads(dest.read_text(encoding="utf-8"))
    except (OSError, ValueError):
        return []
    if not isinstance(parsed, list):
        return []
    return [row for row in parsed if isinstance(row, dict)]


STALE_PREEMPT_HOURS = 20.0


def _stale_or_missing_models(
    existing_rows: list[dict],
    tracked_models: list[str],
    *,
    now: float | None = None,
    ttl_hours: float = STALE_PREEMPT_HOURS,
    include_missing: bool = True,
) -> list[str]:
    """找出本机快照中缺失或最老 observed_at 已超 `ttl_hours`（默认 20h，早于 24h 冻结线）的受管模型。"""
    now_ts = time.time() if now is None else float(now)
    cutoff = now_ts - float(ttl_hours) * 3600.0
    min_ts_by_model: dict[str, float | None] = {}
    for row in existing_rows:
        m = row.get("model_name")
        if not isinstance(m, str) or not m:
            continue
        obs = _pool_ops._epoch_of(row.get("observed_at"))
        if m not in min_ts_by_model:
            min_ts_by_model[m] = obs
        elif obs is None or (min_ts_by_model[m] is not None and obs < min_ts_by_model[m]):
            min_ts_by_model[m] = obs
    out: list[str] = []
    for m in tracked_models:
        if m not in min_ts_by_model:
            if include_missing:
                out.append(m)
            continue
        ts = min_ts_by_model[m]
        if ts is None or ts < cutoff:
            out.append(m)
    return out


def run_refresh_channels_command(args: Any, rp: Any) -> int:
    """`refresh-channels` 子命令执行器（支持全量刷新与 `--models`/`--active-only` 增量合并）。"""
    dest = Path(args.channels)
    raw_models = getattr(args, "models", None)
    active_only = bool(getattr(args, "active_only", False))
    scoped = False

    if raw_models:
        models = _parse_models_csv(str(raw_models))
        if not models:
            raise ValueError("--models 不能为空")
        if bool(getattr(args, "topup_stale", False)):
            tracked = list(rp.load_model_ids())
            stale_topup = _stale_or_missing_models(
                _load_existing_snapshot_rows(dest),
                tracked,
                include_missing=True,
            )
            seen_m = set(models)
            for m in stale_topup:
                if m and m not in seen_m:
                    seen_m.add(m)
                    models.append(m)
        scoped = True
    elif active_only:
        scope_mod = getattr(rp, "a6api_scope", a6api_scope)
        active, _inactive, _meta = scope_mod.active_models()
        # 合并全网他机热模型，避免单机只看本机流量漏管他机重度模型
        try:
            from . import peer_sync as _peer_sync
            peer_hot = _peer_sync.peer_hot_models()
        except Exception:  # noqa: BLE001
            peer_hot = set()
        # 顺带补刷快照中已临近/超过 24h 过期线的受管冷模型（>20h），防止冷模型被 observed_at_stale 永久锁死不调池；
        # 当本机无活跃模型时仅补刷快照中已存在且超期的模型，保持「无活跃模型且快照新鲜时零请求跳过」契约。
        tracked = list(rp.load_model_ids())
        tracked_set = set(tracked)
        combined_active = list(active) + sorted(m for m in peer_hot if m in tracked_set and m not in set(active))
        stale_topup = _stale_or_missing_models(
            _load_existing_snapshot_rows(dest),
            tracked,
            include_missing=bool(combined_active),
        )
        seen_m: set[str] = set()
        models = []
        for m in combined_active + stale_topup:
            if m and m not in seen_m:
                seen_m.add(m)
                models.append(m)
        scoped = True
        if not models:
            print("refresh-channels: skip (no active models in last 6h)")
            return 0
    else:
        models = rp.load_model_ids()

    # Routine active-only 刷新：若他机 10min 内刚刷过该模型快照，直接复用免重复爬平台
    peer_reused_rows: list[dict] = []
    if active_only and not raw_models:
        try:
            from . import peer_sync as _peer_sync
            local_counts: dict[str, int] = {}
            for _row in _load_existing_snapshot_rows(dest):
                _m = _row.get("model_name")
                if isinstance(_m, str) and _m:
                    local_counts[_m] = local_counts.get(_m, 0) + 1
            fresh_models, peer_reused_rows = _peer_sync.fresh_peer_models(models, local_counts=local_counts)
        except Exception:  # noqa: BLE001
            fresh_models, peer_reused_rows = set(), []
        if fresh_models:
            remaining_models = [m for m in models if m not in fresh_models]
            if not remaining_models:
                existing_kept = [
                    row for row in _load_existing_snapshot_rows(dest)
                    if row.get("model_name") not in fresh_models
                ]
                deduped = dedupe_market_rows(existing_kept + peer_reused_rows)
                payload = json.dumps(deduped, ensure_ascii=False, indent=1) + "\n"
                if not _same_bytes(dest, payload):
                    dest.parent.mkdir(parents=True, exist_ok=True)
                    tmp = dest.with_suffix(dest.suffix + ".tmp")
                    tmp.write_text(payload, encoding="utf-8")
                    os.replace(tmp, dest)
                print(
                    f"refresh-channels: reused peer snapshot models={len(fresh_models)} "
                    f"rows={len(deduped)} file={dest}"
                )
                return 0
            models = remaining_models

    account_arg = getattr(args, "account", None)
    if hasattr(rp, "resolve_account_auth"):
        auth = rp.resolve_account_auth(account_arg)
        sess, uid = auth.token, auth.uid
        ctx = (
            rp._account_context(auth)
            if hasattr(rp, "_account_context")
            else contextlib.nullcontext(auth)
        )
    else:
        sess, uid = rp.require_credentials()
        ctx = contextlib.nullcontext(None)

    with ctx:
        measured = rp._measured_for_command(args, models)
        started = time.time()
        rows = rp.fetch_market_channels(
            args.base, sess, uid, models,
            pages_per_model=args.pages_per_model,
            price_cap_ratio=args.price_cap_ratio,
            measured_hit=measured,
        )
        rows = _stamp_observed_at(rows, started)
        fetched_deduped = dedupe_market_rows(rows)
        if scoped:
            if not fetched_deduped:
                raise ValueError(
                    f"增量刷新未拉取到任何渠道行（models={models}），"
                    f"不覆盖旧快照 {dest.name}"
                )
            reused_models_set = {str(r.get("model_name") or "") for r in peer_reused_rows}
            target_set = set(models) | reused_models_set
            existing_kept = [
                row
                for row in _load_existing_snapshot_rows(dest)
                if row.get("model_name") not in target_set
            ]
            deduped = dedupe_market_rows(existing_kept + peer_reused_rows + fetched_deduped)
        else:
            deduped = fetched_deduped
            if len(deduped) < args.min_rows:
                raise ValueError(
                    f"去重后仅 {len(deduped)} 行 < 阈值 {args.min_rows}，疑似拉取不完整，"
                    f"不覆盖旧快照 {dest.name}"
                )
        payload = json.dumps(deduped, ensure_ascii=False, indent=1) + "\n"
        by_model: dict[str, int] = {}
        for row in deduped:
            name = row.get("model_name") or "?"
            by_model[name] = by_model.get(name, 0) + 1
        if _same_bytes(dest, payload):
            print(
                f"refresh-channels: unchanged rows={len(deduped)} "
                f"model_count={len(by_model)} file={dest}"
            )
            return 0
        dest.parent.mkdir(parents=True, exist_ok=True)
        tmp = dest.with_suffix(dest.suffix + ".tmp")
        tmp.write_text(payload, encoding="utf-8")
        os.replace(tmp, dest)
        try:
            from . import peer_sync as _peer_sync
            # 仅镜像本机真实抓取的模型行（不复播他机复用行或未动冷模型，杜绝 N 机全量写放大）
            _peer_sync.publish_channels_snapshot(fetched_deduped, models_fetched=models)
        except Exception:  # noqa: BLE001
            pass
        size = dest.stat().st_size
        top = sorted(by_model.items(), key=lambda kv: -kv[1])[:10]
        if scoped:
            print(
                f"refresh-channels OK（增量合并）: 模型 {len(models)} 个（逐模型 sort=price_asc 便宜端，"
                f"≤{args.pages_per_model} 页/模型 × 有效成本锚(p25) {args.price_cap_ratio:g}x 截断）"
            )
            print(
                f"总行数={len(rows)} 本次去重={len(fetched_deduped)} 去重={len(deduped)} "
                f"模型数={len(by_model)} 文件={dest}（{size} bytes）"
            )
        else:
            print(
                f"refresh-channels OK: 模型 {len(models)} 个（逐模型 sort=price_asc 便宜端，"
                f"≤{args.pages_per_model} 页/模型 × 有效成本锚(p25) {args.price_cap_ratio:g}x 截断）"
            )
            print(
                f"总行数={len(rows)} 去重={len(deduped)} 模型数={len(by_model)} "
                f"文件={dest}（{size} bytes）"
            )
        print("top 模型: " + ", ".join(f"{m}×{n}" for m, n in top))
        rp._print_measured_hits(measured)
        for model in models:
            try:
                anchor = rp.price_anchor(deduped, model, measured_hit=measured)
            except LookupError:
                print(f"  锚 {model}: 无可评行（价格不可评，未参与停页判定）")
                continue
            print(
                f"  锚 {model}: n={anchor['n']} p25={anchor['p25']:.6g} "
                f"median={anchor['median']:.6g} best={anchor['best']:.6g}"
            )
        return 0


__all__ = [
    "_same_bytes",
    "_stamp_observed_at",
    "dedupe_market_rows",
    "fetch_market_channels",
    "fetch_model_rows",
    "run_refresh_channels_command",
]
