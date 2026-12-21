"""可插拔价格观测接收器协议（PriceSink：Layer 2/3 解耦接缝）。

将路由优化引擎的「实际池价格观测计算」与具体网关/Agent 消费端（如宿主
`magpie_projection` / OMP `models.yml`）彻底解耦：

- `PriceSink`（`@runtime_checkable Protocol`）：统一协议面；
- `JsonFilePriceSink`：纯标准库独立实现（零宿主依赖，可直接用于独立部署）；
- `MagpiePriceSink`：宿主桥接适配器，委托 `magpie_projection` 写入
  `pool-prices.json` 并刷新 `~/.omp/agent/models.yml`；
- `default_price_sink()`：支持 `A6API_PRICE_SINK_PATH` 环境变量覆盖，否则在宿主
  仓库内自动解析为 `MagpiePriceSink`，在独立环境下优雅回退为 `JsonFilePriceSink`。
"""
from __future__ import annotations

import fcntl
import hashlib
import json
import os
import sys
import tempfile
import time
from pathlib import Path
from typing import Any, Mapping, Protocol, runtime_checkable

from . import a6api_pool_ops as _ops

PRICE_SINK_PATH_ENV = "A6API_PRICE_SINK_PATH"
COST_FIELDS = ("input", "output", "cacheRead", "cacheWrite")
_PRICE_KEY_MAP = {
    "input": "input_price_micros",
    "output": "output_price_micros",
    "cacheRead": "cache_read_price_micros",
    "cacheWrite": "cache_write_price_micros",
}


@runtime_checkable
class PriceSink(Protocol):
    """池价格观测输出协议（独立模式与宿主桥接共享同一契约）。"""

    def pool_auto_members(self, view: Mapping[str, Any]) -> tuple[list[dict[str, Any]], list[str]]: ...

    def record_pool_prices_from_view(
        self,
        view: Mapping[str, Any],
        *,
        prices: Mapping[int, Mapping[str, Any]],
        observed_at: float,
    ) -> dict[str, Any]: ...

    def refresh_consumer(self) -> bool: ...


def _positive_cid(raw: Any) -> int | None:
    if isinstance(raw, bool):
        return None
    if isinstance(raw, int) and raw > 0:
        return raw
    if isinstance(raw, str) and raw.strip().isdigit():
        val = int(raw.strip())
        return val if val > 0 else None
    return None


def _micros_to_usd(row: Mapping[str, Any], key: str) -> float | None:
    val = row.get(key)
    if val is None or isinstance(val, bool) or not isinstance(val, (int, float)):
        return None
    if val < 0:
        return None
    return round(float(val) / 1_000_000.0, 9)


class JsonFilePriceSink:
    """纯标准库 JSON 价格观测接收器（零外部依赖，支持多进程 flock 原子写）。"""

    def __init__(self, path: str | Path, *, provider: str = "a6api") -> None:
        self._path = Path(path)
        self._provider = provider

    @property
    def path(self) -> Path:
        return self._path

    def pool_auto_members(self, view: Mapping[str, Any]) -> tuple[list[dict[str, Any]], list[str]]:
        raw = view.get("auto_channels_raw")
        if raw is None and "auto_channels" in view:
            raw = view.get("auto_channels")
        if raw is None:
            switches = view.get("switches") if isinstance(view.get("switches"), Mapping) else {}
            if switches.get("auto_pool_enabled") is False:
                return [], []
            return [], ["auto_channels_missing"]
        if not isinstance(raw, (list, tuple)):
            return [], ["auto_channels_invalid"]
        out: list[dict[str, Any]] = []
        for item in raw:
            if not isinstance(item, Mapping):
                continue
            if item.get("removed_at") not in (0, None, "0"):
                continue
            cid = _positive_cid(item.get("channel_id"))
            if cid is not None:
                out.append({"channel_id": cid})
        return out, []

    def record_pool_prices_from_view(
        self,
        view: Mapping[str, Any],
        *,
        prices: Mapping[int, Mapping[str, Any]],
        observed_at: float,
    ) -> dict[str, Any]:
        model = str(view.get("model_name") or "").strip()
        model_key = f"{self._provider}/{model}" if model else ""
        errors: list[str] = []
        if not model:
            return {"model_key": None, "written": False, "changes": [],
                    "errors": ["model_name_missing"], "observation": {}}
        if view.get("member_defects"):
            return {"model_key": model_key, "written": False, "changes": [],
                    "errors": [f"member_defects:{view['member_defects'][:3]}"], "observation": {}}
        auto_members, auto_errs = self.pool_auto_members(view)
        errors.extend(auto_errs)
        member_ids: set[int] = set()
        for entry in (view.get("members") or []):
            cid = _positive_cid(entry.get("channel_id") if isinstance(entry, Mapping)
                                else getattr(entry, "channel_id", None))
            if cid is not None:
                member_ids.add(cid)
        for entry in auto_members:
            cid = _positive_cid(entry.get("channel_id"))
            if cid is not None:
                member_ids.add(cid)
        ordered = sorted(member_ids)
        if not ordered:
            return {"model_key": model_key, "written": False, "changes": [],
                    "errors": errors or ["no_members"], "observation": {}}

        cost: dict[str, float] = {}
        sources: dict[str, int] = {}
        missing_fields: list[str] = []
        for field in COST_FIELDS:
            src_key = _PRICE_KEY_MAP[field]
            pairs: list[tuple[float, int]] = []
            field_missing = False
            for cid in ordered:
                row = prices.get(cid)
                if not isinstance(row, Mapping):
                    field_missing = True
                    continue
                usd = _micros_to_usd(row, src_key)
                if usd is None:
                    field_missing = True
                    continue
                pairs.append((usd, cid))
            if field_missing or not pairs:
                missing_fields.append(field)
            else:
                ordered_pairs = sorted(pairs, key=lambda item: (item[0], item[1]))
                n = len(ordered_pairs)
                mid = n // 2
                if n % 2 == 1:
                    median_val = round(ordered_pairs[mid][0], 9)
                else:
                    median_val = round((ordered_pairs[mid - 1][0] + ordered_pairs[mid][0]) / 2.0, 9)
                rep_cid = min(
                    ordered_pairs,
                    key=lambda item: (round(abs(item[0] - median_val), 12), item[1]),
                )[1]
                cost[field] = median_val
                sources[field] = rep_cid

        complete_cost = cost if not missing_fields else None
        fp = hashlib.sha256(
            json.dumps({"m": ordered, "c": complete_cost}, sort_keys=True).encode("utf-8")
        ).hexdigest()[:12]
        observation = {
            "schema": 2,
            "members": ordered,
            "cost": complete_cost,
            "sources": sources if complete_cost is not None else {},
            "missing_fields": missing_fields,
            "observed_at": float(observed_at),
            "stale": bool(errors or complete_cost is None),
            "fingerprint": fp,
        }

        written, changes = self._atomic_upsert(model_key, observation)
        return {
            "model_key": model_key,
            "written": written,
            "changes": changes,
            "errors": errors,
            "observation": observation,
        }

    def _atomic_upsert(self, model_key: str, observation: dict[str, Any]) -> tuple[bool, list[str]]:
        self._path.parent.mkdir(parents=True, exist_ok=True)
        lock_path = self._path.with_suffix(self._path.suffix + ".lock")
        with open(lock_path, "a+", encoding="utf-8") as lock_fh:
            fcntl.flock(lock_fh.fileno(), fcntl.LOCK_EX)
            try:
                existing: dict[str, Any] = {}
                if self._path.is_file():
                    try:
                        parsed = json.loads(self._path.read_text(encoding="utf-8"))
                        if isinstance(parsed, dict):
                            existing = parsed
                    except ValueError:
                        existing = {}
                prev = existing.get(model_key) if isinstance(existing.get(model_key), dict) else {}
                new_entry = dict(observation)
                if new_entry.get("cost") is None and isinstance(prev.get("cost"), dict):
                    # 缺项时保留上次完整价并标 stale=True
                    new_entry["cost"] = prev["cost"]
                    new_entry["sources"] = prev.get("sources") or {}
                    new_entry["stale"] = True
                changes: list[str] = []
                if not prev:
                    changes.append("price_initial")
                else:
                    if prev.get("members") != new_entry.get("members"):
                        changes.append("members")
                    if prev.get("cost") != new_entry.get("cost"):
                        changes.append("price")
                    if bool(prev.get("stale")) != bool(new_entry.get("stale")):
                        changes.append("stale")
                if not changes:
                    return False, []
                existing[model_key] = new_entry
                fd, tmp_name = tempfile.mkstemp(
                    prefix=self._path.name + ".", suffix=".tmp", dir=str(self._path.parent)
                )
                try:
                    with os.fdopen(fd, "w", encoding="utf-8") as tmp_fh:
                        json.dump(existing, tmp_fh, ensure_ascii=False, indent=2, sort_keys=True)
                        tmp_fh.write("\n")
                        tmp_fh.flush()
                        os.fsync(tmp_fh.fileno())
                    os.replace(tmp_name, self._path)
                except BaseException:
                    try:
                        os.unlink(tmp_name)
                    except OSError:
                        pass
                    raise
                return True, changes
            finally:
                fcntl.flock(lock_fh.fileno(), fcntl.LOCK_UN)

    def refresh_consumer(self) -> bool:
        return False


class MagpiePriceSink:
    """宿主网关桥接适配器：委托 `scripts.libs.magpie_projection` 写入并刷新 OMP 登记价。"""

    def _projection(self):
        from ._host_bridge import get_magpie_projection

        projection = get_magpie_projection()
        if projection is None:
            raise ImportError("magpie_projection host module unavailable")
        return projection

    def pool_auto_members(self, view: Mapping[str, Any]) -> tuple[list[dict[str, Any]], list[str]]:
        return self._projection().pool_auto_members(dict(view))

    def record_pool_prices_from_view(
        self,
        view: Mapping[str, Any],
        *,
        prices: Mapping[int, Mapping[str, Any]],
        observed_at: float,
    ) -> dict[str, Any]:
        return self._projection().record_pool_prices_from_view(
            dict(view), prices=dict(prices), observed_at=observed_at
        )

    def refresh_consumer(self) -> bool:
        proj = self._projection()
        magpie_updated = False
        refresh_magpie = getattr(proj, "refresh_magpie_pool_prices", None)
        if callable(refresh_magpie):
            magpie_updated = bool(refresh_magpie())
        refresh_omp = getattr(proj, "refresh_omp_pool_prices", None)
        omp_updated = bool(refresh_omp()) if callable(refresh_omp) else False
        return magpie_updated or omp_updated


DotaiPriceSink = MagpiePriceSink


def default_price_sink() -> PriceSink:
    """解析默认 PriceSink：环境变量显式指定独立 JSON 路径时优先走独立实现。

    仅当宿主 `magpie_projection` 具备完整价链方法（而非插件自带的 26 行 standalone stub）时
    才启用 `MagpiePriceSink`，否则安全回落到独立 `JsonFilePriceSink`，避免 apply 末尾抛 AttributeError。
    """
    env_path = (os.environ.get(PRICE_SINK_PATH_ENV) or "").strip()
    if env_path:
        return JsonFilePriceSink(Path(env_path).expanduser())
    from ._host_bridge import get_magpie_projection

    proj = get_magpie_projection()
    if (
        proj is not None
        and callable(getattr(proj, "record_pool_prices_from_view", None))
        and callable(getattr(proj, "pool_auto_members", None))
    ):
        return MagpiePriceSink()
    fallback = Path.home() / ".local" / "share" / "a6api-router" / "pool-prices.json"
    return JsonFilePriceSink(fallback)


def _live_member_prices(
    view: Mapping[str, Any], model: str, observed_at: float
) -> dict[int, tuple[bool, dict[str, Any]]]:
    """从订阅读回视图提取在册成员的实时 ``effective_price``（GET /subscriptions）。

    平台读回价就是「尺子」本身：成员在册即有其当前挂牌价，无需等便宜端市场快照
    恰好翻到该行（贵渠道常被 price_asc 截断）。返回 ``cid -> (priceable, row)``：
    input/output 均为正才算可计价；``listing_unavailable``/零价成员在平台侧没有
    报价，不参与池中位数（否则会永远缺项、整价卡在旧值）。
    """
    out: dict[int, tuple[bool, dict[str, Any]]] = {}

    def absorb(raw: Any) -> None:
        if not isinstance(raw, Mapping):
            return
        if raw.get("removed_at") not in (0, None, "0"):
            return
        cid = _positive_cid(raw.get("channel_id"))
        if cid is None:
            return
        price = raw.get("effective_price")
        if not isinstance(price, Mapping):
            price = raw.get("current_price")
        if not isinstance(price, Mapping):
            return  # 无价目字段的成员条目（如 auto_channels 摘要）不能当作“零价”证据
        row: dict[str, Any] = {"model_name": model, "channel_id": cid, "observed_at": observed_at}
        priceable = True
        for field, key in _PRICE_KEY_MAP.items():
            val = price.get(key)
            if isinstance(val, bool) or not isinstance(val, (int, float)) or val < 0:
                priceable = False
                continue
            row[key] = int(val)
            if field in ("input", "output") and val <= 0:
                priceable = False
        prev = out.get(cid)
        if prev is not None and prev[0] and not priceable:
            return  # 同一渠道的价目条目与 auto 条目并存：保留可计价的那条
        if prev is not None and not priceable and len(prev[1]) >= len(row):
            return
        out[cid] = (priceable, row)

    for raw in view.get("channels_raw") or ():
        absorb(raw)
    raw_auto = view.get("auto_channels_raw")
    if raw_auto is None and "auto_channels" in view:
        raw_auto = view.get("auto_channels")
    for raw in raw_auto or ():
        absorb(raw)
    return out


def _channel_id(entry: Any) -> int | None:
    if isinstance(entry, Mapping):
        return _positive_cid(entry.get("channel_id"))
    return _positive_cid(entry)


def _priceable_view(view: Mapping[str, Any], keep: set[int]) -> dict[str, Any]:
    """把视图成员裁到「可计价成员」：尺子只量实际有报价的在册渠道。"""
    filtered = dict(view)
    filtered["members"] = [
        entry for entry in (view.get("members") or ())
        if _channel_id(entry) in keep
    ]
    raw_auto = view.get("auto_channels_raw")
    if raw_auto is None and "auto_channels" in view:
        raw_auto = view.get("auto_channels")
        if isinstance(raw_auto, (list, tuple)):
            filtered["auto_channels"] = [
                entry for entry in raw_auto if _channel_id(entry) in keep
            ]
    elif isinstance(raw_auto, (list, tuple)):
        filtered["auto_channels_raw"] = [
            entry for entry in raw_auto if _channel_id(entry) in keep
        ]
    return filtered


def record_pool_prices(
    model: str,
    members: list[int],
    rows: list[dict],
    *,
    now: float | None = None,
    pool_view: dict | None = None,
    auto_members: list[dict] | None = None,
    sink: PriceSink | None = None,
) -> dict:
    """按实际读回的成员（手动 ∪ 自动）把四项单价中位数写进可插拔 PriceSink（Layer 3，读回 effective_price 优先、市场快照兜底）。"""
    active_sink = default_price_sink() if sink is None else sink
    out: dict = {
        "ok": False,
        "written": False,
        "changes": [],
        "errors": [],
        "observed_at": None,
        "stale": True,
        "model_key": None,
    }
    if isinstance(pool_view, dict):
        view = dict(pool_view)
        view.setdefault("model_name", model)
        union_ids: set[int] = set()
        for entry in (view.get("members") or []):
            cid = entry.get("channel_id") if isinstance(entry, dict) else getattr(entry, "channel_id", None)
            if isinstance(cid, int) and not isinstance(cid, bool) and cid > 0:
                union_ids.add(cid)
        raw_auto = view.get("auto_channels_raw")
        if raw_auto is None and "auto_channels" in view:
            raw_auto = view.get("auto_channels")
        if isinstance(raw_auto, (list, tuple)):
            for entry in raw_auto:
                if not isinstance(entry, dict):
                    continue
                if entry.get("removed_at") not in (0, None, "0"):
                    continue
                cid = entry.get("channel_id")
                if isinstance(cid, int) and not isinstance(cid, bool) and cid > 0:
                    union_ids.add(cid)
        member_ids = sorted(union_ids)
    else:
        manual_ids = sorted({int(c) for c in members})
        auto_list = list(auto_members) if auto_members is not None else []
        union_ids = set(manual_ids)
        for entry in auto_list:
            if isinstance(entry, dict):
                cid = entry.get("channel_id")
                if isinstance(cid, int) and not isinstance(cid, bool) and cid > 0:
                    union_ids.add(cid)
            elif isinstance(entry, int) and not isinstance(entry, bool) and entry > 0:
                union_ids.add(entry)
        member_ids = sorted(union_ids)
        view = {
            "model_name": model,
            "member_defects": [],
            "members": [{"channel_id": cid, "removed_at": 0} for cid in manual_ids],
            "auto_channels_raw": [
                (entry if isinstance(entry, dict) else {"channel_id": int(entry), "removed_at": 0})
                for entry in auto_list
            ],
        }
    if not member_ids:
        if isinstance(pool_view, dict):
            _am, auto_errors = active_sink.pool_auto_members(view)
            if auto_errors:
                out["errors"] = auto_errors
                return out
        out["errors"] = ["no_members"]
        return out
    now_ts = time.time() if now is None else float(now)
    snapshot_prices, _snapshot_defects = _ops._fresh_price_rows(rows, model, member_ids, now=now_ts)
    live_prices = _live_member_prices(view, model, now_ts)
    prices: dict[int, dict[str, Any]] = {}
    unpriced: list[int] = []
    unknown: list[int] = []
    for cid in member_ids:
        live = live_prices.get(cid)
        if live is not None and not live[0]:
            unpriced.append(cid)  # 平台明确无报价（零价/listing_unavailable）：不进尺子
            continue
        row = dict(snapshot_prices.get(cid) or {})
        if live is not None:
            row.update(live[1])  # 读回价覆盖快照价（读回是平台实时值）
        if not (row.get("input_price_micros") and row.get("output_price_micros")):
            # 无读回、也无快照 = 证据缺失（严格保留旧价）；有读回/快照但无正价 = 不进尺子
            (unknown if live is None and cid not in snapshot_prices else unpriced).append(cid)
            continue
        prices[cid] = row
    if not prices and not unknown:
        out["errors"] = ["no_priceable_members"]
        out["unpriced_members"] = unpriced
        return out
    if not unknown:
        view = _priceable_view(view, set(prices))
    defects = [f"missing_or_stale_price_row:{cid}" for cid in unknown]
    stamps = [_ops._epoch_of(row.get("observed_at")) for row in prices.values()]
    observed_at = min((s for s in stamps if s is not None), default=None)
    out["observed_at"] = observed_at
    if observed_at is None:
        out["errors"] = defects or ["observation_time_required"]
        return out
    result = active_sink.record_pool_prices_from_view(
        view, prices=prices, observed_at=observed_at
    )
    out["model_key"] = result.get("model_key")
    out["written"] = bool(result.get("written"))
    out["changes"] = list(result.get("changes") or [])
    errors = list(result.get("errors") or []) + defects
    observation = result.get("observation") or {}
    if not errors and observation.get("cost") is None:
        out["stale"] = True
        errors = ["incomplete_observation:" + ",".join(observation.get("missing_fields") or [])]
    else:
        out["stale"] = bool(errors)
    out["ok"] = not errors
    out["errors"] = errors
    out["unpriced_members"] = unpriced
    return out


def sync_omp_pool_prices(
    models: list[str],
    members_by_model: dict[str, list[int]],
    rows: list[dict],
    *,
    now: float | None = None,
    pool_views_by_model: dict[str, dict] | None = None,
    sink: PriceSink | None = None,
) -> dict:
    """一轮 apply 的价格链收尾：逐模型记账 + 一次性刷新下游消费端（PriceSink，Layer 3）。"""
    active_sink = default_price_sink() if sink is None else sink
    out: dict = {"models": {}, "errors": [], "refreshed": False}
    views = pool_views_by_model or {}
    for model in models:
        pool_view = views.get(model)
        members = members_by_model.get(model) or []
        if pool_view is None and not members:
            out["models"][model] = {"ok": False, "errors": ["no_members"]}
            continue
        result = record_pool_prices(
            model, members, rows, now=now, pool_view=pool_view, sink=active_sink
        )
        out["models"][model] = result
        for error in result.get("errors") or []:
            out["errors"].append(f"{model}: {error}")
            print(f"  ⚠ OMP 价链：{model} 未更新（{error}）；保留上次完整价", file=sys.stderr)
        if result.get("written"):
            print(f"  OMP 价链：{model} 观测已更新 ({', '.join(result.get('changes') or [])})")
    if any((m or {}).get("ok") for m in out["models"].values()):
        try:
            out["refreshed"] = bool(active_sink.refresh_consumer())
        except (OSError, ValueError, RuntimeError) as exc:  # noqa: BLE001 —— 外显不吞
            out["errors"].append(f"omp_refresh:{type(exc).__name__}: {exc}")
            print(f"  ⚠ OMP 登记价刷新失败：{type(exc).__name__}: {exc}", file=sys.stderr)
    return out


__all__ = [
    "COST_FIELDS",
    "DotaiPriceSink",
    "MagpiePriceSink",
    "JsonFilePriceSink",
    "PRICE_SINK_PATH_ENV",
    "PriceSink",
    "default_price_sink",
    "record_pool_prices",
    "sync_omp_pool_prices",
]
