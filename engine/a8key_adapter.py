"""a8key (`a8k`) 控制台与路由池协议适配层（Layer 2：仅依赖标准库 + Layer 1–2）。

适配 9key.cc 等采用 a8key 多商户智能路由引擎的中转站，与 A6API（New-API 分支）的核心协议差异：
1. 鉴权：标准 `Authorization: Bearer uat_...` 系统访问令牌，无需 `New-Api-User` 头；
   市场查询 `/api/market/channels/search` 原生支持匿名调用。
2. 响应信封：多数业务失败仍返回 HTTP 200 + `{"success": false, "data": {"code": ...}}`，
   必须先判 `success is True` 再按 `code` 分类。
3. 额度单位：全链路整数微美元（micros，`1 USD = 1,000,000`）；余额字段为
   `/api/user/self.balance`（非 `quota`）。
4. 路由池：路径前缀 `/api/market/subscriptions`；增删成员按 `(token_id, listing_id)`
   调用 `POST/DELETE /api/market/subscriptions/members`；配置乐观锁冲突 code 为
   `config_version_conflict`；兜底字段为 `fallback_mode`（`none|smart|all`）。
5. 市场模型名可能大小写敏感（如 `MiniMax-M4`），支持基于 `/api/market/models` 自动归一化。
"""
from __future__ import annotations

import json
import os
import time
import urllib.error
import urllib.parse
import urllib.request
from collections.abc import Mapping
from dataclasses import dataclass
from typing import Any, Callable

from . import billing_adapter
from .billing_adapter import (
    BalanceView,
    ConfigVersionConflict,
    ManualPoolApiError,
    ManualPoolProtocol,
    Readback,
    ReadbackError,
    _api_error_readback,
    _json_snippet,
)

DEFAULT_A8KEY_BASE = "https://9key.cc"
A8KEY_QUOTA_PER_USD = 1_000_000.0
A8KEY_VERSION_CONFLICT_CODES = frozenset({"config_version_conflict", "subscription_config_version_conflict"})
A8KEY_UA = "curl/8.7.1"
A8KEY_DISABLE_REASON_MIN = 5
A8KEY_DISABLE_REASON_MAX = 200

#: 可注入传输签名：(method, url, headers, body_dict) -> (status, raw_text, resp_headers)
Requester = Callable[[str, str, dict[str, str], dict[str, Any] | None], tuple[int, str, Mapping[str, str]]]


def default_a8key_base_url(env: Mapping[str, str] | None = None) -> str:
    source = os.environ if env is None else env
    raw = (
        source.get("A8KEY_BASE_URL")
        or source.get("NINEKEY_BASE_URL")
        or ""
    ).strip().rstrip("/")
    return raw or DEFAULT_A8KEY_BASE


def default_a8key_console_token(env: Mapping[str, str] | None = None) -> str:
    source = os.environ if env is None else env
    for key in ("NINEKEY_CONSOLE_TOKEN", "NINEKEY_CONSOLE_API_KEY", "A8KEY_CONSOLE_TOKEN"):
        val = (source.get(key) or "").strip()
        if val and not val.startswith("__"):
            return val
    return ""


def default_a8key_model_token(env: Mapping[str, str] | None = None) -> str:
    source = os.environ if env is None else env
    for key in ("NINEKEY_API_KEY", "NINEKEY_MODEL_TOKEN", "A8KEY_API_KEY"):
        val = (source.get(key) or "").strip()
        if val and not val.startswith("__"):
            return val
    return ""


def micros_to_usd(value: object) -> float | None:
    if isinstance(value, bool) or value is None:
        return None
    if isinstance(value, (int, float)):
        return float(value) / A8KEY_QUOTA_PER_USD
    if isinstance(value, str) and value.strip():
        try:
            return float(value.strip()) / A8KEY_QUOTA_PER_USD
        except ValueError:
            return None
    return None


def _parse_float(value: object) -> float | None:
    if isinstance(value, bool) or value is None:
        return None
    if isinstance(value, (int, float)):
        return float(value)
    if isinstance(value, str) and value.strip():
        try:
            return float(value.strip())
        except ValueError:
            return None
    return None


def _parse_retry_after(headers: Mapping[str, str]) -> float | None:
    for k, v in headers.items():
        if str(k).lower() == "retry-after":
            try:
                return float(str(v).strip())
            except ValueError:
                return None
    return None


def normalize_market_row(
    row: Mapping[str, Any],
    *,
    observed_at: float | None = None,
    canonical_model: str | None = None,
) -> dict[str, Any]:
    """将 a8key `/api/market/channels/search` 原始行归一化为 `channel_ranker` 标准行。"""
    out = dict(row)
    now_ts = time.time() if observed_at is None else float(observed_at)
    out.setdefault("observed_at", now_ts)
    if canonical_model:
        out["platform_model_name"] = str(out.get("model_name") or canonical_model)
        out["model_name"] = canonical_model
    out.setdefault("pricing_currency", "USD")
    out.setdefault("pricing_unit", "per_1m_tokens")
    out.setdefault("listing_availability", 1)
    out.setdefault("supplier_channel_disabled", False)
    out["user_channel_disabled"] = bool(out.get("user_channel_disabled"))
    if out.get("sample_count") is None:
        sc = out.get("ttft_samples")
        if sc is None:
            sc = out.get("calls_24h")
        if sc is not None:
            out["sample_count"] = sc
    if out.get("ttft_samples_24h") is None and out.get("ttft_samples") is not None:
        out["ttft_samples_24h"] = out["ttft_samples"]
    if out.get("last_sample_at") is None:
        out["last_sample_at"] = out.get("last_success_at") or int(now_ts)
    cstate = str(out.get("circuit_state") or "").strip().lower()
    if cstate and cstate not in ("closed", "ok", "normal"):
        out["circuit_blocked"] = True
    return out


def default_requester(
    method: str,
    url: str,
    headers: dict[str, str],
    body: dict[str, Any] | None = None,
    *,
    timeout: float = 30.0,
) -> tuple[int, str, Mapping[str, str]]:
    req_headers = {"Accept": "application/json", "User-Agent": A8KEY_UA, **headers}
    data = None
    if body is not None:
        data = json.dumps(body, ensure_ascii=False).encode("utf-8")
        req_headers["Content-Type"] = "application/json"
    req = urllib.request.Request(url, data=data, headers=req_headers, method=method.upper())
    try:
        with urllib.request.urlopen(req, timeout=timeout) as resp:
            return (
                int(resp.status),
                resp.read().decode("utf-8", "replace"),
                dict(resp.headers.items()),
            )
    except urllib.error.HTTPError as exc:
        raw = ""
        try:
            raw = exc.read().decode("utf-8", "replace")
        except OSError:
            pass
        return int(exc.code), raw, dict(exc.headers.items()) if exc.headers else {}


@dataclass(frozen=True)
class A8KeyStatus:
    """a8key `/api/status` 关键元数据。"""

    base_url: str
    api_base_url_v1: str
    payment_fx_cny_per_usd: float | None
    quota_per_unit: float
    system_name: str = ""


class A8KeyClient:
    """a8key（9key.cc 等）控制台与市场 HTTP 客户端（支持零网络注入测试）。"""

    def __init__(
        self,
        base_url: str = DEFAULT_A8KEY_BASE,
        *,
        console_token: str = "",
        requester: Requester | None = None,
    ) -> None:
        self.base_url = (base_url or DEFAULT_A8KEY_BASE).strip().rstrip("/")
        self._console_token = (console_token or "").strip()
        self._requester = default_requester if requester is None else requester
        self._model_case_map: dict[str, str] | None = None

    def _request(
        self,
        method: str,
        path: str,
        *,
        body: dict[str, Any] | None = None,
        anonymous: bool = False,
        require_auth: bool = False,
    ) -> dict[str, Any]:
        url = path if path.startswith(("http://", "https://")) else f"{self.base_url}{path}"
        headers: dict[str, str] = {"Accept": "application/json", "X-Lang": "zh-CN"}
        if not anonymous:
            if self._console_token:
                headers["Authorization"] = f"Bearer {self._console_token}"
            elif require_auth:
                raise LookupError(
                    "缺 a8key 控制台系统访问令牌（Bearer uat_...）："
                    "请设置 NINEKEY_CONSOLE_TOKEN / A8KEY_CONSOLE_TOKEN"
                )
        try:
            status, raw, resp_headers = self._requester(method.upper(), url, headers, body)
        except (urllib.error.URLError, OSError) as exc:
            raise ManualPoolApiError(
                f"{method.upper()} {url} -> 网络错误: {exc}",
                method=method.upper(),
                url=url,
            ) from exc

        retry_after = _parse_retry_after(resp_headers)
        try:
            parsed = json.loads(raw) if raw.strip() else {}
        except ValueError as exc:
            raise ManualPoolApiError(
                f"{method.upper()} {url} -> HTTP {status} 非 JSON 响应: {raw[:200]!r}",
                method=method.upper(),
                url=url,
                status=status,
                body=raw[:200],
                retry_after_s=retry_after,
            ) from exc

        if not isinstance(parsed, dict):
            raise ManualPoolApiError(
                f"{method.upper()} {url} -> HTTP {status} 响应非对象: {raw[:200]!r}",
                method=method.upper(),
                url=url,
                status=status,
                body=raw[:200],
                retry_after_s=retry_after,
            )

        data_obj = parsed.get("data")
        err_code = data_obj.get("code") if isinstance(data_obj, dict) else parsed.get("code")
        err_field = data_obj.get("field") if isinstance(data_obj, dict) else parsed.get("field")
        err_msg = str(parsed.get("message") or "").strip()

        # a8key 契约：业务错误可能以 HTTP 200 + success:false 返回，须先判 success。
        is_ok = (200 <= status < 300) and (parsed.get("success") is not False)
        if not is_ok:
            msg = f"{method.upper()} {url} -> HTTP {status} code={err_code!r}: {err_msg or raw[:200]}"
            if status == 409 and str(err_code or "") in A8KEY_VERSION_CONFLICT_CODES:
                raise ConfigVersionConflict(
                    msg,
                    method=method.upper(),
                    url=url,
                    status=status,
                    body=raw[:200],
                    code=err_code,
                    field=err_field,
                    retry_after_s=retry_after,
                )
            if str(err_code or "") in A8KEY_VERSION_CONFLICT_CODES:
                raise ConfigVersionConflict(
                    msg,
                    method=method.upper(),
                    url=url,
                    status=status,
                    body=raw[:200],
                    code=err_code,
                    field=err_field,
                    retry_after_s=retry_after,
                )
            raise ManualPoolApiError(
                msg,
                method=method.upper(),
                url=url,
                status=status,
                body=raw[:200],
                code=err_code,
                field=err_field,
                retry_after_s=retry_after,
            )
        return parsed

    def fetch_status(self) -> A8KeyStatus:
        payload = self._request("GET", "/api/status", anonymous=True)
        data = payload.get("data") or {}
        if not isinstance(data, dict):
            raise ManualPoolApiError("GET /api/status 响应 data 非对象", method="GET", url=f"{self.base_url}/api/status")
        opts = data.get("options") if isinstance(data.get("options"), dict) else {}
        fx = _parse_float(opts.get("PaymentFxRateCNY") or data.get("payment_fx_rate_cny_per_usd"))
        qpu = _parse_float(opts.get("QuotaPerUnit")) or A8KEY_QUOTA_PER_USD
        api_v1 = str(data.get("api_base_url_v1") or "").strip() or f"{self.base_url}/v1"
        return A8KeyStatus(
            base_url=self.base_url,
            api_base_url_v1=api_v1,
            payment_fx_cny_per_usd=fx,
            quota_per_unit=qpu,
            system_name=str(data.get("system_name") or ""),
        )

    def fetch_models(self) -> list[dict[str, Any]]:
        payload = self._request("GET", "/api/market/models", anonymous=True)
        items = payload.get("data") or []
        if not isinstance(items, list):
            raise ManualPoolApiError("GET /api/market/models 响应 data 非列表", method="GET")
        cmap: dict[str, str] = {}
        out: list[dict[str, Any]] = []
        for item in items:
            if not isinstance(item, dict):
                continue
            out.append(item)
            name = str(item.get("model_name") or "").strip()
            if name:
                cmap.setdefault(name.lower(), name)
        self._model_case_map = cmap
        return out

    def resolve_model_name(self, model: str) -> str:
        """按平台目录将模型名归一到平台大小写（如 `minimax-m4` -> `MiniMax-M4`）。"""
        raw = str(model or "").strip()
        if not raw:
            return raw
        if self._model_case_map is None:
            try:
                self.fetch_models()
            except ManualPoolApiError:
                return raw
        return (self._model_case_map or {}).get(raw.lower(), raw)

    def fetch_market_channels(
        self,
        model: str,
        *,
        page: int = 1,
        page_size: int = 100,
        sort: str = "price_asc",
        anonymous: bool = False,
        token_id: int | None = None,
        canonical_model: str | None = None,
        observed_at: float | None = None,
    ) -> list[dict[str, Any]]:
        platform_model = self.resolve_model_name(model)
        params = {
            "page": str(page),
            "page_size": str(page_size),
            "sort": sort,
            "search_mode": "model",
            "model": platform_model,
        }
        if token_id is not None and not anonymous:
            params["token_id"] = str(int(token_id))
        qs = urllib.parse.urlencode(params)
        payload = self._request("GET", f"/api/market/channels/search?{qs}", anonymous=anonymous)
        data = payload.get("data") or {}
        items = data.get("items") if isinstance(data, dict) else None
        if not isinstance(items, list):
            raise ManualPoolApiError(
                f"GET /api/market/channels/search 响应 items 非列表: {_json_snippet(payload)}",
                method="GET",
            )
        stamp = time.time() if observed_at is None else float(observed_at)
        target_model = canonical_model or str(model).strip()
        return [
            normalize_market_row(it, observed_at=stamp, canonical_model=target_model)
            for it in items
            if isinstance(it, Mapping)
        ]

    def fetch_balance(self) -> BalanceView:
        payload = self._request("GET", "/api/user/self", require_auth=True)
        data = payload.get("data")
        if not isinstance(data, dict) or data.get("balance") is None:
            raise billing_adapter.MonitorDataError(
                f"GET /api/user/self 缺 balance 字段: {_json_snippet(payload)}"
            )
        raw_bal = data["balance"]
        usd = micros_to_usd(raw_bal)
        if usd is None:
            raise billing_adapter.MonitorDataError(f"/api/user/self.balance 非数字: {raw_bal!r}")
        return BalanceView(
            raw_quota=raw_bal,
            usd=round(usd, 6),
            at=time.time(),
            source="a8key.user.balance",
        )

    def fetch_tokens(self, *, page_size: int = 100, max_pages: int = 20) -> list[dict[str, Any]]:
        out: list[dict[str, Any]] = []
        for page in range(1, max_pages + 1):
            payload = self._request(
                "GET",
                f"/api/console/tokens?page={page}&page_size={page_size}",
                require_auth=True,
            )
            data = payload.get("data") or {}
            items = data.get("items") if isinstance(data, dict) else None
            if not isinstance(items, list):
                raise ManualPoolApiError(
                    f"GET /api/console/tokens 响应 items 非列表: {_json_snippet(payload)}",
                    method="GET",
                )
            for it in items:
                if isinstance(it, dict):
                    out.append(it)
            total = data.get("total") if isinstance(data, dict) else None
            if not items or len(items) < page_size:
                break
            if isinstance(total, int) and len(out) >= total:
                break
        return out

    def find_token_id(
        self,
        *,
        token_name: str = "",
        model_token: str = "",
        exclude_free: bool = True,
    ) -> int:
        """定位可配置路由池的付费令牌 id（默认自动排除 `kind == 'free'` 免费只读令牌）。"""
        tokens = self.fetch_tokens()
        routable = [
            it for it in tokens
            if not (exclude_free and str(it.get("kind") or "").lower() == "free")
        ]
        name_q = (token_name or "").strip()
        if name_q and name_q not in ("auto", "*"):
            for it in routable:
                if it.get("name") == name_q and isinstance(it.get("id"), int):
                    return int(it["id"])
        tail4 = (model_token or "").strip()[-4:]
        if len(tail4) == 4:
            matched = [it for it in routable if str(it.get("key_last4") or "") == tail4]
            if len(matched) == 1 and isinstance(matched[0].get("id"), int):
                return int(matched[0]["id"])
        enabled = [it for it in routable if it.get("status") == 1 and isinstance(it.get("id"), int)]
        if len(enabled) == 1:
            return int(enabled[0]["id"])
        if len(routable) == 1 and isinstance(routable[0].get("id"), int):
            return int(routable[0]["id"])
        names = [str(it.get("name") or f"#{it.get('id')}") for it in routable[:10]]
        raise LookupError(
            f"a8key /api/console/tokens 无法唯一定位可路由付费令牌（token_name={token_name!r}，"
            f"可选付费令牌={names}，总令牌数={len(tokens)}）"
        )

    def fetch_logs(
        self,
        since_ts: int,
        *,
        page_size: int = 100,
        max_pages: int = 50,
    ) -> tuple[list[dict[str, Any]], bool]:
        rows: list[dict[str, Any]] = []
        truncated = False
        now_ts = int(time.time())
        for page in range(1, max_pages + 1):
            qs = urllib.parse.urlencode({
                "start_timestamp": str(int(since_ts)),
                "end_timestamp": str(now_ts),
                "page": str(page),
                "page_size": str(page_size),
            })
            payload = self._request("GET", f"/api/console/logs?{qs}", require_auth=True)
            data = payload.get("data") or {}
            items = data.get("items") if isinstance(data, dict) else None
            if not items:
                break
            rows.extend(it for it in items if isinstance(it, dict))
            if len(items) < page_size:
                break
            if page == max_pages:
                truncated = True
        return rows, truncated

    def fetch_logs_stat(self, start_ts: int, end_ts: int | None = None) -> dict[str, Any]:
        end = int(time.time()) if end_ts is None else int(end_ts)
        qs = urllib.parse.urlencode({"start_timestamp": str(int(start_ts)), "end_timestamp": str(end)})
        payload = self._request("GET", f"/api/console/logs/stat?{qs}", require_auth=True)
        data = payload.get("data")
        if not isinstance(data, dict):
            raise ManualPoolApiError("GET /api/console/logs/stat 响应 data 非对象", method="GET")
        return data

    # ---- 黑名单（拉黑/恢复） ----

    def list_blocks(self) -> list[dict[str, Any]]:
        payload = self._request("GET", "/api/market/my-blocks", require_auth=True)
        data = payload.get("data")
        if isinstance(data, list):
            return [it for it in data if isinstance(it, dict)]
        if isinstance(data, dict):
            for key in ("items", "channels", "blocks"):
                if isinstance(data.get(key), list):
                    return [it for it in data[key] if isinstance(it, dict)]
        return []

    def disable_channel(
        self,
        channel_id: int,
        *,
        reason: str,
        model_name: str | None = None,
    ) -> dict[str, Any]:
        text = str(reason or "").strip()
        if not (A8KEY_DISABLE_REASON_MIN <= len(text) <= A8KEY_DISABLE_REASON_MAX):
            raise ValueError(
                f"a8key disable reason 长度须在 {A8KEY_DISABLE_REASON_MIN}..{A8KEY_DISABLE_REASON_MAX} 字，"
                f"实际={len(text)}"
            )
        body: dict[str, Any] = {"reason": text}
        if model_name:
            body["model_name"] = self.resolve_model_name(model_name)
        return self._request(
            "POST",
            f"/api/market/channels/{int(channel_id)}/disable",
            body=body,
            require_auth=True,
        )

    def restore_channel(self, channel_id: int, *, model_name: str | None = None) -> dict[str, Any]:
        body: dict[str, Any] = {}
        if model_name:
            body["model_name"] = self.resolve_model_name(model_name)
        return self._request(
            "POST",
            f"/api/market/channels/{int(channel_id)}/restore",
            body=body,
            require_auth=True,
        )


def _a8key_pool_view(sub: Mapping[str, Any]) -> dict[str, Any]:
    """将 a8key subscription 详情归一成与 `ManualPoolWriter.read_pool` 同构的视图。"""
    sub_id = sub.get("id")
    if isinstance(sub_id, bool) or not isinstance(sub_id, int):
        raise ReadbackError(f"a8key subscription 缺整数 id: {sub_id!r}")
    raw_channels = sub.get("channels") or []
    members: list[dict[str, Any]] = []
    for item in raw_channels:
        if not isinstance(item, Mapping):
            continue
        if item.get("removed_at") not in (None, 0, ""):
            continue
        cid = item.get("channel_id")
        if isinstance(cid, bool) or not isinstance(cid, int):
            continue
        members.append({
            "channel_id": cid,
            "listing_id": item.get("listing_id"),
            "priority": item.get("priority", item.get("user_priority", 0)),
            "route_effective": bool(item.get("route_effective", True)),
        })
    fb_mode = str(sub.get("fallback_mode") or "none").strip().lower()
    switches = {
        "sort_strategy": sub.get("sort_strategy") or "price_asc",
        "auto_pool_enabled": bool(sub.get("auto_pool_enabled")),
        "min_ratio": "" if sub.get("min_ratio") is None else str(sub.get("min_ratio")),
        "max_ratio": "" if sub.get("max_ratio") is None else str(sub.get("max_ratio")),
        "ratio_currency": sub.get("ratio_currency") or "USD",
        "min_cache_hit_rate_bps": sub.get("min_cache_hit_rate_bps"),
        "fallback_enabled": fb_mode != "none",
        "fallback_mode": fb_mode,
    }
    return {
        "sub_id": sub_id,
        "token_id": sub.get("token_id"),
        "model_name": sub.get("model_name"),
        "config_version": sub.get("config_version"),
        "switches": switches,
        "members": members,
        "auto_channels_raw": sub.get("auto_channels") or [],
        "raw": dict(sub),
    }


class A8KeyPoolWriter:
    """实现 `ManualPoolProtocol` 的 a8key（9key.cc 等）路由池写面。"""

    def __init__(
        self,
        client: A8KeyClient,
        *,
        token_id: int | None = None,
        token_name: str = "",
        model_token: str = "",
    ) -> None:
        self._client = client
        self._cached_token_id = token_id
        self._token_name = token_name
        self._model_token = model_token

    def _token_id(self) -> int:
        if self._cached_token_id is None:
            self._cached_token_id = self._client.find_token_id(
                token_name=self._token_name,
                model_token=self._model_token,
            )
        return self._cached_token_id

    def _find_sub(self, model: str) -> dict[str, Any]:
        tid = self._token_id()
        platform_model = self._client.resolve_model_name(model)
        qs = urllib.parse.urlencode({"token_id": str(tid), "model_names": platform_model})
        payload = self._client._request("GET", f"/api/market/subscriptions?{qs}", require_auth=True)
        data = payload.get("data")
        items = data.get("items") if isinstance(data, dict) else data
        if not isinstance(items, list):
            raise ReadbackError(f"GET /api/market/subscriptions 响应非列表: {_json_snippet(payload)}")
        matched = [
            it for it in items
            if isinstance(it, dict) and str(it.get("model_name") or "").lower() == platform_model.lower()
        ]
        if len(matched) != 1:
            raise ReadbackError(
                f"a8key 订阅归属不唯一（model={platform_model!r}, token_id={tid}, hits={len(matched)}）"
            )
        sub_id = matched[0].get("id")
        detail = self._client._request("GET", f"/api/market/subscriptions/{int(sub_id)}", require_auth=True)
        sub_data = detail.get("data")
        if not isinstance(sub_data, dict):
            raise ReadbackError(f"GET /api/market/subscriptions/{sub_id} 缺 data")
        return sub_data

    def _resolve_listing_id(self, model: str, channel_id: int, *, pool_view: Mapping[str, Any] | None = None) -> int:
        if pool_view is not None:
            for m in pool_view.get("members") or ():
                if m.get("channel_id") == channel_id and isinstance(m.get("listing_id"), int):
                    return int(m["listing_id"])
        rows = self._client.fetch_market_channels(model, anonymous=True)
        for row in rows:
            if row.get("channel_id") == channel_id and isinstance(row.get("listing_id"), int):
                return int(row["listing_id"])
        raise LookupError(f"a8key 找不到 model={model!r} channel_id={channel_id} 对应的 listing_id")

    def read_pool(self, model: str) -> dict[str, Any]:
        return _a8key_pool_view(self._find_sub(model))

    def write_config(
        self,
        model: str,
        *,
        switches: Mapping[str, object],
        expected_config_version: int | None = None,
        priorities: Mapping[int, int] | None = None,
    ) -> Readback:
        steps: list[str] = []
        try:
            live = self.read_pool(model)
        except (ManualPoolApiError, ReadbackError, LookupError) as exc:
            return _api_error_readback(steps, exc)
        ver = live.get("config_version") if expected_config_version is None else expected_config_version
        if isinstance(ver, bool) or not isinstance(ver, int) or ver < 1:
            return Readback(ok=False, steps=tuple(steps), error=f"无效 expected_config_version: {ver!r}")

        merged = dict(live["switches"])
        merged.update(switches)
        if "fallback_mode" in switches and switches["fallback_mode"] in ("none", "smart", "all"):
            fb_mode = str(switches["fallback_mode"])
        elif "fallback_enabled" in switches:
            fb_mode = "smart" if switches["fallback_enabled"] is True else "none"
        else:
            fb_mode = str(merged.get("fallback_mode") or ("smart" if merged.get("fallback_enabled") else "none"))

        channels_body = []
        for m in live["members"]:
            cid = int(m["channel_id"])
            prio = int(priorities[cid]) if (priorities and cid in priorities) else int(m.get("priority") or 0)
            channels_body.append({"channel_id": cid, "priority": prio})

        body: dict[str, Any] = {
            "sort_strategy": merged.get("sort_strategy") or "price_asc",
            "channels": channels_body,
            "auto_pool_enabled": bool(merged.get("auto_pool_enabled")),
            "min_ratio": "" if merged.get("min_ratio") is None else str(merged.get("min_ratio")),
            "max_ratio": "" if merged.get("max_ratio") is None else str(merged.get("max_ratio")),
            "ratio_currency": str(merged.get("ratio_currency") or "USD"),
            "min_cache_hit_rate_bps": merged.get("min_cache_hit_rate_bps"),
            "fallback_mode": fb_mode,
            "expected_config_version": ver,
        }
        sub_id = live["sub_id"]
        path = f"/api/market/subscriptions/{sub_id}/config"
        try:
            self._client._request("PUT", path, body=body, require_auth=True)
        except ConfigVersionConflict:
            raise
        except ManualPoolApiError as exc:
            return _api_error_readback(steps, exc)
        steps.append(f"PUT {path} expected_config_version={ver} fallback_mode={fb_mode}")
        try:
            readback = self.read_pool(model)
        except (ManualPoolApiError, ReadbackError) as exc:
            return _api_error_readback(steps, exc)
        if readback.get("config_version") != ver + 1:
            return Readback(
                ok=False,
                steps=tuple(steps),
                error=f"写后读回 config_version 异常: expected={ver + 1}, got={readback.get('config_version')!r}",
            )
        steps.append(f"verified: config_version={readback['config_version']}")
        return Readback(
            ok=True,
            steps=tuple(steps),
            observed={
                "sub_id": sub_id,
                "config_version": readback["config_version"],
                "switches": readback["switches"],
                "members": sorted(m["channel_id"] for m in readback["members"]),
            },
        )

    def add_member(self, model: str, channel_id: int, *, listing_id: int | None = None) -> Readback:
        steps: list[str] = []
        try:
            tid = self._token_id()
            lid = listing_id if listing_id is not None else self._resolve_listing_id(model, int(channel_id))
            self._client._request(
                "POST",
                "/api/market/subscriptions/members",
                body={"token_id": tid, "listing_id": int(lid)},
                require_auth=True,
            )
            steps.append(f"POST /api/market/subscriptions/members token_id={tid} listing_id={lid}")
            readback = self.read_pool(model)
        except (ManualPoolApiError, ReadbackError, LookupError) as exc:
            return _api_error_readback(steps, exc)
        member_ids = {m["channel_id"] for m in readback["members"]}
        if int(channel_id) not in member_ids:
            return Readback(
                ok=False,
                steps=tuple(steps),
                error=f"写后读回未见到新增成员 channel_id={channel_id}（members={sorted(member_ids)}）",
            )
        steps.append(f"verified: channel_id={channel_id} in pool")
        return Readback(ok=True, steps=tuple(steps), observed={"members": sorted(member_ids), "listing_id": int(lid)})

    def remove_member(self, model: str, channel_id: int, *, listing_id: int | None = None) -> Readback:
        steps: list[str] = []
        try:
            tid = self._token_id()
            live = self.read_pool(model)
            lid = (
                listing_id
                if listing_id is not None
                else self._resolve_listing_id(model, int(channel_id), pool_view=live)
            )
            qs = urllib.parse.urlencode({"token_id": str(tid), "listing_id": str(int(lid))})
            self._client._request("DELETE", f"/api/market/subscriptions/members?{qs}", require_auth=True)
            steps.append(f"DELETE /api/market/subscriptions/members?{qs}")
            readback = self.read_pool(model)
        except (ManualPoolApiError, ReadbackError, LookupError) as exc:
            return _api_error_readback(steps, exc)
        member_ids = {m["channel_id"] for m in readback["members"]}
        if int(channel_id) in member_ids:
            return Readback(
                ok=False,
                steps=tuple(steps),
                error=f"写后读回成员仍在池中 channel_id={channel_id}",
            )
        steps.append(f"verified: channel_id={channel_id} removed")
        return Readback(ok=True, steps=tuple(steps), observed={"members": sorted(member_ids), "listing_id": int(lid)})

    def audit_pins(self, model: str | None = None, token_id: int | None = None) -> list[dict[str, Any]]:
        tid = self._token_id() if token_id is None else int(token_id)
        params: dict[str, str] = {"token_id": str(tid)}
        if model:
            params["model"] = self._client.resolve_model_name(model)
        qs = urllib.parse.urlencode(params)
        payload = self._client._request("GET", f"/api/market/pins?{qs}", require_auth=True)
        data = payload.get("data")
        if isinstance(data, list):
            return [it for it in data if isinstance(it, dict)]
        if isinstance(data, dict) and isinstance(data.get("items"), list):
            return [it for it in data["items"] if isinstance(it, dict)]
        return []

    def unpin(self, pin: Mapping[str, object]) -> Readback:
        steps: list[str] = []
        if not isinstance(pin, Mapping):
            return Readback(ok=False, steps=(), error="pin 必须是映射")
        tid = pin.get("token_id")
        if tid is None:
            try:
                tid = self._token_id()
            except (ManualPoolApiError, LookupError) as exc:
                return _api_error_readback(steps, exc)
        model_name = pin.get("model_name")
        if not model_name:
            return Readback(ok=False, steps=(), error="unpin 缺必填字段: model_name")
        platform_model = self._client.resolve_model_name(str(model_name))
        body = {"token_id": int(tid), "model_name": platform_model}
        try:
            self._client._request("POST", "/api/market/unpin", body=body, require_auth=True)
            steps.append(f"POST /api/market/unpin token_id={tid} model_name={platform_model}")
            remaining = self.audit_pins(model=platform_model, token_id=int(tid))
        except ManualPoolApiError as exc:
            return _api_error_readback(steps, exc)
        if any(str(r.get("model_name") or "").lower() == platform_model.lower() for r in remaining):
            return Readback(ok=False, steps=tuple(steps), error=f"读回 pin 仍在: {platform_model}")
        steps.append("verified: pin 已取消")
        return Readback(ok=True, steps=tuple(steps), observed={"token_id": int(tid), "model_name": platform_model})


assert isinstance(A8KeyPoolWriter(A8KeyClient()), ManualPoolProtocol)


__all__ = [
    "A8KEY_DISABLE_REASON_MAX",
    "A8KEY_DISABLE_REASON_MIN",
    "A8KEY_QUOTA_PER_USD",
    "A8KEY_UA",
    "A8KEY_VERSION_CONFLICT_CODES",
    "A8KeyClient",
    "A8KeyPoolWriter",
    "A8KeyStatus",
    "DEFAULT_A8KEY_BASE",
    "default_a8key_base_url",
    "default_a8key_console_token",
    "default_a8key_model_token",
    "micros_to_usd",
    "normalize_market_row",
]
