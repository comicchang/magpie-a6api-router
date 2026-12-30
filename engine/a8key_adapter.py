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
import math
import os
import threading
import time
import urllib.error
import urllib.parse
import urllib.request
from dataclasses import dataclass
from typing import Any, Callable, Dict, Mapping, Optional, Tuple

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
A8KEY_PAID_TOKEN_KINDS = frozenset({"ordinary"})
A8KEY_UA = "curl/8.7.1"
A8KEY_DISABLE_REASON_MIN = 5
A8KEY_DISABLE_REASON_MAX = 200

#: 可注入传输签名：(method, url, headers, body_dict) -> (status, raw_text, resp_headers)
Requester = Callable[[str, str, Dict[str, str], Optional[Dict[str, Any]]], Tuple[int, str, Mapping[str, str]]]


def default_a8key_base_url(env: Mapping[str, str] | None = None) -> str:
    source = os.environ if env is None else env
    raw = (
        source.get("A8KEY_BASE_URL")
        or source.get("NINEKEY_BASE_URL")
        or ""
    ).strip().rstrip("/")
    return raw or DEFAULT_A8KEY_BASE


def _is_placeholder(raw: str) -> bool:
    return len(raw) >= 4 and raw.startswith("__") and raw.endswith("__")


def default_a8key_token_id(env: Mapping[str, str] | None = None) -> int | None:
    source = os.environ if env is None else env
    for key in ("NINEKEY_TOKEN_ID", "A8KEY_TOKEN_ID"):
        raw = (source.get(key) or "").strip()
        if raw and not _is_placeholder(raw):
            try:
                val = int(raw)
            except ValueError:
                raise ValueError(f"{key} 必须是正整数（当前值非整数，len={len(raw)}）") from None
            if val <= 0:
                raise ValueError(f"{key} 必须是正整数（当前值 <= 0）")
            return val
    return None


def default_a8key_console_token(env: Mapping[str, str] | None = None) -> str:
    source = os.environ if env is None else env
    for key in ("NINEKEY_CONSOLE_TOKEN", "NINEKEY_CONSOLE_API_KEY", "A8KEY_CONSOLE_TOKEN"):
        val = (source.get(key) or "").strip()
        if val and not _is_placeholder(val):
            return val
    return ""


def default_a8key_model_token(env: Mapping[str, str] | None = None) -> str:
    source = os.environ if env is None else env
    for key in ("NINEKEY_API_KEY", "NINEKEY_MODEL_TOKEN", "A8KEY_API_KEY"):
        val = (source.get(key) or "").strip()
        if val and not _is_placeholder(val):
            return val
    return ""


def micros_to_usd(value: object) -> float | None:
    if isinstance(value, bool) or value is None:
        return None
    if isinstance(value, (int, float)):
        val = float(value)
        return (val / A8KEY_QUOTA_PER_USD) if math.isfinite(val) else None
    if isinstance(value, str) and value.strip():
        try:
            val = float(value.strip())
            return (val / A8KEY_QUOTA_PER_USD) if math.isfinite(val) else None
        except ValueError:
            return None
    return None


def _parse_float(value: object) -> float | None:
    if isinstance(value, bool) or value is None:
        return None
    if isinstance(value, (int, float)):
        val = float(value)
        return val if math.isfinite(val) else None
    if isinstance(value, str) and value.strip():
        try:
            val = float(value.strip())
            return val if math.isfinite(val) else None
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
    # a8key 市场行协议映射：ttft_samples 即 TTFT 样本量，last_success_at 即最近成功样本时间戳；
    # 严禁回退 calls_24h 充当 sample_count，也严禁在缺时间戳时伪造 now_ts。
    if out.get("sample_count") is None and out.get("ttft_samples") is not None:
        out["sample_count"] = out["ttft_samples"]
    if out.get("ttft_samples_24h") is None and out.get("ttft_samples") is not None:
        out["ttft_samples_24h"] = out["ttft_samples"]
    if out.get("last_sample_at") is None and out.get("last_success_at") is not None:
        out["last_sample_at"] = out["last_success_at"]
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
        self._model_case_lock = threading.Lock()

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

        # a8key 契约：业务错误可能以 HTTP 200 + success:false 返回，须严格要求 success is True。
        is_ok = (200 <= status < 300) and (parsed.get("success") is True)
        if not is_ok:
            msg = f"{method.upper()} {url} -> HTTP {status} code={err_code!r}: {err_msg or raw[:200]}"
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
        cmap = self._model_case_map
        if cmap is None:
            with self._model_case_lock:
                cmap = self._model_case_map
                if cmap is None:
                    try:
                        self.fetch_models()
                        cmap = self._model_case_map
                    except ManualPoolApiError:
                        return raw
        return (cmap or {}).get(raw.lower(), raw)

    def fetch_market_channels_paginated(
        self,
        model: str,
        *,
        page: int = 1,
        page_size: int = 100,
        max_pages: int | None = None,
        sort: str = "price_asc",
        anonymous: bool = False,
        token_id: int | None = None,
        canonical_model: str | None = None,
        observed_at: float | None = None,
    ) -> tuple[list[dict[str, Any]], bool]:
        """分页拉取 a8key 市场渠道（按响应终止与前进性判停，无任意页数截断），返回 `(rows, truncated)`。"""
        platform_model = self.resolve_model_name(model)
        stamp = time.time() if observed_at is None else float(observed_at)
        target_model = canonical_model or str(model).strip()
        out: list[dict[str, Any]] = []
        seen_keys: set[tuple[int, int]] = set()
        seen_raw = 0
        truncated = False
        cur_page = max(1, int(page))
        end_page = (cur_page + max(1, int(max_pages)) - 1) if max_pages is not None else None
        while True:
            params = {
                "page": str(cur_page),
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
            total = data.get("total") if isinstance(data, dict) else None
            has_total = isinstance(total, int) and not isinstance(total, bool) and total >= 0
            if not items:
                if has_total and seen_raw < total:
                    truncated = True
                break
            page_new = 0
            seen_raw += len(items)
            for it in items:
                if not isinstance(it, Mapping):
                    raise ManualPoolApiError(
                        f"GET /api/market/channels/search 含非对象元素: {type(it).__name__}",
                        method="GET",
                    )
                raw_model = str(it.get("model_name") or "").strip()
                if not raw_model or raw_model.lower() != platform_model.lower():
                    raise ManualPoolApiError(
                        f"GET /api/market/channels/search 挂牌模型缺失或不匹配: expected={platform_model!r}, got={raw_model!r}",
                        method="GET",
                    )
                raw_cid = it.get("channel_id")
                raw_lid = it.get("listing_id")
                if (
                    isinstance(raw_cid, bool) or not isinstance(raw_cid, int)
                    or isinstance(raw_lid, bool) or not isinstance(raw_lid, int)
                ):
                    raise ManualPoolApiError(
                        f"GET /api/market/channels/search 挂牌缺整数 channel_id/listing_id: cid={raw_cid!r}, lid={raw_lid!r}",
                        method="GET",
                    )
                key = (raw_cid, raw_lid)
                if key not in seen_keys:
                    seen_keys.add(key)
                    page_new += 1
                    out.append(normalize_market_row(it, observed_at=stamp, canonical_model=target_model))
            if page_new == 0:
                if has_total and len(out) < total:
                    truncated = True
                break
            if has_total and len(out) >= total:
                break
            if has_total and seen_raw >= total:
                if len(out) < total:
                    truncated = True
                break
            if not has_total and len(items) < page_size:
                break
            if end_page is not None and cur_page >= end_page:
                truncated = True
                break
            cur_page += 1
        return out, truncated

    def fetch_market_channels(
        self,
        model: str,
        *,
        page: int = 1,
        page_size: int = 100,
        max_pages: int | None = None,
        sort: str = "price_asc",
        anonymous: bool = False,
        token_id: int | None = None,
        canonical_model: str | None = None,
        observed_at: float | None = None,
    ) -> list[dict[str, Any]]:
        rows, _ = self.fetch_market_channels_paginated(
            model,
            page=page,
            page_size=page_size,
            max_pages=max_pages,
            sort=sort,
            anonymous=anonymous,
            token_id=token_id,
            canonical_model=canonical_model,
            observed_at=observed_at,
        )
        return rows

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

    def fetch_tokens(self, *, page_size: int = 100, max_pages: int | None = None) -> list[dict[str, Any]]:
        out: list[dict[str, Any]] = []
        seen_ids: set[int] = set()
        seen_raw = 0
        truncated = False
        page = 1
        while True:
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
            total = data.get("total") if isinstance(data, dict) else None
            has_total = isinstance(total, int) and not isinstance(total, bool) and total >= 0
            if not items:
                if has_total and seen_raw < total:
                    truncated = True
                break
            page_new = 0
            seen_raw += len(items)
            for it in items:
                if not isinstance(it, dict):
                    raise ManualPoolApiError(
                        f"GET /api/console/tokens 含非对象元素: {type(it).__name__}",
                        method="GET",
                    )
                tid = it.get("id")
                if isinstance(tid, int) and not isinstance(tid, bool):
                    if tid in seen_ids:
                        continue
                    seen_ids.add(tid)
                page_new += 1
                out.append(it)
            if page_new == 0:
                if has_total and len(out) < total:
                    truncated = True
                break
            if has_total and len(out) >= total:
                break
            if has_total and seen_raw >= total:
                if len(out) < total:
                    truncated = True
                break
            if not has_total and len(items) < page_size:
                break
            if max_pages is not None and page >= max(1, int(max_pages)):
                truncated = True
                break
            page += 1
        if truncated:
            raise ManualPoolApiError(
                f"GET /api/console/tokens 分页截断（已取 {seen_raw} 条），拒绝在残缺令牌表上绑定",
                method="GET",
            )
        return out

    @staticmethod
    def _is_enabled_paid_token(tok: Mapping[str, Any], *, exclude_free: bool = True) -> bool:
        status = tok.get("status")
        if isinstance(status, bool) or status != 1:
            return False
        if not exclude_free:
            return True
        kind = str(tok.get("kind") or "").strip().lower()
        return kind in A8KEY_PAID_TOKEN_KINDS

    def verify_token_id(
        self,
        token_id: int,
        *,
        model_token: str = "",
        exclude_free: bool = True,
    ) -> int:
        """核验显式 token_id 在控制台存在、已启用、为已确认付费类型且与 model_token 尾四位一致（fail-closed）。"""
        if isinstance(token_id, bool) or not isinstance(token_id, int) or token_id <= 0:
            raise LookupError(f"a8key token_id 非法: {token_id!r}")
        tokens = self.fetch_tokens()
        matched = [
            it for it in tokens
            if isinstance(it.get("id"), int) and not isinstance(it.get("id"), bool) and int(it["id"]) == token_id
        ]
        if len(matched) != 1:
            raise LookupError(f"a8key /api/console/tokens 未找到显式 token_id={token_id}")
        tok = matched[0]
        if not self._is_enabled_paid_token(tok, exclude_free=exclude_free):
            raise LookupError(
                f"a8key token_id={token_id} 非已启用付费令牌（kind={tok.get('kind')!r}, status={tok.get('status')!r}），拒绝绑定写面"
            )
        raw_model_tok = (model_token or "").strip()
        if raw_model_tok:
            tail4 = raw_model_tok[-4:]
            got_last4 = str(tok.get("key_last4") or "")
            if len(tail4) != 4 or got_last4 != tail4:
                raise LookupError(
                    f"a8key 显式 token_id={token_id}（last4={got_last4!r}）与 model_token 尾四位不匹配，拒绝写入"
                )
        return token_id

    def find_token_id(
        self,
        *,
        token_name: str = "",
        model_token: str = "",
        exclude_free: bool = True,
    ) -> int:
        """定位可配置路由池的付费令牌 id（fail-closed：仅接受已启用且为已确认付费类型的令牌）。"""
        tokens = self.fetch_tokens()
        routable = [
            it for it in tokens
            if self._is_enabled_paid_token(it, exclude_free=exclude_free)
            and isinstance(it.get("id"), int)
            and not isinstance(it.get("id"), bool)
        ]
        name_q = (token_name or "").strip()
        raw_model_tok = (model_token or "").strip()
        name_id: int | None = None
        if name_q and name_q not in ("auto", "*"):
            matched_name = [it for it in routable if it.get("name") == name_q]
            if len(matched_name) != 1:
                names = [str(it.get("name") or f"#{it.get('id')}") for it in routable[:10]]
                raise LookupError(
                    f"a8key /api/console/tokens 显式 token_name={name_q!r} 未唯一命中已启用付费令牌（hits={len(matched_name)}，可选={names}）"
                )
            name_id = int(matched_name[0]["id"])
        tok_id: int | None = None
        if raw_model_tok:
            tail4 = raw_model_tok[-4:]
            if len(tail4) != 4:
                raise LookupError("a8key model_token 长度不足 4 位，无法绑定令牌")
            matched = [it for it in routable if str(it.get("key_last4") or "") == tail4]
            if len(matched) != 1:
                raise LookupError(
                    f"a8key /api/console/tokens 按 key_last4={tail4!r} 未唯一命中已启用付费令牌"
                    f"（enabled_hits={len(matched)}），拒绝兜底选其他令牌"
                )
            tok_id = int(matched[0]["id"])
        if name_id is not None and tok_id is not None:
            if name_id != tok_id:
                raise LookupError(
                    f"a8key token_name({name_q!r} -> #{name_id}) 与 model_token(#{tok_id}) 指向不同令牌，拒绝写入"
                )
            return name_id
        if name_id is not None:
            return name_id
        if tok_id is not None:
            return tok_id
        if len(routable) == 1:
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
        seen_raw = 0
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
            total = data.get("total") if isinstance(data, dict) else None
            has_total = isinstance(total, int) and not isinstance(total, bool) and total >= 0
            if not isinstance(items, list) or not items:
                if has_total and seen_raw < total:
                    truncated = True
                break
            seen_raw += len(items)
            rows.extend(it for it in items if isinstance(it, dict))
            if has_total and seen_raw >= total:
                break
            if not has_total and len(items) < page_size:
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
    """将 a8key subscription 详情归一成与 `ManualPoolWriter.read_pool` 同构的视图（fail-closed）。"""
    sub_id = sub.get("id")
    if isinstance(sub_id, bool) or not isinstance(sub_id, int):
        raise ReadbackError(f"a8key subscription 缺整数 id: {sub_id!r}")
    if "channels" not in sub or not isinstance(sub.get("channels"), list):
        raise ReadbackError(f"a8key subscription 缺合法 channels 列表: {type(sub.get('channels')).__name__}")
    raw_channels = sub["channels"]
    members: list[dict[str, Any]] = []
    for item in raw_channels:
        if not isinstance(item, Mapping):
            raise ReadbackError(f"a8key subscription channels 含非对象元素: {item!r}")
        if item.get("removed_at") not in (None, 0, ""):
            continue
        cid = item.get("channel_id")
        if isinstance(cid, bool) or not isinstance(cid, int):
            raise ReadbackError(f"a8key subscription channel 缺整数 channel_id: {cid!r}")
        # fail-closed：仅当存在的可用性字段全部严格为 True（非字符串 "false" 等）时才判可路由。
        flags = [item[k] is True for k in ("available", "route_effective") if k in item]
        eff = bool(flags) and all(flags)
        members.append({
            "channel_id": cid,
            "listing_id": item.get("listing_id"),
            "priority": item.get("priority", item.get("user_priority", 0)),
            "route_effective": eff,
        })
    raw_fb = sub.get("fallback_mode")
    if raw_fb in (None, ""):
        raise ReadbackError(f"a8key subscription 缺 fallback_mode: {raw_fb!r}")
    fb_mode = str(raw_fb).strip().lower()
    if fb_mode not in ("none", "smart", "all"):
        raise ReadbackError(f"a8key subscription 非法 fallback_mode: {raw_fb!r}")
    raw_sort = sub.get("sort_strategy")
    if not isinstance(raw_sort, str) or not raw_sort.strip():
        raise ReadbackError(f"a8key subscription 缺合法 sort_strategy: {raw_sort!r}")
    raw_auto = sub.get("auto_pool_enabled")
    if not isinstance(raw_auto, bool):
        raise ReadbackError(f"a8key subscription 缺布尔 auto_pool_enabled: {raw_auto!r}")
    raw_currency = sub.get("ratio_currency")
    if not isinstance(raw_currency, str) or not raw_currency.strip():
        raise ReadbackError(f"a8key subscription 缺合法 ratio_currency: {raw_currency!r}")
    if "min_ratio" not in sub or "max_ratio" not in sub or "min_cache_hit_rate_bps" not in sub:
        raise ReadbackError("a8key subscription 缺受管开关字段（min_ratio/max_ratio/min_cache_hit_rate_bps）")
    raw_min_r = sub["min_ratio"]
    raw_max_r = sub["max_ratio"]
    if raw_min_r not in (None, "") and _parse_float(raw_min_r) is None:
        raise ReadbackError(f"a8key subscription 非法 min_ratio: {raw_min_r!r}")
    if raw_max_r not in (None, "") and _parse_float(raw_max_r) is None:
        raise ReadbackError(f"a8key subscription 非法 max_ratio: {raw_max_r!r}")
    raw_cache_bps = sub["min_cache_hit_rate_bps"]
    if raw_cache_bps is not None and (isinstance(raw_cache_bps, bool) or not isinstance(raw_cache_bps, int)):
        raise ReadbackError(f"a8key subscription 非法 min_cache_hit_rate_bps: {raw_cache_bps!r}")
    switches = {
        "sort_strategy": raw_sort.strip(),
        "auto_pool_enabled": raw_auto,
        "min_ratio": "" if raw_min_r is None else str(raw_min_r),
        "max_ratio": "" if raw_max_r is None else str(raw_max_r),
        "ratio_currency": raw_currency.strip(),
        "min_cache_hit_rate_bps": raw_cache_bps,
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
        self._explicit_token_id = token_id
        self._cached_token_id: int | None = None
        self._token_name = token_name
        self._model_token = model_token

    def _token_id(self) -> int:
        if self._cached_token_id is None:
            if self._explicit_token_id is not None:
                self._cached_token_id = self._client.verify_token_id(
                    self._explicit_token_id,
                    model_token=self._model_token,
                )
            else:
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
        if isinstance(sub_id, bool) or not isinstance(sub_id, int):
            raise ReadbackError(f"a8key subscription 列表项缺整数 id: {sub_id!r}")
        detail = self._client._request("GET", f"/api/market/subscriptions/{sub_id}", require_auth=True)
        sub_data = detail.get("data")
        if not isinstance(sub_data, dict):
            raise ReadbackError(f"GET /api/market/subscriptions/{sub_id} 缺 data")
        if sub_data.get("id") != sub_id:
            raise ReadbackError(
                f"a8key subscription 详情 id 不匹配: expected={sub_id}, got={sub_data.get('id')!r}"
            )
        got_tid = sub_data.get("token_id")
        if isinstance(got_tid, bool) or not isinstance(got_tid, int) or got_tid != tid:
            raise ReadbackError(
                f"a8key subscription #{sub_id} token_id 缺失或不匹配: expected={tid}, got={got_tid!r}"
            )
        if str(sub_data.get("model_name") or "").lower() != platform_model.lower():
            raise ReadbackError(
                f"a8key subscription #{sub_id} model_name 不匹配: expected={platform_model!r}, got={sub_data.get('model_name')!r}"
            )
        return sub_data

    def _resolve_listing_id(self, model: str, channel_id: int, *, pool_view: Mapping[str, Any] | None = None) -> int:
        if pool_view is not None:
            for m in pool_view.get("members") or ():
                lid = m.get("listing_id")
                if m.get("channel_id") == channel_id and isinstance(lid, int) and not isinstance(lid, bool):
                    return int(lid)
        rows = self._client.fetch_market_channels(model, anonymous=True)
        for row in rows:
            lid = row.get("listing_id")
            if row.get("channel_id") == channel_id and isinstance(lid, int) and not isinstance(lid, bool):
                return int(lid)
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
        require_min_effective_channels: int | None = None,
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
        if "fallback_mode" in switches:
            raw_fb = str(switches["fallback_mode"] or "").strip().lower()
            if raw_fb not in ("none", "smart", "all"):
                return Readback(ok=False, steps=tuple(steps), error=f"非法 fallback_mode: {switches['fallback_mode']!r}")
            fb_mode = raw_fb
        elif "fallback_enabled" in switches:
            if not isinstance(switches["fallback_enabled"], bool):
                return Readback(
                    ok=False,
                    steps=tuple(steps),
                    error=f"非法 fallback_enabled（须为布尔值）: {switches['fallback_enabled']!r}",
                )
            fb_mode = "smart" if switches["fallback_enabled"] else "none"
        else:
            fb_mode = str(merged.get("fallback_mode") or ("smart" if merged.get("fallback_enabled") else "none"))
            if fb_mode not in ("none", "smart", "all"):
                return Readback(ok=False, steps=tuple(steps), error=f"非法 fallback_mode: {fb_mode!r}")

        if require_min_effective_channels is not None and fb_mode == "none":
            distinct_eff = {
                int(m["channel_id"])
                for m in live["members"]
                if m.get("route_effective", False)
            }
            if len(distinct_eff) < int(require_min_effective_channels):
                return Readback(
                    ok=False,
                    steps=tuple(steps),
                    error=(
                        f"提交前复核健康渠道数不足（distinct_effective={sorted(distinct_eff)} < "
                        f"{require_min_effective_channels}），拒绝收紧 fallback_mode='none'"
                    ),
                )

        channels_by_id: dict[int, int] = {}
        for m in live["members"]:
            cid = int(m["channel_id"])
            prio = int(priorities[cid]) if (priorities and cid in priorities) else int(m.get("priority") or 0)
            if cid not in channels_by_id or prio > channels_by_id[cid]:
                channels_by_id[cid] = prio
        channels_body = [{"channel_id": cid, "priority": prio} for cid, prio in sorted(channels_by_id.items())]

        raw_min_r = merged.get("min_ratio")
        raw_max_r = merged.get("max_ratio")
        want_min_ratio = 0.0 if raw_min_r in (None, "") else _parse_float(raw_min_r)
        want_max_ratio = 0.0 if raw_max_r in (None, "") else _parse_float(raw_max_r)
        if want_min_ratio is None or want_max_ratio is None:
            return Readback(
                ok=False,
                steps=tuple(steps),
                error=f"非法 min_ratio/max_ratio: min={raw_min_r!r}, max={raw_max_r!r}",
            )
        raw_auto_val = merged.get("auto_pool_enabled")
        if not isinstance(raw_auto_val, bool):
            return Readback(
                ok=False,
                steps=tuple(steps),
                error=f"非法 auto_pool_enabled（须为布尔值）: {raw_auto_val!r}",
            )
        want_sort = str(merged.get("sort_strategy") or "price_asc")
        want_auto = raw_auto_val
        want_currency = str(merged.get("ratio_currency") or "USD")
        want_cache_bps = merged.get("min_cache_hit_rate_bps")
        body: dict[str, Any] = {
            "sort_strategy": want_sort,
            "channels": channels_body,
            "auto_pool_enabled": want_auto,
            "min_ratio": want_min_ratio,
            "max_ratio": want_max_ratio,
            "ratio_currency": want_currency,
            "min_cache_hit_rate_bps": want_cache_bps,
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
        rb_sw = readback.get("switches") or {}
        mismatches: list[str] = []
        if rb_sw.get("sort_strategy") != want_sort:
            mismatches.append(f"sort_strategy={rb_sw.get('sort_strategy')!r}!={want_sort!r}")
        if bool(rb_sw.get("auto_pool_enabled")) != want_auto:
            mismatches.append(f"auto_pool_enabled={rb_sw.get('auto_pool_enabled')!r}!={want_auto!r}")
        if rb_sw.get("fallback_mode") != fb_mode:
            mismatches.append(f"fallback_mode={rb_sw.get('fallback_mode')!r}!={fb_mode!r}")
        if str(rb_sw.get("ratio_currency") or "") != want_currency:
            mismatches.append(f"ratio_currency={rb_sw.get('ratio_currency')!r}!={want_currency!r}")
        got_min_r = 0.0 if rb_sw.get("min_ratio") in (None, "") else _parse_float(rb_sw.get("min_ratio"))
        got_max_r = 0.0 if rb_sw.get("max_ratio") in (None, "") else _parse_float(rb_sw.get("max_ratio"))
        if got_min_r is None or abs(got_min_r - want_min_ratio) > 1e-9:
            mismatches.append(f"min_ratio={got_min_r}!={want_min_ratio}")
        if got_max_r is None or abs(got_max_r - want_max_ratio) > 1e-9:
            mismatches.append(f"max_ratio={got_max_r}!={want_max_ratio}")
        if rb_sw.get("min_cache_hit_rate_bps") != want_cache_bps:
            mismatches.append(f"min_cache_hit_rate_bps={rb_sw.get('min_cache_hit_rate_bps')!r}!={want_cache_bps!r}")
        want_members = sorted((int(ch["channel_id"]), int(ch["priority"])) for ch in channels_body)
        got_by_id: dict[int, int] = {}
        for m in readback["members"]:
            mcid = int(m["channel_id"])
            mprio = int(m.get("priority") or 0)
            if mcid not in got_by_id or mprio > got_by_id[mcid]:
                got_by_id[mcid] = mprio
        got_members = sorted(got_by_id.items())
        if got_members != want_members:
            mismatches.append(f"members={got_members!r}!={want_members!r}")
        if mismatches:
            return Readback(
                ok=False,
                steps=tuple(steps),
                error=f"写后读回配置未生效: {', '.join(mismatches)}",
            )
        steps.append(f"verified: config_version={readback['config_version']} fallback_mode={fb_mode}")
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
        matched_added = [
            m for m in readback["members"]
            if m["channel_id"] == int(channel_id)
            and isinstance(m.get("listing_id"), int)
            and not isinstance(m.get("listing_id"), bool)
            and int(m["listing_id"]) == int(lid)
        ]
        member_ids = {m["channel_id"] for m in readback["members"]}
        if not matched_added:
            return Readback(
                ok=False,
                steps=tuple(steps),
                error=f"写后读回未见到新增成员 channel_id={channel_id} listing_id={lid}（members={sorted(member_ids)}）",
            )
        effective = bool(matched_added[0].get("route_effective", False))
        if not effective:
            return Readback(
                ok=False,
                steps=tuple(steps),
                error=f"写后读回新增成员不可路由 channel_id={channel_id} listing_id={lid} (route_effective=False)",
                observed={
                    "members": sorted(member_ids),
                    "listing_id": int(lid),
                    "route_effective": False,
                },
            )
        steps.append(f"verified: channel_id={channel_id} listing_id={lid} in pool (route_effective=True)")
        return Readback(
            ok=True,
            steps=tuple(steps),
            observed={
                "members": sorted(member_ids),
                "listing_id": int(lid),
                "route_effective": True,
            },
        )

    def remove_member(
        self,
        model: str,
        channel_id: int,
        *,
        listing_id: int | None = None,
        require_surviving_pairs: set[tuple[int, int]] | None = None,
        require_min_surviving: int | None = None,
    ) -> Readback:
        steps: list[str] = []
        try:
            tid = self._token_id()
            live = self.read_pool(model)
            if listing_id is not None:
                lid = int(listing_id)
                belongs = any(
                    m.get("channel_id") == int(channel_id) and m.get("listing_id") == lid
                    for m in (live.get("members") or ())
                )
                if not belongs:
                    raise ReadbackError(
                        f"显式 listing_id={lid} 不属于池内成员 channel_id={channel_id}，拒绝误删"
                    )
            else:
                live_lids = [
                    int(m["listing_id"])
                    for m in live.get("members") or ()
                    if m.get("channel_id") == int(channel_id)
                    and isinstance(m.get("listing_id"), int)
                    and not isinstance(m.get("listing_id"), bool)
                ]
                if len(live_lids) != 1:
                    raise ReadbackError(
                        f"池内成员 channel_id={channel_id} 缺少唯一 listing_id（found={live_lids}），拒绝从匿名市场猜测删除目标"
                    )
                lid = live_lids[0]
            if require_surviving_pairs is not None and require_min_surviving is not None:
                surviving_distinct = {
                    int(m["channel_id"])
                    for m in (live.get("members") or ())
                    if (int(m["channel_id"]), m.get("listing_id")) != (int(channel_id), lid)
                    and (int(m["channel_id"]), m.get("listing_id")) in require_surviving_pairs
                    and bool(m.get("route_effective", False))
                }
                if len(surviving_distinct) < int(require_min_surviving):
                    return Readback(
                        ok=False,
                        steps=tuple(steps),
                        error=(
                            f"删前同快照复核幸存健康渠道不足: surviving={sorted(surviving_distinct)} < {require_min_surviving}"
                        ),
                    )
                if len(surviving_distinct) < 2 and (live.get("switches") or {}).get("fallback_mode") == "none":
                    return Readback(
                        ok=False,
                        steps=tuple(steps),
                        error=(
                            f"删前同快照复核兜底已关闭（fallback_mode='none' 且 surviving={sorted(surviving_distinct)}），拒删"
                        ),
                    )
            qs = urllib.parse.urlencode({"token_id": str(tid), "listing_id": str(lid)})
            self._client._request("DELETE", f"/api/market/subscriptions/members?{qs}", require_auth=True)
            steps.append(f"DELETE /api/market/subscriptions/members?{qs}")
            readback = self.read_pool(model)
        except (ManualPoolApiError, ReadbackError, LookupError) as exc:
            return _api_error_readback(steps, exc)
        remaining_same_listing = [
            m for m in readback["members"]
            if m.get("listing_id") == lid or (m.get("listing_id") is None and m.get("channel_id") == int(channel_id))
        ]
        member_ids = {m["channel_id"] for m in readback["members"]}
        if remaining_same_listing:
            return Readback(
                ok=False,
                steps=tuple(steps),
                error=f"写后读回成员仍在池中 channel_id={channel_id} listing_id={lid}",
            )
        steps.append(f"verified: channel_id={channel_id} listing_id={lid} removed")
        return Readback(ok=True, steps=tuple(steps), observed={"members": sorted(member_ids), "listing_id": lid})

    def audit_pins(self, model: str | None = None, token_id: int | None = None) -> list[dict[str, Any]]:
        tid = self._token_id() if token_id is None else int(token_id)
        params: dict[str, str] = {"token_id": str(tid)}
        if model:
            params["model"] = self._client.resolve_model_name(model)
        qs = urllib.parse.urlencode(params)
        payload = self._client._request("GET", f"/api/market/pins?{qs}", require_auth=True)
        data = payload.get("data")
        if data is None:
            return []
        if isinstance(data, list):
            if not all(isinstance(it, dict) for it in data):
                raise ReadbackError("GET /api/market/pins 响应含非对象元素")
            return list(data)
        if isinstance(data, dict) and isinstance(data.get("items"), list):
            if not all(isinstance(it, dict) for it in data["items"]):
                raise ReadbackError("GET /api/market/pins items 含非对象元素")
            return list(data["items"])
        raise ReadbackError(f"GET /api/market/pins 响应 data 形状异常: {_json_snippet(payload)}")

    def unpin(self, pin: Mapping[str, object]) -> Readback:
        steps: list[str] = []
        if not isinstance(pin, Mapping):
            return Readback(ok=False, steps=(), error="pin 必须是映射")
        raw_tid = pin.get("token_id")
        if raw_tid is None:
            try:
                tid = self._token_id()
            except (ManualPoolApiError, LookupError) as exc:
                return _api_error_readback(steps, exc)
        elif isinstance(raw_tid, bool) or not isinstance(raw_tid, int) or raw_tid <= 0:
            return Readback(ok=False, steps=(), error=f"unpin 非法 token_id: {raw_tid!r}")
        else:
            tid = int(raw_tid)
        model_name = pin.get("model_name")
        if not model_name:
            return Readback(ok=False, steps=(), error="unpin 缺必填字段: model_name")
        platform_model = self._client.resolve_model_name(str(model_name))
        body = {"token_id": int(tid), "model_name": platform_model}
        try:
            self._client._request("POST", "/api/market/unpin", body=body, require_auth=True)
            steps.append(f"POST /api/market/unpin token_id={tid} model_name={platform_model}")
            remaining = self.audit_pins(model=platform_model, token_id=int(tid))
        except (ManualPoolApiError, ReadbackError) as exc:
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
    "default_a8key_token_id",
    "micros_to_usd",
    "normalize_market_row",
]
