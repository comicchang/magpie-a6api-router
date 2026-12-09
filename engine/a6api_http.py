"""A6API Console HTTP 传输、凭据加载与令牌/订阅发现（正交传输层）。

零业务逻辑、零循环依赖：仅依赖 Python 标准库，供 `a6api_route_pin`、`billing_adapter`
及迁移/审计 CLI 共享。调用方可通过 `getter` 注入假传输层实现零网络单测。
"""
from __future__ import annotations

import json
import os
import time
import urllib.error
import urllib.parse
import urllib.request
from collections.abc import Mapping
from dataclasses import dataclass, field
from pathlib import Path
from typing import Callable

from . import a6api_accounts
from .billing_event_norm import (
    DEBT_MARKER,
    PRICE_GUARD_SIGNATURES,
    QUOTA_PER_USD_BALANCE,
    QUOTA_PER_USD_CHARGE,
    parse_other,
    usd_balance,
    usd_charge,
)

PRIMARY_BASE = "https://cf.a6api.net"
BACKUP_BASE = "https://api.a6api.vip"
DEFAULT_BASE = (os.environ.get("A6API_BASE_URL") or "").strip().rstrip("/") or PRIMARY_BASE
DEFAULT_TOKEN_NAME = "dotai"
UA = "curl/8.7.1"


def alternate_base_url(url: str) -> str | None:
    """A6API 官方双域名互备（CF 优选线路 cf.a6api.net ↔ 全球 CDN api.a6api.vip）；非官方域返回 None。"""
    text = str(url or "")
    for src, dst in ((PRIMARY_BASE, BACKUP_BASE), (BACKUP_BASE, PRIMARY_BASE)):
        if text == src or text.startswith(src + "/"):
            return dst + text[len(src):]
    return None


def _clone_request_for_url(req, new_url: str) -> urllib.request.Request:
    if isinstance(req, urllib.request.Request):
        return urllib.request.Request(
            new_url,
            data=req.data,
            headers=dict(req.header_items()),
            method=req.get_method(),
        )
    return urllib.request.Request(new_url)


def open_url(req, *, timeout: float = 20, default_open=None):
    """统一 HTTP 打开入口：严格遵循整机系统代理，仅在传输层失败时自动回落另一 A6API 官方域名。"""
    fn = urllib.request.urlopen if default_open is None else default_open
    try:
        return fn(req, timeout=timeout)
    except urllib.error.HTTPError:
        raise
    except (urllib.error.URLError, OSError):
        raw_url = req.full_url if isinstance(req, urllib.request.Request) else str(req)
        alt = alternate_base_url(raw_url)
        if not alt:
            raise
        return fn(_clone_request_for_url(req, alt), timeout=timeout)


def default_base_url(env: Mapping[str, str] | None = None) -> str:
    """读取 A6API 基址：`A6API_BASE_URL` 优先，缺省回落 `https://cf.a6api.net`。"""
    source = os.environ if env is None else env
    raw = (source.get("A6API_BASE_URL") or "").strip().rstrip("/")
    return raw or PRIMARY_BASE

#: /api/token/ 分页参数（官方契约 p + page_size，默认 10、最大 100）。
TOKEN_PAGE_SIZE = 100
TOKEN_MAX_PAGES = 20

#: 订阅配置可写字段全集（canonical 写/比对面；与 a6api_route_pin.CONFIG_FIELDS 同源）。
CONFIG_FIELDS = (
    "sort_strategy",
    "auto_pool_enabled",
    "min_ratio",
    "max_ratio",
    "ratio_currency",
    "min_cache_hit_rate_bps",
    "fallback_enabled",
)

#: 市场协议分页/健康常量（账面常量与解析器单源位于 Layer 1 billing_event_norm，由本模块向下重导出）。
HEALTHY_SUCCESS_BPS = 9000
PAGE_SIZE = 100
MAX_PAGES = 200


class ApiError(RuntimeError):
    """A6API 调用失败（HTTP 非 2xx / 响应体缺 data / JSON 解析失败）。"""


@dataclass(frozen=True)
class ConsoleAuth:
    """已解析的 A6API 控制台双态认证凭据（cookie 或 bearer；绝不进入 repr）。"""

    mode: str
    session: str = field(repr=False)
    token: str = field(repr=False)
    uid: str
    account_id: str
    token_name: str = DEFAULT_TOKEN_NAME
    model_token: str = field(default="", repr=False)


def _missing_console_env_vars(
    account: a6api_accounts.A6ApiAccount,
    *,
    is_legacy_single: bool,
) -> list[str]:
    """列出该账号缺失的控制台环境变量名（点名变量名，绝不暴露值）。"""
    if is_legacy_single:
        missing: list[str] = []
        if not account.console_session:
            missing.append("A6API_CONSOLE_SESSION")
        if not account.console_uid:
            missing.append("A6API_CONSOLE_UID")
        if not missing:
            missing = ["A6API_CONSOLE_SESSION", "A6API_CONSOLE_UID"]
        return missing
    prefix = a6api_accounts.account_env_prefix(account.id)
    missing = []
    if not account.console_session:
        missing.append(f"{prefix}CONSOLE_SESSION")
    if not account.console_uid:
        missing.append(f"{prefix}CONSOLE_UID")
    missing.append(f"{prefix}CONSOLE_API_KEY")
    return missing


def require_account_credentials(
    account_id: str | None = None,
    *,
    state_file: Path | None = None,
    env: Mapping[str, str] | None = None,
    plugin_auth_path: Path | None = None,
) -> ConsoleAuth:
    """按多账号注册表解析活跃/指定账号的控制台凭据（fail-safe：绝不跨账号借用）。"""
    source = os.environ if env is None else env
    resolution = a6api_accounts.resolve_active_account(
        env=env,
        state_file=state_file,
        requested_account=account_id,
        plugin_auth_path=plugin_auth_path,
    )
    account = resolution.account
    if account is None:
        fallback = resolution.all_accounts[0] if resolution.all_accounts else a6api_accounts.A6ApiAccount(
            id=a6api_accounts.DEFAULT_ACCOUNT_ID,
            label=a6api_accounts.DEFAULT_ACCOUNT_ID,
        )
        is_legacy_single = (
            fallback.id == a6api_accounts.DEFAULT_ACCOUNT_ID
            and not a6api_accounts.has_multi_account_config(source)
        )
        missing = _missing_console_env_vars(fallback, is_legacy_single=is_legacy_single)
        raise LookupError(
            f"缺凭据（账号 {fallback.id!r}）：环境变量 {', '.join(missing)} 未设置或为空"
            "（console 认证支持 Cookie session=<SESSION> + New-Api-User: <UID>，"
            "或 CONSOLE_API_KEY Bearer；绝不跨账号借用凭据）。"
        )
    if account.console_auth_mode == "cookie":
        return ConsoleAuth(
            mode="cookie",
            session=account.console_session,
            token="",
            uid=account.console_uid,
            account_id=account.id,
            token_name=account.token_name,
            model_token=account.model_token,
        )
    if account.console_auth_mode == "bearer":
        return ConsoleAuth(
            mode="bearer",
            session="",
            token=account.console_api_key,
            uid=account.console_uid,
            account_id=account.id,
            token_name=account.token_name,
            model_token=account.model_token,
        )
    is_legacy_single = (
        account.id == a6api_accounts.DEFAULT_ACCOUNT_ID
        and not a6api_accounts.has_multi_account_config(source)
    )
    missing = _missing_console_env_vars(account, is_legacy_single=is_legacy_single)
    raise LookupError(
        f"缺凭据（账号 {account.id!r}）：环境变量 {', '.join(missing)} 未设置或为空"
        "（console 认证支持 Cookie session=<SESSION> + New-Api-User: <UID>，"
        "或 CONSOLE_API_KEY Bearer；绝不跨账号借用凭据）。"
    )


def require_credentials() -> tuple[str, str]:
    """读 console 凭据（值绝不打印/落盘）；缺失时点名哪个变量没设。"""
    auth = require_account_credentials()
    if auth.mode == "cookie":
        return auth.session, auth.uid
    return auth.token, auth.uid


def _request(
    method: str,
    url: str,
    sess: str,
    uid: str,
    body: dict | None = None,
    timeout: int = 45,
    *,
    console_token: str = "",
) -> dict:
    headers = {"Accept": "application/json", "User-Agent": UA}
    if sess:
        headers["Cookie"] = f"session={sess}"
        if uid:
            headers["New-Api-User"] = uid
    elif console_token:
        headers["Authorization"] = f"Bearer {console_token}"
        if uid:
            headers["New-Api-User"] = uid
    elif uid:
        headers["New-Api-User"] = uid
    data = None
    if body is not None:
        data = json.dumps(body).encode("utf-8")
        headers["Content-Type"] = "application/json"
    req = urllib.request.Request(url, data=data, headers=headers, method=method)
    attempts = 3 if method.upper() == "GET" else 1
    raw = ""
    for attempt in range(attempts):
        try:
            with open_url(req, timeout=timeout, default_open=urllib.request.urlopen) as resp:
                raw = resp.read().decode("utf-8", "replace")
            break
        except urllib.error.HTTPError as exc:
            detail = ""
            try:
                detail = exc.read().decode("utf-8", "replace")[:200]
            except OSError:
                pass
            raise ApiError(f"{method} {url} -> HTTP {exc.code}: {detail}") from exc
        except (urllib.error.URLError, OSError) as exc:
            if attempt + 1 < attempts:
                time.sleep(0.5 * (attempt + 1))
                continue
            raise ApiError(f"{method} {url} -> {exc}") from exc
    try:
        parsed = json.loads(raw)
    except ValueError as exc:
        raise ApiError(f"{method} {url} -> 非 JSON 响应: {raw[:120]!r}") from exc
    if not isinstance(parsed, dict) or "data" not in parsed:
        raise ApiError(f"{method} {url} -> 响应缺 data: {raw[:120]!r}")
    return parsed


def _get(url: str, sess: str, uid: str, *, console_token: str = "") -> dict:
    if console_token:
        return _request("GET", url, sess, uid, console_token=console_token)
    return _request("GET", url, sess, uid)


def _extract_token_int_id(item: Mapping[str, object], label: str) -> int:
    tid = item.get("id")
    if isinstance(tid, int) and not isinstance(tid, bool):
        return tid
    raise ApiError(f"令牌 {label!r} 的 id 非整数: {tid!r}")


def find_token_id(
    base: str,
    sess: str,
    uid: str,
    token_name: str,
    *,
    getter: Callable[[str, str, str], dict] | None = None,
    console_token: str = "",
    model_token: str = "",
) -> int:
    """在 /api/token/ 中发现目标令牌 id（完整分页扫描；找不到显式报错）。

    匹配优先级（100% 兼容 4 参调用，开源用户无需将令牌改名为 `"dotai"`）：
    1. 精确按 `item["name"] == token_name` 匹配（`token_name` 非空时）；
    2. 按 `model_token` 剥离 `sk-` 前缀后匹配 `item["key"]`；
    3. 当 `token_name` 为空 / `"auto"` / `"*"` 且仅存在 1 个启用令牌（`status == 1`）或总计仅 1 个令牌时自动选中；
    4. 否则显式抛出 `LookupError`（仅附带可用令牌名，绝不打印密钥）。
    """
    base_url = (base or "").strip().rstrip("/") or default_base_url()
    page = 1
    pages = 0
    scanned = 0
    total: int | None = None
    all_items: list[dict] = []
    name_query = (token_name or "").strip()
    while True:
        url = f"{base_url}/api/token/?p={page}&page_size={TOKEN_PAGE_SIZE}"
        if getter is not None:
            payload = getter(url, sess, uid)
        else:
            payload = _get(url, sess, uid, console_token=console_token)
        data = payload.get("data") or {}
        items = data.get("items") or []
        if not isinstance(items, list):
            raise ApiError(f"/api/token/?p={page} 响应 items 非 list: {str(items)[:120]}")
        if total is None:
            raw_total = data.get("total")
            if isinstance(raw_total, int) and not isinstance(raw_total, bool):
                total = raw_total
        pages += 1
        scanned += len(items)
        for it in items:
            if not isinstance(it, dict):
                continue
            all_items.append(it)
            if name_query and it.get("name") == token_name:
                return _extract_token_int_id(it, token_name)
        if not items or len(items) < TOKEN_PAGE_SIZE:
            break
        if total is not None and scanned >= total:
            break
        if page >= TOKEN_MAX_PAGES:
            break
        page += 1

    # Step 2: match by model_token (strip optional sk- prefix)
    bare_target = (model_token or "").strip().removeprefix("sk-")
    if bare_target:
        for it in all_items:
            raw_key = str(it.get("key") or "").strip().removeprefix("sk-")
            if raw_key and raw_key == bare_target:
                label = str(it.get("name") or token_name or "model_token")
                return _extract_token_int_id(it, label)

    # Step 3: auto-select sole enabled (or sole total) token when token_name is empty/auto/*
    if name_query in ("", "auto", "*"):
        enabled = [it for it in all_items if it.get("status") == 1]
        sole = enabled[0] if len(enabled) == 1 else (all_items[0] if len(all_items) == 1 else None)
        if sole is not None:
            label = str(sole.get("name") or token_name or "auto")
            return _extract_token_int_id(sole, label)

    available_names: list[str] = []
    seen_names: set[str] = set()
    for it in all_items:
        nm = it.get("name")
        if isinstance(nm, str) and nm and nm not in seen_names:
            seen_names.add(nm)
            available_names.append(nm)
    hint = f"，可用令牌名: {', '.join(available_names[:10])}" if available_names else ""
    raise LookupError(
        f"/api/token/ 里找不到名为 {token_name!r} 的令牌"
        f"（已扫描 {pages} 页 / 共 {scanned} 个，服务端 total={total!r}，"
        f"page_size={TOKEN_PAGE_SIZE}{hint}）"
    )


def fetch_subscriptions(
    base: str,
    sess: str,
    uid: str,
    token_id: int,
    *,
    getter: Callable[[str, str, str], dict] | None = None,
) -> list[dict]:
    get_fn = _get if getter is None else getter
    payload = get_fn(f"{base}/api/subscriptions?p=1&page_size=100&token_id={token_id}", sess, uid)
    items = (payload.get("data") or {}).get("items")
    if not isinstance(items, list):
        raise ApiError("subscriptions 响应 items 非 list")
    return items


def fetch_subscription(
    base: str,
    sess: str,
    uid: str,
    sub_id: int,
    *,
    getter: Callable[[str, str, str], dict] | None = None,
) -> dict:
    get_fn = _get if getter is None else getter
    payload = get_fn(f"{base}/api/subscriptions/{sub_id}", sess, uid)
    sub = payload.get("data")
    if not isinstance(sub, dict):
        raise ApiError(f"subscription {sub_id} 读回缺 data")
    return sub


def api_get(
    base: str,
    path: str,
    sess: str,
    uid: str,
    *,
    getter: Callable[[str, str, str], dict] | None = None,
    console_token: str = "",
) -> dict:
    """GET 控制台相对路径端点（Layer 2 标准传输入口）。"""
    if getter is None:
        return _get(f"{base}{path}", sess, uid, console_token=console_token)
    return getter(f"{base}{path}", sess, uid)


def fetch_rows(
    base: str,
    sess: str,
    uid: str,
    since_ts: int,
    *,
    api_getter: Callable[[str, str, str, str], dict] | None = None,
    page_size: int = PAGE_SIZE,
    max_pages: int = MAX_PAGES,
) -> tuple[list[dict], bool]:
    """拉取 created_at >= since_ts 的账面行，返回 (rows, truncated)。"""
    get_fn = api_get if api_getter is None else api_getter
    rows: list[dict] = []
    truncated = False
    for page in range(1, max_pages + 1):
        data = get_fn(
            base,
            f"/api/log/self?p={page}&page_size={page_size}",
            sess,
            uid,
        ).get("data") or {}
        items = data.get("items") or []
        if not items:
            break
        stop = False
        for item in items:
            created = int(item.get("created_at") or 0)
            if created < since_ts:
                stop = True
                break
            rows.append(item)
        if stop or len(items) < page_size:
            break
        if page == max_pages:
            truncated = True
    return rows, truncated


def fetch_model_market(
    base: str,
    sess: str,
    uid: str,
    model: str,
    *,
    api_getter: Callable[[str, str, str, str], dict] | None = None,
    page_size: int = PAGE_SIZE,
) -> list[dict]:
    """拉取单模型市场候选行（/api/marketplace/channels/search）。"""
    get_fn = api_get if api_getter is None else api_getter
    data = get_fn(
        base,
        f"/api/marketplace/channels/search?page=1&page_size={page_size}"
        f"&sort=default&token_id=0&include_user_disabled=false"
        f"&model={urllib.parse.quote(model, safe='')}",
        sess,
        uid,
    ).get("data") or {}
    return data.get("items") or []


__all__ = [
    "ApiError",
    "CONFIG_FIELDS",
    "ConsoleAuth",
    "DEBT_MARKER",
    "DEFAULT_BASE",
    "DEFAULT_TOKEN_NAME",
    "HEALTHY_SUCCESS_BPS",
    "MAX_PAGES",
    "PAGE_SIZE",
    "PRICE_GUARD_SIGNATURES",
    "QUOTA_PER_USD_BALANCE",
    "QUOTA_PER_USD_CHARGE",
    "TOKEN_MAX_PAGES",
    "TOKEN_PAGE_SIZE",
    "UA",
    "_get",
    "_request",
    "api_get",
    "default_base_url",
    "fetch_model_market",
    "fetch_rows",
    "fetch_subscription",
    "fetch_subscriptions",
    "find_token_id",
    "parse_other",
    "require_account_credentials",
    "require_credentials",
    "usd_balance",
    "usd_charge",
]
