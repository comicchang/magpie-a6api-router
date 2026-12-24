"""A6API 多账号凭据注册表与 fail-safe 状态机（纯标准库，零循环依赖）。

共享契约（与 `relay-plugin/a6api_accounts.mjs` 保持 100% 同步）：
- 环境变量：
  - `A6API_ACCOUNTS`：逗号分隔有序账号 id（缺省退化为单账号 `default`）；
  - `A6API_ACTIVE_ACCOUNT`：显式激活账号覆盖；
  - `A6API_ACCOUNT_<ID>_*`：逐账号成对凭据（`MODEL_TOKEN` / `API_KEY`、
    `CONSOLE_API_KEY` / `CONSOLE_TOKEN`、`CONSOLE_UID`、
    `TOKEN_NAME`、`LABEL`、`DISABLED`）。
- 严格防串号：非主账号（`idx > 0`）绝不回退旧版 `A6API_*` 环境变量；
  首账号仅当 `id == "default"` 或未配置任何前缀凭据时才允许回退旧版 `A6API_*`。
- 运行态文件：`a6api-accounts-state.json`（原子写 `mkstemp` + `fsync` + `os.replace` + `0o600`）。
- 零明文泄漏：`A6ApiAccount` 秘密字段不进入 `repr` / `masked_summary()`。
"""
from __future__ import annotations

import copy
import json
import os
import re
import tempfile
import threading
import time
from collections.abc import Mapping
from dataclasses import dataclass, field, replace
from datetime import datetime, timezone
from pathlib import Path
from typing import Literal

from ._compat import env_get

SCHEMA_VERSION = 1
DEFAULT_ACCOUNT_ID = "default"
DEFAULT_TOKEN_NAME = env_get("MAGPIE_DEFAULT_TOKEN_NAME", "DOTAI_DEFAULT_TOKEN_NAME") or "dotai"
DEFAULT_COOLDOWN_S = 1800
LOW_BALANCE_USD = 0.01
STATE_FILENAME = "a6api-accounts-state.json"
PLUGIN_AUTH_FILENAME = "plugin-auth.json"
PLACEHOLDER_MODEL_TOKENS = frozenset(("magpie-managed-a6api", "dotai-managed-a6api"))
COOLDOWN_STATUSES = frozenset(("exhausted", "auth_failed", "cooldown"))
_HARD_COOLDOWN_REASONS = frozenset(
    ("http_401_unauthorized", "http_401_auth", "http_402_balance", "http_403_balance")
)

_PREFIX_SANITIZE_RE = re.compile(r"[^A-Za-z0-9]+")
_SLOT_SANITIZE_RE = re.compile(r"[^a-z0-9_-]+")
_UID_PREFIX_RE = re.compile(r"^(\d+):(.+)$")
_ASSIGNMENT_RE = re.compile(r"^(?:export\s+)?([A-Za-z_][A-Za-z0-9_]*)=(.*)$")
_STATE_LOCK = threading.Lock()
_AUTO_ENV_FILE = object()


def default_token_name(env: Mapping[str, str] | None = None) -> str:
    """默认目标令牌名：优先读取 `A6API_DEFAULT_TOKEN_NAME` / `MAGPIE_DEFAULT_TOKEN_NAME` / `DOTAI_DEFAULT_TOKEN_NAME`，未设置时回落 `"dotai"`。"""
    source = os.environ if env is None else env
    return (
        _clean_env_value(source.get("A6API_DEFAULT_TOKEN_NAME"))
        or _clean_env_value(source.get("MAGPIE_DEFAULT_TOKEN_NAME"))
        or _clean_env_value(source.get("DOTAI_DEFAULT_TOKEN_NAME"))
        or DEFAULT_TOKEN_NAME
    )


def normalize_account_id(raw: str | None) -> str:
    """规范化账号 id：去首尾空白并转小写。"""
    return (raw or "").strip().lower()


def account_env_prefix(account_id: str) -> str:
    """账号 id → 环境变量前缀 `A6API_ACCOUNT_<NORM>_`。"""
    aid = normalize_account_id(account_id)
    norm = _PREFIX_SANITIZE_RE.sub("_", aid).upper()
    return f"A6API_ACCOUNT_{norm}_"


def _clean_env_value(raw: str | None) -> str:
    """哨兵守卫：空值或 `__` 开头占位符（如 `__FILL_ME__`）一律视为空。"""
    val = (raw or "").strip()
    if not val or val.startswith("__"):
        return ""
    return val


def mask_secret(secret: str | None) -> str:
    """秘密值脱敏指纹：仅保留 `sk-***xxxx` 或 `***xxxx` 末 4 位，绝不返回明文。"""
    val = (secret or "").strip()
    if not val:
        return ""
    if val.startswith("sk-"):
        if len(val) > 7:
            return f"sk-***{val[-4:]}"
        return "sk-***"
    if len(val) > 4:
        return f"***{val[-4:]}"
    return "***"


def _iso_utc(ts: float) -> str:
    return datetime.fromtimestamp(float(ts), tz=timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")


@dataclass(frozen=True)
class A6ApiAccount:
    """单个 A6API 账号的成对推理 + 控制台凭据视图。"""

    id: str
    label: str
    model_token: str = field(default="", repr=False)
    console_api_key: str = field(default="", repr=False)
    console_uid: str = ""
    token_name: str = DEFAULT_TOKEN_NAME
    enabled: bool = True

    @property
    def console_token(self) -> str:
        """`console_api_key` 的语义别名（控制台 Bearer/系统访问令牌）。"""
        return self.console_api_key

    @property
    def has_model_token(self) -> bool:
        return bool(self.model_token)

    @property
    def console_auth_mode(self) -> Literal["bearer", "none"]:
        if self.console_api_key:
            return "bearer"
        return "none"

    @property
    def has_console_auth(self) -> bool:
        return self.console_auth_mode != "none"

    @property
    def is_complete(self) -> bool:
        return self.has_model_token and self.has_console_auth

    def masked_summary(self) -> dict[str, object]:
        """脱敏摘要：严禁包含任何原始 token/session。"""
        return {
            "id": self.id,
            "label": self.label,
            "enabled": self.enabled,
            "token_name": self.token_name,
            "uid": self.console_uid,
            "has_model_token": self.has_model_token,
            "model_token_masked": mask_secret(self.model_token),
            "has_console_auth": self.has_console_auth,
            "console_auth_mode": self.console_auth_mode,
            "is_complete": self.is_complete,
        }


@dataclass(frozen=True)
class ActiveAccountResolution:
    """`resolve_active_account` 的 fail-safe 选路结果。"""

    account: A6ApiAccount | None
    all_accounts: tuple[A6ApiAccount, ...]
    reason: str
    all_exhausted: bool
    standby_accounts: tuple[str, ...]
    state_path: Path


def parse_account_ids(env: Mapping[str, str] | None = None) -> tuple[str, ...]:
    """解析 `A6API_ACCOUNTS`（保序去重）；未设置/为空时回退 `("default",)`。"""
    source = os.environ if env is None else env
    raw = _clean_env_value(source.get("A6API_ACCOUNTS"))
    if not raw:
        return (DEFAULT_ACCOUNT_ID,)
    seen: set[str] = set()
    ordered: list[str] = []
    for part in raw.split(","):
        aid = normalize_account_id(part)
        if not aid or aid in seen:
            continue
        seen.add(aid)
        ordered.append(aid)
    return tuple(ordered) if ordered else (DEFAULT_ACCOUNT_ID,)


def has_multi_account_config(env: Mapping[str, str] | None = None) -> bool:
    """环境变量是否显式启用了多账号配置（`A6API_ACCOUNTS` 或 `A6API_ACTIVE_ACCOUNT`）。"""
    source = os.environ if env is None else env
    return bool(
        _clean_env_value(source.get("A6API_ACCOUNTS"))
        or _clean_env_value(source.get("A6API_ACTIVE_ACCOUNT"))
    )


def default_plugin_auth_path(env: Mapping[str, str] | None = None) -> Path:
    """计算 Magpie 原生 `plugin-auth.json` 路径。

    优先级：`MAGPIE_A6API_PLUGIN_AUTH_FILE` > `MAGPIE_CONFIG_DIR/plugin-auth.json`
    > `XDG_CONFIG_HOME/magpie/plugin-auth.json` > `~/.config/magpie/plugin-auth.json`。
    """
    from ._compat import env_get

    source = os.environ if env is None else env
    explicit = env_get("MAGPIE_A6API_PLUGIN_AUTH_FILE", "DOTAI_A6API_PLUGIN_AUTH_FILE", env=source)
    if explicit:
        return Path(explicit).expanduser()
    magpie_cfg = (source.get("MAGPIE_CONFIG_DIR") or "").strip()
    if magpie_cfg:
        return Path(magpie_cfg).expanduser() / PLUGIN_AUTH_FILENAME
    xdg_cfg = (source.get("XDG_CONFIG_HOME") or "").strip()
    if xdg_cfg:
        return Path(xdg_cfg).expanduser() / "magpie" / PLUGIN_AUTH_FILENAME
    return Path.home() / ".config" / "magpie" / PLUGIN_AUTH_FILENAME


def _clean_plugin_auth_value(raw: object, *, ignore_placeholders: bool = True) -> str:
    """清理 plugin-auth.json 字段值：忽略空值、`${...}`、`__*` 及占位符。"""
    if isinstance(raw, int) and not isinstance(raw, bool):
        return str(raw)
    if not isinstance(raw, str):
        return ""
    val = raw.strip()
    if not val:
        return ""
    if ignore_placeholders:
        if val in PLACEHOLDER_MODEL_TOKENS:
            return ""
        if val.startswith("__") or (val.startswith("${") and val.endswith("}")):
            return ""
    return val


def _parse_slot_disabled(raw: object) -> bool:
    if isinstance(raw, bool):
        return raw
    if isinstance(raw, (int, float)):
        return bool(raw)
    if isinstance(raw, str):
        return raw.strip().lower() in ("1", "true", "yes")
    return False


def _sanitize_plugin_slot_id(raw_slot: str) -> str:
    norm = _SLOT_SANITIZE_RE.sub("_", raw_slot.strip().lower()).strip("_")
    return norm


def _parse_plugin_console_auth(slot: Mapping[str, object]) -> tuple[str, str]:
    """解析 plugin-auth slot 的控制台凭据，返回 `(console_api_key, console_uid)`。

    仅支持控制台 Bearer 系统访问令牌（`consoleKey` / `platformApiKey` / `consoleApiKey` / `consoleToken`）
    与 `consoleUid` / `uid`（若无 UID 且令牌形如 `<digits>:<token>`，自动拆分 UID）。
    """
    console_uid = (
        _clean_plugin_auth_value(slot.get("consoleUid"))
        or _clean_plugin_auth_value(slot.get("uid"))
    )
    raw_platform = (
        _clean_plugin_auth_value(slot.get("consoleKey"))
        or _clean_plugin_auth_value(slot.get("platformApiKey"))
        or _clean_plugin_auth_value(slot.get("consoleApiKey"))
        or _clean_plugin_auth_value(slot.get("consoleToken"))
    )
    console_api_key = ""
    if raw_platform:
        if not console_uid:
            m = _UID_PREFIX_RE.match(raw_platform)
            if m:
                console_uid = m.group(1)
                raw_platform = m.group(2).strip()
        if not raw_platform.lower().startswith("session="):
            console_api_key = raw_platform

    return console_api_key, console_uid


def load_magpie_plugin_auth_accounts(
    plugin_auth_path: str | Path | None = None,
    *,
    env: Mapping[str, str] | None = None,
) -> list[A6ApiAccount]:
    """从 Magpie `plugin-auth.json` 解析 `"a6api"` 与 `"a6api#<slot>"` 账号。

    - `"a6api"` → `id="default"`
    - `"a6api#<slot>"` → `id=<sanitized_slot>`（按文件顺序保持确定性）
    """
    source = os.environ if env is None else env
    path = (
        Path(plugin_auth_path).expanduser()
        if plugin_auth_path is not None
        else default_plugin_auth_path(source)
    )
    try:
        doc = json.loads(path.read_text(encoding="utf-8"))
    except (OSError, ValueError):
        return []
    if not isinstance(doc, dict):
        return []

    fallback_token_name = default_token_name(source)

    named_slots: list[tuple[str, Mapping[str, object]]] = []
    for key, val in doc.items():
        if not isinstance(key, str) or not key.startswith("a6api#"):
            continue
        if not isinstance(val, dict):
            continue
        slot_id = _sanitize_plugin_slot_id(key[len("a6api#"):])
        if slot_id and slot_id not in {sid for sid, _ in named_slots}:
            named_slots.append((slot_id, val))
    bare_slot = doc.get("a6api") if isinstance(doc.get("a6api"), dict) else None
    # 裸槽归属：切换轮换后裸槽=活跃账号凭据（见 rotate_bare_auth_slot），按 console uid
    # 判别归属账号；判别不出回落 default（未轮换的常规形态）。
    bare_id = DEFAULT_ACCOUNT_ID
    if bare_slot is not None:
        bare_uid = _parse_plugin_console_auth(bare_slot)[1]
        if bare_uid:
            for sid, sslot in named_slots:
                if _parse_plugin_console_auth(sslot)[1] == bare_uid:
                    bare_id = sid
                    break
    entries: list[tuple[str, Mapping[str, object]]] = []
    seen_ids: set[str] = set()

    def _add(aid: str, slot: Mapping[str, object]) -> None:
        if aid not in seen_ids:
            seen_ids.add(aid)
            entries.append((aid, slot))

    for sid, sslot in named_slots:
        if sid == DEFAULT_ACCOUNT_ID:
            _add(sid, sslot)
    if bare_slot is not None and bare_id == DEFAULT_ACCOUNT_ID:
        _add(DEFAULT_ACCOUNT_ID, bare_slot)
    for sid, sslot in named_slots:
        _add(sid, sslot)
    if bare_slot is not None:
        _add(bare_id, bare_slot)

    parsed: list[A6ApiAccount] = []
    for aid, slot in entries:
        if slot.get("type") not in ("api", "oauth"):
            continue
        model_token = (
            _clean_plugin_auth_value(slot.get("key"))
            or _clean_plugin_auth_value(slot.get("access"))
            or _clean_plugin_auth_value(slot.get("modelKey"))
            or _clean_plugin_auth_value(slot.get("modelToken"))
        )
        console_api_key, console_uid = _parse_plugin_console_auth(slot)
        token_name = (
            _clean_plugin_auth_value(slot.get("tokenName"), ignore_placeholders=False)
            or fallback_token_name
        )
        label = (
            _clean_plugin_auth_value(slot.get("accountId"), ignore_placeholders=False)
            or aid
        )
        enabled = not _parse_slot_disabled(slot.get("disabled"))
        parsed.append(
            A6ApiAccount(
                id=aid,
                label=label,
                model_token=model_token,
                console_api_key=console_api_key,
                console_uid=console_uid,
                token_name=token_name,
                enabled=enabled,
            )
        )
    return parsed


def _load_env_accounts(source: Mapping[str, str]) -> tuple[A6ApiAccount, ...]:
    """仅从 `source` 环境变量加载有序 A6API 账号凭据（严格防跨账号混用）。"""
    ids = parse_account_ids(source)
    fallback_tok = default_token_name(source)
    accounts: list[A6ApiAccount] = []
    for idx, aid in enumerate(ids):
        prefix = account_env_prefix(aid)
        p_model = (
            _clean_env_value(source.get(f"{prefix}MODEL_TOKEN"))
            or _clean_env_value(source.get(f"{prefix}API_KEY"))
        )
        p_console_api = (
            _clean_env_value(source.get(f"{prefix}CONSOLE_API_KEY"))
            or _clean_env_value(source.get(f"{prefix}CONSOLE_TOKEN"))
        )
        p_console_uid = _clean_env_value(source.get(f"{prefix}CONSOLE_UID"))
        p_token_name = _clean_env_value(source.get(f"{prefix}TOKEN_NAME"))
        p_label = _clean_env_value(source.get(f"{prefix}LABEL"))
        disabled_val = _clean_env_value(source.get(f"{prefix}DISABLED")).lower()
        enabled = disabled_val not in ("1", "true", "yes")

        has_explicit_prefix_creds = any(
            (p_model, p_console_api, p_console_uid)
        )
        is_primary_legacy = (idx == 0) and (
            aid == DEFAULT_ACCOUNT_ID or not has_explicit_prefix_creds
        )

        if is_primary_legacy:
            model_token = p_model or _clean_env_value(source.get("A6API_API_KEY"))
            console_api_key = (
                p_console_api
                or _clean_env_value(source.get("A6API_CONSOLE_API_KEY"))
                or _clean_env_value(source.get("A6API_CONSOLE_TOKEN"))
            )
            console_uid = p_console_uid or _clean_env_value(
                source.get("A6API_CONSOLE_UID")
            )
            token_name = (
                p_token_name
                or _clean_env_value(source.get("A6API_TOKEN_NAME"))
                or fallback_tok
            )
        else:
            model_token = p_model
            console_api_key = p_console_api
            console_uid = p_console_uid
            token_name = p_token_name or fallback_tok

        accounts.append(
            A6ApiAccount(
                id=aid,
                label=p_label or aid,
                model_token=model_token,
                console_api_key=console_api_key,
                console_uid=console_uid,
                token_name=token_name,
                enabled=enabled,
            )
        )
    return tuple(accounts)


def _merge_same_id_account(
    plugin_acct: A6ApiAccount,
    env_acct: A6ApiAccount,
    *,
    fallback_token_name: str = DEFAULT_TOKEN_NAME,
) -> A6ApiAccount:
    """同 id 账号合并：以 plugin-auth 显式字段为主，仅在身份无冲突时从同 id env 回填缺失字段（绝不跨账号）。"""
    uid_conflict = (
        bool(plugin_acct.console_uid)
        and bool(env_acct.console_uid)
        and plugin_acct.console_uid != env_acct.console_uid
    )
    tok_conflict = (
        bool(plugin_acct.model_token)
        and bool(env_acct.model_token)
        and plugin_acct.model_token != env_acct.model_token
        and not (
            bool(plugin_acct.console_uid)
            and plugin_acct.console_uid == env_acct.console_uid
        )
    )
    if uid_conflict or tok_conflict:
        return A6ApiAccount(
            id=plugin_acct.id,
            label=plugin_acct.label,
            model_token=plugin_acct.model_token,
            console_api_key=plugin_acct.console_api_key,
            console_uid=plugin_acct.console_uid,
            token_name=plugin_acct.token_name,
            enabled=plugin_acct.enabled and env_acct.enabled,
        )
    return A6ApiAccount(
        id=env_acct.id,
        label=plugin_acct.label if plugin_acct.label != plugin_acct.id else env_acct.label,
        model_token=plugin_acct.model_token or env_acct.model_token,
        console_api_key=plugin_acct.console_api_key or env_acct.console_api_key,
        console_uid=plugin_acct.console_uid or env_acct.console_uid,
        token_name=(
            plugin_acct.token_name
            if plugin_acct.token_name != fallback_token_name
            else env_acct.token_name
        ),
        enabled=plugin_acct.enabled and env_acct.enabled,
    )


def load_accounts(
    env: Mapping[str, str] | None = None,
    *,
    plugin_auth_path: str | Path | None = None,
    include_plugin_auth: bool | None = None,
) -> tuple[A6ApiAccount, ...]:
    """加载所有有序 A6API 账号凭据（env + 可选 Magpie `plugin-auth.json`，严格防跨账号混用）。

    隔离规则：
    - 当显式传入 `env` 且未传 `plugin_auth_path` 且 `include_plugin_auth is not True` 时，
      绝不读取宿主 `~/.config/magpie/plugin-auth.json`（保持单测 100% 确定性）；
    - 当 `env is None`（在线运行期）或显式指定 `plugin_auth_path` / `include_plugin_auth=True`
      且 `MAGPIE_A6API_DISABLE_PLUGIN_AUTH != "1"` 时，合并 `plugin-auth.json` 槽位。
    """
    source = os.environ if env is None else env
    env_accounts = _load_env_accounts(source)

    from ._compat import env_get

    disabled_via_env = env_get(
        "MAGPIE_A6API_DISABLE_PLUGIN_AUTH", "DOTAI_A6API_DISABLE_PLUGIN_AUTH", env=source
    ) == "1"
    if include_plugin_auth is False or disabled_via_env:
        should_load_plugin_auth = False
    elif include_plugin_auth is True or plugin_auth_path is not None:
        should_load_plugin_auth = True
    else:
        # 绝不隐式读盘 ~/.config/magpie/plugin-auth.json；凭据由宿主通过 options.env / 环境变量注入，
        # 仅在调用方显式指定 plugin_auth_path 或 include_plugin_auth=True 时才读取文件。
        should_load_plugin_auth = False

    if not should_load_plugin_auth:
        return env_accounts

    plugin_accounts = load_magpie_plugin_auth_accounts(plugin_auth_path, env=source)
    if not plugin_accounts:
        return env_accounts

    # 若在线加载了 plugin-auth.json 且 default 槽位缺控制台凭据、未显式传 env，
    # 则仅在 MAGPIE_ENV_FILE / common.sh 中 A6API_API_KEY 与 default 同 key 时回填其控制台凭据
    # （严格同账号匹配，绝不跨账号借用，也不影响无 plugin-auth 的隔离单测）。
    if env is None and not disabled_via_env:
        default_pa = next((a for a in plugin_accounts if a.id == DEFAULT_ACCOUNT_ID), None)
        if default_pa is not None and not default_pa.has_console_auth and default_pa.model_token:
            file_env = merged_account_env(os.environ)
            file_key = _clean_env_value(file_env.get("A6API_API_KEY"))
            if file_key and file_key == default_pa.model_token:
                env_accounts = _load_env_accounts(file_env)

    merged: list[A6ApiAccount] = list(env_accounts)
    idx_by_id = {a.id: i for i, a in enumerate(merged)}
    known_tokens = {a.model_token for a in merged if a.model_token}

    fallback_tok = default_token_name(source)
    for pa in plugin_accounts:
        if pa.id in idx_by_id:
            pos = idx_by_id[pa.id]
            combined = _merge_same_id_account(pa, merged[pos], fallback_token_name=fallback_tok)
            merged[pos] = combined
            if combined.model_token:
                known_tokens.add(combined.model_token)
            continue
        if pa.model_token and pa.model_token in known_tokens:
            continue
        idx_by_id[pa.id] = len(merged)
        merged.append(pa)
        if pa.model_token:
            known_tokens.add(pa.model_token)

    return tuple(merged)


def default_state_path(env: Mapping[str, str] | None = None) -> Path:
    """计算共享运行态文件路径。

    优先级：`MAGPIE_A6API_ACCOUNTS_STATE_FILE` > `MAGPIE_BILLING_STATE_DIR/a6api-accounts-state.json`
    > `BILLING_GUARD_STATE_DIR/a6api-accounts-state.json`
    > `MAGPIE_STATE_DIR/billing-guard/a6api-accounts-state.json`
    > `~/.local/share/magpie/billing-guard/a6api-accounts-state.json`。
    """
    from ._compat import env_get, resolve_state_path

    source = os.environ if env is None else env
    explicit = env_get("MAGPIE_A6API_ACCOUNTS_STATE_FILE", "DOTAI_A6API_ACCOUNTS_STATE_FILE", env=source)
    if explicit:
        return Path(explicit).expanduser()
    state_dir = env_get(
        "MAGPIE_BILLING_STATE_DIR",
        "DOTAI_BILLING_STATE_DIR",
        "BILLING_GUARD_STATE_DIR",
        env=source,
    )
    if state_dir:
        return Path(state_dir).expanduser() / STATE_FILENAME
    magpie_state = env_get("MAGPIE_STATE_DIR", "DOTAI_STATE_DIR", env=source)
    if magpie_state:
        return Path(magpie_state).expanduser() / "billing-guard" / STATE_FILENAME
    return resolve_state_path("billing-guard", STATE_FILENAME, env=source)


default_state_file = default_state_path


def _empty_state() -> dict:
    return {
        "schema_version": SCHEMA_VERSION,
        "active_account": None,
        "accounts": {},
        "last_failover": None,
        "updated_at": None,
    }


def _resolve_state_path(
    state_file: str | Path | None = None,
    env: Mapping[str, str] | None = None,
) -> Path:
    if state_file is not None:
        return Path(state_file).expanduser()
    return default_state_file(env)


def load_account_state(
    state_file: str | Path | None = None,
    *,
    env: Mapping[str, str] | None = None,
) -> dict:
    """读取运行态 JSON；缺失或损坏时回落干净空状态（绝不抛异常阻断选路）。"""
    path = _resolve_state_path(state_file, env)
    try:
        raw = json.loads(path.read_text(encoding="utf-8"))
    except (OSError, ValueError):
        return _empty_state()
    if not isinstance(raw, dict):
        return _empty_state()
    accounts_map = raw.get("accounts")
    if not isinstance(accounts_map, dict):
        accounts_map = {}
    cleaned_accounts: dict[str, dict] = {}
    for k, v in accounts_map.items():
        if isinstance(k, str) and isinstance(v, dict):
            cleaned_accounts[normalize_account_id(k)] = dict(v)
    active = raw.get("active_account")
    active_norm = normalize_account_id(active) if isinstance(active, str) and active.strip() else None
    last_failover = raw.get("last_failover")
    if not isinstance(last_failover, dict):
        last_failover = None
    updated_at = raw.get("updated_at")
    if not isinstance(updated_at, str):
        updated_at = None
    return {
        "schema_version": SCHEMA_VERSION,
        "active_account": active_norm,
        "accounts": cleaned_accounts,
        "last_failover": dict(last_failover) if last_failover else None,
        "updated_at": updated_at,
    }


def save_account_state(
    state: dict,
    state_file: str | Path | None = None,
    *,
    env: Mapping[str, str] | None = None,
) -> Path:
    """原子落盘运行态文件（`mkstemp` + `fsync` + `os.replace` + `chmod 0o600`）。"""
    path = _resolve_state_path(state_file, env)
    path.parent.mkdir(parents=True, exist_ok=True)
    doc = {
        "schema_version": SCHEMA_VERSION,
        "active_account": state.get("active_account"),
        "accounts": state.get("accounts") if isinstance(state.get("accounts"), dict) else {},
        "last_failover": state.get("last_failover"),
        "updated_at": state.get("updated_at"),
    }
    payload = json.dumps(doc, ensure_ascii=False, indent=2, sort_keys=False) + "\n"
    fd, tmp_name = tempfile.mkstemp(
        prefix=f".{path.name}.", suffix=".tmp", dir=str(path.parent)
    )
    try:
        with os.fdopen(fd, "w", encoding="utf-8") as fh:
            fh.write(payload)
            fh.flush()
            os.fsync(fh.fileno())
        os.replace(tmp_name, path)
    except BaseException:
        try:
            os.unlink(tmp_name)
        except OSError:
            pass
        raise
    try:
        path.chmod(0o600)
    except OSError:
        pass
    return path


def _acquire_plugin_auth_lock(path: Path):
    """跨进程独占文件锁（`<plugin-auth>.lock`），与 aigateway setup/hydrate 共用同一锁路径。"""
    import contextlib

    @contextlib.contextmanager
    def _cm():
        lock_path = path.parent / f"{path.name}.lock"
        if not path.parent.exists():
            yield
            return
        try:
            import fcntl
        except ImportError:
            yield
            return
        with lock_path.open("a+", encoding="utf-8") as fh:
            try:
                os.chmod(lock_path, 0o600)
            except OSError:
                pass
            fcntl.flock(fh.fileno(), fcntl.LOCK_EX)
            try:
                yield
            finally:
                fcntl.flock(fh.fileno(), fcntl.LOCK_UN)

    return _cm()


def rotate_bare_auth_slot(
    account: A6ApiAccount,
    *,
    env: Mapping[str, str] | None = None,
    plugin_auth_path: str | Path | None = None,
    include_plugin_auth: bool | None = None,
) -> bool:
    """切换后把 Magpie 裸槽 `a6api` 同步到目标账号（网关流量面，持跨进程文件锁序列化）。

    状态文件只切本插件注册表；Magpie 网关按 plugin-auth 裸槽凭据发请求，不轮换
    裸槽时 failover 只切运维面、存量流量仍走旧账号。隔离与 load_accounts 同规则：
    未显式允许读
    plugin-auth 时绝不落盘。首次离开 default 时把原裸槽保留到 `a6api#default`，
    切回时据此还原；裸槽归属由加载器按 console uid 判别。返回是否实际改写。
    """
    source = os.environ if env is None else env
    if include_plugin_auth is False:
        return False
    from ._compat import env_get

    if env_get("MAGPIE_A6API_DISABLE_PLUGIN_AUTH", "DOTAI_A6API_DISABLE_PLUGIN_AUTH", env=source) == "1":
        return False
    if env is not None and plugin_auth_path is None and include_plugin_auth is not True:
        return False
    path = (
        Path(plugin_auth_path).expanduser()
        if plugin_auth_path is not None
        else default_plugin_auth_path(source)
    )
    with _acquire_plugin_auth_lock(path):
        return _rotate_bare_auth_slot_locked(account, path)


def _rotate_bare_auth_slot_locked(account: A6ApiAccount, path: Path) -> bool:
    try:
        doc = json.loads(path.read_text(encoding="utf-8"))
    except (OSError, ValueError):
        return False
    if not isinstance(doc, dict) or not isinstance(doc.get("a6api"), dict):
        return False
    bare = doc["a6api"]
    target_id = normalize_account_id(account.id)
    preserved = False
    if target_id == DEFAULT_ACCOUNT_ID:
        src = next(
            (
                v
                for k, v in doc.items()
                if isinstance(k, str)
                and k.startswith("a6api#")
                and isinstance(v, dict)
                and normalize_account_id(k[len("a6api#"):]) == DEFAULT_ACCOUNT_ID
            ),
            None,
        )
        if isinstance(src, dict):
            src_tok = (
                _clean_plugin_auth_value(src.get("key"))
                or _clean_plugin_auth_value(src.get("access"))
                or _clean_plugin_auth_value(src.get("modelKey"))
                or _clean_plugin_auth_value(src.get("modelToken"))
            )
            if not src_tok:
                return False
            src_uid = _parse_plugin_console_auth(src)[1]
            if account.console_uid and src_uid and src_uid != account.console_uid:
                return False
            if (
                not (account.console_uid and src_uid)
                and account.model_token
                and src_tok != account.model_token
            ):
                return False
            new_bare = copy.deepcopy(src)
        else:
            # 无 a6api#default 备份槽时，必须正向验证裸槽确实属于目标 default（且不撞任何其他具名子槽），
            # 防止其他账号的具名槽缺 uid 或未登记手工槽被误判为已是 default 或被无备份覆盖。
            bare_uid = _parse_plugin_console_auth(bare)[1]
            other_named_uids = {
                _parse_plugin_console_auth(v)[1]
                for k, v in doc.items()
                if isinstance(k, str)
                and k.startswith("a6api#")
                and isinstance(v, dict)
                and normalize_account_id(k[len("a6api#"):]) != DEFAULT_ACCOUNT_ID
            } - {""}
            bare_key = (
                _clean_plugin_auth_value(bare.get("key"))
                or _clean_plugin_auth_value(bare.get("access"))
                or _clean_plugin_auth_value(bare.get("modelKey"))
                or _clean_plugin_auth_value(bare.get("modelToken"))
            )
            other_named_keys = {
                (
                    _clean_plugin_auth_value(v.get("key"))
                    or _clean_plugin_auth_value(v.get("access"))
                    or _clean_plugin_auth_value(v.get("modelKey"))
                    or _clean_plugin_auth_value(v.get("modelToken"))
                )
                for k, v in doc.items()
                if isinstance(k, str)
                and k.startswith("a6api#")
                and isinstance(v, dict)
                and normalize_account_id(k[len("a6api#"):]) != DEFAULT_ACCOUNT_ID
            } - {""}
            clashes_other = (bool(bare_uid) and bare_uid in other_named_uids) or (
                bool(bare_key) and bare_key in other_named_keys
            )
            matches_target = False
            if account.console_uid and bare_uid:
                matches_target = bare_uid == account.console_uid
            elif account.model_token and bare_key:
                matches_target = bare_key == account.model_token
            if not clashes_other and matches_target and bool(bare_key):
                new_bare = copy.deepcopy(bare)
            elif account.model_token:
                # 仅当裸槽为空，或裸槽的全部真实凭据字段（含 model token / access / refresh / consoleKey / uid）
                # 均完整保存在某个具名 a6api#* 槽时才允许重建覆盖，防止覆盖裸槽独有的新 key 或 refresh token。
                bare_ck = _parse_plugin_console_auth(bare)[0]
                bare_refresh = _clean_plugin_auth_value(bare.get("refresh"))
                bare_access = _clean_plugin_auth_value(bare.get("access"))
                backed_up_in_named = False
                for k, v in doc.items():
                    if not (isinstance(k, str) and k.startswith("a6api#") and isinstance(v, dict)):
                        continue
                    slot_key = (
                        _clean_plugin_auth_value(v.get("key"))
                        or _clean_plugin_auth_value(v.get("access"))
                        or _clean_plugin_auth_value(v.get("modelKey"))
                        or _clean_plugin_auth_value(v.get("modelToken"))
                    )
                    slot_ck, slot_uid = _parse_plugin_console_auth(v)
                    slot_refresh = _clean_plugin_auth_value(v.get("refresh"))
                    slot_access = _clean_plugin_auth_value(v.get("access"))
                    key_ok = (not bare_key) or (slot_key == bare_key)
                    uid_ok = (not bare_uid) or (slot_uid == bare_uid)
                    ck_ok = (not bare_ck) or (slot_ck == bare_ck)
                    refresh_ok = (not bare_refresh) or (slot_refresh == bare_refresh)
                    access_ok = (not bare_access) or (slot_access == bare_access)
                    if (
                        key_ok
                        and uid_ok
                        and ck_ok
                        and refresh_ok
                        and access_ok
                        and (bare_key or bare_uid or bare_ck or bare_refresh or bare_access)
                    ):
                        backed_up_in_named = True
                        break
                bare_has_unbacked_creds = (
                    bool(bare_uid or bare_key or bare_ck or bare_refresh or bare_access)
                    and not backed_up_in_named
                )
                if bare_has_unbacked_creds:
                    return False
                new_bare = {
                    k: v
                    for k, v in {
                        "type": "api",
                        "accountId": account.label,
                        "key": account.model_token,
                        "access": account.model_token,
                        "consoleKey": account.console_api_key,
                        "consoleUid": account.console_uid,
                    }.items()
                    if v
                }
            else:
                return False
    else:
        src = next(
            (
                v
                for k, v in doc.items()
                if isinstance(k, str)
                and k.startswith("a6api#")
                and isinstance(v, dict)
                and normalize_account_id(k[len("a6api#"):]) == target_id
            ),
            None,
        )
        if isinstance(src, dict):
            new_bare = copy.deepcopy(src)
        elif account.model_token or account.console_api_key:
            new_bare = {
                k: v
                for k, v in {
                    "type": "api",
                    "accountId": account.label,
                    "key": account.model_token,
                    "access": account.model_token,
                    "consoleKey": account.console_api_key,
                    "consoleUid": account.console_uid,
                }.items()
                if v
            }
        else:
            return False
        if not isinstance(doc.get("a6api#default"), dict):
            bare_uid = _parse_plugin_console_auth(bare)[1]
            named_uids = {
                _parse_plugin_console_auth(v)[1]
                for k, v in doc.items()
                if isinstance(k, str) and k.startswith("a6api#") and isinstance(v, dict)
            }
            bare_key = _clean_env_value(str(bare.get("key") or bare.get("access") or ""))
            new_key = _clean_env_value(str(new_bare.get("key") or new_bare.get("access") or ""))
            should_preserve = (bool(bare_uid) and bare_uid not in named_uids) or (
                not bare_uid and bool(bare_key) and bare_key != new_key
            )
            if should_preserve:
                doc["a6api#default"] = copy.deepcopy(bare)
                preserved = True
    # 网关 loader 账号池按槽位 disabled 摘流：切换后只保留目标账号启用，
    # 其余 a6api#* 槽位 disabled（状态机晋升时轮换会重新启用新目标）。
    # 切回 default 时裸槽已还原为 default，同步移除冗余备份槽 `a6api#default` 防止 UI 出现重复卡片。
    changed = preserved
    drop_default_backup: list[str] = []
    for k, v in doc.items():
        if isinstance(k, str) and k.startswith("a6api#") and isinstance(v, dict):
            slot_norm = normalize_account_id(k[len("a6api#"):])
            if target_id == DEFAULT_ACCOUNT_ID and slot_norm == DEFAULT_ACCOUNT_ID:
                drop_default_backup.append(k)
                changed = True
            elif slot_norm == target_id:
                if "disabled" in v:
                    del v["disabled"]
                    changed = True
            elif v.get("disabled") is not True:
                v["disabled"] = True
                changed = True
    for k in drop_default_backup:
        doc.pop(k, None)
    new_bare.pop("disabled", None)
    if not changed and doc.get("a6api") == new_bare:
        # 裸槽已指向目标（无需改写）= 凭据面已同步，按成功返回：
        # 调用方把 False 视为轮换失败并回滚切换（Round3 红队 P1-3）。
        return True
    doc["a6api"] = new_bare
    payload = json.dumps(doc, ensure_ascii=False, indent=2, sort_keys=True) + "\n"
    fd, tmp_name = tempfile.mkstemp(prefix=f".{path.name}.", suffix=".tmp", dir=str(path.parent))
    try:
        with os.fdopen(fd, "w", encoding="utf-8") as fh:
            fh.write(payload)
            fh.flush()
            os.fsync(fh.fileno())
        os.replace(tmp_name, path)
    except BaseException:
        try:
            os.unlink(tmp_name)
        except OSError:
            pass
        raise
    try:
        path.chmod(0o600)
    except OSError:
        pass
    return True


def is_in_cooldown(state: Mapping[str, object], account_id: str, now: float) -> bool:
    """账号当前是否处于冷却期（status ∈ {exhausted, auth_failed} 且 cooldown_until > now）。"""
    accounts_map = state.get("accounts")
    if not isinstance(accounts_map, Mapping):
        return False
    entry = accounts_map.get(normalize_account_id(account_id))
    if not isinstance(entry, Mapping):
        return False
    if entry.get("status") not in COOLDOWN_STATUSES:
        return False
    until = entry.get("cooldown_until")
    if isinstance(until, (int, float)) and not isinstance(until, bool):
        return float(until) > float(now)
    return False


def _is_balance_depleted(state: Mapping[str, object], account_id: str) -> bool:
    """判断账号是否已知欠费/余额耗尽（fact-first：有 last_balance_usd 时优先以 < $0.01 为准）。"""
    accounts_map = state.get("accounts")
    if not isinstance(accounts_map, Mapping):
        return False
    entry = accounts_map.get(normalize_account_id(account_id))
    if not isinstance(entry, Mapping):
        return False
    bal = entry.get("last_balance_usd")
    if isinstance(bal, (int, float)) and not isinstance(bal, bool):
        return float(bal) < LOW_BALANCE_USD
    status = entry.get("status")
    reason = entry.get("reason")
    if isinstance(status, str) and status not in ("", "healthy"):
        if reason in ("http_402_balance", "http_403_balance"):
            return True
        if reason == "http_403_prededuct" and int(entry.get("fail_count") or 0) >= 2:
            return True
    return False


def _is_hard_cooldown(state: Mapping[str, object], account_id: str) -> bool:
    if _is_balance_depleted(state, account_id):
        return True
    accounts_map = state.get("accounts")
    if not isinstance(accounts_map, Mapping):
        return False
    entry = accounts_map.get(normalize_account_id(account_id))
    if not isinstance(entry, Mapping):
        return False
    return entry.get("reason") in _HARD_COOLDOWN_REASONS


def _env_account_disabled(source: Mapping[str, str], account_id: str) -> bool:
    """ENV 侧是否显式禁用该账号（`A6API_ACCOUNT_<ID>_DISABLED`，与 `_load_env_accounts`
    同一取值规则）。单看此变量而非合并后的 `enabled`：合并结果还混入 plugin-auth
    槽位 `disabled`，而后者多为 `rotate_bare_auth_slot` 切换后给非目标槽位打的
    摘流标记，并非运维禁用意图（切回/晋升时轮换会重新启用目标）。"""
    prefix = account_env_prefix(normalize_account_id(account_id))
    return _clean_env_value(source.get(f"{prefix}DISABLED")).lower() in (
        "1",
        "true",
        "yes",
    )


def _override_slot_disabled(
    accounts: tuple[A6ApiAccount, ...],
    source: Mapping[str, str],
    *,
    only_id: str | None = None,
) -> tuple[A6ApiAccount, ...]:
    """在本地构造有效账号集时把「仅 plugin 槽位 disabled」的账号视为 enabled。

    仅供显式切换（`only_id` 定向）与故障晋升（全集）使用，不改变 `load_accounts` /
    `_resolve_from_state` 的通用语义：ENV 本身禁用的仍保持禁用，ENV 无此账号
    变量（absent）按未禁用对待。纯 ENV 模式下为恒等变换（disabled 必来自 ENV），
    故不会改变 env 模式行为。
    """
    out: list[A6ApiAccount] = []
    for a in accounts:
        if (
            not a.enabled
            and (only_id is None or a.id == only_id)
            and not _env_account_disabled(source, a.id)
        ):
            out.append(replace(a, enabled=True))
        else:
            out.append(a)
    return tuple(out)


def _eligible_accounts(accounts: tuple[A6ApiAccount, ...]) -> list[A6ApiAccount]:
    """候选账号集：优先 enabled + has_model_token；均无 model_token 时回落 enabled + has_console_auth。"""
    model_ready = [a for a in accounts if a.enabled and a.has_model_token]
    if model_ready:
        return model_ready
    return [a for a in accounts if a.enabled and a.has_console_auth]


def _standby_ids(
    eligible: list[A6ApiAccount],
    chosen_id: str | None,
    state: Mapping[str, object],
    now: float,
) -> tuple[str, ...]:
    return tuple(
        a.id
        for a in eligible
        if a.id != chosen_id and not is_in_cooldown(state, a.id, now)
    )


def _cooldown_until_of(state: Mapping[str, object], account_id: str) -> float:
    accounts_map = state.get("accounts")
    if not isinstance(accounts_map, Mapping):
        return float("inf")
    entry = accounts_map.get(normalize_account_id(account_id))
    if not isinstance(entry, Mapping):
        return float("inf")
    until = entry.get("cooldown_until")
    if isinstance(until, (int, float)) and not isinstance(until, bool):
        return float(until)
    return float("inf")


def _resolve_from_state(
    accounts: tuple[A6ApiAccount, ...],
    state: Mapping[str, object],
    *,
    env_active: str,
    now_ts: float,
    state_path: Path,
    requested_account: str | None = None,
) -> ActiveAccountResolution:
    by_id = {a.id: a for a in accounts}
    eligible = _eligible_accounts(accounts)
    eligible_by_id = {a.id: a for a in eligible}

    # 1. Explicit CLI --account (even if in cooldown)
    req_norm = normalize_account_id(requested_account)
    if req_norm:
        if req_norm not in by_id:
            configured = ", ".join(a.id for a in accounts)
            raise LookupError(
                f"未知 A6API 账号: {req_norm!r}（已配置: {configured or '无'}）"
            )
        chosen = by_id[req_norm]
        all_ex = bool(eligible) and all(
            is_in_cooldown(state, a.id, now_ts) for a in eligible
        )
        return ActiveAccountResolution(
            account=chosen,
            all_accounts=accounts,
            reason="requested_account",
            all_exhausted=all_ex,
            standby_accounts=_standby_ids(eligible, chosen.id, state, now_ts),
            state_path=state_path,
        )

    # 2. A6API_ACTIVE_ACCOUNT env override (if exists, enabled, and not in cooldown)
    if env_active:
        cand = by_id.get(env_active)
        if cand is not None and cand.enabled and not is_in_cooldown(state, cand.id, now_ts):
            return ActiveAccountResolution(
                account=cand,
                all_accounts=accounts,
                reason="env_active_account",
                all_exhausted=False,
                standby_accounts=_standby_ids(eligible, cand.id, state, now_ts),
                state_path=state_path,
            )

    if not eligible:
        return ActiveAccountResolution(
            account=None,
            all_accounts=accounts,
            reason="no_eligible_accounts",
            all_exhausted=False,
            standby_accounts=(),
            state_path=state_path,
        )

    # 3. Sticky state["active_account"] if eligible, not in cooldown, and not depleted when a funded candidate exists
    raw_state_active = state.get("active_account")
    state_active = (
        normalize_account_id(raw_state_active)
        if isinstance(raw_state_active, str)
        else ""
    )
    has_healthy_non_depleted = any(
        not is_in_cooldown(state, a.id, now_ts)
        and not _is_balance_depleted(state, a.id)
        for a in eligible
    )
    if (
        state_active
        and state_active in eligible_by_id
        and not is_in_cooldown(state, state_active, now_ts)
        and (not _is_balance_depleted(state, state_active) or not has_healthy_non_depleted)
    ):
        chosen = eligible_by_id[state_active]
        return ActiveAccountResolution(
            account=chosen,
            all_accounts=accounts,
            reason="state_sticky",
            all_exhausted=False,
            standby_accounts=_standby_ids(eligible, chosen.id, state, now_ts),
            state_path=state_path,
        )

    # 4. First eligible account in A6API_ACCOUNTS order not in cooldown (prefer non-depleted first)
    for cand in eligible:
        if not is_in_cooldown(state, cand.id, now_ts) and not _is_balance_depleted(
            state, cand.id
        ):
            reason = (
                "failover_healthy"
                if state_active and state_active != cand.id
                else "priority_first"
            )
            return ActiveAccountResolution(
                account=cand,
                all_accounts=accounts,
                reason=reason,
                all_exhausted=False,
                standby_accounts=_standby_ids(eligible, cand.id, state, now_ts),
                state_path=state_path,
            )
    for cand in eligible:
        if not is_in_cooldown(state, cand.id, now_ts):
            reason = (
                "failover_healthy"
                if state_active and state_active != cand.id
                else "priority_first"
            )
            return ActiveAccountResolution(
                account=cand,
                all_accounts=accounts,
                reason=reason,
                all_exhausted=False,
                standby_accounts=_standby_ids(eligible, cand.id, state, now_ts),
                state_path=state_path,
            )

    # 5. All eligible accounts are in cooldown -> fail-safe pick recoverable (non-depleted, non-hard-auth) earliest cooldown_until first
    recoverable = [a for a in eligible if not _is_hard_cooldown(state, a.id)]
    pool = recoverable if recoverable else eligible
    chosen = min(pool, key=lambda a: _cooldown_until_of(state, a.id))
    return ActiveAccountResolution(
        account=chosen,
        all_accounts=accounts,
        reason="all_accounts_in_cooldown",
        all_exhausted=True,
        standby_accounts=(),
        state_path=state_path,
    )


def resolve_active_account(
    env: Mapping[str, str] | None = None,
    state_file: str | Path | None = None,
    now: float | None = None,
    requested_account: str | None = None,
    *,
    plugin_auth_path: str | Path | None = None,
    include_plugin_auth: bool | None = None,
) -> ActiveAccountResolution:
    """按 fail-safe 优先级解析当前活跃 A6API 账号。"""
    source = os.environ if env is None else env
    now_ts = time.time() if now is None else float(now)
    path = _resolve_state_path(state_file, source)
    accounts = load_accounts(
        env,
        plugin_auth_path=plugin_auth_path,
        include_plugin_auth=include_plugin_auth,
    )
    # 轮换会把非活跃槽位打 disabled=True 供 Magpie loader 摘流；只读解析与 failover
    # 仍须看见这些备选账号（仅 ENV 显式 DISABLED=1 的才真正禁用）。
    effective_accounts = _override_slot_disabled(accounts, source)
    state = load_account_state(path)
    env_active = normalize_account_id(_clean_env_value(source.get("A6API_ACTIVE_ACCOUNT")))
    return _resolve_from_state(
        effective_accounts,
        state,
        env_active=env_active,
        now_ts=now_ts,
        state_path=path,
        requested_account=requested_account,
    )


def switch_active_account(
    account_id: str,
    *,
    env: Mapping[str, str] | None = None,
    state_file: str | Path | None = None,
    now: float | None = None,
    reason: str = "manual_switch",
    plugin_auth_path: str | Path | None = None,
    include_plugin_auth: bool | None = None,
) -> ActiveAccountResolution:
    """显式切换活跃账号并原子写回状态文件。"""
    source = os.environ if env is None else env
    now_ts = time.time() if now is None else float(now)
    aid = normalize_account_id(account_id)
    accounts = load_accounts(
        env,
        plugin_auth_path=plugin_auth_path,
        include_plugin_auth=include_plugin_auth,
    )
    by_id = {a.id: a for a in accounts}
    if aid not in by_id:
        configured = ", ".join(a.id for a in accounts)
        raise LookupError(f"未知 A6API 账号: {aid!r}（已配置: {configured or '无'}）")
    if not by_id[aid].enabled and _env_account_disabled(source, aid):
        raise ValueError(f"A6API 账号 {aid!r} 已被禁用（DISABLED），无法切换")
    # 显式切换覆盖轮换留下的 plugin 槽位 disabled（ENV 未禁用或 ENV 无此账号时）：
    # effective 仅供本次 rotate 与最终解析，load_accounts 通用语义不变。
    effective_accounts = _override_slot_disabled(accounts, source, only_id=aid)
    effective_by_id = {a.id: a for a in effective_accounts}

    path = _resolve_state_path(state_file, source)
    iso_now = _iso_utc(now_ts)
    with _STATE_LOCK:
        state = load_account_state(path)
        prev_state = copy.deepcopy(state)
        prev = state.get("active_account")
        state["active_account"] = aid
        acct_entry = dict((state.get("accounts") or {}).get(aid) or {})
        if acct_entry.get("status") in COOLDOWN_STATUSES:
            acct_entry.update(
                {
                    "status": "healthy",
                    "reason": str(reason),
                    "cooldown_until": 0,
                    "fail_count": 0,
                }
            )
            state.setdefault("accounts", {})[aid] = acct_entry
        if prev and prev != aid:
            state["last_failover"] = {
                "from": prev,
                "to": aid,
                "reason": str(reason),
                "at": iso_now,
            }
        state["updated_at"] = iso_now
        save_account_state(state, path)
        try:
            rotated = rotate_bare_auth_slot(
                effective_by_id[aid], env=env, plugin_auth_path=plugin_auth_path,
                include_plugin_auth=include_plugin_auth,
            )
        except Exception:
            if include_plugin_auth is not False:
                save_account_state(prev_state, path)
            raise
        if include_plugin_auth is not False and not rotated:
            # 凭据面未同步（plugin-auth 缺失/坏档/无源槽）：完整回滚状态面并 fail-loud，
            # 防止状态显示已切换而网关流量仍走旧账号。
            save_account_state(prev_state, path)
            raise RuntimeError(
                "A6API 账号切换已回滚：plugin-auth 裸槽轮换失败（凭据文件缺失/不可读或无目标槽源）"
            )

    env_active = normalize_account_id(_clean_env_value(source.get("A6API_ACTIVE_ACCOUNT")))
    return _resolve_from_state(
        effective_accounts,
        state,
        env_active=env_active,
        now_ts=now_ts,
        state_path=path,
    )


def record_account_failure(
    account_id: str,
    *,
    reason: str,
    status: str = "exhausted",
    cooldown_s: float = DEFAULT_COOLDOWN_S,
    env: Mapping[str, str] | None = None,
    state_file: str | Path | None = None,
    now: float | None = None,
    plugin_auth_path: str | Path | None = None,
    include_plugin_auth: bool | None = None,
) -> ActiveAccountResolution:
    """记录账号故障进入冷却期，并自动晋升下一个健康备选账号。"""
    source = os.environ if env is None else env
    now_ts = time.time() if now is None else float(now)
    aid = normalize_account_id(account_id)
    if not aid:
        raise ValueError("account_id 不能为空")
    if status not in COOLDOWN_STATUSES:
        raise ValueError(
            f"非法故障状态 {status!r}（仅支持: {', '.join(sorted(COOLDOWN_STATUSES))}）"
        )
    accounts = load_accounts(
        env,
        plugin_auth_path=plugin_auth_path,
        include_plugin_auth=include_plugin_auth,
    )
    # 晋升专用有效账号集：plugin 模式下轮换把非活跃槽位 disabled，_eligible_accounts
    # 只剩当前账号，故障后会 fail-safe 选回故障账号而非备选。把仅槽位 disabled
    # （ENV 未禁用/无 ENV 账号）的备选视为 enabled 供本函数选晋升（rotate 会重新
    # 启用被晋升槽位）；不改 _resolve_from_state，ENV 模式下此变换恒等、语义不变。
    effective_accounts = _override_slot_disabled(accounts, source)
    path = _resolve_state_path(state_file, source)
    iso_now = _iso_utc(now_ts)
    cooldown_until = int(now_ts + max(0.0, float(cooldown_s)))

    with _STATE_LOCK:
        state = load_account_state(path)
        prev_active = state.get("active_account")
        prev_failover = copy.deepcopy(state.get("last_failover"))
        prev_entry = dict((state.get("accounts") or {}).get(aid) or {})
        fail_count = int(prev_entry.get("fail_count") or 0) + 1
        entry = {
            **prev_entry,
            "status": status,
            "reason": str(reason),
            "cooldown_until": cooldown_until,
            "fail_count": fail_count,
            "last_error_at": iso_now,
            "last_ok_at": prev_entry.get("last_ok_at"),
        }
        if "last_balance_usd" not in entry:
            entry["last_balance_usd"] = prev_entry.get("last_balance_usd")
        state.setdefault("accounts", {})[aid] = entry

        # 自动选择下一个健康备选账号（若全部冷却则 fail-safe 选最早解冻者）
        env_active = normalize_account_id(
            _clean_env_value(source.get("A6API_ACTIVE_ACCOUNT"))
        )
        next_res = _resolve_from_state(
            effective_accounts,
            state,
            env_active=env_active,
            now_ts=now_ts,
            state_path=path,
        )
        if next_res.account is not None:
            new_active = next_res.account.id
            state["active_account"] = new_active
            if new_active != aid:
                state["last_failover"] = {
                    "from": aid,
                    "to": new_active,
                    "reason": str(reason),
                    "at": iso_now,
                }
        state["updated_at"] = iso_now
        save_account_state(state, path)
        if next_res.account is not None and next_res.account.id != aid:
            def _rollback_failover() -> None:
                if prev_active is not None:
                    state["active_account"] = prev_active
                else:
                    state["active_account"] = aid
                if prev_failover is not None:
                    state["last_failover"] = prev_failover
                else:
                    state.pop("last_failover", None)
                state["updated_at"] = iso_now
                save_account_state(state, path)

            try:
                rotated = rotate_bare_auth_slot(
                    next_res.account, env=env, plugin_auth_path=plugin_auth_path,
                    include_plugin_auth=include_plugin_auth,
                )
            except Exception:
                if include_plugin_auth is not False:
                    _rollback_failover()
                raise
            if include_plugin_auth is not False and not rotated:
                # 凭据面未同步：回滚 failover 状态面并 fail-loud。
                _rollback_failover()
                raise RuntimeError(
                    "A6API 自动 failover 已回滚：plugin-auth 裸槽轮换失败（凭据文件缺失/不可读或无目标槽源）"
                )

    return _resolve_from_state(
        effective_accounts,
        state,
        env_active=env_active,
        now_ts=now_ts,
        state_path=path,
    )


def mark_account_healthy(
    account_id: str,
    *,
    balance_usd: float | None = None,
    state_file: str | Path | None = None,
    now: float | None = None,
) -> dict:
    """标记账号健康、清除冷却并可选刷新最近余额。"""
    aid = normalize_account_id(account_id)
    if not aid:
        raise ValueError("account_id 不能为空")
    now_ts = time.time() if now is None else float(now)
    iso_now = _iso_utc(now_ts)
    path = _resolve_state_path(state_file)
    with _STATE_LOCK:
        state = load_account_state(path)
        prev_entry = dict((state.get("accounts") or {}).get(aid) or {})
        entry = {
            **prev_entry,
            "status": "healthy",
            "reason": "",
            "cooldown_until": 0,
            "fail_count": 0,
            "last_ok_at": iso_now,
        }
        if balance_usd is not None:
            entry["last_balance_usd"] = round(float(balance_usd), 6)
        elif "last_balance_usd" not in entry:
            entry["last_balance_usd"] = None
        state.setdefault("accounts", {})[aid] = entry
        state["updated_at"] = iso_now
        save_account_state(state, path)
    return state


def update_account_balance(
    account_id: str,
    balance_usd: float,
    *,
    state_file: str | Path | None = None,
    now: float | None = None,
) -> dict:
    """刷新指定账号的最近余额读数（不改动 status/cooldown_until/fail_count）。"""
    aid = normalize_account_id(account_id)
    if not aid:
        raise ValueError("account_id 不能为空")
    now_ts = time.time() if now is None else float(now)
    iso_now = _iso_utc(now_ts)
    path = _resolve_state_path(state_file)
    with _STATE_LOCK:
        state = load_account_state(path)
        prev_entry = dict((state.get("accounts") or {}).get(aid) or {})
        prev_entry["last_balance_usd"] = round(float(balance_usd), 6)
        state.setdefault("accounts", {})[aid] = prev_entry
        state["updated_at"] = iso_now
        save_account_state(state, path)
    return state


def reset_account(
    account_id: str,
    *,
    state_file: str | Path | None = None,
    now: float | None = None,
) -> dict:
    """手工重置账号故障与冷却状态。"""
    aid = normalize_account_id(account_id)
    if not aid:
        raise ValueError("account_id 不能为空")
    now_ts = time.time() if now is None else float(now)
    iso_now = _iso_utc(now_ts)
    path = _resolve_state_path(state_file)
    with _STATE_LOCK:
        state = load_account_state(path)
        prev_entry = dict((state.get("accounts") or {}).get(aid) or {})
        state.setdefault("accounts", {})[aid] = {
            "status": "healthy",
            "reason": "manual_reset",
            "cooldown_until": 0,
            "fail_count": 0,
            "last_error_at": None,
            "last_ok_at": prev_entry.get("last_ok_at"),
            "last_balance_usd": prev_entry.get("last_balance_usd"),
        }
        state["updated_at"] = iso_now
        save_account_state(state, path)
    return state


def _parse_shell_rhs(rhs: str) -> str:
    """只读解析 shell 赋值右侧字面值（不执行 shell，不展开命令替换）。"""
    val = rhs.strip()
    if not val:
        return ""
    if val[0] == "'":
        end = val.find("'", 1)
        return val[1:end] if end != -1 else val[1:]
    if val[0] == '"':
        chars: list[str] = []
        escaped = False
        for ch in val[1:]:
            if escaped:
                chars.append(ch)
                escaped = False
            elif ch == "\\":
                escaped = True
            elif ch == '"':
                break
            else:
                chars.append(ch)
        return "".join(chars)
    # 未加引号：剥离空白后的行内注释
    for idx, ch in enumerate(val):
        if ch == "#" and (idx == 0 or val[idx - 1].isspace()):
            val = val[:idx]
            break
    return val.strip()


def read_common_sh_assignments(
    common_sh_path: str | Path,
    *,
    prefixes: tuple[str, ...] = (
        "A6API_",
        "MAGPIE_A6API_",
        "DOTAI_A6API_",
        "MAGPIE_BILLING_STATE_DIR",
        "DOTAI_BILLING_STATE_DIR",
        "BILLING_GUARD_STATE_DIR",
        "MAGPIE_STATE_DIR",
        "DOTAI_STATE_DIR",
    ),
) -> dict[str, str]:
    """安全只读解析 env 文件 / `common.sh` 中的简单赋值行（绝不 exec shell）。"""
    path = Path(common_sh_path)
    if not path.is_file():
        return {}
    values: dict[str, str] = {}
    try:
        text = path.read_text(encoding="utf-8")
    except OSError:
        return {}
    for raw_line in text.splitlines():
        line = raw_line.strip()
        if not line or line.startswith("#"):
            continue
        match = _ASSIGNMENT_RE.match(line)
        if not match:
            continue
        key, rhs = match.group(1), match.group(2)
        if prefixes and not any(key == p or key.startswith(p) for p in prefixes):
            continue
        values[key] = _parse_shell_rhs(rhs)
    return values


def _default_repo_common_sh(env: Mapping[str, str]) -> Path | None:
    """可选探测 `<repo_root>/profiles/common/common.sh`；独立模式下不存在返回 None。"""
    try:
        from . import find_optional_repo_root
    except ImportError:
        return None
    repo_root = find_optional_repo_root(env=env)
    if repo_root is None:
        return None
    cand = repo_root / "profiles" / "common" / "common.sh"
    return cand if cand.is_file() else None


def merged_account_env(
    env: Mapping[str, str] | None = None,
    *,
    common_sh_path: str | Path | None | object = _AUTO_ENV_FILE,
) -> dict[str, str]:
    """合并凭据文件（低优先）与 `os.environ`/`env`（高优先）。

    凭据文件优先级：
    1. `MAGPIE_ENV_FILE`（若设置且可读）；
    2. 显式传入的 `common_sh_path`（存在时读取；传 `None` 显式关闭仓库默认文件）；
    3. 未指定时可选回退 `<repo_root>/profiles/common/common.sh`（独立模式下缺失不报错）。
    """
    base_env = dict(os.environ if env is None else env)
    target_file: Path | None = None

    magpie_env_raw = (base_env.get("MAGPIE_ENV_FILE") or "").strip()
    if magpie_env_raw:
        cand = Path(magpie_env_raw).expanduser()
        if cand.is_file() and os.access(cand, os.R_OK):
            target_file = cand

    if target_file is None:
        if common_sh_path is not _AUTO_ENV_FILE and common_sh_path is not None:
            cand = Path(common_sh_path).expanduser()
            if cand.is_file() and os.access(cand, os.R_OK):
                target_file = cand

    if target_file is None:
        return base_env
    parsed = read_common_sh_assignments(target_file)
    merged = dict(parsed)
    merged.update(base_env)
    return merged


__all__ = [
    "A6ApiAccount",
    "ActiveAccountResolution",
    "COOLDOWN_STATUSES",
    "DEFAULT_ACCOUNT_ID",
    "DEFAULT_COOLDOWN_S",
    "DEFAULT_TOKEN_NAME",
    "PLACEHOLDER_MODEL_TOKENS",
    "PLUGIN_AUTH_FILENAME",
    "SCHEMA_VERSION",
    "STATE_FILENAME",
    "account_env_prefix",
    "default_plugin_auth_path",
    "default_state_file",
    "default_state_path",
    "default_token_name",
    "has_multi_account_config",
    "is_in_cooldown",
    "load_account_state",
    "load_accounts",
    "load_magpie_plugin_auth_accounts",
    "mark_account_healthy",
    "mask_secret",
    "merged_account_env",
    "normalize_account_id",
    "parse_account_ids",
    "read_common_sh_assignments",
    "record_account_failure",
    "reset_account",
    "resolve_active_account",
    "save_account_state",
    "switch_active_account",
    "update_account_balance",
]
