"""a6api-router 引擎对可选宿主（如 dotai）的单一解耦桥接层。

设计目标：
- 让 engine/ 与 engine/cli/ 内部彻底摆脱对 `scripts.*` 的静态耦合，可独立发布与运行；
- 运行在 dotai 宿主工作区内时，按需延迟加载宿主模块，保持与宿主测试 `mock.patch` 和
  角色/投影规则 100% 一致；
- 独立运行时自动退回纯标准库 / 独立包实现（PyYAML / stdlib tomllib / osascript 等）。
"""

from __future__ import annotations

import html
import importlib
import json
import os
import subprocess
import sys
try:
    import tomllib
except ModuleNotFoundError:
    try:
        import tomli as tomllib
    except ModuleNotFoundError:
        # Minimal fallback: pip install tomli for full TOML support
        class _TomllibFallback:
            @staticmethod
            def loads(text):
                import re
                result = {}
                section = result
                for line in text.splitlines():
                    line = line.strip()
                    if not line or line.startswith('#'):
                        continue
                    m = re.match(r'^\[([^\]]+)\]$', line)
                    if m:
                        keys = m.group(1).split('.')
                        section = result
                        for k in keys:
                            section = section.setdefault(k.strip('"\''), {})
                        continue
                    m = re.match(r'^([\w.\-]+)\s*=\s*(.+)$', line)
                    if m:
                        key = m.group(1).strip('"\'')
                        val = m.group(2).strip()
                        if '  #' in val:
                            val = val.split('  #')[0].strip()
                        if val.startswith('"') or val.startswith("'"):
                            val = val.strip('"\'')
                        elif val in ('true', 'True'):
                            val = True
                        elif val in ('false', 'False'):
                            val = False
                        else:
                            try:
                                val = int(val)
                            except ValueError:
                                try:
                                    val = float(val)
                                except ValueError:
                                    pass
                        section[key] = val
                return result
            @staticmethod
            def load(fp):
                return _TomllibFallback.loads(fp.read())
        tomllib = _TomllibFallback

import urllib.error
import urllib.request
from pathlib import Path
from types import ModuleType
from typing import Any

DEFAULT_EFFORT_SUFFIXES: frozenset[str] = frozenset(
    {"minimal", "low", "medium", "high", "xhigh", "max"}
)
DEFAULT_ROLES_RELPATH = Path("profiles/omp/roles.yml")


def _try_import(module_name: str) -> ModuleType | None:
    try:
        return importlib.import_module(module_name)
    except ModuleNotFoundError as exc:
        # 仅当顶层或目标模块本身缺失时视为独立模式；传递依赖损坏必须暴露
        if exc.name and (exc.name == module_name or module_name.startswith(f"{exc.name}.")):
            return None
        raise


def get_yaml_compat() -> Any:
    """优先复用宿主 yaml_compat；独立模式退回 PyYAML。"""
    mod = _try_import("scripts.libs.yaml_compat")
    if mod is not None:
        return mod
    import yaml  # type: ignore[import-untyped]

    return yaml


def yaml_safe_load(text: str) -> Any:
    return get_yaml_compat().safe_load(text)


def get_toml_compat() -> Any:
    """优先使用标准库 tomllib（Python 3.11+）。"""
    return tomllib


def get_role_routes() -> ModuleType | None:
    return _try_import("scripts.libs.role_routes")


def get_role_effort_suffixes() -> frozenset[str]:
    mod = get_role_routes()
    if mod is not None and hasattr(mod, "EFFORT_SUFFIXES"):
        return frozenset(mod.EFFORT_SUFFIXES)
    return DEFAULT_EFFORT_SUFFIXES


def get_roles_relpath() -> Path:
    mod = get_role_routes()
    if mod is not None and hasattr(mod, "ROLES_RELPATH"):
        return Path(mod.ROLES_RELPATH)
    return DEFAULT_ROLES_RELPATH


def load_role_routes(repo_root: Path, env_base: str) -> dict[str, Any]:
    mod = get_role_routes()
    if mod is None:
        raise RuntimeError("独立模式缺少宿主 role_routes 模块，无法读取角色绑定")
    return dict(mod.load_role_routes(Path(repo_root), env_base))


def get_role_routes_error_type() -> type[Exception]:
    mod = get_role_routes()
    if mod is not None and hasattr(mod, "RoleRoutesError"):
        return mod.RoleRoutesError
    return RuntimeError


def get_magpie_projection() -> ModuleType | None:
    return _try_import("scripts.libs.magpie_projection")


def get_native_providers() -> ModuleType | None:
    return _try_import("scripts.libs.native_providers")


def get_usage_snapshot() -> ModuleType | None:
    return _try_import("scripts.libs.usage_snapshot")


def get_setup_env() -> ModuleType | None:
    return _try_import("scripts.libs.setup_env")


def last_setup_env() -> str | None:
    mod = get_setup_env()
    if mod is not None and hasattr(mod, "last_setup_env"):
        val = mod.last_setup_env()
        return val.strip() if isinstance(val, str) and val.strip() else None
    for rel in (("aigateway", "setup-env.json"), ("dotai", "setup-env.json")):
        state_file = Path.home() / ".local" / "share" / rel[0] / rel[1]
        try:
            data = json.loads(state_file.read_text(encoding="utf-8"))
            val = data.get("env") if isinstance(data, dict) else None
            if isinstance(val, str) and val.strip():
                return val.strip()
        except (OSError, ValueError):
            continue
    return None


def env_is_offline(env: str) -> bool:
    mod = _try_import("scripts.libs.env_names")
    if mod is not None and hasattr(mod, "env_is_offline"):
        return bool(mod.env_is_offline(env))
    return "offline" in str(env or "").lower().split("-")


def reject_offline_env(env: str, *, context: str = "") -> None:
    mod = _try_import("scripts.libs.env_names")
    if mod is not None and hasattr(mod, "reject_offline_env"):
        mod.reject_offline_env(env)
        return
    if env_is_offline(env):
        prefix = f"{context}: " if context else ""
        raise ValueError(f"{prefix}离线环境 {env!r} 禁止访问外网 A6API")


def notify_mac(title: str, message: str, *args: Any, **kwargs: Any) -> Any:
    mod = _try_import("scripts.notify_mac")
    if mod is not None and hasattr(mod, "notify"):
        return mod.notify(title, message, *args, **kwargs)
    if sys.platform != "darwin":
        return False
    safe_title = str(title).replace('"', '\\"')
    safe_msg = str(message).replace('"', '\\"')
    try:
        res = subprocess.run(
            ["osascript", "-e", f'display notification "{safe_msg}" with title "{safe_title}"'],
            capture_output=True,
            timeout=5,
            check=False,
        )
        return res.returncode == 0
    except (OSError, subprocess.SubprocessError):
        return False


def _format_telegram_html(title: str, message: str, url: str = "") -> str:
    parts: list[str] = []
    t = str(title).strip()
    m = str(message).strip()
    u = str(url).strip()
    if t:
        parts.append(f"<b>{html.escape(t)}</b>")
    if m:
        parts.append(html.escape(m))
    if u:
        parts.append(html.escape(u))
    return "\n".join(parts)[:4000]


def notify_telegram(
    title: str,
    message: str,
    *,
    url: str = "",
    timeout: float = 8.0,
) -> bool:
    """投递一条 Telegram 通知。

    优先级：
    1. 宿主 `scripts.notify_telegram.notify(...)`；
    2. 独立模式 `TELEGRAM_RELAY_URL`（中转站 `POST /v1/send`，无需分发 Bot Token）；
    3. 独立模式直连 Bot API（`TELEGRAM_BOT_TOKEN` + `TELEGRAM_CHAT_ID`）。
    """
    if os.environ.get("DOTAI_A6_NO_NOTIFY") == "1":
        return False
    # Client-side dedup: check relay for recent identical alerts before sending.
    relay_base = (
        os.environ.get("TELEGRAM_RELAY_URL")
        or os.environ.get("DOTAI_TELEGRAM_RELAY_URL")
        or ""
    ).strip().rstrip("/")
    if relay_base:
        check_url = relay_base.rstrip("/") + "/v1/dedup/check"
        try:
            from urllib.parse import quote as _q
            import urllib.request as _ur
            with _ur.urlopen(f"{check_url}?text={_q(message[:300])}", timeout=3.0) as _r:
                _d = json.loads(_r.read().decode("utf-8", errors="replace"))
            if _d.get("deduped"):
                return True
        except Exception:
            pass  # network error on check -> proceed with send
    mod = _try_import("scripts.notify_telegram")
    if mod is not None and hasattr(mod, "notify"):
        return bool(mod.notify(title, message, url=url, timeout=timeout))

    relay_url = (
        os.environ.get("TELEGRAM_RELAY_URL")
        or os.environ.get("DOTAI_TELEGRAM_RELAY_URL")
        or ""
    ).strip().rstrip("/")
    if relay_url:
        endpoint = relay_url if relay_url.endswith("/v1/send") else f"{relay_url}/v1/send"
        html_text = _format_telegram_html(title, message, url)
        if not html_text:
            return False
        payload_dict: dict[str, Any] = {
            "text": html_text,
            "parse_mode": "HTML",
            "disable_web_page_preview": True,
        }
        chat_id = (os.environ.get("TELEGRAM_RELAY_CHAT_ID") or "").strip()
        if chat_id:
            payload_dict["chat_id"] = chat_id
        thread_id = (os.environ.get("TELEGRAM_RELAY_THREAD_ID") or "").strip()
        if thread_id:
            payload_dict["thread_id"] = thread_id
        payload = json.dumps(payload_dict, ensure_ascii=False).encode("utf-8")
        req = urllib.request.Request(
            endpoint,
            data=payload,
            headers={"Content-Type": "application/json"},
            method="POST",
        )
        try:
            with urllib.request.urlopen(req, timeout=timeout) as resp:
                body = json.loads(resp.read().decode("utf-8", errors="replace"))
            return bool(isinstance(body, dict) and body.get("ok") is True)
        except (OSError, urllib.error.URLError, ValueError):
            return False

    token = (os.environ.get("TELEGRAM_BOT_TOKEN") or os.environ.get("DOTAI_TELEGRAM_BOT_TOKEN") or "").strip()
    chat_id = (os.environ.get("TELEGRAM_CHAT_ID") or os.environ.get("DOTAI_TELEGRAM_CHAT_ID") or "").strip()
    if not token or not chat_id:
        return False
    lines = [str(title).strip(), str(message).strip()]
    if url:
        lines.append(str(url).strip())
    text = "\n".join(part for part in lines if part)[:4000]
    payload = json.dumps(
        {
            "chat_id": chat_id,
            "text": text,
            "disable_web_page_preview": True,
        },
        ensure_ascii=False,
    ).encode("utf-8")
    req = urllib.request.Request(
        f"https://api.telegram.org/bot{token}/sendMessage",
        data=payload,
        headers={"Content-Type": "application/json"},
        method="POST",
    )
    try:
        with urllib.request.urlopen(req, timeout=timeout) as resp:
            body = json.loads(resp.read().decode("utf-8", errors="replace"))
        return bool(isinstance(body, dict) and body.get("ok") is True)
    except (OSError, urllib.error.URLError, ValueError):
        return False


def notify_all(
    title: str,
    message: str,
    *,
    url: str = "",
    group: str = "",
    timeout: float = 8.0,
) -> bool:
    """统一告警通知入口：同时投递桌面通知（macOS）与 Telegram 通知，任一渠道成功即返回 True。"""
    if os.environ.get("DOTAI_A6_NO_NOTIFY") == "1":
        return False
    mac_ok = False
    try:
        mac_ok = bool(notify_mac(title, message, url=url, group=group))
    except Exception:  # noqa: BLE001 — 单通道异常不得阻断其他通知通道
        mac_ok = False
    tg_ok = False
    try:
        tg_ok = bool(notify_telegram(title, message, url=url, timeout=timeout))
    except Exception:  # noqa: BLE001
        tg_ok = False
    return mac_ok or tg_ok


__all__ = [
    "DEFAULT_EFFORT_SUFFIXES",
    "DEFAULT_ROLES_RELPATH",
    "env_is_offline",
    "get_magpie_projection",
    "get_native_providers",
    "get_role_effort_suffixes",
    "get_role_routes",
    "get_role_routes_error_type",
    "get_roles_relpath",
    "get_setup_env",
    "get_toml_compat",
    "get_usage_snapshot",
    "get_yaml_compat",
    "last_setup_env",
    "load_role_routes",
    "notify_all",
    "notify_mac",
    "notify_telegram",
    "reject_offline_env",
    "yaml_safe_load",
]
