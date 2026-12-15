"""A6API Router Python 路由优化与账单防护引擎包（支持独立安装与 dotai 仓库模式）。"""
from __future__ import annotations

import importlib
import os
from collections.abc import Mapping
from pathlib import Path
from types import ModuleType


def load_engine_module(name: str) -> ModuleType:
    """包内加载同级引擎模块（不依赖外部宿主加载器，支持独立运行与 dotai 嵌入双模式）。"""
    if not name or not name.isidentifier():
        raise ValueError(f"非法引擎模块名: {name!r}")
    return importlib.import_module(f".{name}", __name__)


def find_plugin_root(start: str | Path | None = None) -> Path:
    """从 start（默认本文件）向上查找包含 package.json 的 a6api-router 插件根目录。"""
    cur = Path(start).resolve() if start is not None else Path(__file__).resolve()
    if cur.is_file():
        cur = cur.parent
    for candidate in (cur, *cur.parents):
        if (candidate / "package.json").is_file() and (
            (candidate / "routing-policy.json").is_file()
            or (candidate / "engine").is_dir()
        ):
            return candidate
    raise FileNotFoundError(
        f"未找到 a6api-router 插件根目录（缺少 package.json / routing-policy.json），起点: {cur}"
    )


def find_optional_repo_root(
    start: str | Path | None = None,
    *,
    env: Mapping[str, str] | None = None,
) -> Path | None:
    """查找包含 profiles/components.json 的工作区根目录；独立运行找不到时返回 None。

    优先级：`MAGPIE_WORKSPACE` > `DOTAI_REPO` > `start` 向上探测父目录。
    环境变量显式指定（如独立部署契约）时**始终**优先于 start 探测：嵌套在宿主仓库内
    的插件仓若探测会命中宿主根（含 scripts/setup.py），独立部署契约需要 DOTAI_REPO
    直接指向插件仓根。生产宿主模式不设置该变量，行为不变。
    """
    source = os.environ if env is None else env
    for var in ("MAGPIE_WORKSPACE", "DOTAI_REPO"):
        raw = (source.get(var) or "").strip()
        if not raw:
            continue
        cand = Path(raw).expanduser().resolve()
        if (cand / "profiles" / "components.json").is_file():
            return cand
    if start is None:
        cur = Path(__file__).resolve()
    else:
        cur = Path(start).resolve()
    if cur.is_file():
        cur = cur.parent
    fallback: Path | None = None
    for candidate in (cur, *cur.parents):
        if (candidate / "profiles" / "components.json").is_file():
            if (candidate / "scripts" / "setup.py").is_file():
                return candidate
            if fallback is None:
                fallback = candidate
    return fallback


def find_repo_root(
    start: str | Path | None = None,
    *,
    env: Mapping[str, str] | None = None,
) -> Path:
    """查找包含 profiles/components.json 的仓库根路径；缺失时显式抛出 FileNotFoundError。"""
    found = find_optional_repo_root(start, env=env)
    if found is not None:
        return found
    cur = Path(start).resolve() if start is not None else Path(__file__).resolve()
    if cur.is_file():
        cur = cur.parent
    raise FileNotFoundError(
        f"未找到仓库根目录（缺少 profiles/components.json），起点: {cur}"
    )


__all__ = [
    "find_optional_repo_root",
    "find_plugin_root",
    "find_repo_root",
    "load_engine_module",
]
