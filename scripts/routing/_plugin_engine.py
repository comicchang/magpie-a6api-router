"""纯标准库加载器：从 engine/ 装载插件引擎与 CLI 模块。

核心保证：
- 注册虚拟命名空间包 ``a6api_router_engine``（``__path__ = [str(ENGINE_DIR)]``）与
  ``a6api_router_engine.cli``（``__path__ = [str(CLI_DIR)]``）；
- 同一引擎模块在 ``sys.modules["a6api_router_engine.<name>"]`` 与兼容 shim 别名
  （如 ``scripts.libs.<name>`` / ``scripts.<name>``）下指向**完全相同的 module 对象**，
  确保 ``unittest.mock.patch("scripts.libs.<name>.xxx")`` 与 ``a6api_router_engine.<name>``
  100% 穿透等价。
"""
from __future__ import annotations

import importlib.util
import sys
from pathlib import Path
from types import ModuleType

REPO_ROOT = Path(__file__).resolve().parents[2]
ENGINE_DIR = REPO_ROOT / "engine"
CLI_DIR = ENGINE_DIR / "cli"

ENGINE_PACKAGE = "a6api_router_engine"
CLI_PACKAGE = "a6api_router_engine.cli"


def _load_package(package_name: str, directory: Path) -> ModuleType:
    existing = sys.modules.get(package_name)
    if existing is not None:
        return existing

    init_py = directory / "__init__.py"
    if not init_py.is_file():
        raise FileNotFoundError(f"引擎包初始化文件不存在: {init_py}")

    spec = importlib.util.spec_from_file_location(
        package_name,
        init_py,
        submodule_search_locations=[str(directory)],
    )
    if spec is None or spec.loader is None:
        raise ImportError(f"无法为引擎包 {package_name} 创建 module spec: {init_py}")

    pkg = importlib.util.module_from_spec(spec)
    sys.modules[package_name] = pkg
    try:
        spec.loader.exec_module(pkg)
    except BaseException:
        sys.modules.pop(package_name, None)
        raise
    return pkg


def _ensure_packages() -> tuple[ModuleType, ModuleType]:
    engine_pkg = _load_package(ENGINE_PACKAGE, ENGINE_DIR)
    cli_pkg = _load_package(CLI_PACKAGE, CLI_DIR)
    if getattr(engine_pkg, "cli", None) is not cli_pkg:
        setattr(engine_pkg, "cli", cli_pkg)
    return engine_pkg, cli_pkg


def _load_submodule(
    package_name: str,
    directory: Path,
    name: str,
    *,
    alias: str | None = None,
) -> ModuleType:
    if not name or not name.isidentifier():
        raise ValueError(f"非法引擎模块名: {name!r}")

    _ensure_packages()
    full_name = f"{package_name}.{name}"
    parent_pkg = sys.modules[package_name]

    cached = sys.modules.get(full_name)
    if cached is not None:
        if alias:
            sys.modules[alias] = cached
        if getattr(parent_pkg, name, None) is not cached:
            setattr(parent_pkg, name, cached)
        return cached

    path = directory / f"{name}.py"
    if not path.is_file():
        raise FileNotFoundError(f"引擎模块文件不存在: {path}")

    spec = importlib.util.spec_from_file_location(full_name, path)
    if spec is None or spec.loader is None:
        raise ImportError(f"无法为引擎模块 {full_name} 创建 module spec: {path}")

    mod = importlib.util.module_from_spec(spec)
    sentinel = object()
    prev_alias = sys.modules.get(alias, sentinel) if alias else sentinel

    sys.modules[full_name] = mod
    if alias:
        sys.modules[alias] = mod
    setattr(parent_pkg, name, mod)
    try:
        spec.loader.exec_module(mod)
    except BaseException:
        sys.modules.pop(full_name, None)
        if alias:
            if prev_alias is sentinel:
                sys.modules.pop(alias, None)
            else:
                sys.modules[alias] = prev_alias
        if getattr(parent_pkg, name, None) is mod:
            delattr(parent_pkg, name)
        raise
    return mod


def load_engine_module(name: str, *, alias: str | None = None) -> ModuleType:
    """加载（或复用已缓存的）``profiles/magpie/a6api-router/engine/<name>.py``。"""
    return _load_submodule(ENGINE_PACKAGE, ENGINE_DIR, name, alias=alias)


def load_cli_module(name: str, *, alias: str | None = None) -> ModuleType:
    """加载（或复用已缓存的）``profiles/magpie/a6api-router/engine/cli/<name>.py``。"""
    return _load_submodule(CLI_PACKAGE, CLI_DIR, name, alias=alias)


_ensure_packages()

__all__ = [
    "CLI_DIR",
    "CLI_PACKAGE",
    "ENGINE_DIR",
    "ENGINE_PACKAGE",
    "REPO_ROOT",
    "load_cli_module",
    "load_engine_module",
]
