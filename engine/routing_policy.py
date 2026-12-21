"""Layer 1 外部策略加载器（纯标准库，零私有代码硬编码）。

将个人/环境相关的模型与渠道策略（短上下文档排除表 `short_context_channels`、
上游注入提示词渠道排除表 `prompt_injected_channels`、缓存命中率地板 `cache_floors`、
单模型配置覆盖 `model_config_overrides`）从算法核心
抽离为可注入的 JSON 策略文件，为独立开源与多环境复用提供单一真源。

解析优先级：
  1. 显式传入的 ``path``；
  2. 环境变量 ``A6API_ROUTING_POLICY``；
  3. 仓库默认 ``profiles/magpie/a6api-router/routing-policy.json``（若存在）；
  4. 最小安全内置默认（空排除表 + canonical 3000/5000 bps，零个人模型列表）。
"""
from __future__ import annotations

import copy
import json
import os
from pathlib import Path
from typing import Any

def _default_policy_path() -> Path:
    from . import find_optional_repo_root

    repo = find_optional_repo_root()
    if repo is not None:
        for rel in (
            ("profiles", "magpie", "a6api-routing-policy.json"),
            ("profiles", "magpie", "a6api-router", "routing-policy.json"),
        ):
            host_policy = repo.joinpath(*rel)
            if host_policy.is_file():
                return host_policy
    return Path(__file__).resolve().parent.parent / "routing-policy.json"


POLICY_ENV_VAR = "A6API_ROUTING_POLICY"
DEFAULT_POLICY_PATH = _default_policy_path()

MINIMAL_DEFAULT_POLICY: dict[str, Any] = {
    "schema_version": 1,
    "short_context_channels": {},
    "prompt_injected_channels": {},
    "cache_floors": {
        "*": {
            "canonical_floor_bps": 3000,
            "override_bps": None,
            "alert_floor_bps": 5000,
        },
    },
    "model_config_overrides": {},
}


def resolve_policy_path(path: str | Path | None = None) -> Path | None:
    """解析策略文件路径；显式路径或环境变量指定但不存在时返回该 Path 交由加载器报错。"""
    if path is not None:
        return Path(path)
    env_raw = (os.environ.get(POLICY_ENV_VAR) or "").strip()
    if env_raw:
        return Path(env_raw).expanduser()
    if DEFAULT_POLICY_PATH.is_file():
        return DEFAULT_POLICY_PATH
    return None


def load_routing_policy(path: str | Path | None = None) -> dict[str, Any]:
    """加载并校验路由策略 JSON；显式/默认文件损坏或结构非法时显式抛 ValueError。"""
    target = resolve_policy_path(path)
    if target is None:
        return copy.deepcopy(MINIMAL_DEFAULT_POLICY)
    raw_text = target.read_text(encoding="utf-8")
    try:
        data = json.loads(raw_text)
    except ValueError as exc:
        raise ValueError(f"路由策略 JSON 解析失败（{target}）: {exc}") from exc
    if not isinstance(data, dict):
        raise ValueError(f"路由策略根节点必须为对象（{target}），得到 {type(data).__name__}")
    out = copy.deepcopy(MINIMAL_DEFAULT_POLICY)
    if "schema_version" in data:
        out["schema_version"] = data["schema_version"]
    if "short_context_channels" in data:
        raw_sc = data["short_context_channels"]
        if not isinstance(raw_sc, dict):
            raise ValueError(f"short_context_channels 必须为对象（{target}）")
        out["short_context_channels"] = raw_sc
    if "prompt_injected_channels" in data:
        raw_pi = data["prompt_injected_channels"]
        if not isinstance(raw_pi, dict):
            raise ValueError(f"prompt_injected_channels 必须为对象（{target}）")
        out["prompt_injected_channels"] = raw_pi
    if "cache_floors" in data:
        raw_cf = data["cache_floors"]
        if not isinstance(raw_cf, dict):
            raise ValueError(f"cache_floors 必须为对象（{target}）")
        merged_cf = copy.deepcopy(out["cache_floors"])
        merged_cf.update(raw_cf)
        out["cache_floors"] = merged_cf
    if "model_config_overrides" in data:
        raw_ov = data["model_config_overrides"]
        if not isinstance(raw_ov, dict):
            raise ValueError(f"model_config_overrides 必须为对象（{target}）")
        out["model_config_overrides"] = copy.deepcopy(raw_ov)
    return out


def load_short_context_channels(
    path: str | Path | None = None,
) -> dict[str, frozenset[int]]:
    """返回 `{model: frozenset(channel_ids)}` 短上下文档渠道排除表。"""
    policy = load_routing_policy(path)
    result: dict[str, frozenset[int]] = {}
    for model, cids in (policy.get("short_context_channels") or {}).items():
        if not isinstance(cids, (list, tuple, set, frozenset)):
            raise ValueError(f"short_context_channels[{model!r}] 必须为渠道 id 列表")
        parsed: set[int] = set()
        for cid in cids:
            if isinstance(cid, bool) or not isinstance(cid, int) or cid <= 0:
                raise ValueError(
                    f"short_context_channels[{model!r}] 含非法渠道 id: {cid!r}"
                )
            parsed.add(cid)
        result[str(model)] = frozenset(parsed)
    return result


def load_prompt_injected_channels(
    path: str | Path | None = None,
) -> dict[str, frozenset[int]]:
    """返回 `{model: frozenset(channel_ids)}` 上游注入提示词渠道排除表。"""
    policy = load_routing_policy(path)
    result: dict[str, frozenset[int]] = {}
    for model, cids in (policy.get("prompt_injected_channels") or {}).items():
        if not isinstance(cids, (list, tuple, set, frozenset)):
            raise ValueError(f"prompt_injected_channels[{model!r}] 必须为渠道 id 列表")
        parsed: set[int] = set()
        for cid in cids:
            if isinstance(cid, bool) or not isinstance(cid, int) or cid <= 0:
                raise ValueError(
                    f"prompt_injected_channels[{model!r}] 含非法渠道 id: {cid!r}"
                )
            parsed.add(cid)
        result[str(model)] = frozenset(parsed)
    return result


def load_cache_floors(path: str | Path | None = None) -> dict[str, dict[str, int | None]]:
    """返回缓存命中率地板声明表（保证含 canonical '*' 行）。"""
    policy = load_routing_policy(path)
    floors: dict[str, dict[str, int | None]] = {}
    for model, row in (policy.get("cache_floors") or {}).items():
        if not isinstance(row, dict):
            raise ValueError(f"cache_floors[{model!r}] 必须为对象")
        floors[str(model)] = {
            "canonical_floor_bps": row.get("canonical_floor_bps"),
            "override_bps": row.get("override_bps"),
            "alert_floor_bps": row.get("alert_floor_bps"),
        }
    return floors


def load_model_config_overrides(path: str | Path | None = None) -> dict[str, dict[str, Any]]:
    """返回逐模型订阅配置覆盖表（合并 cache_floors.override_bps 与显式覆盖）。"""
    policy = load_routing_policy(path)
    derived: dict[str, dict[str, Any]] = {}
    for model, row in (policy.get("cache_floors") or {}).items():
        if model != "*" and isinstance(row, dict) and row.get("override_bps") is not None:
            derived[str(model)] = {"min_cache_hit_rate_bps": int(row["override_bps"])}
    for model, ov in (policy.get("model_config_overrides") or {}).items():
        if not isinstance(ov, dict) or not ov:
            continue
        merged = dict(derived.get(str(model)) or {})
        merged.update(ov)
        derived[str(model)] = merged
    return derived


__all__ = [
    "DEFAULT_POLICY_PATH",
    "MINIMAL_DEFAULT_POLICY",
    "POLICY_ENV_VAR",
    "load_cache_floors",
    "load_model_config_overrides",
    "load_prompt_injected_channels",
    "load_routing_policy",
    "load_short_context_channels",
    "resolve_policy_path",
]
