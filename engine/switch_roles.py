#!/usr/bin/env python3
"""switch_roles — 模板与 roles.yml 的行级扫描、locator 校验与结构化绑定改写（从 billing_switch 拆分）。

职责：
- 模板中 `modelRoles.<name>` 与 `<parent>.agentModelOverrides.<name>` 的行级定位与精确改写；
- `roles.yml` 的 `envs.<env>.<locator>` 结构化键增删改（保留注释与格式，写前自校验）；
- 统一 `SwitchError` 异常与 locator 形态校验（绝不按 model 盲扫自选角色）。
"""

from __future__ import annotations

import re

from ._host_bridge import get_role_effort_suffixes as _get_role_effort_suffixes

ROLE_EFFORT_SUFFIXES = _get_role_effort_suffixes()

# 绑定定位面（契约 §4.3）：modelRoles.<name>（role）与 <parent>.agentModelOverrides.<name>
LOCATOR_KINDS = ("role", "agent")

# 角色值里可出现的 effort 后缀（唯一真源 = role_routes.EFFORT_SUFFIXES）
EFFORT_SUFFIXES = tuple(sorted(ROLE_EFFORT_SUFFIXES))

_KEY_RE = re.compile(r"^(?P<indent> *)(?P<key>[A-Za-z0-9_.+-]+):(?P<rest>.*)$")
_VALUE_RE = re.compile(r"^\s*(?P<value>.*?)(?P<tail>\s+#.*)?\s*$")


class SwitchError(RuntimeError):
    """switch 无法安全执行（明示原因 → switch_fn 转 ok=False，绝不半途写入）。"""


def _significant(line: str) -> bool:
    s = line.strip()
    return bool(s) and not s.startswith("#")
def _split_value(rest: str):
    """` A6API/glm-5.3:medium  # note` → ("A6API/glm-5.3:medium", "  # note")。"""
    m = _VALUE_RE.match(rest)
    value = (m.group("value") or "") if m else rest.strip()
    tail = (m.group("tail") or "") if m else ""
    if len(value) >= 2 and value[0] == value[-1] and value[0] in ("'", '"'):
        value = value[1:-1]
    return value, tail
def _split_ref(value: str):
    """`A6API/glm-5.3:medium` → ("A6API", "glm-5.3", ":medium")。"""
    base, effort = value, ""
    head, sep, tail = value.rpartition(":")
    if sep and tail in EFFORT_SUFFIXES:
        base, effort = head, sep + tail
    provider, _, model = base.partition("/")
    return provider, model, effort
def _norm_effort(value) -> str:
    """effort 归一（`:medium`/`medium`/None → `medium`/``）。"""
    return str(value or "").strip().lstrip(":")
def _locator_parts(locator: str):
    """完整 locator（`modelRoles.<name>` / `<parent>.agentModelOverrides.<name>`）→ (kind, name, parent)。"""
    if locator.startswith("modelRoles."):
        name = locator.split(".", 1)[1]
        if name:
            return "role", name, None
    head, sep, name = locator.partition(".agentModelOverrides.")
    if sep and head and name:
        return "agent", name, head
    raise SwitchError("未知绑定 locator: {0!r}".format(locator))
def _roles_scan(lines):
    """roles.yml 行级布局（键行号，0 基）：`common`/`envs.<env>` 两层键块的键行索引。"""
    out = {"common": {}, "envs": {}, "env_at": {}, "envs_at": None, "top_at": {}}
    mode = None
    for i, raw in enumerate(lines):
        line = raw.rstrip("\n")
        if not _significant(line):
            continue
        m = _KEY_RE.match(line)
        if not m:
            continue
        indent = len(m.group("indent"))
        key = m.group("key")
        if indent == 0:
            out["top_at"][key] = i
            if key == "envs":
                out["envs_at"] = i
            mode = key if key in ("common", "envs") else None
            continue
        in_envs = mode == "envs" or (isinstance(mode, tuple) and mode[0] == "envs")
        if indent == 2 and in_envs:
            out["env_at"][key] = i
            mode = ("envs", key)
            continue
        if indent == 2 and mode == "common":
            out["common"][key] = i
            continue
        if indent == 4 and isinstance(mode, tuple):
            out["envs"].setdefault(mode[1], {})[key] = i
    return out
