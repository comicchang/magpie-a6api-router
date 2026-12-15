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


def _bindings_of(text: str) -> list[dict]:
    """YAML 模板 → 绑定列表（行级扫描，保留注释/格式：绝不 dump 重写整文件）。"""
    out: list[dict] = []
    lines = text.splitlines()
    stack: list[tuple[int, str]] = []
    for i, line in enumerate(lines):
        if not _significant(line):
            continue
        m = _KEY_RE.match(line)
        if not m:
            continue
        indent = len(m.group("indent"))
        key = m.group("key")
        while stack and stack[-1][0] >= indent:
            stack.pop()
        parents = tuple(k for _, k in stack)
        value, comment = _split_value(m.group("rest"))
        kind = None
        parent_role = None
        if value and parents == ("modelRoles",):
            kind = "role"
        elif value and parents and parents[-1] == "agentModelOverrides":
            kind = "agent"
            parent_role = parents[-2] if len(parents) >= 2 else None
        if kind is not None:
            provider, model, effort = _split_ref(value)
            out.append(
                {
                    "line": i,
                    "indent": indent,
                    "indent_str": m.group("indent"),
                    "key": key,
                    "kind": kind,
                    "name": key,
                    "parent": parent_role,
                    "value": value,
                    "comment": comment,
                    "provider": provider,
                    "model": model,
                    "effort": effort,
                }
            )
        stack.append((indent, key))
    return out


def _locator(binding: dict) -> dict:
    return {
        "type": "binding",
        "kind": binding["kind"],
        "name": binding["name"],
        "parent": binding["parent"],
    }


def _locator_match(binding: dict, locator: dict) -> bool:
    if locator.get("type") != "binding":
        return False
    if binding["kind"] != locator.get("kind") or binding["name"] != locator.get("name"):
        return False
    if binding["kind"] == "agent":
        return (binding["parent"] or None) == (locator.get("parent") or None)
    return True


def _locator_path(locator: dict) -> str:
    """locator → YAML 点路径（`modelRoles.<name>` / `<parent>.agentModelOverrides.<name>`）。"""
    if str(locator.get("kind") or "") == "agent":
        return "{0}.agentModelOverrides.{1}".format(locator.get("parent"), locator.get("name"))
    return "modelRoles.{0}".format(locator.get("name"))


def _describe(locator: dict) -> str:
    if str(locator.get("kind") or "") in LOCATOR_KINDS:
        return _locator_path(locator)
    return str(locator)


def _spec_locator(spec: dict, label: str) -> dict:
    """spec.role_locator → 归一 locator（契约 `{path,kind,name,parent}`）。"""
    raw = spec.get("role_locator")
    if raw is None:
        raise SwitchError(
            "{0} 需 spec.role_locator（{{path,kind,name,parent}}）：执行面只改 locator 精确"
            "匹配的单个绑定，绝不自行挑角色".format(label)
        )
    if not isinstance(raw, dict):
        raise SwitchError("{0}: role_locator 形态错误: {1!r}".format(label, raw))
    kind = str(raw.get("kind") or "").strip()
    name = str(raw.get("name") or "").strip()
    parent = raw.get("parent")
    parent = None if parent in (None, "") else str(parent).strip()
    if kind not in LOCATOR_KINDS:
        raise SwitchError(
            "{0}: role_locator.kind 非法 {1!r}（{2}）".format(label, kind, list(LOCATOR_KINDS))
        )
    if not name:
        raise SwitchError("{0}: role_locator 缺 name".format(label))
    if kind == "agent" and not parent:
        raise SwitchError(
            "{0}: agent locator 需 parent（<parent>.agentModelOverrides.<name>）".format(label)
        )
    if kind == "role" and parent is not None:
        raise SwitchError(
            "{0}: role locator 不接受 parent（modelRoles.<name>）: {1!r}".format(label, parent)
        )
    locator = {"type": "binding", "kind": kind, "name": name, "parent": parent}
    want = _locator_path(locator)
    path = raw.get("path")
    path = None if path in (None, "") else str(path).strip()
    if path is not None and path != want:
        raise SwitchError(
            "{0}: role_locator.path {1!r} 与 kind/name/parent 推导的 {2!r} 不符".format(
                label, path, want
            )
        )
    return locator


def _get_locator(text: str, locator: dict):
    """→ (line_no, value)；缺失/不唯一 → SwitchError。"""
    hits = [b for b in _bindings_of(text) if _locator_match(b, locator)]
    if not hits:
        raise SwitchError("模板中找不到 {0}".format(_describe(locator)))
    if len(hits) > 1:
        raise SwitchError(
            "{0} 在模板中不唯一（{1} 处），拒绝盲改".format(_describe(locator), len(hits))
        )
    return hits[0]["line"] + 1, hits[0]["value"]


def _set_locator(text: str, locator: dict, new_value: str):
    """→ (new_text, line_no, old_value)；只改目标行，其余字节原样保留。"""
    hits = [b for b in _bindings_of(text) if _locator_match(b, locator)]
    if not hits:
        raise SwitchError("模板中找不到 {0}".format(_describe(locator)))
    if len(hits) > 1:
        raise SwitchError(
            "{0} 在模板中不唯一（{1} 处），拒绝盲改".format(_describe(locator), len(hits))
        )
    b = hits[0]
    lines = text.splitlines(keepends=True)
    raw = lines[b["line"]]
    stripped = raw.rstrip("\n")
    newline = raw[len(stripped) :]
    lines[b["line"]] = "{0}{1}: {2}{3}{4}".format(
        b["indent_str"], b["key"], new_value, b["comment"], newline
    )
    return "".join(lines), b["line"] + 1, b["value"]


# ------------------------------------------------------- roles.yml 结构化键更新面


def _binding_locator_path(locator: dict, label: str) -> str:
    """locator dict → 完整 locator 点路径（坏形态 → SwitchError，绝不盲改）。"""
    kind = str(locator.get("kind") or "").strip()
    name = str(locator.get("name") or "").strip()
    parent = locator.get("parent")
    parent = None if parent in (None, "") else str(parent).strip()
    if kind not in LOCATOR_KINDS:
        raise SwitchError(
            "{0}: locator.kind 非法 {1!r}（{2}）".format(label, kind, list(LOCATOR_KINDS))
        )
    if not name:
        raise SwitchError("{0}: locator 缺 name".format(label))
    if kind == "agent":
        if not parent:
            raise SwitchError("{0}: agent locator 需 parent".format(label))
        return "{0}.agentModelOverrides.{1}".format(parent, name)
    if parent is not None:
        raise SwitchError("{0}: role locator 不接受 parent: {1!r}".format(label, parent))
    return "modelRoles.{0}".format(name)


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


def _roles_effective_line(text: str, env_base: str, locator: str) -> int:
    """有效绑定键行（1 基；`envs.<base>` 覆盖优先于 common）；找不到 → 0（审计用）。"""
    scan = _roles_scan(text.splitlines())
    idx = scan["envs"].get(env_base, {}).get(locator)
    if idx is None:
        idx = scan["common"].get(locator)
    return (idx + 1) if idx is not None else 0


def _roles_apply(text: str, env_base: str, locator: str, value: str, *, drop: bool) -> str:
    """只增/删/改 `envs.<env_base>.<locator>` 一个键行；其余字节原样保留。"""
    lines = text.splitlines(keepends=True)
    if lines and not lines[-1].endswith("\n"):
        lines[-1] += "\n"
    scan = _roles_scan(lines)
    env_locs = scan["envs"].get(env_base, {})
    if drop:
        idx = env_locs.get(locator)
        if idx is None:
            return text
        del lines[idx]
        if len(env_locs) == 1:
            env_at = scan["env_at"]
            envs_at = scan["envs_at"]
            if isinstance(env_at, dict) and isinstance(envs_at, int):
                header = env_at.get(env_base)
                if isinstance(header, int):
                    del lines[header]
                    if set(env_at) == {env_base}:
                        lines[envs_at] = "envs: {}\n"
        return "".join(lines)
    if locator in env_locs:
        idx = env_locs[locator]
        raw = lines[idx]
        stripped = raw.rstrip("\n")
        newline = raw[len(stripped) :]
        m = _KEY_RE.match(stripped)
        indent_str = m.group("indent") if m else "    "
        _old, comment = _split_value(m.group("rest") if m else "")
        lines[idx] = "{0}{1}: {2}{3}{4}".format(indent_str, locator, value, comment, newline)
        return "".join(lines)
    new_line = "    {0}: {1}\n".format(locator, value)
    if env_base in scan["env_at"]:
        block = env_locs
        at = (max(block.values()) + 1) if block else (scan["env_at"][env_base] + 1)
        lines.insert(at, new_line)
        return "".join(lines)
    block_lines = ["  {0}:\n".format(env_base), new_line]
    if scan["envs_at"] is None:
        lines.append("envs:\n")
        lines.extend(block_lines)
        return "".join(lines)
    raw_envs = lines[scan["envs_at"]].strip() if scan["envs_at"] < len(lines) else ""
    if raw_envs in ("envs: {}", "envs: { }"):
        lines[scan["envs_at"]] = "envs:\n"
    tops = sorted(i for i in scan["top_at"].values() if i > scan["envs_at"])
    end = tops[0] if tops else len(lines)
    lines[end:end] = block_lines
    return "".join(lines)


def _roles_update_binding(
    text: str, env_base: str, locator: str, new_value: str, *, roles_apply_fn=_roles_apply
):
    """roles.yml 绑定改写（**结构化键更新**）→ (new_text, old_effective)。"""
    from ._host_bridge import yaml_safe_load as safe_load

    try:
        doc = safe_load(text) or {}
    except Exception as exc:  # noqa: BLE001 — 坏档显式报错，绝不带病写入
        raise SwitchError("roles.yml 解析失败: {0}".format(exc)) from exc
    common_map = doc.get("common") if isinstance(doc.get("common"), dict) else {}
    envs_map = doc.get("envs") if isinstance(doc.get("envs"), dict) else None
    if envs_map is None:
        raise SwitchError("roles.yml 无 envs 段（拒绝写入）")
    env_map = envs_map.get(env_base) or {}
    if not isinstance(env_map, dict):
        raise SwitchError("roles.yml 的 envs.{0} 不是映射（拒绝写入）".format(env_base))
    if locator in env_map:
        old = env_map[locator]
    elif locator in common_map:
        old = common_map[locator]
    else:
        raise SwitchError("roles.yml 中找不到绑定 {0}（env={1}）".format(locator, env_base))
    drop = locator in env_map and locator in common_map and new_value == common_map[locator]
    new_text = roles_apply_fn(text, env_base, locator, new_value, drop=drop)
    try:
        check = safe_load(new_text) or {}
    except Exception as exc:  # noqa: BLE001 — 坏档显式报错，绝不带病写入
        raise SwitchError("roles.yml 改写后无法解析（拒绝写入）: {0}".format(exc)) from exc
    common_after = check.get("common") if isinstance(check.get("common"), dict) else {}
    envs_after = check.get("envs") if isinstance(check.get("envs"), dict) else {}
    env_after = envs_after.get(env_base) if isinstance(envs_after.get(env_base), dict) else {}
    effective = env_after.get(locator, common_after.get(locator))
    if effective != new_value:
        raise SwitchError(
            "roles.yml 改写自校验失败（拒绝写入）: {0} 期望 {1!r} 实际 {2!r}".format(
                locator, new_value, effective
            )
        )
    return new_text, old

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


def _bindings_of(text: str) -> list[dict]:
    """YAML 模板 → 绑定列表（行级扫描，保留注释/格式：绝不 dump 重写整文件）。"""
    out: list[dict] = []
    lines = text.splitlines()
    stack: list[tuple[int, str]] = []
    for i, line in enumerate(lines):
        if not _significant(line):
            continue
        m = _KEY_RE.match(line)
        if not m:
            continue
        indent = len(m.group("indent"))
        key = m.group("key")
        while stack and stack[-1][0] >= indent:
            stack.pop()
        parents = tuple(k for _, k in stack)
        value, comment = _split_value(m.group("rest"))
        kind = None
        parent_role = None
        if value and parents == ("modelRoles",):
            kind = "role"
        elif value and parents and parents[-1] == "agentModelOverrides":
            kind = "agent"
            parent_role = parents[-2] if len(parents) >= 2 else None
        if kind is not None:
            provider, model, effort = _split_ref(value)
            out.append(
                {
                    "line": i,
                    "indent": indent,
                    "indent_str": m.group("indent"),
                    "key": key,
                    "kind": kind,
                    "name": key,
                    "parent": parent_role,
                    "value": value,
                    "comment": comment,
                    "provider": provider,
                    "model": model,
                    "effort": effort,
                }
            )
        stack.append((indent, key))
    return out


def _locator(binding: dict) -> dict:
    return {
        "type": "binding",
        "kind": binding["kind"],
        "name": binding["name"],
        "parent": binding["parent"],
    }


def _locator_match(binding: dict, locator: dict) -> bool:
    if locator.get("type") != "binding":
        return False
    if binding["kind"] != locator.get("kind") or binding["name"] != locator.get("name"):
        return False
    if binding["kind"] == "agent":
        return (binding["parent"] or None) == (locator.get("parent") or None)
    return True


def _locator_path(locator: dict) -> str:
    """locator → YAML 点路径（`modelRoles.<name>` / `<parent>.agentModelOverrides.<name>`）。"""
    if str(locator.get("kind") or "") == "agent":
        return "{0}.agentModelOverrides.{1}".format(locator.get("parent"), locator.get("name"))
    return "modelRoles.{0}".format(locator.get("name"))


def _describe(locator: dict) -> str:
    if str(locator.get("kind") or "") in LOCATOR_KINDS:
        return _locator_path(locator)
    return str(locator)


def _spec_locator(spec: dict, label: str) -> dict:
    """spec.role_locator → 归一 locator（契约 `{path,kind,name,parent}`）。"""
    raw = spec.get("role_locator")
    if raw is None:
        raise SwitchError(
            "{0} 需 spec.role_locator（{{path,kind,name,parent}}）：执行面只改 locator 精确"
            "匹配的单个绑定，绝不自行挑角色".format(label)
        )
    if not isinstance(raw, dict):
        raise SwitchError("{0}: role_locator 形态错误: {1!r}".format(label, raw))
    kind = str(raw.get("kind") or "").strip()
    name = str(raw.get("name") or "").strip()
    parent = raw.get("parent")
    parent = None if parent in (None, "") else str(parent).strip()
    if kind not in LOCATOR_KINDS:
        raise SwitchError(
            "{0}: role_locator.kind 非法 {1!r}（{2}）".format(label, kind, list(LOCATOR_KINDS))
        )
    if not name:
        raise SwitchError("{0}: role_locator 缺 name".format(label))
    if kind == "agent" and not parent:
        raise SwitchError(
            "{0}: agent locator 需 parent（<parent>.agentModelOverrides.<name>）".format(label)
        )
    if kind == "role" and parent is not None:
        raise SwitchError(
            "{0}: role locator 不接受 parent（modelRoles.<name>）: {1!r}".format(label, parent)
        )
    locator = {"type": "binding", "kind": kind, "name": name, "parent": parent}
    want = _locator_path(locator)
    path = raw.get("path")
    path = None if path in (None, "") else str(path).strip()
    if path is not None and path != want:
        raise SwitchError(
            "{0}: role_locator.path {1!r} 与 kind/name/parent 推导的 {2!r} 不符".format(
                label, path, want
            )
        )
    return locator


def _get_locator(text: str, locator: dict):
    """→ (line_no, value)；缺失/不唯一 → SwitchError。"""
    hits = [b for b in _bindings_of(text) if _locator_match(b, locator)]
    if not hits:
        raise SwitchError("模板中找不到 {0}".format(_describe(locator)))
    if len(hits) > 1:
        raise SwitchError(
            "{0} 在模板中不唯一（{1} 处），拒绝盲改".format(_describe(locator), len(hits))
        )
    return hits[0]["line"] + 1, hits[0]["value"]


def _set_locator(text: str, locator: dict, new_value: str):
    """→ (new_text, line_no, old_value)；只改目标行，其余字节原样保留。"""
    hits = [b for b in _bindings_of(text) if _locator_match(b, locator)]
    if not hits:
        raise SwitchError("模板中找不到 {0}".format(_describe(locator)))
    if len(hits) > 1:
        raise SwitchError(
            "{0} 在模板中不唯一（{1} 处），拒绝盲改".format(_describe(locator), len(hits))
        )
    b = hits[0]
    lines = text.splitlines(keepends=True)
    raw = lines[b["line"]]
    stripped = raw.rstrip("\n")
    newline = raw[len(stripped) :]
    lines[b["line"]] = "{0}{1}: {2}{3}{4}".format(
        b["indent_str"], b["key"], new_value, b["comment"], newline
    )
    return "".join(lines), b["line"] + 1, b["value"]


# ------------------------------------------------------- roles.yml 结构化键更新面


def _binding_locator_path(locator: dict, label: str) -> str:
    """locator dict → 完整 locator 点路径（坏形态 → SwitchError，绝不盲改）。"""
    kind = str(locator.get("kind") or "").strip()
    name = str(locator.get("name") or "").strip()
    parent = locator.get("parent")
    parent = None if parent in (None, "") else str(parent).strip()
    if kind not in LOCATOR_KINDS:
        raise SwitchError(
            "{0}: locator.kind 非法 {1!r}（{2}）".format(label, kind, list(LOCATOR_KINDS))
        )
    if not name:
        raise SwitchError("{0}: locator 缺 name".format(label))
    if kind == "agent":
        if not parent:
            raise SwitchError("{0}: agent locator 需 parent".format(label))
        return "{0}.agentModelOverrides.{1}".format(parent, name)
    if parent is not None:
        raise SwitchError("{0}: role locator 不接受 parent: {1!r}".format(label, parent))
    return "modelRoles.{0}".format(name)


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


def _roles_effective_line(text: str, env_base: str, locator: str) -> int:
    """有效绑定键行（1 基；`envs.<base>` 覆盖优先于 common）；找不到 → 0（审计用）。"""
    scan = _roles_scan(text.splitlines())
    idx = scan["envs"].get(env_base, {}).get(locator)
    if idx is None:
        idx = scan["common"].get(locator)
    return (idx + 1) if idx is not None else 0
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


def _bindings_of(text: str) -> list[dict]:
    """YAML 模板 → 绑定列表（行级扫描，保留注释/格式：绝不 dump 重写整文件）。"""
    out: list[dict] = []
    lines = text.splitlines()
    stack: list[tuple[int, str]] = []
    for i, line in enumerate(lines):
        if not _significant(line):
            continue
        m = _KEY_RE.match(line)
        if not m:
            continue
        indent = len(m.group("indent"))
        key = m.group("key")
        while stack and stack[-1][0] >= indent:
            stack.pop()
        parents = tuple(k for _, k in stack)
        value, comment = _split_value(m.group("rest"))
        kind = None
        parent_role = None
        if value and parents == ("modelRoles",):
            kind = "role"
        elif value and parents and parents[-1] == "agentModelOverrides":
            kind = "agent"
            parent_role = parents[-2] if len(parents) >= 2 else None
        if kind is not None:
            provider, model, effort = _split_ref(value)
            out.append(
                {
                    "line": i,
                    "indent": indent,
                    "indent_str": m.group("indent"),
                    "key": key,
                    "kind": kind,
                    "name": key,
                    "parent": parent_role,
                    "value": value,
                    "comment": comment,
                    "provider": provider,
                    "model": model,
                    "effort": effort,
                }
            )
        stack.append((indent, key))
    return out


def _locator(binding: dict) -> dict:
    return {
        "type": "binding",
        "kind": binding["kind"],
        "name": binding["name"],
        "parent": binding["parent"],
    }


def _locator_match(binding: dict, locator: dict) -> bool:
    if locator.get("type") != "binding":
        return False
    if binding["kind"] != locator.get("kind") or binding["name"] != locator.get("name"):
        return False
    if binding["kind"] == "agent":
        return (binding["parent"] or None) == (locator.get("parent") or None)
    return True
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


def _roles_effective_line(text: str, env_base: str, locator: str) -> int:
    """有效绑定键行（1 基；`envs.<base>` 覆盖优先于 common）；找不到 → 0（审计用）。"""
    scan = _roles_scan(text.splitlines())
    idx = scan["envs"].get(env_base, {}).get(locator)
    if idx is None:
        idx = scan["common"].get(locator)
    return (idx + 1) if idx is not None else 0


def _roles_apply(text: str, env_base: str, locator: str, value: str, *, drop: bool) -> str:
    """只增/删/改 `envs.<env_base>.<locator>` 一个键行；其余字节原样保留。"""
    lines = text.splitlines(keepends=True)
    if lines and not lines[-1].endswith("\n"):
        lines[-1] += "\n"
    scan = _roles_scan(lines)
    env_locs = scan["envs"].get(env_base, {})
    if drop:
        idx = env_locs.get(locator)
        if idx is None:
            return text
        del lines[idx]
        if len(env_locs) == 1:
            env_at = scan["env_at"]
            envs_at = scan["envs_at"]
            if isinstance(env_at, dict) and isinstance(envs_at, int):
                header = env_at.get(env_base)
                if isinstance(header, int):
                    del lines[header]
                    if set(env_at) == {env_base}:
                        lines[envs_at] = "envs: {}\n"
        return "".join(lines)
    if locator in env_locs:
        idx = env_locs[locator]
        raw = lines[idx]
        stripped = raw.rstrip("\n")
        newline = raw[len(stripped) :]
        m = _KEY_RE.match(stripped)
        indent_str = m.group("indent") if m else "    "
        _old, comment = _split_value(m.group("rest") if m else "")
        lines[idx] = "{0}{1}: {2}{3}{4}".format(indent_str, locator, value, comment, newline)
        return "".join(lines)
    new_line = "    {0}: {1}\n".format(locator, value)
    if env_base in scan["env_at"]:
        block = env_locs
        at = (max(block.values()) + 1) if block else (scan["env_at"][env_base] + 1)
        lines.insert(at, new_line)
        return "".join(lines)
    block_lines = ["  {0}:\n".format(env_base), new_line]
    if scan["envs_at"] is None:
        lines.append("envs:\n")
        lines.extend(block_lines)
        return "".join(lines)
    raw_envs = lines[scan["envs_at"]].strip() if scan["envs_at"] < len(lines) else ""
    if raw_envs in ("envs: {}", "envs: { }"):
        lines[scan["envs_at"]] = "envs:\n"
    tops = sorted(i for i in scan["top_at"].values() if i > scan["envs_at"])
    end = tops[0] if tops else len(lines)
    lines[end:end] = block_lines
    return "".join(lines)
