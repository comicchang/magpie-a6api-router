"""role_routes — 角色路由集中表（profiles/omp/roles.yml）的纯读装载器。

`profiles/omp/roles.yml` 是「角色/agent → 模型绑定」的唯一真源（模型选择限制修复
计划 §6）：顶层仅 `common` 与 `envs`，绑定映射以完整 locator 为键——

- `modelRoles.<name>`：12 个 modelRoles 键（default/task/smol/slow/plan/commit/
  vision/designer/tiny/title/librarian/advisor）；
- `task.agentModelOverrides.<name>`：已知 agent 名（oracle-*、private-code-*、
  reviewer、scout、task、librarian）；

值为现有 `Provider/model[:effort]` 字面串。`common` 只存四环境（home/work/
worklite/wfh）等值的绑定；`envs.<env>` 只存真正随环境不同的绑定，合并时**优先于
common**（冷换路把同环境覆盖写进 envs.<env>，值回落到 common 时删除该覆盖）；仅
Home 存在的 `task.agentModelOverrides.task` 只写在 `envs.home`。

本模块纯读、零写入、零网络；只读 roles.yml，不读取价格、prompt 或账单策略。
校验失败一律显式抛错、绝不默认回退：

- 文件缺失 → FileNotFoundError；
- 未知环境 / 未知 locator / 空值 / 非法值 / 重复 YAML 键 / envs 非法键 /
  坏顶层结构 → RoleRoutesError。

重复键检测用自定义 SafeLoader（PyYAML 默认对重复键静默取最后一个，角色绑定被
悄悄覆盖正是要显式报错的坏档形态）；解析语义只在本模块内，roles.yml 的唯一
读取面就是 load_role_routes，不外泄解析器差异。
"""
from __future__ import annotations

from pathlib import Path
from typing import Any

from scripts.libs import yaml_compat

from scripts.libs.env_names import LOCATIONS

__all__ = [
    "AGENT_NAMES",
    "EFFORT_SUFFIXES",
    "ENVS",
    "MODEL_ROLE_NAMES",
    "ROLES_RELPATH",
    "RoleRoutesError",
    "load_role_routes",
]

#: roles.yml 相对仓库根的路径（本模块唯一读取面）。
ROLES_RELPATH = "profiles/omp/roles.yml"

#: 合法环境键（envs 子键与 load_role_routes 的 env 参数共用，与 env_names.LOCATIONS 同一集合）。
ENVS = frozenset(LOCATIONS)

#: 12 个 modelRoles 键（迁移前 config.*.yml 的 modelRoles 键集）。
MODEL_ROLE_NAMES = frozenset({
    "default", "task", "smol", "slow", "plan", "commit",
    "vision", "designer", "tiny", "title", "librarian", "advisor",
})

#: task.agentModelOverrides 的已知 agent 名（迁移前 17 名，含 private-code 三项与仅 Home 的 task）。
AGENT_NAMES = frozenset({
    "oracle-sol", "reviewer", "oracle-sol-codex", "oracle-astra", "oracle-opus",
    "oracle-fable", "oracle-gemini", "oracle-deepseek", "oracle-glm", "oracle-grok",
    "oracle-kimi", "oracle-minimax", "private-code-explore", "private-code-develop", "private-code-oracle",
    "scout", "task", "librarian",
})

#: effort 后缀词表——**与 OMP 消费端 schema 同集**（thinking.efforts 只接受这六项）：
#: 角色值最终以 `MP/...:effort` 交给 OMP，`:none`/`:max-high` 这类词会让 OMP 报
#: 「model not found」或 schema 校验失败，因此在装载期就拒绝（不是只拒 {low,medium,high}）。
#: scripts/libs/billing_switch.py::EFFORT_SUFFIXES 是本表的 tuple 视图，不得另写字面量。
EFFORT_SUFFIXES = frozenset({"minimal", "low", "medium", "high", "xhigh", "max"})

_ROLE_PREFIX = "modelRoles."
_OVERRIDE_PREFIX = "task.agentModelOverrides."
_TOP_KEYS = frozenset({"common", "envs"})
_ENV_HELP = "/".join(sorted(ENVS))


class RoleRoutesError(ValueError):
    """roles.yml 结构/键/值非法（显式报错，禁止默认回退）。"""


def _check_duplicate_keys(text: str) -> None:
    """纯文本重复键检测（不依赖 PyYAML；同一缩进层同一键出现两次即报错）。

    只扫映射行（`key:` 非列表项）；值里的冒号不参与切分。注释/空行跳过。
    """
    stack: list[tuple[int, set[str]]] = []
    for lineno, raw in enumerate(text.splitlines(), 1):
        line = raw.split("#", 1)[0].rstrip()
        if not line.strip():
            continue
        stripped = line.lstrip()
        if stripped.startswith("- "):
            continue
        indent = len(line) - len(stripped)
        if ":" not in stripped:
            continue
        key = stripped.split(":", 1)[0].strip()
        if not key:
            continue
        while stack and stack[-1][0] > indent:
            stack.pop()
        if not stack or stack[-1][0] < indent:
            stack.append((indent, set()))
        seen = stack[-1][1]
        if key in seen:
            raise RoleRoutesError(
                "重复 YAML 键: {0!r}（roles.yml:{1}，同层已声明）".format(key, lineno)
            )
        seen.add(key)


def _validate_locator(locator: Any, where: str) -> None:
    """完整 locator 只认 modelRoles.<12 键> / task.agentModelOverrides.<已知 agent 名>。"""
    if isinstance(locator, str) and locator.startswith(_ROLE_PREFIX):
        name = locator[len(_ROLE_PREFIX):]
        known: frozenset[str] | None = MODEL_ROLE_NAMES
    elif isinstance(locator, str) and locator.startswith(_OVERRIDE_PREFIX):
        name = locator[len(_OVERRIDE_PREFIX):]
        known = AGENT_NAMES
    else:
        name = ""
        known = None
    if known is None or name not in known:
        raise RoleRoutesError(
            "{0}: 未知 locator: {1!r}（仅 modelRoles.<12 键> / task.agentModelOverrides.<已知 agent 名>）"
            .format(where, locator)
        )


def _validate_value(locator: str, value: Any, where: str) -> str:
    """值必须形如 Provider/model[:effort]；effort 若给出必须在 EFFORT_SUFFIXES 内。"""
    label = "{0}#{1}".format(where, locator)
    if not isinstance(value, str):
        raise RoleRoutesError("{0}: 非字符串值: {1!r}".format(label, value))
    if not value or value != value.strip():
        raise RoleRoutesError("{0}: 空值/含首尾空白: {1!r}".format(label, value))
    head, sep, tail = value.rpartition(":")
    if sep:
        if tail not in EFFORT_SUFFIXES:
            raise RoleRoutesError(
                "{0}: 未知 effort 后缀 {1!r}（词表 {2}）".format(label, sep + tail, "/".join(sorted(EFFORT_SUFFIXES)))
            )
        ref = head
    else:
        ref = value
    provider, slash, model = ref.partition("/")
    if not slash or not provider or not model:
        raise RoleRoutesError("{0}: 非法值（必须形如 Provider/model[:effort]）: {1!r}".format(label, value))
    for seg in (provider, *model.split("/")):
        if not seg or ":" in seg or any(ch.isspace() for ch in seg):
            raise RoleRoutesError("{0}: 非法值（段为空/含空白或冒号）: {1!r}".format(label, value))
    return value


def _validate_block(block: Any, where: str) -> dict[str, str]:
    if not isinstance(block, dict):
        raise RoleRoutesError("{0}: 绑定映射必须是映射: {1!r}".format(where, block))
    out: dict[str, str] = {}
    for locator, value in block.items():
        _validate_locator(locator, where)
        out[locator] = _validate_value(locator, value, where)
    return out


def load_role_routes(repo_root: Path, env: str) -> dict[str, str]:
    """合并 common + envs[env]（env 覆盖 common）→ {完整 locator: Provider/model[:effort]}。

    env 必须是基础环境名（home/work/worklite/wfh）；复合 env 名（如 work-offline-gui）
    不在本seam接受，调用方自行拆出 location 基名。
    """
    if env not in ENVS:
        raise RoleRoutesError("未知环境: {0!r}（合法: {1}）".format(env, _ENV_HELP))
    path = Path(repo_root) / ROLES_RELPATH
    if not path.is_file():
        raise FileNotFoundError("roles.yml 缺失: {0}".format(path))
    text = path.read_text(encoding="utf-8")
    _check_duplicate_keys(text)
    try:
        doc = yaml_compat.safe_load(text)
    except RoleRoutesError:
        raise
    except Exception as exc:  # noqa: BLE001 — 解析失败统一转 RoleRoutesError
        raise RoleRoutesError("roles.yml YAML 解析失败: {0}".format(exc)) from exc
    if not isinstance(doc, dict):
        raise RoleRoutesError("roles.yml 顶层必须是映射（仅 common/envs）: {0!r}".format(doc))
    top = set(doc)
    if top != _TOP_KEYS:
        raise RoleRoutesError(
            "roles.yml 顶层键必须恰为 common/envs（缺 {0}，多 {1}）".format(
                sorted(_TOP_KEYS - top), sorted(top - _TOP_KEYS)
            )
        )
    merged = _validate_block(doc["common"], "common")
    envs = doc["envs"]
    if not isinstance(envs, dict):
        raise RoleRoutesError("envs 必须是映射（env → 绑定映射）: {0!r}".format(envs))
    for env_name, block in envs.items():
        if not isinstance(env_name, str) or env_name not in ENVS:
            raise RoleRoutesError("envs 含非法键: {0!r}（合法: {1}）".format(env_name, _ENV_HELP))
        overrides = _validate_block(block, "envs.{0}".format(env_name))
        if env_name == env:
            merged.update(overrides)
    return merged
