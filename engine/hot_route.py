"""hot_route — 热路由 overlay 的本地状态契约（Python 执行器唯一写者 / relay 请求 seam 只读）。

契约（schema_version=1，文件 `<state_dir>/hot-route.json`，mode 0600）：:

    {"schema_version":1,"revision":<int >=1>,"written_at":"<ISO8601>",
     "entries":[{"carrier":"a6api","source_model":"deepseek-v4.1-flash-1017",
       "role":"*"|"<role>","target_station":"bytecat","target_provider":"ByteCat",
       "target_model":"...","target_wire":"...","canonical_model":"...",
       "reason":"...","evidence_refs":["..."],"opened_at":"...","expires_at":"...",
       "fallback_targets":[{"target_station":"humanwill","target_provider":"HumanWill",
         "target_model":"...","target_wire":"..."}]}]}

`fallback_targets`（可选，最多 1 条）是**同一模型**的次选目标：子项恰好四个目标字段
（`target_station/target_provider/target_model/target_wire`，全为非空字符串），不得嵌套
`fallback_targets`、不得自带 `opened_at/expires_at/evidence_refs/canonical_model/role`
——这些**全部继承父条目**（子项与父条目同 role="*"、同 canonical、同有效期与证据）。
子项必须与主目标不同（四元组不同且 `target_station` 不同：同站备用共享同一站级保护与
凭据，不构成换站）。relay 在**上游调用前**按「primary → fallback」依次尝试；缺失该字段
= 单目标语义（与旧档逐字段、逐 finding 完全一致）。

不变量：
① 身份键 `(carrier, source_model, role)` 唯一——重复键**拒绝发布**（不许 last-wins，
   否则同一请求面会有两个互斥目标、读回也无法自证）。
② **只有 `role="*"` 可发布**：条目 `canonical_model` 必须逐字等于 `source_model`
   与 `target_model`（strip 后字符串相等，**不做别名/变体模糊匹配**）。因此热 overlay
   **只能表达同模型换站**，永远无法表达跨模型换路。
   具体 role 条目（无论是否跨模型、无论调用方给什么 allowlist）一律在校验阶段失败、
   **零写入**：OMP 扩展没有请求头钩子，`x-dotai-role` 无法被证明在真实 OMP→Magpie→relay
   链路存活（见 `validate_entry`），按无法证实的身份热改派等于给错请求换模型。
   冷路径的显式 role 绑定（模板改写 + setup 读回，见 `billing_switch`）**不受此限**。
③ 发布 = 全量校验 → 同目录 tmp + `os.replace` 原子写（0600）→ **读回比对**
   （revision + 条目数 + 身份键序列 + **每条条目的完整 payload**）。只比身份键无法
   发现「同键不同目标」的写回（并发发布/旧档回滚），所以目标字段逐条比对，任何差异
   → `ok=False`，绝不宣称发布成功；`fallback_targets` 子项也在 payload 内，同 revision
   下偷换备用目标同样判红。
   读失败也不回滚写入（文件仍是完整的旧档或新档），由调用方按 fail-closed 处置。
④ revision 单调：上一版从现有文件（或 `revision_source`）读到的合法 revision 加一，
   文件缺失/损坏 → 1。损坏文件**绝不改写也绝不删除**（只有 publish 会覆盖，且那是新档）。
⑤ 一切读面（`load` / `active_entries` / `entry_for`）对坏状态只报告不抛异常：读面
   永远不会因为状态文件损坏而把请求面打挂。
"""
from __future__ import annotations

import datetime
import json
import os
from pathlib import Path

OVERLAY_NAME = "hot-route.json"
SCHEMA_VERSION = 1
# 与 relay `circuits.mjs::defaultBillingStateDir()` / `billing_events.state_dir()` 同源：
# MAGPIE_BILLING_STATE_DIR（relay 拒绝者）> BILLING_GUARD_STATE_DIR（卡片 hub）> 默认目录。
STATE_DIR_ENV_VARS = ("MAGPIE_BILLING_STATE_DIR", "BILLING_GUARD_STATE_DIR")
STATE_DIR_REL = (".local", "share", "dotai", "billing-guard")
FILE_MODE = 0o600
WILDCARD_ROLE = "*"

# 发布契约只认这些字段（未知键丢弃：状态文件是精确 schema，不是自由注记本）
ENTRY_FIELDS = (
    "carrier", "source_model", "role", "target_station", "target_provider",
    "target_model", "target_wire", "canonical_model", "reason", "evidence_refs",
    "opened_at", "expires_at", "fallback_targets",
)
TEXT_FIELDS = (
    "carrier", "source_model", "role", "target_station", "target_provider",
    "target_model", "target_wire", "canonical_model",
)
KEY_FIELDS = ("carrier", "source_model", "role")
# 次选目标（可选，最多 1 条）：恰好四个目标字段，其余（role/canonical/有效期/证据）
# 一律继承父条目——子项自己写这些字段 = 试图绕过父条目的身份与时间约束。
FALLBACK_FIELDS = ("target_station", "target_provider", "target_model", "target_wire")
FALLBACK_MAX = 1


# ---------------------------------------------------------------- 路径与时间

def _default_state_dir() -> Path:
    """慢层状态目录：MAGPIE_BILLING_STATE_DIR > BILLING_GUARD_STATE_DIR > ~/.local/share/dotai/billing-guard。"""
    for name in STATE_DIR_ENV_VARS:
        value = (os.environ.get(name) or "").strip()
        if value:
            return Path(value).expanduser()
    return Path.home().joinpath(*STATE_DIR_REL)


def overlay_path(state_dir=None) -> Path:
    """hot-route.json 绝对路径（state_dir 可注入 → 测试零触碰真实 HOME）。"""
    base = Path(state_dir).expanduser() if state_dir is not None else _default_state_dir()
    return base / OVERLAY_NAME


def parse_iso(value):
    """ISO8601 字符串 → UTC aware datetime；非字符串/非法 → None（不猜时间）。

    无时区后缀按 UTC 解释（与账本 `_now_dt` 对 naive datetime 的处置一致），
    末位 `Z` 归一成 `+00:00`（3.9/3.10 的 fromisoformat 不认 `Z`）。
    """
    if not isinstance(value, str):
        return None
    text = value.strip()
    if not text:
        return None
    try:
        stamp = datetime.datetime.fromisoformat(text.replace("Z", "+00:00"))
    except ValueError:
        return None
    if stamp.tzinfo is None:
        return stamp.replace(tzinfo=datetime.timezone.utc)
    return stamp.astimezone(datetime.timezone.utc)


def _now_dt(now) -> datetime.datetime:
    """now 归一成 UTC aware datetime（None=真实时钟；epoch 秒/毫秒；ISO 字符串）。"""
    if now is None:
        return datetime.datetime.now(datetime.timezone.utc)
    if isinstance(now, datetime.datetime):
        if now.tzinfo is None:
            return now.replace(tzinfo=datetime.timezone.utc)
        return now.astimezone(datetime.timezone.utc)
    if isinstance(now, bool):
        raise TypeError("now 不接受 bool")
    if isinstance(now, (int, float)):
        num = float(now)
        return datetime.datetime.fromtimestamp(
            num / 1000.0 if num > 1e12 else num, datetime.timezone.utc)
    stamp = parse_iso(now)
    if stamp is None:
        raise TypeError("now 必须是 None/datetime/epoch/ISO8601，得到 {0!r}".format(now))
    return stamp


def iso(now=None) -> str:
    """UTC ISO8601（秒级）——条目 opened_at/expires_at 与 written_at 的唯一格式来源。"""
    return _now_dt(now).isoformat(timespec="seconds")


def _text(value):
    """去空白字符串；None/空串 → None（键不区分「缺失」与「空白」）。"""
    if value is None:
        return None
    text = str(value).strip()
    return text or None


# ---------------------------------------------------------------- 条目契约

def entry_key(entry) -> tuple:
    """条目身份键 `(carrier, source_model, role)`；非对象 → 三个空串（绝不抛异常）。"""
    if not isinstance(entry, dict):
        return ("", "", "")
    return tuple(_text(entry.get(name)) or "" for name in KEY_FIELDS)


def _iso_problem(entry: dict, name: str, problems: list):
    """ISO 时间字段取值；缺失/非法 → 记 problem 并返回 None。"""
    raw = entry.get(name)
    if not isinstance(raw, str) or not raw.strip():
        problems.append("{0} 缺失或非 ISO8601 字符串: {1!r}".format(name, raw))
        return None
    stamp = parse_iso(raw)
    if stamp is None:
        problems.append("{0} 非法 ISO8601: {1!r}".format(name, raw))
    return stamp


def _fallback_targets_problems(entry: dict, problems: list) -> None:
    """`fallback_targets` 契约（最多 1 条、恰好四个目标字段、同模型、与主目标不同）。

    子项**不携带** role/canonical/opened_at/expires_at/evidence_refs：它们全部继承父条目
    （所以子项多出任何键都是问题——尤其嵌套 `fallback_targets` 与自带有效期/身份字段）。
    目标模型必须逐字等于父条目 canonical（role="*" 只能同模型换站）：子项换了模型就是
    跨模型热改派，而 relay 没有可信角色通道，只能按源模型的身份硬拒。
    与主目标的关系：四元组不得完全相同，`target_station` 也不得相同——同站「备用」既不
    构成换站，又共享同一站级保护/凭据集，只会把同一个故障点写两遍。
    """
    raw = entry.get("fallback_targets")
    if raw is None:
        return
    if not isinstance(raw, list):
        problems.append("fallback_targets 须为列表: {0!r}".format(raw))
        return
    if len(raw) > FALLBACK_MAX:
        problems.append("fallback_targets 最多 {0} 条（当前 {1} 条）".format(
            FALLBACK_MAX, len(raw)))
    primary = tuple(_text(entry.get(name)) for name in FALLBACK_FIELDS)
    canonical = _text(entry.get("canonical_model"))
    for idx, child in enumerate(raw):
        label = "fallback_targets[{0}]".format(idx)
        if not isinstance(child, dict):
            problems.append("{0}: 须为对象（目标四元组）: {1!r}".format(label, child))
            continue
        extra = sorted(set(child) - set(FALLBACK_FIELDS))
        if extra:
            problems.append(
                "{0}: 只允许 {1} 四个字段，多出 {2}（禁止嵌套 fallback_targets；"
                "role/canonical/有效期/证据一律继承父条目）".format(
                    label, "/".join(FALLBACK_FIELDS), extra))
        for name in FALLBACK_FIELDS:
            if _text(child.get(name)) is None:
                problems.append("{0}: {1} 缺失或为空（须为非空字符串）".format(label, name))
        values = tuple(_text(child.get(name)) for name in FALLBACK_FIELDS)
        if None in values:
            continue
        if values == primary:
            problems.append("{0}: 与主目标完全相同 {1!r}（备用目标必须是不同的目标）".format(
                label, values))
            continue
        if values[0] == primary[0]:
            problems.append(
                "{0}: target_station 与主目标相同 {1!r}（同站备用不构成换站，"
                "且与主目标共享同一站级保护/凭据）".format(label, values[0]))
        if canonical and values[2] != canonical:
            problems.append(
                '{0}: 只能同模型换站（target_model={1!r} 必须等于 canonical_model={2!r}）'
                .format(label, values[2], canonical))


def validate_entry(entry) -> list[str]:
    """条目校验 → 人类可读问题列表（空列表 = 通过）；非对象也只报告不抛异常。

    必填非空字符串：carrier/source_model/role/target_station/target_provider/
    target_model/target_wire/canonical_model；opened_at/expires_at 必须是合法 ISO8601
    且 expires_at > opened_at（过期条目发布即死条目，允许，但时间顺序必须自证）。

    **只接受 `role="*"`（同模型换站）**：`canonical_model` 必须逐字等于 `source_model`
    与 `target_model`（strip 后相等，不做别名/变体模糊匹配）。任何具体 role 条目——
    同模型还是跨模型、调用方给什么 allowlist——一律拒绝（零写入）：relay 只能靠
    `x-dotai-role` 命中具体 role，而该头未在真实 OMP→Magpie→relay 链路被证明存活，
    发布即死条目/错派；跨模型换路走冷路径显式 role 绑定（模板面，不经本文件）。

    可选 `fallback_targets`（最多 1 条）见 `_fallback_targets_problems`：子项只带四元组，
    其余继承父条目；缺失该键 = 单目标语义。
    """
    if not isinstance(entry, dict):
        return ["条目非对象（{0}）".format(type(entry).__name__)]
    problems = []
    for name in TEXT_FIELDS:
        if _text(entry.get(name)) is None:
            problems.append("{0} 缺失或为空（须为非空字符串）".format(name))
    if entry.get("reason") is not None and not isinstance(entry.get("reason"), str):
        problems.append("reason 须为字符串: {0!r}".format(entry.get("reason")))
    refs = entry.get("evidence_refs")
    if refs is not None and (
            not isinstance(refs, list)
            or not all(isinstance(ref, str) and ref.strip() for ref in refs)):
        problems.append("evidence_refs 须为非空字符串列表: {0!r}".format(refs))

    opened = _iso_problem(entry, "opened_at", problems)
    expires = _iso_problem(entry, "expires_at", problems)
    if opened is not None and expires is not None and expires <= opened:
        problems.append("expires_at 必须晚于 opened_at（opened_at={0!r}, expires_at={1!r}）".format(
            entry.get("opened_at"), entry.get("expires_at")))

    role = _text(entry.get("role"))
    canonical = _text(entry.get("canonical_model"))
    if role == WILDCARD_ROLE:
        # wildcard 只能表达同模型：逐字相等，不做别名/变体模糊匹配
        for name in ("source_model", "target_model"):
            other = _text(entry.get(name))
            if canonical and other and canonical != other:
                problems.append(
                    'role="*" 要求 canonical_model == {0}（canonical_model={1!r}, {0}={2!r}）'
                    .format(name, canonical, other))
    elif role:
        # 具体 role：热 overlay 面结构性关闭（跨模型热路由 contingency）。不认任何 allowlist：
        # 没有任何配置能把这条开关打开，唯一路径是真实链路 header 证据 + 改本文件常量。
        problems.append(
            '热 overlay 只接受 role="*"（同模型换站）：具体 role {0!r} 一律拒绝发布——'
            "x-dotai-role 未在真实 OMP→Magpie→relay 链路证明存活，无法证实的角色热改派"
            "等于给错请求换模型；跨模型换路请用冷路径显式 role 绑定".format(role))

    _fallback_targets_problems(entry, problems)
    return problems


def _normalize_fallback_targets(value) -> list[dict]:
    """`fallback_targets` 落盘形态：只留四个目标字段、逐项去空白；空/坏形态 → []。

    与 `validate_entry` 同一套字段白名单：子项任何额外键都不落盘（坏形态进不来；
    `publish` 只在全量校验通过后才规范化，所以这里仅需处理合法形状 + 空列表）。
    """
    if not isinstance(value, list):
        return []
    out = []
    for child in value:
        if not isinstance(child, dict):
            continue
        item = {}
        for name in FALLBACK_FIELDS:
            if name not in child:
                continue
            raw = child[name]
            item[name] = raw.strip() if isinstance(raw, str) else raw
        out.append(item)
    return [item for item in out if item]


def normalize_entry(entry: dict) -> dict:
    """落盘形态：只留契约字段；字符串去空白、evidence_refs/fallback_targets 逐项规范化。

    这是唯一的条目规范化实现：`publish` 的读回比对与 `billing_switch._overlay_signature`
    的幂等判据都必须用它，否则同一份条目会因为空白/子项键序被算成「内容变了」。
    """
    out = {}
    for name in ENTRY_FIELDS:
        if name not in entry:
            continue
        value = entry[name]
        if name in TEXT_FIELDS or name in ("reason", "opened_at", "expires_at"):
            value = value.strip() if isinstance(value, str) else value
        elif name == "evidence_refs" and isinstance(value, list):
            value = [ref.strip() if isinstance(ref, str) else ref for ref in value]
        elif name == "fallback_targets":
            value = _normalize_fallback_targets(value)
            if not value:
                continue
        out[name] = value
    return out


# 兼容旧名（模块内/旧调用方曾用私有名）：唯一实现仍是 normalize_entry。
_normalize_entry = normalize_entry


# ---------------------------------------------------------------- 读面

def _read_doc(path: Path):
    """只读解析 → (doc, error)：缺失/不可读/非法 JSON/schema 不符一律 (None, 原因)。

    绝不写入、绝不删除、绝不「修复」文件——坏状态由调用方按 fail-closed 处置。
    """
    try:
        text = path.read_text(encoding="utf-8")
    except FileNotFoundError:
        return None, "hot-route.json 不存在（{0}）".format(path)
    except OSError as exc:
        return None, "hot-route.json 不可读: {0}（{1}）".format(path, exc)
    try:
        doc = json.loads(text)
    except ValueError as exc:
        return None, "hot-route.json 非法 JSON: {0}（{1}）".format(path, exc)
    if not isinstance(doc, dict):
        return None, "hot-route.json 顶层非对象: {0}".format(path)
    if doc.get("schema_version") != SCHEMA_VERSION:
        return None, "hot-route.json schema_version 非 {0}: {1!r}（{2}）".format(
            SCHEMA_VERSION, doc.get("schema_version"), path)
    revision = doc.get("revision")
    if isinstance(revision, bool) or not isinstance(revision, int) or revision < 1:
        return None, "hot-route.json revision 非法（须为 >=1 的整数）: {0!r}".format(revision)
    written_at = doc.get("written_at")
    if not isinstance(written_at, str) or parse_iso(written_at) is None:
        return None, "hot-route.json written_at 非法（须为 ISO8601）: {0!r}".format(written_at)
    entries = doc.get("entries")
    if not isinstance(entries, list) or not all(isinstance(e, dict) for e in entries):
        return None, "hot-route.json entries 非法（须为对象列表）: {0}".format(path)
    return doc, None


def _readback(path: Path):
    """发布后读回（独立一层：执行面/测试可在此打桩模拟读回失败 → honest readback）。"""
    return _read_doc(path)


def load(state_dir=None) -> dict:
    """读 overlay → {"ok","doc","error","path"}；坏状态 ok=False/doc=None，文件原样保留。"""
    path = overlay_path(state_dir)
    doc, error = _read_doc(path)
    return {"ok": doc is not None, "doc": doc, "error": error, "path": str(path)}


def active_entries(doc, now=None) -> list[dict]:
    """未过期条目（`expires_at <= now` 剔除，其余原样保序）；坏 doc → []，绝不抛异常。

    过期判定用 `expires_at <= now` 的闭区间：到期那一刻即失效，relay 与 Python 同口径。
    """
    if not isinstance(doc, dict):
        return []
    entries = doc.get("entries")
    if not isinstance(entries, list):
        return []
    try:
        stamp = _now_dt(now)
    except TypeError:
        return []
    out = []
    for entry in entries:
        if not isinstance(entry, dict):
            continue
        expires = parse_iso(entry.get("expires_at"))
        if expires is None or expires <= stamp:
            continue
        out.append(entry)
    return out


def entry_for(doc, *, carrier, source_model, role, now=None):
    """按 (carrier, source_model) 精确取生效条目；具体 role 胜过 `*`，过期 → None。

    role 为 None/空白（无 `x-dotai-role` 头）时只认 `*` 条目——**绝不按裸 model 猜角色**。
    """
    want_carrier = _text(carrier)
    want_model = _text(source_model)
    if not want_carrier or not want_model:
        return None
    want_role = _text(role)
    best = None
    for entry in active_entries(doc, now=now):
        if _text(entry.get("carrier")) != want_carrier:
            continue
        if _text(entry.get("source_model")) != want_model:
            continue
        entry_role = _text(entry.get("role"))
        if entry_role == want_role and want_role:
            return entry
        if entry_role == WILDCARD_ROLE and best is None:
            best = entry
    return best


# ---------------------------------------------------------------- 写面（唯一写者）

def _atomic_write_json(path: Path, doc: dict, mode: int = FILE_MODE) -> None:
    """原子写 JSON：同目录 tmp（0600）→ os.replace；读者只看到完整旧档或完整新档。"""
    path.parent.mkdir(parents=True, exist_ok=True)
    tmp = path.with_name("{0}.tmp.{1}".format(path.name, os.getpid()))
    try:
        tmp.write_text(json.dumps(doc, ensure_ascii=False, indent=2) + "\n", encoding="utf-8")
        os.chmod(tmp, mode)
        os.replace(tmp, path)
    finally:
        if tmp.exists():
            try:
                tmp.unlink()
            except OSError:
                pass


def _prev_revision(path: Path, revision_source) -> int:
    """上一版 revision（0=缺失/损坏/未知）：revision_source > 现有文件，非法值一律按未知。"""
    doc = None
    if revision_source is None:
        doc, _err = _read_doc(path)
    elif isinstance(revision_source, bool):
        doc = None
    elif isinstance(revision_source, int):
        return revision_source if revision_source > 0 else 0
    elif isinstance(revision_source, dict):
        # 也接受 load() 的返回包（{"ok","doc","error","path"}）
        if "entries" not in revision_source and "doc" in revision_source:
            doc = revision_source.get("doc")
        else:
            doc = revision_source
    else:
        doc, _err = _read_doc(Path(str(revision_source)).expanduser())
    if not isinstance(doc, dict):
        return 0
    revision = doc.get("revision")
    if isinstance(revision, bool) or not isinstance(revision, int) or revision < 1:
        return 0
    return revision


def publish(entries, *, state_dir=None, now=None, revision_source=None) -> dict:
    """原子发布 overlay → {"ok","revision","readback_ok","errors","path"}。

    顺序固定：全量校验（**只接受 role="*" 同模型条目**；具体 role 一律拒绝，无 allowlist
    逃生口）→ 身份键查重 → revision 递增 → 写 → 读回比对（revision + 条目数 + 身份键序列
    + 每条完整 payload）。
    任何一步失败都 `ok=False` 并写明原因；校验/查重失败**零写入**，
    写成功但读回失败时文件已完整落地（原子），由调用方 fail-closed 处置。
    `revision_source`：上一版来源（int=显式已知 revision、路径、doc 或 load() 返回包）；
    缺省读现有文件，缺失/损坏 → revision=1。revision 恒为上一版 +1（不做幂等跳过）。
    """
    path = overlay_path(state_dir)
    result = {"ok": False, "revision": None, "readback_ok": False, "errors": [],
              "path": str(path)}
    if not isinstance(entries, (list, tuple)):
        result["errors"].append("entries 须为列表: {0}".format(type(entries).__name__))
        return result

    try:
        stamp = _now_dt(now)
    except TypeError as exc:
        result["errors"].append("now 非法: {0}".format(exc))
        return result

    errors = []
    clean = []
    for idx, entry in enumerate(entries):
        problems = validate_entry(entry)
        if problems:
            errors.extend("entries[{0}]: {1}".format(idx, problem) for problem in problems)
            continue
        clean.append(_normalize_entry(entry))
    if errors:
        result["errors"] = errors
        return result

    seen = {}
    for idx, entry in enumerate(clean):
        key = entry_key(entry)
        if key in seen:
            errors.append("entries[{0}] 与 entries[{1}] 身份键重复 {2!r}（重复键拒绝发布，"
                          "不允许 last-wins）".format(idx, seen[key], key))
            continue
        seen[key] = idx
    if errors:
        result["errors"] = errors
        return result

    revision = _prev_revision(path, revision_source) + 1
    doc = {
        "schema_version": SCHEMA_VERSION,
        "revision": revision,
        "written_at": iso(stamp),
        "entries": clean,
    }
    try:
        _atomic_write_json(path, doc)
    except OSError as exc:
        result["errors"].append("写入失败: {0}（{1}）".format(path, exc))
        return result
    result["revision"] = revision

    back, error = _readback(path)
    if back is None:
        result["errors"].append("读回失败：{0}".format(error or "unknown"))
        return result
    diffs = []
    if back.get("revision") != revision:
        diffs.append("revision 读回 {0!r}，期望 {1}".format(back.get("revision"), revision))
    back_entries = back.get("entries")
    if not isinstance(back_entries, list):
        diffs.append("读回 entries 非列表")
    elif len(back_entries) != len(clean):
        diffs.append("读回条目数 {0}，期望 {1}".format(len(back_entries), len(clean)))
    else:
        want = [entry_key(entry) for entry in clean]
        got = [entry_key(entry) for entry in back_entries]
        if want != got:
            diffs.append("读回身份键序列不一致: {0!r} ≠ {1!r}".format(got, want))
        # 身份键相同 ≠ 同一份档：目标站/模型/wire/有效期任一被换掉（并发发布、旧档回滚、
        # 外部写者）都必须判红，否则「同键不同目标」会被 readback_ok 洗成发布成功。
        for idx, (back_entry, clean_entry) in enumerate(zip(back_entries, clean)):
            if not isinstance(back_entry, dict):
                diffs.append("读回 entries[{0}] 非对象: {1!r}".format(idx, back_entry))
                continue
            if back_entry == clean_entry:
                continue
            fields = [name for name in ENTRY_FIELDS
                      if back_entry.get(name) != clean_entry.get(name)]
            extra = sorted(set(back_entry) - set(ENTRY_FIELDS))
            detail = "/".join(fields) or "未知"
            if extra:
                detail += "，契约外字段 {0}".format(extra)
            diffs.append("读回 entries[{0}] payload 不一致（{1}）: {2!r} ≠ {3!r}".format(
                idx, detail, back_entry, clean_entry))
    if diffs:
        result["errors"].extend("读回失败：{0}".format(diff) for diff in diffs)
        return result
    result["readback_ok"] = True
    result["ok"] = True
    return result
