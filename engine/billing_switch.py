#!/usr/bin/env python3
"""billing_switch — BILLGUARD 分层账单防护执行器（**零网络**）。

决策面（gate → role_swap/station_swap/breaker）在 billing_guard，执行面分两级：
`billing_autopilot.execute_switches()` 管预算/幂等/回滚记账，本模块只提供**真的
落地**的 switch_fn（零 HTTP：不碰 A6API 控制台、不碰 magpie 进程、不发探测）。

switch_fn 契约（注入 billing_autopilot.execute_switches）：
    fn(spec) -> {"ok": bool, "steps": [str], "error": str|None,
                 "before": dict|None, "after": dict|None,
                 "changed": bool, "applied": bool, "readback_ok": bool}
    · `changed`：本次是否真的写了文件（模板/circuits/hot-route）；no_change 与 dry_run 恒 False；
    · `readback_ok`：读回断言是否**实际执行并通过**（未跑读回=False，绝不默认乐观值）；
    · `applied`：`ok ∧ changed ∧ readback_ok`——只有这三者同时成立才算「切换生效」。
      零编辑（已是目标态）/dry_run/仅在 run_setup=False 下写了模板 → applied=False，
      不占成功冷却、不进执行台账（`billing_autopilot._switch_applied` 严格契约同源）。
    spec = {"kind": "role_swap"|"station_swap"|"breaker",
            "model"|"station_id"|"supplier"|"provider_id"|"scope"|"reason"|
            "evidence_ref"|"role_locator"|"target"|"channel_ids"|"allow"|"ttl_s"|
            "expires_at",
            "surface": "hot_route", "overlay_entries": [entry, ...],  # 热 overlay 面
            "revert": [{"kind": "circuit"|template-entry, ...}]}   # revert 回滚面
    role_locator = {"path", "kind": "role"|"agent", "name", "parent"}
    target = {"provider_id": <models.yml 块名>, "model", "semantics"?}

三种落地面（一次动作只作用于一种，绝不混写）：
- **模板面**（role_swap / station_swap）：动作身份由决策面（gate）给定，执行面**只改
  `role_locator` 精确匹配的单个绑定**（`modelRoles.<name>` 或
  `<parent>.agentModelOverrides.<name>`；parent=`task` 的 agent 面按 agent 名定位），
  **原样落到 `target`**（provider+model，只做 models.yml 注册校验）——绝不重跑替代
  挑选、也绝不按 model 扫全表自选角色；缺 locator/target、locator 不匹配、target
  未登记一律明示失败（零写入）。role 由 `role_locator.name` 派生。station_swap 必须
  带 model（同模型跨站，target 须与源模型 wire 等价）。
  **落地面 = roles.yml 集中表的 `envs.<env_base>.<locator>` 覆盖面**：绑定读取真源
  唯一是 `load_role_routes`（common + envs.<base> 合并，完整 locator 为键）；四个
  config 模板不再是角色绑定读取源。写入只动当前 base env 的覆盖键——目标值等于
  common 声明值时**删除**该 env 覆盖（有效值回落 common），`common` 段与其它 env
  段绝不写；继承 common 的绑定写独立 env 覆盖、不改 common。setup 仍用
  `last_setup_env()` 的**完整模式**（composite env 不得退化成 base 就跑 setup）。
- **电路面**（breaker）：**不动任何模板、不跑 setup、不改共享 models.yml**。
  原子发布 `state_dir/circuits.json`（契约 §5：schema_version=2 + 单调 revision +
  entries），relay 请求 seam（`cache_breaker.checkBillingCircuit`）读它并返回结构化
  429 → fail-closed 止付。breaker 的 revert = 同 scope+目标置 `state="released"`
  （保留历史条目，不恢复任何模板）。
- **热 overlay 面**（`surface="hot_route"`）：**不动任何模板、不跑 setup、不写 circuits**。
  只原子发布 `state_dir/hot-route.json`（schema_version=1 + 单调 revision + entries，
  0600），relay 请求 seam 在 cache/电路判据**之前**按 `(carrier, source_model, role)`
  命中条目，把上游 body 的 model 热改成 `target_wire` 并换用目标 manifest 的连接/凭据；
  请求**不重放**。条目**全量发布**（不是增量合并）；与当前生效集合逐字段相同 → 幂等
  零写入（不涨 revision、不占成功冷却）。**只有 `role="*"` 可发布且只表达同模型**
  （canonical == source == target）；任何具体 role 条目（含回退表 allowlist 内角色）
  一律零写入失败——`x-dotai-role` 头未在真实 OMP→Magpie→relay 链路证明存活，
  跨模型换路只走冷路径显式 role 绑定（模板面）。旧档里不合契约的条目在合并时被剔除。
  条目可带**最多 1 条** `fallback_targets`（同模型次选目标，四元组子项继承父条目的
  role/canonical/有效期/证据）：子项与主目标一样过完整目标可达性读回（manifest/凭据/
  协议族/能力/身份别名），解析出的 `target_wire` 写回子项；读回比对覆盖子项逐字段
  （同 revision 下偷换备用目标同样判红）。

写入纪律：
- 模板面：先全量在内存里渲染所有目标文件（任一绑定定位失败/不唯一/现值与计划不符 →
  SwitchError，**此时零写入**）；逐文件 `<name>.bak.<ts>` 备份 → 同目录 tmp +
  os.replace 原子写；run_setup 时调 `python3 scripts/setup.py <完整env> --quick`，
  rc!=0 或读回断言失败 → 从备份**全量回滚**模板并 ok=False。
- 电路面：读 → 合并 → 同目录 tmp + os.replace（0600）；同证据重复发布**幂等**
  （不涨 revision、零写入）；`circuits.json` 损坏/形态非法 → SwitchError（绝不静默
  覆盖，否则等于把已生效的熔断洗掉）。
- revert 白名单：只允许「roles.yml 集中表」的 resolved 路径（与写入面同源）；仓库外、
  含 `..`、`models.yml`/config 模板、未知 locator 一律零写入失败。绑定回滚同走结构化
  键更新（目标值等于 common 声明值 → 删 env 覆盖），非角色编辑仍走行级 `_set_locator`。
- 热 overlay 面：先全量校验条目（契约字段/时间序/`role="*"` 同模型，任何一条不合法 →
  SwitchError，**零写入**）→ 逐条目标可达性读回（manifest 含模型 + `manifest.id` 等于
  目标站 + 自有凭据 + 协议族/能力/身份别名）→ 读现有档算 before → 与生效集合比对 →
  同目录 tmp + os.replace（0600）→ 读回比对 revision 与身份键序列；发布失败/读回不符 →
  **前态恢复**（见下）→ ok=False 且 `changed=False`（不占成功冷却）。
- 热 overlay 前态恢复（`hot_route.publish` 只保证「原子且契约完整」，不负责回滚：
  读回不符时文件里已是新档）：relay 的 revision **只增**（`provider.mjs::loadOverlayDoc`
  同值/回退一律保 last-good，删档 = 无 overlay），所以「把文件改回旧 revision」在请求面上
  等于没改——恢复只能**前向补偿**：发布前快照 → 读回未通过时用更高 revision 把前态条目
  重新发布（前态不存在/不可解析 → 把本次落地的档**移入系统废纸篓**，relay 回到源路由；
  删除红线：绝不 `unlink`/`rm`，废纸篓不可用就保留档并把失败外显）。并发/外部写者
  已推进到更晚状态时**绝不覆盖**（用旧状态抹掉更新状态比留着失败档更危险），只外显跳过。

读回断言（模板面，五源同一断言；任一「不符」→ 回滚模板 + ok=False）：
1. setup 产物 `magpie/generated/<env>/routes.json` 中存在 source 指向被改绑定的路由，
   `_split_ref` 拆出目标 effort 后**分别比对** `source_ref`（`Provider/model`，不带
   effort）与 `effort`（独立字段）；
2. `gateway_ref` 与已发布组/例外具体引用：组形态核对已发布组（generated
   具体模型引用 `MP/<uid>/<模型段>` 等于目标（2026-11-21 用户裁定取消角色组，
   role 必须映射到明确模型）；
3. 目标 provider 的 generated 插件 manifest 存在且含该模型（relay 暴露名口径）；
4. live Magpie 配置目录的投影软链（providers/settings/plugins.json）解析目标落在**本次**
   generated 目录（指向别的 env/手工文件 = 不符）；
5. OMP catalog 实际键：consumer 的 `~/.omp/agent/models.yml` 的 MP 模型表含该绑定实际
   使用的键 `<carrier uid>/<模型段>`。
   环境本身不具备该面（未投影插件 / live 目录无软链 / consumer 无 MP 块）→ 记「不适用」
   并跳过；显式 `readback_skip` 注入的项也跳过并写明原因（默认严格，不隐式跳过）。
- 电路面：重新解析 `circuits.json` 断言 revision 与条目 state 已落地。
- 热 overlay 面：`hot_route.publish` 内部读回 `hot-route.json` 断言 revision 与身份键
  序列；读回不符 → `readback_ok=False` → 本次不算 applied，并在同一调用内做前态恢复
  （失败要外显：恢复不成功时 error 追加「前态恢复失败」，由调用方 fail-closed 处置）。
"""
from __future__ import annotations

import datetime
import json
import os
import re
import shutil
import subprocess
import sys
import time
from pathlib import Path

try:
    from . import find_repo_root as _find_repo_root
except ImportError:
    def _find_repo_root(start: str | Path | None = None) -> Path:
        cur = Path(start or __file__).resolve()
        cur = cur.parent if cur.is_file() else cur
        for cand in (cur, *cur.parents):
            if (cand / "profiles" / "components.json").is_file():
                return cand
        raise FileNotFoundError(f"未找到仓库根目录（缺少 profiles/components.json），起点: {cur}")

REPO_ROOT = _find_repo_root(__file__)
if str(REPO_ROOT) not in sys.path:
    sys.path.insert(0, str(REPO_ROOT))

from scripts.libs.role_routes import EFFORT_SUFFIXES as ROLE_EFFORT_SUFFIXES  # noqa: E402
FALLBACK_REL = "profiles/omp/billing-route-fallback.json"
MODELS_REL = "profiles/omp/models.yml"

SWITCH_KINDS = ("role_swap", "station_swap", "breaker")
# 第三落地面：热 overlay（`surface="hot_route"` → 只写 state_dir/hot-route.json）
OVERLAY_SURFACE = "hot_route"
OVERLAY_MODE = "overlay"
# 慢层电路状态面（relay 请求 seam 的只读输入；慢层唯一写者就是本模块/runner）
CIRCUITS_NAME = "circuits.json"
CIRCUITS_SCHEMA_VERSION = 2
# 与 relay circuits.mjs 的 defaultBillingStateDir 同一开关（两进程必须看同一份状态）
STATE_DIR_ENV = "MAGPIE_BILLING_STATE_DIR"
STATE_DIR_REL = (".local", "share", "dotai", "billing-guard")
BREAKER_SCOPES = ("channel", "supplier", "model", "station", "global")
# channel/supplier 级电路只有本地快照能关联 channel 的 A6API 才成立（契约 §4.3）
A6API_STATION = "a6api"
# 价差类电路到期退到 unverified_release（计划 §3.6：10min）；资金类有界保持 6h
PRICE_CIRCUIT_TTL_S = 600.0
# 非价格、非按日封顶的**其他**电路（state_hold / post_switch_ineffective / overlay_publish_failed
# / no_viable_alternative …）的保持期。旧实现给 None（永久）→ relay F11 永远不触发观察 →
# 该路由被无限期 429（2026-11-18 gpt-6.1-sol 死锁 26h 实证）。保持期取 1h：足够覆盖
# 「切换后观察窗 + 账单滞后」，又不至于让一次误判长时间压制真实流量。
HOLD_CIRCUIT_TTL_S = 3600.0
PRICE_REASON_HINTS = ("price", "drift", "cost")
# 资金类理由：**有界**保持（`circuit_fund_ttl_s`，默认 6h）——同站新鲜正余额可提前
# 释放，到期仍走 F11 一次真实观察；绝不再写永久（expires_at=null）条目。
# 只列已知的资金/额度词根。
FUND_REASON_HINTS = ("runway", "balance", "insufficient", "debt", "quota",
                     "budget")
# v2 回退表 policy 缺项默认（计划 §4.1）
DEFAULT_POLICY = {
    "cross_model_allow": {"task": ["glm-5.3", "deepseek-v4.1-flash-1017", "glm-5.3-flash"]},
    "ordinary_per_route_day": 1,
    "ordinary_global_day": 3,
    "price_evidence_ttl_s": 86400,
    "balance_ttl_s": 7200,
}
# 候选语义：equivalent=wire 等价（同 id 或已登记别名）；variant=异模型/带日期变体
CANDIDATE_SEMANTICS = ("equivalent", "variant")
# 绑定定位、模板扫描与 roles.yml 行级结构化更新已抽离至 switch_roles.py。
from . import switch_roles as _switch_roles
from .switch_roles import (
    EFFORT_SUFFIXES,
    LOCATOR_KINDS,
    SwitchError,
    _KEY_RE,
    _VALUE_RE,
    _binding_locator_path,
    _bindings_of,
    _describe,
    _get_locator,
    _locator,
    _locator_match,
    _locator_parts,
    _locator_path,
    _norm_effort,
    _roles_apply,
    _roles_effective_line,
    _roles_scan,
    _set_locator,
    _significant,
    _spec_locator,
    _split_ref,
    _split_value,
)


def _roles_update_binding(text: str, env_base: str, locator: str, new_value: str):
    return _switch_roles._roles_update_binding(
        text, env_base, locator, new_value, roles_apply_fn=_roles_apply
    )


# ---------------------------------------------------------------- 回退表面

def _norm_policy(raw) -> dict:
    """policy 缺项回默认（计划 §4.1）：只认已登记键，类型错 → 明示失败不猜值。"""
    out = dict(DEFAULT_POLICY)
    out["cross_model_allow"] = {k: list(v) for k, v in DEFAULT_POLICY["cross_model_allow"].items()}
    if raw is None:
        return out
    if not isinstance(raw, dict):
        raise SwitchError("回退表 policy 非对象: {0!r}".format(raw))
    for key in ("ordinary_per_route_day", "ordinary_global_day",
                "price_evidence_ttl_s", "balance_ttl_s", "circuit_price_ttl_s",
                "circuit_hold_ttl_s", "circuit_fund_ttl_s"):
        if key not in raw:
            continue
        val = raw[key]
        if isinstance(val, bool) or not isinstance(val, (int, float)) or val <= 0:
            raise SwitchError("回退表 policy.{0} 非法: {1!r}".format(key, val))
        out[key] = int(val)
    if "cross_model_allow" in raw:
        allow = raw["cross_model_allow"]
        if not isinstance(allow, dict):
            raise SwitchError("回退表 policy.cross_model_allow 非对象: {0!r}".format(allow))
        table = {}
        for role, models in allow.items():
            if not isinstance(models, list) or not all(isinstance(m, str) and m for m in models):
                raise SwitchError(
                    "回退表 policy.cross_model_allow[{0!r}] 非模型名列表: {1!r}".format(role, models))
            table[str(role)] = list(models)
        out["cross_model_allow"] = table
    if "cross_model_roles" in raw:
        # 与 billing_autopilot.layer_policy 同口径：声明了就以声明为准（空表 = 显式关闭）。
        # 注意：该键只是**加载/外显契约**（gate/autopilot 的冷路径 L3 用），热 overlay 面
        # 不再消费它——热 overlay 只接受 role="*"，任何具体 role 条目零写入失败。
        roles = raw["cross_model_roles"]
        if not isinstance(roles, (list, tuple)) or not all(
                isinstance(r, str) and r.strip() for r in roles):
            raise SwitchError("回退表 policy.cross_model_roles 非角色名列表: {0!r}".format(roles))
        out["cross_model_roles"] = [r.strip() for r in roles]
    # 其余键（未来扩展/人工注记）忽略：加载器只暴露已登记契约键
    return out


def load_fallback(path=None) -> dict:
    """读 BILLGUARD 路由回退表（profiles/omp/billing-route-fallback.json）。

    返回 {"schema_version": int, "migrated_from_v1": bool, "roles": {...},
    "models": {...}, "stations": {station_id: {provider_ids, aliases,
    global_breakable}}, "policy": {...}, "path": str}。
    - v2（当前形态）：stations/policy 直读，缺项回默认；
    - v1（旧文件）：stations/policy 回默认并置 migrated_from_v1=True——**不盲信旧顺序**
      （v1 候选没有 semantics/price_source 声明，自动换路会因「无 wire 等价证明」拒绝）；
    - 未知顶层键忽略（向前兼容人工注记）；坏 JSON/顶层非对象 → SwitchError。
    """
    p = Path(path) if path is not None else REPO_ROOT / FALLBACK_REL
    try:
        data = json.loads(p.read_text(encoding="utf-8"))
    except OSError as exc:
        raise SwitchError("回退表不可读: {0}（{1}）".format(p, exc)) from exc
    except ValueError as exc:
        raise SwitchError("回退表非法 JSON: {0}（{1}）".format(p, exc)) from exc
    if not isinstance(data, dict):
        raise SwitchError("回退表顶层非对象: {0}".format(p))
    raw_version = data.get("schema_version")
    version = raw_version if isinstance(raw_version, int) and not isinstance(raw_version, bool) else 1
    stations = data.get("stations")
    staged = {}
    if isinstance(stations, dict):
        for sid, decl in stations.items():
            if not isinstance(decl, dict):
                raise SwitchError("回退表 stations[{0!r}] 非对象: {1!r}".format(sid, decl))
            provider_ids = decl.get("provider_ids") or []
            aliases = decl.get("aliases") or {}
            if not isinstance(provider_ids, list) or not all(isinstance(x, str) for x in provider_ids):
                raise SwitchError("回退表 stations[{0!r}].provider_ids 非法".format(sid))
            if not isinstance(aliases, dict):
                raise SwitchError("回退表 stations[{0!r}].aliases 非对象".format(sid))
            clean_aliases = {}
            for req_model, wires in aliases.items():
                if not isinstance(wires, list) or not all(isinstance(x, str) and x for x in wires):
                    raise SwitchError(
                        "回退表 stations[{0!r}].aliases[{1!r}] 非 wire 列表".format(sid, req_model))
                clean_aliases[str(req_model)] = list(wires)
            staged[str(sid).lower()] = {
                "provider_ids": list(provider_ids),
                "aliases": clean_aliases,
                "global_breakable": decl.get("global_breakable") is True,
            }
    roles = data.get("roles")
    models = data.get("models")
    denylist = {"stations": [], "suppliers": [], "channels": []}
    if "denylist" in data:
        raw_denylist = data["denylist"]
        if not isinstance(raw_denylist, dict) or set(raw_denylist) - set(denylist):
            raise SwitchError("回退表 denylist 须为 stations/suppliers/channels 对象")
        for key in denylist:
            values = raw_denylist.get(key, [])
            if not isinstance(values, list):
                raise SwitchError("回退表 denylist.{0} 非列表: {1!r}".format(key, values))
            for value in values:
                valid = (isinstance(value, int) and not isinstance(value, bool)
                         and value > 0) if key == "channels" else (
                             isinstance(value, str) and bool(value.strip()))
                if not valid:
                    raise SwitchError("回退表 denylist.{0} 非法值: {1!r}".format(key, value))
            denylist[key] = list(values)
    return {
        "schema_version": version,
        "migrated_from_v1": version < 2,
        "roles": roles if isinstance(roles, dict) else {},
        "models": models if isinstance(models, dict) else {},
        "stations": staged,
        "policy": _norm_policy(data.get("policy")),
        "denylist": denylist,
        "path": str(p),
    }


# ---------------------------------------------------------------- 电路状态面

def _default_state_dir() -> Path:
    """慢层状态目录：MAGPIE_BILLING_STATE_DIR（relay 同源）> ~/.local/share/dotai/billing-guard。"""
    override = os.environ.get(STATE_DIR_ENV)
    if override:
        return Path(override).expanduser()
    return Path.home().joinpath(*STATE_DIR_REL)


def circuits_path(state_dir=None) -> Path:
    """circuits.json 绝对路径（state_dir 可注入，测试零触碰真实 HOME）。"""
    base = Path(state_dir).expanduser() if state_dir else _default_state_dir()
    return base / CIRCUITS_NAME


def _iso(ts: float) -> str:
    """epoch 秒 → UTC ISO8601（秒级；relay Date.parse 可解析，跨时区稳定）。"""
    return datetime.datetime.fromtimestamp(float(ts), datetime.timezone.utc).isoformat(
        timespec="seconds")


def _parse_time(value):
    """ISO8601 / epoch（秒或毫秒）→ epoch 秒；非法 → None（不猜时间）。"""
    if isinstance(value, bool) or value is None:
        return None
    if isinstance(value, (int, float)):
        num = float(value)
        return num / 1000.0 if num > 1e12 else num
    text = str(value).strip()
    if not text:
        return None
    try:
        return datetime.datetime.fromisoformat(text.replace("Z", "+00:00")).timestamp()
    except ValueError:
        return None


def _nz(value):
    """None/空串 → None；其余 → str（电路身份字段归一）。"""
    if value is None:
        return None
    text = str(value).strip()
    return text or None


def _circuit_key(entry: dict) -> tuple:
    """电路条目身份键：scope + 目标（契约 §5 的 entries 唯一性口径）。"""
    channels = entry.get("channel_ids") or []
    return (
        str(entry.get("scope") or "").lower(),
        _nz(entry.get("station_id")),
        _nz(entry.get("provider_id")),
        _nz(entry.get("model")),
        _nz(entry.get("supplier_id")),
        tuple(int(c) for c in channels if isinstance(c, int) and not isinstance(c, bool)),
    )


def _load_circuits(path: Path):
    """circuits.json → dict；不存在 → None；损坏/形态非法 → SwitchError（禁止静默覆盖）。"""
    try:
        text = path.read_text(encoding="utf-8")
    except FileNotFoundError:
        return None
    except OSError as exc:
        raise SwitchError("circuits 不可读: {0}（{1}）".format(path, exc)) from exc
    try:
        doc = json.loads(text)
    except ValueError as exc:
        raise SwitchError(
            "circuits 损坏（非法 JSON），拒绝覆盖已生效熔断: {0}".format(path)) from exc
    if not isinstance(doc, dict):
        raise SwitchError("circuits 顶层非对象: {0}".format(path))
    if doc.get("schema_version") != CIRCUITS_SCHEMA_VERSION:
        raise SwitchError("circuits schema_version 非 {0}: {1!r}".format(
            CIRCUITS_SCHEMA_VERSION, doc.get("schema_version")))
    revision = doc.get("revision")
    if isinstance(revision, bool) or not isinstance(revision, int) or revision < 0:
        raise SwitchError("circuits revision 非法: {0!r}".format(revision))
    entries = doc.get("entries")
    if not isinstance(entries, list) or not all(isinstance(e, dict) for e in entries):
        raise SwitchError("circuits entries 非法（须为对象列表）: {0}".format(path))
    return doc


def _atomic_write_json(path: Path, doc: dict, mode: int = 0o600) -> None:
    """原子写 JSON：同目录 tmp（0600）→ os.replace；读者只会看到完整旧档或新档。"""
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


def _circuit_descriptor(entry: dict) -> dict:
    """电路条目的 revert 描述（before.edits / revert 输入同形；kind=circuit 区分模板面）。"""
    desc = {
        "kind": "circuit",
        "scope": str(entry.get("scope") or "").lower(),
        "station_id": _nz(entry.get("station_id")),
        "provider_id": _nz(entry.get("provider_id")),
        "model": _nz(entry.get("model")),
        "supplier_id": _nz(entry.get("supplier_id")),
        "channel_ids": [c for c in (entry.get("channel_ids") or []) if isinstance(c, int)],
        "state": _nz(entry.get("state")),
        "reason": _nz(entry.get("reason")),
        "evidence_ref": _nz(entry.get("evidence_ref")),
        "expires_at": entry.get("expires_at"),
    }
    return desc


def _is_price_reason(reason: str) -> bool:
    """价差类理由（计划 §3.6：这类电路 10min 到期退 unverified_release）。"""
    low = str(reason or "").lower()
    return any(hint in low for hint in PRICE_REASON_HINTS)


def _is_fund_reason(reason: str) -> bool:
    """资金/额度类理由：同站新鲜正余额可提前 release，否则有界 TTL 后走 F11 观察。"""
    low = str(reason or "").lower()
    return any(hint in low for hint in FUND_REASON_HINTS)


def _hold_circuit_ttl_s(policy: dict) -> float:
    """非价格/非资金电路的保持期：policy 显式声明优先，缺省 HOLD_CIRCUIT_TTL_S。"""
    raw = (policy or {}).get("circuit_hold_ttl_s")
    if isinstance(raw, (int, float)) and not isinstance(raw, bool) and raw > 0:
        return float(raw)
    return HOLD_CIRCUIT_TTL_S


def _price_circuit_ttl_s(policy: dict) -> float:
    """价差电路 TTL：policy 显式声明优先，缺省 600s。"""
    raw = (policy or {}).get("circuit_price_ttl_s")
    if isinstance(raw, (int, float)) and not isinstance(raw, bool) and raw > 0:
        return float(raw)
    return PRICE_CIRCUIT_TTL_S


FUND_CIRCUIT_TTL_S = 6 * 3600


def _fund_circuit_ttl_s(policy: dict) -> float:
    """资金类电路的有界保持期：不是「不到期」，否则一次误判 = 永久 429。

    新鲜正余额仍可提前释放（guard 的 `release_fund_circuits_on_fresh_balance`）；到期后
    走 relay 的 F11 观察闭环（一次真实请求 → 成功则释放，失败则有界 rearm）。
    """
    raw = (policy or {}).get("circuit_fund_ttl_s")
    if isinstance(raw, (int, float)) and not isinstance(raw, bool) and raw > 0:
        return float(raw)
    return FUND_CIRCUIT_TTL_S


def _circuit_expiry(spec: dict, policy: dict, now_ts: float, reason: str):
    """expires_at 推导：action 显式 expires_at > action ttl_s > policy（价差类）> 不到期。"""
    raw = spec.get("expires_at")
    if raw not in (None, ""):
        ts = _parse_time(raw)
        if ts is None:
            raise SwitchError("breaker expires_at 非法: {0!r}".format(raw))
        return _iso(ts)
    ttl = spec.get("ttl_s", spec.get("ttl"))
    if ttl not in (None, ""):
        if isinstance(ttl, bool) or not isinstance(ttl, (int, float)) or ttl <= 0:
            raise SwitchError("breaker ttl_s 非法: {0!r}".format(ttl))
        return _iso(now_ts + float(ttl))
    if _is_price_reason(reason):
        return _iso(now_ts + _price_circuit_ttl_s(policy))
    if _is_fund_reason(reason):
        # 资金类（欠费/余额不足/跑道不足）：**有界**保持（默认 6h），不再永久。
        # 2026-11-21 实证：`expires_at=null` 的资金电路没有释放闭环（relay F11 只在
        # expiredOpen 时观察），一次误判把 a6api/1017 死锁 8h+。新鲜正余额会提前释放
        # （guard 的 fresh-balance 释放面）；到期后由 F11 观察闭环判恢复/有界 rearm。
        return _iso(now_ts + _fund_circuit_ttl_s(policy))
    # 其余原因（state_hold / post_switch_ineffective / overlay_publish_failed /
    # no_viable_alternative / role_swap_ineffective …）**绝不**给永久电路。
    # 永久 = 死锁：relay 的 F11 释放闭环只在 `expiredOpen(entry)` 为真时启动一次真实
    # 观察，`expires_at=null` 的条目永不过期 → 永不观察 → 慢层永无恢复证据 → 该
    # (站,provider,模型) 被无限期 429。2026-11-18 实测：`state_hold` 电路把
    # gpt-6.1-sol 死锁 26h（circuits.json `expires_at: null`，请求恒 429）。
    # 给有限保持期后，到期走 F11「一次观察 → 慢层判恢复」闭环；真坏的路由不会被
    # 长期放行——观察失败会按 rearm 路径重新武装（有界 300×2^n，上限 1800s）。
    return _iso(now_ts + _hold_circuit_ttl_s(policy))


def _plan_circuits(path: Path, wanted: list[dict], *, now_ts: float):
    """读 → 合并（同 scope+目标覆盖，同证据 open 幂等）→ 新档；**不写任何文件**。

    返回 {"path","changed","revision","prev_revision","entries","prev_entries","notes"}。
    损坏/形态非法的现有档 → SwitchError（绝不静默覆盖 = 洗掉已生效熔断）。
    """
    prev = _load_circuits(path)
    prev_revision = int(prev["revision"]) if prev else 0
    entries = [dict(e) for e in (prev["entries"] if prev else [])]
    changed = False
    notes: list[str] = []
    for entry in wanted:
        key = _circuit_key(entry)
        idx = next((i for i, e in enumerate(entries) if _circuit_key(e) == key), None)
        label = _circuit_label(entry)
        if idx is None:
            entries.append(entry)
            changed = True
            notes.append("{0}：新增 open 电路".format(label))
            continue
        old = entries[idx]
        if _same_open(old, entry, now_ts):
            notes.append("{0}：已 open 且证据未变（幂等，不涨 revision）".format(label))
            continue
        entries[idx] = entry
        changed = True
        notes.append("{0}：{1} → open（覆盖同目标条目）".format(label, old.get("state") or "无"))
    return {
        "path": path,
        "changed": changed,
        "revision": prev_revision + 1 if changed else prev_revision,
        "prev_revision": prev_revision,
        "entries": entries,
        "prev_entries": [dict(e) for e in (prev["entries"] if prev else [])],
        "notes": notes,
    }


def _same_open(old: dict, new: dict, now_ts: float) -> bool:
    """同目标条目是否已是「同一证据的生效 open」（幂等判据：不续期、不涨 revision）。"""
    if str(old.get("state") or "").lower() != "open":
        return False
    if _nz(old.get("reason")) != _nz(new.get("reason")):
        return False
    if _nz(old.get("evidence_ref")) != _nz(new.get("evidence_ref")):
        return False
    expires = _parse_time(old.get("expires_at"))
    new_expires = _parse_time(new.get("expires_at"))
    if expires is None and new_expires is not None:
        # 旧版写入的永久条目（expires_at=null）：同一证据也不幂等，必须迁移成有界 TTL，
        # 否则「有界保持」只对新开电路生效（2026-11-21 复核 P1）。
        return False
    return expires is None or expires > now_ts


def _circuit_label(entry: dict) -> str:
    """人读标签（journal/steps 用）：scope + 目标身份。"""
    scope = str(entry.get("scope") or "").lower()
    parts = [scope]
    for field in ("station_id", "provider_id", "supplier_id", "model"):
        val = _nz(entry.get(field))
        if val is not None:
            parts.append("{0}={1}".format(field, val))
    channels = entry.get("channel_ids") or []
    if channels:
        parts.append("channel_ids={0}".format(list(channels)))
    return " ".join(parts)


def _apply_circuits(plan: dict, now_ts: float) -> None:
    """落盘（仅在 plan["changed"] 时调用）；写完同进程读回断言。"""
    doc = {
        "schema_version": CIRCUITS_SCHEMA_VERSION,
        "revision": plan["revision"],
        "written_at": _iso(now_ts),
        "entries": plan["entries"],
    }
    _atomic_write_json(plan["path"], doc)
    _readback_circuits(plan)


def _readback_circuits(plan: dict) -> list[str]:
    """读回断言：revision 与每个目标条目的 state/reason 已落地，否则 SwitchError。"""
    doc = _load_circuits(plan["path"])
    if doc is None:
        raise SwitchError("读回失败：circuits.json 未写出（{0}）".format(plan["path"]))
    if doc["revision"] != plan["revision"]:
        raise SwitchError("读回失败：circuits revision={0}，期望 {1}".format(
            doc["revision"], plan["revision"]))
    index = {_circuit_key(e): e for e in doc["entries"]}
    problems = []
    for want in plan["entries"]:
        got = index.get(_circuit_key(want))
        if got is None:
            problems.append("{0}: 条目不在地".format(_circuit_label(want)))
            continue
        if str(got.get("state") or "").lower() != str(want.get("state") or "").lower():
            problems.append("{0}: state={1}，期望 {2}".format(
                _circuit_label(want), got.get("state"), want.get("state")))
        elif _nz(got.get("reason")) != _nz(want.get("reason")):
            problems.append("{0}: reason 未落地".format(_circuit_label(want)))
    if problems:
        raise SwitchError("电路读回断言失败：" + "; ".join(problems))
    return ["读回 OK：circuits revision={0}（{1} 条）".format(doc["revision"], len(doc["entries"]))]


def _plan_circuit_release(path: Path, targets: list[dict], *, now_ts: float):
    """breaker revert：同 scope+目标置 state=released（保留历史条目，零模板写）。"""
    prev = _load_circuits(path)
    prev_revision = int(prev["revision"]) if prev else 0
    entries = [dict(e) for e in (prev["entries"] if prev else [])]
    changed = False
    notes: list[str] = []
    released: list[dict] = []
    for target in targets:
        key = _circuit_key(target)
        idx = next((i for i, e in enumerate(entries) if _circuit_key(e) == key), None)
        label = _circuit_label(target)
        if idx is None:
            notes.append("{0}：无对应电路条目（无需解除）".format(label))
            continue
        old = entries[idx]
        if str(old.get("state") or "").lower() == "released":
            notes.append("{0}：已是 released（幂等）".format(label))
            continue
        updated = dict(old)
        updated["state"] = "released"
        updated["released_at"] = _iso(now_ts)
        entries[idx] = updated
        released.append(updated)
        changed = True
        notes.append("{0}：open → released（保留历史条目）".format(label))
    return {
        "path": path,
        "changed": changed,
        "revision": prev_revision + 1 if changed else prev_revision,
        "prev_revision": prev_revision,
        "entries": entries,
        "prev_entries": [dict(e) for e in (prev["entries"] if prev else [])],
        "notes": notes,
        "released": released,
    }


# 模板扫描与 roles.yml 行级更新函数已抽离至 switch_roles.py 并于顶部 re-export。

# ---------------------------------------------------------------- 只读辅助面

def _provider_models(repo_root: Path) -> dict:
    """models.yml + magpie/providers.json → {provider: {model_id}}（缺文件 → SwitchError）。"""
    from scripts.libs.native_providers import extract_native_omp_blocks, load_native_providers_doc
    from scripts.libs.yaml_compat import safe_load

    path = repo_root / MODELS_REL
    try:
        data = safe_load(path.read_text(encoding="utf-8")) or {}
    except OSError as exc:
        raise SwitchError("models.yml 不可读: {0}（{1}）".format(path, exc)) from exc
    provs = data.get("providers") if isinstance(data, dict) else None
    if not isinstance(provs, dict):
        raise SwitchError("models.yml 无 providers 块: {0}".format(path))
    merged = dict(provs)
    try:
        native_blocks = extract_native_omp_blocks(load_native_providers_doc(repo_root))
        for k, v in native_blocks.items():
            merged.setdefault(k, v)
    except (OSError, ValueError) as exc:
        print(f"billing_switch: 忽略原生 providers.json 合并异常: {exc}", file=sys.stderr)
    out: dict[str, set[str]] = {}
    for name, blk in merged.items():
        ids = set()
        for m in (blk or {}).get("models") or []:
            if isinstance(m, dict) and m.get("id"):
                ids.add(str(m["id"]))
        out[str(name)] = ids
    return out


def _env_base(env: str) -> str:
    """composite env（如 home-online-gui）→ 模板定位用的 base 段（home）。"""
    return str(env).split("-")[0].split("[")[0]


def _config_files(repo_root: Path, env: str) -> list[Path]:
    """**唯一可写面** = roles.yml 集中表（只写 `envs.<base>.<locator>` 覆盖键）。

    四个 config 模板不再是角色绑定读取/写入面；`common` 段与其它 env 段绝不写
    （改 common 会波及四环境——计划 §5.4 禁止，改别的 env 是写错环境）。composite
    env 仍只定位 base 段。
    """
    from scripts.libs.role_routes import ROLES_RELPATH

    path = Path(repo_root) / ROLES_RELPATH
    if not path.is_file():
        raise SwitchError("找不到角色路由集中表: {0}（env={1} 的 base）。".format(
            ROLES_RELPATH, env))
    return [path]


def _effective_bindings(repo_root: Path, env: str) -> dict:
    """有效角色绑定（**唯一读取真源**）：load_role_routes 合并 common + envs.<base>，
    完整 locator 为键。集中表缺失/坏键/坏值/未知环境一律 SwitchError 显式报错。"""
    from scripts.libs.role_routes import RoleRoutesError, load_role_routes

    try:
        return dict(load_role_routes(Path(repo_root), _env_base(env)))
    except RoleRoutesError as exc:
        raise SwitchError("roles.yml 绑定读取失败: {0}".format(exc)) from exc
    except OSError as exc:
        raise SwitchError("roles.yml 不可读: {0}".format(exc)) from exc


def _scan_files(repo_root: Path, env: str) -> list[Path]:
    """扫描面 = 可写面（同一份 roles.yml；common/envs.<base> 都在其中）。"""
    return _config_files(repo_root, env)


def _iter_bindings(repo_root: Path, env: str):
    """yield (path, rel, binding)：有效绑定只读投影（**唯一读取面** = roles.yml 集中表，
    `load_role_routes` 合并 common + envs.<base>，完整 locator 为键）。

    四个 config 模板不再是角色绑定读取源。binding 结构与旧扫描面同形
    （kind/name/parent/value/provider/model/effort/line/path/rel/writable）：
    · line = 集中表里该键的实际行（envs.<base> 覆盖优先于 common），只作审计定位；
    · 所有有效绑定 writable=True——继承 common 的绑定写 `envs.<base>` 独立覆盖，
      绝不改 common（计划 §6「继承项也可在当前 env 写独立覆盖」）；
    · inherited=True 表示当前无 env 覆盖（有效值来自 common）。
    """
    path = _config_files(repo_root, env)[0]
    rel = path.relative_to(Path(repo_root)).as_posix()
    text = path.read_text(encoding="utf-8")
    scan = _roles_scan(text.splitlines())
    base = _env_base(env)
    env_locs = scan["envs"].get(base, {})
    common_locs = scan["common"]
    for locator, value in sorted(_effective_bindings(repo_root, env).items()):
        kind, name, parent = _locator_parts(locator)
        provider, model, effort = _split_ref(value)
        if locator in env_locs:
            line, inherited = env_locs[locator], False
        else:
            line, inherited = common_locs.get(locator, -1), True
        yield path, rel, {
            "line": line, "indent": 0, "indent_str": "", "key": locator,
            "kind": kind, "name": name, "parent": parent,
            "value": value, "comment": "",
            "provider": provider, "model": model, "effort": effort,
            "path": path, "rel": rel, "writable": True,
            "env_base": base, "inherited": inherited,
        }


def _resolve_env(env) -> str:
    """env 缺省 → 上次 setup 记录的 env（不得猜测；**完整模式**原样返回）。"""
    if env:
        return str(env)
    try:
        from scripts.libs.setup_env import last_setup_env

        resolved = str(last_setup_env() or "")
    except Exception:  # noqa: BLE001 — 记录缺失/坏格式都按「未知」处理
        resolved = ""
    if not resolved:
        raise SwitchError("env 未指定且读不到上次 setup 的 env（禁止猜测写错环境）")
    return resolved


def _operator_uid(provider: str) -> str:
    """provider 块 → 运营商 uid（**单一口径**：复用 magpie_projection 的命名铁律）。"""
    from scripts.libs.magpie_projection import _operator_uid as uid  # 延迟导入：投影层较重

    return uid(str(provider))


def _gateway_model_key(provider: str, model: str) -> str:
    """目标 → 网关模型键（`<uid>/<模型段末段裸名>`，与投影 `_canonical_names` 同契约）。

    订阅 provider 的 upstream uid 走 SUBSCRIPTION_UPSTREAM_IDS（`openai-codex` →
    `codex`），其余走 `_operator_uid`；模型段 = wire 模型末段裸名。该键同时是已发布组
    的单一成员与 OMP catalog 实际键（例外具体引用 = `MP/<该键>`）。

    已知边界（不在此重实现投影的撞名表）：`_canonical_names` 会把同 uid 撞名败者
    改道到胜者的模型段，胜者键恒等于自身 `<uid>/<段>`。只有当冷换路目标解析到
    「撞名败者且属例外面（private/订阅 pin）」时，本函数算出的键与投影不符——
    此时 `_readback` 会显式报「成员不符」而不会静默错路由。当前四环境绑定全部
    解析到胜者（生成物实测）。
    """
    from scripts.libs.magpie_projection import (SUBSCRIPTION_UPSTREAM_IDS,
                                                TEMP_ROUTE_OVERRIDES,
                                                _operator_uid as uid)

    # TEMP 改道期（Mify-home → Mify-mimo）投影把该 provider 记录整体归到目标块，
    # 成员键随之变成目标 uid；这里必须先套同一映射，否则冷换路读回会把
    # mify/<bare> 误算成 mify-home/<bare> 并报成员不符。
    provider = TEMP_ROUTE_OVERRIDES.get(str(provider), str(provider))
    upstream = SUBSCRIPTION_UPSTREAM_IDS.get(provider) or uid(provider)
    return "{0}/{1}".format(upstream, str(model).rsplit("/", 1)[-1])


def _station_registry(repo_root: Path, fallback: dict, provider_models: dict | None = None) -> dict:
    """station_id → {provider_ids, aliases, global_breakable}。

    provider_ids 真源 = models.yml 现有 provider 块的运营商分组（mify / mify-home 共
    URL 但分属两站）；回退表 stations 只声明 aliases/global_breakable，且其 provider_ids
    必须与 registry 分组一致（漂移 → SwitchError，绝不按声明重排分组）。
    """
    if provider_models is None:
        provider_models = _provider_models(repo_root)
    by_provider = {provider: _operator_uid(provider) for provider in provider_models}
    reg: dict[str, dict] = {}
    for provider, sid in by_provider.items():
        reg.setdefault(sid, {"provider_ids": [], "aliases": {}, "global_breakable": False})
        reg[sid]["provider_ids"].append(provider)
    for sid, decl in (fallback.get("stations") or {}).items():
        sid = str(sid).lower()
        station = reg.setdefault(sid, {"provider_ids": [], "aliases": {}, "global_breakable": False})
        for provider in decl.get("provider_ids") or []:
            provider = str(provider)
            owner = by_provider.get(provider)
            if owner is None:
                raise SwitchError(
                    "回退表 stations[{0}].provider_ids 含 models.yml 未登记 provider: {1!r}".format(
                        sid, provider))
            if owner != sid:
                raise SwitchError(
                    "回退表 stations[{0}].provider_ids 与 models.yml 运营商分组不一致: "
                    "{1} 属 {2}".format(sid, provider, owner))
            if provider not in station["provider_ids"]:
                station["provider_ids"].append(provider)
        station["aliases"] = dict(decl.get("aliases") or {})
        station["global_breakable"] = bool(decl.get("global_breakable"))
    for station in reg.values():
        station["provider_ids"].sort()
    return reg


def _match_station(raw, stations: dict):
    """站名归一（大小写不敏感）→ station_id；未登记 → None（不猜）。"""
    name = _nz(raw)
    if name is None:
        return None
    low = name.lower()
    return low if low in stations else None


def _station_of(provider, stations: dict):
    """provider 块 → station_id；未登记 → None。"""
    for sid, decl in stations.items():
        if str(provider) in decl["provider_ids"]:
            return sid
    return None


def _resolve_provider_id(raw, stations: dict, provider_models: dict):
    """provider 身份归一 → models.yml 块名；缺省 → None；不可解析的形态 → SwitchError。

    两种合法形态（契约 §4.3 / breaker 身份收口）：models.yml 块名（`A6API`）或该站
    **唯一 provider** 的 station uid（`a6api`）；块名大小写不符也归一（写面只认块名）。
    站内多块（如 humanwill）或全不匹配 → 明示失败（绝不猜一个 provider）。
    """
    name = _nz(raw)
    if name is None:
        return None
    if name in provider_models:
        return name
    sid = _match_station(name, stations)
    if sid is not None:
        providers = list(stations[sid]["provider_ids"])
        if len(providers) == 1:
            return providers[0]
        raise SwitchError("provider_id {0!r} 是 station {1!r}（含 {2} 个 provider 块: {3}），"
                          "需给出 models.yml 块名".format(
                              name, sid, len(providers), ", ".join(sorted(providers))))
    for provider in provider_models:
        if str(provider).lower() == name.lower():
            return str(provider)
    raise SwitchError("未知 provider_id {0!r}（models.yml 未登记该块，也不是唯一 provider 的 "
                      "station uid）".format(name))


def _wire_equivalent(provider: str, model: str, current_model: str, stations: dict) -> bool:
    """wire 等价：同 id，或 stations[..].aliases[当前模型] 里**已登记**的明确别名。"""
    if str(model) == str(current_model):
        return True
    sid = _station_of(provider, stations)
    if sid is None:
        return False
    aliases = stations[sid].get("aliases") or {}
    return str(model) in {str(a) for a in (aliases.get(str(current_model)) or [])}


def _compose_ref(alt: dict, effort: str) -> str:
    provider = alt.get("provider_id") or alt.get("station")
    model = alt.get("model")
    if not provider or not model:
        raise SwitchError("换路目标缺 provider_id/model: {0!r}".format(alt))
    return "{0}/{1}{2}".format(provider, model, effort or "")


def _spec_target(spec: dict, label: str, provider_models: dict, stations: dict) -> dict:
    """spec.target → {provider_id, model[, semantics]}（**原样使用**，绝不重跑替代挑选）。

    执行面只做注册校验：provider 归一为 models.yml 块名，模型必须在该块的 models 列表
    里（决策面已选定目标；这里缺项/未登记 → SwitchError 零写入）。target.semantics
    是解释字段：显式声明（须是已登记语义）原样保留，缺省由回退表行补齐。
    """
    raw = spec.get("target")
    if raw is None:
        raise SwitchError(
            "{0} 需 spec.target（{{provider_id,model}}）：执行面原样落 target，不重新挑选"
            "替代（回退表 alternates 只供决策面）".format(label))
    if not isinstance(raw, dict):
        raise SwitchError("{0}: target 形态错误: {1!r}".format(label, raw))
    provider_raw = str(raw.get("provider_id") or "").strip()
    model = str(raw.get("model") or "").strip()
    if not provider_raw or not model:
        raise SwitchError("{0}: target 缺 provider_id/model: {1!r}".format(label, raw))
    provider = _resolve_provider_id(provider_raw, stations, provider_models)
    if model not in provider_models[provider]:
        raise SwitchError("{0}: target 未登记——models.yml 的 {1} 不提供模型 {2!r}"
                          "（禁止编造目标）".format(label, provider, model))
    out = {"provider_id": provider, "model": model}
    declared = raw.get("semantics")
    if declared is not None:
        semantics = str(declared).strip()
        if semantics not in CANDIDATE_SEMANTICS:
            raise SwitchError("{0}: target.semantics 非法 {1!r}（{2}）".format(
                label, declared, list(CANDIDATE_SEMANTICS)))
        out["semantics"] = semantics
    return out


def _row_semantics(entry, provider: str, model: str):
    """回退表条目里 (provider, model) 行的语义；无此行 → None。"""
    if not isinstance(entry, dict):
        return None
    for alt in entry.get("alternates") or []:
        if not isinstance(alt, dict):
            continue
        if str(alt.get("provider_id") or alt.get("station") or "") != provider:
            continue
        if str(alt.get("model")) != model:
            continue
        found = str(alt.get("semantics") or "").strip()
        if found:
            return found
    return None


def _target_semantics(target: dict, fallback: dict, role=None):
    """target 的候选语义（解释字段，不参与写入）：显式声明 > 本角色行 > 该模型行 >
    全局唯一行；缺失/互相矛盾 → None（不猜）。语义是「相对角色当前模型」的属性，
    故优先按动作角色查，避免同 (provider, model) 在不同角色下的等效/跨模型判定混淆。"""
    declared = target.get("semantics")
    if isinstance(declared, str) and declared.strip():
        return declared.strip()
    provider = str(target.get("provider_id"))
    model = str(target.get("model"))
    roles = fallback.get("roles") or {}
    models = fallback.get("models") or {}
    if role is not None:
        found = _row_semantics(roles.get(str(role)), provider, model)
        if found:
            return found
    found = _row_semantics(models.get(model), provider, model)
    if found:
        return found
    seen = set()
    for group in (roles, models):
        for entry in group.values():
            semantics = _row_semantics(entry, provider, model)
            if semantics:
                seen.add(semantics)
    return seen.pop() if len(seen) == 1 else None


def _target_out(target: dict, fallback: dict, role=None) -> dict:
    """计划里的 target 描述（provider/model + 语义；语义只解释来源）。"""
    return {"provider_id": target["provider_id"], "model": target["model"],
            "semantics": _target_semantics(target, fallback, role)}


def _edit(path: Path, rel: str, binding: dict, new_value: str) -> dict:
    return {"path": path, "rel": rel, "locator": _locator(binding),
            "old": binding["value"], "new": new_value, "line": binding["line"] + 1,
            "env_base": binding.get("env_base")}


# ---------------------------------------------------------------- 计划面

def _binding_matches_model(binding: dict, model: str, stations: dict) -> bool:
    """绑定是否引用请求模型：同 id，或该站已登记 `aliases[请求模型]` 含绑定的 wire 名。

    绑定里的模型段是 registry 的**原始 wire**（如 `Mify/zhipuai/glm-5.3`），请求模型是
    规范名（`glm-5.3`）；只按字面比对会漏掉多段 wire 的绑定（换路误报「没有引用该模型
    的绑定」）。未登记前缀/日期**不盲剥**。
    """
    if str(binding.get("model")) == str(model):
        return True
    return _wire_equivalent(str(binding.get("provider")), str(binding.get("model")),
                            str(model), stations)


def _locator_binding(repo_root: Path, env: str, locator: dict, label: str):
    """locator → 唯一有效绑定（集中表合并面）；返回 (binding, [])。

    所有有效绑定都可写（写 `envs.<base>.<locator>` 覆盖键；继承 common 的绑定也走
    覆盖，绝不改 common）；缺失/不唯一 → SwitchError（绝不盲改/批量改）。
    """
    hits = [b for _p, _rel, b in _iter_bindings(repo_root, env) if _locator_match(b, locator)]
    where = _describe(locator)
    if not hits:
        raise SwitchError("{0}: config 中找不到绑定 {1}（env={2}）".format(label, where, env))
    if len(hits) > 1:
        raise SwitchError("{0}: 绑定 {1} 不唯一（{2} 处），拒绝盲改".format(
            label, where, len(hits)))
    return hits[0], []


def _locator_swap(repo_root: Path, env: str, locator: dict, target: dict, model: str,
                  label: str, fallback: dict, stations: dict):
    """locator 命中的单绑定 → (edits, notes, target 描述)；绑定校验/幂等都在这里。

    校验：绑定必须存在且唯一（缺失/不唯一 → SwitchError）、必须引用动作源模型
    （locator 与 model 不一致 → 拒绝改错绑定）、新值与现值相同 → 零编辑（幂等）。
    写入 = `envs.<base>.<locator>` 覆盖键（继承 common 的绑定也写独立覆盖）。
    """
    binding, _shadowed = _locator_binding(repo_root, env, locator, label)
    where = _describe(locator)
    if not _binding_matches_model(binding, model, stations):
        raise SwitchError("{0}: 绑定 {1} 现为 {2!r}，不引用动作源模型 {3!r}"
                          "（locator 与 model 不一致，拒绝改错绑定）".format(
                              label, where, binding["value"], model))
    notes: list[str] = []
    if binding.get("inherited"):
        notes.append("{0}: 继承自 common，写 envs.{1} 覆盖（不改 common）".format(
            where, binding.get("env_base")))
    out_target = _target_out(target, fallback, locator["name"])
    new_value = _compose_ref(target, binding["effort"])
    if new_value == binding["value"]:
        notes.append("{0}: 已是目标路由 {1}（零写入）".format(where, new_value))
        return [], notes, out_target
    notes.append("{0}: {1} → {2}".format(where, binding["value"], new_value))
    return [_edit(binding["path"], binding["rel"], binding, new_value)], notes, out_target


def _plan_role_swap(repo_root: Path, env: str, spec: dict, fallback: dict):
    """role_swap：只改 `role_locator` 精确匹配的单个绑定，**原样**落到 `target`。

    动作身份全部来自 spec（决策面已选定目标）：role 由 `role_locator.name` 派生；
    缺 locator/target、locator 不匹配、target 未登记、绑定不引用源模型 → SwitchError
    （零写入）。**不再按 model 扫表自选角色，也不重跑替代挑选。**
    """
    label = "role_swap"
    model = str(spec.get("model") or "").strip()
    if not model:
        raise SwitchError("{0} 需 spec.model（动作源模型；scope=model 的动作必须带 model）"
                          .format(label))
    locator = _spec_locator(spec, label)
    provider_models = _provider_models(repo_root)
    stations = _station_registry(repo_root, fallback, provider_models)
    target = _spec_target(spec, label, provider_models, stations)
    return _locator_swap(repo_root, env, locator, target, model, label, fallback, stations)


def _plan_station_swap(repo_root: Path, env: str, spec: dict, fallback: dict):
    """station_swap：同模型跨站，只改 `role_locator` 匹配的单个绑定，原样落 `target`。

    model 必填（站点动作按模型定位/计账/回滚）；target 必须与源模型 wire 等价（跨模型/
    跨日期变体只能走 role_swap 的角色显式授权）；缺 locator/target 或未登记 →
    SwitchError（零写入）。
    """
    label = "station_swap"
    scope = str(spec.get("scope") or "model").strip() or "model"
    station = (_nz(spec.get("station_id")) or _nz(spec.get("supplier"))
               or _nz(spec.get("provider_id")) or "-")
    model = str(spec.get("model") or "").strip()
    if not model:
        raise SwitchError("{0} 需 spec.model（scope={1} station={2}）：站点动作必须按模型"
                          "定位/计账/回滚，缺 model 拒绝执行".format(label, scope, station))
    locator = _spec_locator(spec, label)
    provider_models = _provider_models(repo_root)
    stations = _station_registry(repo_root, fallback, provider_models)
    target = _spec_target(spec, label, provider_models, stations)
    if not _wire_equivalent(target["provider_id"], target["model"], model, stations):
        raise SwitchError("{0}: target {1}/{2} 与源模型 {3!r} 不是已登记 wire 等价"
                          "（跨模型/带日期变体只能走 role_swap 的角色授权）".format(
                              label, target["provider_id"], target["model"], model))
    return _locator_swap(repo_root, env, locator, target, model, label, fallback, stations)


def _breaker_target(spec: dict, stations: dict, provider_models: dict) -> dict:
    """breaker spec → 精确电路目标；缺字段/身份不可证 → SwitchError（零写入）。

    `provider_id` 两种形态都收（契约 §4.3）：models.yml 块名（`A6API`）或该站唯一
    provider 的 station uid（`a6api`）——统一投影到块名再校验，电路条目只写块名。
    收窄到「本地证据能证明的身份」：station 必须是已登记 operator uid（station 级兼容
    gate 的 `supplier=<站名>` 形态，但仍严格校验站名，数字 supplier id 不是站身份）；
    model 级必须同时给 provider（relay 匹配 null 身份会拦全站，契约 §9 禁止）；
    channel/supplier 级只在 A6API（唯一有本地渠道快照的站）；global 必须显式 allowlist
    或声明过 `global_breakable` 的 station。
    """
    scope = str(spec.get("scope") or "").strip().lower()
    if scope not in BREAKER_SCOPES:
        raise SwitchError("未知 breaker scope {0!r}（{1}）".format(scope, list(BREAKER_SCOPES)))
    provider = _resolve_provider_id(spec.get("provider_id"), stations, provider_models)
    owner = _station_of(provider, stations) if provider is not None else None
    raw_station = _nz(spec.get("station_id"))
    if raw_station is None and scope == "station":
        raw_station = _nz(spec.get("supplier"))  # gate 旧形态：站名放在 supplier 位
    station = _match_station(raw_station, stations) if raw_station is not None else None
    if raw_station is not None and station is None:
        raise SwitchError("未知 station {0!r}（models.yml/回退表 stations 均未登记；"
                          "数字 supplier id 不是站身份）".format(raw_station))
    if owner is not None:  # provider 归属即站身份（provider_id 也接受 station uid）
        if station is not None and station != owner:
            raise SwitchError("provider {0!r} 属 station {1!r}，与给定 station {2!r} 不符".format(
                provider, owner, station))
        station = owner
    target = {"scope": scope, "station_id": station, "provider_id": None, "model": None,
              "supplier_id": None, "channel_ids": [], "allow": []}
    if scope == "station":
        if station is None:
            raise SwitchError("breaker scope=station 需 station_id（operator uid，如 a6api）")
        return target
    if scope == "model":
        model = str(spec.get("model") or "").strip()
        if not model:
            raise SwitchError("breaker scope=model 需 model（模型级电路必须精确到模型）")
        if provider is None:
            raise SwitchError("breaker scope=model 需 provider_id（模型级电路必须精确到 provider）")
        # 请求面名字（relay seam / manifest key）与 models.yml 登记名可能不同
        # （`mimo-v2.6-pro` vs `xiaomi/mimo-v2.6-pro`）：动作显式带 wire_model 时用它
        # 校验登记，条目仍写请求面名字（relay 按 manifest key 匹配）。缺 wire_model
        # 的旧调用沿用严格逐字校验，绝不猜。
        wire = _nz(spec.get("wire_model"))
        if wire is not None:
            if wire not in provider_models[provider]:
                raise SwitchError("{0}: wire_model {1!r} 未在 models.yml 登记（禁止编造目标）".format(
                    provider, wire))
            tail, _, last = wire.rpartition("/")
            if wire != model and last != model:
                raise SwitchError("{0}: wire_model {1!r} 与请求面模型 {2!r} 无末段等价".format(
                    provider, wire, model))
        elif model not in provider_models[provider]:
            raise SwitchError("{0}: models.yml 未登记模型 {1!r}（禁止编造目标）".format(provider, model))
        target.update(station_id=station, provider_id=provider, model=model)
        return target
    if scope in ("channel", "supplier"):
        if station != A6API_STATION:
            raise SwitchError("breaker scope={0} 仅支持 A6API（只有本地快照能关联 "
                              "channel/supplier）".format(scope))
        target["station_id"] = A6API_STATION
        supplier = _nz(spec.get("supplier_id", spec.get("supplier")))
        if scope == "channel":
            channels = spec.get("channel_ids")
            if not isinstance(channels, list) or not channels:
                raise SwitchError("breaker scope=channel 需非空 channel_ids")
            if not all(isinstance(c, int) and not isinstance(c, bool) for c in channels):
                raise SwitchError("breaker channel_ids 须为整数列表: {0!r}".format(channels))
            target["channel_ids"] = list(channels)
        if supplier is None:
            raise SwitchError("breaker scope={0} 需 supplier_id".format(scope))
        target["supplier_id"] = supplier
        return target
    # global：手工显式放行才允许（计划 §4.4：global 默认禁用）
    allow = spec.get("allow")
    if not allow:
        # autopilot 动作面用 allowlist 命名（契约字段），执行面历史字段是 allow：
        # 两个名字必须同源，否则 global breaker 永远「缺 allowlist」不可执行（复核 P1）。
        allow = spec.get("allowlist")
    allow_list = [str(x) for x in allow] if isinstance(allow, list) and allow else []
    if station is not None and stations[station].get("global_breakable") is not True:
        raise SwitchError("station {0!r} 未声明 global_breakable（回退表 stations 默认 false，"
                          "不得擅自扩大 global 熔断面）".format(station))
    if not allow_list:
        if station is None:
            raise SwitchError("breaker scope=global 需显式 allowlist 或可 global_breakable 的 station")
        allow_list = ["station:{0}".format(station)]
    target.update(station_id=station, allow=allow_list)
    return target


def _default_evidence_ref(target: dict) -> str:
    """身份证据引用（与 gate `_ladder_action` 的 evidence_ref 同格式）。

    autopilot `_switch_spec` 只转发动作身份字段（target/role_locator 已随动作下发，
    evidence_ref 仍可能缺）；缺 evidence_ref 时按 gate 同一约定由精确目标推出，绝不编造
    第三方证据。
    """
    scope = target["scope"]
    if scope == "station":
        return "supplier:{0}".format(target["station_id"])
    if scope == "model":
        return "model:{0}".format(target["model"])
    if scope == "channel":
        return "channel:{0}".format(",".join(str(c) for c in target["channel_ids"]))
    if scope == "supplier":
        return "supplier:{0}".format(target["supplier_id"])
    return "global"


def _circuit_entry(target: dict, spec: dict, policy: dict, now_ts: float) -> dict:
    """精确目标 → circuits.json 条目（契约 §5；只写慢层，不碰 cache 快照）。"""
    reason = str(spec.get("reason") or "").strip()
    if not reason:
        raise SwitchError("breaker action 缺 reason（电路必须带可审计理由）")
    evidence = str(spec.get("evidence_ref") or "").strip() or _default_evidence_ref(target)
    entry = {
        "scope": target["scope"],
        "station_id": target["station_id"],
        "provider_id": target["provider_id"],
        "model": target["model"],
        "state": "open",
        "reason": reason,
        "evidence_ref": evidence,
        "opened_at": _iso(now_ts),
        "expires_at": _circuit_expiry(spec, policy, now_ts, reason),
    }
    if target["scope"] in ("channel", "supplier"):
        entry["supplier_id"] = target["supplier_id"]
        entry["channel_ids"] = list(target["channel_ids"])
    if target["scope"] == "global":
        entry["allow"] = list(target["allow"])
    return entry


def _describe_target(entries: list[dict], target: dict) -> dict:
    """目标在给定 entries 里的条目描述；缺失 → state=None 的空描述（revert 可识别）。"""
    key = _circuit_key(target)
    for entry in entries:
        if _circuit_key(entry) == key:
            return _circuit_descriptor(entry)
    desc = _circuit_descriptor(target)
    desc["state"] = None
    return desc


def _circuit_surface(kind: str, mode: str, plan: dict, targets: list[dict]) -> dict:
    """电路面计划（before/after 带 revision 与 kind=circuit 描述，供 revert 直接消费）。"""
    scope = str(targets[0].get("scope") or "").lower() if targets else None
    before = {"kind": kind, "env": None, "scope": scope, "mode": mode, "surface": "circuits",
              "revision": plan["prev_revision"],
              "edits": [_describe_target(plan["prev_entries"], t) for t in targets]}
    after = {"kind": kind, "env": None, "scope": scope, "mode": mode, "surface": "circuits",
             "revision": plan["revision"],
             "edits": [_describe_target(plan["entries"], t) for t in targets]}
    return {"kind": kind, "env": None, "scope": scope, "mode": mode, "surface": "circuits",
            "edits": [], "circuit_targets": list(targets), "circuits": plan,
            "notes": plan["notes"], "before": before, "after": after}


def _plan_breaker(repo_root: Path, spec: dict, fallback: dict, *, state_dir=None,
                  now_ts: float):
    """breaker → 原子发布 circuits.json 的计划（零模板写、零 setup、零网络）。"""
    provider_models = _provider_models(repo_root)
    stations = _station_registry(repo_root, fallback, provider_models)
    target = _breaker_target(spec, stations, provider_models)
    entry = _circuit_entry(target, spec, fallback.get("policy") or {}, now_ts)
    plan = _plan_circuits(circuits_path(state_dir), [entry], now_ts=now_ts)
    return _circuit_surface("breaker", "switch", plan, [entry])


def _overlay_target(entry) -> dict:
    """overlay 条目的目标身份（before/after 快照的 `target`；与模板面 target 同观感）。

    主目标 = 条目自身四字段；`fallbacks` 是次选目标列表（同模型，最多 1 条；空列表或
    缺失 = 单目标语义）。快照只作审计/日志，不参与 relay 判定。
    """
    entry = entry if isinstance(entry, dict) else {}
    fallbacks = []
    raw = entry.get("fallback_targets")
    for child in raw if isinstance(raw, list) else []:
        child = child if isinstance(child, dict) else {}
        fallbacks.append({"station_id": child.get("target_station"),
                          "provider_id": child.get("target_provider"),
                          "model": child.get("target_model"),
                          "wire_model": child.get("target_wire")})
    return {"carrier": entry.get("carrier"), "source_model": entry.get("source_model"),
            "role": entry.get("role"),
            "station_id": entry.get("target_station"),
            "provider_id": entry.get("target_provider"),
            "model": entry.get("target_model"), "wire_model": entry.get("target_wire"),
            "canonical_model": entry.get("canonical_model"),
            "fallbacks": fallbacks}


def _overlay_signature(entries) -> str:
    """overlay 条目集合的规范文本（幂等判据 + 发布后逐字段自证）。

    与 `hot_route.normalize_entry` **同一实现**（契约字段白名单、字符串去空白、
    `fallback_targets` 子项同样规范化）：否则同一份条目会因为空白/子项键序/备用目标
    被算成「内容变了」，或让「同 revision 偷换备用目标」在自证面蒙混过关。
    """
    from scripts.libs import hot_route

    items = [hot_route.normalize_entry(entry) for entry in entries or []
             if isinstance(entry, dict)]
    items.sort(key=lambda e: tuple(str(e.get(name) or "") for name in hot_route.KEY_FIELDS))
    return json.dumps(items, sort_keys=True, ensure_ascii=False, default=str)


def _overlay_state(path: Path) -> dict:
    """读 overlay 档现状（**原始字节** + 解析结果；只读，不修复也不写）。

    前态恢复必须同时拿得到「字节」与「条目」：字节用于判定发布后磁盘是否仍等于前态
    （publish 零写入/自行失败），条目用于前向补偿发布。坏档不抛异常，只写 `error`
    （`doc=None` 即「前态不可作为补偿来源」，由调用方退回「移入废纸篓」路径）。

    返回 {"exists","raw","doc","revision","entries","error"}。
    """
    state = {"exists": False, "raw": None, "doc": None, "revision": None, "entries": None,
             "error": None}
    try:
        raw = path.read_bytes()
    except FileNotFoundError:
        return state
    except OSError as exc:
        state["exists"] = True
        state["error"] = "不可读（{0}: {1}）".format(type(exc).__name__, exc)
        return state
    state["exists"] = True
    state["raw"] = raw
    try:
        doc = json.loads(raw.decode("utf-8"))
    except (UnicodeDecodeError, ValueError) as exc:
        state["error"] = "非法 JSON（{0}: {1}）".format(type(exc).__name__, exc)
        return state
    if not isinstance(doc, dict):
        state["error"] = "顶层非对象"
        return state
    revision = doc.get("revision")
    entries = doc.get("entries")
    if isinstance(revision, bool) or not isinstance(revision, int) or revision < 1:
        state["error"] = "revision 非法（{0!r}）".format(revision)
        return state
    if not isinstance(entries, list) or not all(isinstance(e, dict) for e in entries):
        state["error"] = "entries 非法（须为对象列表）"
        return state
    state["doc"] = doc
    state["revision"] = revision
    state["entries"] = entries
    return state


_CREDENTIAL_HEADERS = ("authorization", "x-api-key", "api-key", "x-goog-api-key")


def _protocol_family(defn: dict) -> str:
    """relay manifest 的模型定义 → 协议族（与 provider.mjs `pathFitsRoute`/`npmOf` 同判据面）。

    只区分「路径能否互通」的粗粒度族：claude-code 与 @ai-sdk/anthropic 吃 `/messages`，
    gemini-key 永远不吃（路径带模型名，热改派必然 404），其余走原生路径（openai 兼容等）。
    """
    fmt = str(defn.get("format") or "")
    if fmt == "claude-code":
        return "claude-code"
    if fmt == "gemini-key":
        return "gemini-key"
    npm = str(defn.get("npm") or "")
    if npm == "@ai-sdk/anthropic":
        return "anthropic-messages"
    if npm == "@ai-sdk/google":
        return "gemini-key"
    return "native"


def _manifest_model(manifest: dict, names) -> tuple[str, dict] | None:
    """在 manifest 里按「出向 id 优先，其次 manifest 键」定位模型 → (key, def)。"""
    models = (manifest or {}).get("models")
    models = models if isinstance(models, dict) else {}
    wanted = [str(n) for n in names if n]
    for key, defn in models.items():
        if not isinstance(defn, dict):
            continue
        ident = str(defn.get("id") or "")
        if ident and ident in wanted:
            return key, defn
    for key, defn in models.items():
        if isinstance(defn, dict) and key in wanted:
            return key, defn
    for key, defn in models.items():
        if isinstance(defn, dict) and str(defn.get("id") or "") == "" and key in wanted:
            return key, defn
    return None


def _overlay_entry_problems(repo_root: Path, env: str, index, entry: dict,
                            fallback: dict, stations: dict,
                            provider_models: dict, *, label: str | None = None
                            ) -> tuple[list[str], list[str]]:
    """发布前逐条目标可达性读回（**零网络**）→ (steps, problems)。

    「hot-route.json 写成功 + 读回通过」只证明文件契约成立，不证明 relay 真能把请求送达
    目标：目标 manifest 缺模型/缺凭据/协议族不互通/身份别名未登记时，relay 会静默退回
    源路由（只落一条 overlay_target_unavailable）。四个面必须发布前自证：
      ① 目标站按 relay 插件投影（`<gen>/plugins/<target_station>/manifest.json` 存在）；
      ② 目标 manifest 含该模型（wire 优先），且带本目标自己的凭据（`conn.key` 或凭据头）；
      ③ 协议族与源模型一致且不是 gemini-key（路径带模型名，热改派必 404）；
      ④ 身份闭环：目标 wire 必须是**源站**块里 `source_model` 的已登记别名（同名除外），
         否则换路后每条 route event 的 served 都算源站 unknown → 自造 identity mismatch。
    返回的 steps 是成功证据（进 plan notes），problems 任一非空即零写入。
    `label`：日志/错误前缀（缺省 `overlay_entries[<index>]`；备用目标由调用方给精确标签）。
    `entry` 会被就地改写：解析出的目标 `def.id` 写回 `entry["target_wire"]`（主目标/备用
    目标同一套规则——备用子项由调用方用自己的副本承接这次写回）。
    """
    steps: list[str] = []
    problems: list[str] = []
    label = label or "overlay_entries[{0}]".format(index)
    carrier = str(entry.get("carrier") or "").strip()
    source_model = str(entry.get("source_model") or "").strip()
    station = str(entry.get("target_station") or "").strip()
    provider_raw = str(entry.get("target_provider") or "").strip()
    model = str(entry.get("target_model") or "").strip()
    wire = str(entry.get("target_wire") or model).strip()
    canonical = str(entry.get("canonical_model") or "").strip()
    if not station or not provider_raw or not model:
        return steps, ["{0}: target_station/target_provider/target_model 缺项".format(label)]
    dirs = [d for d in _generated_dir(repo_root, env) if (d / "routes.json").is_file()]
    if not dirs:
        return steps, ["{0}: 找不到 setup 产物（magpie/generated/{1}/routes.json），"
                       "无法证明目标可达".format(label, env)]
    gen_dir = dirs[0]
    projected = _generated_plugin_uids(gen_dir)
    if station not in projected:
        return steps, ["{0}: 目标站 {1} 未按 relay 插件投影（generated/{2}/plugins/），"
                       "relay 读不到目标 manifest".format(label, station, env)]
    target_manifest = _load_json(gen_dir / "plugins" / station / "manifest.json")
    if not isinstance(target_manifest, dict) or not isinstance(
            target_manifest.get("models"), dict):
        return steps, ["{0}: 目标 manifest 缺失/坏档（{1}）".format(
            label, gen_dir / "plugins" / station / "manifest.json")]
    # 目录名只是路径；relay 实际用的是 manifest.id（`built.manifest.id` = 目标身份）。
    # 两者不一致 ⇒ 热改派落到「我以为的站」以外的块（凭据/价格/记账全错），必须发布前判红。
    target_id = str(target_manifest.get("id") or "").strip()
    if target_id != station:
        return steps, ["{0}: 目标 manifest.id {1!r} ≠ 目标站 {2!r}"
                       "（relay 会按 manifest.id 认身份，热改派将落到非目标站）".format(
                           label, target_id, station)]
    target_models = target_manifest["models"]
    # relay 的出向名是 def.id，**不是** manifest 键：entry.target_wire 必须逐字等于 def.id，
    # 否则 relay 侧 `target_model_missing` 静默退回源路由（publish+readback 全绿但永不生效）。
    # 决策面给的 wire 若只是键名/模型名而 def.id 不同 → 这里**改写**成解析出的 def.id 并外显。
    target_seg = None
    target_def = None
    for key, defn in target_models.items():
        if isinstance(defn, dict) and str(defn.get("id") or "") == wire:
            target_seg, target_def = key, defn
            break
    if target_def is None:
        for key, defn in target_models.items():
            if not isinstance(defn, dict):
                continue
            if key in (model, wire) or str(defn.get("id") or "") == model:
                resolved = str(defn.get("id") or "").strip()
                if not resolved:
                    break
                target_seg, target_def = key, defn
                steps.append("目标 wire 解析：{0!r} → def.id={1!r}（manifest 键 {2!r}）".format(
                    wire, resolved, key))
                entry["target_wire"] = resolved
                wire = resolved
                break
    if target_def is None:
        return steps, ["{0}: 目标 manifest 不含模型 {1}（wire={2}，实得 {3}）".format(
            label, model, wire, sorted(target_models)[:8])]
    steps.append("目标 manifest OK：{0} 含 {1}（wire={2}）".format(station, model, wire))

    try:
        provider = _resolve_provider_id(provider_raw, stations, provider_models)
    except SwitchError as exc:
        return steps, ["{0}: {1}".format(label, exc)]
    if model not in provider_models.get(provider, set()):
        return steps, ["{0}: target 未登记——models.yml 的 {1} 不提供模型 {2!r}".format(
            label, provider, model)]
    if not _wire_equivalent(provider, wire, model, stations):
        return steps, ["{0}: wire {1!r} 不是 {2}/{3} 的已登记别名（stations[].aliases）".format(
            label, wire, provider, model)]
    steps.append("目标登记 OK：{0}/{1}（wire={2}）".format(provider, model, wire))

    conn = target_def.get("conn") if isinstance(target_def.get("conn"), dict) else {}
    headers = conn.get("headers") if isinstance(conn.get("headers"), dict) else {}
    has_key = isinstance(conn.get("key"), str) and conn.get("key").strip() != ""
    has_header = any(str(name).lower() in _CREDENTIAL_HEADERS for name in headers)
    if not (has_key or has_header):
        return steps, ["{0}: 目标模型 {1} 的 manifest 定义没有自有凭据"
                       "（conn.key / 凭据头皆缺）——relay 会判 target_credential_missing".format(
                           label, wire)]
    steps.append("目标凭据 OK：{0}/{1} 自带凭据".format(station, wire))

    # 协议族：目标不得是 gemini-key；同模型换站要求与源模型同族（路径互通）
    target_family = _protocol_family(target_def)
    if target_family == "gemini-key":
        return steps, ["{0}: 目标是 gemini-key 协议（模型名在路径里），relay 必定拒绝".format(
            label)]
    src_station = _match_station(carrier, stations)
    if src_station is None:
        problems.append("{0}: carrier {1!r} 不是已登记 station（源身份不可证）".format(
            label, carrier))
    src_manifest = None
    if src_station and src_station in projected:
        # 源 manifest 的目录名是**插件 uid**（station id），不是条目里的展示名（A6API）。
        src_manifest = _load_json(gen_dir / "plugins" / src_station / "manifest.json")
    if isinstance(src_manifest, dict):
        src_found = _manifest_model(src_manifest, (source_model,))
        if src_found is None:
            problems.append("{0}: 源 carrier manifest 不含 source_model {1!r}"
                            "（relay 不会命中该 overlay 条目 → 发布即 no-op）".format(
                                label, source_model))
        else:
            src_seg, src_def = src_found
            src_family = _protocol_family(src_def)
            if src_family != target_family:
                problems.append("{0}: 协议族不互通（源 {1} vs 目标 {2}）".format(
                    label, src_family, target_family))
            declared = str(src_def.get("canonical_model") or src_seg).strip()
            # 双端 canonical 实比（条目只能是 role="*"）：源模型解析出的 canonical 必须与
            # 条目、目标 manifest 解析出的 canonical 三者逐字相等——relay 侧就是按这三串
            # 判同模型的，任何一环不同都只会静默退回源路由。
            target_canonical = str(target_def.get("canonical_model") or target_seg).strip()
            if declared != canonical:
                problems.append(
                    "{0}: 源模型 canonical 必须与条目逐字相等（源 {1!r} ≠ 条目 "
                    "{2!r}）".format(label, declared, canonical))
            elif target_canonical != declared:
                problems.append(
                    "{0}: 目标 canonical {1!r} ≠ 源 canonical {2!r}"
                    "（relay 会判不同模型 → 不命中）".format(
                        label, target_canonical, declared))
            # 能力兼容（同模型换站不得比源更窄）：上限/工具/图片 —— 目标更窄会把请求打成
            # 上游 400（relay 的 pathFitsRoute 只看协议面，看不到这些）。
            src_limit = src_def.get("limit") if isinstance(src_def.get("limit"), dict) else {}
            tgt_limit = (target_def.get("limit")
                         if isinstance(target_def.get("limit"), dict) else {})
            for key in ("context", "output"):
                src_cap = src_limit.get(key)
                tgt_cap = tgt_limit.get(key)
                if isinstance(src_cap, (int, float)) and isinstance(tgt_cap, (int, float)) \
                        and not isinstance(src_cap, bool) and not isinstance(tgt_cap, bool) \
                        and tgt_cap < src_cap:
                    problems.append("{0}: 目标 {1} 上限 {2} < 源 {3}（能力更窄）".format(
                        label, key, tgt_cap, src_cap))
            if src_def.get("tool_call") is True and target_def.get("tool_call") is False:
                problems.append("{0}: 目标不支持 tool_call（源支持）".format(label))
            src_mod = (src_def.get("modalities") or {}).get("input") \
                if isinstance(src_def.get("modalities"), dict) else None
            tgt_mod = (target_def.get("modalities") or {}).get("input") \
                if isinstance(target_def.get("modalities"), dict) else None
            if isinstance(src_mod, list) and isinstance(tgt_mod, list):
                missing = [m for m in src_mod if m not in tgt_mod]
                if missing:
                    problems.append("{0}: 目标缺输入模态 {1}".format(label, missing))
            steps.append("源 manifest OK：{0} 含 {1}（族 {2}）".format(
                src_station, source_model, src_family))
    elif src_station is not None:
        problems.append("{0}: 源 carrier {1} 未按 relay 插件投影（overlay 永远命中不了）".format(
            label, src_station))

    # 身份闭环（条目只能是同模型 role="*"）：目标 wire 必须登记在**源站**块的别名里
    # （同名除外），否则换路后 served 会被算成源站 unknown → 自造 identity mismatch。
    if src_station is not None and wire != source_model:
        aliases = (stations[src_station].get("aliases") or {})
        registered = {str(a) for a in (aliases.get(source_model) or [])}
        if wire not in registered:
            problems.append(
                "{0}: 身份闭环缺登记——stations[{1}].aliases[{2}] 不含 wire {3!r}"
                "（overlay 换路后 served 会被算成源站 unknown → 自造 identity mismatch）".format(
                    label, src_station, source_model, wire))
        else:
            steps.append("身份闭环 OK：{0}.aliases[{1}] ∋ {2}".format(
                src_station, source_model, wire))
    return steps, problems


def _plan_overlay(spec: dict, fallback: dict, *, repo_root: Path, env: str,
                  state_dir=None, now_ts: float):
    """热 overlay 面 → 只发布 state_dir/hot-route.json 的计划（零模板写、零 setup、零电路）。

    与模板面的关键差别：**合并发布**。relay 只认文件里的集合，所以每次发布必须保留现有
    档里未过期、身份键不同且**仍合契约**的其它条目——否则 tick1 发的 A 模型 overlay 会被
    tick2 的 B 模型 overlay 静默删掉（A 的流量回到可能正被电路拦住的源站），而两次都记成功；
    反之，旧档里已不合契约的条目（典型是契约收紧前发布的具体 role）必须剔除并外显，
    原样保留等于把被拒绝的条目重新写回去。

    顺序：全量字段校验（只接受 `role="*"` 同模型，具体 role 一律拒；身份键
    `(carrier, source_model, role)` 必须唯一——重复键在这一步就零写入拒绝）→ 逐条目标
    可达性读回（manifest 存在/`manifest.id` 等于目标站/含模型/自有凭据/协议族/能力/身份
    别名，见 `_overlay_entry_problems`）→ 与现有未过期条目按身份键合并 → 计划。
    任何一条不合法或不可达 → SwitchError（**零写入**，旧档原样）；before = 现有条目，
    after = 合并结果；两者逐字段相同即「已是目标态」（幂等，不涨 revision）。
    旧档里手工写出的重复身份键按首条保留（relay `entry_for` 首命中语义）并外显去重，
    否则一份坏档会让后续**每次**发布都被 publish 以重复键拒绝 → 热 overlay 面永久锁死。
    """
    from scripts.libs import hot_route

    raw = spec.get("overlay_entries")
    if not isinstance(raw, list) or not raw:
        raise SwitchError("surface={0} 需 overlay_entries 非空条目列表（当前 {1!r}）".format(
            OVERLAY_SURFACE, raw))
    kind = str(spec.get("kind") or "").strip()
    if not kind:
        raise SwitchError("surface={0} 需 kind（审计标签：本次热 overlay 的动作种类）".format(
            OVERLAY_SURFACE))
    problems: list[str] = []
    for idx, entry in enumerate(raw):
        problems.extend("overlay_entries[{0}]: {1}".format(idx, problem)
                        for problem in hot_route.validate_entry(entry))
    # 身份键唯一是发布契约的第一不变量（hot_route.publish 也会拒，但计划面必须先拦：
    # 重复键的动作连 before/after 快照都不成立，且不该先付目标读回的代价）。
    seen_keys: dict[tuple, int] = {}
    for idx, entry in enumerate(raw):
        key = hot_route.entry_key(entry)
        if key in seen_keys:
            problems.append(
                "overlay_entries[{0}]: 身份键重复 {1!r}（与 overlay_entries[{2}] 相同；"
                "(carrier, source_model, role) 必须唯一）".format(idx, key, seen_keys[key]))
            continue
        seen_keys[key] = idx
    if problems:
        raise SwitchError("hot overlay 条目非法（零写入）：{0}".format("；".join(problems)))

    # 浅拷贝条目 + 深拷贝备用子项：解析目标 def.id 时会就地改写 target_wire（主目标改写
    # 条目副本本身，备用改写子项），绝不能把调用方 spec 里的对象改掉。
    entries = []
    for entry in raw:
        item = dict(entry)
        children = item.get("fallback_targets")
        if isinstance(children, list):
            item["fallback_targets"] = [dict(child) if isinstance(child, dict) else child
                                        for child in children]
        entries.append(item)
    # ---- 目标可达性读回（发布前自证，零网络；失败 = 零写入，旧档不动）
    try:
        stations = _station_registry(repo_root, fallback)
        provider_models = _provider_models(repo_root)
    except (SwitchError, OSError) as exc:
        raise SwitchError("hot overlay 目标读回不可用（零写入）：{0}: {1}".format(
            type(exc).__name__, exc)) from None
    steps: list[str] = []
    for idx, entry in enumerate(entries):
        entry_steps, entry_problems = _overlay_entry_problems(
            repo_root, env, idx, entry, fallback, stations, provider_models)
        steps.extend(entry_steps)
        problems.extend(entry_problems)
        # 备用目标（`fallback_targets`，最多 1 条）走**同一套**目标可达性读回：把子项四元组
        # 叠加到父条目副本上，复用 manifest.id/manifest 模型/自有凭据/协议族/能力/身份别名
        # 全部判据；解析出的目标 def.id 写回子项（relay 的出向名只认 def.id）。
        # 不能用父条目自身的解析结果顶替——备用是**另一个站**，可达性必须独立自证。
        children = entry.get("fallback_targets")
        for j, child in enumerate(children if isinstance(children, list) else []):
            if not isinstance(child, dict):
                continue   # 形状问题已由 hot_route.validate_entry 判红
            child_label = "overlay_entries[{0}].fallback_targets[{1}]".format(idx, j)
            probe = {name: value for name, value in entry.items()
                     if name != "fallback_targets"}
            probe.update({name: child[name] for name in child
                          if name in ("target_station", "target_provider",
                                      "target_model", "target_wire")})
            child_steps, child_problems = _overlay_entry_problems(
                repo_root, env, None, probe, fallback, stations, provider_models,
                label=child_label)
            resolved_wire = probe.get("target_wire")
            if isinstance(resolved_wire, str) and resolved_wire.strip():
                child["target_wire"] = resolved_wire.strip()
            steps.extend("{0}: {1}".format(child_label, step) for step in child_steps)
            problems.extend(child_problems)
    if problems:
        raise SwitchError("hot overlay 目标不可达（零写入）：{0}".format("；".join(problems)))
    # wire 可能已被解析改写（seg/模型名 → manifest def.id）：发布前按终态再校验一遍契约，
    # 绝不让「解析后的条目」绕过 hot_route 的字段/身份规则。
    for idx, entry in enumerate(entries):
        problems.extend("overlay_entries[{0}]（解析后）: {1}".format(idx, problem)
                        for problem in hot_route.validate_entry(entry))
    if problems:
        raise SwitchError("hot overlay 条目非法（零写入）：{0}".format("；".join(problems)))
    # 按落盘形态规范化（去空白、丢空 fallback_targets）：published doc / before-after 快照 /
    # 幂等签名三处必须看同一份文本，否则带空白的 spec 会在快照里显示成「另一个目标」。
    entries = [hot_route.normalize_entry(entry) for entry in entries]

    loaded = hot_route.load(state_dir)
    before_entries = hot_route.active_entries(loaded["doc"], now=now_ts)
    # ---- 合并：身份键 = (carrier, source_model, role)；同键用新条目替换，其它条目原样保留。
    # 但**旧档里已不合契约的条目必须被剔除**（典型：契约收紧前发布的具体 role 条目）：
    # 原样保留等于把已被拒绝的条目重新写回去，发布成功就成了「偷偷续命」。
    fresh_keys = {hot_route.entry_key(entry): idx for idx, entry in enumerate(entries)}
    merged: list[dict] = []
    replaced: list[dict] = []
    dropped: list[tuple[dict, list[str]]] = []
    duplicates: list[dict] = []
    kept_keys: set[tuple] = set()
    for old in before_entries:
        key = hot_route.entry_key(old)
        if key in fresh_keys:
            replaced.append(old)
            continue
        stale = hot_route.validate_entry(old)
        if stale:
            dropped.append((old, stale))
            continue
        if key in kept_keys:
            # 本写者恒拒重复键，所以这里只可能是手工/旧版写出来的重复条目：保留首条
            # （与 relay `entry_for` 的首命中语义一致），否则这份档会让**每次**发布都
            # 被 publish 以「重复键」拒绝 —— 一个坏档把热 overlay 面永久锁死。
            duplicates.append(old)
            continue
        kept_keys.add(key)
        merged.append(dict(old))
    merged.extend(entries)
    # 热 overlay 不按 scope 归类（relay 命中键是 carrier+source_model+role），只有调用方
    # 显式给出才记录，绝不从一个条目反推电路 scope。
    scope = str(spec.get("scope") or "").strip().lower() or None

    notes = ["hot overlay：{0} 条新条目 → {1}（合并后 {2} 条；零模板写、零 setup、零电路）"
             .format(len(entries), hot_route.overlay_path(state_dir), len(merged))]
    if replaced:
        notes.append("同身份键替换 {0} 条（{1}）".format(
            len(replaced), ", ".join("{0}/{1}/{2}".format(
                e.get("carrier"), e.get("source_model"), e.get("role"))
                for e in replaced)))
    if dropped:
        # 旧档里已不合契约的条目被剔除（不外显就等于静默续命）
        notes.append("剔除 {0} 条不合契约的现存条目（{1}）".format(
            len(dropped), "；".join("{0}/{1}/{2}: {3}".format(
                e.get("carrier"), e.get("source_model"), e.get("role"),
                "；".join(problems)) for e, problems in dropped)))
    if duplicates:
        # 外显去重：静默丢掉一条现存条目 = 悄悄把别人的换路撤销而不留证据
        notes.append("去重 {0} 条重复身份键的现存条目（保留首条，relay 首命中语义；{1}）".format(
            len(duplicates), ", ".join("{0}/{1}/{2}".format(
                e.get("carrier"), e.get("source_model"), e.get("role"))
                for e in duplicates)))
    if not loaded["ok"] and Path(loaded["path"]).exists():
        notes.append("现有 overlay 不可用（{0}）：按 revision 从 1 重新发布".format(
            loaded["error"]))
    notes.extend(steps)
    for entry in entries:
        notes.append("overlay {0}/{1} role=* → {2}/{3}/{4}{5}（同模型热 overlay）".format(
            entry.get("carrier"), entry.get("source_model"),
            entry.get("target_station"), entry.get("target_provider"),
            entry.get("target_model"),
            "" if entry.get("target_wire") == entry.get("target_model")
            else " wire={0}".format(entry.get("target_wire"))))
        for child in entry.get("fallback_targets") or []:
            if not isinstance(child, dict):
                continue
            notes.append("overlay 备用 {0}/{1} → {2}/{3}/{4}{5}（同模型次选）".format(
                entry.get("carrier"), entry.get("source_model"),
                child.get("target_station"), child.get("target_provider"),
                child.get("target_model"),
                "" if child.get("target_wire") == child.get("target_model")
                else " wire={0}".format(child.get("target_wire"))))

    before = {"kind": kind, "env": env or None, "scope": scope, "mode": OVERLAY_MODE,
              "surface": OVERLAY_SURFACE,
              # 无现存 overlay → 无可对照目标（before.target=None；after 才是本次目标）
              "target": _overlay_target(before_entries[0]) if before_entries else None,
              "entries": before_entries}
    after = {"kind": kind, "env": env or None, "scope": scope, "mode": OVERLAY_MODE,
             "surface": OVERLAY_SURFACE, "target": _overlay_target(entries[0]),
             "entries": merged}
    return {"kind": kind, "env": env or None, "scope": scope, "mode": OVERLAY_MODE,
            "surface": OVERLAY_SURFACE, "entries": merged,
            "edits": [], "circuit_targets": [], "circuits": None, "notes": notes,
            "before": before, "after": after}


def _resolve_revert_path(repo_root: Path, rel: str) -> Path:
    """revert 目标路径 → 仓库内 resolved 绝对路径；仓库外/`..`/绝对路径 → SwitchError。"""
    raw = str(rel or "").strip()
    if not raw:
        raise SwitchError("回滚目标缺 path")
    candidate = Path(raw)
    if candidate.is_absolute():
        raise SwitchError("回滚目标必须是仓库相对路径: {0}".format(raw))
    if ".." in candidate.parts:
        raise SwitchError("回滚目标含 `..`（拒绝越界路径）: {0}".format(raw))
    root = repo_root.resolve()
    resolved = (root / candidate).resolve()
    if resolved != root and root not in resolved.parents:
        raise SwitchError("回滚目标解析到仓库外: {0}".format(raw))
    return resolved


def _plan_revert(repo_root: Path, env_in, spec: dict, *, state_dir=None, now_ts: float):
    """回滚面：电路条目 → released；模板条目 → 白名单内改回前态（零写入计划）。"""
    entries = spec.get("revert")
    if not isinstance(entries, list) or not entries:
        raise SwitchError("revert spec 缺 revert 编辑清单（无可回滚目标）")
    circuits: list[dict] = []
    templates: list[dict] = []
    for entry in entries:
        if not isinstance(entry, dict):
            raise SwitchError("revert 编辑项形态错误: {0!r}".format(entry))
        if str(entry.get("kind") or "") == "circuit":
            circuits.append(entry)
        else:
            templates.append(entry)
    if circuits and templates:
        raise SwitchError("一次回滚只能作用于一种面（模板/电路）")
    kind = str(spec.get("kind") or "revert")
    if circuits:
        plan = _plan_circuit_release(circuits_path(state_dir), circuits, now_ts=now_ts)
        return _circuit_surface(kind, "revert", plan, circuits)

    env = _resolve_env(env_in)
    root_resolved = Path(repo_root).resolve()
    allowed = {p.resolve() for p in _config_files(repo_root, env)}
    allowed_names = sorted(p.relative_to(root_resolved).as_posix() for p in allowed)
    env_base = _env_base(env)
    effective: dict = {}
    edits: list[dict] = []
    notes: list[str] = []
    for entry in templates:
        locator = entry.get("locator")
        if not isinstance(locator, dict):
            raise SwitchError("revert 编辑项缺 locator: {0!r}".format(entry))
        rel = str(entry.get("path") or "")
        path = _resolve_revert_path(repo_root, rel)
        if path not in allowed:
            raise SwitchError("回滚目标不在当前 base-env 可写白名单（只允许 {0}）: {1}".format(
                allowed_names, rel or "<空>"))
        target = entry.get("value")
        if target is None:
            raise SwitchError("回滚目标缺 value: {0}".format(rel))
        text = path.read_text(encoding="utf-8")
        if locator.get("type") == "binding":
            # 绑定回滚：现值取集中表有效值（唯一读取真源），键行号只作审计定位；
            # 落地同走结构化键更新（目标值等于 common 声明值 → 删 env 覆盖）。
            if not effective:
                effective = _effective_bindings(repo_root, env)
            key = _binding_locator_path(locator, "revert")
            if key not in effective:
                raise SwitchError("集中表中找不到绑定 {0}（env={1}）".format(key, env))
            current = effective[key]
            line_no = _roles_effective_line(text, env_base, key)
        else:
            line_no, current = _get_locator(text, locator)
        if current == str(target):
            notes.append("{0}: 已处于回滚目标态 {1}（跳过）".format(_describe(locator), target))
            continue
        notes.append("{0}: {1} → {2}".format(_describe(locator), current, target))
        edits.append({"path": path, "rel": rel, "locator": locator,
                      "old": current, "new": str(target), "line": line_no,
                      "env_base": env_base})
    before = {"kind": kind, "env": env, "scope": None, "mode": "revert", "surface": "template",
              "target": None,
              "edits": [{"path": e["rel"], "locator": e["locator"], "value": e["old"],
                         "line": e["line"]} for e in edits]}
    after = {"kind": kind, "env": env, "scope": None, "mode": "revert", "surface": "template",
             "target": None,
             "edits": [{"path": e["rel"], "locator": e["locator"], "value": e["new"],
                        "line": e["line"]} for e in edits]}
    return {"kind": kind, "env": env, "scope": None, "mode": "revert", "surface": "template",
            "edits": edits, "circuit_targets": [], "circuits": None,
            "notes": notes, "before": before, "after": after}


def _plan_switch(repo_root: Path, env_in, spec: dict, *, state_dir=None, now_ts: float):
    """spec → 计划（**不写任何文件**）；surface ∈ {template, circuits, hot_route}。"""
    spec = spec or {}
    kind = str(spec.get("kind") or "")
    if spec.get("revert"):
        return _plan_revert(repo_root, env_in, spec, state_dir=state_dir, now_ts=now_ts)
    if str(spec.get("surface") or "") == OVERLAY_SURFACE:
        # 热 overlay 面在 kind 分派**之前**收口：它不是模板动作（kind 只作审计标签），
        # 绝不落到 station_swap/role_swap/breaker 的任何写入路径。
        return _plan_overlay(spec, load_fallback(repo_root / FALLBACK_REL),
                             repo_root=repo_root,
                             env=_resolve_env(str(env_in) if env_in else None),
                             state_dir=state_dir, now_ts=now_ts)
    if kind not in SWITCH_KINDS:
        raise SwitchError("未知 switch kind {0!r}（支持 {1}）".format(kind, list(SWITCH_KINDS)))
    fallback = load_fallback(repo_root / FALLBACK_REL)
    if kind == "breaker":
        return _plan_breaker(repo_root, spec, fallback, state_dir=state_dir, now_ts=now_ts)
    env = _resolve_env(env_in)
    if kind == "role_swap":
        edits, notes, target = _plan_role_swap(repo_root, env, spec, fallback)
    else:
        edits, notes, target = _plan_station_swap(repo_root, env, spec, fallback)
    before = {"kind": kind, "env": env, "scope": None, "mode": "switch", "surface": "template",
              "target": None,
              "edits": [{"path": e["rel"], "locator": e["locator"], "value": e["old"],
                         "line": e["line"]} for e in edits]}
    after = {"kind": kind, "env": env, "scope": None, "mode": "switch", "surface": "template",
             "target": target,
             "edits": [{"path": e["rel"], "locator": e["locator"], "value": e["new"],
                        "line": e["line"]} for e in edits]}
    return {"kind": kind, "env": env, "scope": None, "mode": "switch", "surface": "template",
            "edits": edits, "circuit_targets": [], "circuits": None,
            "notes": notes, "before": before, "after": after}


# ---------------------------------------------------------------- 读回面

def _load_json(path: Path):
    try:
        return json.loads(path.read_text(encoding="utf-8"))
    except (OSError, ValueError):
        return None


def _generated_dir(repo_root: Path, env: str) -> list[Path]:
    """setup 产物候选目录（env 全名优先，其次 env_base）。"""
    bases = [env]
    base = _env_base(env)
    if base and base != env:
        bases.append(base)
    return [repo_root / "magpie" / "generated" / b for b in bases]


def _route_pointer_matches(route: dict, locator: dict) -> bool:
    source = str(route.get("source") or "")
    pointer = source.split("#", 1)[1] if "#" in source else ""
    if locator.get("kind") == "role":
        return pointer == "modelRoles.{0}".format(locator.get("name"))
    want = "{0}.agentModelOverrides.{1}".format(locator.get("parent"), locator.get("name"))
    return pointer == want


def _default_live_config_dir(home: Path | None = None, xdg: str | None = None) -> Path:
    """Magpie live 配置目录（与 `magpie_service.prepare_service_home` 同口径）：

    `$XDG_CONFIG_HOME/magpie`（绝对路径才认），否则 `<home>/.config/magpie`。
    `xdg` 显式传入优先（switch_fn 用子进程 env 的 HOME/XDG，读回面与 setup 同环境）。
    """
    base_home = Path(home) if home is not None else Path(os.path.expanduser("~"))
    token = xdg if xdg is not None else (os.environ.get("XDG_CONFIG_HOME") or "")
    base = Path(token) if token and os.path.isabs(token) else base_home / ".config"
    return base / "magpie"


def _generated_plugin_uids(gen_dir: Path) -> set[str]:
    """generated 目录里**已投影为 relay 插件**的 carrier uid 集合。

    真源 = `plugins.json` 的 `plugins[].spec/options.manifest`（形如
    `__REPO__/magpie/generated/<env>/plugins/<uid>`），回落 `plugins/*/` 目录名。
    没被投影的 provider（订阅/未收编站）→ 不在集合里（manifest 断言「不适用」）。
    """
    uids: set[str] = set()
    doc = _load_json(gen_dir / "plugins.json")
    entries = doc.get("plugins") if isinstance(doc, dict) else None
    for entry in entries or []:
        if not isinstance(entry, dict):
            continue
        options = entry.get("options") if isinstance(entry.get("options"), dict) else {}
        for raw in (options.get("manifest"), entry.get("spec")):
            text = str(raw or "").replace("\\", "/").rstrip("/")
            if not text:
                continue
            if text.endswith("/manifest.json"):
                text = text[: -len("/manifest.json")]
            marker = "/plugins/"
            if marker in text:
                tail = text.split(marker, 1)[1].split("/", 1)[0]
                if tail:
                    uids.add(tail)
    plugins_dir = gen_dir / "plugins"
    if plugins_dir.is_dir():
        for child in plugins_dir.iterdir():
            if child.is_dir():
                uids.add(child.name)
    return uids


def _readback_manifests(gen_dir: Path, targets: list[tuple[str, str]],
                        projected: set[str] | None = None) -> tuple[list[str], list[str]]:
    """断言 2：目标 carrier 的 generated manifest 存在且含该模型（relay 暴露名口径）。

    manifest 的模型键是**暴露名**（源 id 可能带厂商前缀，如 `mify` 的 `glm-5.3` 对应
    `zhipuai/glm-5.3`），故按 model 末段匹配；目标是订阅/未投影 provider → 记不适用。
    返回 (steps, problems)。
    """
    problems: list[str] = []
    steps: list[str] = []
    if projected is None:
        projected = _generated_plugin_uids(gen_dir)
    for provider, model in targets:
        uid = _operator_uid(provider)
        if uid not in projected:
            steps.append("读回不适用：{0} 未按 relay 插件投影（manifest 断言跳过）".format(provider))
            continue
        path = gen_dir / "plugins" / uid / "manifest.json"
        doc = _load_json(path)
        if not isinstance(doc, dict):
            problems.append("{0}: generated manifest 缺失/坏档（{1}）".format(provider, path))
            continue
        models = doc.get("models") if isinstance(doc.get("models"), dict) else {}
        tail = str(model).rsplit("/", 1)[-1]
        if model not in models and tail not in models:
            problems.append("{0}: manifest 不含模型 {1}（实得 {2}）".format(
                provider, model, sorted(models)[:6]))
            continue
        steps.append("读回 OK：manifest {0} 含 {1}".format(uid, model))
    return steps, problems


def _readback_live_links(gen_dir: Path, live_dir: Path | None) -> tuple[list[str], list[str]]:
    """断言 3：live 投影软链必须指向**本次** generated 目录（指向别的 env = 不符）。

    live 目录不存在 / 三个 JSON 都不是软链（未采用该投影协议）→ 不适用（跳过并写明）。
    任何一个软链解析到别处 → 不符：magpie 正在读旧 env 的产物，切换根本没生效。
    返回 (steps, problems)。
    """
    steps: list[str] = []
    live = Path(live_dir) if live_dir is not None else _default_live_config_dir()
    if not live.is_dir():
        steps.append("读回不适用：live 配置目录不存在（{0}）".format(live))
        return steps, []
    names = ("providers.json", "settings.json", "plugins.json")
    links = [live / name for name in names if (live / name).is_symlink()]
    if not links:
        steps.append("读回不适用：live 目录未采用软链投影（{0}）".format(live))
        return steps, []
    problems: list[str] = []
    want_dir = gen_dir.resolve()
    for path in links:
        real = Path(os.path.realpath(path))
        if real.parent != want_dir:
            problems.append("{0}: live 软链指向 {1}，期望 {2}".format(
                path.name, real, want_dir / path.name))
            continue
        steps.append("读回 OK：live 软链 {0} → {1}".format(path.name, real))
    return steps, problems


def _readback_consumer_models(models_path: Path | None,
                              targets: list[tuple[str, str, str]]) -> tuple[list[str], list[str]]:
    """断言 5：OMP catalog 实际键——consumer 的 MP 模型表含该绑定**实际使用**的键。

    键 = `<carrier uid>/<模型段>`（具体引用 `MP/<该键>`）；按精确键要求，绝不放宽到
    兄弟键冒充。consumer 文件不存在 / 没有 `providers.MP` → 不适用（该机未把网关当
    消费面）；有 MP 块但查不到键 → 不符（切换与消费端可见模型脱节）。返回 (steps, problems)。
    """
    from scripts.libs.yaml_compat import safe_load

    steps: list[str] = []
    path = Path(models_path) if models_path is not None else None
    if path is None or not path.is_file():
        steps.append("读回不适用：consumer models.yml 不存在（{0}）".format(path))
        return steps, []
    try:
        doc = safe_load(path.read_text(encoding="utf-8")) or {}
    except (OSError, ValueError) as exc:
        steps.append("读回不适用：consumer models.yml 不可解析（{0}: {1}）".format(path, exc))
        return steps, []
    providers = doc.get("providers") if isinstance(doc, dict) else None
    block = providers.get("MP") if isinstance(providers, dict) else None
    if not isinstance(block, dict):
        steps.append("读回不适用：consumer 未配置 MP 网关（{0}）".format(path))
        return steps, []
    keys: set[str] = set()
    overrides = block.get("modelOverrides")
    if isinstance(overrides, dict):
        keys.update(str(k) for k in overrides)
    models = block.get("models")
    for item in models if isinstance(models, list) else []:
        if isinstance(item, str):
            keys.add(item)
        elif isinstance(item, dict):
            value = item.get("id") or item.get("model") or item.get("name")
            if value:
                keys.add(str(value))
    problems: list[str] = []
    for _provider, _model, catalog_key in targets:
        catalog_key = str(catalog_key)
        if catalog_key in keys:
            steps.append("读回 OK：consumer MP 表含 {0}".format(catalog_key))
            continue
        problems.append("consumer MP 模型表不含 {0}（provider={1}）".format(
            catalog_key, _provider))
    return steps, problems


def _readback(repo_root: Path, env: str, plan: dict, *, live_config_dir=None,
              consumer_models_path=None, skip=()) -> list[str]:
    """setup 产物读回断言（模板面）：routes/具体模型引用/manifest/live 软链/OMP catalog 同断言。

    任一「不符」→ SwitchError（调用方回滚模板，绝不记 applied）。环境本身不具备该面
    的项记「不适用」并跳过（原因写进 steps）；`skip` 是调用方显式注入的跳过集
    （`manifest`/`live_link`/`consumer_models`），默认严格：不隐式跳过任何已具备的面。
    """
    skip = {str(s) for s in (skip or ())}
    steps: list[str] = []
    binding_edits = [e for e in plan["after"]["edits"] if e["locator"]["type"] == "binding"]
    if not binding_edits:
        steps.append("读回：无可断言编辑（已是目标态）")
        return steps

    dirs = [d for d in _generated_dir(repo_root, env) if (d / "routes.json").is_file()]
    if not dirs:
        raise SwitchError("读回失败：找不到 setup 产物 routes.json（magpie/generated/{0}/）".format(env))
    gen_dir = dirs[0]
    routes = _load_json(gen_dir / "routes.json")
    if not isinstance(routes, list):
        raise SwitchError("读回失败：routes.json 形态异常（{0}）".format(gen_dir))

    problems: list[str] = []
    targets: list[tuple[str, str, str]] = []
    projected = _generated_plugin_uids(gen_dir)
    for e in binding_edits:
        want = e["value"]
        provider, model, effort = _split_ref(want)
        want_ref = "{0}/{1}".format(provider, model)
        want_effort = _norm_effort(effort)
        hits = [r for r in routes if isinstance(r, dict)
                and _route_pointer_matches(r, e["locator"])]
        if not hits:
            problems.append("{0}: 路由表无对应 source（{1}）".format(
                _describe(e["locator"]), e["path"]))
            continue
        # `_split_ref` 拆 effort 后分别比对 `source_ref`（不带 effort）与 `effort`
        matched = [r for r in hits
                   if str(r.get("source_ref")) == want_ref
                   and _norm_effort(r.get("effort")) == want_effort]
        if not matched:
            got = sorted({(str(r.get("source_ref")), _norm_effort(r.get("effort")))
                          for r in hits})
            problems.append("{0}: 期望 source_ref={1} effort={2}，实得 {3}".format(
                _describe(e["locator"]), want_ref, want_effort or "<无>", got))
            continue
        if not any(str(r.get("model")) == model for r in matched):
            problems.append("{0}: 路由 model 未落到 {1}".format(_describe(e["locator"]), model))
            continue
        # provider/model 连接：relay carrier 的路由表带 `upstream`=运营商 uid，必须与目标
        # provider 的投影一致（模板值对、落地面却连着别的 carrier）。订阅/私有 provider 的
        # upstream 是订阅宿主名（openai-codex → codex），不是运营商 uid → 不在此断言。
        uid = _operator_uid(provider)
        if uid in projected:
            upstreams = {str(r.get("upstream")) for r in matched if _nz(r.get("upstream"))}
            if upstreams and uid not in upstreams:
                problems.append("{0}: 路由 upstream={1}，期望 {2}".format(
                    _describe(e["locator"]), sorted(upstreams), uid))
                continue
        # 具体模型引用（2026-11-21 用户裁定取消角色组）+ OMP catalog 实际键
        member_key = _gateway_model_key(provider, model)
        catalog_key = member_key
        bad_row = False
        for r in matched:
            gw = str(r.get("gateway_ref") or "")
            if gw != "MP/{0}".format(member_key):
                problems.append("{0}: gateway_ref={1}，期望具体引用 MP/{2}".format(
                    _describe(e["locator"]), gw, member_key))
                bad_row = True
        if bad_row:
            continue
        steps.append("读回 OK：具体引用 MP/{0}（{1}）".format(
            member_key, _describe(e["locator"])))
        targets.append((provider, model, catalog_key))
        steps.append("读回 OK：{0} → {1}".format(_describe(e["locator"]), want))

    if targets:
        if "manifest" in skip:
            steps.append("读回跳过：generated manifest（调用方显式注入 readback_skip）")
        else:
            extra_steps, extra_problems = _readback_manifests(
                gen_dir, [(p, m) for p, m, _k in targets], projected)
            steps.extend(extra_steps)
            problems.extend(extra_problems)
        if "live_link" in skip:
            steps.append("读回跳过：live 投影软链（调用方显式注入 readback_skip）")
        else:
            extra_steps, extra_problems = _readback_live_links(
                gen_dir, live_config_dir if live_config_dir is not None else
                _default_live_config_dir())
            steps.extend(extra_steps)
            problems.extend(extra_problems)
        if "consumer_models" in skip:
            steps.append("读回跳过：consumer MP 模型表（调用方显式注入 readback_skip）")
        else:
            extra_steps, extra_problems = _readback_consumer_models(
                consumer_models_path, targets)
            steps.extend(extra_steps)
            problems.extend(extra_problems)
    if problems:
        raise SwitchError("读回断言失败：" + "; ".join(problems))
    return steps


# ---------------------------------------------------------------- 执行面

def _backup(path: Path, stamp: str) -> Path:
    bak = path.with_name("{0}.bak.{1}".format(path.name, stamp))
    shutil.copy2(path, bak)
    return bak


def _atomic_write(path: Path, text: str) -> None:
    tmp = path.with_name("{0}.tmp.{1}".format(path.name, os.getpid()))
    tmp.write_text(text, encoding="utf-8")
    os.replace(tmp, path)


def _render(repo_root: Path, edits) -> dict:
    """全量内存渲染（任一冲突 → SwitchError，此时零写入）。返回 {Path: (rel, old, new)}。

    角色改写（locator.type == "binding"）走 roles.yml **结构化键更新**（写
    `envs.<env_base>.<locator>` 覆盖键，目标值等于 common 声明值 → 删覆盖）；
    非角色编辑保持原实现（`_set_locator` 行级改值）。
    """
    texts: dict[Path, str] = {}
    meta: dict[Path, dict] = {}
    for e in edits:
        path = Path(e["path"])
        cur = texts.get(path)
        if cur is None:
            cur = path.read_text(encoding="utf-8")
            meta[path] = {"rel": e["rel"], "old": cur}
        if str((e.get("locator") or {}).get("type") or "") == "binding":
            new_text, old_now = _roles_update_binding(
                cur, str(e.get("env_base") or ""),
                _binding_locator_path(e["locator"], "render"), e["new"])
        else:
            new_text, _line, old_now = _set_locator(cur, e["locator"], e["new"])
        if old_now != e["old"]:
            raise SwitchError("{0}: {1} 现值 {2!r} 与计划 {3!r} 不符（拒绝半途写入）".format(
                e["rel"], _describe(e["locator"]), old_now, e["old"]))
        texts[path] = new_text
    out = {}
    for path, text in texts.items():
        out[path] = {"rel": meta[path]["rel"], "old": meta[path]["old"], "new": text}
    return out


def _trash_command() -> str | None:
    """可用废纸篓命令（与 `billing_autopilot.TRASH_COMMANDS` **同一候选序**）：
    macOS `/usr/bin/trash` 优先，Linux 依次 `trash-put`/`trashy`/`gtrash`。
    没有可用命令 → None：调用方必须外显失败，**绝不退化为 `unlink`/`rm`**。
    延迟导入决策面常量：执行面不在 import 期反向依赖 billing_autopilot（那边懒导入本模块）。
    """
    from scripts.libs.billing_autopilot import TRASH_COMMANDS

    for candidate in TRASH_COMMANDS:
        if os.path.isabs(candidate):
            if os.path.exists(candidate):
                return candidate
            continue   # 绝对路径候选不存在时继续往后找（Linux 无 /usr/bin/trash）
        found = shutil.which(candidate)
        if found:
            return found
    return None


def _trash_state_file(path: Path) -> str | None:
    """把失败发布/不再需要的状态档移入系统废纸篓（删除红线：绝不 `rm`/`unlink`）。

    返回错误文本、成功返回 None。成功口径 = 命令 rc=0 **且**原路径已不存在；
    无可用命令 / 命令报错 / 档仍在原处 → 返回错误文本，**档留在原处**（由调用方外显）。
    """
    path = Path(path)
    command = _trash_command()
    if command is None:
        return "no_trash_cli（无可用 trash 命令，档保留未删）"
    try:
        proc = subprocess.run([command, str(path)], capture_output=True, text=True,
                              check=False)
    except (OSError, subprocess.SubprocessError) as exc:
        return "{0}: {1}".format(type(exc).__name__, exc)
    if proc.returncode != 0:
        detail = ((proc.stderr or "") or (proc.stdout or "")).strip()[-200:]
        return "{0} rc={1}: {2}".format(Path(command).name, proc.returncode, detail)
    if path.exists():
        return "{0} rc=0 但 {1} 仍在原处".format(Path(command).name, path.name)
    return None


def _overlay_restore(path: Path, prior: dict, *, planned_entries, published_rev,
                     state_dir, now_ts: float, steps: list[str], trash=None
                     ) -> tuple[bool, str | None]:
    """热 overlay 读回未通过后的**前态恢复**（本模块侧 fail-closed；零网络、零模板写）。

    `hot_route.publish` 只担保「原子 + 契约完整」：写成功但读回不符时，磁盘上已经是
    新档，回滚由调用方负责（见 hot_route 模块不变量③）。这里按 relay 的真实语义恢复：

    · relay 的 revision **只增**（`provider.mjs::loadOverlayDoc`：同值/回退一律保
      last-good，删档 = 无 overlay）→ 把文件改回旧 revision 在请求面上等于没做；
    · 因此恢复 = **前向补偿**：用更高 revision 把前态条目重新发布；
    · 前态不存在/不可解析（`prior["doc"] is None`）→ 把本次落地的档**移入系统废纸篓**
      （`trash` 注入可调用对象，入参 Path、返回错误文本或 None；缺省 = 系统 trash 命令）：
      relay 视为「无 overlay」= 回到源路由（原来那份坏档本来也不被采用）。删除红线：
      **绝不 `unlink`/`rm`**；废纸篓不可用/报错/档仍在 → 保留档并外显恢复失败。

    三条短路（都不写）：
      ① 磁盘仍等于前态字节 → 本次零写入或 publish 自行失败，无需动作；
      ② 并发/外部写者已把 revision 推进过本次发布 → **绝不覆盖**（用旧状态抹掉更新
         状态比留着本次失败档更危险），外显跳过；
      ③ 现档内容与本次计划不同（同 revision 被外部替换）→ 同上，不覆盖。

    返回 `(restored, reason)`：True = 前态已恢复（或本来就未变）→ reason=None；
    False = 没恢复成功 → reason 是具体原因（调用方必须把它放进 error 外显，不许吞）。
    """
    from scripts.libs import hot_route

    current = _overlay_state(path)
    prior_raw = prior.get("raw")
    if not current["exists"] and prior_raw is None:
        steps.append("overlay 前态恢复：磁盘无档（与发布前一致），无需动作")
        return True, None
    if prior_raw is not None and current["raw"] == prior_raw:
        steps.append("overlay 前态恢复：磁盘仍是发布前字节（本次未落地），无需动作")
        return True, None
    if not current["exists"]:
        steps.append("overlay 前态恢复：发布后的档已不在磁盘（外部删除），不重建也不覆盖")
        return True, None
    cur_rev = current["revision"]
    if cur_rev is not None and published_rev is not None and cur_rev > published_rev:
        reason = "并发写者已推进 revision（本次 {0} → 现值 {1}），不覆盖更新状态".format(
            published_rev, cur_rev)
        steps.append("overlay 前态未恢复：" + reason)
        return False, reason
    if cur_rev is not None and _overlay_signature(current["entries"]) != \
            _overlay_signature(planned_entries):
        reason = "现档内容与本次计划不同（外部写者），不覆盖"
        steps.append("overlay 前态未恢复：" + reason)
        return False, reason
    # ---- 前向补偿：前态条目按契约能重发就重发（无效/重复条目剔除并外显）
    if prior.get("doc") is not None:
        keep: list[dict] = []
        seen: set[tuple] = set()
        skipped: list[str] = []
        for entry in prior["entries"]:
            problems = hot_route.validate_entry(entry)
            if problems:
                skipped.append("{0}/{1}/{2}: {3}".format(
                    entry.get("carrier"), entry.get("source_model"), entry.get("role"),
                    "；".join(problems)))
                continue
            key = hot_route.entry_key(entry)
            if key in seen:
                skipped.append("{0}/{1}/{2}: 身份键重复".format(
                    entry.get("carrier"), entry.get("source_model"), entry.get("role")))
                continue
            seen.add(key)
            keep.append(entry)
        try:
            repub = hot_route.publish(keep, state_dir=state_dir, now=now_ts)
        except Exception as exc:  # noqa: BLE001 — 恢复面兜底：异常一律按恢复失败外显
            repub = {"ok": False, "readback_ok": False,
                     "errors": ["{0}: {1}".format(type(exc).__name__, exc)]}
        if not repub.get("ok") or not repub.get("readback_ok"):
            reason = "前向补偿发布失败：{0}".format(
                "；".join(repub.get("errors") or []) or "unknown")
            steps.append("overlay 前态恢复失败：" + reason)
            return False, reason
        back = _overlay_state(path)
        if _overlay_signature(back["entries"] or []) != _overlay_signature(keep):
            reason = "读回条目与重发的前态不符（可能被并发覆盖）"
            steps.append("overlay 前态恢复失败：" + reason)
            return False, reason
        steps.append("overlay 前态已恢复：revision {0} 重新发布 {1} 条前态条目{2}".format(
            repub.get("revision"), len(keep),
            "" if not skipped else "（{0} 条不可重发的前态条目已剔除：{1}）".format(
                len(skipped), "；".join(skipped))))
        return True, None
    # ---- 前态不存在/不可解析：把本次落地的档移入废纸篓（relay 无 overlay → 源路由）
    mover = trash if trash is not None else _trash_state_file
    trashed = True
    try:
        error = mover(path)
    except FileNotFoundError:   # 档已不在（外部删除）→ 与恢复目标一致，但不算「已移入」
        error, trashed = None, False
    except (OSError, subprocess.SubprocessError) as exc:
        error = "{0}: {1}".format(type(exc).__name__, exc)
    if error:
        reason = "本次落地的 {0} 未能移入废纸篓（{1}）；档保留在原处".format(path.name, error)
        steps.append("overlay 前态恢复失败：" + reason)
        return False, reason
    if _overlay_state(path)["exists"]:
        reason = "本次落地的 {0} 仍存在".format(path.name)
        steps.append("overlay 前态恢复失败：" + reason)
        return False, reason
    steps.append("overlay 前态已恢复：发布前无可用前态（{0}）→ {1}（relay 视为无 overlay，"
                 "回到源路由）".format(
                     prior.get("error") or "无档",
                     "本次落地的 {0} 已移入废纸篓".format(path.name) if trashed
                     else "本次落地的 {0} 已不在磁盘".format(path.name)))
    return True, None


def make_switch_fn(repo_root=None, env=None, run_setup=True, dry_run=False, *,
                   extra_env=None, python=None, timeout=600, state_dir=None, now=None,
                   live_config_dir=None, consumer_models_path=None, readback_skip=(),
                   trash=None):
    """生产 switch_fn 工厂（零网络；模板面改模板+setup+读回，电路面只写 circuits.json，
    热 overlay 面只写 hot-route.json）。

    repo_root 缺省 = 本仓库；env 缺省 = 上次 setup 记录的 env（调用时解析，**完整模式**）；
    run_setup=False → 模板面只写模板不断言读回（离线/测试用；电路面本就不跑 setup）；
    dry_run=True → 只产计划（before/after 与 steps），**零写入、零 subprocess**；
    extra_env 合并进 setup 子进程环境（测试注入 HOME/模式标记）；python 缺省 sys.executable；
    state_dir 覆盖慢层状态目录（缺省 MAGPIE_BILLING_STATE_DIR / ~/.local/share/dotai/
    billing-guard）；now 注入 epoch 秒（测试固定 opened_at/expires_at）。
    live_config_dir / consumer_models_path 注入读回面（缺省按 effective HOME 推：Magpie
    live 配置目录 / `~/.omp/agent/models.yml`）；readback_skip 显式跳过读回子项
    （`manifest` / `live_link` / `consumer_models`），默认严格不跳过。
    trash 注入热 overlay 前态恢复的废纸篓调用（`fn(Path) -> str|None`，返回错误文本或
    None；缺省 = 系统 trash 命令）。删除红线：overlay 档**绝不 `unlink`/`rm`**——废纸篓
    不可用/报错时档保留原处并外显恢复失败（ok=False/changed=False，不占成功冷却）。
    """
    root = Path(repo_root).resolve() if repo_root else REPO_ROOT
    py = str(python or sys.executable)
    child_env = dict(extra_env or {})
    env_in = str(env) if env else None
    sdir = str(state_dir) if state_dir else None
    home_dir = Path(child_env.get("HOME") or os.environ.get("HOME")
                    or os.path.expanduser("~"))
    live_dir = (Path(live_config_dir) if live_config_dir else
                _default_live_config_dir(home_dir, child_env.get("XDG_CONFIG_HOME")))
    consumer_models = (Path(consumer_models_path) if consumer_models_path
                       else home_dir / ".omp" / "agent" / "models.yml")
    skip_readback = tuple(str(s) for s in (readback_skip or ()))

    def _result(ok, steps, error, before, after, *, changed=False, readback_ok=False):
        """统一返回（三件套同源）：`applied = ok ∧ changed ∧ readback_ok`。

        no_change/dry_run 恒 `changed=False` → `applied=False`（没发生切换，不占成功冷却、
        不进执行台账）；`readback_ok=False` 表示读回没跑或没通过——绝不默认乐观值。
        """
        return {"ok": bool(ok), "steps": steps, "error": error,
                "before": before, "after": after,
                "changed": bool(changed), "readback_ok": bool(readback_ok),
                "applied": bool(ok and changed and readback_ok)}

    def switch_fn(spec):
        steps: list[str] = []
        now_ts = float(now) if now is not None else time.time()
        try:
            plan = _plan_switch(root, env_in, spec, state_dir=sdir, now_ts=now_ts)
        except SwitchError as exc:
            return _result(False, steps, str(exc), None, None)
        except Exception as exc:  # noqa: BLE001 — 执行面兜底：任何异常落 ok=False
            return _result(False, steps,
                           "{0}: {1}".format(type(exc).__name__, exc), None, None)

        before, after = plan["before"], plan["after"]
        steps.extend(plan["notes"])
        if plan["surface"] == "circuits":
            return _run_circuits(plan, steps, before, after, now_ts, dry_run)
        if plan["surface"] == OVERLAY_SURFACE:
            return _run_overlay(plan, steps, before, after, now_ts, dry_run)
        if not plan["edits"]:
            steps.append("已是目标态：零写入（未发生切换，不记 applied）")
            return _result(True, steps, None, before, after)
        if dry_run:
            steps.append("dry_run：仅计划（{0} 处编辑，零写入、零 setup）".format(len(plan["edits"])))
            return _result(True, steps, None, before, after)

        try:
            rendered = _render(root, plan["edits"])
        except SwitchError as exc:
            return _result(False, steps, str(exc), before, after)

        stamp = datetime.datetime.now().strftime("%Y%m%dT%H%M%S")
        backups: list[tuple[Path, Path]] = []
        readback_ok = False
        try:
            for path in sorted(rendered):
                rel = rendered[path]["rel"]
                backups.append((path, _backup(path, stamp)))
                _atomic_write(path, rendered[path]["new"])
                steps.append("模板已改：{0}（备份 {1}）".format(rel, backups[-1][1].name))
            if run_setup:
                cmd = [py, "scripts/setup.py", plan["env"], "--quick"]
                proc = subprocess.run(cmd, cwd=str(root), env={**os.environ, **child_env},
                                      capture_output=True, text=True, timeout=timeout)
                steps.append("setup: scripts/setup.py {0} --quick rc={1}".format(
                    plan["env"], proc.returncode))
                if proc.returncode != 0:
                    tail = ((proc.stderr or "") or (proc.stdout or "")).strip()[-400:]
                    raise SwitchError("setup 失败 rc={0}: {1}".format(proc.returncode, tail))
                steps.extend(_readback(root, plan["env"], plan,
                                       live_config_dir=live_dir,
                                       consumer_models_path=consumer_models,
                                       skip=skip_readback))
                readback_ok = True
            else:
                steps.append("run_setup=False：跳过 setup 与读回断言（不记 applied）")
        except Exception as exc:  # noqa: BLE001 — 失败一律回滚模板，落 ok=False
            errors = []
            for path, bak in backups:
                try:
                    shutil.copy2(bak, path)
                    errors.append(path.relative_to(root).as_posix())
                except OSError:
                    continue
            if errors:
                steps.append("已回滚模板: {0}".format(", ".join(errors)))
            msg = str(exc) if isinstance(exc, SwitchError) else "{0}: {1}".format(
                type(exc).__name__, exc)
            restore_failed = None
            if errors and run_setup:
                # 只回滚模板不够：live 投影仍是坏配置。补跑一次原 env setup 恢复运行面；
                # 恢复再失败必须外显（调用方据此保留精确电路 + error，不全局停机）。
                try:
                    proc2 = subprocess.run(
                        [py, "scripts/setup.py", plan["env"], "--quick"],
                        cwd=str(root), env={**os.environ, **child_env},
                        capture_output=True, text=True, timeout=timeout)
                    steps.append("恢复 setup: scripts/setup.py {0} --quick rc={1}".format(
                        plan["env"], proc2.returncode))
                    if proc2.returncode != 0:
                        restore_failed = "恢复 setup 失败 rc={0}".format(proc2.returncode)
                except (OSError, subprocess.SubprocessError) as exc2:  # noqa: BLE001
                    restore_failed = "恢复 setup 异常: {0}: {1}".format(
                        type(exc2).__name__, exc2)
                if restore_failed:
                    steps.append(restore_failed)
            error_text = "{0}（模板已回滚）".format(msg) if errors else msg
            if restore_failed:
                # 计划 §5.6：恢复 live 再失败 → **必须**留下受影响的精确电路，否则 relay
                # 会继续把请求打到坏配置上（模板回滚不等于运行面恢复）。live 残留哪一侧
                # （源模板态 / 半切换的新目标）无法从失败本身判定 → 两侧各发一条。
                published, skipped_sides = _publish_restore_circuit(
                    spec, sdir, now_ts, before, after)
                if skipped_sides:
                    steps.append("无法构成合法电路身份的一侧已跳过：{0}".format(
                        ", ".join(sorted(set(skipped_sides)))))
                if published is None:
                    error_text = "{0}；{1}（live 可能仍是坏配置，且无法发布精确电路）".format(
                        error_text, restore_failed)
                else:
                    labels = "；".join(published)
                    steps.append("已发布精确保护电路：{0}".format(labels))
                    error_text = "{0}；{1}（已开精确电路 {2}，live 待人工核对）".format(
                        error_text, restore_failed, labels)
            return _result(False, steps, error_text, before, after, changed=bool(backups))

        return _result(True, steps, None, before, after,
                       changed=True, readback_ok=readback_ok)

    def _restore_identities(spec: dict, before, after):
        """恢复失败时 live 可能残留的两侧身份（源模板态 / 半切换的新目标）。

        每侧只有在「model ∧ (provider ∨ station)」成立时才构成合法的 model 级电路身份；
        构不成的侧进 `skipped`（调用方外显「已跳过」，绝不谎称已保护）。身份来源：
        动作自带 station/provider/model → **计划的前态/后态快照**（`before.edits.value`
        = 源绑定值、`after.edits.value` = 目标绑定值；这是本次动作真实碰过的绑定面，
        比 spec 更可靠——autopilot 转发的 spec 常常只带 model/target）；站身份再由
        provider 经回退表 stations 投影求得（判不出就只带 provider，仍可被 relay 命中）。
        """
        target = spec.get("target") if isinstance(spec.get("target"), dict) else {}
        try:
            stations = _station_registry(root, load_fallback(root / FALLBACK_REL))
        except (SwitchError, OSError):
            stations = {}
        candidates: list[dict] = []
        skipped: list[str] = []

        def _refs(edits) -> list[tuple[str, str]]:
            out: list[tuple[str, str]] = []
            for edit in edits if isinstance(edits, list) else []:
                value = edit.get("value") if isinstance(edit, dict) else None
                if not isinstance(value, str) or not value.strip():
                    continue
                try:
                    provider, model, _effort = _split_ref(value)
                except SwitchError:
                    continue
                if provider and model:
                    out.append((provider, model))
            return out

        def _add(station, provider, model, side):
            station, provider, model = _nz(station), _nz(provider), _nz(model)
            if station is None and provider is not None:
                station = _station_of(provider, stations)
            if not model or (provider is None and station is None):
                skipped.append(side)
                return
            candidates.append({"scope": "model", "station_id": station,
                               "provider_id": provider, "model": model,
                               "supplier_id": None, "channel_ids": [], "allow": [],
                               "side": side})

        src_station = _nz(spec.get("station_id")) or _nz(spec.get("supplier_id"))
        src_provider = _nz(spec.get("provider_id"))
        src_model = _nz(spec.get("model")) or _nz(target.get("model"))
        src_refs = _refs((before or {}).get("edits"))
        if src_provider is not None:
            _add(src_station, src_provider, src_model, "source")
        elif not src_refs:
            _add(src_station, None, src_model, "source")
        for provider, model in src_refs:
            _add(src_station, provider, model, "source")
        tgt_provider = _nz(target.get("provider_id"))
        tgt_model = _nz(target.get("model"))
        tgt_refs = _refs((after or {}).get("edits")) if tgt_provider is None else []
        if tgt_provider is not None:
            _add(None, tgt_provider, tgt_model, "target")
        for provider, model in tgt_refs:
            _add(None, provider, model, "target")
        if tgt_provider is None and not tgt_refs:
            _add(None, None, tgt_model, "target")
        unique: list[dict] = []
        seen: set[tuple] = set()
        for cand in candidates:
            key = (cand["station_id"], cand["provider_id"], cand["model"])
            if key in seen:
                continue
            seen.add(key)
            unique.append(cand)
        return unique, skipped

    def _publish_restore_circuit(spec: dict, sdir, now_ts: float, before, after):
        """恢复 setup 失败后的精确电路：**源与目标各一条**最小 model 级（能证几条出几条）。

        live 残留哪一侧无法从 setup 失败本身判定（模板已回滚、live 可能已被半切换到新
        目标），故两侧都发；任一侧身份不合法 → 跳过并回报（不谎报）。reason 固定
        `route_restore_failed`（资金类语义：不到期，等人工/新鲜证据解除）。
        返回 (labels|None, skipped_sides)。
        """
        candidates, skipped = _restore_identities(spec, before, after)
        entries: list[dict] = []
        for cand in candidates:
            feed = {k: cand[k] for k in ("scope", "station_id", "provider_id", "model",
                                         "supplier_id", "channel_ids", "allow")}
            evidence = "switch:restore_failed:{0}:{1}:{2}:{3}".format(
                _nz(spec.get("action_id")) or str(spec.get("kind") or "switch"),
                cand["model"], cand["provider_id"] or cand["station_id"] or "-",
                cand["side"])
            try:
                entries.append(_circuit_entry(
                    feed, {"reason": "route_restore_failed", "evidence_ref": evidence},
                    {}, now_ts))
            except SwitchError:
                skipped.append(cand["side"])
        if not entries:
            return None, skipped
        try:
            circ = _plan_circuits(circuits_path(sdir), entries, now_ts=now_ts)
            if circ["changed"]:
                _apply_circuits(circ, now_ts)
        except (SwitchError, OSError):
            return None, skipped
        return [_circuit_label(entry) for entry in entries], skipped

    def _run_circuits(plan, steps, before, after, now_ts, dry_run):
        """电路面：只写 circuits.json（零模板写、零 setup、零网络）。"""
        circ = plan["circuits"]
        if not circ["changed"]:
            steps.append("已是目标态：零写入（circuits revision 不变，不记 applied）")
            return _result(True, steps, None, before, after)
        if dry_run:
            steps.append("dry_run：仅计划（circuits {0} 条变更、revision {1}→{2}，"
                         "零写入、零 setup）".format(len(circ["entries"]),
                                                     circ["prev_revision"], circ["revision"]))
            return _result(True, steps, None, before, after)
        try:
            _apply_circuits(circ, now_ts)
        except (SwitchError, OSError) as exc:
            msg = str(exc) if isinstance(exc, SwitchError) else "circuits 写入失败: {0}".format(exc)
            # 已尝试写入（可能部分落地/读回未过）→ changed=True 供审计，applied 恒 False。
            return _result(False, steps, msg, before, after, changed=True)
        steps.append("circuits 已发布：revision {0}（{1} 条条目，{2}）".format(
            circ["revision"], len(circ["entries"]), circ["path"]))
        return _result(True, steps, None, before, after, changed=True, readback_ok=True)

    def _run_overlay(plan, steps, before, after, now_ts, dry_run):
        """热 overlay 面：只发布 state_dir/hot-route.json（零模板写、零 setup、零电路）。

        发布前先落**前态快照**（字节 + 条目）：`hot_route.publish` 写成功但读回不符时
        磁盘上已是新档，回滚责任在执行面（`_overlay_restore` 做前向补偿 / 移入废纸篓），
        「读回失败」因此不会把请求面留在未被证实的换路上。
        """
        from scripts.libs import hot_route

        entries = plan["entries"]
        if _overlay_signature(entries) == _overlay_signature(before.get("entries") or []):
            steps.append("已是目标态：零写入（overlay 条目未变，revision 不变，不记 applied）")
            return _result(True, steps, None, before, after)
        if dry_run:
            steps.append("dry_run：仅计划（overlay {0} 条条目，零写入、零 setup）".format(
                len(entries)))
            return _result(True, steps, None, before, after)
        # state_dir=None 时由 hot_route 自己解析默认目录（与 relay 同源，含
        # BILLING_GUARD_STATE_DIR）；执行器绝不另解析一份，否则 relay 读不到。
        path = hot_route.overlay_path(sdir)
        prior = _overlay_state(path)

        def _fail(error, published_rev):
            """失败收口：先恢复前态，再落 ok=False/changed=False（不占成功冷却）。"""
            restored, reason = _overlay_restore(path, prior, planned_entries=entries,
                                                published_rev=published_rev,
                                                state_dir=sdir, now_ts=now_ts,
                                                steps=steps, trash=trash)
            if not restored:
                error = "{0}（前态恢复失败：{1}；须人工核对 {2}）".format(
                    error, reason or "原因未明", path)
            return _result(False, steps, error, before, after)

        try:
            pub = hot_route.publish(entries, state_dir=sdir, now=now_ts)
        except Exception as exc:  # noqa: BLE001 — 发布面兜底：异常一律 ok=False
            return _fail("hot_route publish failed: {0}: {1}".format(
                type(exc).__name__, exc), None)
        if not pub.get("ok") or not pub.get("readback_ok"):
            detail = "；".join(pub.get("errors") or []) or "unknown"
            # 读回没通过 = 没证据证明 relay 真能按新 overlay 路由 → 恢复前态后落
            # changed=False（不占成功冷却、不进执行台账）。
            return _fail("hot_route publish failed: {0}".format(detail), pub.get("revision"))
        # 发布面自身的读回只比 revision/条数/身份键（不算 payload）。overlay 是**合并**
        # 发布：同键不同目标的并发写/手工 revision_source 能让身份键序列一致而内容不同 →
        # 这里再逐字段自证一次（payload 签名必须等于计划里的合并结果），否则不算 applied。
        back = hot_route.active_entries(hot_route.load(sdir)["doc"], now=now_ts)
        if _overlay_signature(back) != _overlay_signature(entries):
            return _fail("hot-route 内容读回不一致：发布后的条目与计划不逐字段相同"
                         "（可能被并发发布覆盖）", pub.get("revision"))
        steps.append("hot-route 已发布 revision={0}（{1} 条条目，{2}）".format(
            pub["revision"], len(entries), pub["path"]))
        return _result(True, steps, None, before, after, changed=True,
                       readback_ok=pub["readback_ok"])

    return switch_fn


def _cli_locator(raw: str) -> dict:
    """`role:<name>` / `agent:<parent>:<name>` → role_locator（坏形态 → SwitchError）。"""
    parts = [p for p in str(raw).split(":")]
    if len(parts) < 2 or parts[0] not in LOCATOR_KINDS or not parts[1]:
        raise SwitchError("--locator 需 role:<name> 或 agent:<parent>:<name>: {0!r}".format(raw))
    if parts[0] == "agent" and (len(parts) < 3 or not parts[2]):
        raise SwitchError("--locator agent 需 parent: agent:<parent>:<name>: {0!r}".format(raw))
    if parts[0] == "role" and len(parts) > 2:
        raise SwitchError("--locator role 不接受 parent: {0!r}".format(raw))
    return {"kind": parts[0], "name": parts[-1],
            "parent": parts[1] if parts[0] == "agent" else None}


def main(argv=None) -> int:
    """CLI（调试/人工验证用）。

    用法：`plan|apply <env> <kind> [model] [--scope S] [--station ID] [--provider P]
    [--supplier S] [--channel ID] [--reason R] [--state-dir D]
    [--to PROVIDER/MODEL] [--locator role:<name>|agent:<parent>:<name>]`
    （breaker 只写 circuits.json，不跑 setup；scope 必须显式给出，不猜。switch 类动作
    必须显式给 --to 与 --locator：执行面只落给定 locator+target，不自行挑替代/角色）。
    """
    usage = ("用法: billing_switch.py plan|apply <env> <kind> [model] [--scope S] "
             "[--station ID] [--provider P] [--supplier S] [--channel ID] "
             "[--reason R] [--state-dir D] [--to PROVIDER/MODEL] "
             "[--locator role:<name>|agent:<parent>:<name>]")
    argv = list(sys.argv[1:] if argv is None else argv)
    if len(argv) < 3:
        print(usage)
        return 2
    mode, argv = argv[0], argv[1:]
    env, kind = argv[0], argv[1]
    rest = argv[2:]
    opts = {"model": None, "supplier": None, "scope": None, "station_id": None,
            "provider_id": None, "channel_ids": [], "reason": None, "state_dir": None,
            "to": None, "locator": None}
    flags = {"--scope": "scope", "--supplier": "supplier", "--station": "station_id",
             "--provider": "provider_id", "--reason": "reason",
             "--state-dir": "state_dir", "--to": "to", "--locator": "locator"}
    i = 0
    while i < len(rest):
        tok = rest[i]
        if tok == "--channel" and i + 1 < len(rest):
            opts["channel_ids"].append(int(rest[i + 1]))
            i += 2
            continue
        if tok in flags and i + 1 < len(rest):
            opts[flags[tok]] = rest[i + 1]
            i += 2
            continue
        if opts["model"] is None and not tok.startswith("--"):
            opts["model"] = tok
        i += 1
    spec = {"kind": kind, "model": opts["model"], "supplier": opts["supplier"],
            "scope": opts["scope"], "station_id": opts["station_id"],
            "provider_id": opts["provider_id"], "channel_ids": opts["channel_ids"],
            "reason": opts["reason"] or "manual", "evidence_ref": "manual"}
    try:
        if opts["to"]:
            provider, _, to_model = str(opts["to"]).partition("/")
            if not provider or not to_model:
                raise SwitchError("--to 需 PROVIDER/MODEL: {0!r}".format(opts["to"]))
            spec["target"] = {"provider_id": provider, "model": to_model}
        if opts["locator"]:
            spec["role_locator"] = _cli_locator(opts["locator"])
    except SwitchError as exc:
        print("{0}\n{1}".format(exc, usage))
        return 2
    fn = make_switch_fn(env=env, dry_run=(mode != "apply"), state_dir=opts["state_dir"])
    res = fn(spec)
    print(json.dumps(res, ensure_ascii=False, indent=1))
    return 0 if res.get("ok") else 1


if __name__ == "__main__":
    raise SystemExit(main())
