#!/usr/bin/env python3
"""provider_status — 三方中转站余额/用量查询 CLI（Stage 1 查询面，只读）。

数据源：scripts/libs/station_adapters.py（冻结共享层：STATIONS/fetch_billing/
fetch_console_json），本文件不复制站方逻辑、不改共享层。契约说明：fetch_billing
的 api_key 形参在共享层实现中不使用（实现按 station 的 key_envs 从环境变量取
key），调用方传 "" 即可；真实 key 只从 common.sh 注入的环境变量读。

自动化诚实边界（check/apply 分离）：
- 只读 GET：绝不写站方账号（不建 key/不签到/不写）；本 CLI 无任何 apply 面。
- key 只从环境变量读：绝不打印、不进异常/日志/输出。
- console 档为可选：token 不落盘不进输出；未提供标 NO_TOKEN（允许跳过）；
  Sub2API 站标 console-auth-required——其余额在浏览器 localStorage 的
  auth_user.balance 面，New-API /api/* 全 404。
- hard_limit_usd=1e8 是站方占位值（占位非真余额/zhanwei）：输出恒带标注，
  绝不作余额展示，绝不作告警基准。
- total_usage 已换算 real USD（站内面值×K÷6.72，与计价侧同源；非权威账单）；
  --threshold 以 real USD 对比该值。

用法：
  python3 scripts/provider_status.py                        # 全站全 key 用量/余额表
  python3 scripts/provider_status.py --json                 # 机器可读输出（告警/账本消费）
  python3 scripts/provider_status.py --station relay-a      # 单站过滤
  python3 scripts/provider_status.py --threshold 10         # total_usage>10（real USD）exit 1
  python3 scripts/provider_status.py --console-token relay-a:TOKEN
  # 等价环境变量：STATION_CONSOLE_TOKEN_<STATION 大写>（如 STATION_CONSOLE_TOKEN_RELAY_A）
  python3 scripts/provider_status.py --write-snapshot [--snapshot-dir DIR]
  # 人工显式刷新后才导入本机快照（契约 §5，默认关）：余额/账单白名单字段原子写入
  # <snapshot-dir>/balance_snapshot.json、charge_snapshot.json（目录 0700、文件 0600）；
  # 按 station 合并（同站替换、异站条目保留，a6api_status 共用同一目录）。
  # 同一次刷新还会写 usage-snapshots.json（relay 账号卡的本地读数面，§5.1）：只复用本次
  # 已取到的 console 读数，零额外 HTTP，无 --write-snapshot 时零写；该站本次读数失败时
  # 保留上次成功卡面并标 last_error/stale（绝不把旧值冒充新鲜）。
  # 不落 token/header/body/原始响应，写失败 exit 2 且原快照不变。

退出码：0 全部 ok（结构跳过 NO_KEY_ENV/console-auth-required 不计）；
1 有站点/key 失败（NO_KEY/HTTP/解析）或阈值/硬限告警；2 参数错或快照写入失败。
"""

from __future__ import annotations

if not __package__:
    import importlib as _importlib
    import sys as _sys
    from pathlib import Path as _BootstrapPath
    _plugin_root = str(_BootstrapPath(__file__).resolve().parents[2])
    if _plugin_root not in _sys.path:
        _sys.path.insert(0, _plugin_root)
    _importlib.import_module("engine.cli")
    __package__ = "engine.cli"


import argparse
import copy
import datetime
import json
import math
import os
import sys
from pathlib import Path

try:
    from .. import find_repo_root as _find_repo_root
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

from .._host_bridge import get_usage_snapshot as _get_usage_snapshot  # noqa: E402

usage_snap = _get_usage_snapshot()
from ..billing_events import (  # noqa: E402
    BALANCE_SNAPSHOT_FILENAME as BALANCE_SNAPSHOT_NAME,
    CHARGE_SNAPSHOT_FILENAME as CHARGE_SNAPSHOT_NAME,
    state_dir as billing_state_dir,
)
from ..cache_hit_rate import file_lock  # noqa: E402
from ..station_adapters import (  # noqa: E402
    STATIONS,
    UNSUPPORTED_PREFIX,
    USAGE_FACE_PROTOCOLS,
    BillingSnapshot,
    fetch_billing,
    fetch_console_json,
    station_face_to_usd,
)

# hard_limit_usd >= 1e8 视为站方占位（New-API 系实测恒返 100000000）。
HARD_LIMIT_PLACEHOLDER = 1e8
# 标注中文 + ASCII 拼音兜底：终端/管道丢 CJK 后标注仍可 grep。
PLACEHOLDER_NOTE = "占位(zhanwei,非真余额)"
NO_TOKEN = "NO_TOKEN"
CONSOLE_REQUIRED = "console-auth-required"
_BJ_TZ = datetime.timezone(datetime.timedelta(hours=8))
ROW_OK, ROW_SKIP, ROW_FAIL = "ok", "skip", "fail"
# 结构不可查 ≠ 读数失败：未登记 key env / 站方无该 API 面 / 站方无余额数据面（UNLOCATED）。
_SKIP_PREFIXES = ("NO_KEY_ENV", CONSOLE_REQUIRED, UNSUPPORTED_PREFIX)
_TOKEN_ENV_PREFIX = "STATION_CONSOLE_TOKEN_"
# common.sh 占位哨兵：视为未配置（不发请求、不报 fail），避免占位值被打成 401。
_FILL_SENTINEL = "__FILL_ME__"

# ---- 本地快照导入（契约 §5）：只有人工显式刷新才调用本 CLI，自动链绝不隐式跑这里 ----
SNAPSHOT_SCHEMA_VERSION = 2
# 目录名与文件名唯一真源 = scripts.libs.billing_events（账本消费端）；--snapshot-dir 供测试/隔离覆盖。
SNAPSHOT_SOURCE = "provider_status"
# 余额面白名单：console self 的数值读数（token/header/body/原始 payload 一律不落盘）。
_BALANCE_SELF_KEYS = ("quota", "used_quota", "request_count")
# 凭据/原始报文键的硬禁止名单（精确匹配，避免误伤 prompt_tokens 等正常字段）。
_FORBIDDEN_ROW_KEYS = frozenset(
    {
        "raw",
        "body",
        "header",
        "headers",
        "cookie",
        "session",
        "token",
        "key",
        "api_key",
        "authorization",
        "bearer",
        "credential",
        "password",
        "secret",
        "request",
        "response",
    }
)


class SnapshotInvalid(ValueError):
    """快照结构/数值非法（写盘前校验失败）。调用方转 exit 2，原快照保持不变。"""


def row_status(row: BillingSnapshot) -> str:
    """行级三态：ok / skip（结构性不可查，不计失败） / fail（读数失败）。"""
    if row.ok:
        return ROW_OK
    if row.error.startswith(_SKIP_PREFIXES):
        return ROW_SKIP
    return ROW_FAIL


def collect_station_rows(station_id: str, fetcher=None) -> list[BillingSnapshot]:
    """一站的余额行。有 key_envs 交给共享层（内部逐 env 读环境变量）；
    无 key_envs 的站出一行结构说明：sub2api 按任务口径标 console-auth-required，
    其余标 NO_KEY_ENV（余额面无查询对象，跳过而非失败）。"""
    spec = STATIONS[station_id]
    if spec.key_envs:
        # 共享层契约：fetch_billing 第二参 api_key 不参与实现（按 key_envs 读环境变量），传 ""。
        # 按登记 key env 探测
        # 出行（缺 key=NO_KEY fail），「无 billing 面」结构说明归 console 档——审查 P3#9 的
        # 「改 skip」与该契约相抵，不采纳。
        return fetch_billing(station_id, "", fetcher=fetcher)
    if spec.family == "sub2api":
        return [
            BillingSnapshot(
                station_id,
                "(console)",
                False,
                error=(
                    f"{CONSOLE_REQUIRED}：Sub2API 无 /v1/dashboard/billing（UNLOCATED）；"
                    "余额在浏览器 localStorage 的 auth_user.balance 面"
                ),
            )
        ]
    return [
        BillingSnapshot(
            station_id,
            "(none)",
            False,
            error="NO_KEY_ENV（该站未登记 key env，余额面无查询对象，跳过）",
        )
    ]


# ---------------------------------------------------------------- console 认证档


def _console_payload(data: object) -> object:
    """New-API console 信封 {success,message,data} → data；无信封原样返回。"""
    if isinstance(data, dict) and "data" in data and ("success" in data or "message" in data):
        return data["data"]
    return data


def _token_items(payload: object) -> list:
    """/api/token/ 兼容三形态：裸列表 | {data: [...]} | 分页 {data: {items: [...]}}。"""
    if isinstance(payload, list):
        return payload
    if isinstance(payload, dict):
        inner = payload.get("data")
        if isinstance(inner, list):
            return inner
        if isinstance(inner, dict) and isinstance(inner.get("items"), list):
            return inner["items"]
    return []


def _collect_a8key_console(station_id: str, token: str, fetcher=None) -> dict:
    """a8key（9key.cc 等）控制台只读档：`/api/user/self`（USD micros，1 USD = 1e6）+ `/api/console/tokens`。"""
    out: dict = {"status": "ok"}
    try:
        status, data = fetch_console_json(station_id, "/api/user/self", token, fetcher)
    except Exception as e:  # noqa: BLE001 — 单站网络故障不击穿整次 CLI
        out["status"] = "error"
        out["error"] = f"/api/user/self -> network {type(e).__name__}: {str(e)[:80]}"
        return out
    out["self_status"] = status
    if status != 200 or not isinstance(data, dict) or data.get("success") is not True:
        msg = data.get("message") if isinstance(data, dict) else ""
        out["status"] = "error"
        out["error"] = f"/api/user/self -> {status}" + (f": {str(msg)[:120]}" if msg else "")
        return out
    payload = data.get("data")
    if not isinstance(payload, dict):
        out["status"] = "error"
        out["error"] = "/api/user/self -> missing data object"
        return out
    balance = _opt_number(payload.get("balance"))
    if balance is None:
        out["status"] = "error"
        out["error"] = "/api/user/self -> missing numeric balance"
        return out
    used_amount = _opt_number(payload.get("used_amount"))
    self_d: dict[str, float] = {"quota": balance}
    if used_amount is not None:
        self_d["used_quota"] = used_amount
    out["self"] = self_d
    out["quota_per_unit"] = 1_000_000.0
    out["quota_per_unit_estimated"] = False
    out["balance_usd"] = round(balance / 1_000_000.0, 6)
    if used_amount is not None:
        out["used_usd"] = round(used_amount / 1_000_000.0, 6)
    # 令牌列表仅作辅助元数据（免费/付费数量与状态），失败不覆盖已取得的余额读数。
    try:
        t_status, t_data = fetch_console_json(station_id, "/api/console/tokens?page=1&page_size=50", token, fetcher)
        out["tokens_status"] = t_status
        if t_status == 200 and isinstance(t_data, dict) and t_data.get("success") is True:
            raw_items = _token_items(t_data)
            safe_keys = ("name", "kind", "status", "used_amount", "remain_quota")
            out["tokens"] = [
                {k: it[k] for k in safe_keys if k in it}
                for it in raw_items
                if isinstance(it, dict)
            ]
            free_items = [
                it for it in raw_items
                if isinstance(it, dict) and str(it.get("kind") or "").strip().lower() == "free"
            ]
            out["free_tokens_total"] = len(free_items)
            out["free_tokens_active"] = sum(
                1 for it in free_items
                if not isinstance(it.get("status"), bool) and it.get("status") == 1
            )
        else:
            msg = t_data.get("message") if isinstance(t_data, dict) else ""
            out["tokens_error"] = f"/api/console/tokens -> {t_status}" + (f": {str(msg)[:120]}" if msg else "")
    except Exception as e:  # noqa: BLE001 — 辅助读数降级标注，不吞余额
        out["tokens_error"] = f"/api/console/tokens -> network {type(e).__name__}: {str(e)[:80]}"
    return out


def collect_console(station_id: str, token: str | None, fetcher=None) -> dict:
    """console 认证档（可选）：/api/user/self（quota/used_quota/request_count）+
    /api/token/（逐 token remain_quota/used_quota/daily_quota/group）。
    token 只进请求头（共享层保证），绝不进返回值。"""
    if not token:
        return {"status": NO_TOKEN}
    family = STATIONS[station_id].family
    if family == "sub2api":
        return {
            "status": CONSOLE_REQUIRED,
            "note": "Sub2API trpc 面无 New-API /api/*；auth_user.balance 在浏览器 localStorage",
        }
    if family == "a8key":
        return _collect_a8key_console(station_id, token, fetcher)
    out: dict = {"status": "ok"}
    try:
        status, data = fetch_console_json(station_id, "/api/user/self", token, fetcher)
    except Exception as e:  # noqa: BLE001 — 网络级失败降级为 error 行，单站不击穿整次 CLI（审查 P1）
        out["status"] = "error"
        out["error"] = f"/api/user/self -> network {type(e).__name__}: {str(e)[:80]}"
        return out
    out["self_status"] = status
    payload = _console_payload(data)
    if status != 200 or not isinstance(payload, dict) or payload.get("success") is False:
        msg = payload.get("message") if isinstance(payload, dict) else ""
        out["status"] = "error"
        out["error"] = f"/api/user/self -> {status}" + (f": {str(msg)[:120]}" if msg else "")
        return out
    out["self"] = {k: payload[k] for k in ("quota", "used_quota", "request_count") if k in payload}
    try:
        status, data = fetch_console_json(station_id, "/api/token/", token, fetcher)
    except Exception as e:  # noqa: BLE001 — 同上：网络级失败降级（审查 P1）
        out["status"] = "error"
        out["error"] = out.get("error", "") + f" /api/token/ -> network {type(e).__name__}: {str(e)[:80]}"
        return out
    out["tokens_status"] = status
    payload = _console_payload(data)
    if status != 200 or (isinstance(payload, dict) and payload.get("success") is False):
        msg = payload.get("message") if isinstance(payload, dict) else ""
        out["status"] = "error"
        out["error"] = out.get("error", "") + f" /api/token/ -> {status}" + (f": {str(msg)[:120]}" if msg else "")
        return out
    keys = ("name", "remain_quota", "used_quota", "daily_quota", "group")
    out["tokens"] = [
        {k: it[k] for k in keys if k in it} for it in _token_items(payload) if isinstance(it, dict)
    ]
    # 原始 payload 不入结果（tokens_raw/self_raw 为泄漏面，2026-11-11 审查 P2#5：上游可能含未掩码 token）。
    # ETA 数据面：qpu 归一美元 + 今日消耗（北京日界，与 relay-plugin usage.mjs 同口径）。
    # 失败只标 eta_data_error，不影响主读数。
    try:
        qpu = 500000.0
        qpu_estimated = True  # 审查 P3#10：默认比例显式标注，估算不得当真值
        st_status, st_data = fetch_console_json(station_id, "/api/status", token, fetcher)
        if st_status == 200:
            sp = _console_payload(st_data)
            qpu_raw = _opt_number(sp.get("quota_per_unit")) if isinstance(sp, dict) else None
            if qpu_raw is not None and qpu_raw > 0:
                qpu = qpu_raw
                qpu_estimated = False
        out["quota_per_unit"] = qpu
        out["quota_per_unit_estimated"] = qpu_estimated
        self_quota = _opt_number(out["self"].get("quota"))
        if self_quota is not None:
            out["balance_usd"] = station_face_to_usd(station_id, self_quota / qpu)
        now_bj = datetime.datetime.now(_BJ_TZ)
        day_start = now_bj.replace(hour=0, minute=0, second=0, microsecond=0)
        ts = int(day_start.timestamp())
        # 今日分页取完（≤10 页/1000 行）；触顶标 today_incomplete——单页 100 条会低估
        # 今日/速率、虚高 ETA、漏 <3h 告警（2026-11-11 审查 P2#4）。
        today_quota = 0.0
        got_list = False
        for page in range(1, 11):
            lg_status, lg_data = fetch_console_json(
                station_id, f"/api/log/self?p={page}&page_size=100&type=0&start_timestamp={ts}", token, fetcher
            )
            if lg_status != 200:
                break
            lp = _console_payload(lg_data)
            items = lp.get("items") if isinstance(lp, dict) else None
            if not isinstance(items, list):
                break
            got_list = True
            if not items:
                break
            for it in items:
                if not isinstance(it, dict):
                    continue
                q = _opt_number(it.get("quota"))
                if q is not None:
                    today_quota += q
            if len(items) < 100:
                break
        else:
            out["today_incomplete"] = True
        if got_list:
            out["today_usd"] = station_face_to_usd(station_id, today_quota / qpu)
    except Exception as e:  # noqa: BLE001 — ETA 数据面降级为错误标注，不吞主读数
        out["eta_data_error"] = f"{type(e).__name__}: {str(e)[:80]}"
    return out


def resolve_console_tokens(cli_tokens: list[str] | None, parser: argparse.ArgumentParser) -> dict[str, str]:
    """合并环境变量与 --console-token（CLI 覆盖环境）；token 值绝不回显。"""
    tokens: dict[str, str] = {}
    for sid in STATIONS:
        val = os.environ.get(_TOKEN_ENV_PREFIX + sid.upper(), "").strip()
        if val and val != _FILL_SENTINEL:
            tokens[sid] = val
    if "9key" in STATIONS and "9key" not in tokens:
        for fallback_env in ("NINEKEY_CONSOLE_TOKEN", "A8KEY_CONSOLE_TOKEN"):
            val = os.environ.get(fallback_env, "").strip()
            if val and val != _FILL_SENTINEL:
                tokens["9key"] = val
                break
    for raw in cli_tokens or []:
        sid, sep, tok = raw.partition(":")
        sid = sid.strip()
        if not sep or not tok.strip() or sid not in STATIONS:
            # 不回显原始输入（可能含 token）。
            parser.error(f"--console-token 须形如 <station>:<token>，station ∈ {', '.join(STATIONS)}；已忽略 1 个非法条目")
        if tok.strip() == _FILL_SENTINEL:
            parser.error(f"--console-token {sid} 为占位哨兵，未配置真值（已在 common.sh 占位待填）")
        tokens[sid] = tok.strip()
    for name in os.environ:
        if name.startswith(_TOKEN_ENV_PREFIX):
            if name.removeprefix(_TOKEN_ENV_PREFIX).lower() not in STATIONS:
                print(f"[warn] 环境变量 {name} 不对应任何站 id，已忽略", file=sys.stderr)
    return tokens


# ---------------------------------------------------------------- 本地快照导入


def snapshot_dir(override: str | Path | None = None) -> Path:
    """快照目录：`--snapshot-dir` 覆盖；默认走 `billing_events.state_dir()`（env 感知）。

    三个快照（balance/charge/usage）与账本、relay 必须同源：只认默认路径会让
    `MAGPIE_BILLING_STATE_DIR` 下的事件/卡片读不到这里写的读数（2026-11-15 §5.1）。
    """
    return billing_state_dir(override)


def _load_existing_stations(path: Path, *, name: str) -> dict[str, dict]:
    """已有快照的 stations（文件不存在 → {}）；损坏/结构不符 → SnapshotInvalid（不静默丢旧读数）。"""
    if not path.exists():
        return {}
    try:
        raw = json.loads(path.read_text(encoding="utf-8"))
    except (OSError, ValueError) as exc:
        raise SnapshotInvalid(f"{name}: 已有快照不可读（原文件保持不变）: {exc}") from exc
    if not isinstance(raw, dict) or not isinstance(raw.get("stations"), dict):
        raise SnapshotInvalid(f"{name}: 已有快照缺 stations 字典（原文件保持不变）")
    return raw["stations"]


def _opt_number(value: object) -> float | None:
    """白名单数值：只认有限 int/float；bool/NaN/inf/字符串一律 None（不猜、不补零）。"""
    if isinstance(value, bool) or not isinstance(value, (int, float)):
        return None
    num = float(value)
    return num if math.isfinite(num) else None


def _scalar(value: object) -> bool:
    """快照行只允许标量（嵌套对象/数组一律拒收，防上游响应体混入）。"""
    if value is None or isinstance(value, bool):
        return True
    if isinstance(value, (int, float)):
        return math.isfinite(float(value))  # NaN/inf 不是合法 JSON 数值
    return isinstance(value, str)


def _console_balance_rows(console: dict) -> list[dict]:
    """console 余额面 → 白名单行；未认证/失败时不出行（未知不落假值）。"""
    if console.get("status") != ROW_OK:
        return []
    row: dict = {"face": "console_self"}
    self_d = console.get("self") or {}
    for key in _BALANCE_SELF_KEYS:
        num = _opt_number(self_d.get(key))
        if num is not None:
            row[key] = num
    qpu = _opt_number(console.get("quota_per_unit"))
    if qpu is not None:
        row["quota_per_unit"] = qpu
    return [row] if len(row) > 1 else []


# ---- usage 面行解读：唯一实现，供余额快照与账号卡共用 ------------------

# usage 面聚合用的「不是站方失败」前缀：NO_KEY=本机未配该 key（行级仍算 fail 以保 exit 码）。
_NOT_STATION_FAILURE_PREFIXES = ("NO_KEY", CONSOLE_REQUIRED, UNSUPPORTED_PREFIX)


def _row_is_skip(row: dict) -> bool:
    """行是否结构性不可查（未登记 key env/该 key 未配置/无该 API 面/站方无数据面）。

    NO_KEY 也算：那是「这台机器没配这个 key」，不是站方读数失败——把它当失败会让首 key
    未配置的站（其余 key 正常）整体被判 stale。行级 status 仍是 fail（exit 码契约不变），
    这里只决定 usage 面聚合是否把它算作真实失败。
    """
    err = row.get("error")
    if isinstance(err, str) and err.startswith(_NOT_STATION_FAILURE_PREFIXES):
        return True
    return row.get("status") == ROW_SKIP


def _unanimous(values: list[float]) -> float | None:
    """同钱包多 key 读数 → 一致才有值；不一致即未知（不相加、不取最大、不猜）。"""
    if not values:
        return None
    low, high = min(values), max(values)
    return high if abs(high - low) <= 1e-9 else None


def usage_face_readings(station: dict) -> dict:
    """一站 → usage 面读数（`balance_usd`/`usage_today_usd`/失败面）。

    同一站的多个 key env 读到的是**同一个钱包**：余额与今日实扣都必须**一致才有值**，
    不一致=未知（不相加、不取最大）；只有 ok=True 的行参与取值，失败行永不贡献读数。
    结构性跳过（NO_KEY/NO_KEY_ENV 等）不计失败；真实读数失败收进 ``failures`` 外显为
    partial（有可用读数的站不能被个别 key 的失败整体否决）。
    """
    rows = [
        r
        for r in (station.get("rows") or [])
        if isinstance(r, dict) and r.get("protocol") in USAGE_FACE_PROTOCOLS
    ]
    ok_rows = [r for r in rows if r.get("ok") is True]
    failures = [
        str(r.get("error") or "usage 读数失败")
        for r in rows
        if r.get("ok") is not True and not _row_is_skip(r)
    ]
    return {
        "present": bool(rows),
        "ok_rows": len(ok_rows),
        "failures": failures,
        "balance_usd": _unanimous(
            [n for n in (_opt_number(r.get("balance_usd")) for r in ok_rows) if n is not None]
        ),
        "usage_today_usd": _unanimous(
            [n for n in (_opt_number(r.get("usage_today_usd")) for r in ok_rows) if n is not None]
        ),
    }


def _charge_row(row: dict) -> dict:
    """报告行 → 账单快照白名单行：不含 upstream raw、不含占位 hard_limit。"""
    out: dict = {}
    for key in ("key_env", "status", "fetched_at"):
        value = row.get(key)
        if isinstance(value, str) and value:
            out[key] = value
    total = _opt_number(row.get("total_usage"))
    if total is not None:
        out["total_usage_usd"] = total
    hard_limit = _opt_number(row.get("hard_limit_usd"))
    # 1e8 是站方占位（非真余额）——进快照只会被下游误读，直接不落。
    if hard_limit is not None and hard_limit < HARD_LIMIT_PLACEHOLDER:
        out["hard_limit_usd"] = hard_limit
    # usage 面站没有累计用量，只有北京今日实扣：有读数才落，不当 settled 用。
    today = _opt_number(row.get("usage_today_usd"))
    if today is not None:
        out["usage_today_usd"] = today
    return out


# ---- 账单面 last-good 保留（契约 §5）：失败刷新绝不抹掉尚未消费的实付证据 ------------
# 保留标记只在「本次刷新没有留下可用读数」时出现；账本读端不依赖它们（只看 rows /
# imported_at / source），但审计能据此看出 rows 不是本次刷新的。**保留时 rows 与
# imported_at/source 一字不动**：证据年龄不能被失败刷新续命（账本按 imported_at+行指纹
# 短路，续命会让旧读数冒充刚读到），行集也不能变（指纹变化会让账本重新扫行——超过
# seen 保留期的旧实付行会因此双计）。整体替换则相反：会让账本还没消费的实付行永久消失
# （账本只读快照现存行，没有第二个证据源）。
RETENTION_MARKER_KEYS = ("retained", "stale", "retained_at", "refresh_error")
# 能产生 charge_event 的行型（billing_adapter.normalize_charge_event 的合法 type 闭集）：
# 2=扣费（唯一产生 settled_usd 的行型）、5=失败台账（settled_usd=None，不是付款）。
_CHARGE_EVIDENCE_TYPES = frozenset({2, 5})
# 行状态里的「没读到钱」两态：fail=读数失败、skip=结构性不可查（未登记 key/无该 API 面）。
_DEGRADED_ROW_STATUSES = frozenset({ROW_FAIL, ROW_SKIP})


def is_charge_evidence_row(row: object) -> bool:
    """行能否产生 charge_event：与账本 ``billing_adapter._is_charge_line`` 同一判据。

    ``created_at`` + ``type`` ∈ {2 扣费, 5 失败台账} 才会被归一成 charge 事件（type 1 充值
    返回 None、缺 type 直接 invalid）；其余行（渠道 listing 价格元数据、provider_status 的
    累计用量行）永不产生 settled，因此也**不能证明**这一轮读到了账单面。
    """
    if not isinstance(row, dict) or "created_at" not in row:
        return False
    row_type = row.get("type")
    if isinstance(row_type, bool) or not isinstance(row_type, (int, float)):
        return False
    return int(row_type) in _CHARGE_EVIDENCE_TYPES


def is_kept_row(row: object) -> bool:
    """行是否算「可用读数」：账单证据行，或 provider_status 面读成功（status=ok）的行。"""
    if is_charge_evidence_row(row):
        return True
    return isinstance(row, dict) and row.get("status") == ROW_OK


def kept_rows(rows: object) -> list[dict]:
    """可用读数行（保留/替换判据的唯一实现，保留与判据同源）。"""
    if not isinstance(rows, list):
        return []
    return [row for row in rows if is_kept_row(row)]


def _retention_reason(rows: list) -> str:
    """失败刷新 → 保留原因码（闭集标量；原始报文/URL 一律不进快照）。"""
    if not rows:
        return "empty_rows"
    statuses = {
        row.get("status")
        for row in rows
        if isinstance(row, dict) and isinstance(row.get("status"), str) and row.get("status")
    }
    if statuses and statuses <= _DEGRADED_ROW_STATUSES:
        return "rows_failed"
    return "no_usable_rows"


def _rows_snapshot_safe(rows: list) -> bool:
    """保留行必须仍能过 ``validate_snapshot``：否则保留会让整次刷新被旧行卡死。"""
    for row in rows:
        if not isinstance(row, dict):
            return False
        for key, value in row.items():
            if not isinstance(key, str) or not key or key in _FORBIDDEN_ROW_KEYS:
                return False
            if not _scalar(value):
                return False
    return True


def _retention_base(entry: object) -> dict | None:
    """可保留的旧条目：结构完整**且**带可校验可用读数行；否则 None（退回普通整体替换）。

    旧条目**整体原样保留**（含导入工具写入的 import_skipped_keys 等审计键，不丢元数据），
    rows/imported_at/source 一字不动。旧文件被外部改坏（缺 imported_at/source、行里有嵌套体/
    凭据键）时不保留也不报错：为一次坏档永久卡住刷新更糟；退回普通替换 = 「这一轮以本次
    读数为准」，仍受 validate_snapshot 约束。
    """
    if not isinstance(entry, dict):
        return None
    imported = entry.get("imported_at")
    source = entry.get("source")
    if not isinstance(imported, str) or not imported:
        return None
    if not isinstance(source, str) or not source:
        return None
    rows = entry.get("rows")
    if not isinstance(rows, list) or not kept_rows(rows):
        return None
    if not _rows_snapshot_safe(rows):
        return None
    return copy.deepcopy(entry)


def merge_charge_entry(incoming: dict, existing: object) -> dict:
    """账单面同站合并：本次有可用读数 → 整体替换（顺带清掉旧保留标记）；否则保留旧条目。

    「成功→失败/空」序列必须可恢复：旧证据行若还没被账本消费，整体替换就让它们永久消失。
    保留时 ``imported_at``/``source``/``rows`` 原样带回（证据年龄与行指纹都不变，账本因此
    短路不重扫），失败刷新时间只落 ``retained_at``，另加 ``retained``/``stale``/
    ``refresh_error`` 外显。下一次成功刷新整体替换，标记随之清空。
    """
    rows = incoming.get("rows")
    incoming_rows = rows if isinstance(rows, list) else []
    fresh = {key: value for key, value in incoming.items() if key not in RETENTION_MARKER_KEYS}
    if kept_rows(incoming_rows):
        return fresh
    base = _retention_base(existing)
    if base is None:
        return fresh
    kept = dict(base)
    kept.update(
        {
            "retained": True,
            "stale": True,
            "retained_at": incoming.get("imported_at"),
            "refresh_error": _retention_reason(incoming_rows),
        }
    )
    return kept


def build_snapshot_stations(
    report: dict,
    *,
    source: str = SNAPSHOT_SOURCE,
    imported_at: str | None = None,
) -> tuple[dict[str, dict], dict[str, dict]]:
    """report → (balance_stations, charge_stations)；只保留白名单字段，未知读数保持缺省。"""
    ts = imported_at or datetime.datetime.now(datetime.timezone.utc).isoformat(timespec="seconds")
    balance: dict[str, dict] = {}
    charge: dict[str, dict] = {}
    for station in report.get("stations") or []:
        sid = station.get("station")
        if not isinstance(sid, str) or not sid:
            continue
        console = station.get("console") or {}
        station_rows = station.get("rows") or []
        # console 面（New-API self）读不到时，usage 面（sk- key /v1/usage）是
        # 唯一的真实余额来源：console 的 NO_TOKEN/console-auth-required 永远读不出余额。
        # 口径见 usage_face_readings（同钱包多 key 必须一致才有值，绝不求和/取最大）。
        usage_face = usage_face_readings(station)
        console_balance = _opt_number(console.get("balance_usd"))
        balance[sid] = {
            "imported_at": ts,
            "source": source,
            "balance_usd": console_balance if console_balance is not None else usage_face["balance_usd"],
            "rows": _console_balance_rows(console),
        }
        rows = [_charge_row(r) for r in station_rows if isinstance(r, dict)]
        charge[sid] = {
            "imported_at": ts,
            "source": source,
            "balance_usd": None,  # 账单面不带余额，settled 与 estimated 永不相加
            "rows": [r for r in rows if r],
        }
    return balance, charge


def validate_snapshot(doc: dict, *, name: str = "snapshot") -> dict:
    """写盘前校验（契约 §5 结构 + 标量白名单）：非法抛 SnapshotInvalid，绝不触碰旧文件。"""
    if not isinstance(doc, dict):
        raise SnapshotInvalid(f"{name}: 文档必须是对象")
    if doc.get("schema_version") != SNAPSHOT_SCHEMA_VERSION:
        raise SnapshotInvalid(f"{name}: schema_version 必须为 {SNAPSHOT_SCHEMA_VERSION}")
    stations = doc.get("stations")
    if not isinstance(stations, dict) or not stations:
        raise SnapshotInvalid(f"{name}: stations 必须是非空对象")
    for sid, entry in stations.items():
        if not isinstance(sid, str) or not sid:
            raise SnapshotInvalid(f"{name}: station_id 必须是非空字符串")
        if not isinstance(entry, dict):
            raise SnapshotInvalid(f"{name}/{sid}: 条目必须是对象")
        ts = entry.get("imported_at")
        if not isinstance(ts, str) or not ts:
            raise SnapshotInvalid(f"{name}/{sid}: imported_at 缺失")
        try:
            iso_ts = ts[:-1] + "+00:00" if ts.endswith(("Z", "z")) else ts
            datetime.datetime.fromisoformat(iso_ts)
        except ValueError as exc:
            raise SnapshotInvalid(f"{name}/{sid}: imported_at 非 ISO8601: {exc}") from exc
        src = entry.get("source")
        if not isinstance(src, str) or not src:
            raise SnapshotInvalid(f"{name}/{sid}: source 缺失")
        balance_usd = entry.get("balance_usd")
        if balance_usd is not None and _opt_number(balance_usd) is None:
            raise SnapshotInvalid(f"{name}/{sid}: balance_usd 必须是有限数值或 null")
        rows = entry.get("rows")
        if not isinstance(rows, list):
            raise SnapshotInvalid(f"{name}/{sid}: rows 必须是数组")
        for idx, row in enumerate(rows):
            if not isinstance(row, dict):
                raise SnapshotInvalid(f"{name}/{sid}: rows[{idx}] 必须是对象")
            for key, value in row.items():
                if not isinstance(key, str) or not key:
                    raise SnapshotInvalid(f"{name}/{sid}: rows[{idx}] 键必须是非空字符串")
                if key in _FORBIDDEN_ROW_KEYS:
                    raise SnapshotInvalid(f"{name}/{sid}: rows[{idx}].{key} 属凭据/原始报文面，禁止落盘")
                if not _scalar(value):
                    raise SnapshotInvalid(f"{name}/{sid}: rows[{idx}].{key} 只允许标量")
    return doc


def _stage_json(path: Path, doc: dict) -> Path:
    """同目录 0600 临时文件（不替换原文件）；失败由调用方清理。"""
    tmp = path.with_name(f"{path.name}.tmp.{os.getpid()}")
    payload = json.dumps(doc, ensure_ascii=False, indent=2)
    fd = os.open(tmp, os.O_WRONLY | os.O_CREAT | os.O_TRUNC, 0o600)
    try:
        with os.fdopen(fd, "w", encoding="utf-8") as fh:
            fh.write(payload)
            fh.flush()
            os.fsync(fh.fileno())
    except BaseException:
        if tmp.exists():
            try:
                tmp.unlink()
            except OSError:
                pass
        raise
    return tmp


def write_snapshot_documents(
    documents: dict[str, dict],
    *,
    snapshot_dir_override: str | Path | None = None,
) -> dict[str, Path]:
    """原子写多个快照文档：先全量校验 → 按 station 合并已有条目 → staged 0600 → os.replace。

    合并语义：本次刷新的那份站条目整体替换旧条目，其它站条目（另一 CLI / 另一站来源）
    保留——两个脚本共用同一 state_dir，整文件覆盖会互相抹掉对方读数。合并+替换在
    ``snapshots.lock`` 排他锁内完成（两个 CLI 同时刷新也不会丢对方的条目）。
    **唯一例外是账单面**：本次该站没有可结算账单行（空/全是失败行）时保留旧证据行并
    ``imported_at``/``source`` 原样带回（见 ``merge_charge_entry``）——否则一次失败的
    显式刷新就会让账本还没消费的实付证据永久消失。
    任一步失败抛 SnapshotInvalid/OSError；旧快照在 os.replace 前保持不变。
    """
    names = list(documents)
    if not names:
        raise SnapshotInvalid("documents 为空")
    for name in names:
        if not isinstance(name, str) or name not in (BALANCE_SNAPSHOT_NAME, CHARGE_SNAPSHOT_NAME):
            raise SnapshotInvalid(f"未知快照文件名: {name!r}")
        validate_snapshot(documents[name], name=name)
    base = snapshot_dir(snapshot_dir_override)
    base.mkdir(parents=True, exist_ok=True)
    os.chmod(base, 0o700)
    with file_lock(base / "snapshots.lock"):
        merged: dict[str, dict] = {}
        for name in names:
            existing = _load_existing_stations(base / name, name=name)
            incoming = documents[name]["stations"]
            if name == CHARGE_SNAPSHOT_NAME:
                stations = dict(existing)
                for sid, entry in incoming.items():
                    stations[sid] = merge_charge_entry(entry, existing.get(sid))
            else:
                stations = {**existing, **incoming}
            merged[name] = {"schema_version": SNAPSHOT_SCHEMA_VERSION, "stations": stations}
            validate_snapshot(merged[name], name=name)
        staged: list[tuple[Path, Path]] = []
        try:
            for name in names:
                target = base / name
                staged.append((_stage_json(target, merged[name]), target))
            for tmp, target in staged:
                os.replace(tmp, target)
        finally:
            for tmp, _ in staged:
                if tmp.exists():
                    try:
                        tmp.unlink()
                    except OSError:
                        pass
    return {name: base / name for name in names}


# A6API has a dedicated writer (`a6api_status.py`) that resolves the active
# multi-account before reading, and owns the primary usage card. This generic
# station scanner uses the legacy single-account env and must not overwrite it.
A6API_STATION_ID = "a6api"


def _without_a6api(stations: dict[str, object]) -> dict[str, object]:
    return {k: v for k, v in stations.items() if k != A6API_STATION_ID}


def write_snapshots(
    report: dict,
    *,
    snapshot_dir_override: str | Path | None = None,
    imported_at: str | None = None,
) -> dict[str, Path]:
    """把一次刷新报告的白名单余额/账单快照原子写入状态目录；返回 {文件名: 路径}。"""
    balance_stations, charge_stations = build_snapshot_stations(report, imported_at=imported_at)
    balance_stations = _without_a6api(balance_stations)
    charge_stations = _without_a6api(charge_stations)
    return write_snapshot_documents(
        {
            BALANCE_SNAPSHOT_NAME: {"schema_version": SNAPSHOT_SCHEMA_VERSION, "stations": balance_stations},
            CHARGE_SNAPSHOT_NAME: {"schema_version": SNAPSHOT_SCHEMA_VERSION, "stations": charge_stations},
        },
        snapshot_dir_override=snapshot_dir_override,
    )


# ---- relay 账号卡本地用量快照（§5.1）：同一 state_dir，同一份显式刷新数据，零额外 HTTP ----


def usage_card_for_station(station: dict) -> tuple[dict | None, str | None]:
    """一站 → (可展示卡面, 失败原因)。

    只复用 `build_report()` 本次已取到的 console 面（`/api/user/self` 的余额、
    `/api/log/self` 的今日消耗、`/api/token/` 的 key 数与 ETA 折算），与 relay
    `usage.mjs::newapiUsage` 同口径，**不额外发请求**。缓存命中率在 Python 侧没有本地
    summary → 恒 `—`（未知保持未知，不拿 0 冒充）。

    返回语义：
    - `(card, None)` 本次拿到了可用读数（balance 或 today 至少一项）→ 成功刷新；
    - `(None, 原因)` console 面失败（网络/HTTP/解析）→ 写者据此保留上次成功卡面并标
      `stale`，不把旧值冒充新鲜；
    - `(None, None)` 结构性不可查（NO_TOKEN / console-auth-required）或读数成功但两栏都缺 →
      不改档：没有新读数不等于该站故障（尤其本来就没配 console token 的站）。

    usage 面站先走自己的分支：它们的 console 档恒 `console-auth-required`，
    否则卡面永远写不出来。读数口径 = `usage_face_readings`（同钱包多 key 一致才有值）：
    首 key 缺 key 而后续 key 读成功仍出卡面；个别 key 真实失败但有可用读数 → 出卡面并
    标 partial（不整体否决能读的站）；全部失败且无读数 → 返回失败原因（写者留旧卡面标 stale）。
    """
    sid = station.get("station")
    if not isinstance(sid, str) or not sid:
        return None, None
    face = usage_face_readings(station)
    if face["present"]:
        if face["balance_usd"] is None and face["usage_today_usd"] is None:
            if face["failures"] and not face["ok_rows"]:
                return None, "; ".join(face["failures"])  # 真实失败 → 写者保留旧卡面并标 stale
            return None, None  # 结构性跳过或读数缺项：未知保持未知，不改档
        card = usage_snap.build_card(
            plan=station.get("name") or STATIONS[sid].name,
            balance_usd=face["balance_usd"],
            today_usd=face["usage_today_usd"],
            keys=face["ok_rows"],
        )
        if face["failures"]:
            # partial 外显：卡面仍可用，但写明有 key 读数失败（不静默降级成"全好"）
            card["partial"] = True
            card["partialError"] = "; ".join(face["failures"])
        return card, None
    console = station.get("console") or {}
    status = console.get("status")
    if status == "error":
        return None, str(console.get("error") or "console 读数失败")
    if status != ROW_OK:
        return None, None
    balance = _opt_number(console.get("balance_usd"))
    today = _opt_number(console.get("today_usd"))
    if balance is None and today is None:
        return None, None
    tokens = console.get("tokens")
    keys = len(tokens) if isinstance(tokens, list) else None
    eta = station.get("eta") or {}
    card = usage_snap.build_card(
        plan=station.get("name") or STATIONS[sid].name,
        user="{0} keys".format(keys) if keys else "",
        balance_usd=balance,
        today_usd=today,
        keys=keys,
        rate_usd_per_h=_opt_number(eta.get("rate_usd_per_h")),
        eta_hours=_opt_number(eta.get("eta_hours")),
    )
    return card, None


def build_usage_cards(report: dict) -> dict[str, tuple[dict | None, str | None]]:
    """report → {station_id: (card, error)}（不落盘，便于测试/预览本次会写哪些站）。"""
    out: dict[str, tuple[dict | None, str | None]] = {}
    for station in report.get("stations") or []:
        if not isinstance(station, dict):
            continue
        sid = station.get("station")
        if isinstance(sid, str) and sid:
            out[sid] = usage_card_for_station(station)
    return out


def write_usage_snapshots(
    report: dict,
    *,
    snapshot_dir_override: str | Path | None = None,
    now: object = None,
) -> tuple[Path, list[str]]:
    """把本次刷新已取到的站级读数写成 relay 账号卡快照（逐站合并 + 原子 + 0600）。

    与 `write_snapshots()` 共用同一 state_dir（`billing-guard`），因此 balance/charge/usage
    三个快照的 station id 完全一致，读侧不会出现「余额说站 A、卡片说站 B」。
    返回 `(档案路径, 本次写入的 station 列表)`；列表为空表示本次没有任何站产出可用读数
    （纯结构性跳过），此时档案不会被创建/改动。
    """
    base = snapshot_dir(snapshot_dir_override)
    written: list[str] = []
    for sid, (card, error) in _without_a6api(build_usage_cards(report)).items():
        if card is None and error is None:
            continue
        usage_snap.write_snapshot(
            sid,
            card if card is not None else usage_snap.failure_card(error),
            error=error,
            state_dir=base,
            now=now,
        )
        written.append(sid)
    return usage_snap.snapshot_path(base), written


# ---------------------------------------------------------------- 汇总/告警


def eta_metrics(st: dict) -> dict | None:
    """单站速率/耗尽指标（今日速率=今日已过小时折算，<1h 按 1h 防凌晨虚高）。

    余额不可得 → None（不造假）；仅余额可得而今日消耗不可得（如 a8key/9key）→ 保留 balance_usd，
    其余预测项置 None；rate<=0 → eta_hours=None（无速率不预测）。
    eta_hours 不做舍入（告警比较保持原精度，展示层自行格式化）。
    """
    con = st.get("console") or {}
    bal = _opt_number(con.get("balance_usd"))
    today = _opt_number(con.get("today_usd"))
    if bal is None:
        return None
    now_bj = datetime.datetime.now(_BJ_TZ)
    elapsed_h = max(
        (now_bj - now_bj.replace(hour=0, minute=0, second=0, microsecond=0)).total_seconds() / 3600,
        1.0,
    )
    if today is None:
        return {
            "balance_usd": bal,
            "today_usd": None,
            "elapsed_h": round(elapsed_h, 2),
            "rate_usd_per_h": None,
            "eta_hours": None,
        }
    rate = today / elapsed_h
    eta = None if rate <= 0 else (bal / rate if bal > 0 else 0.0)
    return {
        "balance_usd": bal,
        "today_usd": today,
        "elapsed_h": round(elapsed_h, 2),
        "rate_usd_per_h": round(rate, 4),
        "eta_hours": eta,
    }


def evaluate_eta_alerts(stations_out: list[dict], eta_hours: float) -> list[str]:
    """ETA 预测告警：余额/今日速率（今日已过小时折算）预计 < eta_hours 小时耗尽。

    余额/今日任一不可得 → 跳过（不造假）；今日已过 <1h 按 1h 折算（防凌晨速率虚高）。
    """
    alerts: list[str] = []
    for st in stations_out:
        m = eta_metrics(st)
        if m is None or m["eta_hours"] is None:
            continue
        eta = m["eta_hours"]
        if eta < eta_hours:
            alerts.append(
                f"{st['station']}: 预计 {eta:.1f}h 耗尽（<{eta_hours:g}h）"
                f"｜今日 ${m['today_usd']:.2f}（{m['elapsed_h']:.1f}h 均速 ${m['rate_usd_per_h']:.2f}/h）"
            )
    return alerts


def evaluate_alerts(rows: list[BillingSnapshot], threshold: float | None) -> list[str]:
    """--threshold 启用告警：total_usage 超阈值，或用量超过真实站点硬限。
    占位 hard_limit（>=1e8）绝不参与告警基准。"""
    if threshold is None:
        return []
    alerts: list[str] = []
    for row in rows:
        if not row.ok or row.total_usage is None:
            continue
        label = f"{row.station}/{row.key_env}"
        if row.total_usage > threshold:
            alerts.append(
                f"{label}: total_usage {row.total_usage:g} 超过阈值 {threshold:g}（real USD，非权威账单）"
            )
        hl = row.hard_limit_usd
        if hl is not None and hl < HARD_LIMIT_PLACEHOLDER and row.total_usage > hl:
            alerts.append(f"{label}: total_usage {row.total_usage:g} 超过站点硬限 hard_limit_usd={hl:g}")
    return alerts


def row_json(row: BillingSnapshot) -> dict:
    hl = row.hard_limit_usd
    return {
        "key_env": row.key_env,
        "ok": row.ok,
        "status": row_status(row),
        "protocol": row.protocol,
        "total_usage": row.total_usage,
        "hard_limit_usd": hl,
        "hard_limit_usd_note": PLACEHOLDER_NOTE if hl is not None and hl >= HARD_LIMIT_PLACEHOLDER else "",
        # usage 面：真实 USD 余额与北京今日实扣；newapi 面无此读数 → None。
        "balance_usd": row.balance_usd,
        "usage_today_usd": row.usage_today_usd,
        # 硬限只有站方真给出时才是 True（1e8 占位不算）。
        "hard_limit_known": row.hard_limit_known,
        "fetched_at": row.fetched_at,
        "error": row.error,
        "raw": row.raw,
    }


def build_report(
    station_ids: list[str],
    threshold: float | None,
    console_tokens: dict[str, str],
    eta_hours: float | None = None,
    fetcher=None,
) -> dict:
    generated_at = datetime.datetime.now(datetime.timezone.utc).isoformat(timespec="seconds")
    stations_out: list[dict] = []
    all_rows: list[BillingSnapshot] = []
    for sid in station_ids:
        spec = STATIONS[sid]
        rows = collect_station_rows(sid, fetcher)
        all_rows.extend(rows)
        stations_out.append(
            {
                "station": sid,
                "name": spec.name,
                "family": spec.family,
                "console": collect_console(sid, console_tokens.get(sid), fetcher),
                "rows": [row_json(r) for r in rows],
            }
        )
    for st in stations_out:
        st["eta"] = eta_metrics(st)
    counts = {ROW_OK: 0, ROW_SKIP: 0, ROW_FAIL: 0}
    for r in all_rows:
        counts[row_status(r)] += 1
    return {
        "generated_at": generated_at,
        "threshold_usd": threshold,
        "notes": {
            "hard_limit_usd": "1e8 为站方占位值：占位非真余额(zhanwei)，不作余额展示/告警基准",
            "total_usage": "real USD（面值×K÷6.72），非权威账单",
            "console": "可选认证档；NO_TOKEN=未提供 token（允许跳过）；console-auth-required=站方无该 API 面",
        },
        "row_counts": counts,
        "alerts": evaluate_alerts(all_rows, threshold)
        + (evaluate_eta_alerts(stations_out, eta_hours) if eta_hours else []),
        "stations": stations_out,
    }


# ---------------------------------------------------------------- 渲染


def _fmt_num(v: float) -> str:
    """表格数值渲染：整值不科学计数（1e8 → 100000000），其余 %g。"""
    if v == int(v) and abs(v) < 1e16:
        return str(int(v))
    return f"{v:g}"


def console_cell(console: dict) -> str:
    st = console.get("status")
    if st == "ok":
        is_a8key = ("free_tokens_total" in console) or (console.get("quota_per_unit") == 1_000_000.0)
        bal = _opt_number(console.get("balance_usd"))
        if is_a8key and bal is not None:
            used = _opt_number(console.get("used_usd"))
            used_part = f",used=${used:.4f}" if used is not None else ""
            free_part = ""
            if isinstance(console.get("free_tokens_total"), int) and not isinstance(console.get("free_tokens_total"), bool):
                free_part = f" free={console.get('free_tokens_active', 0)}/{console['free_tokens_total']}"
            return f"balance=${bal:.4f}{used_part} tokens={len(console.get('tokens', []))}{free_part}"
        self_d = console.get("self") or {}
        parts = ",".join(
            f"{k}={self_d.get(k, '—')}" for k in ("quota", "used_quota", "request_count")
        )
        return f"self({parts}) tokens={len(console.get('tokens', []))}（quota/used 为站内 token 面值）"
    if st == "error":
        return f"console-error: {console.get('error', '?')}"
    return str(st)


def render_table(report: dict) -> str:
    headers = ("station", "key_env", "ok", "total_usage (USD)", "hard_limit_usd (USD)", "fetched_at", "error", "console")
    lines: list[list[str]] = []
    for st in report["stations"]:
        cell = console_cell(st["console"])
        for r in st["rows"]:
            hl = r["hard_limit_usd"]
            if hl is None:
                hl_disp = "—"
            elif hl >= HARD_LIMIT_PLACEHOLDER:
                hl_disp = f"占位({_fmt_num(hl)},zhanwei,非真余额)"
            else:
                hl_disp = _fmt_num(hl)
            lines.append(
                [
                    st["station"],
                    r["key_env"],
                    r["status"],
                    "—" if r["total_usage"] is None else _fmt_num(r["total_usage"]),
                    hl_disp,
                    r["fetched_at"] or "—",
                    r["error"] or "—",
                    cell,
                ]
            )
    widths = [
        max(len(h), *(len(l[i]) for l in lines)) if lines else len(h)
        for i, h in enumerate(headers)
    ]
    out = ["  ".join(h.ljust(widths[i]) for i, h in enumerate(headers))]
    out += ["  ".join(c.ljust(widths[i]) for i, c in enumerate(l)) for l in lines]
    out += [
        "",
        "注: hard_limit_usd=1e8 为站方占位值（占位非真余额/zhanwei），不作余额展示与告警基准；",
        "    total_usage 为 real USD（面值×K÷6.72）非权威账单；NO_KEY=对应环境变量未设置（source common.sh 后重试）；",
        "    NO_KEY_ENV=该站未登记 key env；console 档可选（NO_TOKEN=未提供 token；console-auth-required=站方无该 API 面）。",
    ]
    return "\n".join(out)


# ---------------------------------------------------------------- CLI


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        prog="provider_status",
        description="三方中转站余额/用量查询（只读；数据源 scripts/libs/station_adapters.py）",
        epilog=(
            "退出码: 0 全部 ok（结构跳过不计）| 1 有站点/key 失败或阈值/硬限告警 | 2 参数错。"
            "hard_limit_usd=1e8 为占位非真余额；total_usage 为 real USD 非权威账单。"
        ),
    )
    parser.add_argument("--json", action="store_true", help="机器可读 JSON 输出（供告警/账本消费）")
    parser.add_argument("--station", help="单站过滤（station id，如 relay-a）；默认全站")
    parser.add_argument(
        "--threshold",
        type=float,
        default=None,
        help="余额阈值告警（real USD）：total_usage 超阈值或超真实站点硬限时 exit 1",
    )
    parser.add_argument(
        "--eta-hours",
        type=float,
        default=None,
        help="ETA 耗尽预测告警：余额按今日速率折算预计 < N 小时耗尽时告警（需 console token 档）",
    )
    parser.add_argument(
        "--console-token",
        action="append",
        default=[],
        metavar="STATION:TOKEN",
        help="可选 console 认证档（可多次）；等价环境变量 STATION_CONSOLE_TOKEN_<STATION>",
    )
    parser.add_argument(
        "--write-snapshot",
        action="store_true",
        help=(
            "刷新成功后把白名单余额/账单快照原子写入 billing-guard 状态目录（默认关；"
            "写失败 exit 2 且原快照不变），并用同一次已取到的读数写 relay 账号卡本地快照 "
            "usage-snapshots.json（零额外 HTTP）。自动链绝不隐式启用该模式。"
        ),
    )
    parser.add_argument(
        "--snapshot-dir",
        default=None,
        metavar="DIR",
        help=(
            f"快照目录覆盖（默认 {snapshot_dir()}；"
            "env MAGPIE_BILLING_STATE_DIR / BILLING_GUARD_STATE_DIR 优先）"
        ),
    )
    return parser


def main(argv: list[str] | None = None, fetcher=None) -> int:
    parser = build_parser()
    args = parser.parse_args(argv)
    station_ids = list(STATIONS)
    if args.station:
        if args.station not in STATIONS:
            parser.error(f"--station 未知站 id: {args.station}（可选: {', '.join(station_ids)}）")
        station_ids = [args.station]
    console_tokens = resolve_console_tokens(args.console_token, parser)
    report = build_report(
        station_ids, args.threshold, console_tokens, eta_hours=args.eta_hours, fetcher=fetcher
    )
    exit_code = 1 if (report["alerts"] or report["row_counts"][ROW_FAIL]) else 0
    report["exit_hint"] = exit_code
    if args.json:
        print(json.dumps(report, ensure_ascii=False, indent=2))
    else:
        print(render_table(report))
    for a in report["alerts"]:
        print(f"[alert] {a}", file=sys.stderr)
    if args.write_snapshot:
        try:
            paths = write_snapshots(report, snapshot_dir_override=args.snapshot_dir)
        except (SnapshotInvalid, OSError) as exc:
            print(f"[error] 快照写入失败（原快照保持不变）: {exc}", file=sys.stderr)
            return 2
        print(
            "[snapshot] " + " ".join(f"{name}->{path}" for name, path in paths.items()),
            file=sys.stderr,
        )
        # 账号卡用量快照：同一份刷新数据、同一 state_dir，零额外 HTTP；失败只影响卡片读数，
        # 已写成的 balance/charge 不回滚（它们是账本证据，比卡片读数重要）。
        try:
            usage_path, usage_stations = write_usage_snapshots(
                report, snapshot_dir_override=args.snapshot_dir
            )
        except (OSError, usage_snap.UsageSnapshotError) as exc:
            print(f"[error] usage 快照写入失败（balance/charge 已写入）: {exc}", file=sys.stderr)
            return 2
        print(
            "[snapshot] usage->{0}（{1}）".format(
                usage_path, ", ".join(usage_stations) or "无可用站读数（未改动档案）"
            ),
            file=sys.stderr,
        )
    return exit_code


if __name__ == "__main__":
    sys.exit(main())
