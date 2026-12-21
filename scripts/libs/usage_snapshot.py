"""usage_snapshot — relay 账号卡本地用量快照的写者/读者（统一被动账单防护 §5.1）。

`profiles/magpie/relay-plugin/usage.mjs::buildUsage` 默认**零出网**：卡片渲染、页面轮询、
账单 tick 一律只读本文件；远端 GET 只发生在显式刷新命令（`refreshUsage()`），刷新结果经
`write_snapshot()` 落盘。档案形态（`schema_version=1`）::

    {"schema_version": 1,
     "snapshots": {
       "<carrier>": {"fetched_at": <epoch 秒>,       # 最后一次**成功**读数的时间
                     "stale_after_s": 900,
                     "payload": {"plan": …, "balance": "$0.54", "windows": […], "nums": {…}},
                     # 仅刷新失败时存在（一次成功刷新会清掉全部四项）：
                     "error": "…", "last_error": "…", "last_error_at": <epoch 秒>,
                     "stale": true,
                     }}}

硬约束（每条都对应一次真实事故面）：

- carrier 键 `strip().lower()`，与 relay `usageCarrier()` 同口径——大小写不一致 = 卡片读
  不到自己那份，表现为永久 `no_local_snapshot`。
- **逐站合并**：写一个 carrier 必须保留其它 carrier 与未知顶层键，多站刷新串行落地不互相
  擦除（整档重写会丢别站刚写好的余额证据）。
- **原子写**：同目录 `<name>.tmp.<pid>`（0600）→ `os.replace`；读者只会看到完整旧档或新档，
  不会读到半行 JSON。
- 已存在文件损坏/形态非法 → 抛 `UsageSnapshotError`（带路径与人话原因），**绝不**静默覆盖：
  坏档被悄悄重写就等于丢掉全站余额证据，卡片随后连「上次读数」都无法解释。
- **失败不覆盖上次成功读数**：`payload` 带 `error`（或显式 `error=`）即失败刷新——保留上一份
  可用 `payload` 与它的 `fetched_at`（年龄照实增长，绝不把失败时刻当新鲜时间），另记
  `last_error`/`last_error_at` 并把可展示卡面标 `stale: true`；一次成功刷新清掉这些标记。
  首次刷新就失败（无历史读数）才落失败卡面本身（`error`+空 `windows`），卡片据此报因。
- 状态目录与 Python `billing_events.state_dir()`、relay `circuits.mjs::defaultBillingStateDir()`
  同源同序（`MAGPIE_BILLING_STATE_DIR` > `BILLING_GUARD_STATE_DIR` > 默认），否则刷新命令
  写一处、卡片读另一处，两边永远对不上。
"""

from __future__ import annotations

import contextlib
import datetime
import json
import math
import os
import time
from collections.abc import Iterator, Mapping
from pathlib import Path
from typing import Any

# 与 billing_events.STATE_DIR_ENV_VARS 同序（那边 import 会拖起 a6api 抓取面，本模块只做
# 一个 JSON 档的读写，故在此重复声明而不是 import 那份重型依赖）。
STATE_DIR_ENV_VARS = ("MAGPIE_BILLING_STATE_DIR", "DOTAI_BILLING_STATE_DIR", "BILLING_GUARD_STATE_DIR")
DEFAULT_STATE_DIR = Path("~/.local/share/magpie/billing-guard").expanduser()
LEGACY_STATE_DIR = Path("~/.local/share/dotai/billing-guard").expanduser()
SNAPSHOT_FILENAME = "usage-snapshots.json"
LOCK_FILENAME = "usage-snapshots.lock"
SCHEMA_VERSION = 1
# relay usage.mjs 的 DEFAULT_STALE_AFTER_S：15min。刷新命令不指定时两侧取同一默认。
DEFAULT_STALE_AFTER_S = 900
# 北京日界（无夏令时）：速率/耗尽与「今日消耗」的口径，与 relay `dayStart()`、provider_status 告警同源。
_BJ_TZ = datetime.timezone(datetime.timedelta(hours=8))


class UsageSnapshotError(RuntimeError):
    """快照档不可读/形态非法/入参非法（显式报错，绝不静默覆盖已有档案）。"""


# ---------------------------------------------------------------- 目录/路径

def state_dir(override: str | Path | None = None) -> Path:
    """快照目录：显式 override > `MAGPIE_BILLING_STATE_DIR` > `BILLING_GUARD_STATE_DIR` > 默认。"""
    if override is not None:
        text = str(override).strip()
        if text:
            return Path(text).expanduser()
    for name in STATE_DIR_ENV_VARS:
        value = (os.environ.get(name) or "").strip()
        if value:
            return Path(value).expanduser()
    if DEFAULT_STATE_DIR.exists():
        return DEFAULT_STATE_DIR
    if LEGACY_STATE_DIR.exists():
        return LEGACY_STATE_DIR
    return DEFAULT_STATE_DIR


def snapshot_path(base: str | Path | None = None) -> Path:
    """`usage-snapshots.json` 绝对路径（base 可注入，测试零触碰真实 HOME）。"""
    return state_dir(base) / SNAPSHOT_FILENAME


def normalize_carrier(carrier: object) -> str:
    """carrier 键归一（strip + lower）；空值 → UsageSnapshotError（写进去谁也读不到）。"""
    text = "" if carrier is None else str(carrier).strip()
    if not text:
        raise UsageSnapshotError(
            "carrier 不能为空（账号卡快照键 = 站点 id，如 a6api/relay）")
    return text.lower()


# ---------------------------------------------------------------- 时间口径

def _timestamp_seconds(now: object) -> float:
    """注入时钟 → epoch 秒：None=time.time()；datetime/数值（>1e12 视为毫秒）；其它 TypeError。"""
    if now is None:
        return time.time()
    if isinstance(now, datetime.datetime):
        value = now if now.tzinfo else now.replace(tzinfo=datetime.timezone.utc)
        return value.timestamp()
    if isinstance(now, bool) or not isinstance(now, (int, float)):
        raise TypeError(
            "now 必须是 None/datetime/时间戳，得到 {0}".format(type(now).__name__))
    num = float(now)
    return num / 1000.0 if num > 1e12 else num


def _fetched_seconds(value: object) -> float:
    """已落盘 fetched_at → epoch 秒（数字/ISO 串）；非法 → NaN（不猜时间）。"""
    if isinstance(value, bool) or value is None:
        return math.nan
    if isinstance(value, (int, float)):
        num = float(value)
        return num / 1000.0 if num > 1e12 else num
    text = str(value).strip()
    if not text:
        return math.nan
    try:
        return datetime.datetime.fromisoformat(text.replace("Z", "+00:00")).timestamp()
    except ValueError:
        return math.nan


def _stale_after(value: object) -> float | int:
    """stale_after_s 归一：必须为正有限数（bool/非数/≤0 → TypeError/ValueError）。"""
    if value is None:
        return DEFAULT_STALE_AFTER_S
    if isinstance(value, bool) or not isinstance(value, (int, float)):
        raise TypeError(
            "stale_after_s 必须是数字，得到 {0}".format(type(value).__name__))
    if not math.isfinite(value) or value <= 0:
        raise ValueError("stale_after_s 必须是正的有限秒数，得到 {0!r}".format(value))
    return int(value) if float(value).is_integer() else float(value)


def snapshot_age_s(entry: Mapping, *, now: object = None) -> float:
    """快照年龄（秒）= now − fetched_at；fetched_at 不可解析 → inf（不可判新鲜 = 当作过期）。

    判据与 relay `usage.mjs` 的 `ageS = nowSeconds - epochSeconds(fetched_at)` 同口径，
    刷新命令想自报「读数多久前」时用这个，不要另写一套。
    """
    fetched = _fetched_seconds(entry.get("fetched_at") if isinstance(entry, Mapping) else None)
    if not math.isfinite(fetched):
        return math.inf
    return _timestamp_seconds(now) - fetched


def is_stale(entry: Mapping, *, now: object = None) -> bool:
    """是否过期：age > stale_after_s（缺/非法 TTL 落默认 900，与 relay 侧一致）。

    条目自带 `stale: true`（上次刷新失败、payload 是保留的旧成功读数）也算过期——失败刷新
    绝不把旧读数冒充新鲜。
    """
    if not isinstance(entry, Mapping):
        return True
    if entry.get("stale") is True:
        return True
    try:
        ttl = float(entry.get("stale_after_s"))
    except (TypeError, ValueError):
        ttl = float(DEFAULT_STALE_AFTER_S)
    if not math.isfinite(ttl) or ttl <= 0:
        ttl = float(DEFAULT_STALE_AFTER_S)
    return snapshot_age_s(entry, now=now) > ttl


# ---------------------------------------------------------------- 卡面（与 relay usage.mjs 同口径）

# 「未知」显示值：relay 卡片对不可得读数一律显示 em dash，绝不用 0/$0.00 冒充（relay
# `money()`/`attachEtaWindow()` 同字面）。Python 侧只生成展示串，数值栏留空键。
UNKNOWN = "—"


def _finite(value: object) -> float | None:
    """数值归一：bool/非数/NaN/inf → None（未知保持未知，绝不补零）。"""
    if isinstance(value, bool) or not isinstance(value, (int, float)):
        return None
    num = float(value)
    return num if math.isfinite(num) else None


def _fixed1(value: float) -> str:
    """一位小数（JS `toFixed(1)` 口径：四舍五入；Python `:0.1f` 是银行家舍入，会差 0.1）。"""
    return "{0:.1f}".format(math.floor(value * 10 + 0.5) / 10)


def money(value: object) -> str:
    """站内面值渲染（relay `money()` 同口径）：`$` 前缀、两位小数、千分位、负号直出。"""
    num = _finite(value)
    if num is None:
        return UNKNOWN
    cents = math.floor(abs(num) * 100 + 0.5)
    whole, frac = divmod(int(cents), 100)
    return ("-$" if num < 0 else "$") + "{0:,}.{1:02d}".format(whole, frac)


def eta_hours_text(eta: object) -> str:
    """耗尽文案（relay `etaHoursText()` 同口径）：未知 → em dash；0 → 已欠费；≥48h → 约 N 天。"""
    num = _finite(eta)
    if num is None:
        return UNKNOWN
    if num <= 0:
        return "已欠费"
    if num >= 48:
        return "约 {0}天".format(int(math.floor(num / 24 + 0.5)))
    return "约 {0}h".format(_fixed1(num))


def bj_day_start(*, now: object = None) -> float:
    """北京时间当日零点（epoch 秒）——「今日消耗/速率」的唯一日界口径（relay `dayStart()` 同源）。"""
    stamp = _timestamp_seconds(now)
    now_bj = datetime.datetime.fromtimestamp(stamp, datetime.timezone.utc).astimezone(_BJ_TZ)
    return now_bj.replace(hour=0, minute=0, second=0, microsecond=0).timestamp()


def rate_and_eta(
    balance_usd: object, today_usd: object, *, now: object = None
) -> tuple[float | None, float | None]:
    """(今日速率 USD/h, 预计耗尽小时)——relay `attachEtaWindow()` 与 provider_status 告警同口径。

    北京日界已过小时折算且不足 1h 按 1h（防凌晨速率虚高）；余额/今日任一未知或速率 ≤0 →
    (None, None)，绝不造数（relay 对两种情形都把该窗口显示成 `—`）。
    """
    balance = _finite(balance_usd)
    today = _finite(today_usd)
    if balance is None or today is None:
        return None, None
    stamp = _timestamp_seconds(now)
    elapsed_h = max((stamp - bj_day_start(now=stamp)) / 3600.0, 1.0)
    rate = today / elapsed_h
    if not rate > 0:
        return None, None
    return rate, (balance / rate if balance > 0 else 0.0)


def failure_card(error: object) -> dict:
    """失败卡面（`usage.mjs` 的错误分支同形）：首行仍是可辨识短码，`signIn` 语义不变。"""
    text = "" if error is None else str(error).strip()
    return {"error": text or "refresh failed", "windows": [], "signIn": "kept"}


def build_card(
    *,
    plan: object,
    user: object = "",
    balance_usd: object = None,
    today_usd: object = None,
    keys: object = None,
    rate_usd_per_h: object = None,
    eta_hours: object = None,
    hit_pct: object = None,
) -> dict:
    """一站 → relay 账号卡的标准 payload（plan/user/balance/windows/nums）。

    只做展示层归一，不猜读数：未知（None/NaN/inf）在展示串上是 `—`，在 `nums` 里**缺键**
    （`json` 不能表达 NaN，写进去就是一个坏档）。`nums` 供「合计」卡按站求和，缺键即不计。
    """
    balance = _finite(balance_usd)
    today = _finite(today_usd)
    rate = _finite(rate_usd_per_h)
    eta = _finite(eta_hours)
    hit = _finite(hit_pct)
    eta_display = UNKNOWN if rate is None or eta is None else "${0:.2f}/h · {1}".format(
        rate, eta_hours_text(eta))
    # 窗口次序必须与 relay 远端分支的排序表一致（速率/耗尽 → 本日缓存命中 → 今日消耗）：
    # relay 本地读路径**不重排**，宿主内联前两行，次序写错就是卡片错位。
    windows = [
        {"name": "速率/耗尽", "display": eta_display, "aside": True},
        {"name": "本日缓存命中", "display": UNKNOWN if hit is None else "{0}%".format(int(hit + 0.5)),
         "aside": True},
        {"name": "今日消耗", "display": money(today), "aside": True},
    ]
    card: dict[str, Any] = {
        "plan": "" if plan is None else str(plan),
        "user": "" if user is None else str(user),
        "balance": money(balance),
        "windows": windows,
        "nums": {},
    }
    nums = card["nums"]
    keys_count = _finite(keys)
    if keys_count is not None:
        nums["keys"] = int(keys_count)
    if hit is not None:
        nums["hitPct"] = int(hit + 0.5)
    if balance is not None:
        nums["balanceUsd"] = balance
    if today is not None:
        nums["todayUsd"] = today
    if rate is not None:
        nums["rateUsdPerH"] = rate
    if eta is not None:
        nums["etaH"] = eta
    return card


# ---------------------------------------------------------------- 档案读写

@contextlib.contextmanager
def _write_lock(base: Path) -> Iterator[None]:
    """跨进程排他锁：读-合并-写必须成段原子，否则并发刷新会互相丢掉对方 carrier。

    fcntl 缺失（Windows）→ 退化为无锁（与本仓 `lan_route.py` 同处置）；刷新命令本就串行。
    """
    try:
        import fcntl
    except ImportError:  # pragma: no cover - 非 POSIX 平台
        yield
        return
    base.parent.mkdir(parents=True, exist_ok=True)
    with open(base, "a") as handle:
        fcntl.flock(handle.fileno(), fcntl.LOCK_EX)
        try:
            yield
        finally:
            fcntl.flock(handle.fileno(), fcntl.LOCK_UN)


def _atomic_write_json(path: Path, doc: dict, mode: int = 0o600) -> None:
    """原子写 JSON：同目录 tmp（0600）→ os.replace；读者只会看到完整旧档或新档。

    `allow_nan=False`：Python 默认会把 NaN/Infinity 写成裸 token，那份档 `JSON.parse` 直接抛错
    （relay 卡片随即降级成 no_local_snapshot）——宁可显式失败也不写坏档。
    """
    try:
        text = json.dumps(doc, ensure_ascii=False, indent=2, allow_nan=False) + "\n"
    except ValueError as exc:
        raise UsageSnapshotError(
            "usage 快照含 NaN/Infinity，拒绝写出坏档: {0}（{1}）".format(path, exc)) from exc
    path.parent.mkdir(parents=True, exist_ok=True)
    tmp = path.with_name("{0}.tmp.{1}".format(path.name, os.getpid()))
    try:
        tmp.write_text(text, encoding="utf-8")
        os.chmod(tmp, mode)
        os.replace(tmp, path)
    finally:
        if tmp.exists():
            try:
                tmp.unlink()
            except OSError:
                pass


def _load_doc(path: Path) -> dict:
    """读档案：缺档 → 空 v1 文档；损坏/形态非法 → UsageSnapshotError（禁止静默覆盖）。"""
    try:
        text = path.read_text(encoding="utf-8")
    except FileNotFoundError:
        return {"schema_version": SCHEMA_VERSION, "snapshots": {}}
    except OSError as exc:
        raise UsageSnapshotError("usage 快照不可读: {0}（{1}）".format(path, exc)) from exc
    try:
        doc = json.loads(text)
    except ValueError as exc:
        raise UsageSnapshotError(
            "usage 快照损坏（非法 JSON），拒绝覆盖: {0}（{1}）".format(path, exc)) from exc
    if not isinstance(doc, dict):
        raise UsageSnapshotError("usage 快照顶层非对象: {0}".format(path))
    if "schema_version" in doc:
        version = doc.get("schema_version")
        if isinstance(version, bool) or version != SCHEMA_VERSION:
            raise UsageSnapshotError(
                "usage 快照 schema_version 非 {0}: {1!r}（{2}）".format(
                    SCHEMA_VERSION, version, path))
    snaps = doc.get("snapshots")
    if snaps is None:
        doc["snapshots"] = {}
    elif not isinstance(snaps, dict):
        raise UsageSnapshotError(
            "usage 快照 snapshots 非法（须为对象）: {0}".format(path))
    else:
        for key, entry in snaps.items():
            if not isinstance(entry, dict):
                raise UsageSnapshotError(
                    "usage 快照 snapshots[{0!r}] 非对象: {1}".format(key, path))
            payload = entry.get("payload")
            if payload is not None and not isinstance(payload, dict):
                raise UsageSnapshotError(
                    "usage 快照 snapshots[{0!r}].payload 非对象: {1}".format(key, path))
    doc["schema_version"] = SCHEMA_VERSION
    return doc


def read_snapshot(
    carrier: object, *, state_dir: str | Path | None = None
) -> dict[str, Any] | None:
    """读一个站的快照条目（原样返回，含 payload/error）；无档/无该站 → None。

    档案损坏/形态非法 → UsageSnapshotError：读也不许静默吞，卡片读不到自己那份时要能报因。
    """
    key = normalize_carrier(carrier)
    doc = _load_doc(snapshot_path(state_dir))
    entry = doc["snapshots"].get(key)
    return entry if isinstance(entry, dict) else None


def _card_error(card: object) -> str:
    """卡面自带的失败原因（非空 `error` 字符串）；成功卡面 → ""。"""
    if not isinstance(card, Mapping):
        return ""
    raw = card.get("error")
    return raw.strip() if isinstance(raw, str) else ""


def _validate_payload(card: Mapping) -> None:
    """payload 必须是合法 JSON：NaN/Infinity/非序列化类型一律显式报错（坏档比缺档更难查）。"""
    try:
        json.dumps(card, ensure_ascii=False, allow_nan=False)
    except (TypeError, ValueError) as exc:
        raise UsageSnapshotError(
            "payload 不是合法 JSON（NaN/Infinity/非序列化类型；未知请留空键而不是填 NaN）: {0}".format(
                exc)) from exc


def write_snapshot(
    carrier: object,
    payload: object,
    *,
    error: object = None,
    state_dir: str | Path | None = None,
    now: object = None,
    stale_after_s: object = DEFAULT_STALE_AFTER_S,
) -> Path:
    """落一个站的快照（逐站合并 + 原子 + 0600）→ 返回档案路径。

    `payload` = `usage.mjs refreshUsage()` 返回的归一卡面（`build_card()` 同形）。`error`
    缺省取 `payload["error"]`；非空即**失败刷新**：
    - 已有可用读数 → 保留其 `payload` 与 `fetched_at`（年龄照实增长），另记
      `last_error`/`last_error_at`，并把卡面副本标 `stale: true`（relay 本地读路径认这个键，
      卡片立即显示「上次刷新失败」而不会把旧值冒充新鲜；`serveLocalUsage` 的 stale 分支同形）。
    - 从无可用读数 → 落失败卡面本身并记 `error`，卡片据此报因（不是空白）。
    成功刷新只写 `{fetched_at, stale_after_s, payload}`：上一次失败的四项标记全被清掉。
    `now` 仅测试注入（epoch 秒/毫秒/datetime），生产恒为真实时钟。
    """
    key = normalize_carrier(carrier)
    if not isinstance(payload, Mapping):
        raise UsageSnapshotError(
            "payload 必须是对象（usage.mjs refreshUsage 的归一卡面），得到 {0}".format(
                type(payload).__name__))
    card = dict(payload)
    _validate_payload(card)
    reason = error.strip() if isinstance(error, str) else ""
    if not reason:
        reason = _card_error(card)
    stamp = _timestamp_seconds(now)
    ttl = _stale_after(stale_after_s)

    path = snapshot_path(state_dir)
    with _write_lock(path.with_name(LOCK_FILENAME)):
        doc = _load_doc(path)
        previous = doc["snapshots"].get(key)
        prev_card = previous.get("payload") if isinstance(previous, Mapping) else None
        prev_usable = isinstance(prev_card, Mapping) and not _card_error(prev_card)
        if not reason:
            entry: dict[str, Any] = {
                "fetched_at": stamp,
                "stale_after_s": ttl,
                "payload": card,
            }
        elif prev_usable:
            entry = {
                "fetched_at": previous.get("fetched_at"),
                "stale_after_s": ttl,
                "payload": {**dict(prev_card), "stale": True, "lastError": reason},
                "error": reason,
                "last_error": reason,
                "last_error_at": stamp,
                "stale": True,
            }
        else:
            entry = {
                "fetched_at": stamp,
                "stale_after_s": ttl,
                "payload": card,
                "error": reason,
                "last_error": reason,
                "last_error_at": stamp,
                "stale": True,
            }
        _validate_payload(entry["payload"])
        doc["snapshots"][key] = entry
        _atomic_write_json(path, doc)
    return path
