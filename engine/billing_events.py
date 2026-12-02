#!/usr/bin/env python3
"""billing_events — 统一被动事件账本（统一账单防护契约 §2）。

职责：把三路**已经发生**的本地证据归一成同一个事件流，供守卫/卡片只读消费：
1. `~/.config/magpie/routing/*.jsonl`（真实请求的路由日志；未压缩按字节 offset 增量，
   `*.jsonl.gz` 迟读、只读不推进 offset；日期名早于保留窗的日档不读——那是分析器的历史
   面，不是在线窗证据）；
2. `<state_dir>/observations-<carrier>-YYYY-MM-DD.jsonl`（relay 旁路价格元数据；每个 carrier
   一个文件，多 relay 进程不共写同一文件；文件名按**北京日**轮转——relay 侧 emit 时求值
   日期键，跨日另起文件，避免持续有请求的 carrier 永远落不到保留期。glob 仍是
   `observations-*.jsonl`，每个日档各自有 offset，共享本账本的幂等/半行/7 天保留语义）；
3. `<state_dir>/charge_snapshot.json`（用户显式导入的站方账单快照 → charge_event）。

硬约束（缺一条都是事故面）：
- 只读本地文件：本模块不发任何网络请求，也不启动任何探测器。
- 半行不推进 offset（保留重读）；完整行**先写事件文件、后提交 offset**——崩溃只会重读，
  由 event_id 去重兜住，不漏不重。极端窗口：事件已写、state.json 提交失败时下一轮可能重复
  写入同一 event_id（宁重复不丢），消费侧按 event_id 去重即幂等。
- dev/inode 变化（日志轮转）或文件截断 → offset 归零重读，仍按 event_id 去重。
- 事件文件 `events-YYYY-MM-DD.jsonl`（0600，追加写）按**事件自身** `occurred_at` 的 UTC
  日界分片，不是写入日：首轮回填一次灌进 7 天历史，按写入日分片会把全部事件塞进同一个
  文件（实测 42MB/55k 行），`recent()` 每轮都得整份重解析。无 `occurred_at`（或非法）
  的事件回退到写入日文件。超 7 天移系统废纸篓（禁 rm：用户红线）；没有可用 trash CLI 时
  保留文件并把错误文本记进 `errors`。本轮刚写入的日档不做判删（回填迟到事件会写进旧日期
  文件，同轮判删等于刚落盘就移走自己的证据）。
- `state.json` 除契约要求的 `offsets`/`seen_event_ids` 外，另有 `charge_fingerprints`
  （每站账单快照**内容**指纹，内容不变即短路，避免每轮重扫整天账单）与
  `charge_identity_version`（账单身份方案版本；低于 `CHARGE_IDENTITY_VERSION` 时下一轮
  自动重放快照并按内容身份对账一次）。
- 账单身份（`charge_event`）**优先站内真实 `request_id`，没有它才退回行内容摘要**；
  站方行号（A6API 控制台 `id`）永远不参与：它是「本次查询内序号」（固定窗口恒为 1..N，
  换窗口整体漂移），拿它当身份会把不同扣费折叠成同一条、又把同一笔当成新账（2026-11-15
  实测 300 条新账单全被旧序号 ID 吞掉、当日 `charge_event=0`）。反之只用内容摘要也不行：
  同一用量不同请求、仅渠道/长度微差的两笔会各算一条，而内容恰好相同的两个真实请求会被
  并成一笔。身份规则见 `_charge_identity`（req 优先 / 内容兜底）与 `_charge_event_id`
  （= 身份 + 金额标签）：`event_id` 是台账键（含金额标签，金额更正即新版本），
  `charge.identity` 是**不含金额**的折合键（更正前后相同）——消费侧按 `charge.identity`
  折叠取最大值，绝不求和。迁移期（`charge_identity_version` 落后）按内容别名只对**旧账**
  （无 `request_id` 的既有事件）去重一次，绝不折叠两个新 realid。
- 单进程锁覆盖 读源→归一→写事件→提交 offset 全程（复用 cache_hit_rate.file_lock）。
- 状态目录解析：显式 override > `MAGPIE_BILLING_STATE_DIR` > `BILLING_GUARD_STATE_DIR`
  > `~/.local/share/dotai/billing-guard`——必须与 relay 拒绝者（circuits.mjs）/
  billing_switch/station-hub 的读取点同源，否则事件写一处、电路读另一处，电路永不生效。
- 事件族不相加（契约 §8）：settled_usd 与账单请求数只来自 charge_event；路由请求数/缓存
  证据只来自 route_event；price_observation 只补价格。
"""

from __future__ import annotations

import datetime
import gzip
import hashlib
import json
import os
from pathlib import Path
import re
import shutil
import subprocess

from scripts.libs import billing_adapter as billing
from scripts.libs import cache_hit_rate

STATE_DIR = Path("~/.local/share/dotai/billing-guard").expanduser()
RETAIN_DAYS = 7
ROUTING_DIR_DEFAULT = Path("~/.config/magpie/routing").expanduser()

# 状态目录 env 覆盖（优先级顺序 = relay 拒绝者 > 卡片 hub）：
#   MAGPIE_BILLING_STATE_DIR —— circuits.mjs / a6api-router / billing_switch.STATE_DIR_ENV
#   BILLING_GUARD_STATE_DIR  —— station-hub/lib/server.mjs 的读取点
STATE_DIR_ENV_VARS = ("MAGPIE_BILLING_STATE_DIR", "BILLING_GUARD_STATE_DIR")

STATE_FILENAME = "state.json"
LOCK_FILENAME = "ledger.lock"
CHARGE_SNAPSHOT_FILENAME = "charge_snapshot.json"
BALANCE_SNAPSHOT_FILENAME = "balance_snapshot.json"
EVENTS_GLOB = "events-*.jsonl"
OBSERVATION_GLOB = "observations-*.jsonl"

# 账单身份方案版本：state 里低于它的账本会在下一轮**自动**重放一次快照，并用身份/内容别名
# 对既有事件去重（旧序号 ID 不再参与判重，也不会因换键把同一笔重复计入）。
# v3 = 身份改为「站内 request_id 优先，内容摘要兜底」（v2 只用内容摘要，会把内容相同的
# 两个真实请求折成一笔）；升级后重放一次，旧账按内容别名去重。
CHARGE_IDENTITY_VERSION = 3

# 恢复证据（计划 §4.1）：证据帧粒度与解除身份隔离所需的清洁帧数。
# 常量放在这里而不是文件末尾——`EventLedger.identity_evidence()` 的默认参数在类定义时求值。
RECOVERY_FRAME_S = 3600.0   # 证据帧粒度：与 billing_guard 的 60min 证据帧同口径
CLEAN_FRAME_MIN = 2         # 解除身份隔离所需清洁帧数（计划 §4.1：两帧才够）

_EVENTS_NAME_RE = re.compile(r"^events-(\d{4}-\d{2}-\d{2})\.jsonl$")
# 路由日档名里的日期（magpie 每日轮转命名，如 2026-11-15.jsonl.gz）
_ROUTING_DATE_RE = re.compile(r"(\d{4}-\d{2}-\d{2})")

# 删除只许走废纸篓（用户红线：禁 rm/rmdir），按优先级探测。
_TRASH_CANDIDATES = ("/usr/bin/trash", "trash-put", "trashy", "gtrash")

# event_id 兜底哈希的白名单键：只对稳定字段做摘要，字段顺序/额外噪声不影响同一行的 ID。
_ID_KEYS = (
    "time", "conv", "provider", "model", "status", "usage", "tries", "served",
    "requested", "owner_host", "t", "carrier", "station", "request_id", "upstream_id",
    "source", "prices",
)


def state_dir(override: str | Path | None = None) -> Path:
    """账本目录：显式 override > `MAGPIE_BILLING_STATE_DIR` > `BILLING_GUARD_STATE_DIR` > 默认。

    与写者/拒绝者同源是硬要求：relay `circuits.mjs::defaultBillingStateDir()`、
    `billing_switch.circuits_path()`（STATE_DIR_ENV）与 station-hub `server.mjs`
    分别读这两个 env。若账本只认默认路径，设置 env 后事件写一处、电路读另一处 → 电路永不生效。
    """
    if override is not None:
        text = str(override).strip()
        if text:
            return Path(text).expanduser()
    for name in STATE_DIR_ENV_VARS:
        value = (os.environ.get(name) or "").strip()
        if value:
            return Path(value).expanduser()
    return STATE_DIR


def _text(value: object) -> str | None:
    """去空白字符串；空串/None → None。"""
    if value is None:
        return None
    text = str(value).strip()
    return text or None


def _now_dt(now: object) -> datetime.datetime:
    """归一成 UTC datetime（接受 None/时间戳/datetime；其它类型显式 TypeError）。"""
    if now is None:
        return datetime.datetime.now(datetime.timezone.utc)
    if isinstance(now, datetime.datetime):
        if now.tzinfo is None:
            return now.replace(tzinfo=datetime.timezone.utc)
        return now.astimezone(datetime.timezone.utc)
    if isinstance(now, bool) or not isinstance(now, (int, float)):
        raise TypeError(f"now 必须是 None/时间戳/datetime，得到 {type(now).__name__}")
    return datetime.datetime.fromtimestamp(float(now), datetime.timezone.utc)


def _digest(value: object) -> str:
    """规范化 JSON 摘要（键序/噪声无关；非 JSON 类型走 str 兜底，仍是确定性输入）。"""
    canonical = json.dumps(value, ensure_ascii=False, sort_keys=True, default=str)
    return hashlib.sha256(canonical.encode("utf-8")).hexdigest()[:32]


def _line_digest(raw: dict) -> str:
    """无原生 id 的行 → 白名单规范化摘要（同一行重复出现得到同一 ID）。"""
    return _digest({key: raw[key] for key in _ID_KEYS if key in raw})


def _charge_content(packet: dict) -> dict:
    """charge_event 的稳定内容面（账单身份的唯一派生源）。

    只取「这一笔账单是什么」的字段：站、发生时刻、模型、渠道/供货商、行型、用量与失败
    类别。**不取** `charge.row_id`（A6API 控制台的 `id` 是本次查询内序号：固定窗口恒为
    1..N，换窗口整体漂移）与快照导入时刻/文件行号——它们一变就把同一笔算成新账、把不同
    两笔撞成一笔（2026-11-15 事故同源）。金额也不在这里：金额决定「第几版」，
    不决定「这是哪一笔」（见 `_charge_amount_tag`）。
    """
    usage = packet.get("usage") if isinstance(packet.get("usage"), dict) else {}
    ref = packet.get("evidence_ref") if isinstance(packet.get("evidence_ref"), dict) else {}
    return {
        "station": _text(packet.get("station_id")),
        "created_at": _text(packet.get("occurred_at")),
        "model": _text(packet.get("model")),
        "channel": packet.get("channel_id"),
        "provider": _text(packet.get("provider_id")),
        "supplier": _text(packet.get("supplier_id")),
        "row_type": ref.get("row_type"),
        "prompt": usage.get("prompt"),
        "completion": usage.get("completion"),
        "cache_read": usage.get("cache_read"),
        "cache_write": usage.get("cache_write"),
        "cache_write_1h": usage.get("cache_write_1h"),
        "debt": ref.get("debt") is True,
        "price_guard": ref.get("price_guard") is True,
        "failure": ref.get("failure") is True,
    }


def _charge_content_identity(packet: dict) -> str:
    """内容身份（**忽略** `request_id`）：无站内稳定 id 时的兜底，也是迁移期的对账别名。

    旧账（序号 ID 时代）没有 `request_id`，只能按内容面认；新行开始带 `request_id` 后
    身份换成 req 形态，两侧不再字面相等——迁移对账必须再拿本别名去比一次旧索引，
    否则旧账会按新键再写一遍（重复计实付）。
    """
    station = _text(packet.get("station_id")) or "unknown"
    return f"{station}:charge:sha256:{_digest(_charge_content(packet))}"


def _charge_identity(packet: dict) -> str:
    """站内账单身份（**不含金额**）：同一笔账单的每个金额版本共享它。

    这是消费侧的折合键——金额被更正时台账会多出一条新版本事件，按本键取最大值折叠，
    绝不求和（`billing_budget` 的同身份聚合口径同源）。

    优先序（唯一契约，别再加第二种形态）：站内真实 `request_id` → 内容摘要。
    `request_id` 是站方给的**物理请求**标识，跨导入/翻页/换查询窗口不变；内容摘要只在
    行内没有它时兜底，此时内容面逐字段相同的两笔扣费会折成同一身份（台账只入一次）。
    要区分它们只能引入导入期序号/后缀，而那种判别符在翻页重排/换窗口后指向另一笔——
    用「可能重复计一笔」换「必然错认一笔」不划算。

    反过来的错误同样致命：内容摘要对**每个字段**敏感，同一秒同用量不同请求、只是渠道
    或长度微差的两笔会各算一条；而如果拿内容摘要代替 `request_id`，两笔真正不同、内容
    恰好相同的请求会被并成一笔。真实 `request_id` 在场时它才是唯一可靠判别符。
    """
    station = _text(packet.get("station_id")) or "unknown"
    request_id = _text(packet.get("request_id"))
    if request_id:
        return f"{station}:charge:req:{request_id}"
    return _charge_content_identity(packet)


def _charge_amount_tag(packet: dict) -> str:
    """金额标签（只由 quota 派生）：金额更正 → 新标签 → 同一个身份下的新台账版本。"""
    charge = packet.get("charge") if isinstance(packet.get("charge"), dict) else {}
    return _digest({"quota": charge.get("quota")})[:8]


def _charge_event_id(packet: dict) -> str:
    """账单台账键 = 稳定身份 + 金额标签。

    身份由 `_charge_identity` 唯一决定（站内 `request_id` 优先，内容摘要兜底），本函数只
    负责加版本后缀：同一笔账单的金额被更正时必须能再落一条（台账只能追加），消费侧按
    `charge.identity` 折叠，因此新版本事件不等于第二笔账。
    """
    return f"{_charge_identity(packet)}:{_charge_amount_tag(packet)}"


def _stamp_charge_identity(packet: dict, raw: dict) -> None:
    """把身份落到账单包上：`request_id` / `charge.identity` / `event_id`（唯一真源）。

    `normalize_charge_event` 需要 event_id 参数，而身份必须由**归一后的内容**决定（旧事件
    与新行才能算出同一个内容身份），因此先在归一调用处给占位值，再由本函数覆盖；
    占位值永远走不到落盘——本函数在去重与追加之前必定执行。
    """
    request_id = _text(raw.get("request_id"))
    packet["request_id"] = request_id
    charge = packet.get("charge")
    if not isinstance(charge, dict):
        charge = packet["charge"] = {}
    charge["request_id"] = request_id
    charge["identity"] = _charge_identity(packet)
    packet["event_id"] = _charge_event_id(packet)


# 快照行里不参与内容摘要的键：`id` 是查询内序号（翻页/换窗口整体漂移），`fetched_at`
# 是采集时刻（每次抓取都不同）。其余白名单键全部参与——内容变了就该重扫，不能靠行号装没变。
_ROW_VOLATILE_KEYS = frozenset({"id", "fetched_at"})


def _row_content_digest(row: dict) -> str:
    """账单快照单行内容摘要（序号/采集时刻之外的全部白名单键）。"""
    return _digest({key: row[key] for key in row if key not in _ROW_VOLATILE_KEYS})


def _rows_fingerprint(rows: list) -> str:
    """账单快照指纹：行内容的**无序多重集**摘要（行号/导入时刻不参与）。

    旧口径是 `imported_at + 行 id 集合`：A6API 的 id 是查询内序号，翻页顺序或窗口一变
    整个集合就漂移——于是「内容没变也要重扫」，而「同序号换了内容」却看不出来。
    内容摘要两个方向都正确：不变 → 短路不重扫；变了（含金额更正）→ 重扫，
    由行级身份决定谁是新账。
    """
    counts: dict[str, int] = {}
    for row in rows:
        if not isinstance(row, dict):
            continue
        digest = _row_content_digest(row)
        counts[digest] = counts.get(digest, 0) + 1
    return f"{len(rows)}|{_digest(sorted(counts.items()))}"


def _trash_command() -> str | None:
    """可用废纸篓命令（macOS /usr/bin/trash 优先；Linux 依次 trash-put/trashy/gtrash）。"""
    for candidate in _TRASH_CANDIDATES:
        if candidate.startswith("/"):
            if Path(candidate).exists():
                return candidate
            continue
        found = shutil.which(candidate)
        if found:
            return found
    return None


def _trash_path(path: Path) -> str | None:
    """把文件移入系统废纸篓；返回错误文本或 None（成功）。禁 rm 兜底。"""
    command = _trash_command()
    if command is None:
        return "no_trash_cli"
    try:
        proc = subprocess.run(
            [command, str(path)], capture_output=True, text=True, check=False,
        )
    except OSError as exc:
        return f"{type(exc).__name__}: {exc}"
    if proc.returncode != 0:
        detail = (proc.stderr or proc.stdout or "").strip()[:200]
        return f"{Path(command).name} rc={proc.returncode}: {detail}"
    return None


_WRITE_CHUNK_BYTES = 1 << 20  # 事件文件按 1MB 分块写：首批回填可达数万条，禁整批驻留内存


def _write_all(fd: int, data: bytes) -> None:
    """os.write 不保证一次写完：循环到全部落盘，短写视作失败（禁静默丢事件）。"""
    view = memoryview(data)
    while view:
        written = os.write(fd, view)
        if written <= 0:
            raise OSError(f"事件写入未推进（已写 {len(data) - len(view)}/{len(data)} 字节）")
        view = view[written:]


def _validate_event(event: object) -> dict:
    """事件包最小契约校验（非法即 ValueError，禁把坏包写进账本）。"""
    if not isinstance(event, dict):
        raise ValueError(f"事件必须是 dict，得到 {type(event).__name__}")
    if event.get("schema_version") != billing.EVENT_SCHEMA_VERSION:
        raise ValueError(f"schema_version 必须是 {billing.EVENT_SCHEMA_VERSION}: {event.get('schema_version')!r}")
    if event.get("source") not in billing.EVENT_SOURCES:
        raise ValueError(f"未知事件源: {event.get('source')!r}（允许 {billing.EVENT_SOURCES}）")
    event_id = event.get("event_id")
    if not isinstance(event_id, str) or not event_id.strip():
        raise ValueError(f"缺 event_id: {event_id!r}")
    return event


class EventLedger:
    """被动事件账本：消费本地证据 → 统一事件包 → 按事件日期分片追加 events-*.jsonl。

    `charge_snapshot`/`balance_snapshot` 只接受路径：账单是事件源，余额不是（余额供
    runway/卡片用，不产生事件，避免把余额读数当请求/实付）。
    """

    def __init__(
        self,
        root: str | Path | None = None,
        *,
        routing_dir: str | Path | None = None,
        charge_snapshot: str | Path | None = None,
        balance_snapshot: str | Path | None = None,
        lock: bool = True,
    ) -> None:
        self.root = state_dir(root)
        self.routing_dir = (
            Path(routing_dir).expanduser() if routing_dir is not None else ROUTING_DIR_DEFAULT
        )
        self.charge_snapshot = (
            Path(charge_snapshot).expanduser()
            if charge_snapshot is not None
            else self.root / CHARGE_SNAPSHOT_FILENAME
        )
        self.balance_snapshot = (
            Path(balance_snapshot).expanduser()
            if balance_snapshot is not None
            else self.root / BALANCE_SNAPSHOT_FILENAME
        )
        self.lock = lock
        self._state_path = self.root / STATE_FILENAME
        self._lock_path = self.root / LOCK_FILENAME

    # ---- 路径 ----

    def events_path(self, now: object = None) -> Path:
        """指定日期的事件文件路径（文件名日期 = 事件 `occurred_at` 的 UTC 日期）。

        分片键是事件发生日而非写入日：`recent()` 因此能按文件名日期整份跳过窗口外旧档
        （首轮 7 天回填不再把 42MB 挤进同一个文件、每轮重解析）。
        """
        return self._events_path_for_day(_now_dt(now).date().isoformat())

    def _events_path_for_day(self, day: str) -> Path:
        return self.root / f"events-{day}.jsonl"

    # ---- 公共 API ----

    def consume(self, now: object = None) -> dict:
        """消费所有本地证据源，返回本轮的增量事件与计数（见契约 §2）。"""
        now_dt = _now_dt(now)
        if self.lock:
            self._ensure_root()
            with cache_hit_rate.file_lock(self._lock_path):
                return self._consume_locked(now_dt)
        self._ensure_root()
        return self._consume_locked(now_dt)

    def append(self, events: list[dict]) -> int:
        """外部追加事件包（按事件日期分片追加，0600）。返回写入条数。

        同时把这些 event_id 记进 `seen_event_ids`：否则同一请求随后从源文件被消费时
        会被再计一次（append 与 consume 必须是同一个去重域）。
        """
        if not events:
            return 0
        now_dt = _now_dt(None)
        if self.lock:
            self._ensure_root()
            with cache_hit_rate.file_lock(self._lock_path):
                written, _ = self._append_events(events, now_dt)
                self._remember_ids([event["event_id"] for event in events], now_dt)
                return written
        self._ensure_root()
        written, _ = self._append_events(events, now_dt)
        self._remember_ids([event["event_id"] for event in events], now_dt)
        return written

    def recent(self, since_ts: float) -> list[dict]:
        """读回 since_ts（epoch 秒）之后的事件包（卡片/守卫的只读视图）。

        事件文件按事件发生日分片，所以**文件名日期就是该档全部事件的日期**，于是
        档名日期早于 `since` 的整档跳过（这是 recent 的单文件保护：首轮 7 天回填不再
        每轮全量重解析）。跳过是无损的：档名日期 D < since.date() ⇒ 档内每个事件都
        早于 since，本来就要被逐事件过滤掉。

        反向（档名日期晚于本地时钟的当天）不倒着跳：那是数据源时钟偏移（站方
        `created_at` 领先本机）产生的档，跳过会把已发生的事件藏到本机时钟追上为止。
        文件名日期无法判定的档一律读（无法排除有效证据）。
        events 文件是追加流，读到正在写的尾行可能是半行 → 跳过（consume 才是权威路径）。
        """
        since = _now_dt(float(since_ts))
        out: list[dict] = []
        for path in self._events_paths_since(since):
            try:
                with open(path, "r", encoding="utf-8") as handle:
                    for line in handle:
                        stripped = line.strip()
                        if not stripped:
                            continue
                        try:
                            packet = json.loads(stripped)
                        except json.JSONDecodeError:
                            continue
                        if not isinstance(packet, dict):
                            continue
                        occurred = packet.get("occurred_at")
                        if not isinstance(occurred, str):
                            continue
                        try:
                            when = cache_hit_rate.parse_timestamp(occurred)
                        except ValueError:
                            continue
                        if when >= since:
                            out.append(packet)
            except FileNotFoundError:
                continue  # 与保留期清理/轮转的竞态：文件刚被移走，不是错误
        return out

    def identity_evidence(self, since_ts: float, *, aliases: dict | None = None,
                          station_id: str | None = None, model: str | None = None,
                          frame_s: float = RECOVERY_FRAME_S) -> dict:
        """账本 → (station, model) 身份证据帧（只读；判据见 `identity_evidence_frames`）。

        读面就是 `recent()`（同一保留期/日档跳过语义），所以证据窗口与守卫看到的完全同源；
        本方法既不写 state 也不改 `verdicts`——解除身份隔离的唯一实现仍归
        `billing_guard.replay_identity_evidence()`。
        """
        report = identity_evidence_frames(
            self.recent(since_ts), aliases=aliases, station_id=station_id,
            model=model, frame_s=frame_s,
        )
        report["since"] = _now_dt(float(since_ts)).isoformat()
        return report

    def _events_paths_since(self, since: datetime.datetime) -> list[Path]:
        """`recent()` 的候选日档：只跳过早于 since 当日的档（无损跳过）。

        档名日期 D < since.date() ⇒ 档内每个事件的 occurred_at 都在 D 日内 ⇒ 全都早于
        since。反向不跳（见 `recent`：那只是数据源时钟偏移，跳过会藏事件）；日期无法
        判定的档一律读——无法排除它含窗口内事件，宁可多读不可漏读。
        """
        low = since.date()
        paths: list[Path] = []
        for path in sorted(self.root.glob(EVENTS_GLOB)):
            match = _EVENTS_NAME_RE.match(path.name)
            if match is None:
                paths.append(path)
                continue
            try:
                day = datetime.date.fromisoformat(match.group(1))
            except ValueError:
                paths.append(path)
                continue
            if day >= low:
                paths.append(path)
        return paths

    # ---- 内部：消费 ----

    def _consume_locked(self, now_dt: datetime.datetime) -> dict:
        state, errors = self._load_state()
        result: dict = {
            "new": [],
            "new_events": 0,
            "skipped": 0,
            "invalid": [],
            "late_outside_window": 0,
            "charge_reconciled": 0,
            "errors": list(errors),
            "files": [],
        }
        cutoff = now_dt - datetime.timedelta(days=RETAIN_DAYS)
        seen: dict[str, str] = state["seen_event_ids"]
        packets: list[dict] = []
        batch_ids: set[str] = set()
        # 身份方案迁移闸（仅在 _consume_charge_snapshot 里被设置）：index = 既有事件的内容
        # 身份 → 已入账金额集合；None + active=True = 索引建不起来 → 本轮不重放快照。
        migration: dict = {"active": False, "index": None}

        def ingest_obj(
            label: str,
            lineno: int,
            raw: object,
            *,
            station_id: str | None = None,
            extra_ref: dict | None = None,
        ) -> None:
            if not isinstance(raw, dict):
                result["invalid"].append(
                    {"file": label, "line": lineno, "reason": "non_object_line"}
                )
                return
            family = billing.event_source_of(raw)
            if family is None:
                result["skipped"] += 1
                return
            if family == "charge_event" and station_id is None:
                # 账单行只从快照入口消费：没有 station 归属的行不能计实付
                result["skipped"] += 1
                return
            try:
                if family == "route_event":
                    packet = billing.normalize_route_event(
                        raw, event_id=self._event_id(family, raw, station_id)
                    )
                elif family == "charge_event":
                    # 身份由归一后的内容决定（见 _stamp_charge_identity）：先给占位值，
                    # 落盘前必被覆盖。位置序号不再参与任何身份。
                    packet = billing.normalize_charge_event(
                        raw, station_id=str(station_id), event_id=""
                    )
                    if packet is not None:
                        _stamp_charge_identity(packet, raw)
                else:
                    packet = billing.normalize_price_observation(
                        raw, event_id=self._event_id(family, raw, station_id)
                    )
            except billing.EventInvalid as exc:
                result["invalid"].append(
                    {"file": label, "line": lineno, "reason": exc.reason}
                )
                return
            if packet is None:
                result["skipped"] += 1
                return
            if migration["active"] and family == "charge_event":
                index = migration["index"] if isinstance(migration["index"], dict) else {}
                charge = packet.get("charge") or {}
                quota = charge.get("quota")
                exact = index.get("exact") or {}
                legacy = index.get("legacy") or {}
                known = exact.get(charge.get("identity"))
                if (known is None or quota not in known) and _text(packet.get("request_id")):
                    # 旧账（无 `request_id` 时代）只能按内容别名认：新行有了 request_id 后
                    # 身份换成 req 形态，必须再比一次别名，否则同一笔会按新键重复入账。
                    # 别名只对**旧账**生效——两个新 realid 内容相同也绝不在这里折叠。
                    known = legacy.get(_charge_content_identity(packet))
                if known is not None and quota in known:
                    # 迁移期已入账的同一笔：换键后绝不重复计入
                    result["charge_reconciled"] += 1
                    return
            if packet["event_id"] in seen or packet["event_id"] in batch_ids:
                result["skipped"] += 1
                return
            ref = dict(packet.get("evidence_ref") or {})
            ref.update({"file": label, "line": lineno})
            if extra_ref:
                ref.update({key: value for key, value in extra_ref.items() if value is not None})
            packet["evidence_ref"] = ref
            occurred_at = packet.get("occurred_at")
            occurred_dt = None
            if isinstance(occurred_at, str):
                try:
                    occurred_dt = cache_hit_rate.parse_timestamp(occurred_at)
                except ValueError:
                    result["invalid"].append(
                        {"file": label, "line": lineno, "reason": "invalid_occurred_at"}
                    )
            if occurred_dt is not None and occurred_dt < cutoff:
                # 迟到旧时间事件照样入库（新 ID），但要计数外显：它不在在线窗口里
                result["late_outside_window"] += 1
            batch_ids.add(packet["event_id"])
            packets.append(packet)

        for path in self._routing_paths(now_dt):
            self._ingest_file(path, state, result, ingest_obj)
        for path in sorted(self.root.glob(OBSERVATION_GLOB)):
            self._ingest_file(path, state, result, ingest_obj)
        self._consume_charge_snapshot(state, result, ingest_obj, now_dt, migration)

        written_days: list[str] = []
        if packets:
            result["new_events"], written_days = self._append_events(packets, now_dt)
        for event_id in batch_ids:
            seen[event_id] = now_dt.isoformat()
        state["seen_event_ids"] = self._prune_seen(seen, cutoff)
        result["errors"].extend(self._prune_files(state, now_dt, keep_days=written_days))
        self._write_state(state)
        result["new"] = packets
        return result

    def _routing_paths(self, now_dt: datetime.datetime) -> list[Path]:
        """routing 目录下窗口内的日志文件（按日期名排序；目录缺失=无证据）。

        日期名超出 RETAIN_DAYS 的归档不读：路由目录里躺着数月 gz 日档，首轮全量灌进
        本账本会把整月历史写成事件（并对每条记 late_outside_window）——那是分析器的
        历史面，不是在线窗证据。窗口内文件里的迟到事件仍照常入库并计数。
        """
        routing_dir = self.routing_dir
        if routing_dir.is_file():
            return [routing_dir]
        if not routing_dir.is_dir():
            return []
        day_cutoff = now_dt.date() - datetime.timedelta(days=RETAIN_DAYS)
        paths: list[Path] = []
        for path in routing_dir.iterdir():
            if not path.is_file():
                continue
            if not (path.name.endswith(".jsonl") or path.name.endswith(".jsonl.gz")):
                continue
            match = _ROUTING_DATE_RE.search(path.name)
            if match:
                try:
                    day = datetime.date.fromisoformat(match.group(1))
                except ValueError:
                    day = None
                if day is not None and day < day_cutoff:
                    continue
            paths.append(path)
        return sorted(paths, key=lambda path: path.name)

    def _ingest_file(self, path: Path, state: dict, result: dict, ingest_obj) -> None:
        """读一个本地源文件的新增完整行并归一（半行不推进 offset）。"""
        key = str(path.resolve())
        try:
            if path.name.endswith(".gz"):
                lines, record, changed, error = self._iter_gz_lines(path, key, state["offsets"])
            else:
                lines, record, changed, error = self._iter_new_lines(path, key, state["offsets"])
        except OSError as exc:
            # 单文件不可读不阻断其它源（错误外显，禁静默跳过）
            result["errors"].append(f"read_failed: {path}: {type(exc).__name__}: {exc}")
            return
        if error:
            result["errors"].append(f"read_failed: {path}: {error}")
        if changed and record is not None:
            state["offsets"][key] = record
        if not lines:
            return
        result["files"].append(str(path))
        for lineno, text in lines:
            raw, ok = cache_hit_rate.parse_raw_line(text)
            if not ok:
                result["invalid"].append(
                    {"file": str(path), "line": lineno, "reason": "malformed_json"}
                )
                continue
            if raw is None:
                continue  # 空行
            ingest_obj(str(path), lineno, raw)

    def _iter_new_lines(
        self, path: Path, key: str, offsets: dict
    ) -> tuple[list[tuple[int, str]], dict | None, bool, str | None]:
        """未压缩 jsonl 增量行：(行, 新 offset 记录, 是否有新数据, 读取错误)。"""
        stat = path.stat()
        record = dict(offsets.get(key) or {})
        offset = int(record.get("offset") or 0)
        consumed_lines = int(record.get("lines") or 0)
        rotated = (
            record.get("dev") is not None
            and (record.get("dev"), record.get("inode")) != (stat.st_dev, stat.st_ino)
        )
        if rotated or stat.st_size < offset:
            # 轮转/截断：归零重读，靠 event_id 去重（宁重读，不漏读）
            offset, consumed_lines = 0, 0
        current = {
            "dev": stat.st_dev,
            "inode": stat.st_ino,
            "offset": offset,
            "lines": consumed_lines,
        }
        if (
            not rotated
            and record.get("dev") == stat.st_dev
            and record.get("inode") == stat.st_ino
            and stat.st_size == offset
        ):
            return [], current, False, None
        with open(path, "rb") as handle:
            handle.seek(offset)
            chunk = handle.read()
        if not chunk:
            return [], current, False, None
        last_newline = chunk.rfind(b"\n")
        if last_newline == -1:
            # 只有半行：不推进（下次补齐后从同一 offset 重读）
            return [], current, False, None
        text = chunk[: last_newline + 1].decode("utf-8", errors="replace")
        lines: list[tuple[int, str]] = []
        lineno = consumed_lines
        for raw_line in text.splitlines():
            lineno += 1
            lines.append((lineno, raw_line))
        new_record = {
            "dev": stat.st_dev,
            "inode": stat.st_ino,
            "offset": offset + last_newline + 1,
            "lines": lineno,
        }
        return lines, new_record, True, None

    def _iter_gz_lines(
        self, path: Path, key: str, offsets: dict
    ) -> tuple[list[tuple[int, str]], dict | None, bool, str | None]:
        """`.jsonl.gz` 迟读：只读不推进 offset，用 size:mtime_ns 指纹短路重复读取。"""
        stat = path.stat()
        fingerprint = f"{stat.st_size}:{stat.st_mtime_ns}"
        record = dict(offsets.get(key) or {})
        current = {
            "dev": stat.st_dev,
            "inode": stat.st_ino,
            "offset": int(record.get("offset") or 0),
            "lines": int(record.get("lines") or 0),
            "gz_fingerprint": fingerprint,
        }
        if record.get("gz_fingerprint") == fingerprint:
            return [], current, False, None
        lines: list[tuple[int, str]] = []
        try:
            with gzip.open(path, "rt", encoding="utf-8", errors="replace") as handle:
                for lineno, line in enumerate(handle, start=1):
                    lines.append((lineno, line))
        except (OSError, EOFError) as exc:
            # 压缩包损坏：外显错误且不记指纹（下轮会再试，不静默当成「已读完」）
            return [], None, False, f"{type(exc).__name__}: {exc}"
        new_record = {
            "dev": stat.st_dev,
            "inode": stat.st_ino,
            "offset": 0,  # gz 只读不推进
            "lines": len(lines),
            "gz_fingerprint": fingerprint,
        }
        return lines, new_record, True, None

    def _consume_charge_snapshot(
        self,
        state: dict,
        result: dict,
        ingest_obj,
        now_dt: datetime.datetime,
        migration: dict,
    ) -> None:
        """账单快照 → charge_event（每站内容指纹不变则短路；行级身份兜住重复导入）。

        身份方案升级（`state["charge_identity_version"]` 落后）时本方法做一次**自动**
        本地对账：先把保留期内既有 charge_event 的内容身份读成索引，再重放全部站的快照。
        已在索引里的同一笔（同身份同金额）不重复入账，只有真正的新行/金额更正才追加——
        旧序号 ID 不会被「换键」变成第二笔账。索引读不出来就整轮放弃重放（错误外显，
        下一轮重试），宁可晚一轮也不重复计实付。
        """
        path = self.charge_snapshot
        if not path.exists():
            return
        try:
            snapshot = json.loads(path.read_text(encoding="utf-8"))
        except (OSError, json.JSONDecodeError) as exc:
            result["errors"].append(f"charge_snapshot_invalid: {type(exc).__name__}: {exc}")
            return
        if not isinstance(snapshot, dict):
            result["errors"].append("charge_snapshot_invalid: 顶层不是对象")
            return
        if snapshot.get("schema_version") != billing.EVENT_SCHEMA_VERSION:
            result["errors"].append(
                f"charge_snapshot_invalid: schema_version={snapshot.get('schema_version')!r}"
            )
            return
        stations = snapshot.get("stations")
        if not isinstance(stations, dict):
            result["errors"].append("charge_snapshot_invalid: 缺 stations 字典")
            return
        pending = state.get("charge_identity_version") != CHARGE_IDENTITY_VERSION
        if pending:
            index = self._recorded_charge_index(
                now_dt - datetime.timedelta(days=RETAIN_DAYS)
            )
            if index is None:
                result["errors"].append(
                    "charge_identity_migration_blocked: 既有事件档读失败，本轮不重放账单快照"
                )
                return
            migration["active"] = True
            migration["index"] = index
        for station_id, entry in sorted(stations.items()):
            if not isinstance(entry, dict):
                result["errors"].append(f"charge_snapshot_invalid: station {station_id} 非对象")
                continue
            rows = entry.get("rows")
            if rows is None:
                continue
            if not isinstance(rows, list):
                result["errors"].append(f"charge_snapshot_invalid: station {station_id} rows 非列表")
                continue
            fingerprint = _rows_fingerprint(rows)
            if not pending and state["charge_fingerprints"].get(str(station_id)) == fingerprint:
                continue
            label = f"{path}#{station_id}"
            result["files"].append(label)
            extra_ref = {
                "station": str(station_id),
                "snapshot_source": _text(entry.get("source")),
                "imported_at": _text(entry.get("imported_at")),
            }
            for lineno, row in enumerate(rows, start=1):
                ingest_obj(
                    label, lineno, row,
                    station_id=str(station_id), extra_ref=extra_ref,
                )
            state["charge_fingerprints"][str(station_id)] = fingerprint
        if pending:
            state["charge_identity_version"] = CHARGE_IDENTITY_VERSION
            migration["active"] = False
            migration["index"] = None

    def _recorded_charge_index(self, cutoff: datetime.datetime) -> dict | None:
        """既有 `charge_event` → `{exact: {身份: {已入账金额}}, legacy: {内容别名: {...}}}`。

        `exact` 收全部既有事件（新身份形态）；`legacy` **只收没有 `request_id` 的旧账**——
        那是迁移期唯一允许按内容别名对账的对象。两个新 realid 内容相同也不许在这里折叠：
        它们各自的 `exact` 键不同，别名字典里根本没有它们。

        只读本地事件档（保留期内，按行首 substring 预筛 `charge_event`，不解析 5 万条
        路由事件）。读失败返回 None：调用方必须放弃本轮账单重放——把旧账按新键再写一遍
        就是重复计实付。
        """
        exact: dict[str, set] = {}
        legacy: dict[str, set] = {}
        for path in self._events_paths_since(cutoff):
            try:
                with open(path, "r", encoding="utf-8") as handle:
                    for line in handle:
                        if "charge_event" not in line:
                            continue
                        try:
                            packet = json.loads(line)
                        except json.JSONDecodeError:
                            continue
                        if not isinstance(packet, dict) or packet.get("source") != "charge_event":
                            continue
                        charge = packet.get("charge")
                        quota = charge.get("quota") if isinstance(charge, dict) else None
                        identity = charge.get("identity") if isinstance(charge, dict) else None
                        # 旧账没有 charge.identity 字段：按内容重算（同一函数，绝不猜）
                        exact.setdefault(identity or _charge_identity(packet), set()).add(quota)
                        if not _text(packet.get("request_id")):
                            legacy.setdefault(_charge_content_identity(packet), set()).add(quota)
            except FileNotFoundError:
                continue
            except OSError:
                return None
        return {"exact": exact, "legacy": legacy}

    # ---- 内部：事件文件与状态 ----

    def _append_events(
        self, events: list[dict], now_dt: datetime.datetime
    ) -> tuple[int, list[str]]:
        """按事件自身日期分片追加写（先事件、后 offset：崩溃只重读不丢）。

        返回 (写入条数, 本轮写过的日期)：后者交给 `_prune_files` 排除——10 天前的迟到
        事件会写进 10 天前的日档，同轮按文件名判删会把刚落盘的证据立刻移走。
        """
        self._ensure_root()
        clean = [_validate_event(event) for event in events]  # 先全量校验，避免半批写入
        groups: dict[str, list[dict]] = {}
        for event in clean:
            groups.setdefault(self._event_day(event, now_dt), []).append(event)
        for day in sorted(groups):
            self._append_day_file(day, groups[day])
        return len(clean), sorted(groups)

    def _event_day(self, event: dict, now_dt: datetime.datetime) -> str:
        """事件所属日期：自身 `occurred_at` 的 UTC 日界；缺失/非法回退写入日。"""
        occurred = event.get("occurred_at")
        if isinstance(occurred, str) and occurred.strip():
            try:
                return cache_hit_rate.parse_timestamp(occurred).date().isoformat()
            except ValueError:
                pass
        return now_dt.date().isoformat()

    @staticmethod
    def _repair_tail(path) -> bool:
        """裁掉上一轮短写留下的半行（无换行结尾）：返回是否修复。

        O_APPEND 直接追加会把完整 JSON 拼到半条后面形成非法整行，而状态仍会把它标成
        已消费 → 账本永久少一条（复核 P1）。半行是**未完成写**，截断丢弃是唯一正确语义。
        """
        try:
            size = path.stat().st_size
        except OSError:
            return False
        if size <= 0:
            return False
        with open(path, "rb") as fh:
            fh.seek(-1, os.SEEK_END)
            if fh.read(1) == b"\n":
                return False
            # 找最后一个换行（分块回扫，避免整档读入内存）
            chunk = 65536
            pos = size
            keep = 0
            while pos > 0:
                step = min(chunk, pos)
                pos -= step
                fh.seek(pos)
                data = fh.read(step)
                idx = data.rfind(b"\n")
                if idx >= 0:
                    keep = pos + idx + 1
                    break
        try:
            os.truncate(path, keep)
        except OSError:
            return False
        return True

    def _append_day_file(self, day: str, batch: list[dict]) -> None:
        """追加写一份日档（0600；分块写，禁整批驻留内存）。"""
        path = self._events_path_for_day(day)
        if self._repair_tail(path):
            self._tail_repairs = int(getattr(self, "_tail_repairs", 0)) + 1
        fd = os.open(path, os.O_WRONLY | os.O_CREAT | os.O_APPEND, 0o600)
        try:
            os.fchmod(fd, 0o600)  # umask 可能放宽，显式收紧到 0600
            buffer = bytearray()
            for event in batch:
                buffer += (
                    json.dumps(event, ensure_ascii=False, sort_keys=True) + "\n"
                ).encode("utf-8")
                if len(buffer) >= _WRITE_CHUNK_BYTES:
                    _write_all(fd, bytes(buffer))
                    buffer.clear()
            if buffer:
                _write_all(fd, bytes(buffer))
        finally:
            os.close(fd)

    def _remember_ids(self, event_ids: list[str], now_dt: datetime.datetime) -> None:
        """把外部 append 的 event_id 记进去重域（与 consume 同一个 seen 表）。"""
        state, errors = self._load_state()
        seen = state["seen_event_ids"]
        for event_id in event_ids:
            seen[event_id] = now_dt.isoformat()
        state["seen_event_ids"] = self._prune_seen(
            seen, now_dt - datetime.timedelta(days=RETAIN_DAYS)
        )
        if errors:
            # 状态损坏/异组件时本次仍要记 ID（事件已落盘）：错误搭车到下一轮 consume 外显，
            # 不能因为 append 吞掉 finding
            state["carry_errors"] = list(errors)
        self._write_state(state)

    def _load_state(self) -> tuple[dict, list[str]]:
        """读 state.json；损坏时显式记 error（去重/offset 会从头重建，不静默）。"""
        state: dict = {
            "schema_version": billing.EVENT_SCHEMA_VERSION,
            "offsets": {},
            "seen_event_ids": {},
            "charge_fingerprints": {},
            "charge_identity_version": 0,
        }
        if not self._state_path.exists():
            return state, []
        raw = cache_hit_rate.load_json_safe(self._state_path)
        if not isinstance(raw, dict) or not raw:
            return state, [f"state_corrupt: {self._state_path}（offset/去重从头重建）"]
        carried = raw.get("carry_errors")
        carried_errors = [str(item) for item in carried] if isinstance(carried, list) else []
        if "offsets" not in raw and "seen_event_ids" not in raw:
            # 同目录可能残留别的组件的 state（如旧 runner 游标）：不静默覆盖，外显一次
            return state, carried_errors + [
                f"state_foreign: {self._state_path} 非本账本状态（原有键 "
                f"{sorted(raw)[:8]}，将被账本状态覆盖）"
            ]
        offsets = raw.get("offsets")
        if isinstance(offsets, dict):
            state["offsets"] = {
                str(key): value for key, value in offsets.items() if isinstance(value, dict)
            }
        seen = raw.get("seen_event_ids")
        if isinstance(seen, dict):
            state["seen_event_ids"] = {str(key): str(value) for key, value in seen.items()}
        fingerprints = raw.get("charge_fingerprints")
        if isinstance(fingerprints, dict):
            state["charge_fingerprints"] = {
                str(key): str(value) for key, value in fingerprints.items()
            }
        version = raw.get("charge_identity_version")
        if isinstance(version, int) and not isinstance(version, bool):
            state["charge_identity_version"] = version
        return state, carried_errors

    def _write_state(self, state: dict) -> None:
        cache_hit_rate.atomic_write_json(self._state_path, state)

    def _prune_seen(self, seen: dict, cutoff: datetime.datetime) -> dict:
        """seen_event_ids 只保留 7 天（无法定日期的记录保留：丢了会重复入账）。"""
        kept: dict[str, str] = {}
        for event_id, stamp in seen.items():
            try:
                when = cache_hit_rate.parse_timestamp(stamp)
            except ValueError:
                kept[event_id] = stamp
                continue
            if when >= cutoff:
                kept[event_id] = stamp
        return kept

    def _prune_files(
        self,
        state: dict,
        now_dt: datetime.datetime,
        *,
        keep_days: list[str] | tuple[str, ...] = (),
    ) -> list[str]:
        """超期事件文件/观察文件移废纸篓；trash 不可用则保留并报错（禁 rm）。

        `keep_days` = 本轮刚写入的日档，不做判删：回填的迟到事件会写进旧日期文件，
        同轮按文件名判删等于刚落盘就移走自己的证据（下一轮起按普通保留期处理）。
        """
        errors: list[str] = []
        protected = set(keep_days)
        day_cutoff = now_dt.date() - datetime.timedelta(days=RETAIN_DAYS)
        for path in sorted(self.root.glob(EVENTS_GLOB)):
            match = _EVENTS_NAME_RE.match(path.name)
            if not match:
                continue
            try:
                day = datetime.date.fromisoformat(match.group(1))
            except ValueError:
                continue
            if day >= day_cutoff or match.group(1) in protected:
                continue
            error = _trash_path(path)
            if error:
                errors.append(f"prune_events_failed: {path.name}: {error}")
        cutoff_ts = (now_dt - datetime.timedelta(days=RETAIN_DAYS)).timestamp()
        # 观察文件按北京日轮转（observations-<carrier>-YYYY-MM-DD.jsonl），判删用 mtime 而不是
        # 文件名日期：**只删「mtime 超 7 天且已消费完」的日档**。还有未消费尾巴（size > offset）
        # 的日档是活流，删了会丢未读证据——保留到下一轮再判。
        for path in sorted(self.root.glob(OBSERVATION_GLOB)):
            try:
                stat = path.stat()
            except OSError as exc:
                errors.append(f"prune_observations_stat_failed: {path.name}: {exc}")
                continue
            if stat.st_mtime >= cutoff_ts:
                continue
            key = str(path.resolve())
            record = state["offsets"].get(key)
            consumed = int(record.get("offset") or 0) if isinstance(record, dict) else 0
            if stat.st_size > consumed:
                continue  # 还有未消费尾巴 = 活流，删了会丢未读证据
            error = _trash_path(path)
            if error:
                errors.append(f"prune_observations_failed: {path.name}: {error}")
            else:
                state["offsets"].pop(key, None)
        return errors

    def _ensure_root(self) -> None:
        self.root.mkdir(parents=True, exist_ok=True)
        try:
            os.chmod(self.root, 0o700)
        except OSError:
            # 目录权限是加固项，不是功能前提：非属主目录（共享 tmp）时 chmod 会失败
            pass

    @staticmethod
    def _event_id(family: str, raw: dict, station_id: str | None) -> str:
        """非账单族的源身份（routing 原生 id / 价格观察白名单摘要兜底）。

        账单族**不在这里**分配身份：`charge_event` 的身份必须由归一后的行内容决定
        （位置序号 `id` 是面板查询内序号，跨导入会指向不同账单——2026-11-15 实测 300 条
        新账单全被旧序号 ID 吞掉），见 `_stamp_charge_identity`。
        """
        if family == "charge_event":
            raise ValueError("charge_event 身份由行内容决定，见 _stamp_charge_identity")
        if family == "route_event":
            owner = _text(raw.get("owner_host")) or "local"
            native = raw.get("id", raw.get("seq"))
            if native is not None and str(native).strip():
                return f"{owner}:route:{native}"
            return f"{owner}:route:sha256:{_line_digest(raw)}"
        carrier = (
            _text(raw.get("carrier"))
            or _text(raw.get("station"))
            or _text(raw.get("provider"))
            or "unknown"
        )
        request_id = _text(raw.get("request_id"))
        source = _text(raw.get("source")) or "unknown"
        if request_id:
            # 同一请求可能同时有 configured/response 两条价格观察 → 用 source 区分
            return f"{carrier}:price:{request_id}:{source}"
        return f"{carrier}:price:sha256:{_line_digest(raw)}"


# ---------------------------------------------------------------- 恢复证据（计划 §4.1）
#
# 边界（越界即两套判据）：
# - 本段只做**只读事件层证据**：从账本里的真实 `route_event` 按 60min 帧重算
#   (station, model) 的身份证据，回答「按当前**已登记**别名表，有多少个清洁证据帧」。
#   它不改 `verdicts`、不写任何 state 文件、不发任何探测请求。
# - 解除身份隔离的唯一实现仍是 `billing_guard.replay_identity_evidence()`（裁决态与写回
#   都在那里，runner 在 a6api_billing_guard.py 接线）。本段只给「证据够不够」的答案，
#   由它自己决定是否解除——单帧清洁、空窗、未登记 served 一律不得被读成「可以解封」。
# - 别名等价判据复用 `billing_guard.passive_identity()` 同一实现（函数内懒导入，避免
#   模块级循环依赖）：未登记前缀/日期绝不剥；未登记 `served` 只算 finding，永不累计
#   mismatch、也永不当清洁证据。
# - 帧的清洁口径与 guard 一致：`route_reqs>0 ∧ served_mismatch==0`，且本帧**没有**未登记
#   served（未登记 = 不可判定，既不能证等价也不能当证据）。
# - 帧粒度 `RECOVERY_FRAME_S` 与清洁帧门槛 `CLEAN_FRAME_MIN` 定义在模块头部（类默认参数
#   需要它们在类定义前已存在）。


def _token(value: object) -> str | None:
    """身份/结论字段归一（大小写与空白不敏感）；缺失 → None（未知不等于匹配）。"""
    if value is None:
        return None
    text = str(value).strip().lower()
    return text or None


def _identity_verdict(event: dict, *, aliases, station_id) -> dict:
    """别名等价判据 → `billing_guard.passive_identity`（单一真源，函数内懒导入）。"""
    from scripts.libs import billing_guard

    return billing_guard.passive_identity(event, aliases=aliases, station_id=station_id)


def identity_evidence_frames(
    events,
    *,
    aliases: dict | None = None,
    station_id: str | None = None,
    model: str | None = None,
    frame_s: float = RECOVERY_FRAME_S,
) -> dict:
    """账本 route_event → 身份证据帧（只读；计划 §4.1 的「两帧清洁证据」）。

    `aliases` 与生产面同形（`billing_guard.aliases_from_fallback()` 的产物）：扁平
    `{model: [wire,…]}` 或按站 `{station_id: {model: [wire,…]}}`。**只认显式登记的 wire**：
    `cb/deepseek-v4.1-flash` 这类多段名要算等价，必须先在回退表 `stations.<sid>.aliases`
    里登记；未登记前缀/日期不剥、不猜（不登记就只出 finding，永不计 mismatch）。

    作用域是 **(station, model)**：`station_id` 同时认事件的 `station_id` 与 `provider_id`
    （块名与站 uid 常只差大小写），`model` 认事件 model / requested / served 以及该
    requested 名下**已登记**的别名——即同一身份组内的任一写法都算这次身份的证据；别的模型、
    别的站的事件一律不计（`filtered` 外显）。

    帧口径：`frame = floor(ts/frame_s)*frame_s`；`clean = route_reqs>0 ∧ served_mismatch==0
    ∧ unregistered==0`。返回 `clean_frame_count`（**不同**帧数，不是事件数）——
    同一帧里塞十次成功也只有一帧，空 tick 不产生帧，只有别名迁移本身也不产生帧。

    `observed_wires` / `unregistered_wires` 是 wire 级证据（served → 次数）：
    前者回答「登记的这个别名到底有没有真实流量背书」，后者回答「还有哪些未登记写法只是
    finding」。两者都不参与 tally 之外的推断。
    """
    span = float(frame_s)
    if not span >= 1.0:
        raise ValueError(f"frame_s 必须 ≥1 秒，得到 {frame_s!r}")
    step = int(span)
    want_station = _token(station_id)
    want_model = _token(model)
    buckets: dict[int, dict] = {}
    observed: dict[str, int] = {}
    unregistered: dict[str, int] = {}
    route_reqs = 0
    mismatch_total = 0
    filtered = 0
    skipped = 0
    for event in events or ():
        if not isinstance(event, dict) or event.get("source") != "route_event":
            skipped += 1
            continue
        occurred = event.get("occurred_at")
        if not isinstance(occurred, str):
            skipped += 1
            continue
        try:
            ts = cache_hit_rate.parse_timestamp(occurred).timestamp()
        except ValueError:
            skipped += 1
            continue
        if want_station is not None:
            idents = {_token(event.get("station_id")), _token(event.get("provider_id"))}
            if want_station not in idents:
                filtered += 1
                continue
        ident = _identity_verdict(event, aliases=aliases, station_id=station_id)
        if want_model is not None:
            names = {_token(event.get("model")), _token(ident.get("requested")),
                     _token(ident.get("served"))}
            names.discard(None)
            names |= {_token(alias) for alias in ident.get("aliases") or ()}
            if want_model not in names:
                filtered += 1
                continue
        frame = int(ts // span) * step
        bucket = buckets.get(frame)
        if bucket is None:
            bucket = buckets[frame] = {
                "frame": frame, "route_reqs": 0, "served_mismatch": 0,
                "unregistered": 0, "outcomes": {}, "wires": set(),
            }
        bucket["route_reqs"] += 1
        route_reqs += 1
        served = _token(ident.get("served"))
        if served is not None:
            bucket["wires"].add(served)
            observed[served] = observed.get(served, 0) + 1
        if ident.get("unregistered"):
            bucket["unregistered"] += 1
            if served is not None:
                unregistered[served] = unregistered.get(served, 0) + 1
        mismatched = int(ident.get("mismatch_count") or 0)
        bucket["served_mismatch"] += mismatched
        mismatch_total += mismatched
        outcome = _token((event.get("route") or {}).get("outcome_class")) or "unknown"
        bucket["outcomes"][outcome] = bucket["outcomes"].get(outcome, 0) + 1
    frames: list[dict] = []
    clean_frames: list[int] = []
    for frame in sorted(buckets):
        bucket = buckets[frame]
        clean = (bucket["route_reqs"] > 0 and bucket["served_mismatch"] == 0
                 and bucket["unregistered"] == 0)
        if clean:
            clean_frames.append(frame)
        frames.append({
            "frame": frame,
            "frame_at": datetime.datetime.fromtimestamp(
                frame, datetime.timezone.utc).isoformat(),
            "route_reqs": bucket["route_reqs"],
            "served_mismatch": bucket["served_mismatch"],
            "unregistered": bucket["unregistered"],
            "outcomes": dict(sorted(bucket["outcomes"].items())),
            "wires": sorted(bucket["wires"]),
            "clean": clean,
        })
    return {
        "station_id": station_id,
        "model": model,
        "frame_s": span,
        "frames": frames,
        "clean_frames": clean_frames,
        "clean_frame_count": len(clean_frames),
        "route_reqs": route_reqs,
        "served_mismatch": mismatch_total,
        "observed_wires": dict(sorted(observed.items())),
        "unregistered_wires": dict(sorted(unregistered.items())),
        "filtered": filtered,
        "skipped": skipped,
    }


def alias_admission(report: dict, *, min_clean_frames: int = CLEAN_FRAME_MIN,
                    blockers=None) -> dict:
    """身份证据报告 → 够不够格解除身份隔离（纯判据；**不**改任何状态）。

    与 `billing_guard.replay_identity_evidence()` 的解除条件同口径（计划 §4.1）：
    ①重算 mismatch=0 ∧ ②没有残留不符（帧级 mismatch 全 0）∧ ③当前阻断理由是身份类
    （由调用方的 `blockers` 外显：价格/资金/额度类阻断永不由身份证据解除，本层不猜归属）
    ∧ ④已累计 `min_clean_frames` 个**不同**清洁帧。
    任一条不满足 → `eligible=False` + 稳定 reason 键；`reasons` 只做外显与测试锚点，
    调用方不得据此自行清隔离（那是 `replay_identity_evidence` 的权限）。
    """
    need = max(int(min_clean_frames or 1), 1)
    clean = int(report.get("clean_frame_count") or 0)
    mismatch = int(report.get("served_mismatch") or 0)
    route_reqs = int(report.get("route_reqs") or 0)
    active = [str(item).strip() for item in (blockers or ()) if str(item).strip()]
    reasons: list[str] = []
    if route_reqs <= 0:
        reasons.append("no_route_evidence")
    if mismatch > 0:
        reasons.append("served_mismatch_residual")
    if clean < need:
        reasons.append("clean_frames_insufficient")
    if active:
        reasons.append("active_findings")
    return {
        "eligible": not reasons,
        "reasons": reasons,
        "clean_frame_count": clean,
        "required_clean_frames": need,
        "served_mismatch": mismatch,
        "route_reqs": route_reqs,
        "unregistered_wires": sorted(report.get("unregistered_wires") or {}),
        "blockers": active,
        "evidence_ref": "ledger:identity:{0}:{1}".format(
            _token(report.get("station_id")) or "*", _token(report.get("model")) or "*"),
    }
