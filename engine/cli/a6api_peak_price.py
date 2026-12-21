#!/usr/bin/env python3
"""a6api_peak_price — A6API 渠道「峰谷挂牌价」画像（console 账本只读聚合，零探针）。

背景（2026-11-18 实测）：同一渠道的挂牌输入价随小时翻倍——deepseek #7076
12h 7400µ → 14h 14800µ、#6932 7500µ → 13500µ，而 #3853/#7085 全天 7000µ 平价。
平台 `sort=price_asc` 只看**基础价**，峰时会把流量灌进翻倍渠道；route_pin 的
`effective_cost` 排序同样只吃快照的单一挂牌价。本模块把「哪一小时贵几倍」变成
可复用的画像供诊断（2026-11-27：route_pin 峰谷开关已删除，价格判定恒用当前实际
挂牌价，画像仅作数据产物/诊断，不再乘入判定）。

数据源 = console 账面 **type=2（扣费/用量行）** 的
`other.marketplace_price_input_micros`（请求当时的挂牌价，micros/USD per 1M）。
不用扣费 blended：后者被缓存折扣与 cache-write 溢价搅浑，看不出渠道峰时倍率
（同一判断见 a6api_spend_watch.peak_window_prices）。

聚合口径：
  (model, channel, hour_of_day[Asia/Shanghai]) → {reqs, median_input_micros}
  每渠道 base_micros = 该渠道各小时中位价的**最小值**
  multiplier(hour)   = 该小时中位价 / base_micros（无数据 = 1.0，永不低于 1.0）
小时键是「一天中的第几小时」而不是日期：账本按天累积，跨天同小时合并才有样本量
（窗口由 --days 界定，默认 3 天）。阈值/驻留时间等策略参数一概不在这里发明。

取数口径（2026-11-18 提速）：默认只采样**我们的模型**（profiles/omp/models.yml 里
provider `A6API` 的登记名单，经 scripts/libs/a6api_scope.py 读取），逐模型用服务端
`model_name` 过滤翻页，单模型上限 --model-max-pages（默认 10 页 = 1000 行）。
多模型并发抓取走 `a6api_scope.fetch_model_rows_many`：并发数 --fetch-workers
（默认取范围库的 DEFAULT_FETCH_WORKERS，缺失退 4；1 = 串行）；单请求 3–5s 且
互相独立，串行 27 个请求 158s → 4 并发 ~40s。
旧的全天全模型翻页（实测 1 天窗口 174–266s，且会撞全局行数封顶）退到
--all-models，仅供人工审计。任一模型撞上单模型页数上限 → 该模型条目标
`sampled: true` + 顶层 `notes` 写明，绝不静默出「看起来平价」的残缺画像。

输出契约（peak-profiles.json，JSON）：
  {"schema_version":1,"generated_at":iso,"base":"https://cf.a6api.net","days":N,
   "models":{"<model>":{"channels":{"<channel>":{"base_micros":int,
      "hours":{"<HH>":{"reqs":int,"input_micros":int,"multiplier":float}}}}}},
   "notes":[str]}
`notes` 恒在（无采样缺口 = []）；模型条目仅在采样不足时多一个 `sampled: true`
（缺省不存在）。两者都是**增量**字段：老读者（`multiplier()`/route_pin）只按
models→channels→hours 取值，schema_version 仍为 1。
渠道键与小时键都是字符串（JSON 往返后键型不变，`multiplier()` 两态通吃）。

凭据只从环境变量读（A6API_CONSOLE_TOKEN / A6API_CONSOLE_UID，由
a6api_spend_watch.require_credentials 校验）；绝不打印/落盘。

用法：
    python3 scripts/a6api_peak_price.py [--json | --table] [--days 3]
        [--models M1,M2] [--model-max-pages 10] [--fetch-workers 4]
        [--all-models] [--write [PATH]] [--base URL]

退出码：0 正常；2 参数/凭据/拉取错误。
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
import datetime
import json
import math
import os
import statistics
import sys
import time
from pathlib import Path
from zoneinfo import ZoneInfo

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

# 直跑脚本形态时 sys.path 不含仓库根（对齐 spend_watch:74 / route_pin 的既有 bootstrap）。
if str(REPO_ROOT) not in sys.path:
    sys.path.insert(0, str(REPO_ROOT))

from . import a6api_spend_watch as sw  # noqa: E402

SCHEMA_VERSION = 1
TZ = ZoneInfo("Asia/Shanghai")
DEFAULT_BASE = sw.DEFAULT_BASE
DEFAULT_DAYS = 3
# 缓存位置与 billing-guard / spend-watch 同族（~/.cache/magpie/<job>/），不进仓库。
from .._compat import resolve_cache_path

DEFAULT_PROFILE_PATH = resolve_cache_path("a6api-peak", "peak-profiles.json")
# 账本里的挂牌价字段（请求当时的单价，micros/USD per 1M tokens）。
PRICE_FIELD = "marketplace_price_input_micros"
# 记账行的 type：1=充值/账户事件，2=扣费/用量，5=失败台账；只有 2 带请求时价目。
ROW_TYPE_USAGE = 2
DAY_S = 86400
# 单模型翻页上限（10×100 = 1000 行/模型）。撞上限 ⇒ 该模型样本不全，标 sampled。
DEFAULT_MODEL_MAX_PAGES = 10
# 并发抓取模型的兜底线程数：真值取 a6api_scope.DEFAULT_FETCH_WORKERS，范围库/
# 常量缺失（含注入替身没带该常量）时退到这个值。默认值缺失不该让整条路径起不来
# ——真采样时 _scope_lib()/our_models() 已经 fail-loud，默认值只是性能旋钮。
FALLBACK_FETCH_WORKERS = 4


def beijing_hour(now_ts: float | None = None) -> int:
    """Asia/Shanghai 的当前小时（0–23）。倍率「当前小时」的唯一取法（无夏令时）。"""
    ts = time.time() if now_ts is None else float(now_ts)
    return datetime.datetime.fromtimestamp(ts, TZ).hour


def _iso(ts: float) -> str:
    return datetime.datetime.fromtimestamp(float(ts), TZ).isoformat(timespec="seconds")


def _price_micros(row: dict) -> int | None:
    """行内挂牌输入价（micros/USD per 1M）；缺失/非正/非数字 → None（不补 0）。"""
    raw = sw.parse_other(row).get(PRICE_FIELD)
    if isinstance(raw, bool) or not isinstance(raw, (int, float)) or raw <= 0:
        return None
    return int(raw)


def build_profile(rows: list[dict], now_ts: int, days: int, *,
                  base: str = DEFAULT_BASE,
                  generated_at: str | None = None) -> dict:
    """账本行 → 峰谷画像（纯函数，零 IO）。

    只收 `type=2` 且落在 (now_ts - days*86400, now_ts] 的行；缺挂牌价 / 渠道未知
    (channel<=0) / 模型名为空的行跳过（未知渠道无法按渠道归因，绝不合并成一个假渠道）。
    每 (model, channel, hour) 取中位价（抗单条异常行），每渠道 base = 各小时中位价的
    最小值；无数据的渠道/小时在 `multiplier()` 侧读成 1.0。
    """
    if isinstance(days, bool) or not isinstance(days, int) or days <= 0:
        raise LookupError(f"days 须为正整数，得到 {days!r}")
    since = float(now_ts) - days * DAY_S
    acc: dict[tuple[str, int, int], list[int]] = {}
    for row in rows or ():
        if not isinstance(row, dict):
            continue
        if int(row.get("type") or 0) != ROW_TYPE_USAGE:
            continue
        created = int(row.get("created_at") or 0)
        if created < since or created > now_ts:
            continue
        model = str(row.get("model_name") or "")
        channel = int(row.get("channel") or 0)
        if not model or channel <= 0:
            continue
        micros = _price_micros(row)
        if micros is None:
            continue
        acc.setdefault((model, channel, beijing_hour(created)), []).append(micros)
    by_channel: dict[tuple[str, int], dict[int, dict]] = {}
    for (model, channel, hour), values in acc.items():
        by_channel.setdefault((model, channel), {})[hour] = {
            "reqs": len(values),
            "input_micros": int(round(statistics.median(values))),
        }
    models: dict[str, dict] = {}
    for (model, channel), hours in sorted(by_channel.items()):
        base_micros = min(h["input_micros"] for h in hours.values())
        entry_hours: dict[str, dict] = {}
        for hour in sorted(hours):
            h = hours[hour]
            mult = max(1.0, round(h["input_micros"] / base_micros, 4)) if base_micros else 1.0
            entry_hours[f"{hour:02d}"] = {"reqs": h["reqs"],
                                          "input_micros": h["input_micros"],
                                          "multiplier": mult}
        models.setdefault(model, {"channels": {}})["channels"][str(channel)] = {
            "base_micros": int(base_micros),
            "hours": entry_hours,
        }
    return {"schema_version": SCHEMA_VERSION,
            "generated_at": generated_at or _iso(now_ts),
            "base": base,
            "days": int(days),
            "models": models,
            # 采样/口径缺口的说明位（恒在，无缺口 = []）；由 annotate_sampled 追加。
            "notes": []}


def annotate_sampled(profile: dict, truncated_models: "list[str] | tuple[str, ...]", *,
                     max_pages: int = DEFAULT_MODEL_MAX_PAGES) -> dict:
    """把「采样不足」写进画像：该模型条目 `sampled: true` + 顶层 `notes`（就地改写并返回）。

    宁可显式残缺，也不静默出画像：撞上单模型翻页上限的模型，其小时中位价与
    base_micros 只覆盖窗外被截掉的尾部之外的行——峰时倍率可能偏低，读者必须
    知道。只标注确有渠道数据的模型；空样本模型只留 notes（不塞空 channels，
    免得调用方把「0 渠道」当成已画像的平价渠道）。
    """
    models = profile.get("models")
    if not isinstance(models, dict):
        raise RuntimeError(f"profile 形状异常：models 不是对象: {type(models).__name__}")
    notes = profile.get("notes")
    if not isinstance(notes, list):
        notes = profile["notes"] = []
    for model in dict.fromkeys(str(m) for m in truncated_models or ()):
        entry = models.get(model)
        if isinstance(entry, dict):
            entry["sampled"] = True
        notes.append(
            f"sampled_incomplete: {model} 撞上单模型翻页上限 {max_pages} 页"
            f"（{max_pages * sw.PAGE_SIZE} 行），画像样本不全，峰谷倍率可能偏低"
        )
    return profile


def multiplier(profile: dict | None, model: str, channel, hour: int) -> float:
    """该渠道在指定小时的峰谷倍率；无数据/形状不符 → 1.0（永不低于 1.0）。

    倍率只用来**上调**有效成本：低于 1 的读数（脏数据、base 取错）不得把峰时
    渠道算便宜——宁可漏乘，不可反向补贴。
    """
    try:
        channels = (profile or {}).get("models", {}).get(str(model), {}).get("channels", {})
        hours = channels.get(str(channel), {}).get("hours", {})
        raw = hours.get(f"{int(hour) % 24:02d}", {}).get("multiplier")
    except (AttributeError, TypeError, ValueError):
        return 1.0
    if isinstance(raw, bool) or not isinstance(raw, (int, float)):
        return 1.0
    value = float(raw)
    if not math.isfinite(value) or value < 1.0:
        return 1.0
    return value


def load_profile(path: "str | Path | None") -> dict | None:
    """读峰谷 profile；缺失/损坏/形状不符 → None（调用方退化为不带倍率，不报错）。"""
    if path is None:
        return None
    try:
        doc = json.loads(Path(path).expanduser().read_text(encoding="utf-8"))
    except (OSError, ValueError):
        return None
    return doc if isinstance(doc, dict) and isinstance(doc.get("models"), dict) else None


def save_profile(profile: dict, path: "str | Path" = DEFAULT_PROFILE_PATH,
                 mode: int = 0o600) -> Path:
    """原子写（同目录 tmp → os.replace）；新建目录 0700、文件 0600。

    读者只会看到完整旧档或完整新档；权限收紧是加固项（umask 可能更宽）。
    """
    dest = Path(path).expanduser()
    if not dest.parent.exists():
        dest.parent.mkdir(parents=True, exist_ok=True)
        try:
            os.chmod(dest.parent, 0o700)
        except OSError:
            pass  # 目录属主不是本进程时 chmod 会失败：权限是加固项，不是功能前提
    tmp = dest.with_name(f"{dest.name}.tmp.{os.getpid()}")
    payload = json.dumps(profile, ensure_ascii=False, indent=1, sort_keys=True) + "\n"
    try:
        tmp.write_text(payload, encoding="utf-8")
        try:
            os.chmod(tmp, mode)
        except OSError:
            pass
        os.replace(tmp, dest)
    finally:
        tmp.unlink(missing_ok=True)
    return dest


def _scope_lib():
    """懒加载模型范围库（scripts/libs/a6api_scope.py）。

    懒加载而不是模块级 import：--all-models 旧路径不需要名单库，缺文件不该拖死
    整个模块；真走采样路径时缺库 → RuntimeError 走 exit 2（fail-loud，不静默
    退化成空模型集）。
    """
    try:
        from .. import a6api_scope
    except ImportError as exc:
        raise RuntimeError(
            f"缺少模型范围库 scripts/libs/a6api_scope.py：{exc}") from exc
    return a6api_scope


def default_models() -> list[str]:
    """我们的 A6API 模型集（profiles/omp/models.yml 的 provider `A6API` 名单）。

    名单库对文件缺失/损坏 fail-loud（RuntimeError）；空名单同样报错——宁可
    退出 2，也不出一份「全站无峰谷」的空画像。
    """
    models = list(_scope_lib().our_models())
    if not models:
        raise RuntimeError("模型名单为空：profiles/omp/models.yml 未登记 A6API 模型")
    return models


def _resolve_fetch_workers(scope) -> int:
    """范围库的 DEFAULT_FETCH_WORKERS；缺失/非正整数 → FALLBACK_FETCH_WORKERS。

    `scope` 是范围库模块本体（生产 = scripts.libs.a6api_scope，测试 = 替身），
    所以默认值与真取数同源，且注入替身也能表达自己的默认值。
    """
    raw = getattr(scope, "DEFAULT_FETCH_WORKERS", None)
    if isinstance(raw, bool) or not isinstance(raw, int) or raw < 1:
        return FALLBACK_FETCH_WORKERS
    return raw


def collect_model_rows(base: str, sess: str, uid: str, models: "list[str] | tuple[str, ...]",
                       since_ts: int, *,
                       max_pages: int = DEFAULT_MODEL_MAX_PAGES,
                       workers: "int | None" = None,
                       scope=None,
                       console_token: str = "") -> tuple[list[dict], list[str]]:
    """多模型拉账本行（服务端 `model_name` 过滤，单模型 ≤max_pages 页）——一次并发调用。

    返回 (rows, truncated_models)：truncated_models 是撞上单模型翻页上限、样本
    不全的模型名（按输入顺序、去重）。行的顺序对聚合无意义（build_profile 按
    (model, channel, hour) 归桶、中位价抗离群）；范围库按 created_at 降序、按行 id
    去重后回传。

    `workers`：并发抓取线程数。None ⇒ 范围库 DEFAULT_FETCH_WORKERS（缺失退
    FALLBACK_FETCH_WORKERS = 4）；显式值原样透传，<=0 由范围库抛 ValueError
    （fail-loud，不在这里静默改成串行）。
    `scope`：模型范围库替身，**仅测试注入用**；None ⇒ 懒加载
    scripts.libs.a6api_scope（生产唯一路径，测试漏注入会立刻炸成真联网）。
    任一模型抛错（含 AuthRequired）整体上抛：绝不回半份行冒充完整账本。
    """
    scope = _scope_lib() if scope is None else scope
    if workers is None:
        workers = _resolve_fetch_workers(scope)
    wanted = list(dict.fromkeys(str(m) for m in models))
    kwargs = {"max_pages": max_pages, "workers": workers}
    if console_token:
        kwargs["console_token"] = console_token
    rows, truncated = scope.fetch_model_rows_many(
        base, sess, uid, wanted, since_ts, **kwargs)
    return list(rows), list(truncated)


def _channel_key(cid: str):
    try:
        return (0, int(cid))
    except (TypeError, ValueError):
        return (1, str(cid))


def render_table(profile: dict) -> str:
    """人类可读表：每渠道一行 base 价 + 峰时小时/倍率/样本数。"""
    models = profile.get("models") or {}
    lines = [f"峰谷价画像：{len(models)} 个模型（days={profile.get('days')}，"
             f"schema v{profile.get('schema_version')}，base={profile.get('base')}）"]
    if not models:
        lines.append("  （无可用账本行：需 type=2 且带 marketplace_price_input_micros）")
        return "\n".join(lines)
    for model in sorted(models):
        channels = (models.get(model) or {}).get("channels") or {}
        sampled = " ⚠采样不全" if (models.get(model) or {}).get("sampled") else ""
        for cid in sorted(channels, key=_channel_key):
            info = channels.get(cid) or {}
            hours = info.get("hours") or {}
            peaks = [(h, v) for h, v in sorted(hours.items())
                     if float(v.get("multiplier") or 1.0) > 1.0]
            peak_txt = "、".join(
                f"{h}h×{float(v['multiplier']):g}({v.get('reqs')}次)" for h, v in peaks
            ) or "全程平价"
            base_micros = int(info.get("base_micros") or 0)
            lines.append(f"  {model} #{cid} base=${base_micros / 1e6:.4f}/1M 峰时: {peak_txt}"
                         f"{sampled}")
    return "\n".join(lines)


def _positive_int(raw: str) -> int:
    """argparse 正整数（0/负数/非数字 → exit 2 + usage）。"""
    try:
        value = int(raw)
    except (TypeError, ValueError):
        raise argparse.ArgumentTypeError(f"需要正整数，得到 {raw!r}") from None
    if value <= 0:
        raise argparse.ArgumentTypeError(f"需要正整数，得到 {raw!r}")
    return value


def _models_arg(raw: str) -> list[str]:
    """`--models a,b,c` → 模型名列表（去空、保序、去重；全空 → exit 2）。"""
    models = list(dict.fromkeys(m.strip() for m in raw.split(",") if m.strip()))
    if not models:
        raise argparse.ArgumentTypeError(
            "--models 不能为空；不给该参数时用 profiles/omp/models.yml 的 A6API 名单")
    return models


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(
        description="A6API 渠道峰谷挂牌价画像（console 账本 type=2 行只读聚合，无探针）")
    out = parser.add_mutually_exclusive_group()
    out.add_argument("--json", action="store_true", help="输出 profile JSON（契约形态）")
    out.add_argument("--table", action="store_true", help="输出人类可读表（默认）")
    parser.add_argument("--days", type=int, default=DEFAULT_DAYS,
                        help=f"聚合窗口天数（默认 {DEFAULT_DAYS}）")
    parser.add_argument("--write", nargs="?", const="", default=None, metavar="PATH",
                        help="原子写 profile（缺省路径 "
                             f"{DEFAULT_PROFILE_PATH}；目录 0700 / 文件 0600）")
    parser.add_argument("--base", default=DEFAULT_BASE,
                        help=f"console 基址（默认 {DEFAULT_BASE}）")
    scope_opt = parser.add_mutually_exclusive_group()
    scope_opt.add_argument("--all-models", action="store_true",
                           help="旧路径：全天全模型翻页（人工审计用；慢且会撞全局行数封顶）")
    scope_opt.add_argument("--models", type=_models_arg, default=None, metavar="M1,M2",
                           help="采样模型集（逗号分隔；默认 profiles/omp/models.yml 的 "
                                "A6API 名单）")
    parser.add_argument("--model-max-pages", type=_positive_int,
                        default=DEFAULT_MODEL_MAX_PAGES,
                        help=f"单模型翻页上限（默认 {DEFAULT_MODEL_MAX_PAGES}；每页 "
                             f"{sw.PAGE_SIZE} 行）")
    parser.add_argument("--fetch-workers", type=_positive_int, default=None, metavar="N",
                        help="采样路径的并发抓取线程数（默认取范围库 "
                             f"DEFAULT_FETCH_WORKERS，缺失退 {FALLBACK_FETCH_WORKERS}；"
                             "1=串行；须为正整数；--all-models 不使用）")
    args = parser.parse_args(argv)
    base = args.base.rstrip("/")

    now_ts = time.time()
    since_ts = int(now_ts - args.days * DAY_S)
    models: list[str] = []
    truncated_models: list[str] = []
    try:
        auth = sw._resolve_auth()  # AuthRequired(SystemExit)：exit 2 专属出口（兼容 bearer 与 cookie）
        sess, uid = auth.token, auth.uid
        console_token = auth.token if auth.mode == "bearer" else ""
        with sw._auth_context(auth):
            if args.all_models:
                rows, truncated = sw.fetch_rows(base, sess, uid, since_ts)
            else:
                truncated = False
                models = args.models if args.models is not None else default_models()
                rows, truncated_models = collect_model_rows(
                    base, sess, uid, models, since_ts, max_pages=args.model_max_pages,
                    workers=args.fetch_workers, console_token=console_token)
        profile = build_profile(rows, int(now_ts), args.days, base=base)
        if truncated_models:
            annotate_sampled(profile, truncated_models, max_pages=args.model_max_pages)
    except sw.AuthRequired as exc:
        print(f"error: {exc}", file=sys.stderr)
        return 2
    except (RuntimeError, OSError, ValueError, LookupError) as exc:
        print(f"error: {type(exc).__name__}: {exc}", file=sys.stderr)
        return 2

    written: Path | None = None
    if args.write is not None:
        try:
            written = save_profile(profile, args.write or DEFAULT_PROFILE_PATH)
        except OSError as exc:
            print(f"error: 写 profile 失败 {type(exc).__name__}: {exc}", file=sys.stderr)
            return 2

    channels = sum(len((m or {}).get("channels") or {}) for m in profile["models"].values())
    if args.json:
        if written is not None:
            print(f"written: {written}", file=sys.stderr)
        print(json.dumps(profile, ensure_ascii=False, indent=1))
    else:
        print(render_table(profile))
        if written is not None:
            print(f"已写入 {written}（0600）")
    scope_txt = ("全模型（--all-models）" if args.all_models
                 else f"我们的模型 {len(models)} 个（单模型≤{args.model_max_pages} 页）")
    print(f"账本行 {len(rows)} 条 / 模型 {len(profile['models'])} 个 / 渠道 {channels} 个"
          f"（窗口 {args.days} 天，{scope_txt}）", file=sys.stderr)
    if truncated:
        print(f"⚠ 账面扫描撞上 {sw.MAX_PAGES}×{sw.PAGE_SIZE} 行封顶：画像样本不全"
              "（峰谷倍率可能偏低，勿据此判定「平价」）", file=sys.stderr)
    if truncated_models:
        print(f"⚠ 采样不足：{len(truncated_models)} 个模型撞上单模型 {args.model_max_pages} 页"
              f"（{args.model_max_pages * sw.PAGE_SIZE} 行）上限并已标 sampled："
              f"{'、'.join(truncated_models)}——画像样本不全，峰谷倍率可能偏低，"
              "勿据此判定「平价」", file=sys.stderr)
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
