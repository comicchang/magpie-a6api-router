"""a6api_scope — A6API 巡检的「只看我们自己的模型 / 渠道 / 账单」范围层。

A6API 控制台是全站账本：`/api/log/self` 今日全量 101 页 ≈ 512s 且撞 10000 行封顶。
巡检只需覆盖**我们在用的模型**（profiles/omp/models.yml 的 providers.A6API），服务端
已支持按 `model_name` / `start_timestamp` 过滤，故本模块提供五个薄函数：

  our_models()          我们的 A6API 模型 id 清单（models.yml 真源，去空/去重/保序）
  is_ours(model)        某个账本行/渠道行的模型是否属我们（精确、大小写敏感）
  fetch_usage_totals()  窗口内扣费/速率合计（/api/log/self/stat，1.7s）
  fetch_model_rows()    单模型分页拉行（服务端 model_name 过滤 + 时间窗早停）
  fetch_model_rows_many()  多模型并发拉行（受控并发；结果与逐模型串行严格一致）

凭据（sess/uid）由调用方传入：本模块不读环境变量、不打印、不落盘。
失败一律 fail-loud（RuntimeError / AuthRequired），绝不静默返回空集或 0——空清单会
让「我们的模型」变成「什么都不用查」，假 0 会把接口漂移伪装成「没花钱」。

单位口径：stat.quota 与扣费行同口径 500,000 单位/USD（QUOTA_PER_USD_CHARGE，
2026-11-13 实测校准）；余额另有 1,000,000 口径，不在此模块。
"""

from __future__ import annotations

import json
import math
import os
import random
import sys
import time
import urllib.error
import urllib.parse
import urllib.request
from collections.abc import Iterator
from concurrent.futures import ThreadPoolExecutor
from datetime import datetime, timezone
from pathlib import Path

from . import a6api_http

try:
    from . import find_optional_repo_root as _find_optional_repo_root
except ImportError:
    def _find_optional_repo_root(start: str | Path | None = None) -> Path | None:
        cur = Path(start or __file__).resolve()
        cur = cur.parent if cur.is_file() else cur
        for cand in (cur, *cur.parents):
            if (cand / "profiles" / "components.json").is_file():
                return cand
        return None

REPO_ROOT = _find_optional_repo_root(__file__)
if REPO_ROOT is not None and str(REPO_ROOT) not in sys.path:
    sys.path.insert(0, str(REPO_ROOT))

from ._host_bridge import yaml_safe_load as _yaml_load  # noqa: E402  # type: ignore[assignment]

MODELS_YML = (
    REPO_ROOT / "profiles" / "omp" / "models.yml"
    if REPO_ROOT is not None
    else Path("profiles/omp/models.yml")
)

OUR_PROVIDER = "A6API"
QUOTA_PER_USD_CHARGE = 500_000  # 扣费口径（UI「扣费金额」列一致）
TIMEOUT_S = 30
# 多模型取数默认并发度（2026-11-18：console 单请求 3–5s，逐模型串行 17 个模型 97s）。
# 4 路是「明显缩短墙钟 + 不打爆中转站 session」的折中；1=串行（结果与并发逐行相等）。
DEFAULT_FETCH_WORKERS = 4
# 瞬时故障重试：并发取数会撞 console 的 SSL EOF / 连接重置（2026-11-18 实测
# 8 路并发时 UNEXPECTED_EOF_WHILE_READING）。只重试可恢复类别（URLError/超时/SSL/
# HTTP 5xx/429），401/403 与非重试 4xx 立即失败。
# 2026-11-19 用户裁定：连接错误不弹通知，靠自动重试 + 下一轮复测兜底 → 重试预算
# 加宽到 5 次（退避 0.5/1/2/4s，单请求最多多等 ≈7.5s），把「一轮偶发抖动」消化在
# 进程内，别让它升级成轮级故障。
RETRY_ATTEMPTS = 5
RETRY_BACKOFF_S = 0.5


class _Transient(RuntimeError):
    """可重试的瞬时失败（网络抖动/上游 5xx），由 _request 内部消化。"""


class AuthRequired(RuntimeError):
    """凭据缺失/失效（HTTP 401/403）——监控故障，不是业务检出。

    与 scripts/a6api_spend_watch.py 的同名异常**同义**（那里继承 SystemExit 保老退出码
    契约）；本模块是库，用 RuntimeError 让调用方自己决定出口（脚本层再翻译成 exit 2）。
    """


def _request_once(
    url: str,
    token: str,
    uid: str,
    *,
    console_token: str = "",
) -> dict:
    """GET 一次（不重试）：使用 Bearer console_token + New-Api-User。

    失败分级：401/403 → AuthRequired（凭据问题，不重试）；429/5xx、URLError/SSL EOF
    等传输层失败 → _Transient（由 _request 重试）；其它 4xx 与畸形响应 → RuntimeError。
    """
    headers = {
        "User-Agent": "curl/8.7.1",
        "Accept": "application/json",
        "Content-Type": "application/json",
    }
    eff_token = console_token or token
    if eff_token:
        headers["Authorization"] = f"Bearer {eff_token}"
    if uid:
        headers["New-Api-User"] = uid
    req = urllib.request.Request(url, method="GET", headers=headers)
    try:
        with a6api_http.open_url(req, timeout=TIMEOUT_S, default_open=urllib.request.urlopen) as resp:
            payload = json.loads(resp.read() or b"{}")
    except urllib.error.HTTPError as exc:
        detail = exc.read().decode(errors="replace")[:300]
        if exc.code in (401, 403):
            raise AuthRequired(
                f"认证失败（HTTP {exc.code}）：A6API console 令牌失效或权限不足，"
                f"请刷新 A6API_CONSOLE_TOKEN/A6API_CONSOLE_UID 后重试。响应：{detail}"
            ) from exc
        if exc.code == 429 or exc.code >= 500:
            raise _Transient(f"HTTP {exc.code} for {url}: {detail}") from exc
        raise RuntimeError(f"HTTP {exc.code} for {url}: {detail}") from exc
    except urllib.error.URLError as exc:
        raise _Transient(f"网络错误 {url}: {exc}") from exc
    if not isinstance(payload, dict):
        raise RuntimeError(f"响应格式异常 {url}: {payload!r:.120}")
    return payload


def _request(
    url: str,
    sess: str,
    uid: str,
    *,
    console_token: str = "",
) -> dict:
    """GET 一个 console 接口，瞬时失败按 RETRY_ATTEMPTS 次指数退避重试。

    并发取数会撞 console 的 SSL EOF / 连接重置（2026-11-18 实测 8 路并发下
    `SSL: UNEXPECTED_EOF_WHILE_READING`）；这些是**可恢复**的，不能让整轮巡检
    因一次抖动变 error。401/403 与其它 4xx 立即上抛，重试只会掩盖真故障。
    """
    for attempt in range(1, RETRY_ATTEMPTS + 1):
        try:
            if console_token:
                return _request_once(url, sess, uid, console_token=console_token)
            return _request_once(url, sess, uid)
        except _Transient as exc:
            if attempt >= RETRY_ATTEMPTS:
                raise RuntimeError(f"{exc}（已重试 {RETRY_ATTEMPTS} 次）") from exc
            time.sleep(RETRY_BACKOFF_S * (2 ** (attempt - 1)) + random.uniform(0, 0.2))
    raise AssertionError("unreachable")  # pragma: no cover - 循环必然 return/raise


DEFAULT_MAGPIE_PROVIDERS_JSON = Path.home() / ".config" / "magpie" / "providers.json"
DEFAULT_ACTIVE_MODEL_WINDOW_S = 6 * 3600  # 6 小时本机活跃模型窗口（抓取与路由优化共用）

# 账本不保证按时间单调（实测 6h 窗内即有成百上千处相邻时间下降），任何「排序假设 + 二分 +
# 尾部字节截断」都会漏判窗内早期活跃模型。故 active_models 始终从头到 EOF 流式全量扫：
# 266MB 账本 SSD 上 ≈1~2s，相对 60min 维护节奏可忽略，换来零排序假设、零截断漏判。
_SCAN_CHUNK = 1024 * 1024  # 流式全量扫描读块


def _default_magpie_providers_json() -> Path:
    magpie_dir = (os.environ.get("MAGPIE_CONFIG_DIR") or "").strip()
    if magpie_dir:
        return Path(magpie_dir).expanduser() / "providers.json"
    xdg = (os.environ.get("XDG_CONFIG_HOME") or "").strip()
    if xdg:
        xdg_path = Path(xdg).expanduser()
        if xdg_path.is_absolute():
            return xdg_path / "magpie" / "providers.json"
    return Path.home() / ".config" / "magpie" / "providers.json"


def default_magpie_usage_jsonl() -> Path:
    """本机 Magpie usage.jsonl 默认路径（环境变量覆盖优先）。"""
    from ._compat import env_get

    explicit = env_get("MAGPIE_USAGE_JSONL", "DOTAI_MAGPIE_USAGE_JSONL", "MAGPIE_MAGPIE_USAGE_JSONL")
    if explicit:
        return Path(explicit).expanduser()
    magpie_dir = (os.environ.get("MAGPIE_CONFIG_DIR") or "").strip()
    if magpie_dir:
        return Path(magpie_dir).expanduser() / "usage.jsonl"
    xdg = (os.environ.get("XDG_CONFIG_HOME") or "").strip()
    if xdg:
        xdg_path = Path(xdg).expanduser()
        if xdg_path.is_absolute():
            return xdg_path / "magpie" / "usage.jsonl"
    return Path.home() / ".config" / "magpie" / "usage.jsonl"


def _parse_usage_ts(row: dict) -> float | None:
    """从 usage.jsonl 行提取 epoch 秒（支持 t/ts/timestamp/at/created_at，ISO8601 或 s/ms）。"""
    for key in ("t", "ts", "timestamp", "at", "created_at"):
        val = row.get(key)
        if val is None or isinstance(val, bool):
            continue
        if isinstance(val, (int, float)):
            num = float(val)
            if not math.isfinite(num):
                continue
            return num / 1000.0 if num > 1e12 else num
        if isinstance(val, str):
            text = val.strip()
            if not text:
                continue
            try:
                num = float(text)
                if math.isfinite(num):
                    return num / 1000.0 if num > 1e12 else num
            except ValueError:
                pass
            try:
                iso = text[:-1] + "+00:00" if text.endswith("Z") else text
                dt = datetime.fromisoformat(iso)
                if dt.tzinfo is None:
                    dt = dt.replace(tzinfo=timezone.utc)
                return dt.timestamp()
            except ValueError:
                continue
    return None


def _extract_a6api_model(row: dict) -> str | None:
    """判断 usage.jsonl 行是否属于 a6api，并归一化为裸模型 id（保留原始大小写）。"""
    provider = str(row.get("provider") or row.get("station") or "").strip().lower()
    raw_model = str(row.get("model") or row.get("model_name") or "").strip()
    if not raw_model:
        return None
    lower = raw_model.lower()
    if lower.startswith("mp/a6api/"):
        bare = raw_model[len("mp/a6api/"):].strip()
        return bare or None
    if lower.startswith("a6api/"):
        bare = raw_model[len("a6api/"):].strip()
        return bare or None
    if provider == "a6api":
        return raw_model
    return None


def _parse_usage_row(text: str) -> dict | None:
    """单行 usage.jsonl → dict；空行/损坏行/非对象返回 None（不抛）。"""
    line = text.strip()
    if not line:
        return None
    try:
        row = json.loads(line)
    except ValueError:
        return None
    return row if isinstance(row, dict) else None


def _iter_usage_lines(fh, size: int) -> Iterator[str]:
    """从头逐行产出文本，跨读块的残行在缓冲里拼接（不丢行、不误拆行）。"""
    fh.seek(0)
    buf = bytearray()
    pos = 0
    while pos < size:
        chunk = fh.read(min(_SCAN_CHUNK, size - pos))
        if not chunk:
            break
        pos += len(chunk)
        buf += chunk
        while True:
            nl = buf.find(b"\n")
            if nl == -1:
                break
            yield bytes(buf[:nl]).decode("utf-8", errors="replace")
            del buf[: nl + 1]
    if buf:
        yield bytes(buf).decode("utf-8", errors="replace")


def active_models(
    models_yml: Path | None = None,
    *,
    window_s: int | None = None,
    usage_jsonl: Path | str | None = None,
    now: float | None = None,
    include_all_fallback: bool = False,
    include_magpie_picks: bool | None = None,
    providers_json: Path | None = None,
) -> tuple[list[str], list[str], dict]:
    """基于本地 Magpie usage.jsonl 判定时间窗内活跃的 A6API 模型（零远端请求，fail-safe）。

    返回 `(active, inactive, meta)`：
    - `active` / `inactive` 均保持 `our_models()` 原始顺序；
    - 仅当 `include_all_fallback=True` 或 `MAGPIE_A6_OPTIMIZE_ALL_MODELS=1` 时返回全量；
    - `usage.jsonl` 缺失/为空/不可读或窗内无 a6api 流量 → 返回 `([], our, meta)`，绝不崩溃、
      绝不静默回退到全量模型轰炸。

    扫描口径：账本行时间不保证单调（实测窗内亦有大量相邻下降），故始终从头到 EOF 流式全量
    扫描，不假设排序、不做字节截断。`meta` 中 `rows_scanned` 为实际检查的非空行数，
    `scan_bytes` 为本次扫描字节数，`duration_ms` 为墙钟耗时（诚实观测，便于回归性能）。
    """
    our = our_models(
        models_yml,
        include_magpie_picks=include_magpie_picks,
        providers_json=providers_json,
    )
    if window_s is None:
        from ._compat import env_get

        raw_win = env_get(
            "A6API_ACTIVE_MODEL_WINDOW_S",
            "MAGPIE_A6_ACTIVE_MODEL_WINDOW_S",
            "DOTAI_A6_ACTIVE_MODEL_WINDOW_S",
        )
        try:
            win = int(raw_win) if raw_win else DEFAULT_ACTIVE_MODEL_WINDOW_S
        except ValueError:
            win = DEFAULT_ACTIVE_MODEL_WINDOW_S
    else:
        win = int(window_s)
    if win < 0:
        win = 0

    path = (
        default_magpie_usage_jsonl()
        if usage_jsonl is None
        else Path(usage_jsonl).expanduser()
    )
    from ._compat import env_get

    if include_all_fallback or env_get("MAGPIE_A6_OPTIMIZE_ALL_MODELS", "DOTAI_A6_OPTIMIZE_ALL_MODELS") == "1":
        reason = (
            "include_all_fallback"
            if include_all_fallback
            else "env_optimize_all_models"
        )
        return (
            list(our),
            [],
            {
                "mode": "all_models",
                "reason": reason,
                "window_s": win,
                "usage_path": str(path),
                "rows_scanned": 0,
                "scan_bytes": 0,
                "duration_ms": 0.0,
            },
        )

    now_ts = time.time() if now is None else float(now)
    cutoff = now_ts - float(win)
    if not path.is_file():
        return (
            [],
            list(our),
            {
                "mode": "active_only",
                "reason": "usage_jsonl_missing",
                "window_s": win,
                "usage_path": str(path),
                "rows_scanned": 0,
                "scan_bytes": 0,
                "duration_ms": 0.0,
            },
        )

    rows_scanned = 0
    scan_bytes = 0
    seen_active: set[str] = set()
    scan_started = time.perf_counter()
    try:
        with path.open("rb") as fh:
            fh.seek(0, os.SEEK_END)
            size = fh.tell()
            scan_bytes = size
            # 无排序假设：从头逐行扫到 EOF。坏行/缺 ts 行只计数后跳过，绝不中断。
            for text in _iter_usage_lines(fh, size):
                if not text.strip():
                    continue
                rows_scanned += 1
                row = _parse_usage_row(text)
                if row is None:
                    continue
                ts = _parse_usage_ts(row)
                if ts is None or ts < cutoff:
                    continue
                model = _extract_a6api_model(row)
                if model:
                    seen_active.add(model)
    except OSError:
        return (
            [],
            list(our),
            {
                "mode": "active_only",
                "reason": "usage_jsonl_unreadable",
                "window_s": win,
                "usage_path": str(path),
                "rows_scanned": 0,
                "scan_bytes": scan_bytes,
                "duration_ms": round((time.perf_counter() - scan_started) * 1000.0, 2),
            },
        )

    active = [m for m in our if m in seen_active]
    inactive = [m for m in our if m not in seen_active]
    if active:
        reason = "ok"
    elif rows_scanned == 0:
        reason = "usage_jsonl_empty"
    else:
        reason = "no_recent_a6api_traffic"
    meta = {
        "mode": "active_only",
        "reason": reason,
        "window_s": win,
        "usage_path": str(path),
        "rows_scanned": rows_scanned,
        "scan_bytes": scan_bytes,
        "duration_ms": round((time.perf_counter() - scan_started) * 1000.0, 2),
    }
    return (
        active,
        inactive,
        meta,
    )


def magpie_selected_a6api_models(providers_json: Path | None = None) -> list[str]:
    """读取本机 Magpie `providers.json` 中用户在 UI 勾选的 `a6api` 模型清单。

    Magpie 未安装、文件不存在或无 a6api 条目时返回空列表（非致命）；文件损坏则忽略并
    回退到 models.yml 真源（由 our_models 保证至少有 models.yml 非空清单）。
    """
    path = _default_magpie_providers_json() if providers_json is None else Path(providers_json)
    if not path.is_file():
        return []
    try:
        doc = json.loads(path.read_text(encoding="utf-8"))
    except (OSError, json.JSONDecodeError):
        return []
    entries = doc.get("providers") if isinstance(doc, dict) else None
    if not isinstance(entries, list):
        return []
    out: list[str] = []
    seen: set[str] = set()
    for entry in entries:
        if not isinstance(entry, dict) or entry.get("id") != "a6api" or entry.get("off") is True:
            continue
        models = entry.get("models")
        if not isinstance(models, list):
            continue
        for item in models:
            if isinstance(item, str) and item.strip() and item not in seen:
                seen.add(item)
                out.append(item)
    return out


def _parse_env_models(raw: str) -> list[str]:
    """解析逗号分隔的模型 id 列表（去空、去重、保序）。"""
    out: list[str] = []
    seen: set[str] = set()
    for part in raw.split(","):
        mid = part.strip()
        if not mid or mid in seen:
            continue
        seen.add(mid)
        out.append(mid)
    return out


def our_models(
    models_yml: Path | None = None,
    *,
    include_magpie_picks: bool | None = None,
    providers_json: Path | None = None,
) -> list[str]:
    """解析我们的 A6API 模型清单（去空、去重、保序），支持独立模式与 magpie 模式。

    解析优先级：
    1. 当 `models_yml is None` 且设置了非空 `A6API_MODELS`（逗号分隔）：直接返回该列表
       （`include_magpie_picks is True` 时追加 Magpie UI 勾选模型），无需读取 `models.yml`；
    2. 当 `models_yml is None` 且默认 `MODELS_YML` 不存在（独立开源安装）：若 `include_magpie_picks`
       非 `False`，回退读取 Magpie `providers.json` 中勾选的 `a6api` 模型（非空时返回）；
    3. 其余情况（含显式传入 `models_yml`）严格解析 `models.yml` 的 `providers.A6API.models[].id`
       并按需合并 Magpie UI 勾选模型；文件缺失、YAML 损坏或有效清单为空时 fail-loud 抛 `RuntimeError`。
    """
    if models_yml is None:
        raw_env_models = (os.environ.get("A6API_MODELS") or "").strip()
        if raw_env_models:
            env_ids = _parse_env_models(raw_env_models)
            if env_ids:
                if include_magpie_picks is True:
                    seen_env = set(env_ids)
                    for model in magpie_selected_a6api_models(providers_json):
                        if model not in seen_env:
                            seen_env.add(model)
                            env_ids.append(model)
                return env_ids

        if not MODELS_YML.is_file():
            if include_magpie_picks is not False:
                picks = magpie_selected_a6api_models(providers_json)
                if picks:
                    return picks

    is_default_yml = models_yml is None or Path(models_yml).resolve() == MODELS_YML.resolve()
    path = MODELS_YML if models_yml is None else Path(models_yml)
    try:
        text = path.read_text(encoding="utf-8")
    except OSError as exc:
        raise RuntimeError(f"读取 models.yml 失败 {path}: {exc}") from exc
    if _yaml_load is None:
        raise RuntimeError(f"无法解析 {path}：缺少 YAML 解析器（独立模式请设置 A6API_MODELS 或在 Magpie 勾选模型）")
    try:
        doc = _yaml_load(text)
    except Exception as exc:  # yaml_compat 极少抛，但解析器崩溃同样算损坏
        raise RuntimeError(f"解析 models.yml 失败 {path}: {exc}") from exc
    if not isinstance(doc, dict):
        raise RuntimeError(f"models.yml 顶层不是映射 {path}: {type(doc).__name__}")
    providers = doc.get("providers")
    if not isinstance(providers, dict):
        raise RuntimeError(f"models.yml 缺 providers 映射 {path}")
    block = providers.get(OUR_PROVIDER)
    if not isinstance(block, dict):
        raise RuntimeError(f"models.yml 缺 providers.{OUR_PROVIDER} 块 {path}")
    entries = block.get("models")
    if not isinstance(entries, list):
        raise RuntimeError(f"models.yml providers.{OUR_PROVIDER}.models 不是列表 {path}")

    ids: list[str] = []
    seen: set[str] = set()
    for entry in entries:
        if not isinstance(entry, dict):
            continue
        model = entry.get("id")
        if not isinstance(model, str) or not model.strip() or model in seen:
            continue
        seen.add(model)
        ids.append(model)
    if not ids:
        raise RuntimeError(
            f"models.yml providers.{OUR_PROVIDER}.models 没有有效 id（全空或非字符串）{path}"
        )

    use_magpie = (
        include_magpie_picks
        if include_magpie_picks is not None
        else (is_default_yml and (os.environ.get("MAGPIE_A6API_SCOPE_NO_MAGPIE") or os.environ.get("DOTAI_A6API_SCOPE_NO_MAGPIE")) != "1")
    )
    if use_magpie:
        for model in magpie_selected_a6api_models(providers_json):
            if model not in seen:
                seen.add(model)
                ids.append(model)
    return ids


def is_ours(model: str, models: list[str] | None = None) -> bool:
    """model 是否在我们的 A6API 清单里（精确匹配，大小写敏感）。

    models 省略时读 our_models()；清单里的 id 是平台逐字值（如 `glm-5.3`、
    `deepseek-v4.1-flash-1017`），不做别名/前缀/大小写折叠。
    """
    pool = our_models() if models is None else models
    return model in pool


def fetch_usage_totals(
    base: str,
    sess: str,
    uid: str,
    since_ts: int,
    *,
    console_token: str = "",
) -> dict:
    """窗口内用量合计：{"charge_usd": float, "rpm": int, "tpm": int}。

    数据源 /api/log/self/stat?type=0&start_timestamp=<since_ts>（实测 ~1.7s）。
    quota 是**扣费口径**（/500_000 → USD）；它是窗口内累计消费，不是余额。
    响应可能是裸 `{quota,rpm,tpm}`，也可能包一层 `data`（New-API 常见形态，两者都认）。

    缺 quota（或非数字/布尔）→ RuntimeError：伪造 $0 会让「接口漂移」伪装成
    「这个窗口没花钱」，比失败更危险。rpm/tpm 缺失按 0（速率不是账目证据），
    但存在却非数字同样 RuntimeError（不 falsify）。
    """
    url = (
        f"{base.rstrip('/')}/api/log/self/stat"
        f"?type=0&start_timestamp={int(since_ts)}"
    )
    if console_token:
        payload = _request(url, sess, uid, console_token=console_token)
    else:
        payload = _request(url, sess, uid)
    data = payload.get("data")
    stats = data if isinstance(data, dict) else payload
    if payload.get("success") is False:
        raise RuntimeError(f"stat 接口失败 {url}: {payload.get('message')!r}")

    quota = stats.get("quota")
    if isinstance(quota, bool) or not isinstance(quota, (int, float)):
        raise RuntimeError(
            f"stat.quota 缺失或非数字 {url}: {quota!r}（禁回落 0 伪造扣费）"
        )
    rates: dict[str, int] = {}
    for key in ("rpm", "tpm"):
        value = stats.get(key)
        if value is None:
            rates[key] = 0
            continue
        if isinstance(value, bool) or not isinstance(value, (int, float)):
            raise RuntimeError(f"stat.{key} 非数字 {url}: {value!r}")
        rates[key] = int(value)
    return {
        "charge_usd": float(quota) / QUOTA_PER_USD_CHARGE,
        "rpm": rates["rpm"],
        "tpm": rates["tpm"],
    }


def fetch_model_rows(
    base: str,
    sess: str,
    uid: str,
    model: str,
    since_ts: int,
    *,
    page_size: int = 100,
    max_pages: int = 20,
    console_token: str = "",
) -> tuple[list[dict], bool]:
    """单模型账本行（created_at >= since_ts），翻页到时间窗外或页不足为止。

    端点 /api/log/self?p&page_size&type=0&start_timestamp=<since_ts>&model_name=<model>
    ——服务端按模型过滤后今日单模型往往只剩几页（全站扫要 101 页且撞 10000 行顶）。
    行按 created_at 降序；page_size 上限实测 100（问更大也只回 100）。

    返回 (rows, truncated)；rows 只含窗口内行（created_at >= since_ts，越窗行丢弃），
    窗口外的行只用来判停。truncated=True = 撞 max_pages 且下一页仍可能在窗内，
    统计**少算了**，必须外显（2026-11-14 全站 4000 行封顶静默低估账单的事故教训）。

    响应缺 `data`/`data.items` → RuntimeError：把畸形响应当「没有更多行」会把
    半截账单当成完整账单。
    """
    if max_pages < 1:
        raise ValueError(f"max_pages 必须 >= 1，收到 {max_pages!r}")
    rows: list[dict] = []
    base_url = f"{base.rstrip('/')}/api/log/self"
    for page in range(1, max_pages + 1):
        query = urllib.parse.urlencode(
            {
                "p": page,
                "page_size": page_size,
                "type": 0,
                "start_timestamp": int(since_ts),
                "model_name": model,
            }
        )
        url = f"{base_url}?{query}"
        if console_token:
            payload = _request(url, sess, uid, console_token=console_token)
        else:
            payload = _request(url, sess, uid)
        if payload.get("success") is False:
            raise RuntimeError(f"账本接口失败 {url}: {payload.get('message')!r}")
        data = payload.get("data")
        items = data.get("items") if isinstance(data, dict) else None
        if not isinstance(items, list):
            raise RuntimeError(f"账本响应缺 data.items {url}: {payload!r:.160}")

        cut = False
        for item in items:
            if not isinstance(item, dict):
                continue
            if int(item.get("created_at") or 0) < since_ts:
                cut = True  # 已越过时间窗：后面都是更旧的行
                break
            rows.append(item)
        if cut or len(items) < page_size:
            return rows, False
    return rows, True


def fetch_model_rows_many(
    base: str,
    sess: str,
    uid: str,
    models: list[str],
    since_ts: int,
    *,
    page_size: int = 100,
    max_pages: int = 20,
    workers: int = DEFAULT_FETCH_WORKERS,
    console_token: str = "",
) -> tuple[list[dict], list[str]]:
    """多模型账本行受控并发拉取：(rows, truncated_models)。

    与「逐模型串行调用 fetch_model_rows 再合并」**逐行严格一致**——并发只改墙钟，
    不改结果（2026-11-18：console 单请求 3–5s，17 个模型串行 97s）：
      ① 各模型的请求互不共享状态（fetch_model_rows 每次调用自成一遍分页），
         所以按**输入 models 顺序**取 future 结果即得到与串行相同的归并序；
      ② 归并后再按行 id 去重（保留首次出现）、按 created_at 降序**稳定**排序
         （同 created_at 保留归并序 = 输入顺序）——排序与线程完成顺序无关；
      ③ truncated_models 按输入 models 顺序返回（重复模型也逐项保留）。

    任一模型抛错即整体上抛（AuthRequired 原样传递）：半截行集比失败更危险——少算的
    账会被下游读成「这个窗口没花钱」。workers<=0 → ValueError；workers==1 退化为串行。
    """
    if workers < 1:
        raise ValueError(f"workers 必须 >= 1，收到 {workers!r}")

    def _one(model: str) -> tuple[list[dict], bool]:
        if console_token:
            return fetch_model_rows(
                base,
                sess,
                uid,
                model,
                since_ts,
                page_size=page_size,
                max_pages=max_pages,
                console_token=console_token,
            )
        return fetch_model_rows(
            base, sess, uid, model, since_ts, page_size=page_size, max_pages=max_pages
        )

    if workers == 1 or len(models) <= 1:
        results = [_one(model) for model in models]
    else:
        with ThreadPoolExecutor(max_workers=workers) as pool:
            futures = [pool.submit(_one, model) for model in models]
            # 按提交顺序（= models 顺序）取结果：归并序由输入决定，与完成先后无关。
            results = [future.result() for future in futures]

    rows: list[dict] = []
    seen_keys: set[tuple] = set()
    truncated_models: list[str] = []
    for model, (model_rows, truncated) in zip(models, results):
        if truncated:
            truncated_models.append(model)
        for row in model_rows:
            row_model = str(row.get("model_name") or model)
            req_id = row.get("request_id")
            row_id = row.get("id")
            # A6API /api/log/self 按查询返回局部递增 id（1..N），不同模型间 id 必然碰撞；
            # 必须带 model 身份（有 request_id 时优先按 request_id+type+model 去重），
            # 避免首个模型把后续所有模型的账本行静默丢光。
            dedup_key: tuple | None = None
            if isinstance(req_id, str) and req_id.strip():
                dedup_key = ("req", row_model, req_id.strip(), row.get("type"))
            elif isinstance(row_id, (int, str)):
                dedup_key = ("id", row_model, row_id)
            if dedup_key is not None:
                if dedup_key in seen_keys:
                    continue
                seen_keys.add(dedup_key)
            rows.append(row)
    rows.sort(key=lambda row: int(row.get("created_at") or 0), reverse=True)
    return rows, truncated_models
