"""A6API 智能池的「首字延迟 / 出字吞吐」剔除面 — 纯函数，零网络、零时钟依赖。

## 为什么需要这一层

平台池策略只有**矩形数值门**（`max_ratio`、`min_cache_hit_rate_bps`、
`sort_strategy`、`min_ratio`）与**集合减**（用户级 `disable(channel, model)`）。
延迟与吞吐是**序数**属性，没有单调数值门可表达（`auto_pool_preview.items` 既不含
ttft 也不含 tps），所以它们只能落成成员资格。`price_asc` 又会系统性偏向慢渠道：
实测全库 Spearman(价格, ttft) = -0.15，deepseek 最便宜十分位的 ttft 中位数是其余
渠道的 2.2×。结论：这一层的正确职责是**尾部裁剪**（剔除「价格/缓存都合格但延迟
病态」的极少数），不是把池子整体变快——整族都慢只能换 `max_ratio` 或换模型。

## 判据（2026-11-23 用户裁定：不设硬阈值，只跟同模型比）

1. **零跨模型绝对阈值**。深度思考族首字 40–50s 是常态，`gpt-6.2-sol` 中位 4.8s 与
   `grok-4.7` 中位 12.8s 也不该同尺子。所有门槛都由**该模型自己的竞争圈分布**导出。
2. **竞争圈 = 该模型按缓存折合有效成本最便宜的 Top N（默认 20）**。基准取前 N 而不是
   全市场 200 行长尾：长尾里那些贵 5–50× 的渠道根本不参与选路，把它们算进「大众线」
   会把中位数抬高到失去意义。Top10/Top20 两个窗口都算并**都展示**，判据用 Top20。
3. **稳健 z（σ 单位）**：`σ = IQR / 1.349`（正态等价的稳健 σ）。不用 `median+MAD`：
   这份数据 `p75/p25` 达 2.9–3.6 且 `p50_ttft_ms` 是幂次分桶（12800ms 占
   gemini-4-argon 的 59%），MAD 在桶边界塌缩（gemini-4-neon MAD=640 vs IQR=3318），
   med+3×MAD 在 deepseek 算到 119s（形同不判）。`σ` 退化（IQR=0，整窗同桶）时退回
   `max(0.1×median, 100ms)` 并标 `degenerate`。
4. **封禁 = 绝对离群 AND 相对劣化**（两条腿都是分布量，无硬阈值）：
   `z ≥ Z_BLOCK(5)` **且** `ttft ≥ 2.5 × 中位`。前者是「离群到什么程度」，后者是
   「偏离大众线百分之多少」——用户原话「偏离平均水平百分之多少就干掉」。实测
   2.5× 是「离谱」与「只是偏慢」的分界：deepseek 池里 7.9s（2.1×中位）不该动，
   18.2s（4.8×）与 76s（20×）才是病态。解封线 `MEDIAN_RELEASE_MULT = 1.5`
   （滞回带 2.5×→1.5×）。
5. **TPS 只做对称的窄臂**：`z_tps ≤ -Z_BLOCK` **且** `tps ≤ 中位/1.5`，且 tps 基线可靠
   （n ≥ 8、覆盖 ≥ 20%）。理由：`throughput_tps` 是 24h 均值、平台明说「非流式等待
   也算在内」，多数 TPS 赤字来自流量构成而非渠道缺陷；实测 Spearman(ttft, tps) 全局
   0.03、分模型 -0.40~+0.51 → 二者近似正交，值得一条窄臂，但不值得普遍门槛。
6. **掺水只记录不处理**：`z ≤ -Z_SUSPECT(3)` 且比中位快 1.5× 以上 → 标 `suspect`
   （可能是伪造首字），写进决策台账与报告，**不进黑名单**。首字异常好本身不伤害用户。
7. **确认**：边界区一次误测不落封禁——要**平台重新测量**（`last_sample_at` 前进）后
   仍然离群才写；`z ≥ 2×Z_BLOCK(10)` 的单次极端值免确认。
8. **爆炸半径**：黑名单无平台 TTL、账号级、影响该 token 的所有机器。池下限
   `# 池下限：留 4 条。比 5 少 1 的好处是「池宽 5 时也能干掉那条慢的」——下一轮
# route-pin 的「池太窄就放宽 1–2 条」会把池补回 5–7（2026-11-23 用户规则 1/3）。
# 空池比慢渠道更糟，所以硬下限 3（极端离群）不变。
TTFT_POOL_MIN_KEEP = 4`（成员 ≤5 不写）、每模型已封占比
   `> TTFT_MAX_BLOCK_SHARE(60%)` 本轮停写、每轮最多 `TTFT_MAX_BLOCKS_PER_RUN = 2` 条
   （由调用方按**账号级** createdAt 节流）。
9. **解封 = 读匿名市场统计**（2026-11-23 用户裁定：不自己测、不花钱）。硬事实：被
   disable 的渠道会从**账号面** `channels/search` 整行消失（它强制
   `include_user_disabled: false`），但**匿名面** `public/channels/search` 照常返回
   它（前端未登录走的就是这个端点，`anonymous: true`），且带别人流量汇总的
   `p50_ttft_ms / sample_count / last_sample_at`。所以「它恢复了没有」能被直接观测：
   行存在 + 样本新鲜 + 首字 `z ≤ Z_RELEASE(2)` **且** `≤ MEDIAN_RELEASE_MULT(1.5)×中位`
   → `restore`。封禁线是 `5σ 且 2.5×中位`，解封线是 `2σ 且 1.5×中位`，中间是滞回带，
   同一份测量不可能同时命中两条，所以不会「放→封→放」抖动。
   不需要观察者账号、不需要自测请求、不需要退避计数。
"""

from __future__ import annotations

import math
import re
from typing import Any, Iterable, Mapping, Sequence

# ── 证据资格 ────────────────────────────────────────────────────────────────
TTFT_MIN_SAMPLES = 20
# 样本新鲜度：平台约 6h 刷新一次测量，12h 已覆盖两个刷新周期。更老的样本
# （旧 24h 窗）可能横跨渠道换池/限流，会把已消失的慢态当现状读。
TTFT_SAMPLE_MAX_AGE_S = 12 * 3600
# 写入门：快照比这更老就不写（快照刷新周期 6h；更老 = 观测与决策脱节）
TTFT_SNAPSHOT_MAX_AGE_S = 6 * 3600
# 判据（全部是分布量，无跨模型绝对阈值）
# 最少行数：n=5 时 σ 只由两个次序统计量（中位/P25）决定，一条新样本就能把 z
# 翻过封禁线；n=8 后每条样本的杠杆率足够低，单次误测不再产生封禁。
TTFT_MIN_MODEL_ROWS = 8
Z_BLOCK = 5.0               # 封禁：离群 σ 数
Z_RELEASE = 2.0             # 解封：回到大众线以内
Z_SUSPECT = 3.0             # 掺水怀疑（更好侧离群）：只记录
MEDIAN_BLOCK_MULT = 2.5     # 封禁：至少比中位慢 150%（2.5×）——「偏离大众线很多」

SUSPECT_FAST_MULT = 2.0     # 掺水：比中位快 2× 以上
TPS_REL_DIV = 1.5           # 吞吐腿：tps ≤ 中位 / 1.5
BODY_SLOW_ABS_TPS = 10.0    # 极端低吞吐硬底（<10 tps 且 ≤ 中位/3）：仅剔除真正卡死渠道，不误杀 15-20 tps 低价渠
BODY_SLOW_REL_DIV = 3.0
# 竞争圈窗口（市场原生 `price_asc` 排序的前 N 个在售渠道）。用户口径：取前 30 或
# 前 50 条算统计特征——窗口太小（旧 20、更早的「池成员」）会被少数变数主导。
BASELINE_TOP_N = 30
BASELINE_TOPS = (10, 20, 30, 50)
MARKET_DEFAULT_TOP = 30
SIGMA_FLOOR_RATIO = 0.1
SIGMA_FLOOR_MS = 100.0
TTFT_QUANTUM_MS = 1000
TTFT_CENSOR_BUCKET_MS = 12_800
# 桶标记：平台 p50_ttft_ms 的幂次格点（实测 400/800/1600/3200/4800/6400/9600/12800）
TTFT_QUANT_BUCKETS_MS = (400, 800, 1600, 2400, 3200, 4800, 5333, 6400, 9600, 12_800)
# 吞吐基线的可靠性门槛（覆盖不足 → 吞吐腿失效）
TTFT_MIN_TPS_ROWS = 8
TPS_MIN_COVERAGE = 0.2
# 池下限与爆炸半径。极端离群（z ≥ EXTREME_Z_MULT×Z_BLOCK）允许裁得更深：
# 池只有 5 条时，一条 18s（4.8×中位、z=30）留在池里比少一条更糟。
# 池下限：留 4 条。比 5 少 1 的好处是「池宽 5 时也能干掉那条慢的」——下一轮
# route-pin 的「池太窄就放宽 1–2 条」会把池补回 5–7（2026-11-23 用户规则 1/3）。
# 空池比慢渠道更糟，所以硬下限 3（极端离群）不变。
TTFT_POOL_MIN_KEEP = 4
TTFT_POOL_MIN_KEEP_HARD = 3
TTFT_MAX_BLOCKS_PER_RUN = 2
TTFT_MAX_BLOCK_SHARE = 0.6
TTFT_WARN_BLOCK_SHARE = 0.4
# 确认
EXTREME_Z_MULT = 2.0        # z ≥ 10σ → 单次即可封（免「重新测量」确认）
PENDING_TTL_S = 24 * 3600
# 三通道候选门（用户口径）：价格「优中选优」、缓存命中率同样取前百分之多少、
# 首字不得落在最差的百分之多少。软门 = 硬门 + SOFT_MARGIN，用来扩充候选池条数。
PRICE_PCT_HARD = 0.35
CACHE_PCT_HARD = 0.40
TTFT_PCT_HARD = 0.75
TTFT_PCT_SOFT_CAP = 0.85    # 软门不得把首字放宽到最差 15% 以后
SOFT_MARGIN = 0.15
# 覆盖池目标 TOP 3–5；更长的名单是 --candidate-top 的观测面职责。
CANDIDATE_TOP = 5
# 候选打分里缺失百分位的权重：0.75 而不是 0.5（三个百分位之和，越小越好）。
# 取 >0.5 是为了让「没有证据」不排在有证据的条目之前——0.5 等于默认它处于中游。
CANDIDATE_MISSING_PCT_WEIGHT = 0.75
# 解封数据源（唯一）：匿名市场面 `GET /api/marketplace/public/channels/search`
# —— 前端未登录时（bundle 里 `vt()` 为假）就走它，`anonymous: true`，无需任何凭据。
# 它与账号面 `channels/search` 的差别只有一条：**不按提问账号的黑名单过滤**
# （账号面会加 `include_user_disabled: false`）。实测主账号封掉的 deepseek 渠道
# （2495/6220/7288/6940/7076）在账号面 192 行里 0 条可见，匿名面第一页全部可见，
# 且带 p50_ttft_ms / throughput_tps / sample_count / last_sample_at。
# 所以解封既不需要观察者账号、也不需要自测请求：读别人流量汇总出的市场统计即可。
TTFT_RELEASE_MAX_AGE_S = 24 * 3600   # 解封：样本必须够新（last_sample_at 新鲜度）
TTFT_RELEASE_MIN_SAMPLES = 20        # 解封：市场样本数下限（与 TTFT_MIN_SAMPLES 同源）
MEDIAN_RELEASE_MULT = 1.5            # 解封：首字不超过中位 1.5×（滞回带 2.5×→1.5×）
# 只读建议面的绝对参考（仅 suggestion_factor 缺逐模型中位时的回退）
TTFT_PENALTY_REF_MS = 8000
# 平台 `reason` 前缀（与 auto-quarantine 分开：两条链路各自可独立释放）
REASON_PREFIX = "auto-latency:v1"

_REASON_RE = re.compile(
    r"^auto-latency:v1;ts=(?P<ts>\d+);ttft=(?P<ttft>\d+);thr=(?P<thr>\d+)"
    r"(?:;tps=(?P<tps>\d+))?(?:;arm=(?P<arm>[a-z_]+))?"
    r"(?:;att=(?P<att>\d+))?$")


def _int(value: Any) -> int | None:
    if isinstance(value, bool) or not isinstance(value, (int, float)):
        return None
    if not math.isfinite(float(value)):
        return None
    return int(value)


def _num(value: Any) -> float | None:
    if isinstance(value, bool) or not isinstance(value, (int, float)):
        return None
    out = float(value)
    return out if math.isfinite(out) else None


def quality_conflict(row: Mapping[str, Any]) -> bool:
    """该行的两次探针互相矛盾（首字 > 整请求耗时）→ 不可信。

    实测 359/2091 行满足 `p50_ttft_ms > recent_p50_ms`。这类行既不进分布基线，
    也不作封禁证据（等下一次一致测量）。
    """
    ttft = _int(row.get("p50_ttft_ms"))
    total = _int(row.get("recent_p50_ms"))
    return ttft is not None and total is not None and total > 0 and ttft > total


def ttft_ms(row: Mapping[str, Any]) -> int | None:
    """该快照行的有效首字延迟（ms）；证据不合格 → None（= unknown，不判快也不判慢）。"""
    value = _int(row.get("p50_ttft_ms"))
    if value is None or value <= 0:
        return None
    if quality_conflict(row):
        return None
    samples = _int(row.get("sample_count"))
    if samples is None or samples < TTFT_MIN_SAMPLES:
        return None
    sample_at = _int(row.get("last_sample_at"))
    observed_at = _int(row.get("observed_at"))
    if sample_at is None or observed_at is None or sample_at <= 0 or observed_at <= 0:
        return None
    if sample_at > observed_at + 60:
        return None  # 样本时刻晚于抓取时刻（坏行/时区错档）：不可信
    if observed_at - sample_at > TTFT_SAMPLE_MAX_AGE_S:
        return None
    return value


def effective_ttft_ms(row: Mapping[str, Any]) -> tuple[int | None, bool]:
    """统一评分用的首字延迟（ms, 是否为冲突下界）。

    常规行直接返回 `(ttft_ms(row), False)`；当 `p50_ttft_ms > recent_p50_ms`（探针冲突）
    但样本量与新鲜度均合格时，取 `min(p50_ttft_ms, recent_p50_ms)` 作为不可辩驳的延迟下界
    ——绝不误伤快渠道，同时堵住 39s/71s 慢渠道借冲突拿 `ttft_factor=1.0` 免罪金牌的漏洞。
    """
    clean = ttft_ms(row)
    if clean is not None:
        return clean, False
    if not quality_conflict(row):
        return None, False
    samples = _int(row.get("sample_count"))
    if samples is None or samples < TTFT_MIN_SAMPLES:
        return None, False
    sample_at = _int(row.get("last_sample_at"))
    observed_at = _int(row.get("observed_at"))
    if sample_at is None or observed_at is None or sample_at <= 0 or observed_at <= 0:
        return None, False
    if sample_at > observed_at + 60 or observed_at - sample_at > TTFT_SAMPLE_MAX_AGE_S:
        return None, False
    ttft = _int(row.get("p50_ttft_ms"))
    recent = _int(row.get("recent_p50_ms"))
    vals = [v for v in (ttft, recent) if v is not None and v > 0]
    return (min(vals), True) if vals else (None, False)


def conflicted_recent_ms(row: Mapping[str, Any]) -> int | None:
    """两次探针互相矛盾时，取**较慢**的那个作为保守证据（宁可封慢的）。

    `p50_ttft_ms > recent_p50_ms` 实测 359/2091 行：这类行原本一律 unknown（既不判快
    也不判慢），结果是一个真实首字 53.6s 的渠道（ttft=53659 > recent=26465）稳定留在
    池里——保护数据质量变成了保护慢渠道。这里改成：冲突时用两者较大值参与判据，
    并要求更强的确认（普通「平台重新测量」通过后才写）。`recent_p50_ms` 是整请求
    耗时，比 TTFT 大，所以这一臂只会更保守，不会误放。
    """
    ttft = _int(row.get("p50_ttft_ms"))
    recent = _int(row.get("recent_p50_ms"))
    if not quality_conflict(row):
        return None
    values = [v for v in (ttft, recent) if v is not None and v > 0]
    return max(values) if values else None


def recent_p50_ms(row: Mapping[str, Any]) -> int | None:
    """该快照行的有效近期整请求耗时（ms）；样本量/新鲜度同 ttft_ms，避免滞后 p50 掩盖慢退化。"""
    value = _int(row.get("recent_p50_ms"))
    if value is None or value <= 0:
        return None
    samples = _int(row.get("sample_count"))
    if samples is None or samples < TTFT_MIN_SAMPLES:
        return None
    sample_at = _int(row.get("last_sample_at"))
    observed_at = _int(row.get("observed_at"))
    if sample_at is None or observed_at is None or sample_at <= 0 or observed_at <= 0:
        return None
    if sample_at > observed_at + 60:
        return None
    if observed_at - sample_at > TTFT_SAMPLE_MAX_AGE_S:
        return None
    return value


def tps(row: Mapping[str, Any]) -> float | None:
    """该快照行的有效吞吐（token/s）；不合格 → None（unknown：不判慢，也不算快）。"""
    value = _num(row.get("throughput_tps"))
    if value is None or value <= 0:
        return None
    return value


def quantile(values: Sequence[float], q: float) -> float:
    """近邻序分位（确定性；不插值，避免浮点边界抖动）。"""
    ordered = sorted(float(v) for v in values)
    if not ordered:
        raise ValueError("quantile 需要至少一个值")
    index = max(0, math.ceil(float(q) * len(ordered)) - 1)
    return ordered[min(index, len(ordered) - 1)]


def p25(values: Sequence[float]) -> float:
    return quantile(values, 0.25)


def median(values: Sequence[float]) -> float:
    return quantile(values, 0.5)


def iqr(values: Sequence[float]) -> float:
    return quantile(values, 0.75) - quantile(values, 0.25)


def is_censored(value: int | None) -> bool:
    """平台分桶值（「≥12.8s」）：报告要标注，不能当精确测量读。"""
    return value is not None and int(value) == TTFT_CENSOR_BUCKET_MS


def robust_sigma(values: Sequence[float], *,
                 floor_ratio: float = SIGMA_FLOOR_RATIO,
                 floor: float = SIGMA_FLOOR_MS) -> tuple[float, bool]:
    """**下侧**稳健 σ 与退化标记：`σ = (中位 − P25) / 0.674`（正态下半侧等价）。

    为什么只用下半侧：剔除面要判的是**慢**侧离群，而慢渠道本身就在窗口里——
    用全宽 IQR 会被慢尾自己撑大（实测「池内 3/8 是 60s」时 z(60s)=1.35，完全不判），
    慢渠道越多尺度越松 = 自证合理。下半侧由「正常的那批」决定，慢尾再重也不影响。
    注意这是**相对基线**（竞争圈内），不是绝对 SLA：深度思考族整窗 70s 时 σ 也由
    它们自己的下半侧决定，76s 仍然 z≈0.6 —— 符合「不与别的模型比」。

    σ ≤ 0（整窗落在同一个平台桶、下半侧无展布）→ 退回 `max(floor_ratio×中位, floor)`
    并标记退化（此时任何非中位值都算强离群，与桶值粗粒度一致）。
    """
    if not values:
        return 0.0, True
    low = float(median(values)) - float(p25(values))
    if low > 0:
        return low / 0.674, False
    raw = max(floor_ratio * median(values), floor)
    return raw, True


def robust_z(value: float | None, stats: Mapping[str, Any]) -> float | None:
    """值相对窗口分布的 σ 数；分布不可用或值未知 → None。"""
    if value is None:
        return None
    center = stats.get("median_ms")
    sigma = stats.get("sigma_ms")
    if center is None or not sigma or float(sigma) <= 0:
        return None
    return (float(value) - float(center)) / float(sigma)


def price_ratio(row: Mapping[str, Any]) -> float | None:
    """平台价格倍率（`realtime_ratio_usd`）——就是 `sort_strategy=price_asc` 的排序键。

    缺失时回退到裸输入价（同向：越小越便宜）；都不可评 → None（排最后，不进窗口）。
    这里刻意**不**用「缓存折合有效成本」排序：用户要的是「原生按价格排序的大池子」，
    而平台选路用的就是价格倍率；用折合成本会改变前 20 的成员，基线就不再是竞争圈。
    """
    ratio = _num(row.get("realtime_ratio_usd"))
    if ratio is not None and ratio > 0:
        return ratio
    price = _num(row.get("input_price_micros"))
    if price is not None and price > 0:
        return price / 1_000_000
    return None


def cache_hit_bps(row: Mapping[str, Any]) -> float | None:
    """24h 缓存命中率（bps）：只用于展示「同价位竞争圈的缓存中位」。"""
    value = _num(row.get("cache_hit_rate_24h"))
    if value is None or value < 0:
        return None
    return value


def _window_stats(values: Sequence[float], tps_values: Sequence[float],
                  coverage_rows: int) -> dict[str, Any]:
    if not values:
        return {"known": 0, "median_ms": None, "sigma_ms": None, "degenerate": True,
                "p25_ms": None, "p75_ms": None, "iqr_ms": None}
    sigma, degenerate = robust_sigma(values)
    out: dict[str, Any] = {"known": len(values),
                           "p25_ms": round(p25(values), 1),
                           "median_ms": round(median(values), 1),
                           "p75_ms": round(quantile(values, 0.75), 1),
                           "iqr_ms": round(iqr(values), 1),
                           "sigma_ms": round(sigma, 1),
                           "degenerate": degenerate}
    if tps_values:
        tps_sigma, tps_degenerate = robust_sigma(tps_values, floor=1.0)
        out.update({"tps_median": round(median(tps_values), 2),
                    "tps_sigma": round(tps_sigma, 2),
                    "tps_degenerate": tps_degenerate,
                    "tps_known": len(tps_values)})
    else:
        out.update({"tps_median": None, "tps_sigma": None,
                    "tps_degenerate": True, "tps_known": 0})
    out["tps_reliable"] = (len(tps_values) >= TTFT_MIN_TPS_ROWS
                           and (len(tps_values) / max(1, coverage_rows)) >= TPS_MIN_COVERAGE)
    return out


def market_stats(rows: Iterable[Mapping[str, Any]], model: str,
                 top_n: int = MARKET_DEFAULT_TOP) -> dict[str, Any]:
    """市场面统计：该模型**全部在售渠道**，以及原生价格排序的前 top_n 条明细。

    用户口径：「把市场上所有模型的价格和供应商参数列出来，取前 30/50 的统计特征
    （平均值、缓存命中率、首字）」。这里只做统计与明细，**不做判定**——判定用
    `model_baseline` 的分布量。

    返回
      · total / priced —— 在售行数、可评价格行数
      · price_median / price_mean —— 价格倍率（`realtime_ratio_usd`）中位/均值
      · cache_median_bps / cache_mean_bps —— 24h 缓存命中率（仅有效行）
      · ttft_median_ms / ttft_mean_ms / known —— 有效 ttft 的中位/均值
      · sample —— 前 top_n 条：{channel_id, ratio, cache_bps, ttft_ms, tps,
        supplier, samples, conflict}
    """
    rows = [row for row in rows if isinstance(row, Mapping)
            and row.get("model_name") == model]
    priced: list[tuple[float, Mapping[str, Any]]] = []
    for row in rows:
        ratio = price_ratio(row)
        if ratio is not None:
            priced.append((ratio, row))
    # 价格升序；同价按 channel_id 决胜（确定性，不依赖快照顺序）
    priced.sort(key=lambda item: (item[0], _int(item[1].get("channel_id")) or 0))
    ratios = [ratio for ratio, _row in priced]
    cache_values = [v for v in (cache_hit_bps(row) for _, row in priced) if v is not None]
    ttft_values = [v for v in (ttft_ms(row) for _, row in priced) if v is not None]
    out: dict[str, Any] = {
        "model": model, "total": len(rows), "priced": len(priced),
        "price_median": round(median(ratios), 6) if ratios else None,
        "price_mean": round(sum(ratios) / len(ratios), 6) if ratios else None,
        "cache_median_bps": round(median(cache_values), 1) if cache_values else None,
        "cache_mean_bps": (round(sum(cache_values) / len(cache_values), 1)
                           if cache_values else None),
        "ttft_median_ms": round(median(ttft_values), 1) if ttft_values else None,
        "ttft_mean_ms": (round(sum(ttft_values) / len(ttft_values), 1)
                         if ttft_values else None),
        "known": len(ttft_values), "sample": []}
    for ratio, row in priced[:top_n]:
        out["sample"].append({
            "channel_id": _int(row.get("channel_id")),
            "ratio": ratio,
            "cache_bps": cache_hit_bps(row),
            "ttft_ms": ttft_ms(row),
            "tps": tps(row),
            "samples": _int(row.get("sample_count")),
            "conflict": quality_conflict(row),
            "supplier": row.get("supplier_name") or row.get("brand") or "—",
        })
    return out


def model_baseline(rows: Iterable[Mapping[str, Any]], model: str,
                   top_n: int = BASELINE_TOP_N) -> dict[str, Any]:
    """竞争圈基线：市场原生 `price_asc` 排序的**前 top_n 个在售渠道**的分布。

    窗口刻意取**市场行**而不是平台池成员：池成员只有 3–8 条，中位与 σ 会被单条
    变数主导（用户：「只从我们选样的几个里面取，太容易出变数」）。平台按价格排序
    选池，所以「同价位竞争圈」才是它真正的对手集。

    返回
      · window ∈ {"top{n}", "all"}、window_size —— 实际参与统计的行数
      · median_ms / p25_ms / p75_ms / iqr_ms / sigma_ms / degenerate —— ttft 分布
      · price_median / cache_median_bps —— 该窗口的价格与缓存中位（展示用）
      · tps_median / tps_sigma / tps_reliable —— 吞吐分布
      · windows —— {10,20,30,50} 各窗口的统计（展示用）
      · threshold_ms —— `中位 + Z_BLOCK × σ`（展示「5σ 线」与 reason 归档）
      · market —— `market_stats`（全部在售 + 前 N 条明细）
    """
    rows = [row for row in rows if isinstance(row, Mapping)
            and row.get("model_name") == model]
    priced: list[tuple[float, Mapping[str, Any]]] = []
    for row in rows:
        ratio = price_ratio(row)
        if ratio is not None:
            priced.append((ratio, row))
    priced.sort(key=lambda item: (item[0], _int(item[1].get("channel_id")) or 0))
    out: dict[str, Any] = {"model": model, "rows": len(rows), "known": 0,
                           "censored": 0, "window": "all", "window_size": 0,
                           "threshold_ms": None, "median_ms": None,
                           "p25_ms": None, "p75_ms": None, "iqr_ms": None,
                           "sigma_ms": None, "degenerate": True,
                           "price_median": None, "cache_median_bps": None,
                           "tps_median": None, "tps_sigma": None,
                           "tps_known": 0, "tps_reliable": False, "windows": {},
                           "market": market_stats(rows, model)}
    if not priced:
        return out
    for n in BASELINE_TOPS:
        window_rows = [row for _ratio, row in priced[:n]]
        values = [v for v in (ttft_ms(row) for row in window_rows) if v is not None]
        tps_values = [v for v in (tps(row) for row in window_rows) if v is not None]
        out["windows"][n] = _window_stats(values, tps_values, len(window_rows))
    # 窗口样本：先按价格取前 N；有效 ttft 不足就继续扩（40/80/160…），仍不足才用
    # 全部可评行。空基线 = 零保护，比「窗口略大」更糟。
    window_rows = [row for _ratio, row in priced[:top_n]]
    values = [v for v in (ttft_ms(row) for row in window_rows) if v is not None]
    if len(values) < TTFT_MIN_MODEL_ROWS:
        for n in (top_n * 2, top_n * 4, top_n * 8, len(priced)):
            window_rows = [row for _ratio, row in priced[:n]]
            values = [v for v in (ttft_ms(row) for row in window_rows) if v is not None]
            if len(values) >= TTFT_MIN_MODEL_ROWS:
                out["window"] = f"top{n}"
                break
        else:
            out["window"] = "all"
    else:
        out["window"] = f"top{top_n}"
    # 截断桶污染防护（2026-11-26 DeepSeek 复盘）：若 top30 便宜端因大量 12.8s 平台截断桶
    # 被拖高到 median == TTFT_CENSOR_BUCKET_MS（≥25% 截断），导致 2.5×中位抬到 32s 放跑
    # 17–31s 慢渠道，而全市场同模型真实中位数明显更低，则退用全市场可评行作基线。
    # 深度思考族（全市场本身也 ≥12.8s，如 grok-4.7）不受影响。
    if (len(values) >= TTFT_MIN_MODEL_ROWS
            and out["window"] != "all"
            and is_censored(int(round(median(values))))
            and (sum(1 for v in values if is_censored(v)) / len(values)) >= 0.25):
        all_rows = [row for _ratio, row in priced]
        all_values = [v for v in (ttft_ms(row) for row in all_rows) if v is not None]
        if len(all_values) >= TTFT_MIN_MODEL_ROWS and median(all_values) < median(values):
            window_rows = all_rows
            values = all_values
            out["window"] = "all"
    tps_values = [v for v in (tps(row) for row in window_rows) if v is not None]
    out["window_size"] = len(window_rows)
    out["censored"] = sum(1 for v in values if is_censored(v))
    window_slice = priced if out["window"] == "all" else priced[:len(window_rows)]
    ratios = [ratio for ratio, _row in window_slice]
    cache_values = [v for v in (cache_hit_bps(row) for row in window_rows) if v is not None]
    stats = _window_stats(values, tps_values, len(window_rows))
    out.update(stats)
    recent_values = [v for v in (recent_p50_ms(row) for row in window_rows) if v is not None]
    if len(recent_values) >= TTFT_MIN_MODEL_ROWS:
        rec_sigma, rec_deg = robust_sigma(recent_values)
        out.update({
            "recent_known": len(recent_values),
            "recent_median_ms": round(median(recent_values), 1),
            "recent_sigma_ms": round(rec_sigma, 1),
            "recent_degenerate": rec_deg,
            "recent_reliable": True,
        })
    else:
        out.update({
            "recent_known": len(recent_values),
            "recent_median_ms": None,
            "recent_sigma_ms": None,
            "recent_degenerate": True,
            "recent_reliable": False,
        })
    if ratios:
        out["price_median"] = round(median(ratios), 6)
    if cache_values:
        out["cache_median_bps"] = round(median(cache_values), 1)
    # 判据不可用（< TTFT_MIN_MODEL_ROWS 条有效 ttft）→ 保持 threshold None = 零写
    if len(values) < TTFT_MIN_MODEL_ROWS:
        return out
    out["threshold_ms"] = int(round(
        float(stats["median_ms"]) + Z_BLOCK * float(stats["sigma_ms"])))
    return out


def verdict(ttft: int, tps_value: float | None, base: Mapping[str, Any]
            ) -> str | None:
    """单渠道判定臂：`slow` / `body_slow`；不满足 → None。

    两条腿都是分布量（无跨模型绝对阈值）：
      · `slow`：`z ≥ Z_BLOCK` **且** `ttft ≥ 1.5×中位`（离群 + 偏离幅度）
      · `body_slow`：`z_tps ≤ -Z_BLOCK` **且** `tps ≤ 中位/1.5`（tps 基线需可靠）
    """
    z = robust_z(ttft, base)
    center = base.get("median_ms")
    if z is not None and center and float(center) > 0:
        if z >= Z_BLOCK and ttft >= MEDIAN_BLOCK_MULT * float(center):
            return "slow"
    if base.get("tps_reliable") and tps_value is not None:
        tps_median = base.get("tps_median")
        tps_sigma = base.get("tps_sigma")
        tps_f = float(tps_value)
        if tps_median and float(tps_median) > 0:
            med_f = float(tps_median)
            if tps_f < BODY_SLOW_ABS_TPS and tps_f <= med_f / BODY_SLOW_REL_DIV:
                return "body_slow"
            if tps_sigma and float(tps_sigma) > 0:
                tps_z = (tps_f - med_f) / float(tps_sigma)
                if tps_z <= -Z_BLOCK and tps_f <= med_f / TPS_REL_DIV:
                    return "body_slow"
    return None


def verdict_recent(recent_val: int | None, base: Mapping[str, Any]) -> str | None:
    """同模型近期整请求耗时（recent_p50_ms）的相对离群判定（零跨模型绝对阈值）。"""
    if recent_val is None or not base.get("recent_reliable"):
        return None
    center = _num(base.get("recent_median_ms"))
    sigma = _num(base.get("recent_sigma_ms"))
    if not center or center <= 0 or not sigma or sigma <= 0:
        return None
    z = (float(recent_val) - center) / sigma
    if z >= Z_BLOCK and float(recent_val) >= MEDIAN_BLOCK_MULT * center:
        return "recent_slow"
    return None


def is_suspect(ttft: int, base: Mapping[str, Any]) -> bool:
    """首字**异常优于**竞争圈（可能掺水/伪造）：只记录，绝不封。"""
    z = robust_z(ttft, base)
    center = base.get("median_ms")
    if z is None or not center or float(center) <= 0:
        return False
    return z <= -Z_SUSPECT and ttft <= float(center) / SUSPECT_FAST_MULT


def pool_vetoes(rows: Iterable[Mapping[str, Any]], model: str,
                members: Iterable[int], *,
                threshold_ms: int | None = None,
                base: Mapping[str, Any] | None = None) -> dict[str, Any]:
    """池内成员的延迟/吞吐剔除决议（纯函数，不写平台）。

    members = 当前池成员（`pool_preview.platform_members(sub)`：手动池读
    `sub.channels` 并过滤 `removed_at`；自动池读平台 `auto_pool_preview` 命中集，
    与 `preview.matched_count` 精确相等）。只有池内成员会被剔除：市场里没进池的慢
    渠道不影响选路，给它挂黑名单只会污染账号面。逐条按 ttft 降序施加，剩
    `TTFT_POOL_MIN_KEEP` 条即停（`suppressed` 记被池下限拦下的）。
    """
    stats = dict(base) if base is not None else model_baseline(rows, model)
    if threshold_ms is not None:
        stats["threshold_ms"] = threshold_ms
    by_channel: dict[int, int] = {}
    tps_by_channel: dict[int, float] = {}
    sample_by_channel: dict[int, int] = {}
    for row in rows:
        if not isinstance(row, Mapping) or row.get("model_name") != model:
            continue
        channel = _int(row.get("channel_id"))
        t = ttft_ms(row)
        if channel is None or channel <= 0 or t is None:
            continue
        by_channel[channel] = t
        sample_at = _int(row.get("last_sample_at"))
        if sample_at:
            sample_by_channel[channel] = sample_at
        v = tps(row)
        if v is not None:
            tps_by_channel[channel] = v
    member_ids = sorted({int(m) for m in members})
    out: dict[str, Any] = {"threshold_ms": stats.get("threshold_ms"),
                           "members": len(member_ids), "vetoes": [],
                           "suppressed": [], "unknown": [], "suspects": [],
                           "baseline": stats, "sample_at": {}}
    conflict_by_channel: dict[int, int] = {}
    conflict_rows: dict[int, Mapping[str, Any]] = {}
    recent_by_channel: dict[int, int] = {}
    for row in rows:
        if not isinstance(row, Mapping) or row.get("model_name") != model:
            continue
        cid = _int(row.get("channel_id"))
        if cid is None or cid <= 0:
            continue
        rec_val = recent_p50_ms(row)
        if rec_val is not None:
            recent_by_channel[cid] = rec_val
        recent = conflicted_recent_ms(row)
        if recent is None:
            continue
        conflict_by_channel[cid] = recent
        conflict_rows[cid] = row
    candidates = []
    for cid in member_ids:
        t = by_channel.get(cid)
        if t is None:
            # 证据冲突：用两者较慢值判，命中记 conflict_slow（要求平台重新测量确认）
            recent = conflict_by_channel.get(cid)
            if recent is not None:
                z = robust_z(recent, stats)
                center = stats.get("median_ms")
                if (z is not None and center and float(center) > 0
                        and z >= Z_BLOCK and recent >= MEDIAN_BLOCK_MULT * float(center)):
                    candidates.append({"channel_id": cid, "model": model,
                                       "ttft_ms": recent, "tps": None,
                                       "arm": "conflict_slow",
                                       "z": round(float(z), 2),
                                       "evidence": "max(ttft,recent)"})
            continue
        if is_suspect(t, stats):
            out["suspects"].append({"channel_id": cid, "model": model, "ttft_ms": t,
                                    "tps": tps_by_channel.get(cid),
                                    "z": round(robust_z(t, stats) or 0.0, 2)})
        arm = verdict(t, tps_by_channel.get(cid), stats)
        if arm is None:
            rec_val = recent_by_channel.get(cid)
            if verdict_recent(rec_val, stats) == "recent_slow" and rec_val is not None:
                rec_center = float(stats.get("recent_median_ms") or 0)
                rec_sigma = float(stats.get("recent_sigma_ms") or 1)
                rec_z = (float(rec_val) - rec_center) / rec_sigma
                candidates.append({"channel_id": cid, "model": model,
                                   "ttft_ms": max(t, rec_val),
                                   "tps": tps_by_channel.get(cid),
                                   "arm": "recent_slow",
                                   "z": round(float(rec_z), 2)})
            continue
        candidates.append({"channel_id": cid, "model": model, "ttft_ms": t,
                           "tps": tps_by_channel.get(cid), "arm": arm,
                           "z": round(robust_z(t, stats) or 0.0, 2)})
    candidates.sort(key=lambda row: (-row["ttft_ms"], row["channel_id"]))
    out["unknown"] = [cid for cid in member_ids if cid not in by_channel]
    out["sample_at"] = sample_by_channel
    # 池下限：空池比慢渠道更糟（「该模型未指定供应商」），下限是硬约束。
    # 分两档：极端离群（z≥10σ）可裁到 3 条，其余保留 5 条。
    # 单一剩余计数：两档下限必须**共享**同一个剩余池，否则「3 条极端 + 1 条普通」
    # 会各自吃自己的预算，总共裁掉 4 条（6 条池剩 2 条，击穿 3 条硬下限）。
    remaining = len(member_ids)
    for candidate in candidates:
        extreme = float(candidate.get("z") or 0) >= EXTREME_Z_MULT * Z_BLOCK
        floor = TTFT_POOL_MIN_KEEP_HARD if extreme else TTFT_POOL_MIN_KEEP
        if remaining > floor:
            out["vetoes"].append({**candidate, "extreme": True} if extreme else candidate)
            remaining -= 1
        else:
            out["suppressed"].append({**candidate, "why": "pool_floor"})
    return out


def encode_reason(ttft: int, threshold: int, *, ts: int,
                  tps_value: float | None = None, arm: str | None = None,
                  attempts: int | None = None) -> str:
    """黑名单 `reason`（自描述，跨机可读：写的时候的 ttft 与门槛都留档）。

    `att=<n>` 仅为兼容旧条目保留（曾用于试放退避）；解封已改为读匿名市场统计，
    不再依赖退避计数。
    """
    text = f"{REASON_PREFIX};ts={int(ts)};ttft={int(ttft)};thr={int(threshold)}"
    if tps_value is not None and tps_value > 0:
        text += f";tps={int(round(tps_value))}"
    if arm:
        text += f";arm={arm}"
    if attempts:
        text += f";att={int(attempts)}"
    return text


def parse_reason(reason: Any) -> dict[str, Any] | None:
    """黑名单条目的 latency reason → {ts, ttft_ms, threshold_ms, tps?, arm?}。"""
    match = _REASON_RE.match(str(reason or "").strip())
    if match is None:
        return None
    out: dict[str, Any] = {"ts": int(match.group("ts")),
                           "ttft_ms": int(match.group("ttft")),
                           "threshold_ms": int(match.group("thr"))}
    if match.group("tps") is not None:
        out["tps"] = float(match.group("tps"))
    if match.group("arm") is not None:
        out["arm"] = match.group("arm")
    if match.group("att") is not None:
        out["attempts"] = int(match.group("att"))
    return out


def delist_releases(blocks: Iterable[Mapping[str, Any]]) -> list[dict[str, Any]]:
    """该清理的条目：**挂牌真的下架了**（`still_listed == false`）。

    事实性、单向、不可能互踢：`still_listed` 由平台自己算，与「我们封没封」无关。
    """
    released: list[dict[str, Any]] = []
    for block in blocks:
        info = parse_reason(block.get("reason"))
        if info is None or block.get("still_listed") is not False:
            continue
        channel = _int(block.get("channel_id"))
        if channel is None or channel <= 0:
            continue
        released.append({"channel_id": channel,
                         "model": block.get("model_name"),
                         "reason": "delisted", "ttft_ms": info["ttft_ms"]})
    released.sort(key=lambda row: row["channel_id"])
    return released


def market_releases(rows: Iterable[Mapping[str, Any]], model: str,
                    blocks: Iterable[Mapping[str, Any]],
                    base: Mapping[str, Any], *, now: int) -> list[dict[str, Any]]:
    """按**匿名市场统计**判定哪些自动封禁应当解除（纯函数，不写平台）。

    数据源 = `public/channels/search` 的行（调用方传入；匿名、免费、别人流量汇总）。
    判据全部来自市场字段，且带滞回：

      · 行存在 —— 渠道还在市场里、仍在被调用（不是「没数据」冒充健康）
      · `last_sample_at` 在 `TTFT_RELEASE_MAX_AGE_S` 内 —— 证据是新的
      · `sample_count >= TTFT_RELEASE_MIN_SAMPLES` —— 样本量够
      · 首字回到大众线：`z <= Z_RELEASE(2σ)` **且** `<= MEDIAN_RELEASE_MULT(1.5)×中位`

    封禁线是 `5σ 且 2.5×中位`，解封线是 `2σ 且 1.5×中位`——两条腿都取 AND 才对称：
    中间是滞回带（1.5×–2.5×），同一份测量不可能同时被判慢与被判恢复，所以不会
    「放→封→放」每轮抖动；实测放开 OR 会把 13.4s（1.77×中位、z=+1.6）的渠道也放回。
    任一条不满足就不放：没有证据不等于恢复。
    """
    wanted: dict[int, Mapping[str, Any]] = {}
    for row in rows:
        if not isinstance(row, Mapping) or row.get("model_name") != model:
            continue
        cid = _int(row.get("channel_id"))
        if cid is not None and cid > 0:
            wanted[cid] = row
    center = _num(base.get("median_ms"))
    if not wanted or not center or center <= 0:
        return []
    out: list[dict[str, Any]] = []
    for block in blocks:
        if parse_reason(block.get("reason")) is None:
            continue
        channel = _int(block.get("channel_id"))
        if channel is None or channel <= 0:
            continue
        row = wanted.get(channel)
        if row is None:
            continue
        sample_at = _int(row.get("last_sample_at"))
        if sample_at is None or int(now) - sample_at > TTFT_RELEASE_MAX_AGE_S:
            continue
        samples = _int(row.get("sample_count")) or 0
        if samples < TTFT_RELEASE_MIN_SAMPLES:
            continue
        evidence = ttft_ms(row)
        if evidence is None:
            evidence = conflicted_recent_ms(row)
        if evidence is None:
            continue
        z = robust_z(float(evidence), base)
        healthy = (z is not None and z <= Z_RELEASE
                   and float(evidence) <= MEDIAN_RELEASE_MULT * center)
        if not healthy:
            continue
        out.append({"channel_id": channel,
                    "model": block.get("model_name") or model,
                    "reason": "market_recovered",
                    "ttft_ms": int(evidence),
                    "median_ms": int(center),
                    "z": round(float(z), 2) if z is not None else None,
                    "samples": samples,
                    "sample_at": sample_at})
    out.sort(key=lambda item: item["channel_id"])
    return out


# ── 统一综合分的两个速度/吞吐乘数（价格优先、速度有界次要：同价档优中选快，绝不反杀 1.6×+ 低价渠）──
# `channel_ranker.rank_candidates` 的 S = D/R × L_ttft × L_tps 用这两个函数算乘数；
# 它们**只**是 S 的有界微调因子，真正极端病态慢渠道由 `pathological_ttft`/`body_slow` 独立剔除。
# 无证据一律取 1（unknown：没有证据不等于慢，也不罚）。
TTFT_FACTOR_CAP = 1.35      # 慢首字惩罚上限（最多 +35%，防止 2×+ 高价渠靠快首字反超低价渠）
TTFT_FAST_FLOOR = 0.95      # 快首字奖励下限（最多 5% 加分）
TTFT_SOFT_MAX_MS = 20_000.0 # 正常响应宽容带上限（≤20s 且 ≤2.0×中位按温和 0.20 幂次，兼容深度推理与长上下文）
TTFT_SOFT_RATIO_MAX = 2.0
TTFT_SOFT_EXPONENT = 0.20
TTFT_SLOW_EXPONENT = 0.55   # 超出宽容带后平滑缓升至上限 1.35×
TTFT_FAST_EXPONENT = 0.10
TPS_FACTOR_CAP = 1.30       # 低吞吐相对惩罚上限（次线性封顶 1.30×，18 tps 便宜渠不被 190 tps 2.5× 贵渠反杀）
TPS_ABS_LOW_CAP = 1.45      # 绝对低吞吐（<10 tps）上限
TPS_LOW_ABS_THRESHOLD = 10.0
TPS_SLOW_EXPONENT = 0.25    # 低于中位改用次线性幂次 (med/v)^0.25，避免线性放大把速度权重盖过价格
TPS_FAST_FLOOR = 0.95       # 高吞吐奖励下限（最多 5% 加分）
TPS_FAST_EXPONENT = 0.10

def tps_evidence(row: Mapping[str, Any]) -> float | None:
    """吞吐证据：与 `ttft_ms` 同源同门槛（样本量、测量新鲜度、冲突行）。

    `tps()` 只做字段有效性检查；综合分要求「渠道样本够新」，所以这里再叠一层。
    任一条件不合格 → None（unknown，乘数取 1）。
    """
    value = tps(row)
    if value is None or quality_conflict(row):
        return None
    samples = _int(row.get("sample_count"))
    if samples is None or samples < TTFT_MIN_SAMPLES:
        return None
    sample_at = _int(row.get("last_sample_at"))
    observed_at = _int(row.get("observed_at"))
    if sample_at is None or observed_at is None or sample_at <= 0 or observed_at <= 0:
        return None
    if sample_at > observed_at + 60 or observed_at - sample_at > TTFT_SAMPLE_MAX_AGE_S:
        return None
    return value

def ttft_factor(value: float | None, median_ttft: float | None) -> float:
    """价格优先的双向首字速度乘数（有界两段式）：
    - 快于中位：至多 5% 奖励 `[0.95, 1.0]`；
    - 慢于中位但在正常宽容带内（≤ min(2.0×中位, 20s)）：温和 `ratio^0.20`；
    - 超出宽容带：缓升封顶 `1.35×`，确保速度只在近价档分胜负、绝不压过价格；任一未知 → 1。
    """
    if value is None or not median_ttft or float(median_ttft) <= 0:
        return 1.0
    v = float(value)
    if v <= 0:
        return 1.0
    med = float(median_ttft)
    ratio = v / med
    if ratio < 1.0:
        return max(TTFT_FAST_FLOOR, ratio ** TTFT_FAST_EXPONENT)
    soft_edge = min(TTFT_SOFT_RATIO_MAX, TTFT_SOFT_MAX_MS / med) if TTFT_SOFT_MAX_MS > med else 1.0
    if ratio <= soft_edge:
        return min(ratio ** TTFT_SOFT_EXPONENT, TTFT_FACTOR_CAP)
    base_at_edge = soft_edge ** TTFT_SOFT_EXPONENT
    return min(base_at_edge * ((ratio / soft_edge) ** TTFT_SLOW_EXPONENT), TTFT_FACTOR_CAP)


def tps_factor(value: float | None, median_tps: float | None, *,
               reliable: bool) -> float:
    """价格优先的双向吞吐乘数：高于中位至多 5% 奖励 `[0.95, 1.0]`，低于中位次线性 `(中位/tps)^0.25` 封顶 `1.30×`；`<10 tps` 封顶 `1.45×`。"""
    if not reliable or value is None or value <= 0 or not median_tps or median_tps <= 0:
        return 1.0
    v = float(value)
    med = float(median_tps)
    if v >= med:
        return max(TPS_FAST_FLOOR, (med / v) ** TPS_FAST_EXPONENT)
    rel_pen = min((med / v) ** TPS_SLOW_EXPONENT, TPS_FACTOR_CAP)
    if v < TPS_LOW_ABS_THRESHOLD:
        abs_pen = min((TPS_LOW_ABS_THRESHOLD / max(1.0, v)) ** 0.40, TPS_ABS_LOW_CAP)
        return max(rel_pen, abs_pen)
    return rel_pen

def latency_factor(ttft: int | None) -> float:
    """**绝对**延迟惩罚（旧口径）：成本 × max(1, (ttft/8000ms)²)。不封顶。

    unknown（None）→ 1.0（中性）。8s 以下不罚；12.8s → 2.56×；76s → 90×。
    封顶 4× 会让「便宜 4.5× 但首字 76s」的渠道仍然排进建议前三（2026-11-23 实测）。
    """
    if ttft is None:
        return 1.0
    ratio = max(float(ttft), 0.0) / float(TTFT_PENALTY_REF_MS)
    return max(ratio * ratio, 1.0)


def suggestion_factor(ttft: int | None, median_ttft: float | None,
                      tps_value: float | None, median_tps: float | None) -> float:
    """**只读建议面**的逐模型惩罚因子（绝不写平台）。

    `max(1, (ttft/median_ttft)²) × max(1, median_tps/tps)`

    · 逐模型相对：不吃「跨模型绝对参考值」的亏（grok-4.7 中位 12.8s 与
      gpt-6.2-sol 中位 4.8s 不该同尺子）。
    · 两个因子都不封顶（封顶 = 让 76s / 1.6tps 的渠道重回建议前三）。
    · unknown 一律中性（没有证据不等于快，也不罚）。
    · 缺逐模型中位数时回退到 `latency_factor`（绝对口径），保证纯函数可用。
    """
    if ttft is None:
        return 1.0
    if not median_ttft or median_ttft <= 0:
        return latency_factor(ttft)
    ratio = max(float(ttft) / float(median_ttft), 1.0)
    factor = ratio * ratio
    if tps_value is not None and tps_value > 0 and median_tps and median_tps > 0:
        factor *= max(float(median_tps) / float(tps_value), 1.0)
    return factor


def plan_model(rows: Iterable[Mapping[str, Any]], model: str,
               members: Iterable[int], blocks: Iterable[Mapping[str, Any]], *,
               now: int, observed_at: int | None = None,
               threshold_ms: int | None = None,
               pending: Mapping[str, Any] | None = None,
               release_rows: Iterable[Mapping[str, Any]] | None = None,
               release_base: Mapping[str, Any] | None = None,
               ) -> dict[str, Any]:
    """单模型的完整延迟治理决议（纯函数；写平台在调用方）。

    返回
      · median / sigma / windows —— 竞争圈分布（展示面直接打印）
      · effective_mult —— `threshold_ms / median_ms`（四舍五入 2 位；中位无效 →
        None）。门槛是 max(中位+5σ, 2.5×中位) 的派生量，实际有效倍数随分布漂移
        （实测 1.87×–5.17×），报告用它说明「这条线今天到底是多少倍」。
      · members / vetoes / suppressed / unknown / suspects —— 池内决议
      · to_block —— 可写的 disable（过确认窗、未被封、未触爆炸半径）
      · to_release —— 可写的 restore（挂牌已下架）
      · to_release_market —— 匿名市场统计显示首字已回到大众线的封禁
        （`market_recovered`；与 `to_release` 并列、不合并，理由不同）
      · blocked / manual_blocked / block_share / halted / next_pending
        （`block_share` 的分母只含**当前池成员** + 池内已封，历史封禁中已不在池里
        的条目不参与，避免并集大的模型永久 halted）
    """
    rows = list(rows)
    blocks = list(blocks)
    # members 可能是一次性可迭代：归一成整型列表，既给 pool_vetoes 用，也给
    # 爆炸半径算「当前池成员」用。
    member_ids = sorted({int(m) for m in members})
    stats = model_baseline(rows, model)
    if threshold_ms is not None:
        stats["threshold_ms"] = threshold_ms
    veto = pool_vetoes(rows, model, member_ids, base=stats)
    by_channel_sample = veto.get("sample_at") or {}
    threshold = veto["threshold_ms"]
    mine = [block for block in blocks
            if parse_reason(block.get("reason")) is not None
            and block.get("model_name") in (None, model)
            and _int(block.get("channel_id")) not in (None, 0)]
    blocked = sorted({_int(block.get("channel_id")) for block in mine})
    # 人工黑名单（其它 reason）同样算「已封」：重复 disable 会让平台报错刷日志噪声，
    # 而且自动解封绝不碰人工条目。
    manual_blocked = sorted({_int(block.get("channel_id")) for block in blocks
                             if parse_reason(block.get("reason")) is None
                             and block.get("model_name") in (None, model)
                             and _int(block.get("channel_id")) not in (None, 0)})
    blocked_set = set(blocked) | set(manual_blocked)
    prior = {str(k): v for k, v in (pending or {}).items() if isinstance(v, Mapping)}
    next_pending: dict[str, dict[str, Any]] = {}
    confirmed: list[dict[str, Any]] = []
    for candidate in veto["vetoes"]:
        channel = candidate["channel_id"]
        if channel in blocked_set:
            continue
        key = f"{model}|{channel}"
        previous = prior.get(key) or {}
        first_seen = _int(previous.get("first_seen"))
        if first_seen is None or int(now) - first_seen > PENDING_TTL_S:
            first_seen = int(now)
        # 确认身份 = **平台重新测量**，不是「抓了几次快照」：平台 6h 才刷一次测量，
        # 维护链 30min 一跑，只看 observed_at 会把同一份测量复评 12 次当成两轮确认。
        sample_at = _int(by_channel_sample.get(channel))
        prior_sample = _int(previous.get("sample_at"))
        new_measure = (sample_at is not None and prior_sample is not None
                       and sample_at > prior_sample)
        extreme = (candidate.get("z") or 0) >= EXTREME_Z_MULT * Z_BLOCK
        if extreme or new_measure:
            confirmed.append({**candidate, "first_seen": first_seen,
                              "why": "extreme" if extreme else "new_measure"})
        else:
            next_pending[key] = {"first_seen": first_seen, "observed_at": observed_at,
                                 "sample_at": sample_at,
                                 "ttft_ms": candidate["ttft_ms"],
                                 "threshold_ms": int(threshold or 0)}
    # 门槛漂移保护：这一轮没过线的候选但在 0.8×门槛之上的**不丢键**，否则门槛随
    # 分布摆动时边界渠道永远凑不满「重新测量」确认（活锁）。
    keep_line = (0.8 * float(threshold)) if threshold else None
    for key, previous in (prior.items() if veto["members"] > 0 else ()):
        if key in next_pending:
            continue
        model_part, _, channel_part = key.partition("|")
        if model_part != model or not channel_part.isdigit():
            continue
        channel = int(channel_part)
        if channel in blocked_set:
            continue
        first_seen = _int(previous.get("first_seen")) or int(now)
        if int(now) - first_seen > PENDING_TTL_S:
            continue
        seen_ttft = _int(previous.get("ttft_ms"))
        if keep_line is None or seen_ttft is None or seen_ttft < keep_line:
            continue
        next_pending[key] = {"first_seen": first_seen, "observed_at": observed_at,
                             "sample_at": _int(previous.get("sample_at")),
                             "ttft_ms": seen_ttft, "threshold_ms": int(threshold or 0)}
    # 爆炸半径：分母只算**当前池内**成员 + 池内已封条目。历史封禁里已经不在当前池
    # 的条目（换池/下架）与本次裁量无关，算进分母会让并集越大的模型永久 halted。
    blocked_in_pool = len(set(blocked) & set(member_ids))
    pool_total = blocked_in_pool + len(member_ids)
    # 分子也只算「当前池内的封禁」：历史并集里已不在池的条目不该让模型永久 halted。
    block_share = ((blocked_in_pool + len(confirmed)) / pool_total) if pool_total else 0.0
    confirmed.sort(key=lambda row: (-row["ttft_ms"], row["channel_id"]))
    to_block = confirmed[:TTFT_MAX_BLOCKS_PER_RUN]
    halted = None
    if block_share > TTFT_MAX_BLOCK_SHARE:
        halted = f"已封/待封占比 {block_share:.0%} > {TTFT_MAX_BLOCK_SHARE:.0%}"
        to_block = []
    for candidate in confirmed:
        if candidate in to_block:
            continue
        next_pending[f"{model}|{candidate['channel_id']}"] = {
            "first_seen": candidate["first_seen"], "observed_at": observed_at,
            "sample_at": _int(by_channel_sample.get(candidate["channel_id"])),
            "ttft_ms": candidate["ttft_ms"], "threshold_ms": int(threshold or 0)}
    # 解封基线取**同一批匿名行**（同一时刻、同一端点）：封禁基线用的是本机快照的
    # top30（可能已过期），拿它去判匿名面此刻的 p50 是跨快照比较，会把「市场整体
    # 变快/变慢」误读成单个渠道的变化。两条基线都是平台同一套 p50_ttft_ms 量纲。
    release_stats = dict(release_base) if release_base else stats
    market_release = market_releases(
        list(release_rows) if release_rows is not None else rows,
        model, mine, release_stats, now=int(now))
    median_ms = _num(stats.get("median_ms"))
    # 实际有效倍数：门槛是 max(中位+5σ, 2.5×中位) 的派生量，实测落在 1.87×–5.17×。
    # 只报 median>0 且 threshold>0 的情形，否则线上无从比较。
    effective_mult: float | None = None
    if threshold and median_ms and median_ms > 0:
        effective_mult = round(float(threshold) / median_ms, 2)
    return {"model": model,
            "threshold_ms": threshold,
            "effective_mult": effective_mult,
            "median_ms": stats.get("median_ms"),
            "p25_ms": stats.get("p25_ms"),
            "p75_ms": stats.get("p75_ms"),
            "iqr_ms": stats.get("iqr_ms"),
            "sigma_ms": stats.get("sigma_ms"),
            "price_median": stats.get("price_median"),
            "cache_median_bps": stats.get("cache_median_bps"),
            "market": stats.get("market"),
            "degenerate": stats.get("degenerate"),
            "window": stats.get("window"),
            "window_size": stats.get("window_size"),
            "windows": stats.get("windows") or {},
            "censored": stats.get("censored", 0),
            "known": stats.get("known", 0),
            "tps_median": stats.get("tps_median"),
            "tps_known": stats.get("tps_known", 0),
            "tps_reliable": stats.get("tps_reliable", False),
            "rows": stats.get("rows", 0),
            "members": veto["members"],
            "vetoes": veto["vetoes"],
            "suppressed": veto["suppressed"],
            "unknown": veto["unknown"],
            "suspects": veto["suspects"],
            "blocked": blocked,
            "manual_blocked": manual_blocked,
            "to_block": to_block,
            "to_release": delist_releases(mine),
            "to_release_market": market_release,
            "release_median_ms": release_stats.get("median_ms"),
            "release_known": release_stats.get("known", 0),
            "block_share": block_share,
            "at_floor": veto["members"] <= TTFT_POOL_MIN_KEEP,
            "halted": halted,
            "next_pending": next_pending}


def _rank_pct(value: float, ordered: Sequence[float]) -> float:
    """升序序列中的百分位（0 = 最小 / 1 = 最大），并列取中位名次。"""
    if not ordered:
        return 0.0
    below = sum(1 for v in ordered if v < value)
    equal = sum(1 for v in ordered if v == value)
    rank = below + (equal - 1) / 2.0
    return rank / max(1, len(ordered) - 1)


def candidate_list(rows: Iterable[Mapping[str, Any]], model: str, *,
                   price_pct: float = PRICE_PCT_HARD,
                   cache_pct: float = CACHE_PCT_HARD,
                   ttft_pct: float = TTFT_PCT_HARD,
                   soft_margin: float = SOFT_MARGIN,
                   top: int = CANDIDATE_TOP) -> dict[str, Any]:
    """三通道候选排名（**诊断入口**，纯函数，只读）。

    本表用三个市场百分位之和排序，只用于解释「价格/缓存/首字各卡在哪一道门」；
    **成员资格、池宽与增删一律走 `channel_ranker.rank_candidates` + `select_pool`
    的统一综合分**（2026-11-23 用户裁定：不得双口径，同一份证据不能给出两个成员集合）。

    用户口径：「价格在所有供应商中优中选优的前 N；缓存命中率同样前百分之多少；
    首字一定不在最差的百分之多少」，并且可以用软阈值/微调门槛来扩充候选条数。

    通道（全部是**市场内百分位**，与该模型自己的在售渠道比）：
      · 价格  —— `price_pct(ratio) ≤ price_pct`（越小越便宜）
      · 缓存  —— `cache_pct(bps) ≤ cache_pct`（命中越高越靠前）
      · 首字  —— `ttft_pct(ttft) ≤ ttft_pct`（不在最差的那一档）
    `hard` = 三门全过硬门。`soft` = **硬门最多失败一门**，失败那门不超过
    「门槛 + `soft_margin`」，其余两门必须过硬门（首字软门封顶
    `TTFT_PCT_SOFT_CAP`）。`ttft` unknown 视为该门未过，允许作为唯一的失败门并标
    `ttft_unknown`；`cache` unknown 无百分位可谈，不进任何一档（标 `cache_unknown`）。
    「价格与首字都过硬门、只有缓存没过」的条目额外标 `cache_below_gate`（供观测面
    单独标出「仅被缓存门挡住」）。

    返回 `{"model", "total", "hard": [...], "soft": [...], "gates": {...}}`，
    每项含 `channel_id / ratio / cache_bps / ttft_ms / tps / 三个百分位 / score /
    tier / flags`，按 `score`（三百分位之和，越小越好；缺失的百分位按
    `CANDIDATE_MISSING_PCT_WEIGHT = 0.75` 计权，使无证据条目不会排在有证据的之前）
    升序，取前 `top` 条。
    """
    rows = [row for row in rows if isinstance(row, Mapping)
            and row.get("model_name") == model]
    priced: list[tuple[float, Mapping[str, Any]]] = []
    for row in rows:
        ratio = price_ratio(row)
        if ratio is not None:
            priced.append((ratio, row))
    ratios = sorted(ratio for ratio, _row in priced)
    caches = sorted(v for v in (cache_hit_bps(row) for _, row in priced) if v is not None)
    ttfts = sorted(v for v in (ttft_ms(row) for _, row in priced) if v is not None)
    gates = {"price_pct": price_pct, "cache_pct": cache_pct, "ttft_pct": ttft_pct,
             "soft_margin": soft_margin, "priced_rows": len(priced),
             "cache_rows": len(caches), "ttft_rows": len(ttfts)}
    hard: list[dict[str, Any]] = []
    soft: list[dict[str, Any]] = []
    if not priced:
        return {"model": model, "total": len(rows), "hard": hard, "soft": soft,
                "gates": gates}
    for ratio, row in priced:
        channel = _int(row.get("channel_id"))
        ttft = ttft_ms(row)
        cache = cache_hit_bps(row)
        p_price = _rank_pct(ratio, ratios)
        p_cache = (1.0 - _rank_pct(cache, caches)) if cache is not None else None
        p_ttft = _rank_pct(ttft, ttfts) if ttft is not None else None
        flags: list[str] = []
        if p_ttft is None:
            flags.append("ttft_unknown")
        elif is_censored(ttft):
            flags.append("ttft_censored")
        if cache is None:
            flags.append("cache_unknown")
        cheap = p_price <= price_pct
        high_cache = p_cache is not None and p_cache <= cache_pct
        fast = p_ttft is not None and p_ttft <= ttft_pct
        price_near = p_price <= price_pct + soft_margin
        cache_near = p_cache is not None and p_cache <= cache_pct + soft_margin
        # 首字软门封顶 `TTFT_PCT_SOFT_CAP`：软门不得把首字放宽到最差 15% 以后。
        ttft_near = (p_ttft is not None
                     and p_ttft <= min(ttft_pct + soft_margin, TTFT_PCT_SOFT_CAP))
        tier = None
        if cheap and high_cache and fast:
            tier = "hard"
        else:
            # 软门 = **硬门最多失败一门**，且失败那门不超过「门槛 + soft_margin」，
            # 其余两门必须过硬门。旧口径「三门同时放宽」在 deepseek 上给出
            # 35/200 条（17.5%），不是短名单。`ttft` unknown 视为该门未过，可以
            # 是唯一的失败门（没有证据不等于合格，但也不该直接抹掉这一行）。
            one_gate_off = (
                (not cheap and price_near and high_cache and fast)
                or (not high_cache and cache_near and cheap and fast)
                or (not fast and (ttft_near or p_ttft is None)
                    and cheap and high_cache))
            if one_gate_off:
                tier = "soft"
        if tier is None:
            continue
        score = (p_price
                 + (p_cache if p_cache is not None else CANDIDATE_MISSING_PCT_WEIGHT)
                 + (p_ttft if p_ttft is not None else CANDIDATE_MISSING_PCT_WEIGHT))
        # 仅被缓存门挡住（价格与首字都过硬门）：观测面要能单独看见这一档。
        if cheap and fast and not high_cache:
            flags.append("cache_below_gate")
        item = {"channel_id": channel, "ratio": ratio, "cache_bps": cache,
                "ttft_ms": ttft, "tps": tps(row),
                "price_pct": round(p_price, 3),
                "cache_pct": None if p_cache is None else round(p_cache, 3),
                "ttft_pct": None if p_ttft is None else round(p_ttft, 3),
                "score": round(score, 3), "tier": tier, "flags": flags,
                "supplier": row.get("supplier_name") or row.get("brand") or "—"}
        (hard if tier == "hard" else soft).append(item)
    for bucket in (hard, soft):
        bucket.sort(key=lambda item: (item["score"], item["ratio"]))
    return {"model": model, "total": len(rows), "hard": hard[:top], "soft": soft[:top],
            "gates": gates,
            "counts": {"hard": len(hard), "soft": len(soft)}}
