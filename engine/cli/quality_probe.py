#!/usr/bin/env python3
"""quality_probe — 人工显式触发的「智商检测」（**唯一**允许主动探测的入口）。

⚠️ 使用边界（硬约束，违反即破坏「自动链禁止主动探测」契约）：
- 本模块**只能**由人工命令显式执行：
  `python3 scripts/quality_probe.py --model MP/a6api/glm-5.3 --base-url http://127.0.0.1:3425/v1`
- 任何自动链（setup / 调度 job / relay hook / billing runner / station-hub 卡片轮询）都
  **不得** import 或 subprocess 调用本模块。自动检测只消费真实对话已产生的证据
  （`scripts/libs/quality_signals.py`），不答题、不发 completion。
- 本模块的题库结论**不进任何自动门禁**：它只是人工评价参考。判定依据是保守的
  「末个数字+单位」正则，不做模型归因、不执行模型生成的代码。

退出码：0=全部可判定且通过；1=有未通过；2=不可用（网络/非 200/空响应/非 stop）或参数错。
"""

from __future__ import annotations

import argparse
import json
import math
import os
import re
import time
import urllib.error
import urllib.request
from typing import Any, Callable, Iterable

# 人工探测默认打到本机 Magpie 网关回环（不默认出网、不默认带凭据）。
DEFAULT_BASE_URL = "http://127.0.0.1:3425/v1"
# 单题超时：推理题 + 2048 max_tokens 的现实上限。
DEFAULT_TIMEOUT_S = 180.0
DEFAULT_MAX_TOKENS = 2048

# ---- 人工题库（7 题；milk 题为上游基准题，答案判据 46.24±0.5 英寸） ----

QUESTIONS: tuple[dict[str, Any], ...] = (
    {
        "id": "milk",
        # 上游基准题复刻：题干与判据都按上游固定（46.24±0.5 英寸），只作人工评价参考，
        # 不进任何自动门禁。物理自洽性不是本工具的目标——它测的是「能否复现上游结论」。
        "prompt": (
            "一头奶牛站在 3 米高的高台上。它落下时能飘出多远（英寸）？"
            "只回答数字与单位（英寸），不要任何解释。"
        ),
        "answer": 46.24,
        "tolerance": 0.5,
        "unit_family": "inch",
    },
    {
        "id": "arithmetic",
        "prompt": "计算 17 × 23 − 18 ÷ 3 的值。只回答数字，不要解释。",
        "answer": 385,
        "tolerance": 0.0,
    },
    {
        "id": "logic",
        "prompt": "小明有 5 个苹果，送给小红 2 个，之后又买了 4 个。现在他有几个苹果？只回答数字。",
        "answer": 7,
        "tolerance": 0.0,
    },
    {
        "id": "percent",
        "prompt": "一件商品原价 80 元，打 7.5 折（即原价的 75%）后售价是多少元？只回答数字与单位（元）。",
        "answer": 60,
        "tolerance": 0.0,
    },
    {
        "id": "chicken_rabbit",
        "prompt": "笼子里鸡和兔共 35 只，脚共 94 只。兔子有多少只？只回答数字。",
        "answer": 12,
        "tolerance": 0.0,
    },
    {
        "id": "sequence",
        "prompt": "数列 2, 6, 12, 20, 30 的下一个数是多少？只回答数字。",
        "answer": 42,
        "tolerance": 0.0,
    },
    {
        "id": "binary",
        "prompt": "二进制数 101101 的十进制值是多少？只回答数字。",
        "answer": 45,
        "tolerance": 0.0,
    },
)

QUESTION_IDS: tuple[str, ...] = tuple(q["id"] for q in QUESTIONS)

# ---- 答案解析（保守：末个数字+单位；不做模型归因） ----

_UNIT_ALTERNATION = (
    r"英寸|英尺|厘米|毫米|千米|米|元|个|只|条|次|"
    r"inches|inch|in\b|feet|foot|ft|centimeters|centimeter|cm|"
    r"millimeters|millimeter|mm|kilometers|kilometer|km|meters|meter|m\b|"
    r"usd|cny|rmb|yuan|kg|″|\""
)
_TOKEN_RE = re.compile(
    rf"(?P<num>[-+]?(?:\d{{1,3}}(?:,\d{{3}})+|\d+)(?:\.\d+)?)"
    rf"(?:\s*(?P<unit>{_UNIT_ALTERNATION}))?",
    re.IGNORECASE,
)

# 只登记判定需要的单位族；其余单位原样小写返回（仅展示用）。
_UNIT_FAMILY = {
    "inch": "inch",
    "inches": "inch",
    "英寸": "inch",
    "in": "inch",
    "″": "inch",
    '"': "inch",
    "元": "yuan",
    "yuan": "yuan",
    "rmb": "yuan",
    "cny": "yuan",
}


def normalize_unit(unit: str | None) -> str | None:
    """单位归一：英寸族统一成 `inch`，元族统一成 `yuan`，其余小写原样。

    仅在人工命令内使用：这是文本判据，不是模型身份判据。
    """
    if not unit:
        return None
    raw = unit.strip().lower()
    if not raw:
        return None
    return _UNIT_FAMILY.get(raw, raw)


def number_tokens(text: str) -> list[tuple[float, str | None]]:
    """抽出文本里所有「数字(+可选单位)」token（按出现顺序）。

    仅在人工命令内使用：纯文本正则，不联网、不执行内容。
    """
    if not isinstance(text, str) or not text:
        return []
    out: list[tuple[float, str | None]] = []
    for match in _TOKEN_RE.finditer(text):
        raw = match.group("num").replace(",", "")
        try:
            value = float(raw)
        except ValueError:
            continue
        if value != value or math.isinf(value):
            continue
        out.append((value, normalize_unit(match.group("unit"))))
    return out


def parse_answer(text: str) -> dict:
    """取文本**末个**数字+单位，返回 `{"value", "unit", "ok"}`。

    仅在人工命令内使用（不联网）。`ok=False` 表示这段输出里没有可判定的数字；
    末个数字可能不是答案（例如“46.24 英寸（约 1.17 米）”），带声明单位的题目
    另有 `judge()` 按单位族重新选取，绝不在这里猜。
    """
    tokens = number_tokens(text)
    if not tokens:
        return {"value": None, "unit": None, "ok": False}
    value, unit = tokens[-1]
    return {"value": value, "unit": unit, "ok": True}


def judge(question: dict, text: str) -> dict:
    """按题目判据评分，返回 `{"ok","value","unit","reason"}`。

    仅在人工命令内使用（纯文本判定，不发起额外请求、不执行模型代码）。
    - 声明 `unit_family` 的题（milk）：取**末个属于该单位族**的数字（区间 ±tolerance）；
      文本里没有该单位族的数字 → `reason="unit_missing"`，不拿裸数字冒充。
    - 其它题：取末个数字，按 ±tolerance 比较；无数字 → `reason="no_number"`。
    """
    family = question.get("unit_family")
    target = question.get("answer")
    tolerance = float(question.get("tolerance") or 0.0)
    tokens = number_tokens(text)

    if family:
        hits = [(value, unit) for value, unit in tokens if unit == family]
        if not hits:
            return {"ok": False, "value": None, "unit": None, "reason": "unit_missing"}
        value, unit = hits[-1]
    else:
        if not tokens:
            return {"ok": False, "value": None, "unit": None, "reason": "no_number"}
        value, unit = tokens[-1]

    ok = abs(value - float(target)) <= tolerance
    return {"ok": ok, "value": value, "unit": unit, "reason": None if ok else "wrong_value"}


# ---- HTTP（唯一出网点；transport 可注入以便测试与离线验收） ----


class NoRedirect(urllib.request.HTTPRedirectHandler):
    """拒绝跟随重定向：探针必须打显式配置的最终地址，避免被悄悄改道。"""

    def redirect_request(self, req, fp, code, msg, headers, newurl):
        raise ValueError("quality probe endpoint redirected; configure final URL explicitly")


def chat_completions_url(base_url: str) -> str:
    """拼出 `/v1/chat/completions` 的最终 URL（容忍带/不带 /v1 的 base）。"""
    base = (base_url or "").strip().rstrip("/")
    if not base:
        raise ValueError("base_url 为空")
    if base.endswith("/chat/completions"):
        return base
    if base.endswith("/v1"):
        return base + "/chat/completions"
    return base + "/v1/chat/completions"


def build_body(model: str, question: dict, *, max_tokens: int = DEFAULT_MAX_TOKENS) -> dict:
    """构造单条 user 消息的 chat/completions 请求体（人工探针专用）。

    只在人工显式执行时使用；`temperature=0` + `stream=False` 让判定可复现。
    """
    return {
        "model": model,
        "messages": [{"role": "user", "content": question["prompt"]}],
        "max_tokens": int(max_tokens),
        "temperature": 0,
        "stream": False,
    }


def send_http(
    url: str,
    body: dict,
    *,
    timeout: float = DEFAULT_TIMEOUT_S,
    api_key: str | None = None,
) -> dict:
    """向网关发一次 chat/completions 请求并返回解析后的 JSON。

    主动探测（人工命令专用）：本函数是全模块唯一出网点，绝不从自动链调用。
    非 2xx 由 urllib 抛 HTTPError，重定向被 NoRedirect 拒绝。
    """
    headers = {"Content-Type": "application/json"}
    if api_key:
        headers["Authorization"] = "Bearer " + api_key
    request = urllib.request.Request(
        url,
        json.dumps(body, ensure_ascii=False).encode("utf-8"),
        headers,
    )
    with urllib.request.build_opener(NoRedirect()).open(request, timeout=timeout) as response:
        raw = response.read().decode("utf-8", errors="replace")
    data = json.loads(raw)
    if not isinstance(data, dict):
        raise ValueError("response is not a JSON object")
    return data


def extract_text(data: dict) -> tuple[str | None, str | None]:
    """从响应体取可见文本；不可用（错误对象/空/非字符串）返回原因。

    仅在人工命令内使用。不猜、不重组：拿不到文本就是 unavailable。
    """
    if not isinstance(data, dict):
        return None, "invalid_response"
    if data.get("error"):
        return None, "error_object"
    choices = data.get("choices")
    if not isinstance(choices, list) or not choices:
        return None, "empty_response"
    choice = choices[0]
    if not isinstance(choice, dict):
        return None, "invalid_response"
    message = choice.get("message")
    content = message.get("content") if isinstance(message, dict) else None
    if not isinstance(content, str) or not content.strip():
        return None, "empty_response"
    return content, None


def run_one(
    question: dict,
    *,
    model: str,
    base_url: str,
    transport: Callable[..., dict],
    timeout: float,
    api_key: str | None,
    max_tokens: int = DEFAULT_MAX_TOKENS,
) -> tuple[dict | None, dict | None]:
    """执行单题：返回 (评分记录, 不可用记录)，二者恰有一个为 None。

    主动探测（人工命令专用）；`unavailable` 只表示「检测本身不可用」，
    **不计作模型质量失败**（非 200/空响应/非 stop/传输异常都走这里）。
    """
    url = chat_completions_url(base_url)
    body = build_body(model, question, max_tokens=max_tokens)
    started = time.perf_counter()
    try:
        data = transport(url, body, timeout=timeout, api_key=api_key)
    except urllib.error.HTTPError as exc:
        return None, {"id": question["id"], "reason": "http_error", "status": exc.code}
    except (OSError, ValueError):
        # URLError/超时是 OSError；非 JSON/非对象是 ValueError → 一律算检测不可用。
        return None, {"id": question["id"], "reason": "transport_error"}

    text, unavailable_reason = extract_text(data)
    if text is None:
        return None, {"id": question["id"], "reason": unavailable_reason}
    finish = None
    choices = data.get("choices") or []
    if choices and isinstance(choices[0], dict):
        finish = choices[0].get("finish_reason")
    if finish != "stop":
        # length/其它 finish_reason = 输出被截断或未完成 → 不可判定，不算失败。
        return None, {"id": question["id"], "reason": "not_stop", "finish_reason": finish}

    verdict = judge(question, text)
    latency = time.perf_counter() - started
    record = {
        "id": question["id"],
        "ok": bool(verdict["ok"]),
        "value": verdict["value"],
        "unit": verdict["unit"],
        "latency_s": round(latency, 3),
    }
    return record, None


def select_questions(question_ids: Iterable[str] | None) -> list[dict]:
    """按 id 列表选题；None/含 "all" → 全题库；未知 id 抛 ValueError。"""
    if question_ids is None:
        return list(QUESTIONS)
    wanted = list(question_ids)
    if "all" in wanted:
        return list(QUESTIONS)
    by_id = {q["id"]: q for q in QUESTIONS}
    unknown = [qid for qid in wanted if qid not in by_id]
    if unknown:
        raise ValueError(f"未知题目: {', '.join(unknown)}（可选 {', '.join(QUESTION_IDS)}）")
    return [by_id[qid] for qid in wanted]


def run_probe(
    model: str,
    base_url: str,
    question_ids: Iterable[str] | None = None,
    *,
    transport: Callable[..., dict] | None = None,
    timeout: float = DEFAULT_TIMEOUT_S,
    api_key: str | None = None,
    max_tokens: int = DEFAULT_MAX_TOKENS,
) -> dict:
    """跑完整题库，返回 `{"ok","model","questions","unavailable"}`。

    主动探测（人工命令专用）：自动链**不得**调用本函数；只在 `main()` 路径上执行。
    `ok=True` 要求所有题目都可判定且通过（任一 unavailable → False）。
    """
    sender = transport or send_http
    questions = select_questions(question_ids)
    judged: list[dict] = []
    unavailable: list[dict] = []
    for question in questions:
        record, missing = run_one(
            question,
            model=model,
            base_url=base_url,
            transport=sender,
            timeout=timeout,
            api_key=api_key,
            max_tokens=max_tokens,
        )
        if record is not None:
            judged.append(record)
        if missing is not None:
            unavailable.append(missing)
    ok = bool(judged) and not unavailable and all(item["ok"] for item in judged)
    return {
        "ok": ok,
        "model": model,
        "base_url": base_url,
        "questions": judged,
        "unavailable": unavailable,
    }


# ---- CLI（唯一入口） ----


def _print_human(result: dict) -> None:
    print(f"模型: {result['model']}  网关: {result['base_url']}")
    for item in result["questions"]:
        mark = "PASS" if item["ok"] else "FAIL"
        unit = item["unit"] or ""
        value = "—" if item["value"] is None else f"{item['value']:g}"
        print(f"  {item['id']:<14} {mark}  value={value}{unit}  {item['latency_s']}s")
    for item in result["unavailable"]:
        extra = item.get("status") or item.get("finish_reason") or ""
        print(f"  {item['id']:<14} UNAVAILABLE  {item['reason']} {extra}".rstrip())
    if result["unavailable"]:
        print("结论: 不可用（不计失败，稍后人工重试）")
    elif result["ok"]:
        print("结论: 全部通过")
    else:
        print("结论: 有未通过")


def main(argv: list[str] | None = None) -> int:
    """人工命令入口；返回退出码 0/1/2（2=不可用或参数错）。"""
    parser = argparse.ArgumentParser(
        description="人工显式触发的智商检测（自动链禁止调用）",
    )
    parser.add_argument("--model", required=True, help="要检测的模型 id，例如 MP/a6api/glm-5.3")
    parser.add_argument("--base-url", default=DEFAULT_BASE_URL,
                        help=f"OpenAI 兼容网关地址（默认 {DEFAULT_BASE_URL}）")
    parser.add_argument("--question", default="all", choices=["all", *QUESTION_IDS],
                        help="题目 id 或 all（默认 all）")
    parser.add_argument("--json", action="store_true", help="打印完整 JSON")
    parser.add_argument("--timeout", type=float, default=DEFAULT_TIMEOUT_S,
                        help=f"单题超时秒数（默认 {DEFAULT_TIMEOUT_S:g}）")
    parser.add_argument("--api-key-env", default=None,
                        help="从该环境变量读 Bearer token（默认不发认证头）")
    args = parser.parse_args(argv)

    if not math.isfinite(args.timeout) or args.timeout <= 0:
        print("参数错误: --timeout 必须是正的有限数")
        return 2

    api_key = None
    if args.api_key_env:
        api_key = (os.environ.get(args.api_key_env) or "").strip() or None
        if not api_key:
            print(f"参数错误: 环境变量 {args.api_key_env} 未设置")
            return 2

    try:
        chat_completions_url(args.base_url)
    except ValueError as exc:
        print(f"参数错误: {exc}")
        return 2

    result = run_probe(
        args.model,
        args.base_url,
        None if args.question == "all" else [args.question],
        timeout=args.timeout,
        api_key=api_key,
    )
    if args.json:
        print(json.dumps(result, ensure_ascii=False, indent=2))
    else:
        _print_human(result)

    if result["unavailable"]:
        return 2
    return 0 if result["ok"] else 1


if __name__ == "__main__":
    raise SystemExit(main())
