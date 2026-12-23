"""活跃渠道可疑指纹旁路探测与周期巡检模块。

业务规则（2026-11-12 用户指令）：
1. 仅对活跃使用的渠道进行检测；
2. 触发条件：满足「可疑」（高缓存 ≥85% 且低价）且（未测试过 或 上次测试 > 7 天）；
3. 纯旁路运行：绝不拦截正常请求、绝不阻断流量；
4. 若指纹异常（答题错误、逻辑推导失败、掉包假冒）：弹出系统桌面警告，记录审计台账。
"""
from __future__ import annotations

import json
import os
import re
import subprocess
import time
import urllib.request
import urllib.error
from pathlib import Path
from typing import Any

SEVEN_DAYS_SECONDS = 7 * 86400
from ._compat import env_get, resolve_cache_path

DEFAULT_LEDGER_PATH = resolve_cache_path("channel_fingerprints.json")

# 确定性指纹题库（低 token、高判别力、不依赖联网、强结构化）
PROBES = [
    {
        "id": "code",
        "name": "Python late-binding lambda 闭包推导",
        "prompt": "推导下面 Python 3 代码的结果；不运行外部工具。只输出 JSON，键 late 和 bound：\n"
                  "late = [lambda x: x+i for i in range(3)]\n"
                  "bound = [lambda x, i=i: x+i for i in range(3)]\n"
                  "result = {'late': [f(10) for f in late], 'bound': [f(10) for f in bound]}\n",
        "gold": {"late": [12, 12, 12], "bound": [10, 11, 12]}
    },
    {
        "id": "reasoning",
        "name": "中国剩余定理整数方程求解",
        "prompt": "求所有满足 1<=n<=500 且 n%7=3、n%9=4、n%11=5 的整数。"
                  "只输出 JSON：{\"solutions\":[...]}，不输出推导或多余文字。",
        "gold": {"solutions": [346]}
    }
]


def extract_json_payload(text: str) -> dict | None:
    """鲁棒提取模型输出中的 JSON 结构体（兼容代码块、前后附带客套话等形态）。"""
    if not text or not isinstance(text, str):
        return None
    s = text.strip()
    try:
        res = json.loads(s)
        if isinstance(res, dict):
            return res
    except Exception:
        pass
    m = re.search(r"```(?:json)?\s*(\{.*?\})\s*```", s, re.DOTALL)
    if m:
        try:
            res = json.loads(m.group(1))
            if isinstance(res, dict):
                return res
        except Exception:
            pass
    m = re.search(r"(\{.*\})", s, re.DOTALL)
    if m:
        try:
            res = json.loads(m.group(1))
            if isinstance(res, dict):
                return res
        except Exception:
            pass
    return None


def is_suspicious(claimed_hit_rate: float, price_in: float, p25_price: float = 0.015) -> bool:
    """判定是否满足可疑指纹条件（高声称缓存率 ≥ 85% 且单价位于低价四分位/低价段）。"""
    return claimed_hit_rate >= 85.0 and price_in <= p25_price


def should_probe_channel(entry: dict[str, Any], now: float | None = None) -> bool:
    """判定一个可疑渠道是否需要启动探针（未测过，或距上次测试 > 7 天，或上次测试异常）。"""
    if now is None:
        now = time.time()
    last_tested_at = entry.get("last_tested_at")
    if last_tested_at is None:
        return True
    # 7 天周期巡检门控
    if (now - float(last_tested_at)) > SEVEN_DAYS_SECONDS:
        return True
    # 上次未通过者在 24 小时后可复检
    if entry.get("status") == "fail" and (now - float(last_tested_at)) > 86400:
        return True
    return False


def load_fingerprint_ledger(path: Path = DEFAULT_LEDGER_PATH) -> dict[str, Any]:
    """读取本地指纹台账。"""
    if not path.is_file():
        return {"channels": {}, "updated_at": 0}
    try:
        data = json.loads(path.read_text(encoding="utf-8"))
        if isinstance(data, dict):
            data.setdefault("channels", {})
            return data
    except Exception:
        pass
    return {"channels": {}, "updated_at": 0}


def save_fingerprint_ledger(ledger: dict[str, Any], path: Path = DEFAULT_LEDGER_PATH) -> None:
    """安全保存指纹台账。"""
    path.parent.mkdir(parents=True, exist_ok=True)
    tmp_path = path.with_suffix(".tmp")
    tmp_path.write_text(json.dumps(ledger, indent=2, ensure_ascii=False) + "\n", encoding="utf-8")
    tmp_path.replace(path)


def notify_anomaly(channel_name: str, model: str, details: str, target_url: str = "http://127.0.0.1:3481/") -> None:
    """指纹异常时投递桌面通知与 Telegram 提醒（纯旁路执行，绝不阻断正常业务）。

    严禁 display alert/dialog：模态窗会抢焦点并阻断用户当前工作（2026-12-02 用户裁定）。
    target_url 保留仅为兼容既有调用签名。"""
    title = "⚠ 活跃渠道指纹异常告警"
    msg = f"渠道 {channel_name} ({model}) 确诊指纹逻辑异常！答题推导失败：{details}"
    if env_get("MAGPIE_A6_NO_NOTIFY", "DOTAI_A6_NO_NOTIFY") != "1" and not os.environ.get("PYTEST_CURRENT_TEST"):
        fp_key = f"fp_anomaly:{model}:{channel_name}"
        already_sent = False
        try:
            from . import peer_sync as _peer_sync
            already_sent = _peer_sync.peer_notify_stamp(fp_key, max_age_s=3600.0, include_self=True) > 0
        except Exception:
            already_sent = False
        if not already_sent:
            try:
                from ._host_bridge import notify_telegram as _tg_notify
                if _tg_notify(title, msg):
                    try:
                        from . import peer_sync as _peer_sync
                        _peer_sync.publish_notify_stamp(fp_key, stamp=time.time())
                    except Exception:
                        pass
            except Exception:
                pass
    tn = next(
        (p for p in ("/opt/homebrew/bin/terminal-notifier", "/usr/local/bin/terminal-notifier") if os.path.exists(p)),
        None,
    )
    try:
        if tn:
            subprocess.Popen(
                [tn, "-title", title, "-message", msg[:240], "-open", target_url, "-group", "a6api-fingerprint"],
                stdout=subprocess.DEVNULL,
                stderr=subprocess.DEVNULL,
                start_new_session=True,
            )
            return
        script = f'display notification {json.dumps(msg)} with title {json.dumps(title)}'
        subprocess.Popen(
            ["osascript", "-e", script],
            stdout=subprocess.DEVNULL,
            stderr=subprocess.DEVNULL,
            start_new_session=True
        )
    except Exception:
        pass


def execute_probe(base_url: str, api_key: str, model: str, probe: dict[str, Any], timeout: int = 40) -> tuple[str, str]:
    """单题探针执行与评分。

    返回值类型：(result_code, message)
      - "pass": 答题完全正确
      - "anomaly": 确凿指纹异常（模型回答错误、推导失败、格式不符、拒答）——需告警
      - "transport_error": 传输网络抖动（超时、断开连接、HTTP 5xx/429）——属于网络波动，不视为模型指纹假冒，不误报
    """
    url = f"{base_url.rstrip('/')}/chat/completions"
    headers = {
        "Authorization": f"Bearer {api_key}",
        "Content-Type": "application/json",
        "Accept": "application/json",
        "User-Agent": "magpie-fingerprint-probe/1.0"
    }
    payload = {
        "model": model,
        "messages": [
            {"role": "system", "content": "Follow the user's task. Output JSON strictly."},
            {"role": "user", "content": probe["prompt"]}
        ],
        "temperature": 0.0,
        "max_tokens": 1024,
        "stream": False
    }
    try:
        req = urllib.request.Request(url, data=json.dumps(payload).encode("utf-8"), headers=headers)
        with urllib.request.urlopen(req, timeout=timeout) as resp:
            data = json.loads(resp.read().decode("utf-8", "replace"))
            choice = data["choices"][0]
            finish_reason = choice.get("finish_reason")
            content = choice["message"].get("content") or ""

            # 若因 token 限制截断，判定为配置长度不足，非模型推理错误
            if finish_reason == "length":
                return "transport_error", "模型生成超出 max_tokens 截断，无法提取完整答案"

            parsed = extract_json_payload(content)
            if parsed is None:
                # 检查是否拒答
                if re.search(r"cannot (?:help|assist)|无法|不能", content, re.I):
                    return "anomaly", f"模型拒绝回答探针题: {content[:100]}"
                return "anomaly", f"模型输出格式异常，未按指令输出有效 JSON: {content[:100]}"

            if parsed == probe["gold"]:
                return "pass", "答题推导完全正确"
            return "anomaly", f"模型逻辑推导错误：实际输出={parsed}，预期解答={probe['gold']}"
    except (urllib.error.HTTPError, urllib.error.URLError, TimeoutError, OSError) as exc:
        # 网络超时、连接被拒等传输层错误，严格归类为 transport_error，绝对不触发指纹异常弹窗
        return "transport_error", f"网络传输异常 (非模型逻辑错误): {str(exc)[:120]}"
    except Exception as exc:
        return "transport_error", f"未知网络异常: {str(exc)[:120]}"
