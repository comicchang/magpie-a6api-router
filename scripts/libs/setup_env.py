"""setup env 记录：上次 setup 所用参数的唯一真源。

**env 口径**：setup 每次运行将所用 env 记入 `~/.local/share/magpie/setup-env.json`；
agent 测试/冒烟/验证一律取该记录（`scripts/libs/setup_env.py: last_setup_env()`），
**不得改换 setup 模式**；换 env 仅限用户明确指示后手动执行 `setup.py <env>`。

记录格式::

    {"env": str, "quick": bool, "argv": list[str], "recorded_at": ISO8601}

铁律语义：冒烟/调试/测试类脚本不得接受 env 参数，一律 `last_setup_env()`；
`scripts/setup.py` 本身保留 `<env>` 位置参数（人用），但运行即记录。
"""

from __future__ import annotations

import json
import os
import tempfile
from datetime import datetime, timezone
from pathlib import Path
from typing import Any

RECORD_DIR = Path.home() / ".local" / "share" / "magpie"
MAGPIE_RECORD_PATH = RECORD_DIR / "setup-env.json"
AIGW_RECORD_PATH = Path.home() / ".local" / "share" / "aigateway" / "setup-env.json"
LEGACY_RECORD_DIR = Path.home() / ".local" / "share" / "dotai"
RECORD_PATH = LEGACY_RECORD_DIR / "setup-env.json"
LEGACY_RECORD_PATH = RECORD_PATH

_REMEDY = "python3 scripts/setup.py <env>"


def record_setup_env(*, env: str, quick: bool, argv: list[str]) -> None:
    """原子写入本次 setup 所用参数（临时文件 + os.replace）。"""
    record: dict[str, Any] = {
        "env": env,
        "quick": bool(quick),
        "argv": list(argv),
        "recorded_at": datetime.now(timezone.utc).isoformat(),
    }
    RECORD_DIR.mkdir(parents=True, exist_ok=True)
    target = RECORD_DIR / "setup-env.json"
    fd, tmp_name = tempfile.mkstemp(dir=RECORD_DIR, prefix=".setup-env-", suffix=".tmp")
    try:
        with os.fdopen(fd, "w", encoding="utf-8") as fh:
            json.dump(record, fh, ensure_ascii=False, indent=2)
            fh.write("\n")
        os.replace(tmp_name, target)
    except BaseException:
        try:
            os.unlink(tmp_name)
        except OSError:
            pass
        raise


def _read_and_validate_record(target: Path) -> dict[str, Any]:
    raw = target.read_text(encoding="utf-8")
    try:
        record = json.loads(raw)
    except json.JSONDecodeError as exc:
        raise RuntimeError(
            f"setup env 记录损坏（{target} 不是合法 JSON：{exc}）。"
            f"期望值：合法 JSON 记录；实际值：损坏内容。补救：删除该文件后"
            f"手动运行一次 setup 重建记录（{_REMEDY}）。"
        ) from exc
    if not isinstance(record, dict) or not isinstance(record.get("env"), str) or not record["env"].strip():
        raise RuntimeError(
            f"setup env 记录损坏（{target} 缺少非空 env 字段）。"
            f"期望值：{{\"env\": str, ...}}；实际值：{record!r}。"
            f"补救：删除该文件后手动运行一次 setup 重建记录（{_REMEDY}）。"
        )
    return record


def load_setup_record() -> dict[str, Any]:
    """读取完整记录 dict。

    优先级：
    1. 显式环境变量 `MAGPIE_SETUP_ENV_PATH` / `DOTAI_SETUP_ENV_PATH`；
    2. `MAGPIE_RECORD_PATH`（`~/.local/share/magpie/setup-env.json`）；
    3. `AIGW_RECORD_PATH`（`~/.local/share/aigateway/setup-env.json`）；
    4. `RECORD_PATH` / `LEGACY_RECORD_PATH`（`~/.local/share/dotai/setup-env.json`）。
    """
    explicit = (os.environ.get("MAGPIE_SETUP_ENV_PATH") or os.environ.get("DOTAI_SETUP_ENV_PATH") or "").strip()
    if explicit:
        target = Path(explicit).expanduser()
        if not target.is_file():
            raise RuntimeError(
                f"无 setup env 记录（显式路径 {target} 不存在）。"
                f"补救：确认 MAGPIE_SETUP_ENV_PATH / DOTAI_SETUP_ENV_PATH 或运行 {_REMEDY}。"
            )
        return _read_and_validate_record(target)
    candidates: list[Path] = []
    for cand in (MAGPIE_RECORD_PATH, AIGW_RECORD_PATH, RECORD_PATH, LEGACY_RECORD_PATH):
        if cand not in candidates:
            candidates.append(cand)
    errors: list[str] = []
    for target in candidates:
        if not target.is_file():
            continue
        try:
            return _read_and_validate_record(target)
        except (OSError, RuntimeError) as exc:
            errors.append(str(exc))
    if errors:
        raise RuntimeError("; ".join(errors))
    joined = " / ".join(str(p) for p in candidates)
    raise RuntimeError(
        f"无 setup env 记录（{joined} 均不存在）。"
        f"期望值：上次 setup 所用 env；实际值：缺失。"
        f"补救：先手动运行一次 setup 记录 env（{_REMEDY}），"
        f"或由用户明确指示目标 env。"
    )


def last_setup_env() -> str:
    """返回上次 setup 所用 env；agent 测试/冒烟/验证一律取此值，不得改换 setup 模式。"""
    return str(load_setup_record()["env"])
