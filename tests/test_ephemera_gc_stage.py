from __future__ import annotations

import subprocess
import sys
from pathlib import Path

import pytest

from engine.cli import a6api_maintenance as maint

_EPHEMERA_STAGE = next(s for s in maint._ALL_STAGES if s["name"] == "ephemera-gc")


def test_ephemera_stage_definition() -> None:
    assert _EPHEMERA_STAGE["script"] == "scripts/cleanup.py"
    assert _EPHEMERA_STAGE["args"] == ["--ephemera-only"]
    assert _EPHEMERA_STAGE["interval_s"] == 86400
    assert _EPHEMERA_STAGE["timeout_s"] == 300


def test_ephemera_stage_due_every_86400s(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr(maint, "STAGES", (_EPHEMERA_STAGE,))
    now = 1_700_000_000.0

    # Never ran before -> due immediately.
    assert [s["name"] for s in maint.due_stages({}, now)] == ["ephemera-gc"]

    # Ran less than 24h ago -> not due.
    recent_state = {"ephemera-gc": {"last_run_ts": now - 86399, "status": "ok"}}
    assert maint.due_stages(recent_state, now) == []

    # Ran exactly 24h ago -> due again.
    due_state = {"ephemera-gc": {"last_run_ts": now - 86400, "status": "ok"}}
    assert [s["name"] for s in maint.due_stages(due_state, now)] == ["ephemera-gc"]


def test_ephemera_stage_skips_cleanly_when_script_missing(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setattr(maint, "REPO_ROOT", tmp_path)
    monkeypatch.delenv("MAGPIE_EPHEMERA_GC", raising=False)

    def _boom(*args, **kwargs):  # pragma: no cover - must not be invoked
        raise AssertionError("subprocess.run must not be called when cleanup.py is absent")

    monkeypatch.setattr(subprocess, "run", _boom)

    entry = maint.run_stage(_EPHEMERA_STAGE, None)
    assert entry["status"] == "ok"
    assert entry["exit_code"] == 0
    assert entry["skipped"] is True
    assert entry["skip_reason"] == "script_missing"
    assert maint.aggregate_status({"ephemera-gc": entry}) == "healthy"
    packet = maint.build_packet(
        run_id="r1",
        started_at="2026-01-01T00:00:00+00:00",
        status="healthy",
        stages={"ephemera-gc": entry},
        alerts=[],
        apply_enabled=True,
    )
    assert packet["completeness"] == "full"


@pytest.mark.parametrize("value", ["0", "false", "FALSE", "no", "off"])
def test_ephemera_stage_skips_cleanly_when_disabled_by_env(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, value: str
) -> None:
    script = tmp_path / "scripts" / "cleanup.py"
    script.parent.mkdir(parents=True)
    script.write_text("raise SystemExit(0)\n", encoding="utf-8")
    monkeypatch.setattr(maint, "REPO_ROOT", tmp_path)
    monkeypatch.setenv("MAGPIE_EPHEMERA_GC", value)

    def _boom(*args, **kwargs):  # pragma: no cover - must not be invoked
        raise AssertionError("subprocess.run must not be called when disabled by env")

    monkeypatch.setattr(subprocess, "run", _boom)

    entry = maint.run_stage(_EPHEMERA_STAGE, None)
    assert entry["status"] == "ok"
    assert entry["exit_code"] == 0
    assert entry["skipped"] is True
    assert entry["skip_reason"] == "disabled_by_env"
    assert maint.aggregate_status({"ephemera-gc": entry}) == "healthy"


def test_ephemera_stage_invokes_cleanup_script_when_present(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    script = tmp_path / "scripts" / "cleanup.py"
    script.parent.mkdir(parents=True)
    script.write_text("raise SystemExit(0)\n", encoding="utf-8")
    monkeypatch.setattr(maint, "REPO_ROOT", tmp_path)
    monkeypatch.delenv("MAGPIE_EPHEMERA_GC", raising=False)

    captured: dict[str, object] = {}

    def _fake_run(argv, **kwargs):
        captured["argv"] = list(argv)
        captured["cwd"] = kwargs.get("cwd")
        return subprocess.CompletedProcess(argv, 0, stdout="ok\n", stderr="")

    monkeypatch.setattr(subprocess, "run", _fake_run)

    entry = maint.run_stage(_EPHEMERA_STAGE, None)
    assert entry["status"] == "ok"
    assert entry["exit_code"] == 0
    assert entry.get("skipped") is None
    assert captured["argv"] == [
        sys.executable,
        str(script),
        "--ephemera-only",
    ]
    assert captured["cwd"] == str(tmp_path)
