"""test-guard 现象断流/恢复状态机单测（纯逻辑，零网络，注入探针）。

覆盖：批量欠费现象识别、断流标记（冷却 + plugin-auth disabled）、
固定间隔重试到期判定、探针恢复自动放出、探针失败续冷却。
"""
from __future__ import annotations

import json
import sys
import time
from pathlib import Path

REPO = Path(__file__).resolve().parent.parent
if str(REPO) not in sys.path:
    sys.path.insert(0, str(REPO))

from scripts.routing._plugin_engine import load_cli_module, load_engine_module  # noqa: E402

guard = load_cli_module("a6api_test_guard")
accounts = load_engine_module("a6api_accounts")


def _state(*, reason="http_403_prededuct", fail_count=3, cooldown_until=0, status="exhausted"):
    return {
        "schema_version": 1,
        "active_account": "default",
        "accounts": {
            "default": {
                "status": status, "reason": reason, "cooldown_until": cooldown_until,
                "fail_count": fail_count, "last_balance_usd": 0.0,
            },
            "comicchang": {
                "status": "healthy", "reason": "", "cooldown_until": 0,
                "fail_count": 0, "last_balance_usd": 3.5016,
            },
        },
        "updated_at": "2026-12-14T00:00:00Z",
    }


def _two_account_env(monkeypatch) -> None:
    monkeypatch.setenv("A6API_ACCOUNTS", "default,comicchang")
    monkeypatch.setenv("A6API_ACCOUNT_DEFAULT_MODEL_TOKEN", "sk-test-default-key-0001")
    monkeypatch.setenv("A6API_ACCOUNT_COMICCHANG_MODEL_TOKEN", "sk-test-comic-key-0002")
    monkeypatch.setenv("A6API_ACCOUNT_DEFAULT_CONSOLE_UID", "1111")
    monkeypatch.setenv("A6API_ACCOUNT_COMICCHANG_CONSOLE_UID", "2222")


def _plugin_auth(tmp_path, monkeypatch) -> Path:
    auth = tmp_path / "plugin-auth.json"
    auth.write_text(json.dumps({
        "a6api": {"type": "api", "key": "sk-test-default-key-0001", "consoleUid": "1111"},
        "a6api#comicchang": {"type": "api", "key": "sk-test-comic-key-0002", "consoleUid": "2222"},
    }))
    monkeypatch.setenv("DOTAI_A6API_PLUGIN_AUTH_FILE", str(auth))
    return auth


def test_detect_cut_candidates_requires_batch_failure() -> None:
    assert guard.detect_cut_candidates(_state()) == [("default", "http_403_prededuct")]
    assert guard.detect_cut_candidates(_state(fail_count=1)) == []
    assert guard.detect_cut_candidates(_state(reason="http_429")) == []
    assert guard.detect_cut_candidates(_state(reason="http_402_balance")) == [("default", "http_402_balance")]
    assert guard.detect_cut_candidates(_state(reason="auth_failed")) == [("default", "auth_failed")]


def test_detect_cut_candidates_skips_existing_mark() -> None:
    st = _state(reason="test_guard.http_403_prededuct")
    assert guard.detect_cut_candidates(st) == []


def test_detect_retry_due_respects_cooldown_timer() -> None:
    st = _state(reason="test_guard.http_403_prededuct", cooldown_until=1000)
    assert guard.detect_retry_due(st, now=1001) == ["default"]
    assert guard.detect_retry_due(st, now=999) == []
    st = _state(reason="http_403_prededuct", cooldown_until=0)
    assert guard.detect_retry_due(st, now=1001) == []


def test_cut_marks_cooldown_and_disables_plugin_slot(tmp_path, monkeypatch) -> None:
    _two_account_env(monkeypatch)
    auth = _plugin_auth(tmp_path, monkeypatch)
    state_file = tmp_path / "accounts-state.json"
    accounts.save_account_state(_state(), state_file)

    res = guard.run_test_guard(state_file, retry_s=300, now=100, plugin_auth=auth)
    kinds = [a["kind"] for a in res["alerts"]]
    assert "test-guard-cut" in kinds

    st = accounts.load_account_state(state_file)
    entry = st["accounts"]["default"]
    assert entry["status"] == "cooldown"
    assert entry["reason"] == "test_guard.http_403_prededuct"
    assert entry["cooldown_until"] == 100 + 300
    assert st["active_account"] == "comicchang"  # 自动晋升健康备选
    doc = json.loads(auth.read_text())
    assert doc["a6api#default"]["disabled"] is True
    assert "disabled" not in doc["a6api"]
    assert "disabled" not in doc["a6api#comicchang"]


def test_probe_healthy_auto_restores(tmp_path, monkeypatch) -> None:
    _two_account_env(monkeypatch)
    auth = _plugin_auth(tmp_path, monkeypatch)
    state_file = tmp_path / "accounts-state.json"
    accounts.save_account_state(
        _state(reason="test_guard.http_403_prededuct", cooldown_until=100, status="cooldown"), state_file)

    def probe(aid, base=""):
        return (True, 4.25, "")

    res = guard.run_test_guard(state_file, retry_s=300, now=101, probe=probe, plugin_auth=auth)
    kinds = [a["kind"] for a in res["alerts"]]
    assert "test-guard-restore" in kinds
    st = accounts.load_account_state(state_file)
    assert st["accounts"]["default"]["status"] == "healthy"
    assert st["accounts"]["default"]["reason"] == ""
    assert st["accounts"]["default"]["fail_count"] == 0
    assert st["accounts"]["default"]["last_balance_usd"] == 4.25
    assert "disabled" not in json.loads(auth.read_text())["a6api"]


def test_probe_failing_keeps_cut_and_extends_timer(tmp_path, monkeypatch) -> None:
    _two_account_env(monkeypatch)
    auth = _plugin_auth(tmp_path, monkeypatch)
    state_file = tmp_path / "accounts-state.json"
    accounts.save_account_state(
        _state(reason="test_guard.http_403_prededuct", cooldown_until=100, status="cooldown"), state_file)

    def probe(aid, base=""):
        return (False, None, "probe: RuntimeError: 401 AuthRequired")

    res = guard.run_test_guard(state_file, retry_s=300, now=101, probe=probe, plugin_auth=auth)
    kinds = [a["kind"] for a in res["alerts"]]
    assert "test-guard-retry" in kinds
    st = accounts.load_account_state(state_file)
    entry = st["accounts"]["default"]
    assert entry["reason"].startswith("test_guard.")
    assert entry["cooldown_until"] == 101 + 300
    doc = json.loads(auth.read_text())
    assert doc["a6api#default"]["disabled"] is True
    assert "disabled" not in doc["a6api"]


def test_cli_entrypoint_healthy_when_no_phenomenon(tmp_path, monkeypatch) -> None:
    _two_account_env(monkeypatch)
    state_file = tmp_path / "accounts-state.json"
    accounts.save_account_state(_state(reason=""), state_file)
    import subprocess

    proc = subprocess.run(
        [sys.executable, str(REPO / "scripts" / "a6api_test_guard.py"), "--json",
         "--state-file", str(state_file), "--retry-s", "300"],
        capture_output=True, text=True, cwd=str(REPO), timeout=60,
    )
    assert proc.returncode == 0
    out = json.loads(proc.stdout)
    assert out["status"] == "healthy"
    assert out["alerts"] == []


def test_compat_help_entrypoint() -> None:
    import subprocess

    proc = subprocess.run(
        [sys.executable, str(REPO / "scripts" / "a6api_test_guard.py"), "--help"],
        capture_output=True, text=True, cwd=str(REPO), timeout=60,
    )
    assert proc.returncode == 0
    assert "usage:" in proc.stdout.lower()