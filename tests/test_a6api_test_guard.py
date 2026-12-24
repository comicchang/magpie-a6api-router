"""test-guard 现象断流/恢复状态机单测（纯逻辑，零网络，注入探针）。

覆盖：批量欠费现象识别、断流标记（冷却 + plugin-auth disabled）、
固定间隔重试到期判定、探针恢复自动放出、探针失败续冷却。
"""
from __future__ import annotations

import json
import pytest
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
    monkeypatch.setenv("MAGPIE_A6API_PLUGIN_AUTH_FILE", str(auth))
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


def test_resolve_active_account_keeps_rotated_standby_and_failovers_on_depletion(
    tmp_path, monkeypatch
) -> None:
    """轮换给非活跃槽位打 disabled=True 后，resolve_active_account 仍应看见备选并能自动 failover。"""
    _two_account_env(monkeypatch)
    auth = _plugin_auth(tmp_path, monkeypatch)
    state_file = tmp_path / "accounts-state.json"

    sw = accounts.switch_active_account(
        "comicchang", state_file=state_file, plugin_auth_path=auth, include_plugin_auth=True, now=100
    )
    assert sw.account is not None and sw.account.id == "comicchang"
    assert json.loads(auth.read_text())["a6api#default"]["disabled"] is True

    res = accounts.resolve_active_account(
        state_file=state_file, plugin_auth_path=auth, include_plugin_auth=True, now=101
    )
    assert res.account is not None and res.account.id == "comicchang"
    assert res.standby_accounts == ("default",)

    # 活跃账号余额归零后，只读解析应 failover 到 default（而非因槽位 disabled 判无备选）
    accounts.update_account_balance("comicchang", 0.0, state_file=state_file, now=102)
    res2 = accounts.resolve_active_account(
        state_file=state_file, plugin_auth_path=auth, include_plugin_auth=True, now=103
    )
    assert res2.account is not None and res2.account.id == "default"
    assert res2.reason == "failover_healthy"

    # ENV 显式禁用仍严格生效
    monkeypatch.setenv("A6API_ACCOUNT_DEFAULT_DISABLED", "1")
    res3 = accounts.resolve_active_account(
        state_file=state_file, plugin_auth_path=auth, include_plugin_auth=True, now=104
    )
    assert res3.account is not None and res3.account.id == "comicchang"
    assert res3.standby_accounts == ()


def test_usage_card_does_not_fallback_to_truncated_logs_when_stat_errors() -> None:
    """stat 全量合计失败（today_error 非空）时，禁止回落截断 log_rows 求和冒充全天消耗。"""
    status_mod = load_cli_module("a6api_status")
    now = 1797336000.0
    doc = {"wallet": {"balanceUsd": 3.5}, "account": {"tokens": [{}]}}
    rows = [{"type": 2, "created_at": now - 10, "quota": 500_000}]
    card, err = status_mod.usage_card(doc, rows, today_error="HTTP 502", now=now)
    assert err is None and card is not None
    assert "todayUsd" not in (card.get("nums") or {})
    assert card["nums"]["balanceUsd"] == 3.5


def test_mark_disabled_respects_explicit_path_uid(tmp_path, monkeypatch) -> None:
    """mark_disabled 显式传 path 时按该文件槽位 UID 匹配裸槽，不读宿主 plugin-auth。"""
    monkeypatch.delenv("A6API_ACCOUNTS", raising=False)
    monkeypatch.delenv("MAGPIE_A6API_PLUGIN_AUTH_FILE", raising=False)
    auth = tmp_path / "isolated-auth.json"
    auth.write_text(json.dumps({
        "a6api": {"type": "api", "key": "sk-comic", "consoleUid": "9999"},
        "a6api#comicchang": {"type": "api", "key": "sk-comic", "consoleUid": "9999"},
        "a6api#default": {"type": "api", "key": "sk-def", "consoleUid": "8888"},
    }))
    guard.mark_disabled("default", True, path=auth)
    doc = json.loads(auth.read_text())
    assert doc["a6api#default"]["disabled"] is True
    assert "disabled" not in doc["a6api"]


def test_billing_switch_error_symbols_present(tmp_path) -> None:
    """switch_roles 瘦身后 billing_switch 仍导出 SwitchError/LOCATOR_KINDS/EFFORT_SUFFIXES。"""
    import pytest

    bs = load_engine_module("billing_switch")
    assert hasattr(bs, "EFFORT_SUFFIXES") and len(bs.EFFORT_SUFFIXES) > 0
    assert hasattr(bs, "LOCATOR_KINDS") and "role" in bs.LOCATOR_KINDS
    assert hasattr(bs, "SwitchError")
    with pytest.raises(bs.SwitchError):
        bs.load_fallback(tmp_path / "missing.json")
    with pytest.raises(bs.SwitchError):
        bs._cli_locator("invalid-locator")


def test_switch_active_account_rolls_back_when_plugin_auth_rotation_fails(tmp_path, monkeypatch) -> None:
    """plugin-auth 坏档/缺失时切换必须回滚状态面并 fail-loud（Round3 红队 P1-3）。"""
    _two_account_env(monkeypatch)
    state_file = tmp_path / "accounts-state.json"
    missing_auth = tmp_path / "missing" / "plugin-auth.json"  # 不存在的路径

    with pytest.raises(RuntimeError, match="回滚"):
        accounts.switch_active_account(
            "comicchang", state_file=state_file,
            plugin_auth_path=missing_auth, include_plugin_auth=True, now=100,
        )
    # 状态面无残留切换：active_account 回到未设置（None）
    state = accounts.load_account_state(state_file)
    assert state.get("active_account") is None


def test_switch_active_account_applies_when_plugin_auth_already_consistent(tmp_path, monkeypatch) -> None:
    """裸槽已指向目标（无需改写）也视为同步成功，不误回滚（Round3 红队 P1-3）。"""
    _two_account_env(monkeypatch)
    auth = _plugin_auth(tmp_path, monkeypatch)
    state_file = tmp_path / "accounts-state.json"
    json.dump({"a6api": {"type": "api", "accountId": "comicchang", "key": "sk-comic"},
              "a6api#comicchang": {"type": "api", "accountId": "comicchang", "key": "sk-comic"},
              "a6api#default": {"type": "api", "accountId": "default", "key": "sk-default"}},
             open(auth, "w"))
    sw = accounts.switch_active_account(
        "comicchang", state_file=state_file, plugin_auth_path=auth,
        include_plugin_auth=True, now=100,
    )
    assert sw.account is not None and sw.account.id == "comicchang"

    # 切回 default 时裸槽还原为 default，且移除冗余备份槽 a6api#default（避免 UI 出现双卡片）
    sw_back = accounts.switch_active_account(
        "default", state_file=state_file, plugin_auth_path=auth,
        include_plugin_auth=True, now=105,
    )
    assert sw_back.account is not None and sw_back.account.id == "default"
    doc_back = json.loads(auth.read_text())
    assert doc_back["a6api"]["key"] == "sk-default"
    assert "a6api#default" not in doc_back
    assert doc_back["a6api#comicchang"]["disabled"] is True

    # 再次幂等切回 default（已无 a6api#default 备份槽）必须成功不抛异常
    sw_back2 = accounts.switch_active_account(
        "default", state_file=state_file, plugin_auth_path=auth,
        include_plugin_auth=True, now=110,
    )
    assert sw_back2.account is not None and sw_back2.account.id == "default"
    doc_back2 = json.loads(auth.read_text())
    assert doc_back2["a6api"]["key"] == "sk-default"
    assert "a6api#default" not in doc_back2

    # 裸槽存有未在任何具名槽备份的独立手工凭据时，切回 default 必须 fail-closed 拒绝覆盖
    json.dump({"a6api": {"type": "api", "accountId": "manual-x", "key": "sk-manual-unbacked", "consoleUid": "999"},
               "a6api#comicchang": {"type": "api", "accountId": "comicchang", "key": "sk-comic", "consoleUid": "200"}},
              open(auth, "w"))
    default_acct = accounts.A6ApiAccount(
        id="default",
        label="default",
        model_token="sk-default",
        console_api_key="ck-default",
        console_uid="100",
        token_name="tok",
        enabled=True,
    )
    assert accounts.rotate_bare_auth_slot(
        default_acct, plugin_auth_path=auth, include_plugin_auth=True,
    ) is False
    assert json.loads(auth.read_text())["a6api"]["key"] == "sk-manual-unbacked"

    # 同 UID 但裸槽更新了新 key（具名槽仍是旧 key）时，切回 default 亦必须 fail-closed 保护新 key
    json.dump({"a6api": {"type": "api", "accountId": "comicchang", "key": "sk-comic-newer", "consoleUid": "200"},
               "a6api#comicchang": {"type": "api", "accountId": "comicchang", "key": "sk-comic-old", "consoleUid": "200"}},
              open(auth, "w"))
    assert accounts.rotate_bare_auth_slot(
        default_acct, plugin_auth_path=auth, include_plugin_auth=True,
    ) is False
    assert json.loads(auth.read_text())["a6api"]["key"] == "sk-comic-newer"

    # 同 UID 但裸槽带独有 refresh token（具名槽无 refresh）时，切回 default 亦必须 fail-closed 保护且文件字节不变
    json.dump({"a6api": {"type": "oauth", "accountId": "comicchang", "key": "sk-comic", "refresh": "rf-unique", "consoleUid": "200"},
               "a6api#comicchang": {"type": "api", "accountId": "comicchang", "key": "sk-comic", "consoleUid": "200"}},
              open(auth, "w"))
    raw_before_rf = auth.read_bytes()
    assert accounts.rotate_bare_auth_slot(
        default_acct, plugin_auth_path=auth, include_plugin_auth=True,
    ) is False
    assert auth.read_bytes() == raw_before_rf

    # a6api#default 存在但 UID 与目标 default 冲突时，切回 default 必须 fail-closed 拒绝跨账号污染裸槽
    json.dump({"a6api": {"type": "api", "accountId": "comicchang", "key": "sk-comic", "consoleUid": "200"},
               "a6api#default": {"type": "api", "accountId": "other", "key": "sk-other", "consoleUid": "999"}},
              open(auth, "w"))
    assert accounts.rotate_bare_auth_slot(
        default_acct, plugin_auth_path=auth, include_plugin_auth=True,
    ) is False
    assert json.loads(auth.read_text())["a6api"]["key"] == "sk-comic"

    # _merge_same_id_account 遇到不同 uid/token 时不得跨账号回填 env 字段
    plugin_x = accounts.A6ApiAccount(
        id="default", label="manual", model_token="sk-manual-unbacked",
        console_api_key="", console_uid="999", token_name="tok", enabled=True,
    )
    merged_conflict = accounts._merge_same_id_account(plugin_x, default_acct)
    assert merged_conflict.console_api_key == ""
    assert merged_conflict.console_uid == "999"

    # rotate_bare_auth_slot 抛 OSError 时，switch_active_account 必须完整回滚状态面
    def _boom(*_args, **_kwargs):
        raise OSError("disk full")

    monkeypatch.setattr(accounts, "rotate_bare_auth_slot", _boom)
    before = accounts.load_account_state(state_file)
    with pytest.raises(OSError, match="disk full"):
        accounts.switch_active_account(
            "comicchang", state_file=state_file, plugin_auth_path=auth,
            include_plugin_auth=True, now=120,
        )
    assert accounts.load_account_state(state_file) == before




def _usage_event(eid: int, *, channel_id=42, cache_read_present=True, cache_read=10) -> dict:
    usage = {"prompt": 100, "output": 10, "input": 100}
    if cache_read_present:
        usage["cache_read"] = cache_read
    return {
        "type": "usage",
        "usage": usage,
        "charge": {"identity": f"evt-{eid}"},
        "evidence_ref": {"usage_protocol": "openai"},
        "channel_id": channel_id,
        "model": "glm-5.3-flash",
        "station_id": "a6api",
        "occurred_at": "2026-12-15T10:00:00+00:00",
    }


def test_measured_hits_distinguish_missing_vs_invalid_cache_read() -> None:
    """cache_read 字段缺失按 0 命中上账；字段存在但非法（负数/布尔）整条跳过（Round3 P2）。"""
    mh = load_engine_module("a6api_measured_hits")
    events = [
        _usage_event(1, cache_read_present=False),
        _usage_event(2, cache_read=-5),
        _usage_event(3, cache_read=True),
        _usage_event(4, cache_read=20),
    ]
    ev = mh.measured_hit_evidence(events, min_events=1, now=1797336000, window_s=14400)
    assert ev["skipped"]["invalid_usage"] == 2, ev["skipped"]
    # 缺字段事件（evt-1）按 0 命中上账；合法事件（evt-3 20/100）正常计入。
    groups = {g["model"] + "," + str(g["channel_id"]): g for g in ev["groups"]}
    assert groups["glm-5.3-flash,42"]["events"] == 2
    assert groups["glm-5.3-flash,42"]["missing_cache_read"] == 1
    assert ev["hits"]["glm-5.3-flash"][42] == 0.1


def test_overlay_never_falls_back_to_no_channel_bucket_for_members() -> None:
    """成员行评分面不从 hits[model][0]（无渠道组）回退：无渠道证据不是任何成员渠道的证据（Round3 P2）。"""
    mh = load_engine_module("a6api_measured_hits")
    measured = {"glm-5.3-flash": {0: 0.0}}
    rows = [{"model_name": "glm-5.3-flash", "channel_id": 42, "cache_hit_rate_24h": 7000}]
    out, cids = mh.overlay_cache_rates(rows, "glm-5.3-flash", measured)
    assert cids == set(), cids
    assert out[0]["cache_hit_rate_24h"] == 7000 and "cache_hit_state" not in out[0]


def test_maintenance_context_peer_console_accounts_under_balanced_strategy(tmp_path, monkeypatch) -> None:
    """balanced 策略下巡检上下文返回健康对端账号以同步维护双池；默认 sticky 下不触碰备用账号。"""
    _two_account_env(monkeypatch)
    monkeypatch.setenv("A6API_ACCOUNT_DEFAULT_CONSOLE_TOKEN", "ct-default-0001")
    monkeypatch.setenv("A6API_ACCOUNT_COMICCHANG_CONSOLE_TOKEN", "ct-comic-0002")
    monkeypatch.setenv("MAGPIE_A6API_DISABLE_PLUGIN_AUTH", "1")
    monkeypatch.setenv("MAGPIE_WORKSPACE", str(REPO))
    state_file = tmp_path / "accounts-state.json"
    monkeypatch.setenv("MAGPIE_A6API_ACCOUNTS_STATE_FILE", str(state_file))
    maint = load_cli_module("a6api_maintenance")
    monkeypatch.setattr(maint.a6api_scope, "active_models", lambda now=None: (["deepseek-v4.1-flash-1214"], [], {"mode": "active_only"}))

    # 默认 sticky：不触碰备用账号
    monkeypatch.delenv("A6API_ACCOUNT_BALANCE_STRATEGY", raising=False)
    ctx_sticky = maint.resolve_maintenance_context(now_ts=1797400000.0)
    assert ctx_sticky["active_id"] == "default"
    assert ctx_sticky["peer_console_accounts"] == []

    # balanced：返回健康对端 comicchang
    monkeypatch.setenv("A6API_ACCOUNT_BALANCE_STRATEGY", "balanced")
    ctx_bal = maint.resolve_maintenance_context(now_ts=1797400000.0)
    assert ctx_bal["active_id"] == "default"
    assert ctx_bal["peer_console_accounts"] == ["comicchang"]

    # 对端余额耗尽后自动排除出 peer_console_accounts
    accounts.update_account_balance("comicchang", 0.0, state_file=state_file, now=1797400001.0)
    ctx_dep = maint.resolve_maintenance_context(now_ts=1797400002.0)
    assert ctx_dep["peer_console_accounts"] == []
