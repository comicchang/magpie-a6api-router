#!/usr/bin/env python3
"""test-guard —— 现象自动断流与恢复巡检（2026-12-14 用户裁定）。

定位（多账号 fail-safe 的「测试/事件防护」增强）：
- 当某账号出现批量欠费特征（http_403_prededuct / http_402_balance /
  http_403_balance，fail_count ≥ 2）或控制台凭据失效（auth_failed）时，
  **立即断流该账号**：冷却（默认 300s = 固定几分钟重试）+ 摘出路由候选
  （resolve 跳过冷却账号） + plugin-auth 槽 `disabled: true` 标记。
  避免被测试/压测打穿的账号继续拖垮下游 agent（流量自动留在另一条健康账号）。
- 断流账号按固定间隔轻量重试（控制台余额探针，与 spend-watch 同源）；
  探测恢复（余额 ≥ LOW_Balance、认证成功）即自动放出（mark healthy +
  移除 disabled 标记）。
- 单账号模式同样生效（无备选时恢复完全靠探测，不再干等 30 分钟冷却）。
- 自动链零主动模型探针（不发 completion）；只读控制台余额接口。
- kill switch：touch ~/.cache/magpie/test-guard.disabled

输出契约：job="a6api-test-guard"，status ∈ healthy|findings|disabled|error，
exit 0/1/2 与宿主 EXIT_BY_STATUS 同口径（findings=有断流/恢复事件=exit 1）。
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
import json
import os
import sys
import time
from pathlib import Path

from .. import load_engine_module as _load_engine_module
from . import a6api_spend_watch as _SPEND

_ACCOUNTS = _load_engine_module("a6api_accounts")

from .._compat import kill_switch_candidates, resolve_cache_path

JOB_NAME = "a6api-test-guard"
KILL_SWITCH_PATH = resolve_cache_path("test-guard.disabled")
_DEFAULT_KILL_SWITCH_PATH = KILL_SWITCH_PATH
DEFAULT_RETRY_S = 300  # 用户裁定「固定几分钟重试，恢复后自动恢复」
EXHAUSTED_RETRY_BACKOFF_S = 6 * 3600  # 余额持续耗尽备用账号的长退避休眠间隔（避免每分钟空转刷 fail_count）
EXHAUSTED_BACKOFF_MIN_FAILS = 4
DEFAULT_BASE = "https://cf.a6api.net"
LOW_BALANCE_USD = 0.01  # 与 engine/a6api_accounts.LOW_BALANCE_USD 一致
# 现象识别：批量欠费/预扣失败/控制台凭据失效（有界阈值，避免单次瞬时抖动误断）
CUT_REASONS = frozenset({"http_403_prededuct", "http_402_balance", "http_403_balance", "auth_failed"})
MIN_FAIL_COUNT = 2
MARK_PREFIX = "test_guard."


# ---- 纯逻辑（可注入 probe 单测） ------------------------------------------------

def detect_cut_candidates(state: dict, *, min_fail: int = MIN_FAIL_COUNT,
                          configured_ids: frozenset[str] | None = None,
                          disabled_ids: frozenset[str] | None = None) -> list[tuple[str, str]]:
    """返回需要断流升级的 (account_id, 原始原因)。

    现象口径：状态表里该账号已出现批量欠费/预扣失败/凭据失效记录
    （fail_count ≥ 2 且 reason 属于 CUT_REASONS）。已有 test_guard 标记的不重复升级。
    显式给出 `configured_ids` 时跳过已不在账号注册表里的幽灵条目；
    显式给出 `disabled_ids` 时跳过 ENV 显式禁用账号。
    """
    out: list[tuple[str, str]] = []
    accounts_map = state.get("accounts") or {}
    if not isinstance(accounts_map, dict):
        return out
    for aid, entry in accounts_map.items():
        if not isinstance(entry, dict):
            continue
        if configured_ids is not None and aid not in configured_ids:
            continue
        if disabled_ids is not None and aid in disabled_ids:
            continue
        if str(entry.get("status") or "") == "disabled":
            continue
        reason = str(entry.get("reason") or "")
        if reason.startswith(MARK_PREFIX):
            continue
        if reason in CUT_REASONS and int(entry.get("fail_count") or 0) >= min_fail:
            out.append((str(aid), reason))
    return out


def detect_retry_due(state: dict, now: float,
                     configured_ids: frozenset[str] | None = None,
                     disabled_ids: frozenset[str] | None = None) -> list[str]:
    """已断流账号中到期重试的 (account_id)（cooldown_until ≤ now）。

    跳过不在注册表里的幽灵账号与显式禁用账号，避免无意义空转重试。
    """
    out: list[str] = []
    accounts_map = state.get("accounts") or {}
    if not isinstance(accounts_map, dict):
        return out
    for aid, entry in accounts_map.items():
        if not isinstance(entry, dict):
            continue
        if configured_ids is not None and aid not in configured_ids:
            continue
        if disabled_ids is not None and aid in disabled_ids:
            continue
        if str(entry.get("status") or "") == "disabled":
            continue
        reason = str(entry.get("reason") or "")
        if not reason.startswith(MARK_PREFIX):
            continue
        until = entry.get("cooldown_until")
        is_ts = isinstance(until, (int, float)) and not isinstance(until, bool)
        due = (not is_ts) or float(until) <= now
        if due:
            out.append(str(aid))
    return out


def _exhausted_backoff_s(retry_s: float) -> float:
    raw = str(os.environ.get("A6API_TEST_GUARD_EXHAUSTED_RETRY_S") or "").strip()
    if raw:
        try:
            val = float(raw)
            if val > 0:
                return max(float(retry_s), val)
        except ValueError:
            pass
    return max(float(retry_s), float(EXHAUSTED_RETRY_BACKOFF_S))


def _is_depleted_balance(val: object) -> bool:
    return (
        isinstance(val, (int, float))
        and not isinstance(val, bool)
        and float(val) <= LOW_BALANCE_USD
    )


def _slots_for_account(
    doc: dict,
    account_id: str,
    *,
    plugin_auth_path: str | Path | None = None,
) -> list[str]:
    """目标账号在 plugin-auth 中的槽位键：命名槽 + 按 uid 归属的裸槽。

    裸槽轮换后归属活跃账号（a6api_accounts.rotate_bare_auth_slot），按约定键
    `a6api` 写 disabled 会误伤另一账号的裸槽，故裸槽只在 console uid 与目标
    账号一致时才写；账号不在注册表且目标为 default 时回落旧约定（裸槽）。
    """
    keys: list[str] = []
    named = f"a6api#{account_id}"
    named_slot = doc.get(named)
    if isinstance(named_slot, dict):
        keys.append(named)
    bare = doc.get("a6api")
    if isinstance(bare, dict) and "a6api" not in keys:
        bare_uid = _ACCOUNTS._parse_plugin_console_auth(bare)[1]
        named_uid = (
            _ACCOUNTS._parse_plugin_console_auth(named_slot)[1]
            if isinstance(named_slot, dict)
            else ""
        )
        if named_uid:
            if bare_uid == named_uid:
                keys.append("a6api")
        else:
            try:
                accts = _ACCOUNTS.load_accounts(
                    os.environ,
                    plugin_auth_path=plugin_auth_path,
                    include_plugin_auth=True,
                )
            except Exception:
                accts = ()
            acct = next((a for a in accts if a.id == account_id), None)
            if acct is not None and acct.console_uid:
                if bare_uid == acct.console_uid:
                    keys.append("a6api")
            elif acct is None and account_id == "default":
                keys.append("a6api")
    return keys


def mark_disabled(account_id: str, disabled: bool, *, path: str | Path | None = None) -> None:
    """在 plugin-auth.json 槽位写/清除 `disabled` 标记（持共享文件锁 + 0600 原子写）。

    引擎 env 模式由冷却状态保证摘流；此标记服务于 plugin-auth 加载模式与
    magpie 账号存储的显式禁用（尽力而为，失败仅告警不阻止状态机推进）。
    """
    import tempfile

    p = Path(path) if path else Path(_ACCOUNTS.default_plugin_auth_path(os.environ))
    with _ACCOUNTS._acquire_plugin_auth_lock(p):
        try:
            doc = json.loads(p.read_text(encoding="utf-8"))
        except (OSError, ValueError):
            return
        _keys = _slots_for_account(doc, account_id, plugin_auth_path=p)
        if not _keys:
            return
        for key in _keys:
            slot = doc[key]
            if disabled:
                slot["disabled"] = True
            else:
                slot.pop("disabled", None)
        payload = json.dumps(doc, ensure_ascii=False, indent=2) + "\n"
        fd, tmp_name = tempfile.mkstemp(prefix=f".{p.name}.guard.", suffix=".tmp", dir=str(p.parent))
        try:
            if hasattr(os, "fchmod"):
                os.fchmod(fd, 0o600)
            with os.fdopen(fd, "w", encoding="utf-8") as fh:
                fd = -1
                fh.write(payload)
                fh.flush()
                os.fsync(fh.fileno())
            os.replace(tmp_name, p)
        except BaseException:
            if fd >= 0:
                try:
                    os.close(fd)
                except OSError:
                    pass
            try:
                os.unlink(tmp_name)
            except OSError:
                pass
            raise


def perform_cut(account_id: str, reason: str, *, retry_s: float = DEFAULT_RETRY_S,
                state_file: str | Path | None = None,
                plugin_auth: str | Path | None = None,
                now: float | None = None) -> dict:
    """断流：冷却（固定几分钟重试）+ 自动晋升下一健康账号 + plugin-auth 标记。"""
    res = _ACCOUNTS.record_account_failure(
        account_id,
        reason=f"{MARK_PREFIX}{reason}",
        status="cooldown",
        cooldown_s=float(retry_s),
        state_file=state_file,
        plugin_auth_path=plugin_auth,
        now=now,
    )
    try:
        mark_disabled(account_id, True, path=plugin_auth)
    except Exception:
        pass  # 标记尽力而为，冷却状态才是引擎摘流的真源
    return {
        "account": res.account.id if res.account else account_id,
        "reason": reason,
        "cooldown_s": float(retry_s),
        "active": res.account.id if res.account else None,
    }


def probe_balance(account_id: str, *, base: str = DEFAULT_BASE,
                  env: dict | None = None) -> tuple[bool, float | None, str]:
    """轻量控制台余额探针（读 only；与 spend-watch fetch_balance 同源）。

    返回 (healthy, balance_usd, error_text)。healthy = 认证成功且余额 ≥ LOW_BALANCE_USD。
    """
    source = os.environ if env is None else env
    try:
        accounts = _ACCOUNTS.load_accounts(source, include_plugin_auth=True)
    except Exception as exc:
        return False, None, f"accounts_load: {type(exc).__name__}: {exc}"
    acct = next((a for a in accounts if a.id == account_id), None)
    if acct is None:
        return False, None, f"未知账号: {account_id}"
    if not acct.has_console_auth:
        return False, None, "无控制台凭据（不可探测）"
    try:
        balance = _SPEND.fetch_balance(
            base, str(acct.console_api_key or ""), str(acct.console_uid or ""),
            console_token=str(acct.console_api_key or ""),
        )
    except Exception as exc:
        return False, None, f"probe: {type(exc).__name__}: {exc}"
    healthy = balance >= LOW_BALANCE_USD
    return healthy, balance, ("" if healthy else f"余额 ${balance:.4f} < ${LOW_BALANCE_USD:.2f}")


def perform_restore(account_id: str, balance_usd: float | None = None, *,
                    state_file: str | Path | None = None,
                    plugin_auth: str | Path | None = None,
                    now: float | None = None) -> dict:
    """自动放出：标记健康 + 清冷却 + 移除 disabled 标记。"""
    _ACCOUNTS.mark_account_healthy(account_id, balance_usd=balance_usd, state_file=state_file, now=now)
    try:
        mark_disabled(account_id, False, path=plugin_auth)
    except Exception:
        pass
    return {"account": account_id, "balance_usd": balance_usd}


def run_test_guard(state_file: str | Path | None = None, *, retry_s: float = DEFAULT_RETRY_S,
                   base: str = DEFAULT_BASE, now: float | None = None,
                   probe: callable | None = None, plugin_auth: str | Path | None = None) -> dict:
    """一轮 test-guard。返回 (alerts, summary)。纯逻辑路径不触发网络（probe 可注入）。"""
    now_ts = time.time() if now is None else float(now)
    state = _ACCOUNTS.load_account_state(state_file)
    try:
        loaded_accounts = _ACCOUNTS.load_accounts(os.environ, include_plugin_auth=True)
        configured_ids = frozenset(a.id for a in loaded_accounts)
        disabled_ids = frozenset(
            a.id for a in loaded_accounts
            if _ACCOUNTS._env_account_disabled(os.environ, a.id)
        )
    except Exception:
        configured_ids = frozenset()
        disabled_ids = frozenset()
    probe_fn = probe if probe is not None else probe_balance
    alerts: list[dict] = []
    summary: list[dict] = []

    for aid, reason in detect_cut_candidates(
        state, configured_ids=configured_ids, disabled_ids=disabled_ids
    ):
        cut = perform_cut(aid, reason, retry_s=retry_s, state_file=state_file,
                          plugin_auth=plugin_auth, now=now_ts)
        summary.append(cut)
        alerts.append({
            "kind": "test-guard-cut",
            "key": aid,
            "msg": f"账号 {aid} 检测到批量欠费现象（{reason}×fail_count≥2），已自动断流{int(retry_s)}s 重试；下游流量走 "
                   f"{cut.get('active') or '无备选'}",
        })

    for aid in detect_retry_due(
        state, now_ts, configured_ids=configured_ids, disabled_ids=disabled_ids
    ):
        # probe_fn 契约：(aid, base=...) -> (healthy, balance, err)
        healthy, balance, err = probe_fn(aid, base=base)
        if healthy:
            restored = perform_restore(aid, balance, state_file=state_file,
                                      plugin_auth=plugin_auth, now=now_ts)
            summary.append(restored)
            alerts.append({
                "kind": "test-guard-restore",
                "key": aid,
                "msg": f"账号 {aid} 探针恢复（余额 ${balance:.4f}），已自动放出",
            })
        else:
            prev_entry = (state.get("accounts") or {}).get(aid) or {}
            prev_fails = int(prev_entry.get("fail_count") or 0)
            probe_depleted = _is_depleted_balance(balance)
            persistently_depleted = (
                _is_depleted_balance(prev_entry.get("last_balance_usd"))
                and prev_fails >= EXHAUSTED_BACKOFF_MIN_FAILS
            )
            hibernating = probe_depleted or persistently_depleted
            next_cooldown_s = _exhausted_backoff_s(retry_s) if hibernating else float(retry_s)
            next_status = "exhausted" if hibernating else "cooldown"
            if isinstance(balance, (int, float)) and not isinstance(balance, bool):
                try:
                    _ACCOUNTS.update_account_balance(
                        aid, float(balance), state_file=state_file, now=now_ts
                    )
                except Exception:
                    pass
            extend = _ACCOUNTS.record_account_failure(
                aid, reason=f"{MARK_PREFIX}retry", status=next_status,
                cooldown_s=next_cooldown_s, state_file=state_file,
                plugin_auth_path=plugin_auth, now=now_ts,
            )
            summary.append({"account": aid, "retry": True, "error": err,
                            "cooldown_s": int(next_cooldown_s),
                            "hibernating": hibernating,
                            "active": extend.account.id if extend.account else None})
            try:
                mark_disabled(aid, True, path=plugin_auth)
            except Exception:
                pass
            if hibernating:
                msg = (
                    f"账号 {aid} 余额已耗尽（{err}），进入长退避休眠，"
                    f"{int(next_cooldown_s)}s 后重试"
                )
            else:
                msg = f"账号 {aid} 探针未恢复（{err}），保持断流，{int(next_cooldown_s)}s 后重试"
            alerts.append({
                "kind": "test-guard-retry",
                "key": aid,
                "msg": msg,
            })

    return {"alerts": alerts, "summary": summary}


# ---- CLI ---------------------------------------------------------------------

def _build_parser() -> argparse.ArgumentParser:
    p = argparse.ArgumentParser(prog="a6api_test_guard", description=__doc__)
    p.add_argument("--json", action="store_true", help="输出结构化 JSON")
    p.add_argument("--state-file", default=None, help="账号状态文件（默认跟随引擎）")
    p.add_argument("--plugin-auth", default=None, help="plugin-auth.json 覆盖路径")
    p.add_argument("--retry-s", type=float, default=DEFAULT_RETRY_S, help=f"断流后的重试间隔（默认 {DEFAULT_RETRY_S}s）")
    p.add_argument("--base", default=os.environ.get("A6API_BASE_URL", DEFAULT_BASE))
    return p


def main(argv: list[str] | None = None) -> int:
    args = _build_parser().parse_args(argv)
    started = time.time()
    iso_fmt = time.strftime("%Y-%m-%dT%H:%M:%S%z")

    def packet(status: str, alerts: list[dict]) -> dict:
        return {
            "schema_version": 1,
            "job": JOB_NAME,
            "started_at": iso_fmt,
            "finished_at": time.strftime("%Y-%m-%dT%H:%M:%S%z"),
            "status": status,
            "alerts": alerts,
            "completeness": "none",
            "account_retry_s": int(args.retry_s),
        }

    _ks_candidates = (
        (KILL_SWITCH_PATH,)
        if KILL_SWITCH_PATH != _DEFAULT_KILL_SWITCH_PATH
        else kill_switch_candidates("test-guard.disabled")
    )
    if any(p.exists() for p in _ks_candidates):
        if args.json:
            print(json.dumps(packet("disabled", []), ensure_ascii=False))
        return 0

    try:
        result = run_test_guard(
            args.state_file, retry_s=args.retry_s, base=args.base, plugin_auth=args.plugin_auth,
        )
    except Exception as exc:
        if args.json:
            print(json.dumps(packet("error", [{
                "kind": "test-guard-error", "key": "", "msg": f"{type(exc).__name__}: {exc}",
            }]), ensure_ascii=False))
        return 2

    alerts = result["alerts"]
    status = "findings" if alerts else "healthy"
    if args.json:
        print(json.dumps(packet(status, alerts), ensure_ascii=False))
    elif alerts:
        for a in alerts:
            print(f"[{a['kind']}] {a['key']}: {a['msg']}")
    return 0 if status == "healthy" else 1


if __name__ == "__main__":
    raise SystemExit(main())