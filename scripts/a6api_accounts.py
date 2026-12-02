#!/usr/bin/env python3
"""A6API 多账号管理 CLI（薄入口，核心逻辑位于 engine/a6api_accounts.py）。

用法：
    python3 scripts/a6api_accounts.py status [--json]
    python3 scripts/a6api_accounts.py active [--json]
    python3 scripts/a6api_accounts.py switch <account_id> [--reason ...] [--json]
    python3 scripts/a6api_accounts.py failover [--account <id>] [--reason ...] [--cooldown 1800] [--json]
    python3 scripts/a6api_accounts.py reset <account_id> [--json]

说明：
- 当 `os.environ` 未导出 `A6API_*` 变量时，只读解析 `profiles/common/common.sh` 赋值行（绝不 exec shell）。
- 绝不输出任何原始 token / session 明文，仅打印脱敏指纹。
"""
from __future__ import annotations

import argparse
import json
import sys
import time
from collections.abc import Mapping, Sequence
from pathlib import Path

_REPO_ROOT = Path(__file__).resolve().parents[1]
if str(_REPO_ROOT) not in sys.path:
    sys.path.insert(0, str(_REPO_ROOT))

from scripts.routing._plugin_engine import load_engine_module

_ACCOUNTS = load_engine_module("a6api_accounts")
DEFAULT_COMMON_SH = _REPO_ROOT / "profiles" / "common" / "common.sh"


def _build_parser() -> argparse.ArgumentParser:
    common = argparse.ArgumentParser(add_help=False)
    common.add_argument(
        "--state-file",
        default=None,
        help="覆盖运行态文件路径（默认跟随 DOTAI_A6API_ACCOUNTS_STATE_FILE / billing-guard 目录）",
    )
    common.add_argument(
        "--common-sh",
        default=None,
        help="只读解析指定的 common.sh 路径（默认 profiles/common/common.sh）",
    )
    common.add_argument(
        "--no-common-sh",
        action="store_true",
        help="禁用 common.sh 回退，仅读取当前进程环境变量",
    )
    common.add_argument(
        "--plugin-auth",
        default=None,
        help="覆盖 Magpie plugin-auth.json 路径（默认 ~/.config/magpie/plugin-auth.json）",
    )
    common.add_argument(
        "--no-plugin-auth",
        action="store_true",
        help="禁用 Magpie plugin-auth.json 合并",
    )
    common.add_argument(
        "--json",
        action="store_true",
        help="输出结构化 JSON（仅含脱敏字段）",
    )

    parser = argparse.ArgumentParser(
        prog="a6api_accounts",
        description="A6API 多账号注册表与 fail-safe 状态机管理 CLI",
        parents=[common],
    )
    sub = parser.add_subparsers(dest="command", required=True)

    sub.add_parser("status", parents=[common], help="查看所有账号状态与当前活跃账号")
    sub.add_parser("active", parents=[common], help="输出当前活跃账号 id")

    p_switch = sub.add_parser("switch", parents=[common], help="手工切换活跃账号")
    p_switch.add_argument("account_id", help="目标账号 id")
    p_switch.add_argument("--reason", default="manual_switch", help="切换原因")

    p_failover = sub.add_parser(
        "failover", parents=[common], help="标记账号故障并自动切换到下一个健康备选账号"
    )
    p_failover.add_argument(
        "--account",
        default=None,
        help="指定故障账号 id（默认当前活跃账号）",
    )
    p_failover.add_argument("--reason", default="manual_failover", help="故障原因")
    p_failover.add_argument(
        "--status",
        choices=sorted(_ACCOUNTS.COOLDOWN_STATUSES),
        default="exhausted",
        help="故障状态类型（默认 exhausted）",
    )
    p_failover.add_argument(
        "--cooldown",
        type=int,
        default=_ACCOUNTS.DEFAULT_COOLDOWN_S,
        help=f"冷却秒数（默认 {_ACCOUNTS.DEFAULT_COOLDOWN_S}）",
    )

    p_reset = sub.add_parser("reset", parents=[common], help="清除指定账号的冷却/故障状态")
    p_reset.add_argument("account_id", help="要重置的账号 id")

    return parser


def _resolve_env(
    args: argparse.Namespace,
    env: Mapping[str, str] | None,
) -> dict[str, str]:
    if args.no_common_sh:
        return _ACCOUNTS.merged_account_env(env, common_sh_path=None)
    common_sh = Path(args.common_sh) if args.common_sh else DEFAULT_COMMON_SH
    return _ACCOUNTS.merged_account_env(env, common_sh_path=common_sh)


def _status_payload(
    resolution,
    state: dict,
    now_ts: float,
) -> dict[str, object]:
    active_id = resolution.account.id if resolution.account is not None else None
    accounts_state = state.get("accounts") if isinstance(state.get("accounts"), dict) else {}
    rows: list[dict[str, object]] = []
    for acct in resolution.all_accounts:
        summary = acct.masked_summary()
        st = dict(accounts_state.get(acct.id) or {})
        until = st.get("cooldown_until")
        in_cd = _ACCOUNTS.is_in_cooldown(state, acct.id, now_ts)
        rem_s = (
            max(0, int(float(until) - now_ts))
            if in_cd and isinstance(until, (int, float)) and not isinstance(until, bool)
            else 0
        )
        rows.append(
            {
                **summary,
                "active": acct.id == active_id,
                "runtime_status": st.get("status") or "healthy",
                "runtime_reason": st.get("reason") or "",
                "in_cooldown": in_cd,
                "cooldown_until": until if isinstance(until, (int, float)) else 0,
                "cooldown_remaining_s": rem_s,
                "fail_count": int(st.get("fail_count") or 0),
                "last_error_at": st.get("last_error_at"),
                "last_ok_at": st.get("last_ok_at"),
                "last_balance_usd": st.get("last_balance_usd"),
            }
        )
    return {
        "active_account": active_id,
        "reason": resolution.reason,
        "all_exhausted": resolution.all_exhausted,
        "standby_accounts": list(resolution.standby_accounts),
        "state_file": str(resolution.state_path),
        "last_failover": state.get("last_failover"),
        "updated_at": state.get("updated_at"),
        "accounts": rows,
    }


def _print_status_text(payload: dict[str, object]) -> None:
    active = payload["active_account"] or "none"
    standby = ", ".join(payload["standby_accounts"]) or "none"
    print(f"active_account: {active} (reason={payload['reason']}, all_exhausted={payload['all_exhausted']})")
    print(f"standby:        {standby}")
    print(f"state_file:     {payload['state_file']}")
    last_fo = payload.get("last_failover")
    if isinstance(last_fo, dict):
        print(
            f"last_failover:  {last_fo.get('from')} -> {last_fo.get('to')} "
            f"(reason={last_fo.get('reason')}, at={last_fo.get('at')})"
        )
    print("accounts:")
    for row in payload["accounts"]:
        marker = "*" if row["active"] else " "
        flags = []
        if not row["enabled"]:
            flags.append("disabled")
        if row["in_cooldown"]:
            flags.append(f"cooldown={row['cooldown_remaining_s']}s({row['runtime_status']}:{row['runtime_reason']})")
        else:
            flags.append(str(row["runtime_status"]))
        if row["last_balance_usd"] is not None:
            flags.append(f"balance=${float(row['last_balance_usd']):.4f}")
        tok_disp = row["model_token_masked"] or "none"
        uid_disp = row["uid"] or "-"
        print(
            f"  {marker} {row['id']} (label={row['label']}, model={tok_disp}, "
            f"console={row['console_auth_mode']}, uid={uid_disp}, token={row['token_name']}, "
            f"state={','.join(flags)})"
        )


def main(
    argv: Sequence[str] | None = None,
    *,
    env: Mapping[str, str] | None = None,
    now: float | None = None,
) -> int:
    parser = _build_parser()
    args = parser.parse_args(list(argv) if argv is not None else None)
    effective_env = _resolve_env(args, env)
    state_file = Path(args.state_file) if args.state_file else None
    plugin_auth_path = Path(args.plugin_auth) if args.plugin_auth else None
    if args.no_plugin_auth:
        include_plugin_auth: bool | None = False
    elif plugin_auth_path is not None:
        include_plugin_auth = True
    else:
        include_plugin_auth = env is None
    now_ts = time.time() if now is None else float(now)

    if args.command == "status":
        res = _ACCOUNTS.resolve_active_account(
            env=effective_env,
            state_file=state_file,
            now=now_ts,
            plugin_auth_path=plugin_auth_path,
            include_plugin_auth=include_plugin_auth,
        )
        state = _ACCOUNTS.load_account_state(res.state_path)
        payload = _status_payload(res, state, now_ts)
        if args.json:
            print(json.dumps(payload, ensure_ascii=False, indent=2))
        else:
            _print_status_text(payload)
        return 0

    if args.command == "active":
        res = _ACCOUNTS.resolve_active_account(
            env=effective_env,
            state_file=state_file,
            now=now_ts,
            plugin_auth_path=plugin_auth_path,
            include_plugin_auth=include_plugin_auth,
        )
        active_id = res.account.id if res.account is not None else None
        if args.json:
            print(
                json.dumps(
                    {
                        "active_account": active_id,
                        "reason": res.reason,
                        "all_exhausted": res.all_exhausted,
                        "standby_accounts": list(res.standby_accounts),
                    },
                    ensure_ascii=False,
                )
            )
        else:
            print(active_id or "none")
        return 0 if active_id is not None else 1

    if args.command == "switch":
        try:
            res = _ACCOUNTS.switch_active_account(
                args.account_id,
                env=effective_env,
                state_file=state_file,
                now=now_ts,
                reason=args.reason,
                plugin_auth_path=plugin_auth_path,
                include_plugin_auth=include_plugin_auth,
            )
        except (LookupError, ValueError) as exc:
            print(f"error[switch]: {exc}", file=sys.stderr)
            return 2
        active_id = res.account.id if res.account is not None else None
        if args.json:
            print(
                json.dumps(
                    {
                        "active_account": active_id,
                        "reason": res.reason,
                        "all_exhausted": res.all_exhausted,
                        "standby_accounts": list(res.standby_accounts),
                        "state_file": str(res.state_path),
                    },
                    ensure_ascii=False,
                )
            )
        else:
            print(f"switched active_account -> {active_id or 'none'} (reason={res.reason})")
        return 0

    if args.command == "failover":
        current = _ACCOUNTS.resolve_active_account(
            env=effective_env,
            state_file=state_file,
            now=now_ts,
            plugin_auth_path=plugin_auth_path,
            include_plugin_auth=include_plugin_auth,
        )
        target = args.account or (current.account.id if current.account is not None else None)
        if not target:
            print("error[failover]: 当前无可用活跃账号可切换", file=sys.stderr)
            return 2
        configured_ids = {a.id for a in current.all_accounts}
        target_norm = _ACCOUNTS.normalize_account_id(target)
        if target_norm not in configured_ids:
            print(
                f"error[failover]: 未知 A6API 账号: {target_norm!r}（已配置: {', '.join(a.id for a in current.all_accounts)}）",
                file=sys.stderr,
            )
            return 2
        res = _ACCOUNTS.record_account_failure(
            target_norm,
            reason=args.reason,
            status=args.status,
            cooldown_s=args.cooldown,
            env=effective_env,
            state_file=state_file,
            now=now_ts,
            plugin_auth_path=plugin_auth_path,
            include_plugin_auth=include_plugin_auth,
        )
        next_id = res.account.id if res.account is not None else None
        if args.json:
            print(
                json.dumps(
                    {
                        "failed_account": target_norm,
                        "active_account": next_id,
                        "reason": res.reason,
                        "all_exhausted": res.all_exhausted,
                        "standby_accounts": list(res.standby_accounts),
                        "state_file": str(res.state_path),
                    },
                    ensure_ascii=False,
                )
            )
        else:
            print(
                f"failover {target_norm} -> {next_id or 'none'} "
                f"(status={args.status}, reason={args.reason}, all_exhausted={res.all_exhausted})"
            )
        return 0

    if args.command == "reset":
        accounts = _ACCOUNTS.load_accounts(
            effective_env,
            plugin_auth_path=plugin_auth_path,
            include_plugin_auth=include_plugin_auth,
        )
        aid = _ACCOUNTS.normalize_account_id(args.account_id)
        path = _ACCOUNTS.default_state_file(effective_env) if state_file is None else state_file
        state_before = _ACCOUNTS.load_account_state(path)
        known = {a.id for a in accounts} | set((state_before.get("accounts") or {}).keys())
        if aid not in known:
            print(
                f"error[reset]: 未知 A6API 账号: {aid!r}（已配置: {', '.join(a.id for a in accounts)}）",
                file=sys.stderr,
            )
            return 2
        state_after = _ACCOUNTS.reset_account(aid, state_file=path, now=now_ts)
        if args.json:
            print(
                json.dumps(
                    {
                        "reset_account": aid,
                        "account_state": (state_after.get("accounts") or {}).get(aid),
                        "state_file": str(path),
                    },
                    ensure_ascii=False,
                )
            )
        else:
            print(f"reset {aid} -> healthy (state_file={path})")
        return 0

    return 2


if __name__ == "__main__":
    raise SystemExit(main())
