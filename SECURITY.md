# Security

## Reporting

Open a private security advisory on the repository, or contact the maintainer listed in the repository profile. Do not open a public issue with credentials, cookies, or a working exploit.

Include the affected version, the command or page, the observed behavior, and the smallest reproduction you can share safely.

## Local service

- The HTTP server binds `127.0.0.1`.
- `Host` must be loopback.
- `Origin`, when present, must be loopback.
- State-changing requests require the `x-magpie-token` header carrying the CSRF token.
- Static files come from a fixed allowlist; path traversal is rejected.

## Secrets

- Credentials live in the private env file or Magpie's account store.
- Market snapshots, score caches, billing ledgers, and logs never contain keys, cookies, or account IDs.
- CLI output masks secrets.

## Files

State and cache files are written via temp file, `fsync`, `chmod 0600`, and `os.replace`. Account state and write gates are `0600`; their directories are `0700`.

## Write controls

- `MAGPIE_A6_ROUTE_APPLY=0` keeps route membership/quarantine writes read-only; billing-guard requires `--apply --enable-executors` and the `billing-guard.executors-on` gate.
- `scheduleOff: true` or `MAGPIE_A6_JOBS=0` stops the scheduler.
- Kill switches: `~/.cache/magpie/a6api-maintenance.disabled`, `~/.cache/magpie/billing-guard.disabled`.

## Scope

This plugin is an independent client for A6API. It does not proxy inference traffic and does not store prompts.
