"""Public repository hygiene guardrails.

Enforces:
1. Tracked binary allowlist (`docs/assets/{a6api-router-banner,dashboard,routing,usage}.png`).
2. Standalone `.gitignore` self-sufficiency without relying on `core.excludesFile`.
3. Zero private tokens, personal paths, or RFC1918 private IPs in tracked text files
   (excluding explicitly allowlisted synthetic test fixtures).
4. Valid XML for all tracked SVG assets.
"""
from __future__ import annotations

import re
import subprocess
import xml.etree.ElementTree as ET
from pathlib import Path

REPO = Path(__file__).resolve().parent.parent

ALLOWED_BINARIES = frozenset({
    "docs/assets/a6api-router-banner.png",
    "docs/assets/dashboard.png",
    "docs/assets/routing.png",
    "docs/assets/usage.png",
})

BINARY_SUFFIXES = frozenset({
    ".png", ".jpg", ".jpeg", ".gif", ".webp", ".ico",
    ".pdf", ".zip", ".tar", ".gz", ".woff", ".woff2",
    ".wasm", ".sqlite", ".sqlite3", ".db", ".pyc",
})

IGNORED_PATHS = (
    ".env",
    ".envs/dev.env",
    "sample.sqlite3",
    "state.db-wal",
    "state.db-shm",
    "stations.json",
    "state.json",
    "tmp/scratch.txt",
    "coverage/lcov.info",
    "dist/bundle.js",
    "events.jsonl",
    "logs/app.log",
    "node_modules/pkg/index.js",
    "__pycache__/mod.pyc",
)

# Synthetic fixture strings intentionally retained for unit tests (split to avoid self-matching).
SYNTHETIC_FIXTURE_ALLOWLIST: dict[str, frozenset[str]] = {
    "tests/test_a6api_test_guard.py": frozenset({"sk-" + "test-default-key-0001"}),
    "tests/test_peer_sync.py": frozenset({"gho_" + "1234567890abcdefghij"}),
}

_USERS_PREFIX = "/" + "Users/"
_HOME_PREFIX = "/" + "home/"

SECRET_AND_PRIVATE_PATTERNS: tuple[tuple[str, re.Pattern[str]], ...] = (
    ("api_key", re.compile(r"sk-[A-Za-z0-9_-]{20,}")),
    ("a8key_console_token", re.compile(r"uat_[A-Za-z0-9_-]{20,}")),
    ("github_token", re.compile(r"gh[pousr]_[A-Za-z0-9]{20,}")),
    ("aws_key", re.compile(r"AKIA[0-9A-Z]{16}")),
    ("private_key", re.compile(r"-----BEGIN (?:RSA |EC |OPENSSH )?PRIVATE KEY-----")),
    ("jwt", re.compile(r"eyJ[A-Za-z0-9_-]{20,}\.eyJ[A-Za-z0-9_-]{20,}")),
    (
        "private_ip",
        re.compile(
            r"\b(?:10\.\d{1,3}\.\d{1,3}\.\d{1,3}"
            r"|172\.(?:1[6-9]|2\d|3[01])\.\d{1,3}\.\d{1,3}"
            r"|192\.168\.\d{1,3}\.\d{1,3})\b"
        ),
    ),
    ("macos_user_path", re.compile(re.escape(_USERS_PREFIX) + r"[A-Za-z0-9._-]+")),
    ("linux_home_path", re.compile(r"(?<![A-Za-z0-9_.-])" + re.escape(_HOME_PREFIX) + r"[A-Za-z0-9._-]+")),
)


def _tracked_files() -> list[str]:
    out = subprocess.check_output(["git", "ls-files"], cwd=REPO, text=True)
    return [line for line in out.splitlines() if line]


def test_tracked_binary_allowlist() -> None:
    unexpected: list[str] = []
    for rel in _tracked_files():
        path = REPO / rel
        if not path.is_file():
            continue
        is_binary = path.suffix.lower() in BINARY_SUFFIXES
        if not is_binary:
            with path.open("rb") as fh:
                is_binary = b"\x00" in fh.read(8192)
        if is_binary and rel not in ALLOWED_BINARIES:
            unexpected.append(rel)
    assert not unexpected, f"unexpected tracked binary files: {unexpected}"


def test_gitignore_self_sufficient() -> None:
    not_ignored: list[str] = []
    for sample in IGNORED_PATHS:
        proc = subprocess.run(
            ["git", "-c", "core.excludesFile=/dev/null", "check-ignore", "-q", sample],
            cwd=REPO,
            capture_output=True,
            text=True,
        )
        if proc.returncode != 0:
            not_ignored.append(sample)
    assert not not_ignored, f"paths not ignored by repo .gitignore alone: {not_ignored}"


def test_no_secrets_personal_paths_or_private_ips() -> None:
    violations: list[str] = []
    for rel in _tracked_files():
        path = REPO / rel
        if not path.is_file() or path.suffix.lower() in BINARY_SUFFIXES:
            continue
        text = path.read_text(encoding="utf-8", errors="ignore")
        allowed = SYNTHETIC_FIXTURE_ALLOWLIST.get(rel, frozenset())
        for label, pattern in SECRET_AND_PRIVATE_PATTERNS:
            for match in pattern.finditer(text):
                token = match.group(0)
                if token in allowed:
                    continue
                violations.append(f"{rel}: {label} ({token[:32]})")
    assert not violations, "hygiene violations found:\n" + "\n".join(violations)


def test_svg_assets_valid_xml() -> None:
    svgs = [rel for rel in _tracked_files() if rel.lower().endswith(".svg")]
    assert "docs/assets/architecture-overview.svg" in svgs or (REPO / "docs/assets/architecture-overview.svg").is_file()
    candidates = sorted(set(svgs) | {"docs/assets/architecture-overview.svg"})
    for rel in candidates:
        ET.parse(REPO / rel)
