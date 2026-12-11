#!/usr/bin/env python3
"""Plan, run and compare paired model/cache probes. All conclusions UNVERIFIED."""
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
import datetime as dt
import json
import math
import os
import secrets
import sys
import time
import urllib.error
import urllib.parse
import urllib.request
from pathlib import Path

try:
    from .. import find_repo_root as _find_repo_root
except ImportError:
    def _find_repo_root(start: str | Path | None = None) -> Path:
        cur = Path(start or __file__).resolve()
        cur = cur.parent if cur.is_file() else cur
        for cand in (cur, *cur.parents):
            if (cand / "profiles" / "components.json").is_file():
                return cand
        raise FileNotFoundError(f"未找到仓库根目录（缺少 profiles/components.json），起点: {cur}")

REPO = _find_repo_root(__file__)
if str(REPO) not in sys.path:
    sys.path.insert(0, str(REPO))
from ..channel_ranker import number
from ..model_probe import (PROBE_IDS, SYSTEM, analyze, build_request, digest,
                                     grade, make_probes, parse_response)

RESERVED_BODY = {"model", "messages", "system", "temperature", "stream", "max_tokens", "max_completion_tokens"}


def load_config(path: Path) -> dict:
    config = json.loads(path.read_text(encoding="utf-8"))
    if not isinstance(config, dict):
        raise ValueError("config must be a JSON object")
    endpoints = config.get("endpoints")
    if not isinstance(endpoints, list) or len(endpoints) < 2:
        raise ValueError("config.endpoints must contain at least a candidate and a reference")
    names = set()
    for e in endpoints:
        if not isinstance(e, dict):
            raise ValueError("each endpoint must be an object")
        for key in ("name", "url", "model", "api_key_env", "role", "protocol"):
            if not isinstance(e.get(key), str) or not e[key]:
                raise ValueError(f"endpoint requires nonempty {key}")
        if e["name"] in names:
            raise ValueError(f"duplicate endpoint name: {e['name']}")
        names.add(e["name"])
        mode = e.get("routing_mode", "UNVERIFIED")
        if not isinstance(mode, str):
            raise ValueError("routing_mode must be a string")
        if mode.startswith("unpinned") and e.get("channel_id") is not None:
            raise ValueError("an unpinned route cannot claim a channel_id")
        if e["protocol"] not in ("openai", "anthropic") or e["role"] not in ("candidate", "reference"):
            raise ValueError(f"invalid protocol or role: {e['name']}")
        url = urllib.parse.urlparse(e["url"])
        if url.username or url.password or url.query or url.fragment:
            raise ValueError("use api_key_env/extra_headers_env, never credentials or query parameters in URL")
        if url.scheme != "https" and not (url.scheme == "http" and url.hostname in ("localhost", "127.0.0.1", "::1")):
            raise ValueError("endpoint must use HTTPS (HTTP allowed only on loopback)")
        for field in ("extra_body", "cache_extra_body"):
            options = e.get(field, {})
            if not isinstance(options, dict) or RESERVED_BODY.intersection(options):
                raise ValueError(f"{field} must be an object and cannot override {sorted(RESERVED_BODY)}")
        fields = e.get("cache_prefix_message_fields", {})
        if not isinstance(fields, dict) or set(fields).intersection({"role", "content"}):
            raise ValueError("cache_prefix_message_fields cannot override role/content")
        if e.get("max_tokens_field", "max_tokens") not in ("max_tokens", "max_completion_tokens"):
            raise ValueError("max_tokens_field must be max_tokens or max_completion_tokens")
        headers = e.get("extra_headers_env", {})
        if not isinstance(headers, dict) or not all(isinstance(k, str) and isinstance(v, str) for k, v in headers.items()):
            raise ValueError("extra_headers_env must map header names to environment variable names")
        if e.get("prices_usd_per_million") is not None:
            p = e["prices_usd_per_million"]
            if not isinstance(p, dict) or set(p) != {"input", "output", "read", "write"}:
                raise ValueError("prices_usd_per_million requires input, output, read, write")
            for k, v in p.items():
                number(v, f"prices.{k}")
        if "cache_hit_rate_24h_bps" in e:
            number(e["cache_hit_rate_24h_bps"], "cache_hit_rate_24h_bps", maximum=10_000)
    if not any(e["role"] == "reference" for e in endpoints) or not any(e["role"] == "candidate" for e in endpoints):
        raise ValueError("a reference endpoint and a candidate endpoint are required")
    config["temperature"] = number(config.get("temperature", 0), "temperature", maximum=2)
    max_tokens = config.get("max_output_tokens", 1024)
    if isinstance(max_tokens, bool) or not isinstance(max_tokens, int) or max_tokens < 1:
        raise ValueError("max_output_tokens must be a positive integer")
    config["max_output_tokens"] = max_tokens
    return config


def plan(config: dict, probes: list[dict], nonce: str, repetitions: int) -> dict:
    if repetitions < 1:
        raise ValueError("repetitions must be positive")
    per_endpoint = sum(1 if p["id"] == "cache" else repetitions for p in probes)
    chars = sum((len(SYSTEM)+len(p.get("prefix", ""))+len(p["prompt"])) *
                (1 if p["id"] == "cache" else repetitions) for p in probes)
    public = [{k: v for k, v in e.items() if k not in ("extra_headers_env",)} for e in config["endpoints"]]
    return {"status": "UNVERIFIED", "nonce": nonce, "repetitions": repetitions,
            "request_count": per_endpoint*len(public), "input_characters_estimate": chars*len(public),
            "character_count_is_not_token_count": True, "endpoints": public,
            "temperature": config["temperature"], "max_output_tokens": config["max_output_tokens"],
            "probes": probes}


class NoRedirect(urllib.request.HTTPRedirectHandler):
    def redirect_request(self, req, fp, code, msg, headers, newurl):
        raise ValueError("endpoint redirected; configure its final URL explicitly")


def _resolve_secret(env_name: str) -> str:
    val = (os.environ.get(env_name) or "").strip()
    return "" if (not val or val.startswith("__")) else val


def send_http(endpoint: dict, body: dict, timeout: float) -> dict:
    headers = {"Content-Type": "application/json"}
    key = _resolve_secret(endpoint["api_key_env"])
    if not key:
        raise KeyError(endpoint["api_key_env"])
    if endpoint["protocol"] == "anthropic":
        headers.update({"x-api-key": key, "anthropic-version": "2023-06-01"})
    else:
        headers["Authorization"] = "Bearer "+key
    for header, env_name in endpoint.get("extra_headers_env", {}).items():
        hv = _resolve_secret(env_name)
        if not hv:
            raise KeyError(env_name)
        headers[header] = hv
    req = urllib.request.Request(endpoint["url"], json.dumps(body, ensure_ascii=False).encode("utf-8"), headers)
    # No automatic retries: retries would contaminate cache warm-up evidence.
    with urllib.request.build_opener(NoRedirect()).open(req, timeout=timeout) as response:
        return json.load(response)


def collect(config: dict, probes: list[dict], nonce: str, repetitions: int, output: Path,
            timeout: float = 90, transport=send_http) -> int:
    errors = 0
    index = 0
    with output.open("x", encoding="utf-8") as stream:
        # Interleave reference/candidate fingerprint requests; keep each cache sequence sequential.
        for probe in probes:
            for rep in range(1 if probe["id"] == "cache" else repetitions):
                for e in config["endpoints"]:
                    index += 1
                    record = {"schema_version": 1, "status": "UNVERIFIED", "run_nonce": nonce,
                              "record_id": f"r{index:06d}", "endpoint": e["name"], "role": e["role"],
                              "protocol": e["protocol"], "requested_model": e["model"], "channel_id": e.get("channel_id"),
                              "routing_evidence": e.get("routing_evidence", "UNVERIFIED"),
                              "routing_mode": e.get("routing_mode", "UNVERIFIED"),
                              "claimed_cache_hit_rate": e["cache_hit_rate_24h_bps"]/10_000 if "cache_hit_rate_24h_bps" in e else None,
                              "prices_usd_per_million": e.get("prices_usd_per_million"),
                              "probe_id": probe["id"], "trial": probe.get("trial"), "phase": probe.get("phase"),
                              "repetition": rep, "metric": probe.get("metric"),
                              "stimulus_sha256": digest(json.dumps([SYSTEM, probe.get("prefix"), probe["prompt"]], ensure_ascii=False)),
                              "generation_settings": {"temperature": config["temperature"],
                                                      "max_output_tokens": 32 if probe["id"] == "cache" else config["max_output_tokens"]},
                              "started_at": dt.datetime.now(dt.timezone.utc).isoformat()}
                    started = time.perf_counter()
                    try:
                        body = build_request(e, probe, **{"temperature": config["temperature"],
                                             "max_tokens": record["generation_settings"]["max_output_tokens"]})
                        record["request_body_sha256"] = digest(json.dumps(body, ensure_ascii=False, sort_keys=True))
                        parsed = parse_response(e["protocol"], transport(e, body, timeout))
                        json.dumps(parsed, allow_nan=False)
                        record.update(parsed)
                        record["grade"] = None if record["truncated"] else grade(probe, record["text"])
                    except urllib.error.HTTPError as exc:
                        errors += 1
                        # Do not persist error bodies: gateways sometimes echo credentials.
                        record["error"] = {"type": "HTTPError", "status_code": exc.code}
                    except (OSError, ValueError, TypeError, KeyError) as exc:
                        errors += 1
                        record["error"] = {"type": type(exc).__name__, "message": "request_failed_or_malformed_response"}
                    record["elapsed_ms"] = (time.perf_counter()-started)*1000
                    stream.write(json.dumps(record, ensure_ascii=False, allow_nan=False)+"\n")
                    stream.flush()
    return errors


def write_result(data: dict, path: Path | None) -> None:
    text = json.dumps(data, ensure_ascii=False, indent=2, allow_nan=False)+"\n"
    if path:
        path.write_text(text, encoding="utf-8")
        print(f"UNVERIFIED result: {path}")
    else:
        print(text, end="")


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    sub = parser.add_subparsers(dest="command", required=True)
    for cmd in ("plan", "run"):
        p = sub.add_parser(cmd)
        p.add_argument("config", type=Path)
        p.add_argument("--output", type=Path, required=cmd == "run")
        p.add_argument("--nonce", help="reuse only when deliberately replaying a run; random by default")
        p.add_argument("--repetitions", type=int, default=3)
        p.add_argument("--context-records", type=int, default=1024)
        p.add_argument("--cache-records", type=int, default=512)
        p.add_argument("--cache-trials", type=int, default=3)
        p.add_argument("--probes", default=",".join(PROBE_IDS), help="comma-separated IDs")
        p.add_argument("--probe-file", type=Path, help="JSON array of additional held-out prompt/gold objects")
        if cmd == "run":
            p.add_argument("--max-requests", type=int, default=150)
            p.add_argument("--timeout", type=float, default=90)
    p = sub.add_parser("analyze")
    p.add_argument("records", type=Path)
    p.add_argument("--billing", type=Path, help="JSON object: local record_id -> independently billed USD")
    p.add_argument("--output", type=Path)
    args = parser.parse_args(argv)
    try:
        if args.command == "analyze":
            records = [json.loads(line) for line in args.records.read_text(encoding="utf-8").splitlines() if line.strip()]
            billing = json.loads(args.billing.read_text(encoding="utf-8")) if args.billing else None
            if billing is not None and not isinstance(billing, dict):
                raise ValueError("billing must be an object mapping record_id to USD")
            write_result(analyze(records, billing), args.output)
            return 0
        config = load_config(args.config)
        nonce = args.nonce or secrets.token_hex(16)
        selected = set(args.probes.split(","))
        if not selected or selected-set(PROBE_IDS):
            raise ValueError(f"--probes must select from {PROBE_IDS}")
        probes = [p for p in make_probes(nonce, args.context_records, args.cache_records, args.cache_trials) if p["id"] in selected]
        if args.probe_file:
            extra = json.loads(args.probe_file.read_text(encoding="utf-8"))
            if not isinstance(extra, list) or not all(isinstance(p, dict) and isinstance(p.get("id"), str) and
                    isinstance(p.get("prompt"), str) and p["id"] not in PROBE_IDS for p in extra):
                raise ValueError("probe-file must be an array with unique non-builtin id and prompt fields")
            if len({p["id"] for p in extra}) != len(extra):
                raise ValueError("duplicate probe-file IDs")
            probes += extra
        data = plan(config, probes, nonce, args.repetitions)
        if args.command == "plan":
            if args.output:
                write_result(data, args.output)
            print(json.dumps({k: v for k, v in data.items() if k not in ("probes", "endpoints")}, ensure_ascii=False, indent=2))
            return 0
        if data["request_count"] > args.max_requests:
            raise ValueError(f"planned {data['request_count']} requests exceeds --max-requests={args.max_requests}")
        if args.timeout <= 0 or not math.isfinite(args.timeout):
            raise ValueError("--timeout must be positive and finite")
        for e in config["endpoints"]:
            if "REPLACE" in e["url"] or "REPLACE" in e["model"]:
                raise ValueError("replace template endpoints/model IDs before running")
            for env_name in [e["api_key_env"], *e.get("extra_headers_env", {}).values()]:
                if not _resolve_secret(env_name):
                    raise ValueError(f"missing credential for {env_name}")
        errors = collect(config, probes, nonce, args.repetitions, args.output, args.timeout)
        print(f"UNVERIFIED {data['request_count']} requests, {errors} errors: {args.output}")
        return 1 if errors else 0
    except (OSError, ValueError, TypeError, KeyError) as exc:
        print(f"error: {exc}", file=sys.stderr)
        return 2


if __name__ == "__main__":
    raise SystemExit(main())
