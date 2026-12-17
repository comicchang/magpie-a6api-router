"""billing_switch 错误路径契约：损坏 circuits.json 不得崩溃/不得静默覆盖（red-team P1-1）。

回归: 2d768ee 曾删掉 SwitchError/LOCATOR_KINDS import，坏 HEAD 上 28 passed 仍全绿；
此用例确保 Circuits schema 损坏时 switch_fn 返回 ok=False + SwitchError 文本（JSON 包可出）。
"""
from __future__ import annotations

import json
import sys
from pathlib import Path

REPO = Path(__file__).resolve().parent.parent
if str(REPO) not in sys.path:
    sys.path.insert(0, str(REPO))

from scripts.routing._plugin_engine import load_engine_module  # noqa: E402

bs = load_engine_module("billing_switch")


def _make_fake_repo(tmp_path: Path) -> Path:
    """构造最小合规的 fallback/models 夹具，使测试在独立仓与嵌套宿主内均零外部依赖。"""
    fake_repo = tmp_path / "repo"
    omp_dir = fake_repo / "profiles" / "omp"
    omp_dir.mkdir(parents=True, exist_ok=True)
    (omp_dir / "billing-route-fallback.json").write_text(
        json.dumps(
            {
                "schema_version": 2,
                "stations": {
                    "a6api": {
                        "provider_ids": ["A6API"],
                        "aliases": {},
                        "global_breakable": True,
                    }
                },
            },
            ensure_ascii=False,
            indent=2,
        ),
        encoding="utf-8",
    )
    (omp_dir / "models.yml").write_text(
        "providers:\n  A6API:\n    models:\n      - id: deepseek-v4.1-flash-1017\n",
        encoding="utf-8",
    )
    return fake_repo


def test_corrupt_circuits_schema_returns_ok_false_not_crash(tmp_path: Path) -> None:
    fake_repo = _make_fake_repo(tmp_path)
    state_dir = tmp_path / "state"
    state_dir.mkdir()
    bad = state_dir / "circuits.json"
    bad.write_text(json.dumps({"schema_version": 99, "revision": 0, "entries": []}, ensure_ascii=False, indent=2))
    fn = bs.make_switch_fn(
        repo_root=fake_repo,
        env=None,
        run_setup=False,
        dry_run=False,
        state_dir=str(state_dir),
        live_config_dir=str(tmp_path / "live"),
        consumer_models_path=str(tmp_path / "models.yml"),
        readback_skip=("all",),
    )
    out = fn({"kind": "breaker", "scope": "station", "station_id": "a6api", "reason": "fund_exhausted"})
    assert out["ok"] is False
    assert "circuits schema_version 非" in str(out.get("error") or ""), out
    # 损坏档不被覆盖
    assert json.loads(bad.read_text(encoding="utf-8"))["schema_version"] == 99


def test_corrupt_circuits_json_returns_ok_false(tmp_path: Path) -> None:
    fake_repo = _make_fake_repo(tmp_path)
    state_dir = tmp_path / "state"
    state_dir.mkdir()
    bad = state_dir / "circuits.json"
    bad.write_text("{not json", encoding="utf-8")
    fn = bs.make_switch_fn(
        repo_root=fake_repo,
        env=None,
        run_setup=False,
        dry_run=False,
        state_dir=str(state_dir),
        live_config_dir=str(tmp_path / "live"),
        consumer_models_path=str(tmp_path / "models.yml"),
        readback_skip=("all",),
    )
    out = fn({"kind": "breaker", "scope": "station", "station_id": "a6api", "reason": "fund_exhausted"})
    assert out["ok"] is False
    assert "circuits 损坏" in str(out.get("error") or ""), out
    assert bad.read_text(encoding="utf-8") == "{not json"
