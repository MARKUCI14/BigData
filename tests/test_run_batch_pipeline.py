"""Tests for batch stage ordering, skipping, and failure propagation."""

from __future__ import annotations

from pathlib import Path

from src.processing.run_batch_pipeline import PipelineStage, run_pipeline


def _stage(name: str, output: Path, calls: list[str], dependencies: tuple[str, ...] = (),
           fail: bool = False) -> PipelineStage:
    def action() -> None:
        calls.append(name)
        if fail:
            raise RuntimeError(f"{name} failed")
        output.mkdir(parents=True, exist_ok=True)

    return PipelineStage(name, "all", action, (output,), dependencies)


def _chain(tmp_path: Path, calls: list[str], fail_middle: bool = False) -> list[PipelineStage]:
    return [
        _stage("bronze", tmp_path / "bronze", calls),
        _stage("silver", tmp_path / "silver", calls, ("bronze",), fail=fail_middle),
        _stage("gold", tmp_path / "gold", calls, ("silver",)),
    ]


def test_existing_outputs_are_skipped_when_nothing_upstream_changed(tmp_path):
    for layer in ("bronze", "silver", "gold"):
        (tmp_path / layer).mkdir()
    calls: list[str] = []

    results = run_pipeline(None, definitions=_chain(tmp_path, calls))

    assert calls == []
    assert all(status.startswith("SKIPPED (outputs already exist") for status in results.values())


def test_rebuilt_upstream_stage_forces_downstream_rebuild(tmp_path):
    # Bronze is missing, Silver and Gold are left over from an earlier run.
    (tmp_path / "silver").mkdir()
    (tmp_path / "gold").mkdir()
    calls: list[str] = []

    results = run_pipeline(None, definitions=_chain(tmp_path, calls))

    assert calls == ["bronze", "silver", "gold"]
    assert set(results.values()) == {"SUCCESS"}


def test_force_reruns_every_stage(tmp_path):
    for layer in ("bronze", "silver", "gold"):
        (tmp_path / layer).mkdir()
    calls: list[str] = []

    run_pipeline(None, force=True, definitions=_chain(tmp_path, calls))

    assert calls == ["bronze", "silver", "gold"]


def test_failure_stops_the_pipeline_by_default(tmp_path):
    calls: list[str] = []

    results = run_pipeline(None, definitions=_chain(tmp_path, calls, fail_middle=True))

    assert calls == ["bronze", "silver"]
    assert results["silver"] == "FAILED"
    assert results["gold"].startswith("SKIPPED (pipeline stopped")


def test_continue_on_error_blocks_only_dependent_stages(tmp_path):
    calls: list[str] = []
    definitions = [
        *_chain(tmp_path, calls, fail_middle=True),
        _stage("independent", tmp_path / "independent", calls),
    ]

    results = run_pipeline(None, continue_on_error=True, definitions=definitions)

    assert results["gold"].startswith("BLOCKED (failed dependencies: silver")
    assert results["independent"] == "SUCCESS"
    assert "gold" not in calls
