"""Tests for batch stage ordering, skipping, staleness detection, and failure propagation."""

from __future__ import annotations

import os
from pathlib import Path

from src.processing.run_batch_pipeline import PipelineStage, run_pipeline


def _complete(output: Path, timestamp: float | None = None) -> None:
    """Mark an output as finished the way Spark does, optionally at a fixed time."""
    output.mkdir(parents=True, exist_ok=True)
    marker = output / "_SUCCESS"
    marker.write_text("", encoding="utf-8")
    if timestamp is not None:
        os.utime(marker, (timestamp, timestamp))


def _stage(name: str, output: Path, calls: list[str], dependencies: tuple[str, ...] = (),
           fail: bool = False, group: str = "all") -> PipelineStage:
    def action() -> None:
        calls.append(name)
        if fail:
            raise RuntimeError(f"{name} failed")
        _complete(output)

    return PipelineStage(name, group, action, (output,), dependencies)


def _chain(tmp_path: Path, calls: list[str], fail_middle: bool = False) -> list[PipelineStage]:
    return [
        _stage("bronze", tmp_path / "bronze", calls, group="ingest"),
        _stage("silver", tmp_path / "silver", calls, ("bronze",), fail=fail_middle, group="bronze-to-silver"),
        _stage("gold", tmp_path / "gold", calls, ("silver",), group="silver-to-gold"),
    ]


def _existing_layers(tmp_path: Path, **timestamps: float) -> None:
    for layer in ("bronze", "silver", "gold"):
        _complete(tmp_path / layer, timestamps.get(layer, 1_000.0))


def test_existing_outputs_are_skipped_when_nothing_upstream_changed(tmp_path):
    _existing_layers(tmp_path, bronze=1_000.0, silver=2_000.0, gold=3_000.0)
    calls: list[str] = []

    results = run_pipeline(None, definitions=_chain(tmp_path, calls))

    assert calls == []
    assert all(status.startswith("SKIPPED (outputs already exist") for status in results.values())


def test_rebuilt_upstream_stage_forces_downstream_rebuild(tmp_path):
    # Bronze is missing, Silver and Gold are left over from an earlier run.
    _complete(tmp_path / "silver", 2_000.0)
    _complete(tmp_path / "gold", 3_000.0)
    calls: list[str] = []

    results = run_pipeline(None, definitions=_chain(tmp_path, calls))

    assert calls == ["bronze", "silver", "gold"]
    assert set(results.values()) == {"SUCCESS"}


def test_outputs_older_than_an_upstream_output_from_an_earlier_run_are_rebuilt(tmp_path):
    # An earlier "--stages ingest" run rebuilt Bronze after Silver and Gold were written.
    _existing_layers(tmp_path, bronze=5_000.0, silver=2_000.0, gold=3_000.0)
    calls: list[str] = []

    run_pipeline(None, definitions=_chain(tmp_path, calls))

    assert calls == ["silver", "gold"]


def test_a_failed_stage_is_retried_by_the_next_run_without_force(tmp_path):
    _existing_layers(tmp_path, bronze=1_000.0, silver=2_000.0, gold=3_000.0)
    (tmp_path / "bronze" / "_SUCCESS").unlink()
    (tmp_path / "bronze").rmdir()
    first_calls: list[str] = []
    run_pipeline(None, definitions=_chain(tmp_path, first_calls, fail_middle=True))
    second_calls: list[str] = []

    results = run_pipeline(None, definitions=_chain(tmp_path, second_calls))

    assert first_calls == ["bronze", "silver"]
    assert second_calls == ["silver", "gold"]
    assert results["bronze"].startswith("SKIPPED (outputs already exist")


def test_force_reruns_every_stage(tmp_path):
    _existing_layers(tmp_path, bronze=1_000.0, silver=2_000.0, gold=3_000.0)
    calls: list[str] = []

    run_pipeline(None, force=True, definitions=_chain(tmp_path, calls))

    assert calls == ["bronze", "silver", "gold"]


def test_dry_run_executes_stages_even_when_outputs_exist(tmp_path):
    _existing_layers(tmp_path, bronze=1_000.0, silver=2_000.0, gold=3_000.0)
    calls: list[str] = []

    run_pipeline(None, dry_run=True, definitions=_chain(tmp_path, calls))

    assert calls == ["bronze", "silver", "gold"]


def test_selected_group_is_blocked_when_prerequisite_outputs_are_missing(tmp_path):
    calls: list[str] = []

    results = run_pipeline(None, stages="bronze-to-silver", definitions=_chain(tmp_path, calls))

    assert calls == []
    assert results == {"silver": "BLOCKED (missing prerequisites: bronze)"}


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
