"""Tests for batch stage ordering, skipping, staleness detection, and failure propagation."""

from __future__ import annotations

import os
import sys
from pathlib import Path

import pytest
from pymongo import MongoClient

from src.processing import run_batch_pipeline
from src.processing.run_batch_pipeline import PipelineStage, build_stages, run_pipeline
from src.storage.load_to_mongodb import run_load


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


def test_real_stages_run_in_dependency_order_and_belong_to_the_documented_groups():
    stages = build_stages(None, dry_run=False)
    names = [stage.name for stage in stages]

    assert names == [
        "ingest-observations",
        "ingest-temperatures",
        "silver-observations",
        "silver-temperatures",
        "gold-monthly-statistics",
        "gold-analytics",
        "gold-to-mongodb",
    ]
    for position, stage in enumerate(stages):
        assert all(names.index(dependency) < position for dependency in stage.dependencies)
    assert {stage.group for stage in stages} == {"ingest", "bronze-to-silver", "silver-to-gold", "all"}
    assert [stage.name for stage in stages if stage.group == "ingest"] == names[:2]
    assert [stage.name for stage in stages if stage.group == "bronze-to-silver"] == names[2:4]
    assert [stage.name for stage in stages if stage.group == "silver-to-gold"] == names[4:6]
    assert stages[-1].dependencies == ("gold-analytics",)


def test_command_line_defaults_and_flags(monkeypatch):
    monkeypatch.setattr(sys, "argv", ["run_batch_pipeline.py"])
    args = run_batch_pipeline.parse_args()
    assert (args.stages, args.force, args.continue_on_error, args.dry_run) == ("all", False, False, False)

    monkeypatch.setattr(
        sys, "argv",
        ["run_batch_pipeline.py", "--stages", "silver-to-gold", "--force", "--continue-on-error", "--dry-run"],
    )
    args = run_batch_pipeline.parse_args()
    assert (args.stages, args.force, args.continue_on_error, args.dry_run) == ("silver-to-gold", True, True, True)


def test_unknown_stage_group_is_rejected(monkeypatch):
    monkeypatch.setattr(sys, "argv", ["run_batch_pipeline.py", "--stages", "load-mongodb"])
    with pytest.raises(SystemExit) as raised:
        run_batch_pipeline.parse_args()
    assert raised.value.code == 2


class _FakeSession:
    stopped = False

    def stop(self) -> None:
        self.stopped = True


class _FakeBuilder:
    def __init__(self, session: _FakeSession) -> None:
        self.session = session

    def appName(self, _name):
        return self

    def getOrCreate(self):
        return self.session


def _run_main(monkeypatch, statuses: dict[str, str]) -> tuple[int | None, _FakeSession, dict]:
    session = _FakeSession()
    received: dict = {}

    def fake_run_pipeline(spark, stages, force, continue_on_error, dry_run):
        received.update(stages=stages, force=force, continue_on_error=continue_on_error, dry_run=dry_run)
        return statuses

    monkeypatch.setattr(run_batch_pipeline.SparkSession, "builder", _FakeBuilder(session), raising=False)
    monkeypatch.setattr(run_batch_pipeline, "run_pipeline", fake_run_pipeline)
    monkeypatch.setattr(sys, "argv", ["run_batch_pipeline.py", "--stages", "ingest", "--force"])
    code = None
    try:
        run_batch_pipeline.main()
    except SystemExit as exit_request:
        code = exit_request.code
    return code, session, received


def test_main_exits_with_status_one_when_a_stage_failed(monkeypatch):
    code, session, received = _run_main(monkeypatch, {"a": "SUCCESS", "b": "FAILED"})

    assert code == 1
    assert session.stopped
    assert received["stages"] == "ingest" and received["force"] is True


def test_main_exits_normally_when_every_stage_succeeded_or_was_skipped(monkeypatch):
    code, session, _ = _run_main(monkeypatch, {"a": "SUCCESS", "b": "SKIPPED (outputs already exist)"})

    assert code is None
    assert session.stopped


def test_main_exits_with_status_one_when_a_stage_was_blocked(monkeypatch):
    code, _, _ = _run_main(monkeypatch, {"a": "FAILED", "b": "BLOCKED (failed dependencies: a)"})

    assert code == 1


def test_dry_run_is_passed_to_the_mongodb_loader(monkeypatch):
    received: dict = {}
    monkeypatch.setattr("src.storage.load_to_mongodb.run_load", lambda **kwargs: received.update(kwargs))
    mongodb_stage = build_stages("session", dry_run=True)[-1]

    mongodb_stage.action()

    assert received == {"spark": "session", "dry_run": True}


def test_loader_dry_run_counts_input_and_writes_nothing(spark, mongo_uri, tmp_path):
    paths = {}
    for name, rows in (("observations", 3), ("monthly", 5), ("correlations", 2)):
        paths[name] = tmp_path / name
        spark.range(rows).write.parquet(str(paths[name]))
    database_name = "dry_run_test"
    client = MongoClient(mongo_uri)
    client.drop_database(database_name)
    try:
        result = run_load(
            observations_path=paths["observations"],
            monthly_statistics_path=paths["monthly"],
            correlations_path=paths["correlations"],
            mongo_uri=mongo_uri,
            database_name=database_name,
            spark=spark,
            dry_run=True,
        )

        assert result == {
            "observations": {"would_process": 3},
            "monthly_statistics": {"would_process": 5},
            "correlations": {"would_process": 2},
        }
        assert database_name not in client.list_database_names()
    finally:
        client.drop_database(database_name)
        client.close()
