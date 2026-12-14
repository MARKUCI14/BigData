"""Tests for the foreachBatch step: valid/rejected split, dead letters and retry safety.

The MongoDB writers are replaced by recorders, so these tests cover everything the
micro-batch does before and around the write; the upsert itself is checked on the cluster.
"""

from __future__ import annotations

import json

import pytest

from src.streaming import stream_processor
from src.streaming.stream_processor import process_micro_batch


ALIASES = {"brasov": "Brașov", "cluj": "Cluj"}
CANONICAL = ["Brașov", "Cluj"]


def _event(observation_id: int, **changes) -> str:
    event = {
        "id": observation_id,
        "observed_on": "2025-06-15",
        "latitude": 45.72,
        "longitude": 25.66,
        "county": "Cluj",
        "timestamp": "2025-06-15T10:30:00Z",
        "source": "stream",
        **changes,
    }
    return json.dumps({key: value for key, value in event.items() if value is not None})


def _kafka_batch(spark, values: list[str], first_offset: int = 0):
    rows = [("butterfly-observations", 0, first_offset + position, bytearray(value.encode("utf-8")))
            for position, value in enumerate(values)]
    return spark.createDataFrame(rows, "topic string, partition int, offset long, value binary")


class Recorder:
    """Stands in for the two MongoDB writers and remembers what each one received."""

    def __init__(self, monkeypatch):
        self.upserts: list[dict] = []
        self.statistics: list[dict] = []
        monkeypatch.setattr(stream_processor, "upsert_valid_batch", self._upsert)
        monkeypatch.setattr(stream_processor, "update_realtime_statistics", self._statistics)

    def _upsert(self, batch, batch_id, mongo_uri, database_name):
        ids = sorted(row.event.id for row in batch.collect())
        self.upserts.append({"batch_id": batch_id, "ids": ids, "database": database_name})
        return len(ids)

    def _statistics(self, accepted, batch_id, run_id, mongo_uri, database_name):
        ids = sorted(row.event.id for row in accepted.collect())
        self.statistics.append({"batch_id": batch_id, "ids": ids, "run_id": run_id})
        return {"updated_counties": 0}


@pytest.fixture
def recorder(monkeypatch):
    return Recorder(monkeypatch)


def _run(spark, tmp_path, values, batch_id=0, first_offset=0):
    process_micro_batch(
        _kafka_batch(spark, values, first_offset),
        batch_id,
        ALIASES,
        CANONICAL,
        "mongodb://unused",
        "stream_unit_test",
        tmp_path / "dead_letters",
        "run-1",
    )


def _dead_letters(spark, tmp_path, batch_id):
    path = tmp_path / "dead_letters" / f"batch_id={batch_id}"
    return spark.read.parquet(str(path)).orderBy("offset").collect() if path.exists() else None


def test_only_valid_events_are_upserted_and_each_rejection_is_dead_lettered(spark, tmp_path, recorder):
    values = [
        _event(1),
        _event(2, county="Atlantis"),
        "this is not json",
        _event(4, latitude=10.0),
        _event(5, county="brasov"),
    ]

    _run(spark, tmp_path, values, batch_id=7)

    assert recorder.upserts == [{"batch_id": 7, "ids": [1, 5], "database": "stream_unit_test"}]
    rows = _dead_letters(spark, tmp_path, 7)
    assert [(row.offset, row.invalid_reason) for row in rows] == [
        (1, "unknown county"),
        (2, "invalid JSON message"),
        (3, "coordinates outside Romania bounds"),
    ]
    assert rows[1].raw_value == "this is not json"
    assert {(row.topic, row.partition, row.stream_batch_id) for row in rows} == {("butterfly-observations", 0, 7)}


def test_the_realtime_statistics_receive_only_the_accepted_events(spark, tmp_path, recorder):
    _run(spark, tmp_path, [_event(1), _event(2, county="Atlantis"), _event(3)], batch_id=4)

    assert recorder.statistics == [{"batch_id": 4, "ids": [1, 3], "run_id": "run-1"}]


def test_no_dead_letter_output_is_created_when_nothing_is_rejected(spark, tmp_path, recorder):
    _run(spark, tmp_path, [_event(1), _event(2)])

    assert not (tmp_path / "dead_letters").exists()
    assert recorder.upserts[0]["ids"] == [1, 2]


def test_each_batch_writes_to_its_own_dead_letter_directory(spark, tmp_path, recorder):
    _run(spark, tmp_path, ["bad one"], batch_id=1)
    _run(spark, tmp_path, ["bad two", "bad three"], batch_id=2, first_offset=10)

    assert sorted(path.name for path in (tmp_path / "dead_letters").iterdir()) == ["batch_id=1", "batch_id=2"]
    assert len(_dead_letters(spark, tmp_path, 1)) == 1
    assert len(_dead_letters(spark, tmp_path, 2)) == 2


def test_retrying_a_batch_replaces_its_dead_letters_instead_of_repeating_them(spark, tmp_path, recorder):
    values = [_event(1), "broken"]

    _run(spark, tmp_path, values, batch_id=3)
    _run(spark, tmp_path, values, batch_id=3)

    assert len(_dead_letters(spark, tmp_path, 3)) == 1
    assert [call["ids"] for call in recorder.upserts] == [[1], [1]]


def test_a_repeated_observation_id_inside_one_batch_is_upserted_once(spark, tmp_path, recorder):
    _run(spark, tmp_path, [_event(9), _event(9), _event(10), _event(9)])

    assert recorder.upserts[0]["ids"] == [9, 10]
    assert recorder.statistics[0]["ids"] == [9, 10]


def test_a_failed_upsert_stops_the_batch_so_spark_retries_it(spark, tmp_path, monkeypatch):
    def failing_upsert(*_args):
        raise RuntimeError("MongoDB is unavailable")

    monkeypatch.setattr(stream_processor, "upsert_valid_batch", failing_upsert)
    monkeypatch.setattr(stream_processor, "update_realtime_statistics", lambda *a: pytest.fail("must not run"))

    with pytest.raises(RuntimeError, match="MongoDB is unavailable"):
        _run(spark, tmp_path, [_event(1)])
