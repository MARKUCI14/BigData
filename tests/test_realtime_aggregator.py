"""Integration tests for idempotent real-time county statistics in MongoDB."""

from __future__ import annotations

import json
import uuid
from datetime import datetime, timedelta, timezone

import pytest
from pymongo import MongoClient
from pyspark.sql import functions as F

from src.streaming.realtime_aggregator import (
    RECENT_LIMIT,
    WINDOW_LIMIT,
    merge_window_counts,
    update_realtime_statistics,
)
from src.streaming.stream_processor import parse_and_validate_messages


ALIASES = {"brasov": "Brașov", "brașov": "Brașov", "cluj": "Cluj"}
CANONICAL = ["Brașov", "Cluj"]
pytestmark = pytest.mark.integration


def _event(observation_id: int, county: str, minute: int, observed_on: str = "2025-06-15") -> dict:
    return {
        "id": observation_id,
        "observed_on": observed_on,
        "latitude": 46.0,
        "longitude": 25.0,
        "county": county,
        "timestamp": f"2025-06-15T10:{minute:02d}:00Z",
        "source": "stream",
    }


def _accepted(spark, events: list[dict]):
    rows = [("butterfly-observations", 0, offset, bytearray(json.dumps(event).encode("utf-8")))
            for offset, event in enumerate(events)]
    batch = spark.createDataFrame(rows, "topic string, partition int, offset long, value binary")
    return parse_and_validate_messages(batch, ALIASES, CANONICAL).filter(F.col("invalid_reason") == "")


def _upsert_observations(database, accepted) -> None:
    """Mirror the Spark MongoDB connector upsert that runs before the aggregator."""
    for row in accepted.collect():
        database.observations.update_one(
            {"observation_id": row.event.id},
            {"$set": {
                "observation_id": row.event.id,
                "observed_on": datetime.combine(row.event.observed_on, datetime.min.time(), tzinfo=timezone.utc),
                "latitude": row.event.latitude,
                "longitude": row.event.longitude,
                "county": row.county,
                "timestamp": row.event.timestamp.replace(tzinfo=timezone.utc),
                "source": row.event.source,
            }},
            upsert=True,
        )


@pytest.fixture
def database(mongo_uri):
    name = f"bigdata_realtime_{uuid.uuid4().hex}"
    client = MongoClient(mongo_uri, serverSelectionTimeoutMS=5000)
    try:
        yield client[name]
    finally:
        client.drop_database(name)
        client.close()


@pytest.fixture
def run_batch(spark, database, mongo_uri):
    """Process one accepted micro-batch the way process_micro_batch does."""
    def run(events: list[dict], batch_id: int, run_id: str = "run-1") -> dict[str, int]:
        accepted = _accepted(spark, events)
        _upsert_observations(database, accepted)
        return update_realtime_statistics(accepted, batch_id, run_id, mongo_uri, database.name)

    return run


def test_counts_new_events_and_enriches_them_with_historical_temperature(database, run_batch):
    database.monthly_statistics.insert_one({"county": "Brașov", "year": 2025, "month": 6, "avg_temperature": 17.5})

    result = run_batch([_event(1, "brasov", 0), _event(2, "Brașov", 1), _event(3, "cluj", 2)], batch_id=0)

    assert result == {"new_observations": 3, "updated_counties": 2, "missing_temperatures": 1}
    brasov = database.realtime_statistics.find_one({"county": "Brașov"})
    assert brasov["total_observations"] == 2
    assert brasov["latest_observation_date"].date().isoformat() == "2025-06-15"
    assert [item["observation_id"] for item in brasov["recent_observations"]] == [1, 2]
    assert database.observations.find_one({"observation_id": 1})["associated_temperature"] == 17.5
    assert database.observations.find_one({"observation_id": 3})["associated_temperature"] is None


def test_retrying_the_same_spark_batch_does_not_double_count(database, run_batch):
    events = [_event(1, "Brașov", 0), _event(2, "Brașov", 1)]

    run_batch(events, batch_id=5)
    run_batch(events, batch_id=5)

    assert database.realtime_statistics.find_one({"county": "Brașov"})["total_observations"] == 2


def test_replayed_kafka_records_in_a_later_batch_are_not_counted_again(database, run_batch):
    run_batch([_event(1, "Brașov", 0)], batch_id=0)

    result = run_batch([_event(1, "Brașov", 0), _event(2, "Brașov", 3)], batch_id=1)

    assert result["new_observations"] == 1
    assert database.realtime_statistics.find_one({"county": "Brașov"})["total_observations"] == 2


def test_recent_observations_are_capped(database, run_batch):
    events = [_event(index, "Cluj", index) for index in range(1, RECENT_LIMIT + 4)]

    run_batch(events, batch_id=0)

    cluj = database.realtime_statistics.find_one({"county": "Cluj"})
    assert cluj["total_observations"] == RECENT_LIMIT + 3
    assert len(cluj["recent_observations"]) == RECENT_LIMIT
    assert cluj["recent_observations"][-1]["observation_id"] == RECENT_LIMIT + 3


def _event_at(observation_id: int, county: str, timestamp: datetime, observed_on: str = "2025-06-15") -> dict:
    event = _event(observation_id, county, 0, observed_on)
    event["timestamp"] = timestamp.strftime("%Y-%m-%dT%H:%M:%SZ")
    return event


def _windows(database, county: str) -> list[tuple[str, int]]:
    document = database.realtime_statistics.find_one({"county": county})
    return [(item["window_start"].strftime("%H:%M"), item["observations"]) for item in document["window_counts"]]


def test_observations_are_counted_per_county_in_one_minute_windows(database, run_batch):
    base = datetime(2025, 6, 15, 10, 0, tzinfo=timezone.utc)
    run_batch(
        [
            _event_at(1, "Cluj", base + timedelta(seconds=5)),
            _event_at(2, "Cluj", base + timedelta(seconds=50)),
            _event_at(3, "Cluj", base + timedelta(seconds=61)),
            _event_at(4, "Brașov", base + timedelta(seconds=10)),
        ],
        batch_id=0,
    )

    assert _windows(database, "Cluj") == [("10:00", 2), ("10:01", 1)]
    assert _windows(database, "Brașov") == [("10:00", 1)]
    assert database.realtime_statistics.find_one({"county": "Cluj"})["total_observations"] == 3


def test_a_window_spanning_two_micro_batches_adds_up(database, run_batch):
    base = datetime(2025, 6, 15, 10, 0, tzinfo=timezone.utc)
    run_batch([_event_at(1, "Cluj", base + timedelta(seconds=5))], batch_id=0)

    run_batch([_event_at(2, "Cluj", base + timedelta(seconds=40))], batch_id=1)

    assert _windows(database, "Cluj") == [("10:00", 2)]
    assert database.realtime_statistics.find_one({"county": "Cluj"})["total_observations"] == 2


def test_only_the_latest_windows_are_kept(database, run_batch):
    base = datetime(2025, 6, 15, 8, 0, tzinfo=timezone.utc)
    events = [_event_at(index, "Cluj", base + timedelta(minutes=index - 1)) for index in range(1, WINDOW_LIMIT + 6)]

    run_batch(events, batch_id=0)

    windows = database.realtime_statistics.find_one({"county": "Cluj"})["window_counts"]
    assert len(windows) == WINDOW_LIMIT
    assert windows[0]["window_start"].replace(tzinfo=timezone.utc) == base + timedelta(minutes=5)
    assert windows[-1]["window_start"].replace(tzinfo=timezone.utc) == base + timedelta(minutes=WINDOW_LIMIT + 4)
    assert database.realtime_statistics.find_one({"county": "Cluj"})["total_observations"] == WINDOW_LIMIT + 5


def test_retrying_a_batch_or_replaying_events_does_not_change_the_windows(database, run_batch):
    base = datetime(2025, 6, 15, 10, 0, tzinfo=timezone.utc)
    events = [_event_at(1, "Cluj", base), _event_at(2, "Cluj", base + timedelta(minutes=1))]
    run_batch(events, batch_id=3)

    run_batch(events, batch_id=3)
    result = run_batch(events, batch_id=4)

    assert _windows(database, "Cluj") == [("10:00", 1), ("10:01", 1)]
    assert result == {"new_observations": 0, "updated_counties": 0, "missing_temperatures": 2}
    assert database.realtime_statistics.find_one({"county": "Cluj"})["total_observations"] == 2


def test_a_county_month_with_a_null_temperature_gives_a_null_association(database, run_batch):
    database.monthly_statistics.insert_one({"county": "Cluj", "year": 2025, "month": 6, "avg_temperature": None})

    result = run_batch([_event(1, "Cluj", 0)], batch_id=0)

    assert result["missing_temperatures"] == 1
    assert database.observations.find_one({"observation_id": 1})["associated_temperature"] is None
    cluj = database.realtime_statistics.find_one({"county": "Cluj"})
    assert cluj["recent_observations"][0]["associated_temperature"] is None


def test_temperatures_are_matched_by_the_observation_month_not_the_arrival_time(database, run_batch):
    database.monthly_statistics.insert_many([
        {"county": "Cluj", "year": 2025, "month": 6, "avg_temperature": 17.5},
        {"county": "Cluj", "year": 2025, "month": 7, "avg_temperature": 21.0},
        {"county": "Cluj", "year": 2024, "month": 7, "avg_temperature": 19.0},
    ])

    run_batch([_event(1, "Cluj", 0, "2025-07-03"), _event(2, "Cluj", 1, "2024-07-20")], batch_id=0)

    assert database.observations.find_one({"observation_id": 1})["associated_temperature"] == 21.0
    assert database.observations.find_one({"observation_id": 2})["associated_temperature"] == 19.0


def test_the_latest_observation_date_never_moves_backwards(database, run_batch):
    run_batch([_event(1, "Cluj", 0, "2025-06-15")], batch_id=0)

    run_batch([_event(2, "Cluj", 1, "2025-06-10")], batch_id=1)

    cluj = database.realtime_statistics.find_one({"county": "Cluj"})
    assert cluj["latest_observation_date"].date().isoformat() == "2025-06-15"
    assert cluj["total_observations"] == 2


def test_the_recent_list_stays_capped_across_micro_batches(database, run_batch):
    run_batch([_event(index, "Cluj", index) for index in range(1, 9)], batch_id=0)

    run_batch([_event(index, "Cluj", index) for index in range(9, 17)], batch_id=1)

    cluj = database.realtime_statistics.find_one({"county": "Cluj"})
    assert cluj["total_observations"] == 16
    assert [item["observation_id"] for item in cluj["recent_observations"]] == list(range(7, 17))


def test_recent_observations_keep_arrival_order_when_an_older_event_arrives_late(database, run_batch):
    run_batch([_event(1, "Cluj", 5)], batch_id=0)

    run_batch([_event(2, "Cluj", 1)], batch_id=1)

    cluj = database.realtime_statistics.find_one({"county": "Cluj"})
    assert [item["observation_id"] for item in cluj["recent_observations"]] == [1, 2]


def test_a_new_stream_run_counts_again_from_batch_zero(database, run_batch):
    run_batch([_event(1, "Cluj", 0)], batch_id=0, run_id="run-1")

    result = run_batch([_event(2, "Cluj", 1)], batch_id=0, run_id="run-2")

    assert result["updated_counties"] == 1
    assert database.realtime_statistics.find_one({"county": "Cluj"})["total_observations"] == 2


def test_merge_window_counts_adds_counts_of_the_same_window_and_keeps_the_latest():
    start = datetime(2025, 6, 15, 10, 0)
    stored = [{"window_start": start + timedelta(minutes=m), "observations": 1} for m in range(3)]

    merged = merge_window_counts(
        stored,
        [(datetime(2025, 6, 15, 10, 1, tzinfo=timezone.utc), 4), (datetime(2025, 6, 15, 10, 5, tzinfo=timezone.utc), 2)],
        limit=3,
    )

    assert [(item["window_start"].strftime("%H:%M"), item["observations"]) for item in merged] == [
        ("10:01", 5), ("10:02", 1), ("10:05", 2)]
    assert all(item["window_start"].tzinfo is not None for item in merged)


def test_merge_window_counts_starts_from_nothing():
    assert merge_window_counts(None, []) == []
    merged = merge_window_counts(None, [(datetime(2025, 6, 15, 10, 0, tzinfo=timezone.utc), 3)])
    assert [item["observations"] for item in merged] == [3]


def test_a_county_document_written_before_window_counts_existed_gets_them(database, run_batch):
    database.realtime_statistics.insert_one({
        "county": "Cluj",
        "total_observations": 4,
        "recent_observations": [],
        "stream_run_id": "run-1",
        "last_processed_batch": 0,
    })
    base = datetime(2025, 6, 15, 10, 0, tzinfo=timezone.utc)

    run_batch([_event_at(1, "Cluj", base)], batch_id=1)

    cluj = database.realtime_statistics.find_one({"county": "Cluj"})
    assert cluj["total_observations"] == 5
    assert _windows(database, "Cluj") == [("10:00", 1)]
