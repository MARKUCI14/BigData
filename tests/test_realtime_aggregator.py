"""Integration tests for idempotent real-time county statistics in MongoDB."""

from __future__ import annotations

import json
import uuid
from datetime import datetime, timezone

import pytest
from pymongo import MongoClient
from pyspark.sql import functions as F

from src.streaming.realtime_aggregator import RECENT_LIMIT, update_realtime_statistics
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
