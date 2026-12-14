"""Tests for the message building of the Kafka observation producer (no broker needed)."""

from __future__ import annotations

import random
import re
from datetime import date
from pathlib import Path

import pytest

from src.ingestion.observation_producer import (
    load_known_counties,
    load_replay_observations,
    replay_messages,
    synthetic_messages,
    utc_timestamp,
)


HEADER = "id,observed_on,latitude,longitude,place_county_name\n"
MESSAGE_FIELDS = {"id", "observed_on", "latitude", "longitude", "county", "timestamp", "source"}


def _csv(tmp_path: Path, rows: str) -> Path:
    path = tmp_path / "observations.csv"
    path.write_text(HEADER + rows, encoding="utf-8")
    return path


def test_timestamp_is_utc_iso_8601_with_z_suffix():
    assert re.fullmatch(r"\d{4}-\d{2}-\d{2}T\d{2}:\d{2}:\d{2}Z", utc_timestamp())


def test_loading_skips_invalid_rows_and_defaults_blank_counties(tmp_path):
    source = _csv(
        tmp_path,
        "1,2022-05-10,45.2,25.1,Brasov\n"
        "abc,2022-05-11,45.2,25.1,Cluj\n"
        "3,2022-05-12,not-a-number,25.1,Gorj\n"
        "4,2022-05-13,44.0,26.0,\n",
    )

    observations = load_replay_observations(source)

    assert [row["id"] for row in observations] == [1, 4]
    assert observations[0] == {
        "id": 1, "observed_on": "2022-05-10", "latitude": 45.2, "longitude": 25.1, "county": "Brasov",
    }
    assert observations[1]["county"] == "Unknown"


def test_loading_rejects_missing_columns_and_missing_files(tmp_path):
    bad = tmp_path / "bad.csv"
    bad.write_text("id,observed_on\n1,2022-05-10\n", encoding="utf-8")

    with pytest.raises(ValueError, match="missing required columns"):
        load_replay_observations(bad)
    with pytest.raises(FileNotFoundError):
        load_replay_observations(tmp_path / "missing.csv")


def test_known_counties_are_distinct_sorted_and_nonempty(tmp_path):
    source = _csv(tmp_path, "1,2022-05-10,45.2,25.1,Cluj\n2,2022-05-11,45.2,25.1,Alba\n3,2022-05-12,45.2,25.1,Cluj\n4,2022-05-13,45.2,25.1,\n")

    assert load_known_counties(source) == ["Alba", "Cluj"]


def test_replay_sends_each_record_once_by_default_with_stream_fields(tmp_path):
    observations = load_replay_observations(_csv(tmp_path, "1,2022-05-10,45.2,25.1,Brasov\n2,2022-05-11,46.0,24.0,Cluj\n"))

    messages = list(replay_messages(observations, None))

    assert [message["id"] for message in messages] == [1, 2]
    for message in messages:
        assert set(message) == MESSAGE_FIELDS
        assert message["source"] == "stream"
        assert message["timestamp"].endswith("Z")
    assert messages[0]["county"] == "Brasov"
    assert messages[0]["observed_on"] == "2022-05-10"


def test_replay_count_limits_and_cycles_through_the_records(tmp_path):
    observations = load_replay_observations(_csv(tmp_path, "1,2022-05-10,45.2,25.1,Brasov\n2,2022-05-11,46.0,24.0,Cluj\n"))

    assert [m["id"] for m in replay_messages(observations, 1)] == [1]
    assert [m["id"] for m in replay_messages(observations, 5)] == [1, 2, 1, 2, 1]


def test_synthetic_messages_use_known_counties_romanian_coordinates_and_unique_ids():
    counties = ["Alba", "Cluj", "Gorj"]

    messages = list(synthetic_messages(200, counties, random.Random(7)))

    assert len(messages) == 200
    assert len({message["id"] for message in messages}) == 200
    for message in messages:
        assert set(message) == MESSAGE_FIELDS
        assert message["source"] == "stream"
        assert message["county"] in counties
        assert 43.6 <= message["latitude"] <= 48.3
        assert 20.2 <= message["longitude"] <= 29.7
        assert message["observed_on"] == date.today().isoformat()


def test_synthetic_without_count_keeps_generating():
    stream = synthetic_messages(None, ["Alba"], random.Random(1))

    assert len([next(stream) for _ in range(25)]) == 25
