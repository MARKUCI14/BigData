"""Tests for Kafka message parsing, county standardization, and rejection reasons."""

from __future__ import annotations

import json

import pytest

from src.streaming.stream_processor import load_or_create_stream_run_id, parse_and_validate_messages


ALIASES = {"brasov": "Brașov", "brașov": "Brașov", "cluj": "Cluj"}
CANONICAL = ["Brașov", "Cluj"]
VALID_EVENT = {
    "id": 101,
    "observed_on": "2025-06-15",
    "latitude": 45.72,
    "longitude": 25.66,
    "county": "Brasov",
    "timestamp": "2025-06-15T10:30:00Z",
    "source": "stream",
}


def _kafka_batch(spark, values: list[str]):
    rows = [("butterfly-observations", 0, offset, bytearray(value.encode("utf-8")))
            for offset, value in enumerate(values)]
    return spark.createDataFrame(rows, "topic string, partition int, offset long, value binary")


def _with(**changes) -> str:
    event = {**VALID_EVENT, **changes}
    return json.dumps({key: value for key, value in event.items() if value is not None})


def _reasons(spark, values: list[str]) -> list[str]:
    parsed = parse_and_validate_messages(_kafka_batch(spark, values), ALIASES, CANONICAL)
    return [row.invalid_reason for row in parsed.orderBy("offset").collect()]


def test_valid_event_is_accepted_and_county_is_canonicalized(spark):
    parsed = parse_and_validate_messages(_kafka_batch(spark, [_with()]), ALIASES, CANONICAL).first()

    assert parsed.invalid_reason == ""
    assert parsed.county == "Brașov"
    assert parsed.event.id == 101
    assert parsed.event.observed_on.isoformat() == "2025-06-15"
    assert parsed.coordinates_validated is True


@pytest.mark.parametrize(
    ("message", "expected_reason"),
    [
        (_with(id=None), "missing or invalid id"),
        (_with(observed_on="15/06/2025"), "missing or invalid observed_on date"),
        (_with(latitude=None), "missing or invalid coordinates"),
        (_with(county="  "), "missing county"),
        (_with(county="Atlantis"), "unknown county"),
        (_with(latitude=51.0), "coordinates outside Romania bounds"),
        (_with(timestamp=None), "missing or invalid timestamp"),
        (_with(source=""), "missing source"),
    ],
)
def test_each_contract_violation_has_a_specific_reason(spark, message, expected_reason):
    (reason,) = _reasons(spark, [message])

    assert expected_reason in reason.split("; ")


def test_malformed_json_is_rejected(spark):
    assert _reasons(spark, ["{not json", "[1, 2]"]) == ["invalid JSON message", "invalid JSON message"]


def test_one_invalid_message_does_not_reject_its_neighbours(spark):
    reasons = _reasons(spark, [_with(), _with(county="Atlantis"), _with(id=102, county="cluj")])

    assert reasons[0] == ""
    assert reasons[1] != ""
    assert reasons[2] == ""


def test_stream_run_id_is_stable_for_a_checkpoint(tmp_path):
    first = load_or_create_stream_run_id(tmp_path / "checkpoint")
    second = load_or_create_stream_run_id(tmp_path / "checkpoint")

    assert first == second
    assert len(first) == 32
