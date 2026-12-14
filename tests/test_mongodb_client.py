"""Tests for MongoDBClient query types, filters, and streaming helpers."""

from __future__ import annotations

import uuid
from types import SimpleNamespace
from datetime import date, datetime, timezone

import mongomock
import pandas as pd
import pytest
from pymongo import MongoClient
from pymongo.errors import AutoReconnect, NetworkTimeout, OperationFailure, ServerSelectionTimeoutError

import src.storage.mongodb_client as mongodb_module
from src.storage.mongodb_client import MongoDBClient


@pytest.fixture
def mongo_client(monkeypatch):
    monkeypatch.setattr(mongodb_module, "MongoClient", mongomock.MongoClient)
    client = MongoDBClient("mongodb://localhost", "test")
    database = client._database
    database.monthly_statistics.insert_many([
        {"county": "Brașov", "year": 2020, "month": 1, "avg_temperature": 3.0},
        {"county": "Cluj", "year": 2021, "month": 2, "avg_temperature": 5.0},
    ])
    database.observations.insert_many([
        {"observation_id": 1, "county": "Brașov", "year": 2020, "month": 1,
         "observed_on": datetime(2020, 1, 3, tzinfo=timezone.utc),
         "timestamp": datetime(2020, 1, 3, 10, tzinfo=timezone.utc), "realtime_counted": True},
        {"observation_id": 2, "county": "Cluj", "year": 2021, "month": 2,
         "observed_on": datetime(2021, 2, 4, tzinfo=timezone.utc),
         "timestamp": datetime(2021, 2, 4, 10, tzinfo=timezone.utc), "realtime_counted": False},
    ])
    database.correlations.insert_many([
        {"group_type": "county", "group_value": "Brașov", "pearson_r": 0.7},
        {"group_type": "overall", "group_value": "all", "pearson_r": 0.4},
    ])
    database.realtime_statistics.insert_one({
        "county": "Brașov", "total_observations": 1,
        "last_updated": datetime(2020, 1, 3, tzinfo=timezone.utc),
    })
    yield client
    client.close()


def test_historical_queries_return_dataframes_and_apply_filters(mongo_client):
    monthly = mongo_client.get_monthly_stats(county="Brașov", year=2020)
    observations = mongo_client.get_observations(year_range=(2020, 2020))
    correlations = mongo_client.get_correlations(group_type="county")

    assert isinstance(monthly, pd.DataFrame) and len(monthly) == 1
    assert monthly.iloc[0]["county"] == "Brașov"
    assert isinstance(observations, pd.DataFrame) and observations["observation_id"].tolist() == [1]
    assert isinstance(correlations, pd.DataFrame) and correlations["group_value"].tolist() == ["Brașov"]


def test_realtime_and_metadata_queries_return_native_types(mongo_client):
    stats = mongo_client.get_realtime_stats("Brașov")
    latest = mongo_client.get_latest_observations(limit=1)
    counties = mongo_client.get_available_counties()
    minimum, maximum = mongo_client.get_date_range()
    counts = mongo_client.get_collection_stats()

    assert isinstance(stats, dict) and stats["total_observations"] == 1
    assert isinstance(latest, pd.DataFrame) and latest.iloc[0]["observation_id"] == 2
    assert counties == ["Brașov", "Cluj"]
    assert (minimum, maximum) == ("2020-01-03", "2021-02-04")
    assert counts["observations"] == 2


def test_stream_helpers_filter_to_first_seen_counties_and_timestamp(mongo_client):
    since = datetime(2020, 1, 1, tzinfo=timezone.utc)
    latest = mongo_client.get_latest_observations(limit=20, realtime_only=True, counties=["Brașov"])

    assert latest["observation_id"].tolist() == [1]
    assert mongo_client.count_stream_observations(since=since) == 1


def test_filter_options_cover_temperature_only_counties_and_years(mongo_client):
    mongo_client._database.monthly_statistics.insert_many([
        {"county": "Tulcea", "year": 2000, "month": 1, "avg_temperature": 1.0},
        {"county": "Tulcea", "year": 2026, "month": 9, "avg_temperature": 17.0},
    ])

    assert mongo_client.get_available_counties() == ["Brașov", "Cluj", "Tulcea"]
    assert mongo_client.get_year_range() == (2000, 2026)


def test_year_range_is_none_for_an_empty_database(monkeypatch):
    monkeypatch.setattr(mongodb_module, "MongoClient", mongomock.MongoClient)
    with MongoDBClient("mongodb://localhost", "empty") as client:
        assert client.get_year_range() is None
        assert client.get_available_counties() == []


# --- remaining query paths -------------------------------------------------------------------


def test_every_historical_filter_can_be_combined_and_returns_all_rows_without_filters(mongo_client):
    assert len(mongo_client.get_monthly_stats()) == 2
    assert mongo_client.get_monthly_stats(month=2)["county"].tolist() == ["Cluj"]
    assert mongo_client.get_monthly_stats(county="Cluj", year=2021, month=2)["avg_temperature"].tolist() == [5.0]
    assert mongo_client.get_monthly_stats(county="Cluj", year=2020).empty
    assert len(mongo_client.get_observations()) == 2
    assert mongo_client.get_observations(county="Cluj", year_range=(2020, 2021))["observation_id"].tolist() == [2]
    assert len(mongo_client.get_correlations()) == 2
    assert "_id" not in mongo_client.get_monthly_stats().columns


def test_observation_counts_are_grouped_by_county(mongo_client):
    mongo_client._database.observations.insert_one({"observation_id": 3, "county": "Cluj", "year": 2021})

    counts = mongo_client.get_observation_count_by_county()

    assert counts.to_dict("records") == [
        {"county": "Brașov", "observation_count": 1},
        {"county": "Cluj", "observation_count": 2},
    ]


def test_realtime_stats_cover_one_county_all_counties_and_unknown_counties(mongo_client):
    mongo_client._database.realtime_statistics.insert_one({"county": "Cluj", "total_observations": 4})

    everything = mongo_client.get_realtime_stats()

    assert [item["county"] for item in everything] == ["Brașov", "Cluj"]
    assert all("_id" not in item for item in everything)
    assert mongo_client.get_realtime_stats("Cluj")["total_observations"] == 4
    assert mongo_client.get_realtime_stats("Atlantis") is None


def test_latest_observations_are_newest_first_and_respect_limit_and_since(mongo_client):
    assert mongo_client.get_latest_observations()["observation_id"].tolist() == [2, 1]
    assert mongo_client.get_latest_observations(limit=1)["observation_id"].tolist() == [2]
    since = datetime(2021, 1, 1, tzinfo=timezone.utc)
    assert mongo_client.get_latest_observations(since=since)["observation_id"].tolist() == [2]
    assert mongo_client.count_stream_observations() == 1
    assert mongo_client.count_stream_observations(counties=["Cluj"]) == 0
    with pytest.raises(ValueError):
        mongo_client.get_latest_observations(limit=-1)


def test_date_range_accepts_plain_dates_and_datetimes(monkeypatch):
    monkeypatch.setattr(mongodb_module, "MongoClient", mongomock.MongoClient)
    with MongoDBClient("mongodb://localhost", "dates") as client:
        client._database.observations.insert_many([
            {"observation_id": 1, "observed_on": datetime(2010, 5, 1, 13, 30)},
            {"observation_id": 2, "observed_on": datetime(2012, 7, 9)},
        ])

        assert client.get_date_range() == ("2010-05-01", "2012-07-09")


def test_an_empty_database_gives_empty_results_of_the_documented_types(monkeypatch):
    monkeypatch.setattr(mongodb_module, "MongoClient", mongomock.MongoClient)
    with MongoDBClient("mongodb://localhost", "nothing") as client:
        assert client.get_monthly_stats().empty and client.get_observations().empty
        assert client.get_correlations().empty and client.get_latest_observations().empty
        assert client.get_observation_count_by_county().empty
        assert client.get_realtime_stats() == []
        assert client.get_realtime_stats("Cluj") is None
        assert client.get_date_range() == ("", "")
        assert client.get_available_counties() == []
        assert client.get_collection_stats() == {
            "observations": 0, "monthly_statistics": 0, "correlations": 0, "realtime_statistics": 0}
        assert client.count_stream_observations() == 0


def test_the_context_manager_closes_the_client(monkeypatch):
    closed = []

    class Recorder:
        def __init__(self, *args, **kwargs):
            pass

        def __getitem__(self, name):
            return object()

        def close(self):
            closed.append(True)

    monkeypatch.setattr(mongodb_module, "MongoClient", Recorder)
    with MongoDBClient("mongodb://localhost", "x"):
        assert closed == []

    assert closed == [True]


# --- connection string and pooling ----------------------------------------------------------


class _ClientRecorder:
    calls: list[tuple[tuple, dict]] = []

    def __init__(self, *args, **kwargs):
        type(self).calls.append((args, kwargs))

    def __getitem__(self, name):
        return object()


@pytest.fixture
def constructor_calls(monkeypatch):
    _ClientRecorder.calls = []
    monkeypatch.setattr(mongodb_module, "MongoClient", _ClientRecorder)
    return _ClientRecorder.calls


def test_the_connection_string_comes_from_the_argument_then_the_environment_then_the_default(
        monkeypatch, constructor_calls):
    monkeypatch.setenv("MONGO_URI", "mongodb://from-environment:27017")
    MongoDBClient("mongodb://explicit:27017")
    MongoDBClient()
    monkeypatch.delenv("MONGO_URI")
    MongoDBClient()

    assert [call[0][0] for call in constructor_calls] == [
        "mongodb://explicit:27017", "mongodb://from-environment:27017", "mongodb://localhost:27017"]


def test_the_client_is_pooled_and_gives_up_on_an_unreachable_server_within_seconds(constructor_calls):
    MongoDBClient("mongodb://localhost")

    options = constructor_calls[0][1]
    assert options["maxPoolSize"] == 50
    assert options["retryReads"] is True
    assert options["serverSelectionTimeoutMS"] == 5000
    assert "retryWrites" not in options


# --- retries ---------------------------------------------------------------------------------


class _FlakyCollection:
    def __init__(self, collection, state):
        self._collection, self._state = collection, state

    def count_documents(self, *args, **kwargs):
        self._state["calls"] += 1
        if self._state["calls"] <= self._state["failures"]:
            raise self._state["error"]("connection lost")
        return self._collection.count_documents(*args, **kwargs)


class _FlakyDatabase:
    def __init__(self, database, state):
        self._database, self._state = database, state

    def __getitem__(self, name):
        return _FlakyCollection(self._database[name], self._state)


@pytest.fixture
def flaky(mongo_client, monkeypatch):
    sleeps = []
    monkeypatch.setattr(mongodb_module, "time", SimpleNamespace(sleep=sleeps.append))

    def make(failures, error=AutoReconnect):
        state = {"calls": 0, "failures": failures, "error": error}
        mongo_client._database = _FlakyDatabase(mongo_client._database, state)
        return state, sleeps

    return make


@pytest.mark.parametrize("error", [AutoReconnect, NetworkTimeout, ServerSelectionTimeoutError])
def test_a_transient_connection_error_is_retried_until_the_query_succeeds(mongo_client, flaky, error):
    state, sleeps = flaky(failures=2, error=error)

    stats = mongo_client.get_collection_stats()

    assert stats["observations"] == 2
    assert state["calls"] == 2 + 4  # two failed attempts, then the four counts of one successful read
    assert sleeps == [0.2, 0.4]


def test_the_client_gives_up_after_three_attempts_and_raises_the_last_error(mongo_client, flaky):
    state, sleeps = flaky(failures=99)

    with pytest.raises(AutoReconnect):
        mongo_client.get_collection_stats()

    assert state["calls"] == 3
    assert sleeps == [0.2, 0.4]


def test_an_error_that_is_not_a_connection_problem_is_not_retried(mongo_client, flaky):
    state, sleeps = flaky(failures=99, error=OperationFailure)

    with pytest.raises(OperationFailure):
        mongo_client.get_collection_stats()

    assert state["calls"] == 1
    assert sleeps == []


# --- the same methods against a real MongoDB server -----------------------------------------


@pytest.fixture
def real_client(mongo_uri):
    database_name = f"client_contract_{uuid.uuid4().hex[:10]}"
    raw = MongoClient(mongo_uri)
    database = raw[database_name]
    database.monthly_statistics.insert_many([
        {"county": "Brașov", "year": 2020, "month": 1, "avg_temperature": 3.0},
        {"county": "Tulcea", "year": 2000, "month": 1, "avg_temperature": 1.0},
        {"county": "Tulcea", "year": 2026, "month": 9, "avg_temperature": 17.0},
    ])
    database.observations.insert_many([
        {"observation_id": 1, "county": "Brașov", "year": 2020, "month": 1,
         "observed_on": datetime(2020, 1, 3, tzinfo=timezone.utc),
         "timestamp": datetime(2020, 1, 3, 10, tzinfo=timezone.utc), "realtime_counted": True},
        {"observation_id": 2, "county": "Cluj", "year": 2021, "month": 2,
         "observed_on": datetime(2021, 2, 4, tzinfo=timezone.utc),
         "timestamp": datetime(2021, 2, 4, 10, tzinfo=timezone.utc)},
        {"observation_id": 3, "county": "Cluj", "year": 2022, "month": 6,
         "observed_on": datetime(2022, 6, 9, tzinfo=timezone.utc),
         "timestamp": datetime(2022, 6, 9, 10, tzinfo=timezone.utc), "realtime_counted": True},
    ])
    database.correlations.insert_many([
        {"group_type": "county", "group_value": "Brașov", "pearson_r": 0.7},
        {"group_type": "overall", "group_value": "all", "pearson_r": 0.4},
    ])
    database.realtime_statistics.insert_many([
        {"county": "Cluj", "total_observations": 1}, {"county": "Brașov", "total_observations": 2}])
    client = MongoDBClient(mongo_uri, database_name)
    try:
        yield client
    finally:
        client.close()
        raw.drop_database(database_name)
        raw.close()


def test_the_metadata_and_aggregation_methods_behave_the_same_on_a_real_server(real_client):
    assert real_client.get_available_counties() == ["Brașov", "Cluj", "Tulcea"]
    assert real_client.get_year_range() == (2000, 2026)
    assert real_client.get_date_range() == ("2020-01-03", "2022-06-09")
    assert real_client.get_collection_stats() == {
        "observations": 3, "monthly_statistics": 3, "correlations": 2, "realtime_statistics": 2}
    assert real_client.get_observation_count_by_county().to_dict("records") == [
        {"county": "Brașov", "observation_count": 1}, {"county": "Cluj", "observation_count": 2}]


def test_the_query_methods_return_the_documented_types_on_a_real_server(real_client):
    monthly = real_client.get_monthly_stats(county="Tulcea")
    assert monthly["year"].tolist() == [2000, 2026] and "_id" not in monthly.columns
    assert real_client.get_observations(year_range=(2021, 2022))["observation_id"].tolist() == [2, 3]
    assert real_client.get_correlations(group_type="overall")["pearson_r"].tolist() == [0.4]
    assert [item["county"] for item in real_client.get_realtime_stats()] == ["Brașov", "Cluj"]
    assert real_client.get_realtime_stats("Cluj") == {"county": "Cluj", "total_observations": 1}
    assert real_client.get_realtime_stats("Atlantis") is None
    since = datetime(2021, 1, 1, tzinfo=timezone.utc)
    assert real_client.get_latest_observations(since=since)["observation_id"].tolist() == [3, 2]
    assert real_client.get_latest_observations(realtime_only=True)["observation_id"].tolist() == [3, 1]
    assert real_client.count_stream_observations(since=since, counties=["Cluj"]) == 1


def test_an_unreachable_server_raises_after_the_retries_and_not_before(monkeypatch):
    sleeps = []
    monkeypatch.setattr(mongodb_module, "time", SimpleNamespace(sleep=sleeps.append))
    client = MongoDBClient("mongodb://localhost:1/?serverSelectionTimeoutMS=200&connectTimeoutMS=200", "x")
    try:
        with pytest.raises(ServerSelectionTimeoutError):
            client.get_collection_stats()
    finally:
        client.close()

    assert sleeps == [0.2, 0.4]
