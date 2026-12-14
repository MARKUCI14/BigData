"""Tests for the MongoDB batch loader: idempotency, updates, pruning and stream data."""

from __future__ import annotations

import uuid
from datetime import date

import pytest
from pymongo import MongoClient
from pyspark.sql.types import (
    BooleanType,
    DateType,
    DoubleType,
    IntegerType,
    LongType,
    StringType,
    StructField,
    StructType,
)

from src.storage.load_to_mongodb import run_load


OBSERVATION_SCHEMA = StructType([
    StructField("id", LongType()),
    StructField("observed_on", DateType()),
    StructField("year", IntegerType()),
    StructField("month", IntegerType()),
    StructField("latitude", DoubleType()),
    StructField("longitude", DoubleType()),
    StructField("county", StringType()),
])
MONTHLY_SCHEMA = StructType([
    StructField("county", StringType()),
    StructField("year", IntegerType()),
    StructField("month", IntegerType()),
    StructField("observation_count", IntegerType()),
    StructField("avg_temperature", DoubleType()),
    StructField("temperature_anomaly", DoubleType()),
    StructField("has_observations", BooleanType()),
    StructField("temperature_category", StringType()),
])
CORRELATION_SCHEMA = StructType([
    StructField("group_type", StringType()),
    StructField("group_value", StringType()),
    StructField("pearson_r", DoubleType()),
    StructField("p_value", DoubleType()),
    StructField("anomaly_pearson_r", DoubleType()),
    StructField("anomaly_p_value", DoubleType()),
    StructField("sample_size", IntegerType()),
    StructField("months_with_observations", IntegerType()),
    StructField("small_sample", BooleanType()),
])


def _observation(observation_id, county="Alba", day=1):
    return (observation_id, date(2020, 6, day), 2020, 6, 46.0, 23.5, county)


def _monthly(county, month, temperature=12.5, observations=0):
    return (county, 2020, month, observations, temperature, 0.5, observations > 0, "Mild")


def _correlation(group_type, group_value, r):
    return (group_type, group_value, r, 0.1, None, None, 24, 2, False)


class Inputs:
    """Writes Parquet inputs under a temporary folder and runs the loader against one database."""

    def __init__(self, spark, tmp_path, mongo_uri, database_name):
        self.spark, self.tmp_path = spark, tmp_path
        self.mongo_uri, self.database_name = mongo_uri, database_name
        self.paths = {name: tmp_path / name for name in ("observations", "monthly", "correlations")}
        self.write()

    def write(self, observations=None, monthly=None, correlations=None):
        defaults = {
            "observations": ([_observation(1), _observation(2, "Cluj", 2), _observation(3, "Cluj", 3)], OBSERVATION_SCHEMA),
            "monthly": ([_monthly("Alba", 1), _monthly("Alba", 2), _monthly("Cluj", 1, observations=2)], MONTHLY_SCHEMA),
            "correlations": ([_correlation("overall", "all", 0.2), _correlation("county", "Alba", 0.4)], CORRELATION_SCHEMA),
        }
        given = {"observations": observations, "monthly": monthly, "correlations": correlations}
        for name, (rows, schema) in defaults.items():
            rows = given[name] if given[name] is not None else rows
            self.spark.createDataFrame(rows, schema).write.mode("overwrite").parquet(str(self.paths[name]))

    def load(self, **options):
        return run_load(
            observations_path=self.paths["observations"],
            monthly_statistics_path=self.paths["monthly"],
            correlations_path=self.paths["correlations"],
            mongo_uri=self.mongo_uri,
            database_name=self.database_name,
            spark=self.spark,
            **options,
        )


@pytest.fixture
def loader(spark, mongo_uri, tmp_path):
    database_name = f"loader_test_{uuid.uuid4().hex[:10]}"
    client = MongoClient(mongo_uri)
    inputs = Inputs(spark, tmp_path, mongo_uri, database_name)
    inputs.db = client[database_name]
    yield inputs
    client.drop_database(database_name)
    client.close()


def test_first_load_inserts_every_document_and_reports_counts(loader):
    result = loader.load()

    assert result["observations"] | {"stale_removed": 0} == {
        "inserted": 3, "updated": 0, "processed": 3, "stale_removed": 0}
    assert result["monthly_statistics"]["inserted"] == 3
    assert result["correlations"]["inserted"] == 2
    assert loader.db.observations.count_documents({}) == 3
    assert loader.db.monthly_statistics.count_documents({}) == 3
    assert loader.db.correlations.count_documents({}) == 2
    assert loader.db.observations.find_one({"observation_id": 2})["county"] == "Cluj"


def test_rerunning_the_same_load_does_not_duplicate_documents(loader):
    loader.load()
    first_ids = {d["_id"] for d in loader.db.observations.find()}

    second = loader.load()

    assert loader.db.observations.count_documents({}) == 3
    assert loader.db.monthly_statistics.count_documents({}) == 3
    assert loader.db.correlations.count_documents({}) == 2
    assert {d["_id"] for d in loader.db.observations.find()} == first_ids
    for stats in second.values():
        assert stats["inserted"] == 0
        assert stats["updated"] == stats["processed"]
        assert stats["stale_removed"] == 0


def test_changed_values_update_the_existing_documents_in_place(loader):
    loader.load()
    original = loader.db.monthly_statistics.find_one({"county": "Alba", "month": 1})
    loader.write(monthly=[_monthly("Alba", 1, temperature=20.0), _monthly("Alba", 2), _monthly("Cluj", 1, observations=2)])

    result = loader.load()

    changed = loader.db.monthly_statistics.find_one({"county": "Alba", "month": 1})
    assert changed["_id"] == original["_id"]
    assert changed["avg_temperature"] == 20.0
    assert original["avg_temperature"] == 12.5
    assert loader.db.monthly_statistics.count_documents({}) == 3
    assert result["monthly_statistics"]["inserted"] == 0


def test_new_rows_are_inserted_next_to_existing_ones(loader):
    loader.load()
    loader.write(observations=[_observation(1), _observation(2, "Cluj", 2), _observation(3, "Cluj", 3), _observation(4, "Alba", 4)])

    result = loader.load()

    assert result["observations"]["inserted"] == 1
    assert result["observations"]["updated"] == 3
    assert loader.db.observations.count_documents({}) == 4


def test_every_row_is_written_when_the_input_spans_several_batches(loader):
    loader.write(observations=[_observation(i, "Alba", 1 + i % 28) for i in range(1, 8)])

    result = loader.load(batch_size=3)

    assert result["observations"]["processed"] == 7
    assert result["observations"]["inserted"] == 7
    assert loader.db.observations.count_documents({}) == 7


def test_batch_documents_missing_from_the_new_output_are_removed(loader):
    loader.load()
    loader.write(
        observations=[_observation(1)],
        monthly=[_monthly("Alba", 1)],
        correlations=[_correlation("overall", "all", 0.2)],
    )

    result = loader.load()

    assert [d["observation_id"] for d in loader.db.observations.find()] == [1]
    assert loader.db.monthly_statistics.count_documents({}) == 1
    assert loader.db.correlations.count_documents({}) == 1
    assert result["observations"]["stale_removed"] == 2
    assert result["monthly_statistics"]["stale_removed"] == 2
    assert result["correlations"]["stale_removed"] == 1


def test_stream_observations_survive_a_batch_reload(loader):
    loader.load()
    loader.db.observations.insert_one({"observation_id": 900, "county": "Alba", "source": "stream"})
    loader.write(observations=[_observation(1)])

    loader.load()

    assert loader.db.observations.find_one({"observation_id": 900}) is not None
    assert loader.db.observations.find_one({"observation_id": 2}) is None
    assert loader.db.observations.count_documents({}) == 2


def test_an_empty_input_does_not_prune_the_existing_collection(loader):
    loader.load()
    loader.write(observations=[])

    result = loader.load()

    assert result["observations"] == {"inserted": 0, "updated": 0, "processed": 0, "stale_removed": 0}
    assert loader.db.observations.count_documents({}) == 3


def test_observations_without_an_id_are_skipped(loader):
    loader.write(observations=[_observation(1), _observation(None, "Cluj", 2), _observation(3, "Cluj", 3)])

    result = loader.load()

    assert loader.db.observations.count_documents({}) == 2
    assert result["observations"]["processed"] == 2


def test_monthly_documents_embed_the_county_correlation(loader):
    loader.load()

    alba = loader.db.monthly_statistics.find_one({"county": "Alba", "month": 1})
    cluj = loader.db.monthly_statistics.find_one({"county": "Cluj", "month": 1})
    assert alba["correlation_coefficient"] == 0.4
    assert cluj["correlation_coefficient"] is None


def test_missing_input_writes_nothing(loader):
    loader.load()
    before = loader.db.monthly_statistics.find_one({"county": "Alba", "month": 1})
    loader.paths["correlations"] = loader.tmp_path / "does-not-exist"

    with pytest.raises(Exception):
        loader.load()

    assert loader.db.monthly_statistics.find_one({"county": "Alba", "month": 1}) == before
    assert loader.db.observations.count_documents({}) == 3


def test_batch_size_must_be_positive(loader):
    with pytest.raises(ValueError):
        loader.load(batch_size=0)
