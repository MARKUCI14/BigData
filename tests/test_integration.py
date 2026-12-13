"""End-to-end batch pipeline test: raw CSV -> Bronze -> Silver -> Gold -> MongoDB.

The input is a small slice of the real data kept in ``tests/fixtures`` (8 observations, 3 counties; see the README
there). The real orchestrator, ``run_pipeline``, runs every stage with its paths redirected to a temporary
directory and its MongoDB target redirected to a throwaway database. The expected results are computed here in
plain Python from the same CSV files, independently of Spark, so a wrong join, count or transformation is caught.
The temporary files and the database are removed at the end, even when a test fails.
"""

from __future__ import annotations

import csv
import json
import shutil
import statistics
import uuid
from collections import Counter, defaultdict
from datetime import date
from pathlib import Path
from types import SimpleNamespace

import pytest
from pymongo import MongoClient

from src.processing import run_batch_pipeline as orchestrator
from src.storage import load_to_mongodb

pytestmark = pytest.mark.integration

ROOT = Path(__file__).resolve().parents[1]
FIXTURES = Path(__file__).resolve().parent / "fixtures"
OBSERVATIONS_CSV = FIXTURES / "observations_sample.csv"
TEMPERATURES_CSV = FIXTURES / "temperatures_sample.csv"
COUNTY_MAPPING = ROOT / "config" / "county_mapping.json"
STAGES = ["ingest-observations", "ingest-temperatures", "silver-observations", "silver-temperatures",
          "gold-monthly-statistics", "gold-analytics", "gold-to-mongodb"]


# --- the expected results, computed without Spark ----------------------------------------------------------


def _category(temperature: float) -> str:
    if temperature < 5.0:
        return "Cold"
    if temperature < 15.0:
        return "Mild"
    return "Warm" if temperature <= 25.0 else "Hot"


def _expected() -> SimpleNamespace:
    """Observations, temperatures and the Gold county-months that the fixtures must produce."""
    mapping = json.loads(COUNTY_MAPPING.read_text(encoding="utf-8"))["county_mapping"]
    aliases = {key.casefold(): value for key, value in mapping.items()}

    def canonical(name: str) -> str:
        return aliases.get(name.strip().casefold(), name.strip())

    with OBSERVATIONS_CSV.open(encoding="utf-8", newline="") as source:
        observations = [{"id": int(row["id"]), "date": date.fromisoformat(row["observed_on"]),
                         "latitude": float(row["latitude"]), "longitude": float(row["longitude"]),
                         "source_county": row["place_county_name"], "county": canonical(row["place_county_name"])}
                        for row in csv.DictReader(source)]

    temperatures: dict[tuple[str, int, int], float] = {}
    with TEMPERATURES_CSV.open(encoding="utf-8", newline="") as source:
        reader = csv.reader(source)
        header = next(reader)
        for row in reader:
            for column, value in zip(header[2:], row[2:]):
                year, month = column[1:].split(".")
                temperatures[(canonical(row[1]), int(year), int(month))] = float(value)

    counts = Counter((o["county"], o["date"].year, o["date"].month) for o in observations)
    by_calendar_month = defaultdict(list)
    for (county, _, month), value in temperatures.items():
        by_calendar_month[(county, month)].append(value)
    gold = {key: {
        "observation_count": counts.get(key, 0),
        "avg_temperature": value,
        "temperature_anomaly": value - statistics.fmean(by_calendar_month[(key[0], key[2])]),
        "has_observations": counts.get(key, 0) > 0,
        "temperature_category": _category(value),
    } for key, value in temperatures.items()}
    return SimpleNamespace(observations=observations, temperatures=temperatures, gold=gold)


# --- one pipeline run shared by the tests ------------------------------------------------------------------


@pytest.fixture(scope="module")
def expected() -> SimpleNamespace:
    return _expected()


@pytest.fixture(scope="module")
def pipeline(spark, expected, tmp_path_factory):
    """Run the whole orchestrator once on the fixtures, and remove every artifact afterwards."""
    from tests.conftest import resolve_mongo_uri  # noqa: PLC0415 - shared with the mongo_uri fixture

    mongo_uri = resolve_mongo_uri()
    root = tmp_path_factory.mktemp("integration")
    database_name = f"bigdata_integration_{uuid.uuid4().hex}"
    paths = SimpleNamespace(
        bronze_observations=root / "bronze" / "observations", bronze_temperatures=root / "bronze" / "temperatures",
        silver_observations=root / "silver" / "observations", silver_temperatures=root / "silver" / "temperatures",
        gold_monthly=root / "gold" / "monthly_county_stats", gold_correlations=root / "gold" / "correlations",
        gold_trends=root / "gold" / "trends", gold_seasonal=root / "gold" / "seasonal_patterns",
        gold_metadata=root / "gold" / "analytics_metadata.json")

    patch = pytest.MonkeyPatch()
    patch.setattr(orchestrator, "RAW_OBSERVATIONS", OBSERVATIONS_CSV)
    patch.setattr(orchestrator, "RAW_TEMPERATURES", TEMPERATURES_CSV)
    for constant, value in {
        "BRONZE_OBSERVATIONS": paths.bronze_observations, "BRONZE_TEMPERATURES": paths.bronze_temperatures,
        "SILVER_OBSERVATIONS": paths.silver_observations, "SILVER_TEMPERATURES": paths.silver_temperatures,
        "GOLD_MONTHLY": paths.gold_monthly, "GOLD_CORRELATIONS": paths.gold_correlations,
        "GOLD_TRENDS": paths.gold_trends, "GOLD_SEASONAL": paths.gold_seasonal,
        "GOLD_METADATA": paths.gold_metadata,
    }.items():
        patch.setattr(orchestrator, constant, value)
    # The MongoDB stage calls run_load() with its defaults, so point those at the temporary Silver and Gold output.
    defaults = load_to_mongodb.run_load.__defaults__
    patch.setattr(load_to_mongodb.run_load, "__defaults__",
                  (paths.silver_observations, paths.gold_monthly, paths.gold_correlations, *defaults[3:]))
    patch.setenv("MONGO_URI", mongo_uri)
    patch.setenv("MONGO_DATABASE", database_name)

    client = MongoClient(mongo_uri, serverSelectionTimeoutMS=5000)
    try:
        statuses = orchestrator.run_pipeline(spark, "all")
        yield SimpleNamespace(paths=paths, statuses=statuses, database=client[database_name], client=client,
                              database_name=database_name, root=root, spark=spark)
    finally:
        patch.undo()
        client.drop_database(database_name)
        shutil.rmtree(root, ignore_errors=True)
        leftovers = [name for name in client.list_database_names() if name == database_name]
        client.close()
        assert not root.exists(), f"temporary files were not removed: {root}"
        assert not leftovers, f"the throwaway database was not dropped: {database_name}"


def _rows(pipeline, path):
    return pipeline.spark.read.parquet(str(path)).collect()


# --- the stages -------------------------------------------------------------------------------------------


def test_every_stage_of_the_orchestrator_succeeds(pipeline):
    assert pipeline.statuses == {stage: "SUCCESS" for stage in STAGES}


def test_bronze_observations_keep_the_source_values_and_add_the_metadata(pipeline, expected):
    path = pipeline.paths.bronze_observations
    assert (path / "_SUCCESS").exists() and sorted(p.name for p in path.glob("year=*")) == [
        "year=2013", "year=2015", "year=2016", "year=2018"]
    frame = pipeline.spark.read.parquet(str(path))
    assert dict(frame.dtypes) == {
        "id": "string", "observed_on": "date", "latitude": "string", "longitude": "string", "county": "string",
        "ingestion_timestamp": "timestamp", "source_file": "string", "data_source": "string", "year": "int"}
    rows = frame.collect()
    assert len(rows) == len(expected.observations)
    assert {row.source_file for row in rows} == {"observations_sample.csv"}
    assert {row.data_source for row in rows} == {"inaturalist"}
    # Bronze still holds the county as written in the source; the spelling is standardized in Silver.
    assert Counter(row.county for row in rows) == Counter(o["source_county"] for o in expected.observations)
    assert {int(row.id) for row in rows} == {o["id"] for o in expected.observations}


def test_bronze_temperatures_are_one_wide_row_per_county(pipeline, expected):
    frame = pipeline.spark.read.parquet(str(pipeline.paths.bronze_temperatures))
    months = sorted({(year, month) for _, year, month in expected.temperatures})
    assert set(frame.columns) == {"County", "ingestion_timestamp", "source_file", "data_source",
                                  *(f"X{year}.{month:02d}" for year, month in months)}
    rows = {row.County: row for row in frame.collect()}
    assert set(rows) == {"Brașov", "Cluj", "Ilfov"}
    assert {row.data_source for row in rows.values()} == {"copernicus"}
    assert rows["Cluj"]["X2013.05"] == pytest.approx(expected.temperatures[("Cluj", 2013, 5)])


def test_silver_observations_are_cleaned_standardized_and_flagged(pipeline, expected):
    frame = pipeline.spark.read.parquet(str(pipeline.paths.silver_observations))
    assert dict(frame.dtypes)["id"] == "bigint" and dict(frame.dtypes)["latitude"] == "double"
    assert {"year", "month", "day", "county_validated", "coordinates_validated"}.issubset(frame.columns)
    rows = {row.id: row for row in frame.collect()}
    assert set(rows) == {o["id"] for o in expected.observations}
    for observation in expected.observations:
        row = rows[observation["id"]]
        assert row.county == observation["county"]
        assert (row.year, row.month, row.day) == (observation["date"].year, observation["date"].month,
                                                  observation["date"].day)
        assert row.observed_on == observation["date"]
        assert (row.latitude, row.longitude) == pytest.approx((observation["latitude"], observation["longitude"]))
        assert row.county_validated is True and row.coordinates_validated is True
    assert Counter(row.county for row in rows.values()) == {"Brașov": 5, "Cluj": 1, "Ilfov": 2}
    assert "Brasov" not in {row.county for row in rows.values()}


def test_silver_temperatures_are_one_row_per_county_and_month(pipeline, expected):
    frame = pipeline.spark.read.parquet(str(pipeline.paths.silver_temperatures))
    assert set(frame.columns) == {"county", "year", "month", "avg_temperature", "temperature_validated"}
    rows = frame.collect()
    assert len(rows) == len(expected.temperatures) == 3 * 48
    assert {(row.county, row.year, row.month): row.avg_temperature for row in rows} == pytest.approx(
        expected.temperatures)
    assert all(row.temperature_validated for row in rows)


def test_gold_monthly_statistics_join_counts_to_temperatures_correctly(pipeline, expected):
    frame = pipeline.spark.read.parquet(str(pipeline.paths.gold_monthly))
    assert set(frame.columns) == {"county", "year", "month", "observation_count", "avg_temperature",
                                  "temperature_anomaly", "has_observations", "temperature_category"}
    rows = {(row.county, row.year, row.month): row for row in frame.collect()}
    assert set(rows) == set(expected.gold)  # every temperature month, with or without sightings
    for key, wanted in expected.gold.items():
        row = rows[key]
        assert row.observation_count == wanted["observation_count"], key
        assert row.avg_temperature == pytest.approx(wanted["avg_temperature"]), key
        assert row.temperature_anomaly == pytest.approx(wanted["temperature_anomaly"], abs=1e-9), key
        assert row.has_observations is wanted["has_observations"], key
        assert row.temperature_category == wanted["temperature_category"], key
    assert sum(row.observation_count for row in rows.values()) == len(expected.observations)  # none lost, none doubled
    assert rows[("Brașov", 2013, 5)].observation_count == 2  # two sightings on 2013-05-12, spelled "Brasov"
    for county, month in {(key[0], key[2]) for key in rows}:  # anomalies are deviations from a mean, so they cancel
        assert sum(r.temperature_anomaly for k, r in rows.items() if (k[0], k[2]) == (county, month)) == pytest.approx(
            0.0, abs=1e-9)


def test_gold_analytics_cover_every_group_and_the_metadata_is_written(pipeline, expected):
    correlations = {(row.group_type, row.group_value): row for row in _rows(pipeline, pipeline.paths.gold_correlations)}
    assert set(correlations) == {("overall", "all"), ("county", "Brașov"), ("county", "Cluj"), ("county", "Ilfov"),
                                 *(("year", str(year)) for year in (2013, 2015, 2016, 2018))}
    assert correlations[("overall", "all")].sample_size == len(expected.gold)
    assert correlations[("county", "Brașov")].sample_size == 48
    trends = {(row.county, row.year): row for row in _rows(pipeline, pipeline.paths.gold_trends)}
    assert sum(row.total_observations for row in trends.values()) == len(expected.observations)
    assert len(_rows(pipeline, pipeline.paths.gold_seasonal)) == 12
    metadata = json.loads(pipeline.paths.gold_metadata.read_text(encoding="utf-8"))
    assert metadata  # the job describes every output it wrote


def test_mongodb_holds_the_observations(pipeline, expected):
    documents = {doc["observation_id"]: doc for doc in pipeline.database.observations.find({}, {"_id": 0})}
    assert set(documents) == {o["id"] for o in expected.observations}
    for observation in expected.observations:
        document = documents[observation["id"]]
        assert document["county"] == observation["county"] and document["source"] == "batch"
        assert (document["year"], document["month"]) == (observation["date"].year, observation["date"].month)
        assert (document["latitude"], document["longitude"]) == pytest.approx(
            (observation["latitude"], observation["longitude"]))
        assert document["observed_on"].date() == observation["date"]
        assert document["batch_loaded_at"] is not None


def test_mongodb_holds_the_monthly_statistics_of_gold(pipeline, expected):
    documents = {(d["county"], d["year"], d["month"]): d for d in pipeline.database.monthly_statistics.find({}, {"_id": 0})}
    assert set(documents) == set(expected.gold)
    pearson_by_county = {row.group_value: row.pearson_r
                         for row in _rows(pipeline, pipeline.paths.gold_correlations) if row.group_type == "county"}
    for key, wanted in expected.gold.items():
        document = documents[key]
        assert document["observation_count"] == wanted["observation_count"], key
        assert document["avg_temperature"] == pytest.approx(wanted["avg_temperature"]), key
        assert document["temperature_anomaly"] == pytest.approx(wanted["temperature_anomaly"], abs=1e-9), key
        assert document["has_observations"] is wanted["has_observations"], key
        assert document["temperature_category"] == wanted["temperature_category"], key
        assert document["correlation_coefficient"] == pytest.approx(pearson_by_county[key[0]]), key


def test_mongodb_holds_the_correlations_and_the_unique_indexes(pipeline):
    gold = {(row.group_type, row.group_value): row for row in _rows(pipeline, pipeline.paths.gold_correlations)}
    documents = {(d["group_type"], d["group_value"]): d for d in pipeline.database.correlations.find({}, {"_id": 0})}
    assert set(documents) == set(gold)
    overall = documents[("overall", "all")]
    assert overall["sample_size"] == gold[("overall", "all")].sample_size
    assert overall["pearson_r"] == pytest.approx(gold[("overall", "all")].pearson_r)
    for collection, key in (("observations", "observation_id"), ("monthly_statistics", "county"),
                            ("correlations", "group_type")):
        unique = [name for name, info in pipeline.database[collection].index_information().items()
                  if info.get("unique") and key in dict(info["key"])]
        assert unique, f"{collection} has no unique index on {key}"


def test_running_the_pipeline_again_reuses_the_outputs_and_loads_the_same_documents(pipeline, spark):
    before = {name: pipeline.database[name].count_documents({})
              for name in ("observations", "monthly_statistics", "correlations")}
    statuses = orchestrator.run_pipeline(spark, "all")

    assert {name: status.split(" ")[0] for name, status in statuses.items() if name != "gold-to-mongodb"} == {
        name: "SKIPPED" for name in STAGES[:-1]}
    assert statuses["gold-to-mongodb"] == "SUCCESS"  # the load always runs, and its upserts add nothing
    assert before == {name: pipeline.database[name].count_documents({}) for name in before}


def test_the_throwaway_database_is_separate_from_the_real_one(pipeline):
    assert pipeline.database_name.startswith("bigdata_integration_")
    assert pipeline.database_name != "bigdata"
    assert pipeline.database_name in pipeline.client.list_database_names()


# --- when the MongoDB test service is missing ----------------------------------------------------------------


def test_a_missing_test_mongodb_fails_when_configured_and_skips_otherwise(monkeypatch):
    from pymongo.errors import ServerSelectionTimeoutError  # noqa: PLC0415

    import tests.conftest as conftest  # noqa: PLC0415

    class Unreachable:
        def __init__(self, *args, **kwargs):
            self.admin = self

        def command(self, *args, **kwargs):
            raise ServerSelectionTimeoutError("unreachable")

        def close(self):
            pass

    monkeypatch.setattr(conftest, "MongoClient", Unreachable)
    monkeypatch.setenv("MONGO_TEST_URI", "mongodb://elsewhere:27017")
    with pytest.raises(pytest.fail.Exception, match="MONGO_TEST_URI=mongodb://elsewhere:27017"):
        conftest.resolve_mongo_uri()
    monkeypatch.delenv("MONGO_TEST_URI")
    with pytest.raises(pytest.skip.Exception, match="MongoDB test service is unavailable"):
        conftest.resolve_mongo_uri()
