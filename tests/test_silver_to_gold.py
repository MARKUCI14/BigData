"""Tests for Gold monthly aggregation, temperature join, and categories."""

from __future__ import annotations

import pytest

from src.processing.silver_to_gold import build_gold_dataset, run_silver_to_gold


def test_gold_counts_observations_left_joins_temperatures_and_categorizes(spark):
    observations = spark.createDataFrame(
        [("Brașov", 2022, 1), ("Brașov", 2022, 1), ("Cluj", 2022, 2)],
        "county string, year int, month int",
    )
    temperatures = spark.createDataFrame(
        [("Brașov", 2022, 1, 3.5), ("Brașov", 2022, 2, 12.0), ("Cluj", 2022, 2, 27.0)],
        "county string, year int, month int, avg_temperature double",
    )

    rows = {
        (row.county, row.month): row
        for row in build_gold_dataset(observations, temperatures).collect()
    }

    assert rows[("Brașov", 1)].observation_count == 2
    assert rows[("Brașov", 1)].temperature_category == "Cold"
    assert rows[("Brașov", 1)].has_observations is True
    assert rows[("Brașov", 2)].observation_count == 0
    assert rows[("Brașov", 2)].temperature_category == "Mild"
    assert rows[("Brașov", 2)].has_observations is False
    assert rows[("Cluj", 2)].temperature_category == "Hot"
    assert rows[("Cluj", 2)].observation_count == 1


def test_temperature_anomaly_is_the_deviation_from_the_county_month_mean(spark):
    observations = spark.createDataFrame([], "county string, year int, month int")
    temperatures = spark.createDataFrame(
        [("Cluj", 2020, 6, 18.0), ("Cluj", 2021, 6, 20.0), ("Cluj", 2022, 6, 22.0),
         ("Cluj", 2020, 1, -4.0), ("Iași", 2020, 6, 25.0)],
        "county string, year int, month int, avg_temperature double",
    )

    rows = {
        (row.county, row.year, row.month): row.temperature_anomaly
        for row in build_gold_dataset(observations, temperatures).collect()
    }

    # June climatology for Cluj is 20.0; a single-year county-month has a zero anomaly.
    assert rows[("Cluj", 2020, 6)] == -2.0
    assert rows[("Cluj", 2021, 6)] == 0.0
    assert rows[("Cluj", 2022, 6)] == 2.0
    assert rows[("Cluj", 2020, 1)] == 0.0
    assert rows[("Iași", 2020, 6)] == 0.0


def _write(spark, path, rows, schema):
    spark.createDataFrame(rows, schema).write.parquet(str(path))
    return path


OBSERVATION_SCHEMA = "county string, year int, month int"
TEMPERATURE_SCHEMA = "county string, year int, month int, avg_temperature double"


def test_category_boundaries_follow_the_documented_ranges(spark):
    observations = spark.createDataFrame([], OBSERVATION_SCHEMA)
    values = [4.99, 5.0, 14.99, 15.0, 25.0, 25.01]
    temperatures = spark.createDataFrame(
        [("Cluj", 2020, month, value) for month, value in enumerate(values, start=1)], TEMPERATURE_SCHEMA
    )

    categories = {row.avg_temperature: row.temperature_category for row in build_gold_dataset(observations, temperatures).collect()}

    # Below 5 is Cold, 5 up to (not including) 15 is Mild, 15 up to and including 25 is Warm, above 25 is Hot.
    assert categories == {4.99: "Cold", 5.0: "Mild", 14.99: "Mild", 15.0: "Warm", 25.0: "Warm", 25.01: "Hot"}


def test_missing_temperature_stays_null_and_has_no_category(spark):
    observations = spark.createDataFrame([("Cluj", 2020, 1)], OBSERVATION_SCHEMA)
    temperatures = spark.createDataFrame([("Cluj", 2020, 1, None)], "county string, year int, month int, avg_temperature double")

    row = build_gold_dataset(observations, temperatures).first()

    assert row.avg_temperature is None
    assert row.temperature_category is None
    assert row.observation_count == 1 and row.has_observations is True


def test_observations_without_a_temperature_month_are_reported_not_counted(spark, tmp_path):
    observations = _write(spark, tmp_path / "obs", [
        ("Cluj", 2020, 1), ("Cluj", 2020, 1), ("Cluj", 2030, 7), ("Atlantis", 2020, 1),
    ], OBSERVATION_SCHEMA)
    temperatures = _write(spark, tmp_path / "temp", [("Cluj", 2020, 1, 1.0), ("Cluj", 2020, 2, 2.0)], TEMPERATURE_SCHEMA)

    summary = run_silver_to_gold(observations, temperatures, tmp_path / "gold", dry_run=True, spark=spark)

    assert summary["county_months"] == 2
    assert summary["with_observations"] == 1
    assert summary["excluded_observations"] == 2


def test_all_observations_matching_a_temperature_month_excludes_none(spark, tmp_path):
    observations = _write(spark, tmp_path / "obs", [("Cluj", 2020, 1)], OBSERVATION_SCHEMA)
    temperatures = _write(spark, tmp_path / "temp", [("Cluj", 2020, 1, 1.0)], TEMPERATURE_SCHEMA)

    assert run_silver_to_gold(observations, temperatures, tmp_path / "gold", dry_run=True, spark=spark)["excluded_observations"] == 0


def test_missing_input_columns_are_rejected(spark):
    good_observations = spark.createDataFrame([], OBSERVATION_SCHEMA)
    good_temperatures = spark.createDataFrame([], TEMPERATURE_SCHEMA)

    with pytest.raises(ValueError, match="observations are missing columns: month"):
        build_gold_dataset(spark.createDataFrame([], "county string, year int"), good_temperatures)
    with pytest.raises(ValueError, match="temperatures are missing columns: avg_temperature"):
        build_gold_dataset(good_observations, spark.createDataFrame([], "county string, year int, month int"))


def test_rerun_replaces_existing_gold_output(spark, tmp_path):
    gold = tmp_path / "gold"
    first_obs = _write(spark, tmp_path / "obs1", [("Cluj", 2020, 1)], OBSERVATION_SCHEMA)
    first_temp = _write(spark, tmp_path / "temp1", [("Cluj", 2020, 1, 1.0), ("Cluj", 2021, 1, 2.0)], TEMPERATURE_SCHEMA)
    run_silver_to_gold(first_obs, first_temp, gold, spark=spark)
    run_silver_to_gold(first_obs, first_temp, gold, spark=spark)
    assert spark.read.parquet(str(gold)).count() == 2
    assert {p.name for p in gold.glob("year=*")} == {"year=2020", "year=2021"}

    second_obs = _write(spark, tmp_path / "obs2", [], OBSERVATION_SCHEMA)
    second_temp = _write(spark, tmp_path / "temp2", [("Brașov", 2022, 5, 9.0)], TEMPERATURE_SCHEMA)
    run_silver_to_gold(second_obs, second_temp, gold, spark=spark)

    assert {p.name for p in gold.glob("year=*")} == {"year=2022"}
    assert [row.county for row in spark.read.parquet(str(gold)).collect()] == ["Brașov"]


def test_dry_run_reports_without_writing(spark, tmp_path):
    observations = _write(spark, tmp_path / "obs", [("Cluj", 2020, 1)], OBSERVATION_SCHEMA)
    temperatures = _write(spark, tmp_path / "temp", [("Cluj", 2020, 1, 1.0)], TEMPERATURE_SCHEMA)

    summary = run_silver_to_gold(observations, temperatures, tmp_path / "gold", dry_run=True, spark=spark)

    assert summary["county_months"] == 1
    assert not (tmp_path / "gold").exists()
