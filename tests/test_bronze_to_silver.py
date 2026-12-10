"""Tests for Bronze observation standardization and quality flags."""

from __future__ import annotations

import json

from src.processing.bronze_to_silver_observations import transform_observations


def test_silver_standardizes_counties_validates_coordinates_dates_and_duplicates(spark, tmp_path):
    mapping = tmp_path / "county_mapping.json"
    mapping.write_text(json.dumps({
        "county_mapping": {"brasov": "Brașov", "cluj": "Cluj"},
        "canonical_counties": ["Brașov", "Cluj"],
    }), encoding="utf-8")
    bronze_path = tmp_path / "bronze"
    rows = [
        (1, "2022-04-12", "45.0", "25.0", " brasov ", "2022-04-13", "observations.csv"),
        (1, "2022-04-12", "45.1", "25.1", "Brașov", "2022-04-14", "observations.csv"),
        (2, "2022-05-20", "50.0", "25.0", "cluj", "2022-05-21", "observations.csv"),
        (3, "not-a-date", "46.0", "24.0", "Cluj", "2022-05-21", "observations.csv"),
        (4, "2022-06-01", "46.0", "24.0", "   ", "2022-06-02", "observations.csv"),
    ]
    schema = "id long, observed_on string, latitude string, longitude string, county string, ingestion_timestamp string, source_file string"
    spark.createDataFrame(rows, schema).write.parquet(str(bronze_path))

    summary = transform_observations(bronze_path, tmp_path / "silver", mapping, spark=spark)

    assert summary["input_rows"] == 5
    assert summary["output_rows"] == 2
    assert summary["invalid_date_rows"] == 1
    assert summary["missing_county_rows"] == 1
    assert summary["duplicate_rows"] == 1
    result = spark.read.parquet(str(tmp_path / "silver")).orderBy("id").collect()
    assert result[0].county == "Brașov"
    assert (result[0].year, result[0].month, result[0].day) == (2022, 4, 12)
    assert result[0].coordinates_validated is True
    assert result[1].county == "Cluj"
    assert result[1].coordinates_validated is False


SCHEMA = "id long, observed_on string, latitude string, longitude string, county string, ingestion_timestamp string, source_file string"


def _write_mapping(tmp_path):
    mapping = tmp_path / "county_mapping.json"
    mapping.write_text(json.dumps({
        "county_mapping": {"brasov": "Brașov", "brașov": "Brașov", "cluj": "Cluj"},
        "canonical_counties": ["Brașov", "Cluj"],
    }), encoding="utf-8")
    return mapping


def _write_bronze(spark, tmp_path, rows, name="bronze"):
    path = tmp_path / name
    spark.createDataFrame(rows, SCHEMA).write.parquet(str(path))
    return path


def test_cedilla_spellings_map_to_the_canonical_county(spark, tmp_path):
    mapping = _write_mapping(tmp_path)
    bronze = _write_bronze(spark, tmp_path, [
        (1, "2022-04-12", "45.0", "25.0", "Braşov", "2022-04-13", "o.csv"),  # cedilla ş (U+015F)
        (2, "2022-04-13", "45.0", "25.0", "BRAŞOV", "2022-04-13", "o.csv"),
        (3, "2022-04-14", "45.0", "25.0", "Brașov", "2022-04-13", "o.csv"),  # comma-below ș (U+0219)
    ])

    transform_observations(bronze, tmp_path / "silver", mapping, spark=spark)

    result = spark.read.parquet(str(tmp_path / "silver")).collect()
    assert {row.county for row in result} == {"Brașov"}
    assert all(row.county_validated for row in result)


def test_unknown_counties_are_kept_but_flagged(spark, tmp_path):
    mapping = _write_mapping(tmp_path)
    bronze = _write_bronze(spark, tmp_path, [
        (1, "2022-04-12", "45.0", "25.0", "Cluj", "2022-04-13", "o.csv"),
        (2, "2022-04-13", "45.0", "25.0", "Atlantis", "2022-04-13", "o.csv"),
    ])

    summary = transform_observations(bronze, tmp_path / "silver", mapping, spark=spark)

    assert summary["output_rows"] == 2
    flags = {row.id: row.county_validated for row in spark.read.parquet(str(tmp_path / "silver")).collect()}
    assert flags == {1: True, 2: False}


def test_rerun_replaces_existing_silver_output(spark, tmp_path):
    mapping = _write_mapping(tmp_path)
    silver = tmp_path / "silver"

    first = _write_bronze(spark, tmp_path, [
        (1, "2021-05-10", "45.0", "25.0", "Cluj", "2022-01-01", "o.csv"),
        (2, "2022-06-11", "45.0", "25.0", "Cluj", "2022-01-01", "o.csv"),
    ], name="bronze_first")
    transform_observations(first, silver, mapping, spark=spark)
    transform_observations(first, silver, mapping, spark=spark)
    assert spark.read.parquet(str(silver)).count() == 2

    second = _write_bronze(spark, tmp_path, [(3, "2023-07-12", "45.0", "25.0", "Cluj", "2023-01-01", "o.csv")], name="bronze_second")
    transform_observations(second, silver, mapping, spark=spark)
    assert {p.name for p in silver.glob("year=*")} == {"year=2023"}
    assert [row.id for row in spark.read.parquet(str(silver)).collect()] == [3]


def test_dry_run_reports_metrics_without_writing(spark, tmp_path):
    mapping = _write_mapping(tmp_path)
    bronze = _write_bronze(spark, tmp_path, [(1, "2022-04-12", "45.0", "25.0", "Cluj", "2022-04-13", "o.csv")])

    summary = transform_observations(bronze, tmp_path / "silver", mapping, dry_run=True, spark=spark)

    assert (summary["input_rows"], summary["output_rows"]) == (1, 1)
    assert not (tmp_path / "silver").exists()
