"""Tests for unpivoting Bronze temperatures into the Silver layer."""

from __future__ import annotations

import json

import pytest

from src.processing.bronze_to_silver_temperatures import transform_temperatures


SCHEMA = (
    "County string, `X2020.01` double, `X2020.02` double, `X2020.12` double, "
    "ingestion_timestamp string, source_file string, data_source string"
)


def _write_mapping(tmp_path):
    mapping = tmp_path / "county_mapping.json"
    mapping.write_text(json.dumps({
        "county_mapping": {"brasov": "Brașov", "brașov": "Brașov", "cluj": "Cluj"},
        "canonical_counties": ["Brașov", "Cluj"],
    }), encoding="utf-8")
    return mapping


def _write_bronze(spark, tmp_path, rows, schema=SCHEMA, name="bronze"):
    path = tmp_path / name
    spark.createDataFrame(rows, schema).write.parquet(str(path))
    return path


def _row(county, january, february, december):
    return (county, january, february, december, "2026-01-01 00:00:00", "temperatures.csv", "copernicus")


def test_wide_columns_are_unpivoted_with_parsed_year_and_month(spark, tmp_path):
    bronze = _write_bronze(spark, tmp_path, [_row("Cluj", -3.5, 1.25, -1.0), _row("Brașov", 0.0, 2.0, 3.0)])

    summary = transform_temperatures(bronze, tmp_path / "silver", _write_mapping(tmp_path), spark=spark)

    assert summary["county_month_records"] == 6
    frame = spark.read.parquet(str(tmp_path / "silver"))
    assert set(frame.columns) == {"county", "year", "month", "avg_temperature", "temperature_validated"}
    assert dict(frame.dtypes)["year"] == "int" and dict(frame.dtypes)["month"] == "int"
    assert dict(frame.dtypes)["avg_temperature"] == "double"
    values = {(row.county, row.year, row.month): row.avg_temperature for row in frame.collect()}
    assert values == {
        ("Cluj", 2020, 1): -3.5, ("Cluj", 2020, 2): 1.25, ("Cluj", 2020, 12): -1.0,
        ("Brașov", 2020, 1): 0.0, ("Brașov", 2020, 2): 2.0, ("Brașov", 2020, 12): 3.0,
    }


def test_null_months_are_dropped_and_counted(spark, tmp_path):
    bronze = _write_bronze(spark, tmp_path, [_row("Cluj", 1.0, None, None), _row("Brașov", 2.0, 3.0, None)])

    summary = transform_temperatures(bronze, tmp_path / "silver", _write_mapping(tmp_path), spark=spark)

    assert summary["null_temperature_rows"] == 3
    assert summary["county_month_records"] == 3
    frame = spark.read.parquet(str(tmp_path / "silver"))
    assert frame.filter("avg_temperature is null").count() == 0


def test_implausible_temperatures_are_flagged_but_kept(spark, tmp_path):
    bronze = _write_bronze(spark, tmp_path, [
        _row("Cluj", -40.0, 50.0, -40.1),  # the two limits are valid, one step beyond is not
        _row("Brașov", 50.1, 10.0, 99.0),
    ])

    summary = transform_temperatures(bronze, tmp_path / "silver", _write_mapping(tmp_path), spark=spark)

    assert summary["outlier_rows"] == 3
    flags = {(row.county, row.month): row.temperature_validated for row in spark.read.parquet(str(tmp_path / "silver")).collect()}
    assert flags[("Cluj", 1)] is True and flags[("Cluj", 2)] is True and flags[("Cluj", 12)] is False
    assert flags[("Brașov", 1)] is False and flags[("Brașov", 2)] is True and flags[("Brașov", 12)] is False


def test_counties_are_standardized_and_unknown_ones_are_reported(spark, tmp_path):
    bronze = _write_bronze(spark, tmp_path, [
        _row(" brasov ", 1.0, 2.0, 3.0),
        _row("Braşov", 4.0, 5.0, 6.0),  # cedilla ş (U+015F)
        _row("Atlantis", 7.0, 8.0, 9.0),
    ])

    summary = transform_temperatures(bronze, tmp_path / "silver", _write_mapping(tmp_path), spark=spark)

    counties = {row.county for row in spark.read.parquet(str(tmp_path / "silver")).collect()}
    assert counties == {"Brașov", "Atlantis"}
    assert summary["counties_found"] == 2
    assert summary["unrecognized_counties"] == 1


def test_rows_without_a_county_are_dropped(spark, tmp_path):
    bronze = _write_bronze(spark, tmp_path, [_row("Cluj", 1.0, 2.0, 3.0), _row("  ", 4.0, 5.0, 6.0), _row(None, 7.0, 8.0, 9.0)])

    summary = transform_temperatures(bronze, tmp_path / "silver", _write_mapping(tmp_path), spark=spark)

    assert summary["county_month_records"] == 3
    assert {row.county for row in spark.read.parquet(str(tmp_path / "silver")).collect()} == {"Cluj"}


def test_malformed_month_columns_and_missing_county_column_halt(spark, tmp_path):
    mapping = _write_mapping(tmp_path)
    bad_month = _write_bronze(spark, tmp_path, [("Cluj", 1.0)], "County string, `X2020.13` double", name="bad_month")
    with pytest.raises(ValueError, match="Unexpected monthly temperature columns"):
        transform_temperatures(bad_month, tmp_path / "silver", mapping, spark=spark)

    no_county = _write_bronze(spark, tmp_path, [(1.0,)], "`X2020.01` double", name="no_county")
    with pytest.raises(ValueError, match="County"):
        transform_temperatures(no_county, tmp_path / "silver", mapping, spark=spark)


def test_rerun_replaces_existing_silver_output(spark, tmp_path):
    mapping = _write_mapping(tmp_path)
    silver = tmp_path / "silver"

    first = _write_bronze(spark, tmp_path, [_row("Cluj", 1.0, 2.0, 3.0)], name="bronze_first")
    transform_temperatures(first, silver, mapping, spark=spark)
    transform_temperatures(first, silver, mapping, spark=spark)
    assert spark.read.parquet(str(silver)).count() == 3

    second = _write_bronze(
        spark, tmp_path, [("Brașov", 5.0, "2021-01-01", "t.csv", "copernicus")],
        "County string, `X2021.05` double, ingestion_timestamp string, source_file string, data_source string",
        name="bronze_second",
    )
    transform_temperatures(second, silver, mapping, spark=spark)
    assert {p.name for p in silver.glob("year=*")} == {"year=2021"}
    assert spark.read.parquet(str(silver)).count() == 1


def test_dry_run_reports_metrics_without_writing(spark, tmp_path):
    bronze = _write_bronze(spark, tmp_path, [_row("Cluj", 1.0, 2.0, 3.0)])

    summary = transform_temperatures(bronze, tmp_path / "silver", _write_mapping(tmp_path), dry_run=True, spark=spark)

    assert summary["county_month_records"] == 3
    assert not (tmp_path / "silver").exists()
