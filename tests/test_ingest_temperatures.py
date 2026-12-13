"""Tests for wide temperature CSV validation and Bronze normalization."""

from __future__ import annotations

from pathlib import Path

import pytest

from src.ingestion.ingest_temperatures import ingest_temperatures


HEADER = ",County,X2020.01,X2020.02,X2020.03\n"


def _csv(tmp_path: Path, content: str) -> Path:
    path = tmp_path / "temperatures.csv"
    path.write_text(content, encoding="utf-8")
    return path


def test_wide_layout_is_kept_and_null_like_values_become_null(spark, tmp_path):
    source = _csv(
        tmp_path,
        HEADER
        + "1,Brașov,-3.5,NA,1.25\n"
        + "2,Cluj, 0.0 ,nan,\n"
        + "3,Iași,abc,null,4\n",
    )
    destination = tmp_path / "bronze"

    counties, first_month, last_month = ingest_temperatures(spark, source, destination)

    assert (counties, first_month, last_month) == (3, "2020.01", "2020.03")
    frame = spark.read.parquet(str(destination))
    assert frame.columns[:4] == ["County", "X2020.01", "X2020.02", "X2020.03"]
    assert {"ingestion_timestamp", "source_file", "data_source"}.issubset(frame.columns)
    assert all(dict(frame.dtypes)[f"X2020.0{month}"] == "double" for month in (1, 2, 3))
    rows = {row["County"]: row for row in frame.collect()}
    assert (rows["Brașov"]["X2020.01"], rows["Brașov"]["X2020.02"], rows["Brașov"]["X2020.03"]) == (-3.5, None, 1.25)
    assert (rows["Cluj"]["X2020.01"], rows["Cluj"]["X2020.02"], rows["Cluj"]["X2020.03"]) == (0.0, None, None)
    # A nonnumeric reading is preserved as null rather than failing the ingestion.
    assert (rows["Iași"]["X2020.01"], rows["Iași"]["X2020.03"]) == (None, 4.0)
    assert rows["Iași"]["data_source"] == "copernicus"
    assert rows["Iași"]["source_file"] == source.name


def test_dry_run_does_not_write(spark, tmp_path):
    source = _csv(tmp_path, HEADER + "1,Alba,1,2,3\n")

    ingest_temperatures(spark, source, tmp_path / "bronze", dry_run=True)

    assert not (tmp_path / "bronze").exists()


@pytest.mark.parametrize(
    ("header", "message"),
    [
        ("Index,County,X2020.01\n", "unnamed numeric index"),
        (",Region,X2020.01\n", "unnamed numeric index"),
        (",County,X2020.13\n", "Unexpected monthly temperature column format"),
        (",County,2020-01\n", "Unexpected monthly temperature column format"),
        (",County\n", "must contain an index, County, and monthly columns"),
    ],
)
def test_unexpected_layout_halts_ingestion(spark, tmp_path, header, message):
    source = _csv(tmp_path, header + "1,Alba,1\n")

    with pytest.raises(ValueError, match=message):
        ingest_temperatures(spark, source, tmp_path / "bronze")


def test_missing_source_file_is_reported(spark, tmp_path):
    with pytest.raises(FileNotFoundError):
        ingest_temperatures(spark, tmp_path / "missing.csv", tmp_path / "bronze")


def test_rerun_replaces_existing_bronze_output(spark, tmp_path):
    destination = tmp_path / "bronze"

    source = _csv(tmp_path, HEADER + "1,Alba,1,2,3\n2,Cluj,4,5,6\n")
    ingest_temperatures(spark, source, destination)
    # A second run on an unchanged file must not duplicate rows.
    ingest_temperatures(spark, source, destination)
    assert spark.read.parquet(str(destination)).count() == 2

    # A run on changed input replaces the earlier output instead of adding to it.
    source = _csv(tmp_path, HEADER + "1,Gorj,7,8,9\n")
    ingest_temperatures(spark, source, destination)
    frame = spark.read.parquet(str(destination))
    assert [row.County for row in frame.collect()] == ["Gorj"]


def test_duplicate_column_names_are_rejected(spark, tmp_path):
    source = _csv(tmp_path, ",County,X2020.01,X2020.01\n1,Cluj,1.0,2.0\n")
    with pytest.raises(ValueError, match="duplicate column names"):
        ingest_temperatures(spark, source, tmp_path / "bronze", dry_run=True)


def test_rows_with_a_non_numeric_index_are_still_ingested(spark, tmp_path, caplog):
    source = _csv(tmp_path, HEADER + "x,Cluj,1.0,2.0,3.0\n2,Alba,4.0,5.0,6.0\n")
    with caplog.at_level("WARNING"):
        counties, first, last = ingest_temperatures(spark, source, tmp_path / "bronze")

    assert (counties, first, last) == (2, "2020.01", "2020.03")
    assert "nonnumeric index" in caplog.text
    assert {row.County for row in spark.read.parquet(str(tmp_path / "bronze")).collect()} == {"Cluj", "Alba"}


def test_a_row_without_a_county_is_reported_and_not_counted(spark, tmp_path, caplog):
    source = _csv(tmp_path, HEADER + "1,Cluj,1.0,2.0,3.0\n2,,4.0,5.0,6.0\n")
    with caplog.at_level("WARNING"):
        counties, _, _ = ingest_temperatures(spark, source, tmp_path / "bronze", dry_run=True)

    assert counties == 1
    assert "missing county name" in caplog.text
