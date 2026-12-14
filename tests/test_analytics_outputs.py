"""Tests for the yearly trend, seasonal pattern, and written analytics outputs."""

from __future__ import annotations

import json

import pytest

from src.processing.compute_correlations import build_seasonal_dataset, build_trend_dataset, run_analytics


GOLD_SCHEMA = (
    "county string, year int, month int, observation_count int, "
    "avg_temperature double, temperature_anomaly double"
)


def _gold(spark, rows):
    return spark.createDataFrame([(c, y, m, n, 10.0, 0.0) for c, y, m, n in rows], GOLD_SCHEMA)


def _trend(spark, rows):
    return {(r.county, r.year): r for r in build_trend_dataset(_gold(spark, rows)).collect()}


def test_yearly_totals_and_year_over_year_change(spark):
    trend = _trend(spark, [
        ("Alba", 2020, 1, 2), ("Alba", 2020, 6, 2),   # total 4
        ("Alba", 2021, 6, 6),                          # total 6: +50%
        ("Alba", 2022, 6, 3),                          # total 3: -50%
    ])

    assert trend[("Alba", 2020)].total_observations == 4
    assert trend[("Alba", 2020)].year_over_year_change_pct is None
    assert trend[("Alba", 2021)].previous_year_observations == 4
    assert trend[("Alba", 2021)].year_over_year_change_pct == pytest.approx(50.0)
    assert trend[("Alba", 2022)].year_over_year_change_pct == pytest.approx(-50.0)


def test_change_is_undefined_after_a_gap_year_or_a_zero_year(spark):
    trend = _trend(spark, [
        ("Cluj", 2020, 5, 2), ("Cluj", 2022, 5, 4),   # 2021 is missing: not consecutive
        ("Gorj", 2020, 5, 0), ("Gorj", 2021, 5, 3),   # previous year is zero: division undefined
    ])

    assert trend[("Cluj", 2022)].year_over_year_change_pct is None
    assert trend[("Gorj", 2021)].year_over_year_change_pct is None


def test_trends_are_computed_per_county(spark):
    trend = _trend(spark, [("Alba", 2020, 5, 1), ("Alba", 2021, 5, 2), ("Cluj", 2021, 5, 9)])

    assert trend[("Cluj", 2021)].previous_year_observations is None
    assert trend[("Alba", 2021)].year_over_year_change_pct == pytest.approx(100.0)


def test_seasonal_averages_and_the_peak_month(spark):
    gold = _gold(spark, [
        ("Alba", 2020, 5, 4), ("Cluj", 2020, 5, 2),    # May: mean 3, total 6
        ("Alba", 2020, 6, 1), ("Cluj", 2020, 6, 0),    # June: mean 0.5, total 1
    ])

    rows = {r.month: r for r in build_seasonal_dataset(gold).collect()}

    assert rows[5].avg_observations == pytest.approx(3.0) and rows[5].total_observations == 6
    assert rows[5].county_month_records == 2
    assert rows[6].avg_observations == pytest.approx(0.5)
    assert rows[5].is_peak_month is True and rows[6].is_peak_month is False


def test_tied_months_are_all_marked_as_peaks(spark):
    rows = build_seasonal_dataset(_gold(spark, [("Alba", 2020, 5, 2), ("Alba", 2020, 6, 2), ("Alba", 2020, 7, 1)])).collect()

    assert {r.month for r in rows if r.is_peak_month} == {5, 6}


def _outputs(tmp_path):
    return dict(
        correlations_path=tmp_path / "correlations",
        trends_path=tmp_path / "trends",
        seasonal_path=tmp_path / "seasonal",
        metadata_path=tmp_path / "meta" / "analytics_metadata.json",
    )


def _write_gold(spark, path, rows):
    _gold(spark, rows).write.parquet(str(path))
    return path


def test_run_analytics_writes_all_outputs_and_the_metadata(spark, tmp_path):
    source = _write_gold(spark, tmp_path / "gold", [
        ("Alba", 2020, 5, 2), ("Alba", 2021, 5, 1), ("Cluj", 2020, 5, 0), ("Cluj", 2021, 6, 3),
    ])

    summary = run_analytics(source, spark=spark, **_outputs(tmp_path))

    assert spark.read.parquet(str(tmp_path / "correlations")).count() == 2 + 2 + 1  # counties, years, overall
    assert spark.read.parquet(str(tmp_path / "trends")).count() == 4
    assert spark.read.parquet(str(tmp_path / "seasonal")).count() == 2
    # June has one record with 3 sightings (mean 3.0); May has three records with 3 sightings (mean 1.0).
    assert summary["yearly_trend_rows"] == 4 and summary["peak_month"] == 6
    metadata = json.loads((tmp_path / "meta" / "analytics_metadata.json").read_text(encoding="utf-8"))
    assert "not estimates of Clouded Apollo population abundance" in metadata["caveat"]
    assert metadata["small_sample_threshold"] == 10
    assert {"anomaly_definition", "small_sample_definition", "undefined_correlation"} <= set(metadata)


def test_run_analytics_dry_run_writes_nothing(spark, tmp_path):
    source = _write_gold(spark, tmp_path / "gold", [("Alba", 2020, 5, 2), ("Alba", 2021, 5, 1)])

    run_analytics(source, dry_run=True, spark=spark, **_outputs(tmp_path))

    for name in ("correlations", "trends", "seasonal", "meta"):
        assert not (tmp_path / name).exists()


def test_run_analytics_rerun_replaces_earlier_trend_partitions(spark, tmp_path):
    outputs = _outputs(tmp_path)
    first = _write_gold(spark, tmp_path / "gold1", [("Alba", 2020, 5, 2), ("Alba", 2021, 5, 1)])
    run_analytics(first, spark=spark, **outputs)
    run_analytics(first, spark=spark, **outputs)
    assert spark.read.parquet(str(tmp_path / "trends")).count() == 2

    second = _write_gold(spark, tmp_path / "gold2", [("Cluj", 2023, 7, 4)])
    run_analytics(second, spark=spark, **outputs)

    assert {p.name for p in (tmp_path / "trends").glob("year=*")} == {"year=2023"}
    assert [r.county for r in spark.read.parquet(str(tmp_path / "trends")).collect()] == ["Cluj"]


def test_run_analytics_rejects_gold_data_without_the_anomaly_column(spark, tmp_path):
    source = tmp_path / "old_gold"
    spark.createDataFrame(
        [("Alba", 2020, 5, 2, 10.0)],
        "county string, year int, month int, observation_count int, avg_temperature double",
    ).write.parquet(str(source))

    with pytest.raises(ValueError, match="temperature_anomaly"):
        run_analytics(source, dry_run=True, spark=spark, **_outputs(tmp_path))
