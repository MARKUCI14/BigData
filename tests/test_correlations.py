"""Tests for Pearson correlation and small-sample handling."""

from __future__ import annotations

import pytest
from pyspark.sql import functions as F

from src.processing.compute_correlations import build_correlation_dataset, pearson_p_value


GOLD_SCHEMA = (
    "county string, year int, month int, observation_count int, "
    "avg_temperature double, temperature_anomaly double"
)


def test_pearson_correlation_matches_known_linear_values(spark):
    gold = spark.createDataFrame(
        [("Brașov", 2020, 1, 1, 5.0, -1.0), ("Brașov", 2020, 2, 2, 10.0, 0.0),
         ("Brașov", 2021, 1, 3, 15.0, 1.0)],
        GOLD_SCHEMA,
    )

    result = {
        (row.group_type, row.group_value): row
        for row in build_correlation_dataset(gold).collect()
    }

    assert result[("overall", "all")].pearson_r == pytest.approx(1.0)
    assert result[("county", "Brașov")].pearson_r == pytest.approx(1.0)
    assert result[("year", "2020")].pearson_r == pytest.approx(1.0)
    assert result[("overall", "all")].p_value == pytest.approx(0.0)
    assert result[("overall", "all")].small_sample is True


@pytest.mark.parametrize("correlation,size", [(0.5, 2), (None, 10), (0.5, None)])
def test_p_value_is_undefined_for_small_or_missing_samples(correlation, size):
    assert pearson_p_value(correlation, size) is None


def test_constant_input_yields_undefined_spark_correlation(spark):
    gold = spark.createDataFrame(
        [("Cluj", 2020, month, 0, float(month), 0.0) for month in (1, 2, 3)],
        GOLD_SCHEMA,
    )
    overall = build_correlation_dataset(gold).filter(F.col("group_type") == "overall").first()

    assert overall.pearson_r is None
    assert overall.p_value is None
    assert overall.anomaly_pearson_r is None
    assert overall.anomaly_p_value is None


def test_anomaly_correlation_separates_unusual_warmth_from_seasonality(spark):
    # Records occur in the warmer-than-usual year of each month, while the raw
    # temperatures mostly vary by season: x=[5, 6, 20, 21], y=[0, 2, 0, 2].
    gold = spark.createDataFrame(
        [("Alba", 2020, 4, 0, 5.0, -0.5), ("Alba", 2021, 4, 2, 6.0, 0.5),
         ("Alba", 2020, 7, 0, 20.0, -0.5), ("Alba", 2021, 7, 2, 21.0, 0.5)],
        GOLD_SCHEMA,
    )

    overall = build_correlation_dataset(gold).filter(F.col("group_type") == "overall").first()

    assert overall.pearson_r == pytest.approx(2 / (226 * 4) ** 0.5)
    assert overall.anomaly_pearson_r == pytest.approx(1.0)
    assert overall.anomaly_p_value == pytest.approx(0.0)
    assert overall.sample_size == 4


def test_missing_anomaly_column_is_rejected(spark):
    gold = spark.createDataFrame(
        [("Alba", 2020, 4, 0, 5.0)],
        "county string, year int, month int, observation_count int, avg_temperature double",
    )

    with pytest.raises(ValueError, match="temperature_anomaly"):
        build_correlation_dataset(gold)


def test_months_with_observations_counts_only_months_with_sightings(spark):
    gold = spark.createDataFrame(
        [("Alba", 2020, 1, 0, 1.0, 0.0), ("Alba", 2020, 2, 3, 2.0, 0.0), ("Alba", 2021, 1, 1, 3.0, 0.0),
         ("Cluj", 2020, 1, 0, 4.0, 0.0), ("Cluj", 2021, 1, 0, 5.0, 0.0)],
        GOLD_SCHEMA,
    )

    result = {(row.group_type, row.group_value): row for row in build_correlation_dataset(gold).collect()}

    assert result[("overall", "all")].sample_size == 5
    # Only Alba 2020-02 (3 sightings) and Alba 2021-01 (1 sighting) have any.
    assert result[("overall", "all")].months_with_observations == 2
    assert result[("county", "Alba")].months_with_observations == 2
    assert result[("county", "Cluj")].months_with_observations == 0
    assert result[("year", "2020")].months_with_observations == 1
    # small_sample still follows sample_size (data points), not the number of sightings.
    assert result[("county", "Alba")].small_sample is True


def test_a_county_without_sightings_has_an_undefined_correlation(spark):
    gold = spark.createDataFrame(
        [("Cluj", 2020, month, 0, float(month), 0.0) for month in range(1, 13)],
        GOLD_SCHEMA,
    )

    row = build_correlation_dataset(gold).filter(F.col("group_type") == "county").first()

    assert row.sample_size == 12
    assert row.months_with_observations == 0
    assert row.pearson_r is None and row.p_value is None
    assert row.small_sample is False


@pytest.mark.parametrize(
    "xs, ys",
    [
        ([1.0, 2.0, 3.0, 4.0, 5.0, 6.0], [2.0, 1.0, 4.0, 3.0, 6.0, 5.0]),
        ([-3.0, 0.5, 1.5, 7.0, 8.5, 11.0, 12.0, 15.5], [0, 0, 1, 0, 2, 1, 3, 2]),
        ([5.0, 6.0, 20.0, 21.0, 4.0, 9.0], [0, 2, 0, 2, 1, 1]),
    ],
)
def test_p_value_matches_scipy(xs, ys):
    scipy_stats = pytest.importorskip("scipy.stats")
    expected = scipy_stats.pearsonr(xs, ys)

    assert pearson_p_value(expected.statistic, len(xs)) == pytest.approx(expected.pvalue, rel=1e-6)


# --- the p-value across the range of coefficients and sample sizes --------------------------------------


def _expected_p_value(correlation: float, size: int) -> float:
    """Two-sided p-value of Pearson r from the Student t distribution with n - 2 degrees of freedom."""
    from math import sqrt

    stats = pytest.importorskip("scipy.stats")
    degrees = size - 2
    return float(2 * stats.t.sf(abs(correlation * sqrt(degrees / (1 - correlation**2))), degrees))


@pytest.mark.parametrize("correlation,size", [
    (0.3, 3), (-0.3, 3), (0.3, 4), (-0.9, 5), (0.5, 20), (-0.5, 20), (0.99, 50), (0.1, 2000),
    (-0.001, 100000), (0.999999, 2000), (0.05, 13482)])
def test_p_value_matches_the_t_distribution_for_small_large_and_extreme_cases(correlation, size):
    assert pearson_p_value(correlation, size) == pytest.approx(_expected_p_value(correlation, size),
                                                               rel=1e-5, abs=1e-12)


@pytest.mark.parametrize("size", [3, 10, 1000])
def test_no_correlation_is_never_significant(size):
    assert pearson_p_value(0.0, size) == pytest.approx(1.0)


@pytest.mark.parametrize("correlation", [1.0, -1.0, 1.0000001, -1.5])
def test_a_perfect_or_out_of_range_coefficient_gives_a_zero_p_value(correlation):
    assert pearson_p_value(correlation, 10) == 0.0  # out-of-range values are clamped to +-1


def test_the_p_value_ignores_the_sign_and_falls_as_the_coefficient_and_the_sample_grow():
    assert pearson_p_value(0.4, 30) == pytest.approx(pearson_p_value(-0.4, 30))
    assert pearson_p_value(0.2, 30) > pearson_p_value(0.4, 30) > pearson_p_value(0.6, 30)
    assert pearson_p_value(0.3, 10) > pearson_p_value(0.3, 100) > pearson_p_value(0.3, 1000)
    assert all(0.0 <= pearson_p_value(r, 12) <= 1.0 for r in (-0.99, -0.5, 0.0, 0.5, 0.99))


def test_a_sample_of_exactly_three_is_the_smallest_with_a_p_value(spark):
    gold = spark.createDataFrame(
        [("Cluj", 2020, 1, 1, 5.0, -1.0), ("Cluj", 2020, 2, 3, 6.0, 0.0), ("Cluj", 2020, 3, 2, 9.0, 1.0)],
        GOLD_SCHEMA,
    )
    overall = build_correlation_dataset(gold).filter(F.col("group_type") == "overall").first()
    assert overall.sample_size == 3 and overall.small_sample is True
    assert overall.p_value == pytest.approx(pearson_p_value(overall.pearson_r, 3))
    assert overall.p_value is not None
    two = spark.createDataFrame([("Cluj", 2020, 1, 1, 5.0, -1.0), ("Cluj", 2020, 2, 3, 6.0, 0.0)], GOLD_SCHEMA)
    assert build_correlation_dataset(two).filter(F.col("group_type") == "overall").first().p_value is None
