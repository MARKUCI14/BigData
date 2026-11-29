"""Tests for the correlation dashboard calculations and page rendering."""

from __future__ import annotations

import math

import pandas as pd
import pytest
from streamlit.testing.v1 import AppTest

from src.dashboard.pages.correlation_analysis import _correlation_row, with_temperature_anomaly


def _monthly(with_anomaly: bool = True) -> pd.DataFrame:
    frame = pd.DataFrame(
        [("Alba", 2020, 4, 0, 5.0), ("Alba", 2021, 4, 2, 6.0),
         ("Alba", 2020, 7, 0, 20.0), ("Alba", 2021, 7, 2, 21.0)],
        columns=["county", "year", "month", "observation_count", "avg_temperature"],
    )
    if with_anomaly:
        frame["temperature_anomaly"] = [-0.5, 0.5, -0.5, 0.5]
    return frame


def test_anomaly_is_derived_from_the_full_table_when_missing():
    derived = with_temperature_anomaly(_monthly(with_anomaly=False))

    assert derived["temperature_anomaly"].tolist() == [-0.5, 0.5, -0.5, 0.5]


def test_stored_anomaly_is_used_unchanged():
    monthly = _monthly()
    monthly["temperature_anomaly"] = [1.0, 2.0, 3.0, 4.0]

    assert with_temperature_anomaly(monthly)["temperature_anomaly"].tolist() == [1.0, 2.0, 3.0, 4.0]


def test_correlation_row_reports_raw_and_seasonally_adjusted_coefficients():
    row = _correlation_row("Overall", _monthly())

    assert row["Pearson r (anomaly)"] == pytest.approx(1.0)
    assert row["Pearson r (mean temperature)"] == pytest.approx(2 / math.sqrt(226 * 4))
    assert row["Sample size"] == 4


def test_correlation_is_undefined_for_fewer_than_three_pairs():
    row = _correlation_row("Tiny", _monthly().head(2))

    assert math.isnan(row["Pearson r (anomaly)"])
    assert math.isnan(row["p-value (mean temperature)"])


def _render_page() -> None:
    import pandas as pd

    from src.dashboard.pages.correlation_analysis import render

    class FakeClient:
        def get_monthly_stats(self):
            rows = []
            for county, offset in (("Alba", 0.0), ("Cluj", 1.0)):
                for year in (2020, 2021, 2022):
                    for month in range(1, 13):
                        temperature = month * 2.0 + offset + (year - 2021) * 0.4
                        count = 1 if month in (5, 6) and year == 2021 else 0
                        rows.append((county, year, month, count, temperature))
            return pd.DataFrame(rows, columns=["county", "year", "month", "observation_count", "avg_temperature"])

    render(FakeClient(), {"years": (2020, 2022), "counties": []})


def test_page_renders_both_measures_without_errors():
    app = AppTest.from_function(_render_page, default_timeout=30).run()

    assert not app.exception
    assert app.radio(key="correlation_temperature_measure").value.startswith("Temperature anomaly")
    assert "seasonally adjusted anomaly" in app.info[0].value

    app.radio(key="correlation_temperature_measure").set_value("Monthly mean temperature").run()

    assert not app.exception
