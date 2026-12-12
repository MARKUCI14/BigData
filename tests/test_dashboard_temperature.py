"""Tests for the Temperature Analysis page: data preparation, chart data, filters and empty states."""

from __future__ import annotations

import math

import pandas as pd
import pytest
from streamlit.testing.v1 import AppTest

from src.dashboard.pages import temperature_analysis as page

BASE = {"Alba": 8.0, "Constanța": 12.0, "Harghita": 4.0}


def _monthly(partial_months: int = 9) -> pd.DataFrame:
    """Three counties, 2020-2022 complete (+1 °C every year) and 2023 with only ``partial_months`` months.

    The temperature is base + seasonal swing (month 7 is 10 °C above month 1) + one degree per year.
    """
    rows = []
    for county, base in BASE.items():
        for year in (2020, 2021, 2022, 2023):
            for month in range(1, 13 if year < 2023 else partial_months + 1):
                rows.append({"county": county, "year": year, "month": month,
                             "avg_temperature": base + (year - 2020) + (month - 1) * 10 / 6 * (1 if month <= 7 else 0)})
    return pd.DataFrame(rows)


def _prepared(**options) -> pd.DataFrame:
    return page.prepare_monthly(_monthly(), **options)


# --- data preparation ------------------------------------------------------------------------


def test_filters_select_years_and_counties():
    frame = _prepared(years=(2021, 2022), counties=["Alba"])
    assert set(frame["year"]) == {2021, 2022}
    assert set(frame["county"]) == {"Alba"}
    assert len(_prepared(years=None, counties=[])) == len(_monthly())


def test_invalid_rows_are_dropped_and_a_missing_temperature_is_not_zero():
    raw = pd.DataFrame([
        {"county": "Alba", "year": 2020, "month": 1, "avg_temperature": None},
        {"county": "Alba", "year": 2020, "month": 13, "avg_temperature": 5.0},
        {"county": None, "year": 2020, "month": 2, "avg_temperature": 5.0},
        {"county": "Alba", "year": "x", "month": 3, "avg_temperature": 5.0},
        {"county": "Alba", "year": 2020, "month": 4, "avg_temperature": "7.5"},
    ])
    frame = page.prepare_monthly(raw)
    assert frame["month"].tolist() == [4]
    assert frame["avg_temperature"].tolist() == [7.5]
    assert frame["Month"].tolist() == ["Apr"]


def test_an_empty_frame_stays_empty():
    assert page.prepare_monthly(pd.DataFrame()).empty


# --- complete years --------------------------------------------------------------------------


def test_a_partial_year_is_not_complete_and_is_described():
    frame = _prepared()
    assert page.complete_years(frame) == [2020, 2021, 2022]
    assert page.incomplete_years(frame) == {2023: 9}
    assert page.describe_partial_years({2023: 9}) == "Left out because the year is incomplete: 2023 (9 of 12 months)."
    assert page.describe_partial_years({}) == ""


def test_a_year_is_only_as_complete_as_its_weakest_county():
    frame = _prepared()
    frame = frame[~((frame["county"] == "Alba") & (frame["year"] == 2021) & (frame["month"] == 12))]
    assert page.complete_years(frame) == [2020, 2022]
    assert page.incomplete_years(frame)[2021] == 11


def test_yearly_means_use_complete_years_only():
    yearly = page.yearly_means(_prepared())
    assert sorted(yearly["year"].unique()) == [2020, 2021, 2022]
    alba = yearly[yearly["county"] == "Alba"].set_index("year")["avg_temperature"]
    assert alba[2021] - alba[2020] == pytest.approx(1.0)
    assert page.yearly_means(_prepared(years=(2023, 2023))).empty


def test_the_national_mean_averages_the_counties_per_year():
    national = page.national_yearly_mean(page.yearly_means(_prepared())).set_index("year")["avg_temperature"]
    yearly = page.yearly_means(_prepared())
    expected = yearly[yearly["year"] == 2021]["avg_temperature"].mean()
    assert national[2021] == pytest.approx(expected)


# --- heatmap, seasonal pattern, distribution ---------------------------------------------------


def test_the_heatmap_has_a_row_per_county_a_column_per_month_and_starts_with_the_warmest():
    matrix = page.heatmap_matrix(_prepared())
    assert matrix.index.tolist() == ["Constanța", "Alba", "Harghita"]
    assert matrix.columns.tolist() == page.MONTH_NAMES
    assert matrix.loc["Alba", "Jan"] == pytest.approx(8.0 + (0 + 1 + 2 + 3) / 4)  # 2020-2023 all have January


def test_the_heatmap_has_gaps_for_months_without_data():
    frame = _prepared(years=(2023, 2023))
    assert math.isnan(page.heatmap_matrix(frame).loc["Alba", "Dec"])


def test_the_seasonal_band_spans_the_years_not_the_counties():
    pattern = page.seasonal_pattern(_prepared(years=(2020, 2022)))
    january = pattern[pattern["Month"] == "Jan"].iloc[0]
    # counties average 8 °C in 2020 and 10 °C in 2022: the band is 2 °C wide, not the 8 °C between counties
    assert january["minimum"] == pytest.approx(8.0)
    assert january["maximum"] == pytest.approx(10.0)
    assert january["mean"] == pytest.approx(9.0)
    assert january["years"] == 3
    assert pattern["Month"].tolist() == page.MONTH_NAMES


def test_the_seasonal_pattern_uses_the_partial_year_for_its_months():
    pattern = page.seasonal_pattern(_prepared()).set_index("Month")
    assert pattern.loc["Sep", "years"] == 4  # 2023 has September
    assert pattern.loc["Oct", "years"] == 3  # 2023 stops after September


def test_counties_are_ordered_by_median_of_their_yearly_means():
    yearly = page.yearly_means(_prepared())
    assert page.county_distribution_order(yearly) == ["Constanța", "Alba", "Harghita"]


# --- trend -------------------------------------------------------------------------------------


def test_the_slope_is_in_degrees_per_decade_and_needs_three_years():
    assert page.trend_slope_per_decade([2020, 2021, 2022], [1.0, 2.0, 3.0]) == pytest.approx(10.0)
    assert page.trend_slope_per_decade([2020, 2021], [1.0, 2.0]) is None
    assert page.trend_slope_per_decade([], []) is None


def test_the_trend_chart_has_a_dashed_fit_and_a_slope_per_county():
    yearly = page.yearly_means(_prepared())
    figure, slopes = page.trend_figure(yearly, ["Alba", "Harghita"])
    assert slopes == {"Alba": pytest.approx(10.0), "Harghita": pytest.approx(10.0)}
    dashed = [trace for trace in figure.data if trace.line.dash == "dash"]
    assert len(dashed) == 2
    assert page.describe_slopes(slopes) == "Alba +10.00, Harghita +10.00"


def test_the_trend_defaults_to_the_sidebar_counties_else_the_three_warmest():
    yearly = page.yearly_means(_prepared())
    assert page.default_trend_counties(yearly, ["Harghita", "Alba", "Unknown"]) == ["Alba", "Harghita"]
    assert page.default_trend_counties(yearly, ["Unknown"]) == ["Constanța", "Alba", "Harghita"]
    assert page.default_trend_counties(yearly)[:1] == ["Constanța"]
    many = pd.DataFrame({"county": list("ABCDE") * 3, "year": [2020] * 5 + [2021] * 5 + [2022] * 5,
                         "avg_temperature": [5, 4, 3, 2, 1] * 3})
    assert page.default_trend_counties(many) == ["A", "B", "C"]


# --- charts ------------------------------------------------------------------------------------


def test_every_chart_labels_the_unit():
    matrix = page.heatmap_matrix(_prepared())
    yearly = page.yearly_means(_prepared())
    figures = [
        page.heatmap_figure(matrix),
        page.evolution_figure(yearly, show_national=True),
        page.evolution_figure(yearly, show_national=False),
        page.seasonal_figure(page.seasonal_pattern(_prepared())),
        page.distribution_figure(yearly),
        page.trend_figure(yearly, ["Alba"])[0],
    ]
    for figure in figures:
        assert "°C" in figure.layout.title.text
    assert "°C" in page.heatmap_figure(matrix).data[0].colorbar.title.text
    assert "°C" in page.evolution_figure(yearly, False).layout.yaxis.title.text
    assert "°C" in page.distribution_figure(yearly).layout.yaxis.title.text


def test_the_national_mean_is_drawn_in_bold_over_faded_counties_only_without_a_selection():
    yearly = page.yearly_means(_prepared())
    with_mean = page.evolution_figure(yearly, show_national=True)
    assert with_mean.data[-1].name == "All counties (mean)"
    assert with_mean.data[0].opacity == 0.25
    without = page.evolution_figure(yearly, show_national=False)
    assert [trace.name for trace in without.data] == ["Alba", "Constanța", "Harghita"]


def test_the_heatmap_grows_with_the_number_of_counties():
    small = page.heatmap_figure(page.heatmap_matrix(_prepared()))
    wide = pd.DataFrame([{"county": f"C{i}", "year": 2020, "month": 1, "avg_temperature": 1.0} for i in range(42)])
    assert page.heatmap_figure(page.heatmap_matrix(page.prepare_monthly(wide))).layout.height > small.layout.height


# --- the rendered page -------------------------------------------------------------------------


def _render_page(records, filters):
    import pandas as pd

    from src.dashboard.pages.temperature_analysis import render

    class FakeClient:
        def get_monthly_stats(self):
            return pd.DataFrame(records)

    render(FakeClient(), filters)


def _run(rows: pd.DataFrame | None = None, **filters):
    records = (_monthly() if rows is None else rows).to_dict("records")
    options = {"years": (2000, 2026), "counties": [], **filters}
    return AppTest.from_function(_render_page, args=(records, options), default_timeout=60).run()


def _captions(app) -> list[str]:
    return [caption.value for caption in app.caption]


def test_the_page_draws_five_charts_with_captions_and_no_errors():
    app = _run()
    assert not app.exception and not app.error
    assert len(app.get("plotly_chart")) == 5
    assert any("2023 (9 of 12 months)" in caption for caption in _captions(app))
    assert any("national mean in bold" in caption for caption in _captions(app))
    assert app.multiselect[0].value == ["Constanța", "Alba", "Harghita"]
    assert any("Slope in °C per decade" in caption for caption in _captions(app))


def _chart_specs(app) -> list[str]:
    return [chart.proto.spec for chart in app.get("plotly_chart")]


def test_the_national_mean_line_only_appears_when_no_county_is_selected():
    assert "All counties (mean)" in _chart_specs(_run())[1]
    assert "All counties (mean)" not in _chart_specs(_run(counties=["Alba"]))[1]


def test_sidebar_counties_drive_the_charts_and_the_trend_default():
    app = _run(counties=["Alba", "Harghita"])
    assert not app.exception
    assert app.multiselect[0].options == ["Alba", "Harghita"]
    assert app.multiselect[0].value == ["Alba", "Harghita"]
    assert any("the selected counties" in caption for caption in _captions(app))


def test_the_year_filter_changes_the_charts():
    app = _run(years=(2020, 2021))
    assert not app.exception
    assert not any("incomplete" in caption for caption in _captions(app))


def test_choosing_other_counties_changes_only_the_trend_chart():
    app = _run()
    app.multiselect[0].set_value(["Alba"]).run()
    assert not app.exception
    assert len(app.get("plotly_chart")) == 5
    assert any("Alba +10.00." in caption for caption in _captions(app))


def test_an_empty_trend_selection_asks_for_a_county():
    app = _run()
    app.multiselect[0].set_value([]).run()
    assert not app.exception
    assert [info.value for info in app.info] == ["Select at least one county to display its temperature trend."]


def test_only_a_partial_year_keeps_the_heatmap_and_pattern_but_drops_the_yearly_charts():
    app = _run(years=(2023, 2023))
    assert not app.exception
    assert len(app.get("plotly_chart")) == 2
    assert "complete year" in app.info[0].value and "2023 (9 of 12 months)" in app.info[0].value
    assert not app.multiselect


def test_each_empty_state_has_its_own_message():
    assert "Run the batch pipeline" in _run(pd.DataFrame(columns=list(page.REQUIRED_COLUMNS))).info[0].value
    assert "match the selected counties and year range" in _run(counties=["Nowhere"]).info[0].value
    broken = _monthly().drop(columns=["avg_temperature"])
    assert "avg_temperature" in _run(broken).error[0].value
