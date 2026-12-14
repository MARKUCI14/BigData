"""Tests for the Correlation Analysis page: statistics, chart data, filters and empty states."""

from __future__ import annotations

import math

import numpy as np
import pandas as pd
import pytest
from scipy.stats import pearsonr
from streamlit.testing.v1 import AppTest

from src.dashboard.pages import correlation_analysis as page


def _monthly(with_anomaly: bool = True) -> pd.DataFrame:
    frame = pd.DataFrame(
        [("Alba", 2020, 4, 0, 5.0), ("Alba", 2021, 4, 2, 6.0),
         ("Alba", 2020, 7, 0, 20.0), ("Alba", 2021, 7, 2, 21.0)],
        columns=["county", "year", "month", "observation_count", "avg_temperature"],
    )
    if with_anomaly:
        frame["temperature_anomaly"] = [-0.5, 0.5, -0.5, 0.5]
    return frame


def _dataset() -> pd.DataFrame:
    """Three counties over three years. Cluj and Alba have sightings in May-June, Tulcea has none."""
    rows = []
    for county, offset, peak in (("Alba", 0.0, 2), ("Cluj", 1.0, 3), ("Tulcea", 2.0, 0)):
        for year in (2020, 2021, 2022):
            for month in range(1, 13):
                temperature = month * 2.0 + offset + (year - 2021) * 0.4
                count = peak if month in (5, 6) and year in (2021, 2022) else 0
                rows.append((county, year, month, count, temperature))
    return pd.DataFrame(rows, columns=["county", "year", "month", "observation_count", "avg_temperature"])


def _pairs(**options) -> pd.DataFrame:
    return page.prepare_pairs(_dataset(), **options)


# --- anomaly (as before) -----------------------------------------------------------------------


def test_anomaly_is_derived_from_the_full_table_when_missing():
    derived = page.with_temperature_anomaly(_monthly(with_anomaly=False))
    assert derived["temperature_anomaly"].tolist() == [-0.5, 0.5, -0.5, 0.5]


def test_stored_anomaly_is_used_unchanged():
    monthly = _monthly()
    monthly["temperature_anomaly"] = [1.0, 2.0, 3.0, 4.0]
    assert page.with_temperature_anomaly(monthly)["temperature_anomaly"].tolist() == [1.0, 2.0, 3.0, 4.0]


def test_the_anomaly_baseline_covers_years_outside_the_filter():
    frame = _pairs(years=(2021, 2021))
    alba_may = frame[(frame["county"] == "Alba") & (frame["month"] == 5)].iloc[0]
    assert alba_may["temperature_anomaly"] == pytest.approx(0.0)  # 2021 is the middle year of 2020-2022


# --- preparation --------------------------------------------------------------------------------


def test_pairs_are_filtered_by_year_and_county_and_labelled_by_month():
    frame = _pairs(years=(2021, 2022), counties=["Alba", "Cluj"])
    assert set(frame["year"]) == {2021, 2022} and set(frame["county"]) == {"Alba", "Cluj"}
    assert frame[frame["month"] == 5]["Month"].iloc[0] == "May"


def test_invalid_rows_are_dropped():
    raw = _dataset().head(3).copy()
    raw.loc[0, "avg_temperature"] = None
    raw.loc[1, "month"] = 13
    frame = page.prepare_pairs(raw)
    assert len(frame) == 1
    assert page.prepare_pairs(pd.DataFrame()).empty


def test_sightings_are_counted_in_county_months():
    assert page.sighting_months(_pairs()) == 8  # Alba and Cluj, May and June, 2021 and 2022


# --- statistics ---------------------------------------------------------------------------------


def test_pearson_stats_match_scipy_and_give_a_fisher_interval():
    frame = _pairs()
    stats = page.pearson_stats(frame, "avg_temperature")
    expected = pearsonr(frame["avg_temperature"], frame["observation_count"])
    assert stats["r"] == pytest.approx(expected.statistic)
    assert stats["p"] == pytest.approx(expected.pvalue)
    assert stats["n"] == len(frame)
    margin = 1.959964 / math.sqrt(len(frame) - 3)
    assert stats["low"] == pytest.approx(math.tanh(math.atanh(stats["r"]) - margin), abs=1e-5)
    assert stats["high"] == pytest.approx(math.tanh(math.atanh(stats["r"]) + margin), abs=1e-5)
    assert stats["low"] < stats["r"] < stats["high"]


def test_correlation_is_undefined_for_fewer_than_three_pairs_or_a_constant_variable():
    tiny = page.pearson_stats(_monthly().head(2), "avg_temperature")
    assert tiny["r"] is None and tiny["p"] is None and tiny["n"] == 2
    constant = _monthly().assign(observation_count=0)
    assert page.pearson_stats(constant, "avg_temperature")["r"] is None


def test_the_interval_needs_four_pairs_and_a_coefficient_below_one():
    three = page.pearson_stats(_monthly().head(3), "avg_temperature")
    assert three["r"] is not None and three["low"] is None
    perfect = page.pearson_stats(_monthly(), "temperature_anomaly")
    assert perfect["r"] == pytest.approx(1.0) and perfect["low"] is None


@pytest.mark.parametrize("value, label", [(0.0, "Negligible"), (-0.099, "Negligible"), (0.1, "Weak"),
                                          (-0.29, "Weak"), (0.3, "Moderate"), (0.49, "Moderate"),
                                          (-0.5, "Strong"), (1.0, "Strong"), (None, "Undefined"),
                                          (float("nan"), "Undefined")])
def test_the_strength_label_follows_the_absolute_value(value, label):
    assert page.strength_label(value) == label


def test_correlation_row_reports_raw_and_seasonally_adjusted_coefficients():
    row = page.correlation_row("Overall", _monthly())
    assert row["Pearson r (anomaly)"] == pytest.approx(1.0)
    assert row["Pearson r (mean temperature)"] == pytest.approx(2 / math.sqrt(226 * 4))
    assert row["Sample size"] == 4
    assert row["Months with sightings"] == 2
    assert row["Strength (mean temperature)"] == "Negligible"  # r = 0.067
    assert row["Strength (anomaly)"] == "Strong"
    assert row["Note"] == "Very few sightings (2 county-months)"


def test_row_notes_explain_undefined_groups():
    assert page.correlation_row("Tiny", _monthly().head(2))["Note"] == "Fewer than 3 pairs"
    silent = page.correlation_row("Tulcea", _pairs(counties=["Tulcea"]))
    assert silent["Note"] == "No sightings"
    assert math.isnan(silent["Pearson r (mean temperature)"]) and silent["95% CI (mean temperature)"] == ""
    assert silent["Strength (anomaly)"] == "Undefined"


def test_the_note_uses_the_singular_for_one_county_month():
    one = _pairs(counties=["Alba"]).assign(observation_count=0)
    one.loc[16, "observation_count"] = 2  # May 2021
    assert page.correlation_row("Alba", one)["Note"] == "Very few sightings (1 county-month)"
    overall, sightings = _overall(one)
    assert "Only 1 county-month contains a sighting" in " ".join(page.interpretation(overall, sightings))


def test_a_group_with_enough_sightings_has_no_note():
    rows = []
    for month in range(1, 13):
        rows.append(("Alba", 2020, month, 1 if month % 2 else 0, month * 1.0))
        rows.append(("Alba", 2021, month, 2 if month % 3 == 0 else 0, month * 1.0 + 0.5))
    frame = page.prepare_pairs(pd.DataFrame(rows, columns=["county", "year", "month", "observation_count",
                                                          "avg_temperature"]))
    assert page.sighting_months(frame) >= page.FEW_SIGHTING_MONTHS
    assert page.correlation_row("Alba", frame)["Note"] == ""


def test_the_table_lists_overall_then_counties_then_years():
    table = page.correlation_table(_pairs())
    assert table["Group"].tolist() == ["Overall", "County: Alba", "County: Cluj", "County: Tulcea",
                                       "Year: 2020", "Year: 2021", "Year: 2022"]
    assert list(table.columns) == page.TABLE_COLUMNS
    assert table.loc[0, "Sample size"] == 108


def test_groups_without_a_coefficient_can_be_hidden():
    table = page.correlation_table(_pairs())
    shown = page.with_coefficient(table)
    assert "County: Tulcea" not in shown["Group"].tolist()
    assert "Year: 2020" not in shown["Group"].tolist()  # no sightings in 2020
    assert {"Overall", "County: Alba", "Year: 2021"} <= set(shown["Group"])


# --- interpretation -----------------------------------------------------------------------------


def _overall(frame: pd.DataFrame) -> tuple[pd.Series, int]:
    return page.correlation_table(frame).iloc[0], int(frame["observation_count"].sum())


def test_the_interpretation_quotes_the_numbers_and_the_caveats():
    overall, sightings = _overall(_pairs())
    text = " ".join(page.interpretation(overall, sightings))
    assert "108 county-month pairs" in text and "20 reported sightings in 8 of those pairs" in text
    assert f"r = {overall['Pearson r (mean temperature)']:.3f}" in text and "95% CI" in text
    assert "not evidence that temperature causes" in text and "observer effort" in text
    assert "Only 8 county-months contain a sighting" in text


def test_a_tiny_coefficient_with_a_small_p_value_is_called_negligible():
    rng = np.random.default_rng(1)
    n = 20000
    temperature = rng.normal(10, 5, n)
    counts = (rng.random(n) < 0.2 + 0.006 * (temperature - 10)).astype(int)
    frame = pd.DataFrame({"county": "A", "year": 2020, "month": 1 + np.arange(n) % 12,
                          "avg_temperature": temperature, "observation_count": counts,
                          "temperature_anomaly": rng.normal(0, 1, n)})
    overall, sightings = _overall(page.prepare_pairs(frame))
    assert overall["p-value (mean temperature)"] < 0.05 and abs(overall["Pearson r (mean temperature)"]) < 0.1
    assert any("only because the sample is large" in line for line in page.interpretation(overall, sightings))


def test_the_interpretation_says_when_correlation_is_undefined():
    overall, sightings = _overall(_pairs(counties=["Tulcea"]))
    assert page.interpretation(overall, sightings) == [
        "There are too few paired values, or one variable is constant, so Pearson correlation is undefined."]


# --- chart data ---------------------------------------------------------------------------------


def test_the_scatter_draws_zero_pairs_only_when_asked():
    frame = _pairs()
    assert len(page.scatter_frame(frame, include_zero=False)) == 8
    assert len(page.scatter_frame(frame, include_zero=True)) == 108
    plain = page.scatter_figure(frame, "avg_temperature", "Monthly mean temperature", False, False)
    assert sum(len(trace.x) for trace in plain.data) == 8
    with_zero = page.scatter_figure(frame, "avg_temperature", "Monthly mean temperature", True, True)
    assert "No sightings" in [trace.name for trace in with_zero.data]
    assert with_zero.data[-1].name == "Overall linear trend"


def test_the_trend_line_is_fitted_to_all_pairs_not_only_the_drawn_ones():
    frame = _pairs()
    figure = page.scatter_figure(frame, "avg_temperature", "Monthly mean temperature", False, True)
    slope = np.polyfit(frame["avg_temperature"], frame["observation_count"], 1)[0]
    line = figure.data[-1]
    assert (line.y[-1] - line.y[0]) / (line.x[-1] - line.x[0]) == pytest.approx(slope)


def test_the_seasonal_overlay_has_twelve_months_and_means():
    seasonal = page.seasonal_overlay_data(_pairs())
    assert seasonal["Month"].tolist() == page.MONTH_NAMES
    may = seasonal[seasonal["Month"] == "May"].iloc[0]
    assert may["average_observations"] == pytest.approx(10 / 9)  # 10 sightings over 3 counties x 3 years
    assert may["average_temperature"] == pytest.approx(10.0 + 1.0 + 0.0)  # mean of the county offsets 0, 1, 2 at 5 * 2 °C


def test_the_top_counties_have_the_most_sightings_with_alphabetical_ties():
    frame = _pairs()
    assert page.top_counties(frame) == ["Cluj", "Alba", "Tulcea"]
    assert page.top_counties(frame, limit=2) == ["Cluj", "Alba"]
    tied = _pairs(counties=["Tulcea", "Alba"]).assign(observation_count=0)
    assert page.top_counties(tied) == ["Alba", "Tulcea"]


def test_the_comparison_has_a_panel_per_county_with_shared_scales():
    frame = _pairs()
    figure = page.comparison_figure(page.county_seasonal_data(frame, ["Alba", "Cluj"]))
    assert [annotation.text for annotation in figure.layout.annotations] == ["Alba", "Cluj"]
    bars = [trace for trace in figure.data if trace.type == "bar"]
    assert len(bars) == 2 and list(bars[0].x) == page.MONTH_NAMES
    assert figure.layout.yaxis.range == figure.layout.yaxis3.range  # the observation axes of both panels
    assert "°C" in figure.layout.yaxis4.title.text
    # shared scales are labelled once: observations on the first panel, temperature on the last
    assert [figure.layout.yaxis.showticklabels, figure.layout.yaxis3.showticklabels] == [True, False]
    assert [figure.layout.yaxis2.showticklabels, figure.layout.yaxis4.showticklabels] == [False, True]


# --- the rendered page --------------------------------------------------------------------------


def _render_page(records, filters):
    import pandas as pd

    from src.dashboard.pages.correlation_analysis import render

    class FakeClient:
        def get_monthly_stats(self):
            return pd.DataFrame(records)

    render(FakeClient(), filters)


def _run(rows: pd.DataFrame | None = None, **filters):
    records = (_dataset() if rows is None else rows).to_dict("records")
    options = {"years": (2000, 2026), "counties": [], **filters}
    return AppTest.from_function(_render_page, args=(records, options), default_timeout=60).run()


def _captions(app) -> list[str]:
    return [caption.value for caption in app.caption]


def _specs(app) -> list[str]:
    return [chart.proto.spec for chart in app.get("plotly_chart")]


def test_the_page_shows_cards_charts_table_and_interpretation_without_errors():
    app = _run()
    assert not app.exception and not app.error
    assert [(metric.label, metric.value) for metric in app.metric] == [
        ("Reported sightings in selection", "20"), ("County-months with a sighting", "8"),
        ("County-month pairs", "108")]
    assert len(app.get("plotly_chart")) == 3
    assert "20 reported sightings in 8 of those pairs" in app.info[0].value
    assert app.radio(key="correlation_temperature_measure").value.startswith("Temperature anomaly")
    assert any("not drawn" in caption and "100 county-months" in caption for caption in _captions(app))
    assert app.dataframe[0].value["Group"].tolist() == ["Overall", "County: Alba", "County: Cluj",
                                                         "Year: 2021", "Year: 2022"]


def test_groups_without_a_coefficient_are_hidden_until_requested():
    app = _run()
    hidden = app.dataframe[0].value["Group"].tolist()
    assert "County: Tulcea" not in hidden and "Overall" in hidden
    app.checkbox(key="correlation_show_undefined").check().run()
    assert "County: Tulcea" in app.dataframe[0].value["Group"].tolist()
    assert any("Showing 7 of 7 groups" in caption for caption in _captions(app))


def test_the_zero_checkbox_adds_the_no_sighting_points():
    app = _run()
    assert "No sightings" not in _specs(app)[0]
    app.checkbox(key="correlation_draw_zero").check().run()
    assert not app.exception
    assert "No sightings" in _specs(app)[0]
    assert any("faint grey" in caption for caption in _captions(app))


def test_the_trend_line_checkbox_and_measure_radio_work():
    app = _run()
    app.checkbox(key="correlation_trend").check().run()
    assert "Overall linear trend" in _specs(app)[0]
    app.radio(key="correlation_temperature_measure").set_value("Monthly mean temperature").run()
    assert not app.exception
    assert "Monthly mean temperature vs. Observation Count" in _specs(app)[0]


def test_the_comparison_defaults_to_the_counties_with_most_sightings_and_needs_two():
    app = _run()
    assert app.multiselect[0].value == ["Cluj", "Alba", "Tulcea"]
    app.multiselect[0].set_value(["Alba"]).run()
    assert not app.exception
    assert any("Select 2 or 3 counties" in info.value for info in app.info)
    assert len(app.get("plotly_chart")) == 2
    app.multiselect[0].set_value(["Alba", "Cluj"]).run()
    assert len(app.get("plotly_chart")) == 3
    assert len(app.dataframe) == 2  # coefficient summary and the comparison statistics


def test_a_single_county_selection_cannot_be_compared():
    app = _run(counties=["Alba"])
    assert not app.exception
    assert not app.multiselect
    assert any("at least two counties" in info.value for info in app.info)


def test_the_filters_change_the_figures():
    app = _run(counties=["Alba", "Cluj"], years=(2021, 2022))
    assert [metric.value for metric in app.metric] == ["20", "8", "48"]
    assert not app.exception


def test_a_selection_without_sightings_asks_to_draw_the_zeros_and_explains_the_undefined_correlation():
    app = _run(counties=["Tulcea"])
    assert not app.exception
    assert any("No county-month in the selection has a sighting" in info.value for info in app.info)
    assert any("undefined" in info.value for info in app.info)


def test_the_limitations_expander_covers_the_required_caveats():
    app = _run()
    text = app.expander[0].markdown[0].value
    for phrase in ("does not measure population size", "Observer effort", "does not establish causation",
                   "confidence interval", "multiple comparisons"):
        assert phrase in text


def test_each_empty_state_has_its_own_message():
    assert "Run the batch pipeline" in _run(pd.DataFrame(columns=list(page.REQUIRED_COLUMNS))).info[0].value
    assert "No paired temperature" in _run(counties=["Nowhere"]).info[0].value
    assert "observation_count" in _run(_dataset().drop(columns=["observation_count"])).error[0].value
