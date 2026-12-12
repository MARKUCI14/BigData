"""Tests for the Historical Analysis page: data preparation, filters, empty states and the table."""

from __future__ import annotations

import pandas as pd
import pytest
from streamlit.testing.v1 import AppTest

from src.dashboard.pages import historical_analysis as page


def _rows() -> pd.DataFrame:
    """Six historical sightings and one live stream event."""
    records = [
        (1001, "Alba", "2019-05-10", 46.0, 23.5, 2019, 5, "batch"),
        (1002, "Alba", "2019-06-02", 46.1, 23.6, 2019, 6, "batch"),
        (1003, "Cluj", "2021-06-05", 46.8, 23.6, 2021, 6, "batch"),
        (1004, "Cluj", "2021-06-20", 46.9, 23.7, 2021, 6, "batch"),
        (1005, "Cluj", "2021-07-01", 46.7, 23.5, 2021, 7, "batch"),
        (1006, "Brașov", "2021-05-30", None, None, 2021, 5, "batch"),
        (1007, "Brașov", "2022-12-10", 45.6, 25.6, 2022, 12, "stream"),
    ]
    frame = pd.DataFrame(records, columns=["observation_id", "county", "observed_on", "latitude", "longitude",
                                           "year", "month", "source"])
    frame["observed_on"] = pd.to_datetime(frame["observed_on"])
    return frame


def _prepared(**options) -> pd.DataFrame:
    return page.prepare_observations(_rows(), **options)


# --- data preparation ------------------------------------------------------------------------


def test_live_stream_events_are_left_out_unless_requested():
    assert len(_prepared()) == 6
    assert "stream" not in _prepared()["source"].tolist()
    assert len(_prepared(include_stream=True)) == 7


def test_counties_and_years_narrow_the_observations():
    assert set(_prepared(counties=["Cluj"])["county"]) == {"Cluj"}
    assert _prepared(years=(2021, 2021))["observation_id"].tolist() == [1003, 1004, 1005, 1006]
    assert _prepared(years=(2019, 2021), counties=["Alba", "Cluj"], include_stream=True).shape[0] == 5


def test_rows_without_a_county_are_dropped_and_year_and_month_come_from_the_date_when_missing():
    rows = _rows().drop(columns=["year", "month"])
    rows.loc[0, "county"] = None

    prepared = page.prepare_observations(rows)

    assert 1001 not in prepared["observation_id"].tolist()
    assert prepared.set_index("observation_id").loc[1002, ["year", "month"]].tolist() == [2019, 6]


def test_an_empty_frame_stays_empty():
    assert page.prepare_observations(pd.DataFrame()).empty


# --- summary figures -------------------------------------------------------------------------


def test_the_kpi_values():
    values = page.summary(_prepared())

    assert values == {"total": "6", "counties": "3", "date_range": "2019-05-10 – 2021-07-01",
                      "most_active": "Cluj"}


def test_the_most_active_county_breaks_ties_alphabetically():
    rows = _prepared()
    rows = rows[rows["observation_id"].isin([1001, 1002, 1003, 1004])]  # Alba 2, Cluj 2

    assert page.summary(rows)["most_active"] == "Alba"


def test_the_date_range_is_unavailable_without_dates():
    rows = _prepared()
    rows["observed_on"] = pd.NaT

    assert page.summary(rows)["date_range"] == "Unavailable"


def test_the_county_ranking_is_ordered_from_most_to_fewest():
    ranking = page.county_ranking(_prepared())

    assert ranking.to_dict("records") == [
        {"county": "Cluj", "Observations": 3}, {"county": "Alba", "Observations": 2},
        {"county": "Brașov", "Observations": 1}]


# --- yearly and monthly counts ---------------------------------------------------------------


def test_every_year_of_the_range_is_listed_and_years_without_records_are_zero():
    yearly = page.yearly_counts(_prepared(), (2018, 2022))

    assert yearly.to_dict("records") == [
        {"year": 2018, "Observations": 0}, {"year": 2019, "Observations": 2},
        {"year": 2020, "Observations": 0}, {"year": 2021, "Observations": 4},
        {"year": 2022, "Observations": 0}]


def test_all_twelve_months_are_listed_and_the_peak_season_covers_months_with_half_the_peak():
    monthly = page.monthly_counts(_prepared())  # May 2, June 3, July 1

    assert monthly["Month"].tolist() == page.MONTH_NAMES
    assert monthly.loc[monthly["month"].isin([5, 6, 7]), "Observations"].tolist() == [2, 3, 1]
    assert monthly.loc[monthly["In peak season"], "month"].tolist() == [5, 6]


def test_tied_peak_months_are_all_in_the_season():
    rows = _prepared()
    rows = rows[rows["observation_id"].isin([1001, 1002])]  # one in May, one in June

    assert page.monthly_counts(rows).loc[lambda m: m["In peak season"], "month"].tolist() == [5, 6]


def test_no_month_is_in_the_season_when_there_are_no_observations():
    monthly = page.monthly_counts(_prepared().iloc[0:0])

    assert not monthly["In peak season"].any()
    assert page.peak_season(monthly) is None


def test_peak_season_describes_its_months_and_share():
    season = page.peak_season(page.monthly_counts(_prepared()))

    assert season["months"] == [5, 6]
    assert season["label"] == "May–Jun"
    assert season["share"] == pytest.approx(5 / 6)


@pytest.mark.parametrize(("months", "label"), [
    ([5], "May"), ([5, 6], "May–Jun"), ([4, 5, 6, 9], "Apr–Jun, Sep"), ([12, 1], "Jan, Dec"), ([7, 5, 6], "May–Jul"),
])
def test_month_spans_are_described_as_runs(months, label):
    assert page.month_span_label(months) == label


# --- map and table ---------------------------------------------------------------------------


def test_only_observations_with_numeric_coordinates_are_located():
    rows = _prepared()
    rows["latitude"] = rows["latitude"].astype(object)
    rows.loc[rows["observation_id"] == 1001, "latitude"] = "unknown"

    assert page.located_observations(rows)["observation_id"].tolist() == [1002, 1003, 1004, 1005]


def test_the_table_is_readable_and_newest_first():
    table = page.table_frame(_prepared(include_stream=True))

    assert table.columns.tolist() == page.TABLE_COLUMNS
    assert table["ID"].tolist() == ["1007", "1005", "1004", "1003", "1006", "1002", "1001"]
    assert table.iloc[0].to_dict() == {"ID": "1007", "Date": pd.Timestamp("2022-12-10").date(),
                                       "County": "Brașov", "Latitude": 45.6, "Longitude": 25.6, "Source": "stream"}


def test_the_table_can_be_limited_to_months_and_to_an_id_fragment():
    rows = _prepared()

    assert page.table_frame(rows, months=["Jun"])["ID"].tolist() == ["1004", "1003", "1002"]
    assert page.table_frame(rows, months=["May", "Jul"])["ID"].tolist() == ["1005", "1006", "1001"]
    assert page.table_frame(rows, id_search="1003")["ID"].tolist() == ["1003"]
    assert page.table_frame(rows, months=["Jun"], id_search=" 1004 ")["ID"].tolist() == ["1004"]
    assert page.table_frame(rows, id_search="999").empty


# --- the rendered page -----------------------------------------------------------------------


def _render_page(records, filters):
    import pandas as pd

    from src.dashboard.pages.historical_analysis import render

    class FakeClient:
        def get_observations(self, county=None, year_range=None):
            frame = pd.DataFrame(records)
            if year_range is not None and not frame.empty:
                frame = frame[frame["year"].between(*year_range)]
            return frame

    render(FakeClient(), filters)


def _run(rows: pd.DataFrame | None = None, **filters):
    records = (_rows() if rows is None else rows).to_dict("records")
    options = {"years": (2000, 2026), "counties": [], **filters}
    return AppTest.from_function(_render_page, args=(records, options), default_timeout=60).run()


def _metrics(app) -> dict[str, str]:
    return {metric.label: metric.value for metric in app.metric}


def test_the_page_shows_the_four_cards_and_captions_without_errors():
    app = _run()

    assert not app.exception
    assert _metrics(app) == {
        "Total observations": "6", "Counties with observations": "3",
        "Observation date range": "2019-05-10 – 2021-07-01", "Most active county": "Cluj"}
    captions = " ".join(caption.value for caption in app.caption)
    assert "May–Jun, 83% of sightings" in captions
    assert "0 has no record in the supplied data" in captions
    assert len(app.get("plotly_chart")) == 4  # trend, months, counties, map


def test_the_live_stream_checkbox_adds_the_stream_events():
    app = _run()
    assert app.checkbox(key="historical_include_stream").value is False

    app.checkbox(key="historical_include_stream").set_value(True).run()

    assert not app.exception
    assert _metrics(app)["Total observations"] == "7"
    assert _metrics(app)["Observation date range"] == "2019-05-10 – 2022-12-10"


def test_the_sidebar_county_and_year_filters_change_the_figures():
    cluj = _metrics(_run(counties=["Cluj"]))
    assert (cluj["Total observations"], cluj["Counties with observations"], cluj["Most active county"]) == (
        "3", "1", "Cluj")

    year = _metrics(_run(years=(2019, 2019)))
    assert (year["Total observations"], year["Counties with observations"]) == ("2", "1")


def test_each_empty_state_has_its_own_message():
    nothing_in_years = _run(years=(2000, 2005))
    assert [info.value for info in nothing_in_years.info] == [
        "No observations are available for the selected year range."]

    other_county = _run(counties=["Tulcea"])
    assert [info.value for info in other_county.info] == [
        "No observations match the selected counties and year range."]

    county_with_only_stream_events = _run(counties=["Brașov"], years=(2022, 2022))
    assert "Only live stream events" in county_with_only_stream_events.info[0].value

    stream_only = _run(_rows().query("source == 'stream'"))
    assert "Only live stream events" in stream_only.info[0].value
    assert not stream_only.metric
    stream_only.checkbox(key="historical_include_stream").set_value(True).run()
    assert _metrics(stream_only)["Total observations"] == "1"


def test_observations_without_coordinates_are_missing_from_the_map_only():
    rows = _rows()
    rows["latitude"] = None
    app = _run(rows)

    assert not app.exception
    assert _metrics(app)["Total observations"] == "6"
    assert "No valid coordinates are available to display on the map." in [info.value for info in app.info]
    assert len(app.get("plotly_chart")) == 3


def test_the_table_filters_follow_the_month_and_id_inputs():
    app = _run()
    assert len(app.dataframe[0].value) == 6
    assert "Showing 6 of 6 observations" in " ".join(caption.value for caption in app.caption)

    app.multiselect(key="historical_table_months").set_value(["Jun"]).run()
    assert app.dataframe[0].value["ID"].tolist() == ["1004", "1003", "1002"]

    app.text_input(key="historical_table_id").set_value("1003").run()
    assert app.dataframe[0].value["ID"].tolist() == ["1003"]
    assert "Showing 1 of 6 observations" in " ".join(caption.value for caption in app.caption)
