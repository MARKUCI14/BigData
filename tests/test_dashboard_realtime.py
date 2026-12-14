"""Tests for the Real-Time Monitoring page: status, KPIs, feed, map, filters and failure states."""

from __future__ import annotations

from datetime import datetime, timedelta, timezone

import pandas as pd
import pytest
from streamlit.testing.v1 import AppTest

from src.dashboard.pages import realtime_monitoring as page

NOW = datetime(2026, 12, 13, 12, 0, 0, tzinfo=timezone.utc)


def _county(name: str, total: int, updated_ago: timedelta | None, windows: list[tuple[timedelta, int]] = ()):
    """A realtime_statistics document; each window is (age of its start, observations)."""
    return {
        "county": name,
        "total_observations": total,
        "last_updated": NOW - updated_ago if updated_ago is not None else None,
        "window_counts": [{"window_start": NOW - age, "observations": count} for age, count in windows],
    }


def _events(count: int, county: str = "Cluj", newest_ago: timedelta = timedelta(seconds=30)) -> pd.DataFrame:
    """Streamed observations, id 1000 + n, one minute apart; the newest first has the highest id."""
    columns = ["observation_id", "county", "latitude", "longitude", "timestamp", "realtime_counted"]
    rows = [{"observation_id": 1000 + n, "county": county, "latitude": 46.7 + n / 100, "longitude": 23.6,
             "timestamp": NOW - newest_ago - timedelta(minutes=count - 1 - n), "realtime_counted": True}
            for n in range(count)]
    return pd.DataFrame(rows, columns=columns)


# --- helpers ------------------------------------------------------------------------------------


@pytest.mark.parametrize("delta, text", [
    (timedelta(seconds=12), "12 s"), (timedelta(seconds=59), "59 s"), (timedelta(seconds=60), "1 min"),
    (timedelta(minutes=59, seconds=59), "59 min"), (timedelta(hours=2), "2 h"),
    (timedelta(hours=2, minutes=5), "2 h 5 min"), (timedelta(days=1), "1 day"), (timedelta(days=3, hours=4), "3 days"),
    (timedelta(seconds=-5), "0 s")])
def test_ages_are_short_and_never_negative(delta, text):
    assert page.format_age(delta) == text


def test_mongodb_dates_are_read_as_utc():
    assert page.to_utc(datetime(2026, 12, 13, 12)) == NOW
    assert page.to_utc(NOW.astimezone(timezone(timedelta(hours=2)))) == NOW
    assert page.to_utc(pd.Timestamp("2026-12-13 12:00", tz="UTC")) == NOW
    assert page.to_utc("2026-12-13") is None and page.to_utc(None) is None


def test_only_a_list_of_documents_counts_as_statistics():
    assert page.as_statistics(None) == []
    assert page.as_statistics({"county": "Cluj"}) == []
    assert page.as_statistics([{"county": "Cluj"}, "junk"]) == [{"county": "Cluj"}]


# --- status, totals and the last hour ----------------------------------------------------------------


def test_the_stream_is_active_when_any_county_was_updated_within_five_minutes():
    stats = [_county("Alba", 3, timedelta(hours=2)), _county("Cluj", 5, timedelta(minutes=4, seconds=59))]
    status = page.stream_status(stats, NOW)
    assert status["active"] and status["last_update"] == NOW - timedelta(minutes=4, seconds=59)
    assert page.stream_status([_county("Alba", 3, timedelta(minutes=5))], NOW)["active"]  # exactly five minutes
    assert not page.stream_status([_county("Alba", 3, timedelta(minutes=5, seconds=1))], NOW)["active"]


def test_the_status_covers_missing_and_future_updates():
    assert page.stream_status([], NOW) == {"has_data": False, "active": False, "last_update": None, "age": None}
    assert page.stream_status([_county("Alba", 1, None)], NOW)["last_update"] is None
    future = page.stream_status([_county("Alba", 1, -timedelta(seconds=30))], NOW)
    assert future["active"] and future["age"] == timedelta(0)


def test_status_lines_describe_the_three_states():
    stale = page.stream_status([_county("Alba", 1, timedelta(minutes=10))], NOW)
    assert page.status_lines(stale) == (
        "error", "🔴 Streaming pipeline inactive: no new events for 10 min; showing the last known data")
    fresh = page.stream_status([_county("Alba", 1, timedelta(seconds=12))], NOW)
    assert page.status_lines(fresh) == ("success", "🟢 Streaming pipeline active (last update 12 s ago)")
    assert page.status_lines(page.stream_status([], NOW))[1].endswith("(no county has been updated yet)")


def test_totals_ignore_missing_values_and_follow_the_county_selection():
    stats = [_county("Alba", 3, None), {"county": "Cluj"}, _county("Ilfov", 4, None)]
    assert page.total_received(stats) == 7
    assert page.total_received(page.select_counties(stats, ["Ilfov", "Alba"])) == 7
    assert page.select_counties(stats, []) == stats
    assert [item["county"] for item in page.select_counties(stats, ["Cluj"])] == ["Cluj"]


def test_the_last_hour_comes_from_the_minute_windows():
    stats = [
        _county("Alba", 9, timedelta(minutes=1), [(timedelta(minutes=90), 4), (timedelta(minutes=30), 2),
                                                  (timedelta(minutes=2), 1)]),
        _county("Cluj", 5, timedelta(minutes=1), [(timedelta(minutes=10), 3)]),
        _county("Ilfov", 6, timedelta(minutes=1), [(timedelta(minutes=70), 6)]),  # an hour ago: not active
        _county("Tulcea", 1, timedelta(minutes=1)),                                # no windows stored
    ]
    assert page.last_hour(stats, NOW) == (6, 2)


def test_a_window_counts_while_it_still_overlaps_the_hour():
    edge = [_county("Alba", 1, None, [(timedelta(minutes=60), 1), (timedelta(minutes=61), 10)])]
    assert page.last_hour(edge, NOW) == (1, 1)  # starts exactly an hour ago and ends 59 minutes ago


def test_county_totals_are_ordered_for_a_horizontal_bar_chart():
    totals = page.county_totals([_county("Alba", 3, None), _county("Cluj", 9, None), _county("Ilfov", 5, None)])
    assert totals["county"].tolist() == ["Alba", "Ilfov", "Cluj"]  # the largest ends up on top
    assert page.county_totals([]).empty


# --- feed and map ----------------------------------------------------------------------------------


def test_the_feed_is_newest_first_limited_to_twenty_and_numeric():
    feed = _events(25)
    feed["latitude"] = feed["latitude"].astype(str)
    prepared = page.prepare_feed(feed)
    assert len(prepared) == 20
    assert prepared["observation_id"].iloc[0] == 1024 and prepared["observation_id"].iloc[-1] == 1005
    assert prepared["latitude"].dtype.kind == "f"
    assert str(prepared["timestamp"].dt.tz) == "UTC"
    assert page.prepare_feed(pd.DataFrame()).empty


def test_events_with_the_same_timestamp_are_ordered_by_id():
    feed = _events(3).assign(timestamp=NOW)
    assert page.prepare_feed(feed)["observation_id"].tolist() == [1002, 1001, 1000]


def test_the_latest_event_is_the_newest_timestamp_or_none():
    assert page.latest_event(page.prepare_feed(_events(3))) == NOW - timedelta(seconds=30)
    assert page.latest_event(page.prepare_feed(pd.DataFrame())) is None
    assert page.latest_event(page.prepare_feed(_events(2).assign(timestamp=None))) is None


def test_the_feed_table_has_the_requested_columns_in_order():
    feed = _events(2)
    feed.loc[0, "latitude"] = None
    table = page.feed_table(page.prepare_feed(feed))
    assert table.columns.tolist() == ["Timestamp", "County", "Coordinates", "Observation ID"]
    assert table.iloc[0].tolist() == ["2026-12-13 11:59:30 UTC", "Cluj", "46.71000, 23.60000", 1001]
    assert table.iloc[1]["Coordinates"] == ""  # no coordinates, so the cell is empty


def test_only_ids_missing_from_the_previous_refresh_are_new():
    feed = _events(3)
    assert page.new_ids(feed, None) == set()  # the first refresh highlights nothing
    assert page.new_ids(feed, [1000, 1001]) == {1002}
    assert page.new_ids(feed, [1000, 1001, 1002]) == set()
    assert page.new_ids(pd.DataFrame(), [1]) == set()


def test_the_map_keeps_located_events_and_labels_the_new_ones():
    feed = page.prepare_feed(_events(3))
    feed.loc[feed["observation_id"] == 1000, "latitude"] = float("nan")
    located = page.map_frame(feed, {1002})
    assert sorted(located["observation_id"]) == [1001, 1002]
    assert located.set_index("observation_id")["Arrival"].to_dict() == {1002: page.NEW_LABEL, 1001: page.EARLIER_LABEL}


def test_new_points_are_larger_and_orange_and_the_view_is_kept():
    located = page.map_frame(page.prepare_feed(_events(3)), {1002})
    figure = page.map_figure(located)
    assert figure.layout.uirevision == "realtime-map"
    colours = {trace.name: trace.marker.color for trace in figure.data}
    assert colours == {page.NEW_LABEL: "#e76f51", page.EARLIER_LABEL: "#457b9d"}
    sizes = {trace.name: max(trace.marker.size) for trace in figure.data}
    assert sizes[page.NEW_LABEL] > sizes[page.EARLIER_LABEL]


# --- the rendered page ----------------------------------------------------------------------------


def _render_page(statistics, events, filters, failure=None):
    import pandas as pd
    import streamlit as st

    from src.dashboard.pages.realtime_monitoring import render

    class FakeClient:
        def get_realtime_stats(self, county=None):
            if failure:
                raise RuntimeError(failure)
            return list(statistics)

        def get_latest_observations(self, limit=20, realtime_only=False, since=None, counties=None):
            frame = pd.concat([events, st.session_state.get("extra_events", events.iloc[0:0])])
            if counties:
                frame = frame[frame["county"].isin(counties)]
            return frame.sort_values("timestamp", ascending=False).head(limit)

    render(FakeClient(), filters)


@pytest.fixture(autouse=True)
def _fixed_clock(monkeypatch):
    monkeypatch.setattr(page, "utc_now", lambda: NOW)


def _run(statistics=None, events=None, failure=None, **filters):
    if statistics is None:
        statistics = [_county("Alba", 4, timedelta(minutes=20), [(timedelta(minutes=30), 1)]),
                      _county("Cluj", 25, timedelta(seconds=40), [(timedelta(minutes=3), 20), (timedelta(minutes=50), 2)])]
    events = _events(25) if events is None else events
    options = {"years": (2000, 2026), "counties": [], **filters}
    return AppTest.from_function(_render_page, args=(statistics, events, options, failure), default_timeout=60).run()


def _metrics(app) -> dict[str, str]:
    return {metric.label: metric.value for metric in app.metric}


def test_an_active_stream_shows_kpis_chart_feed_and_map():
    app = _run()
    assert not app.exception and not app.error
    assert app.success[0].value == "Streaming pipeline active (last update 40 s ago)"  # the 🟢 becomes the alert icon
    assert _metrics(app) == {"Streaming observations": "29", "Received in the last hour": "23",
                             "Active counties (last hour)": "2",
                             "Latest processed event": "2026-12-13 11:59:30 UTC"}
    assert len(app.get("plotly_chart")) == 2 and len(app.dataframe) == 1
    assert app.dataframe[0].value.columns.tolist() == page.FEED_COLUMNS and len(app.dataframe[0].value) == 20
    assert any("30 s ago" in caption.value for caption in app.caption)
    assert app.sidebar.slider[0].value == 10 and app.sidebar.slider[0].min == 5 and app.sidebar.slider[0].max == 60


def test_a_stopped_pipeline_still_shows_the_last_known_data_with_a_red_indicator():
    stale = [_county("Cluj", 25, timedelta(minutes=12), [(timedelta(minutes=12), 5)])]
    app = _run(stale, events=_events(5, newest_ago=timedelta(minutes=12)))
    assert not app.exception
    assert app.error[0].value == "Streaming pipeline inactive: no new events for 12 min; showing the last known data"
    assert _metrics(app)["Streaming observations"] == "25" and len(app.dataframe) == 1


def test_without_any_streaming_data_the_page_says_so():
    app = _run([], events=_events(0))
    assert not app.exception
    assert app.error[0].value.endswith("(no county has been updated yet)")
    assert app.info[0].value == "No streaming data available. Start the Kafka producer and Spark streaming consumer."
    assert not app.metric and not app.get("plotly_chart")


def test_the_county_filter_drives_the_numbers_but_not_the_status():
    stats = [_county("Alba", 4, timedelta(hours=3), [(timedelta(hours=3), 1)]),
             _county("Cluj", 25, timedelta(seconds=40), [(timedelta(minutes=3), 20)])]
    app = _run(stats, events=pd.concat([_events(5, "Cluj"), _events(3, "Alba", timedelta(hours=3)).assign(
        observation_id=lambda frame: frame["observation_id"] + 500)]), counties=["Alba"])
    assert not app.exception
    assert app.success and not app.error  # Cluj is fresh, so the pipeline is running even though Alba is not
    assert _metrics(app)["Streaming observations"] == "4"
    assert _metrics(app)["Received in the last hour"] == "0"
    assert _metrics(app)["Active counties (last hour)"] == "0"
    assert len(app.dataframe[0].value) == 3 and set(app.dataframe[0].value["County"]) == {"Alba"}


def test_the_year_filter_does_not_hide_live_events():
    assert len(_run(years=(2000, 2001)).dataframe[0].value) == 20
    assert any("year filter does not" in caption.value for caption in _run().caption)


def test_a_county_without_streaming_data_gets_its_own_message():
    app = _run(counties=["Tulcea"])
    assert not app.exception
    assert any("No streaming observations match the selected counties" in info.value for info in app.info)
    assert app.success  # the pipeline itself is fine


def test_events_that_arrive_between_refreshes_are_highlighted_on_the_map():
    app = _run()
    assert any(" 0 new since the last refresh" in caption.value for caption in app.caption)
    extra = _events(2).assign(observation_id=[2000, 2001], timestamp=[NOW - timedelta(seconds=5),
                                                                         NOW - timedelta(seconds=2)])
    app.session_state["extra_events"] = extra
    app.run()
    assert not app.exception
    assert any(" 2 new since the last refresh" in caption.value for caption in app.caption)
    app.run()
    assert any(" 0 new since the last refresh" in caption.value for caption in app.caption)


def test_a_mongodb_failure_is_a_warning_not_an_exception():
    app = _run(failure="connection refused")
    assert not app.exception
    assert app.warning[0].value == "Could not refresh live data from MongoDB: connection refused"
    assert not app.metric
