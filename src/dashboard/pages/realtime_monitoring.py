"""Live monitoring for streaming observations and county aggregates.

The numbers come from ``realtime_statistics`` (one document per county, kept by the streaming job) and from
the newest streamed documents in ``observations``. The data preparation lives in small functions that take
the current time as an argument, so it can be tested without a browser or a clock.
"""

from __future__ import annotations

from datetime import datetime, timedelta, timezone
from typing import Any, Iterable

import pandas as pd
import plotly.express as px
import streamlit as st


ACTIVE_WINDOW = timedelta(hours=1)
STREAM_FRESHNESS = timedelta(minutes=5)
WINDOW_LENGTH = timedelta(minutes=1)
FEED_LIMIT = 20
REFRESH_RANGE = (5, 60)
DEFAULT_REFRESH_SECONDS = 10
NEW_LABEL, EARLIER_LABEL = "New since last refresh", "Earlier"
MAP_COLORS = {NEW_LABEL: "#e76f51", EARLIER_LABEL: "#457b9d"}
FEED_COLUMNS = ["Timestamp", "County", "Coordinates", "Observation ID"]
SEEN_KEY = "realtime_seen_ids"


def utc_now() -> datetime:
    """Return the current time in UTC; a separate function so tests can replace it."""
    return datetime.now(timezone.utc)


def to_utc(value: Any) -> datetime | None:
    """A timezone-aware UTC datetime, or None when the value is not a datetime (MongoDB returns naive UTC)."""
    if isinstance(value, pd.Timestamp):
        value = value.to_pydatetime()
    if not isinstance(value, datetime):
        return None
    return value.replace(tzinfo=timezone.utc) if value.tzinfo is None else value.astimezone(timezone.utc)


def format_age(delta: timedelta) -> str:
    """Short age such as ``12 s``, ``3 min``, ``2 h 5 min`` or ``3 days``."""
    seconds = max(0, int(delta.total_seconds()))
    if seconds < 60:
        return f"{seconds} s"
    minutes = seconds // 60
    if minutes < 60:
        return f"{minutes} min"
    hours, minutes = divmod(minutes, 60)
    if hours < 24:
        return f"{hours} h {minutes} min" if minutes else f"{hours} h"
    days = hours // 24
    return f"{days} day" + ("" if days == 1 else "s")


# --- statistics ------------------------------------------------------------------------------


def as_statistics(raw: Any) -> list[dict[str, Any]]:
    """The county documents as a list; MongoDB returns None or a single document when there is no list."""
    return [item for item in raw if isinstance(item, dict)] if isinstance(raw, list) else []


def select_counties(statistics: list[dict[str, Any]], counties: Iterable[str] = ()) -> list[dict[str, Any]]:
    """Keep only the statistics of the selected counties, or all of them when none is selected."""
    counties = list(counties)
    return [item for item in statistics if item.get("county") in counties] if counties else statistics


def total_received(statistics: list[dict[str, Any]]) -> int:
    """Sum the observations received over the given county statistics."""
    return sum(int(item.get("total_observations") or 0) for item in statistics)


def stream_status(statistics: list[dict[str, Any]], now: datetime) -> dict[str, Any]:
    """Whether any county was updated within the freshness window, whatever the county filter says."""
    updates = [updated for item in statistics if (updated := to_utc(item.get("last_updated"))) is not None]
    if not updates:
        return {"has_data": bool(statistics), "active": False, "last_update": None, "age": None}
    last_update = max(updates)
    age = max(timedelta(0), now - last_update)
    return {"has_data": True, "active": age <= STREAM_FRESHNESS, "last_update": last_update, "age": age}


def last_hour(statistics: list[dict[str, Any]], now: datetime) -> tuple[int, int]:
    """Events received in the last hour and the number of counties that received one.

    Each county keeps one-minute windows (``window_counts``); a window counts when it ends after the start of
    the hour, so the result is accurate to the minute.
    """
    since = now - ACTIVE_WINDOW
    total, active = 0, 0
    for item in statistics:
        county_total = 0
        for window in item.get("window_counts") or []:
            start = to_utc(window.get("window_start"))
            if start is not None and start + WINDOW_LENGTH > since:
                county_total += int(window.get("observations") or 0)
        total += county_total
        active += county_total > 0
    return total, active


def county_totals(statistics: list[dict[str, Any]]) -> pd.DataFrame:
    """Build a county and observation-count table sorted by count for the bar chart."""
    rows = [{"county": item.get("county", "Unknown"), "observations": int(item.get("total_observations") or 0)}
            for item in statistics]
    return pd.DataFrame(rows, columns=["county", "observations"]).sort_values("observations", kind="stable")


# --- feed and map ----------------------------------------------------------------------------


def prepare_feed(feed: pd.DataFrame) -> pd.DataFrame:
    """Newest first, with UTC timestamps and numeric coordinates."""
    if feed.empty:
        return feed.copy()
    frame = feed.copy()
    frame["timestamp"] = pd.to_datetime(frame.get("timestamp"), errors="coerce", utc=True)
    for column in ("latitude", "longitude"):
        frame[column] = pd.to_numeric(frame[column], errors="coerce") if column in frame else float("nan")
    order = [column for column in ("timestamp", "observation_id") if column in frame]
    return frame.sort_values(order, ascending=False, kind="stable").head(FEED_LIMIT)


def latest_event(feed: pd.DataFrame) -> datetime | None:
    """Event time of the newest streamed observation in the feed."""
    if feed.empty or "timestamp" not in feed or feed["timestamp"].isna().all():
        return None
    return feed["timestamp"].max().to_pydatetime()


def format_coordinates(latitude: Any, longitude: Any) -> str:
    """Format a latitude and longitude with five decimals, or return an empty string when either is missing."""
    if pd.isna(latitude) or pd.isna(longitude):
        return ""
    return f"{latitude:.5f}, {longitude:.5f}"


def feed_table(feed: pd.DataFrame) -> pd.DataFrame:
    """The recent observations feed: timestamp, county, coordinates and observation ID, newest first."""
    rows = [{
        "Timestamp": row.timestamp.strftime("%Y-%m-%d %H:%M:%S UTC") if pd.notna(row.timestamp) else "",
        "County": row.county,
        "Coordinates": format_coordinates(row.latitude, row.longitude),
        "Observation ID": row.observation_id,
    } for row in feed.itertuples()]
    return pd.DataFrame(rows, columns=FEED_COLUMNS)


def new_ids(feed: pd.DataFrame, seen: Iterable[Any] | None) -> set[Any]:
    """IDs in the feed that were not in the previous refresh; nothing is new on the first refresh."""
    if seen is None or feed.empty:
        return set()
    return set(feed["observation_id"]) - set(seen)


def map_frame(feed: pd.DataFrame, fresh: set[Any]) -> pd.DataFrame:
    """Feed rows with valid coordinates, labelled by whether they arrived since the last refresh."""
    located = feed.dropna(subset=["latitude", "longitude"]).copy() if not feed.empty else feed.copy()
    located["Arrival"] = [NEW_LABEL if value in fresh else EARLIER_LABEL for value in located.get("observation_id", [])]
    return located


def map_figure(located: pd.DataFrame):
    """Draw the map of recent streaming locations, with new arrivals larger and in a separate colour."""
    located = located.assign(size=located["Arrival"].map({NEW_LABEL: 16, EARLIER_LABEL: 9}))
    figure = px.scatter_map(
        located, lat="latitude", lon="longitude", color="Arrival", size="size", size_max=16,
        color_discrete_map=MAP_COLORS, category_orders={"Arrival": [NEW_LABEL, EARLIER_LABEL]},
        hover_name="county", hover_data={"observation_id": True, "timestamp": True, "size": False,
                                         "latitude": False, "longitude": False},
        center={"lat": 45.9, "lon": 25.0}, zoom=5, map_style="open-street-map", title="Recent Streaming Locations",
    )
    # The same revision keeps the visitor's pan and zoom when the chart is redrawn on every refresh.
    figure.update_layout(margin={"r": 0, "t": 45, "l": 0, "b": 0}, uirevision="realtime-map")
    return figure


# --- page ------------------------------------------------------------------------------------


def status_lines(status: dict[str, Any]) -> tuple[str, str]:
    """Level (``success`` or ``error``) and text of the status indicator."""
    if status["active"]:
        return "success", f"🟢 Streaming pipeline active (last update {format_age(status['age'])} ago)"
    if status["last_update"] is None:
        return "error", "🔴 Streaming pipeline inactive (no county has been updated yet)"
    return "error", (f"🔴 Streaming pipeline inactive: no new events for {format_age(status['age'])}; "
                     "showing the last known data")


def render(client: Any, filters: dict[str, Any]) -> None:
    """Render automatically refreshing streaming KPIs, feed, chart, and map."""
    refresh_seconds = st.sidebar.slider(
        "Realtime refresh interval (seconds)", min_value=REFRESH_RANGE[0], max_value=REFRESH_RANGE[1],
        value=DEFAULT_REFRESH_SECONDS, step=5, key="realtime_refresh_seconds",
    )
    selected = list(filters.get("counties") or [])
    st.caption("The page refreshes automatically. The county filter applies; the year filter does not, because "
               "streamed events are live and carry the date of the original sighting. The status indicator "
               "always looks at every county.")

    @st.fragment(run_every=timedelta(seconds=refresh_seconds))
    def live_panel() -> None:
        """Refresh the live section; a MongoDB failure is shown as a warning and the page keeps running."""
        now = utc_now()
        try:
            everything = as_statistics(client.get_realtime_stats())
            feed = prepare_feed(client.get_latest_observations(limit=FEED_LIMIT, realtime_only=True,
                                                                counties=selected or None))
        except Exception as exc:
            st.warning(f"Could not refresh live data from MongoDB: {exc}")
            return

        status = stream_status(everything, now)
        level, text = status_lines(status)
        (st.success if level == "success" else st.error)(text)
        if not everything and feed.empty:
            st.info("No streaming data available. Start the Kafka producer and Spark streaming consumer.")
            return

        statistics = select_counties(everything, selected)
        hour_total, active = last_hour(statistics, now)
        latest = latest_event(feed)
        total_col, hour_col, counties_col, latest_col = st.columns(4)
        total_col.metric("Streaming observations", f"{total_received(statistics):,}")
        hour_col.metric("Received in the last hour", f"{hour_total:,}")
        counties_col.metric("Active counties (last hour)", f"{active:,}")
        latest_col.metric("Latest processed event",
                          latest.strftime("%Y-%m-%d %H:%M:%S UTC") if latest is not None else "No events")
        if latest is not None:
            st.caption(f"The latest event was produced {format_age(now - latest)} ago (event time).")

        if not statistics and feed.empty:
            st.info("No streaming observations match the selected counties.")
            return

        st.subheader("Observations per County")
        totals = county_totals(statistics)
        if totals.empty:
            st.info("No county aggregates are available for the selected counties.")
        else:
            chart = px.bar(totals, x="observations", y="county", orientation="h",
                           title="Streaming observations by county",
                           labels={"observations": "Observations", "county": "County"})
            st.plotly_chart(chart, width="stretch", key="realtime_county_chart")
            st.caption("Cumulative first-seen streaming observations per county.")

        st.subheader("Recent Observations")
        if feed.empty:
            st.info("No streaming observations match the selected counties.")
            return
        st.dataframe(feed_table(feed), width="stretch", hide_index=True)
        st.caption(f"The {len(feed)} newest streaming events, newest first.")

        previous = st.session_state.get(SEEN_KEY)
        seen = previous["ids"] if previous and previous["counties"] == tuple(selected) else None
        fresh = new_ids(feed, seen)
        st.session_state[SEEN_KEY] = {"counties": tuple(selected), "ids": set(feed["observation_id"])}
        located = map_frame(feed, fresh)
        if located.empty:
            st.info("No recent streaming observations have valid coordinates for the map.")
            return
        st.plotly_chart(map_figure(located), width="stretch", key="realtime_map")
        st.caption(f"The same events on the map; {len(fresh)} new since the last refresh "
                   "are larger and orange. Pan and zoom stay where you left them.")

    live_panel()
