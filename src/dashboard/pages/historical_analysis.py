"""Interactive historical observation analysis page."""

from __future__ import annotations

from typing import Any, Iterable

import pandas as pd
import plotly.express as px
import streamlit as st


MONTH_NAMES = ["Jan", "Feb", "Mar", "Apr", "May", "Jun", "Jul", "Aug", "Sep", "Oct", "Nov", "Dec"]
SEASON_SHARE_OF_PEAK = 0.5
STREAM_SOURCE = "stream"
HIGHLIGHT_COLOR = "#e76f51"
BASE_COLOR = "#457b9d"
TABLE_COLUMNS = ["ID", "Date", "County", "Latitude", "Longitude", "Source"]


def prepare_observations(
    observations: pd.DataFrame,
    years: tuple[int, int] | None = None,
    counties: Iterable[str] = (),
    include_stream: bool = False,
) -> pd.DataFrame:
    """Return the observations the page analyses, after the page and sidebar filters.

    Dates are parsed, the year and month are filled in from the date when missing, rows
    without a county are dropped, and observations that arrived through the live stream
    are left out unless ``include_stream`` is set.
    """
    if observations.empty:
        return observations.copy()
    frame = observations.copy()
    observed_on = frame["observed_on"] if "observed_on" in frame else pd.Series(pd.NaT, index=frame.index)
    frame["observed_on"] = pd.to_datetime(observed_on, errors="coerce")
    for column, derived in (("year", frame["observed_on"].dt.year), ("month", frame["observed_on"].dt.month)):
        frame[column] = frame[column].fillna(derived) if column in frame else derived
    frame = frame.dropna(subset=["county"])
    if years is not None:
        frame = frame[frame["year"].between(int(years[0]), int(years[1]))]
    counties = list(counties)
    if counties:
        frame = frame[frame["county"].isin(counties)]
    if not include_stream and "source" in frame:
        frame = frame[frame["source"] != STREAM_SOURCE]
    return frame


def county_ranking(frame: pd.DataFrame) -> pd.DataFrame:
    """Rank counties by number of observations; ties keep alphabetical order."""
    counts = frame.groupby("county").size().sort_values(ascending=False, kind="stable")
    return counts.rename("Observations").reset_index()


def summary(frame: pd.DataFrame) -> dict[str, str]:
    """Values of the four KPI cards."""
    ranking = county_ranking(frame)
    dates = frame["observed_on"].dropna()
    date_range = f"{dates.min():%Y-%m-%d} – {dates.max():%Y-%m-%d}" if not dates.empty else "Unavailable"
    return {
        "total": f"{len(frame):,}",
        "counties": f"{frame['county'].nunique():,}",
        "date_range": date_range,
        "most_active": str(ranking.iloc[0]["county"]) if not ranking.empty else "Unavailable",
    }


def yearly_counts(frame: pd.DataFrame, years: tuple[int, int]) -> pd.DataFrame:
    """Observations per year for every year of the selected range, 0 where none is recorded."""
    first, last = int(years[0]), int(years[1])
    counts = frame["year"].dropna().astype(int).value_counts()
    index = pd.Index(range(first, last + 1), name="year")
    return counts.reindex(index, fill_value=0).rename("Observations").reset_index()


def monthly_counts(frame: pd.DataFrame) -> pd.DataFrame:
    """Observations per calendar month over all selected years, flagging the peak season.

    A month is in the peak season when it holds at least half as many observations as the
    busiest month, so tied months are all highlighted.
    """
    counts = frame["month"].dropna().astype(int).value_counts().reindex(range(1, 13), fill_value=0).sort_index()
    monthly = pd.DataFrame({"month": range(1, 13), "Month": MONTH_NAMES, "Observations": counts.to_numpy()})
    peak = int(monthly["Observations"].max())
    monthly["In peak season"] = (peak > 0) & (monthly["Observations"] >= SEASON_SHARE_OF_PEAK * peak)
    return monthly


def month_span_label(months: list[int]) -> str:
    """Describe month numbers as runs, for example [5, 6, 9] as 'May–Jun, Sep'."""
    runs: list[list[int]] = []
    for month in sorted(months):
        if runs and month == runs[-1][-1] + 1:
            runs[-1].append(month)
        else:
            runs.append([month])
    return ", ".join(
        MONTH_NAMES[run[0] - 1] if len(run) == 1 else f"{MONTH_NAMES[run[0] - 1]}–{MONTH_NAMES[run[-1] - 1]}"
        for run in runs
    )


def peak_season(monthly: pd.DataFrame) -> dict[str, Any] | None:
    """Describe the peak season as its months, label and share of all observations."""
    season = monthly[monthly["In peak season"]]
    total = int(monthly["Observations"].sum())
    if season.empty or total == 0:
        return None
    months = season["month"].astype(int).tolist()
    return {
        "months": months,
        "label": month_span_label(months),
        "share": float(season["Observations"].sum()) / total,
    }


def table_frame(frame: pd.DataFrame, months: Iterable[str] = (), id_search: str = "") -> pd.DataFrame:
    """Readable observation table, newest first, optionally limited to months or an ID fragment."""
    selected = [MONTH_NAMES.index(name) + 1 for name in months]
    rows = frame
    if selected:
        rows = rows[rows["month"].isin(selected)]
    identifiers = rows["observation_id"].astype("Int64").astype(str) if "observation_id" in rows else pd.Series("", index=rows.index)
    if id_search.strip():
        rows = rows[identifiers.str.contains(id_search.strip(), regex=False)]
        identifiers = identifiers.loc[rows.index]
    table = pd.DataFrame({
        "ID": identifiers,
        "Date": rows["observed_on"].dt.date,
        "County": rows["county"],
        "Latitude": pd.to_numeric(rows["latitude"], errors="coerce") if "latitude" in rows else pd.NA,
        "Longitude": pd.to_numeric(rows["longitude"], errors="coerce") if "longitude" in rows else pd.NA,
        "Source": rows["source"] if "source" in rows else pd.NA,
    })
    return table.sort_values(["Date", "ID"], ascending=False, kind="stable").reset_index(drop=True)[TABLE_COLUMNS]


def located_observations(frame: pd.DataFrame) -> pd.DataFrame:
    """Observations that have numeric coordinates, for the map."""
    if "latitude" not in frame or "longitude" not in frame:
        return frame.iloc[0:0]
    located = frame.assign(
        latitude=pd.to_numeric(frame["latitude"], errors="coerce"),
        longitude=pd.to_numeric(frame["longitude"], errors="coerce"),
    )
    return located.dropna(subset=["latitude", "longitude"])


def _empty_message(raw: pd.DataFrame, years: tuple[int, int], filters: dict[str, Any], include_stream: bool) -> str:
    """Explain why no observation is left to analyse."""
    if raw.empty:
        return "No observations are available for the selected year range."
    hidden = prepare_observations(raw, years, filters.get("counties") or (), include_stream=True)
    if not include_stream and not hidden.empty:
        return ("Only live stream events are available for the selected filters. "
                "Tick “Include live stream events” to show them.")
    if filters.get("counties"):
        return "No observations match the selected counties and year range."
    return "No observations are available for the selected year range."


def render(client: Any, filters: dict[str, Any]) -> None:
    """Render observation metrics, charts, map, and the detailed table."""
    years = tuple(int(year) for year in filters.get("years", (2000, 2026)))
    include_stream = st.checkbox(
        "Include live stream events",
        value=False,
        key="historical_include_stream",
        help="Observations that arrived through Kafka are left out of this historical view by default; "
             "they are shown on the Real-Time Monitoring page.",
    )
    raw = client.get_observations(year_range=years)
    observations = prepare_observations(raw, years, filters.get("counties") or (), include_stream)
    if observations.empty:
        st.info(_empty_message(raw, years, filters, include_stream))
        return

    values = summary(observations)
    total_col, counties_col, range_col, active_col = st.columns(4)
    total_col.metric("Total observations", values["total"])
    counties_col.metric("Counties with observations", values["counties"])
    range_col.metric("Observation date range", values["date_range"])
    active_col.metric("Most active county", values["most_active"])
    st.caption("Reported sightings, not population counts: they depend on where and when people looked.")

    yearly = yearly_counts(observations, years)
    trend = px.line(yearly, x="year", y="Observations", markers=True,
                    title="Yearly Observation Trend", labels={"year": "Year"})
    trend.update_xaxes(dtick=1)
    st.plotly_chart(trend, use_container_width=True)
    st.caption("Reported sightings per year for the selected years. A year with 0 has no record in the "
               "supplied data; that does not show the species was absent.")

    monthly = monthly_counts(observations)
    season = peak_season(monthly)
    monthly_chart = px.bar(monthly, x="Month", y="Observations", title="Monthly Observation Distribution",
                           category_orders={"Month": MONTH_NAMES})
    monthly_chart.update_traces(marker_color=[HIGHLIGHT_COLOR if flag else BASE_COLOR
                                              for flag in monthly["In peak season"]])
    st.plotly_chart(monthly_chart, use_container_width=True)
    if season is not None:
        st.caption(f"Sightings by calendar month over the selected years. Peak flight season (months with at "
                   f"least half the sightings of the busiest month, highlighted): {season['label']}, "
                   f"{season['share']:.0%} of sightings.")
    else:
        st.caption("Sightings by calendar month over the selected years.")

    ranking = county_ranking(observations)
    county_chart = px.bar(ranking, x="Observations", y="county", orientation="h",
                          title="County-Level Comparison", labels={"county": "County"})
    county_chart.update_layout(yaxis={"categoryorder": "total ascending"}, height=max(320, 28 * len(ranking) + 120))
    st.plotly_chart(county_chart, use_container_width=True)
    st.caption("Reported sightings per county, ranked from most to fewest.")

    located = located_observations(observations)
    if not located.empty:
        map_chart = px.scatter_map(
            located,
            lat="latitude",
            lon="longitude",
            color="county",
            hover_name="county",
            hover_data=[column for column in ("observation_id", "observed_on") if column in located],
            zoom=5,
            center={"lat": 45.9, "lon": 25.0},
            map_style="open-street-map",
            title="Observation Locations",
        )
        map_chart.update_layout(margin={"r": 0, "t": 45, "l": 0, "b": 0})
        st.plotly_chart(map_chart, use_container_width=True)
        st.caption(f"Locations of the {len(located):,} observations with valid coordinates; colors identify counties.")
    else:
        st.info("No valid coordinates are available to display on the map.")

    with st.expander("Detailed observation data", expanded=False):
        month_filter = st.multiselect("Month", MONTH_NAMES, key="historical_table_months")
        id_search = st.text_input("Observation ID contains", key="historical_table_id")
        table = table_frame(observations, month_filter, id_search)
        st.dataframe(table, use_container_width=True, hide_index=True)
        st.caption(f"Showing {len(table):,} of {len(observations):,} observations, newest first. "
                   "Click a column header to sort.")
