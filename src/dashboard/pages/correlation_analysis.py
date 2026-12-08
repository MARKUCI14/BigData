"""Temperature and observation relationship analysis."""

from __future__ import annotations

from typing import Any

import numpy as np
import pandas as pd
import plotly.express as px
import plotly.graph_objects as go
import streamlit as st
from plotly.subplots import make_subplots
from scipy.stats import pearsonr


MONTH_NAMES = ["Jan", "Feb", "Mar", "Apr", "May", "Jun", "Jul", "Aug", "Sep", "Oct", "Nov", "Dec"]
TEMPERATURE_MEASURES = {
    "Temperature anomaly (seasonally adjusted)": "temperature_anomaly",
    "Monthly mean temperature": "avg_temperature",
}
AXIS_LABELS = {
    "temperature_anomaly": "Temperature anomaly vs. county-month mean (°C)",
    "avg_temperature": "Average temperature (°C)",
}


def _pearson(frame: pd.DataFrame, x_column: str) -> tuple[float, float, int]:
    """Return Pearson r, its two-sided p-value, and the number of complete pairs."""
    pairs = frame[[x_column, "observation_count"]].dropna()
    size = len(pairs)
    if size < 3 or pairs[x_column].nunique() < 2 or pairs["observation_count"].nunique() < 2:
        return np.nan, np.nan, size
    result = pearsonr(pairs[x_column], pairs["observation_count"])
    return float(result.statistic), float(result.pvalue), size


def _correlation_row(label: str, frame: pd.DataFrame) -> dict[str, Any]:
    """Calculate seasonally adjusted and raw Pearson correlations for one filtered group."""
    anomaly_r, anomaly_p, size = _pearson(frame, "temperature_anomaly")
    raw_r, raw_p, _ = _pearson(frame, "avg_temperature")
    return {
        "Group": label,
        "Pearson r (anomaly)": anomaly_r,
        "p-value (anomaly)": anomaly_p,
        "Pearson r (mean temperature)": raw_r,
        "p-value (mean temperature)": raw_p,
        "Sample size": size,
    }


def _correlation_table(monthly: pd.DataFrame) -> pd.DataFrame:
    rows = [_correlation_row("Overall", monthly)]
    rows.extend(_correlation_row(f"County: {county}", group)
                for county, group in monthly.groupby("county", sort=True))
    rows.extend(_correlation_row(f"Year: {year}", group)
                for year, group in monthly.groupby("year", sort=True))
    return pd.DataFrame(rows)


def with_temperature_anomaly(monthly: pd.DataFrame) -> pd.DataFrame:
    """Use the Gold temperature anomaly, or derive it when older MongoDB data lacks it.

    The fallback must run on the unfiltered table so that the county-month baseline
    covers all available years, exactly as in the Gold layer.
    """
    monthly = monthly.copy()
    if "temperature_anomaly" in monthly and monthly["temperature_anomaly"].notna().any():
        monthly["temperature_anomaly"] = pd.to_numeric(monthly["temperature_anomaly"], errors="coerce")
        return monthly
    baseline = monthly.groupby(["county", "month"])["avg_temperature"].transform("mean")
    monthly["temperature_anomaly"] = monthly["avg_temperature"] - baseline
    return monthly


def _interpretation(overall: pd.Series) -> str:
    return (
        "For the selected data, monthly mean temperature gives "
        f"r = {overall['Pearson r (mean temperature)']:.3f} (p = {overall['p-value (mean temperature)']:.3g}), "
        f"while the seasonally adjusted anomaly gives r = {overall['Pearson r (anomaly)']:.3f} "
        f"(p = {overall['p-value (anomaly)']:.3g}), n = {int(overall['Sample size'])}. "
        "Sightings and temperature both peak in late spring and summer, so the mean-temperature "
        "coefficient mostly reflects that shared season. The anomaly coefficient asks whether warmer "
        "than usual months have more records. Either result is an association, not evidence that "
        "temperature causes changes in sightings, and the records are repeated county-month "
        "aggregates with few underlying sighting events."
    )


def render(client: Any, filters: dict[str, Any]) -> None:
    """Render filtered correlation visuals and explain their statistical limits."""
    monthly = client.get_monthly_stats()
    if monthly.empty:
        st.info("No monthly statistics are available yet. Run the batch pipeline first.")
        return

    required = {"county", "year", "month", "avg_temperature", "observation_count"}
    missing = required - set(monthly.columns)
    if missing:
        st.error(f"Monthly statistics are missing required fields: {', '.join(sorted(missing))}.")
        return

    for column in ("year", "month", "avg_temperature", "observation_count"):
        monthly[column] = pd.to_numeric(monthly[column], errors="coerce")
    monthly = with_temperature_anomaly(monthly.dropna(subset=list(required)))
    selected_years = filters.get("years", (2000, 2026))
    monthly = monthly[monthly["year"].between(int(selected_years[0]), int(selected_years[1]))]
    if filters.get("counties"):
        monthly = monthly[monthly["county"].isin(filters["counties"])]
    if monthly.empty:
        st.info("No paired temperature and observation records match the selected filters.")
        return

    monthly["year"] = monthly["year"].astype(int)
    monthly["month"] = monthly["month"].astype(int)
    monthly = monthly[monthly["month"].between(1, 12)]
    if monthly.empty:
        st.info("No valid monthly records are available for these filters.")
        return
    monthly["Month"] = monthly["month"].map(lambda month: MONTH_NAMES[month - 1])

    sighting_count = int(monthly["observation_count"].sum())
    sighting_metric, pair_metric = st.columns(2)
    sighting_metric.metric("Reported sightings in selection", f"{sighting_count:,}")
    pair_metric.metric("County-month pairs", f"{len(monthly):,}")
    st.caption("The correlation sample is monthly county aggregates; the underlying sighting records are much fewer.")

    measure_label = st.radio(
        "Temperature measure",
        list(TEMPERATURE_MEASURES),
        horizontal=True,
        key="correlation_temperature_measure",
        help=(
            "The anomaly is the difference from the same county's mean for that calendar month. "
            "It removes the seasonal cycle that temperature shares with the butterfly flight period."
        ),
    )
    x_column = TEMPERATURE_MEASURES[measure_label]
    scatter = px.scatter(
        monthly,
        x=x_column,
        y="observation_count",
        color="county",
        hover_data={"county": True, "year": True, "month": True, "avg_temperature": ":.2f",
                    "temperature_anomaly": ":.2f", "observation_count": True},
        title=f"{measure_label} vs. Observation Count",
        labels={**AXIS_LABELS, "observation_count": "Observations per county-month", "county": "County"},
    )
    if st.checkbox("Show overall linear trend", value=False):
        trend_frame = monthly[[x_column, "observation_count"]].dropna()
        x = trend_frame[x_column].to_numpy(dtype=float)
        y = trend_frame["observation_count"].to_numpy(dtype=float)
        if len(x) >= 2 and np.unique(x).size >= 2:
            slope, intercept = np.polyfit(x, y, 1)
            trend_x = np.linspace(float(x.min()), float(x.max()), 100)
            scatter.add_trace(go.Scatter(x=trend_x, y=slope * trend_x + intercept, mode="lines",
                                         name="Overall linear trend", line={"color": "black", "dash": "dash"}))
    st.plotly_chart(scatter, use_container_width=True)
    st.caption("Each point represents a county-month pair. Temperatures are in °C; the count may be zero.")

    summary = _correlation_table(monthly)
    overall = summary.iloc[0]
    if pd.notna(overall["Pearson r (anomaly)"]) and pd.notna(overall["Pearson r (mean temperature)"]):
        st.info(_interpretation(overall))
    else:
        st.info("There are too few paired values, or one variable is constant, so Pearson correlation is undefined.")
    st.subheader("Correlation coefficient summary")
    coefficient_format = st.column_config.NumberColumn(format="%.3f")
    p_value_format = st.column_config.NumberColumn(format="%.3g")
    st.dataframe(summary, use_container_width=True, hide_index=True,
                 column_config={"Pearson r (anomaly)": coefficient_format,
                                "p-value (anomaly)": p_value_format,
                                "Pearson r (mean temperature)": coefficient_format,
                                "p-value (mean temperature)": p_value_format})
    st.caption("Pearson r and two-sided p-values are recalculated from the selected county-month pairs. "
               "Groups with fewer than three pairs or a constant variable have no coefficient.")

    seasonal = monthly.groupby("month", as_index=False).agg(
        average_observations=("observation_count", "mean"),
        average_temperature=("avg_temperature", "mean"),
    )
    seasonal = seasonal.set_index("month").reindex(range(1, 13)).rename_axis("month").reset_index()
    seasonal["Month"] = seasonal["month"].map(lambda month: MONTH_NAMES[month - 1])
    overlay = make_subplots(specs=[[{"secondary_y": True}]])
    overlay.add_trace(go.Scatter(x=seasonal["Month"], y=seasonal["average_observations"],
                                 mode="lines+markers", name="Average observations"), secondary_y=False)
    overlay.add_trace(go.Scatter(x=seasonal["Month"], y=seasonal["average_temperature"],
                                 mode="lines+markers", name="Average temperature (°C)"), secondary_y=True)
    overlay.update_layout(title="Seasonal Observation and Temperature Pattern")
    overlay.update_xaxes(title_text="Month", categoryorder="array", categoryarray=MONTH_NAMES)
    overlay.update_yaxes(title_text="Average observations per county-month", secondary_y=False)
    overlay.update_yaxes(title_text="Average temperature (°C)", secondary_y=True)
    st.plotly_chart(overlay, use_container_width=True)
    st.caption("Monthly averages across the selected counties and years; the two lines use separate vertical scales. "
               "The shared seasonal peak is why the mean-temperature correlation is not a warming signal.")

    counties = sorted(monthly["county"].unique().tolist())
    default_counties = counties[: min(3, len(counties))]
    compare_counties = st.multiselect("Counties to compare (choose 2–3)", counties,
                                     default=default_counties, max_selections=3,
                                     key="correlation_compare_counties")
    if compare_counties:
        comparison = monthly[monthly["county"].isin(compare_counties)]
        panel = px.scatter(comparison, x=x_column, y="observation_count",
                           color="Month", facet_col="county", facet_col_wrap=3,
                           hover_data=["year", "month"], title="County Observation–Temperature Patterns",
                           category_orders={"Month": MONTH_NAMES},
                           labels={**AXIS_LABELS, "observation_count": "Observations per county-month"})
        panel.update_xaxes(matches=None)
        panel.update_yaxes(matches=None)
        st.plotly_chart(panel, use_container_width=True)
        st.caption("Each panel compares the selected temperature measure and observation counts for one county.")
    else:
        st.info("Select one to three counties to compare their monthly patterns.")

    with st.expander("Limitations and methodology"):
        st.markdown(
            "- An observation is a reported sighting and does not measure population size.\n"
            "- Observer effort, access, season, and reporting habits can affect the number of records.\n"
            "- Pearson correlation describes a linear association; correlation does not establish causation.\n"
            "- Temperature and the flight period share a seasonal cycle. The temperature anomaly is the "
            "difference from the county's mean for that calendar month across all years; it separates "
            "unusual warmth from ordinary seasonality.\n"
            "- The sample size is the number of county-month pairs, not independent butterfly counts. "
            "Results should be interpreted cautiously, especially for individual counties or years.\n"
            "- P-values do not correct for observer bias, repeated measurements, or multiple comparisons."
        )
