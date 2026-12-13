"""Temperature and observation relationship analysis.

The statistics and chart data are prepared by small functions so they can be tested without a
browser; ``render`` only draws what they return.
"""

from __future__ import annotations

import math
from typing import Any, Iterable

import numpy as np
import pandas as pd
import plotly.express as px
import plotly.graph_objects as go
import streamlit as st
from plotly.subplots import make_subplots
from scipy.stats import norm, pearsonr


MONTH_NAMES = ["Jan", "Feb", "Mar", "Apr", "May", "Jun", "Jul", "Aug", "Sep", "Oct", "Nov", "Dec"]
TEMPERATURE_MEASURES = {
    "Temperature anomaly (seasonally adjusted)": "temperature_anomaly",
    "Monthly mean temperature": "avg_temperature",
}
AXIS_LABELS = {
    "temperature_anomaly": "Temperature anomaly vs. county-month mean (°C)",
    "avg_temperature": "Average temperature (°C)",
}
REQUIRED_COLUMNS = ("county", "year", "month", "avg_temperature", "observation_count")
MIN_PAIRS = 3
MIN_PAIRS_FOR_INTERVAL = 4
CONFIDENCE_LEVEL = 0.95
FEW_SIGHTING_MONTHS = 10
COMPARISON_MIN, COMPARISON_MAX = 2, 3
TABLE_COLUMNS = ["Group", "Sample size", "Months with sightings",
                 "Pearson r (mean temperature)", "95% CI (mean temperature)", "p-value (mean temperature)",
                 "Strength (mean temperature)",
                 "Pearson r (anomaly)", "95% CI (anomaly)", "p-value (anomaly)", "Strength (anomaly)", "Note"]
COMPARISON_COLUMNS = ["Group", "Sample size", "Months with sightings", "Pearson r (mean temperature)",
                      "95% CI (mean temperature)", "p-value (mean temperature)", "Pearson r (anomaly)", "Note"]
BAR_COLOR = "#457b9d"
TEMPERATURE_COLOR = "#e76f51"


# --- data preparation ------------------------------------------------------------------------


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


def prepare_pairs(monthly: pd.DataFrame, years: tuple[int, int] | None = None,
                  counties: Iterable[str] = ()) -> pd.DataFrame:
    """County-month pairs (temperature and sighting count) for the selected years and counties."""
    if monthly.empty:
        return monthly.copy()
    frame = monthly.copy()
    for column in ("year", "month", "avg_temperature", "observation_count"):
        frame[column] = pd.to_numeric(frame[column], errors="coerce")
    frame = with_temperature_anomaly(frame.dropna(subset=list(REQUIRED_COLUMNS)))
    if years is not None:
        frame = frame[frame["year"].between(int(years[0]), int(years[1]))]
    counties = list(counties)
    if counties:
        frame = frame[frame["county"].isin(counties)]
    frame = frame[frame["month"].between(1, 12)].astype({"year": int, "month": int})
    frame["Month"] = frame["month"].map(lambda month: MONTH_NAMES[month - 1])
    return frame.reset_index(drop=True)


def sighting_months(frame: pd.DataFrame) -> int:
    """Number of county-months with at least one sighting."""
    return int((frame["observation_count"] > 0).sum())


# --- statistics ------------------------------------------------------------------------------


def pearson_stats(frame: pd.DataFrame, x_column: str) -> dict[str, float | int | None]:
    """Pearson r, its two-sided p-value, a 95% confidence interval and the number of complete pairs.

    The interval comes from the Fisher z transform and needs at least four pairs. r and p are None when
    there are fewer than three pairs or one variable is constant.
    """
    pairs = frame[[x_column, "observation_count"]].dropna()
    size = len(pairs)
    empty: dict[str, float | int | None] = {"r": None, "p": None, "low": None, "high": None, "n": size}
    if size < MIN_PAIRS or pairs[x_column].nunique() < 2 or pairs["observation_count"].nunique() < 2:
        return empty
    result = pearsonr(pairs[x_column], pairs["observation_count"])
    r, p = float(result.statistic), float(result.pvalue)
    low = high = None
    if size >= MIN_PAIRS_FOR_INTERVAL and abs(r) < 1:
        margin = norm.ppf(0.5 + CONFIDENCE_LEVEL / 2) / math.sqrt(size - 3)
        low, high = math.tanh(math.atanh(r) - margin), math.tanh(math.atanh(r) + margin)
    return {"r": r, "p": p, "low": low, "high": high, "n": size}


def strength_label(r: float | None) -> str:
    """Verbal strength of a coefficient from its absolute value."""
    if r is None or pd.isna(r):
        return "Undefined"
    size = abs(r)
    if size < 0.1:
        return "Negligible"
    if size < 0.3:
        return "Weak"
    if size < 0.5:
        return "Moderate"
    return "Strong"


def format_interval(low: float | None, high: float | None) -> str:
    """Format a confidence interval as "low to high", or an empty string when either bound is missing."""
    return "" if low is None or high is None else f"{low:.3f} to {high:.3f}"


def _county_months(count: int) -> str:
    """Return a count with its unit, for example "1 county-month" or "3 county-months"."""
    return f"{count} county-month" + ("" if count == 1 else "s")


def _row_note(sample: int, with_sightings: int) -> str:
    """Explain in words why a coefficient row is weakly supported (too few pairs or few or no sightings), or return an empty string."""
    if sample < MIN_PAIRS:
        return f"Fewer than {MIN_PAIRS} pairs"
    if with_sightings == 0:
        return "No sightings"
    if with_sightings < FEW_SIGHTING_MONTHS:
        return f"Very few sightings ({_county_months(with_sightings)})"
    return ""


def correlation_row(label: str, frame: pd.DataFrame) -> dict[str, Any]:
    """Coefficients for one group, with the mean-temperature and the seasonally adjusted measure."""
    mean = pearson_stats(frame, "avg_temperature")
    anomaly = pearson_stats(frame, "temperature_anomaly")
    with_sightings = sighting_months(frame)
    return {
        "Group": label,
        "Sample size": mean["n"],
        "Months with sightings": with_sightings,
        "Pearson r (mean temperature)": mean["r"] if mean["r"] is not None else np.nan,
        "95% CI (mean temperature)": format_interval(mean["low"], mean["high"]),
        "p-value (mean temperature)": mean["p"] if mean["p"] is not None else np.nan,
        "Strength (mean temperature)": strength_label(mean["r"]),
        "Pearson r (anomaly)": anomaly["r"] if anomaly["r"] is not None else np.nan,
        "95% CI (anomaly)": format_interval(anomaly["low"], anomaly["high"]),
        "p-value (anomaly)": anomaly["p"] if anomaly["p"] is not None else np.nan,
        "Strength (anomaly)": strength_label(anomaly["r"]),
        "Note": _row_note(int(mean["n"]), with_sightings),
    }


def correlation_table(frame: pd.DataFrame) -> pd.DataFrame:
    """Overall, per-county and per-year coefficients."""
    rows = [correlation_row("Overall", frame)]
    rows.extend(correlation_row(f"County: {county}", group) for county, group in frame.groupby("county", sort=True))
    rows.extend(correlation_row(f"Year: {year}", group) for year, group in frame.groupby("year", sort=True))
    return pd.DataFrame(rows, columns=TABLE_COLUMNS)


def with_coefficient(table: pd.DataFrame) -> pd.DataFrame:
    """Rows that have at least one coefficient; groups without one are hidden unless asked for."""
    defined = table["Pearson r (mean temperature)"].notna() | table["Pearson r (anomaly)"].notna()
    return table[defined]


def interpretation(overall: pd.Series, sightings: int) -> list[str]:
    """Plain-language reading of the overall coefficients, written from the numbers themselves."""
    mean_r, anomaly_r = overall["Pearson r (mean temperature)"], overall["Pearson r (anomaly)"]
    if pd.isna(mean_r) or pd.isna(anomaly_r):
        return ["There are too few paired values, or one variable is constant, so Pearson correlation is undefined."]

    def describe(measure: str, suffix: str) -> str:
        """Return one sentence with the coefficient, its confidence interval, the p-value and the strength label."""
        interval = overall[f"95% CI ({suffix})"]
        interval_text = f", 95% CI {interval}" if interval else ""
        return (f"{measure}: r = {overall[f'Pearson r ({suffix})']:.3f}{interval_text}, "
                f"p = {overall[f'p-value ({suffix})']:.3g} ({overall[f'Strength ({suffix})'].lower()})")

    sample, with_sightings = int(overall["Sample size"]), int(overall["Months with sightings"])
    lines = [
        f"For the selected data ({sample:,} county-month pairs, {sightings:,} reported sightings in "
        f"{with_sightings:,} of those pairs) — {describe('monthly mean temperature', 'mean temperature')}; "
        f"{describe('seasonally adjusted anomaly', 'anomaly')}.",
        "Sightings and temperature both peak in late spring and summer, so the mean-temperature coefficient mostly "
        "reflects that shared season. The anomaly coefficient asks whether warmer-than-usual months have more records.",
    ]
    for suffix in ("mean temperature", "anomaly"):
        p_value, r = overall[f"p-value ({suffix})"], overall[f"Pearson r ({suffix})"]
        if pd.notna(p_value) and p_value < 0.05 and abs(r) < 0.1:
            lines.append(f"The {suffix} p-value is below 0.05 only because the sample is large; the coefficient "
                         "is negligible, so this is not a meaningful relationship.")
    if with_sightings < FEW_SIGHTING_MONTHS:
        lines.append(f"Only {_county_months(with_sightings)} contain{'s' if with_sightings == 1 else ''} a sighting, "
                     "so any coefficient is unstable.")
    lines.append("Either result is an association, not evidence that temperature causes changes in sightings. "
                 "The pairs are monthly county aggregates, not independent observations, and observer effort "
                 "is not controlled.")
    return lines


# --- chart data ------------------------------------------------------------------------------


def scatter_frame(frame: pd.DataFrame, include_zero: bool) -> pd.DataFrame:
    """The pairs the scatter draws: those with sightings, plus the zero pairs when asked."""
    return frame if include_zero else frame[frame["observation_count"] > 0]


def seasonal_overlay_data(frame: pd.DataFrame) -> pd.DataFrame:
    """Average sightings and temperature of each calendar month over the selected counties and years."""
    seasonal = frame.groupby("month").agg(average_observations=("observation_count", "mean"),
                                          average_temperature=("avg_temperature", "mean"))
    seasonal = seasonal.reindex(range(1, 13)).rename_axis("month").reset_index()
    seasonal["Month"] = seasonal["month"].map(lambda month: MONTH_NAMES[month - 1])
    return seasonal


def top_counties(frame: pd.DataFrame, limit: int = COMPARISON_MAX) -> list[str]:
    """Counties with the most sightings; ties and zero counts follow alphabetical order."""
    totals = frame.groupby("county")["observation_count"].sum().reset_index()
    totals = totals.sort_values(["observation_count", "county"], ascending=[False, True], kind="stable")
    return totals["county"].head(limit).tolist()


def county_seasonal_data(frame: pd.DataFrame, counties: list[str]) -> dict[str, pd.DataFrame]:
    """Build the seasonal observation and temperature table of each selected county."""
    return {county: seasonal_overlay_data(frame[frame["county"] == county]) for county in counties}


# --- charts ----------------------------------------------------------------------------------


def scatter_figure(frame: pd.DataFrame, x_column: str, measure_label: str,
                   include_zero: bool, show_trend: bool) -> go.Figure:
    """Scatter of the pairs with sightings (and the zero pairs on request); the trend is fitted to all pairs."""
    drawn = scatter_frame(frame, include_zero=False)
    figure = px.scatter(
        drawn, x=x_column, y="observation_count", color="county",
        hover_data={"county": True, "year": True, "month": True, "avg_temperature": ":.2f",
                    "temperature_anomaly": ":.2f", "observation_count": True},
        title=f"{measure_label} vs. Observation Count",
        labels={**AXIS_LABELS, "observation_count": "Observations per county-month", "county": "County"},
    )
    if include_zero:
        zeros = frame[frame["observation_count"] == 0]
        figure.add_trace(go.Scatter(
            x=zeros[x_column], y=zeros["observation_count"], mode="markers", name="No sightings",
            marker={"color": "grey", "size": 4, "opacity": 0.15},
            hovertemplate="%{x:.2f}<extra>No sightings</extra>"))
    if show_trend:
        trend = frame[[x_column, "observation_count"]].dropna()
        x = trend[x_column].to_numpy(dtype=float)
        if len(x) >= 2 and np.unique(x).size >= 2:
            slope, intercept = np.polyfit(x, trend["observation_count"].to_numpy(dtype=float), 1)
            trend_x = np.linspace(float(x.min()), float(x.max()), 100)
            figure.add_trace(go.Scatter(x=trend_x, y=slope * trend_x + intercept, mode="lines",
                                        name="Overall linear trend", line={"color": "black", "dash": "dash"}))
    return figure


def overlay_figure(seasonal: pd.DataFrame) -> go.Figure:
    """Draw average observations (left axis) and average temperature (right axis) by calendar month."""
    figure = make_subplots(specs=[[{"secondary_y": True}]])
    figure.add_trace(go.Scatter(x=seasonal["Month"], y=seasonal["average_observations"],
                                mode="lines+markers", name="Average observations"), secondary_y=False)
    figure.add_trace(go.Scatter(x=seasonal["Month"], y=seasonal["average_temperature"],
                                mode="lines+markers", name="Average temperature (°C)"), secondary_y=True)
    figure.update_layout(title="Seasonal Observation and Temperature Pattern")
    figure.update_xaxes(title_text="Month", categoryorder="array", categoryarray=MONTH_NAMES)
    figure.update_yaxes(title_text="Average observations per county-month", secondary_y=False)
    figure.update_yaxes(title_text="Average temperature (°C)", secondary_y=True)
    return figure


def comparison_figure(seasonal_by_county: dict[str, pd.DataFrame]) -> go.Figure:
    """One panel per county: average sightings per month as bars, mean temperature as a line (shared scales)."""
    counties = list(seasonal_by_county)
    figure = make_subplots(rows=1, cols=len(counties), subplot_titles=counties,
                           specs=[[{"secondary_y": True}] * len(counties)], horizontal_spacing=0.09)
    top = max((float(data["average_observations"].max(skipna=True) or 0) for data in seasonal_by_county.values()),
              default=0) or 1.0
    temperatures = pd.concat([data["average_temperature"] for data in seasonal_by_county.values()]).dropna()
    low, high = (float(temperatures.min()), float(temperatures.max())) if not temperatures.empty else (0.0, 1.0)
    for column, data in enumerate(seasonal_by_county.values(), start=1):
        figure.add_trace(go.Bar(x=data["Month"], y=data["average_observations"], marker_color=BAR_COLOR,
                                name="Average observations", showlegend=column == 1,
                                hovertemplate="%{x}: %{y:.2f} sightings<extra></extra>"),
                         row=1, col=column, secondary_y=False)
        figure.add_trace(go.Scatter(x=data["Month"], y=data["average_temperature"], mode="lines+markers",
                                    line={"color": TEMPERATURE_COLOR}, name="Average temperature (°C)",
                                    showlegend=column == 1, hovertemplate="%{x}: %{y:.1f} °C<extra></extra>"),
                         row=1, col=column, secondary_y=True)
        # The scales are shared, so only the first panel labels the left axis and the last one the right axis.
        figure.update_yaxes(range=[0, top * 1.1], row=1, col=column, secondary_y=False,
                            showticklabels=column == 1,
                            title_text="Average observations per county-month" if column == 1 else None)
        figure.update_yaxes(range=[low - 1, high + 1], row=1, col=column, secondary_y=True,
                            showticklabels=column == len(counties), showgrid=False,
                            title_text="Average temperature (°C)" if column == len(counties) else None)
        figure.update_xaxes(categoryorder="array", categoryarray=MONTH_NAMES, row=1, col=column)
    figure.update_layout(title="County Observation–Temperature Patterns", legend={"orientation": "h", "y": -0.15})
    return figure


# --- page ------------------------------------------------------------------------------------


def render(client: Any, filters: dict[str, Any]) -> None:
    """Render filtered correlation visuals and explain their statistical limits."""
    raw = client.get_monthly_stats()
    if raw.empty:
        st.info("No monthly statistics are available yet. Run the batch pipeline first.")
        return

    missing = set(REQUIRED_COLUMNS) - set(raw.columns)
    if missing:
        st.error(f"Monthly statistics are missing required fields: {', '.join(sorted(missing))}.")
        return

    monthly = prepare_pairs(raw, filters.get("years", (2000, 2026)), filters.get("counties") or ())
    if monthly.empty:
        st.info("No paired temperature and observation records match the selected filters.")
        return

    sightings = int(monthly["observation_count"].sum())
    with_sightings = sighting_months(monthly)
    sighting_metric, month_metric, pair_metric = st.columns(3)
    sighting_metric.metric("Reported sightings in selection", f"{sightings:,}")
    month_metric.metric("County-months with a sighting", f"{with_sightings:,}")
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
    zero_pairs = len(monthly) - with_sightings
    include_zero = st.checkbox(f"Also draw the {zero_pairs:,} county-months with no sightings", value=False,
                               key="correlation_draw_zero")
    show_trend = st.checkbox("Show overall linear trend", value=False, key="correlation_trend")
    if with_sightings == 0 and not include_zero:
        st.info("No county-month in the selection has a sighting. Tick the box above to draw the zero counts.")
    st.plotly_chart(scatter_figure(monthly, x_column, measure_label, include_zero, show_trend),
                    width="stretch")
    drawn_note = (f"{zero_pairs:,} county-months with no sightings are drawn as faint grey points" if include_zero
                  else f"{zero_pairs:,} county-months with no sightings are not drawn")
    st.caption(f"Each point is a county-month with at least one sighting; {drawn_note}. The coefficients below "
               "always use every pair. Temperatures are in °C. The trend line, if shown, is fitted to all pairs.")

    table = correlation_table(monthly)
    st.info("\n\n".join(interpretation(table.iloc[0], sightings)))
    st.subheader("Correlation coefficient summary")
    show_all = st.checkbox("Show groups without a coefficient", value=False, key="correlation_show_undefined")
    shown = table if show_all else with_coefficient(table)
    coefficient_format = st.column_config.NumberColumn(format="%.3f")
    p_value_format = st.column_config.NumberColumn(format="%.3g")
    st.dataframe(shown, width="stretch", hide_index=True,
                 column_config={"Pearson r (anomaly)": coefficient_format,
                                "p-value (anomaly)": p_value_format,
                                "Pearson r (mean temperature)": coefficient_format,
                                "p-value (mean temperature)": p_value_format})
    st.caption(f"Showing {len(shown):,} of {len(table):,} groups. Pearson r, its two-sided p-value and a 95% "
               "confidence interval (Fisher z) are recalculated from the selected county-month pairs. Groups "
               "without sightings, with fewer than three pairs or with a constant variable have no coefficient. "
               "With dozens of groups, a few small p-values are expected by chance.")

    st.plotly_chart(overlay_figure(seasonal_overlay_data(monthly)), width="stretch")
    st.caption("Monthly averages across the selected counties and years; the two lines use separate vertical scales. "
               "The shared seasonal peak is why the mean-temperature correlation is not a warming signal.")

    counties = sorted(monthly["county"].unique().tolist())
    if len(counties) < COMPARISON_MIN:
        st.info("The county comparison needs at least two counties in the selection.")
    else:
        compare = st.multiselect(f"Counties to compare (choose {COMPARISON_MIN}–{COMPARISON_MAX})", counties,
                                 default=top_counties(monthly), max_selections=COMPARISON_MAX,
                                 key="correlation_compare_" + "|".join(counties))
        if len(compare) < COMPARISON_MIN:
            st.info(f"Select {COMPARISON_MIN} or {COMPARISON_MAX} counties to compare their monthly patterns.")
        else:
            st.plotly_chart(comparison_figure(county_seasonal_data(monthly, compare)), width="stretch")
            st.caption("Bars: average sightings per county-month for each calendar month (left axis). Line: average "
                       "temperature in °C (right axis). The scales are shared across the panels. Default counties "
                       "are those with the most sightings in the selection.")
            compared = pd.DataFrame([correlation_row(county, monthly[monthly["county"] == county])
                                     for county in compare], columns=TABLE_COLUMNS)
            st.dataframe(compared[COMPARISON_COLUMNS], width="stretch", hide_index=True,
                         column_config={"Pearson r (anomaly)": coefficient_format,
                                        "Pearson r (mean temperature)": coefficient_format,
                                        "p-value (mean temperature)": p_value_format})

    with st.expander("Limitations and methodology"):
        st.markdown(
            "- An observation is a reported sighting and does not measure population size.\n"
            "- Observer effort, access, season, and reporting habits can affect the number of records.\n"
            "- Pearson correlation describes a linear association; correlation does not establish causation.\n"
            "- Temperature and the flight period share a seasonal cycle. The temperature anomaly is the "
            "difference from the county's mean for that calendar month across all years; it separates "
            "unusual warmth from ordinary seasonality.\n"
            "- The sample size is the number of county-month pairs, not independent butterfly counts. Nearly all "
            "pairs have no sighting, so results should be interpreted cautiously, especially for individual "
            "counties or years.\n"
            "- A p-value shows whether a coefficient differs from zero, not whether it matters: with thousands of "
            "pairs a negligible coefficient can have a small p-value. The 95% confidence interval and the "
            "strength label (negligible below 0.1, weak below 0.3, moderate below 0.5, otherwise strong) help "
            "judge the size.\n"
            "- P-values do not correct for observer bias, repeated measurements, or multiple comparisons."
        )
