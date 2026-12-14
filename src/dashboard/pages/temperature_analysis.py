"""Interactive county temperature analysis page.

The page reads the monthly county statistics. The data preparation lives in small functions so it
can be tested without a browser; ``render`` only draws what they return.
"""

from __future__ import annotations

from typing import Any, Iterable

import numpy as np
import pandas as pd
import plotly.express as px
import plotly.graph_objects as go
import streamlit as st


MONTH_NAMES = ["Jan", "Feb", "Mar", "Apr", "May", "Jun", "Jul", "Aug", "Sep", "Oct", "Nov", "Dec"]
UNIT = "°C"
DEFAULT_TREND_COUNTIES = 3
MIN_YEARS_FOR_TREND = 3
REQUIRED_COLUMNS = ("county", "year", "month", "avg_temperature")
MEAN_COLOR = "#e76f51"
BAND_COLOR = "rgba(69, 123, 157, 0.18)"


def prepare_monthly(monthly: pd.DataFrame, years: tuple[int, int] | None = None,
                    counties: Iterable[str] = ()) -> pd.DataFrame:
    """Return valid monthly temperatures for the selected years and counties.

    Rows without a county, year, month in 1–12 or temperature are dropped: a missing temperature
    stays missing and is never read as 0 °C.
    """
    if monthly.empty:
        return monthly.copy()
    frame = monthly[list(REQUIRED_COLUMNS)].copy()
    for column in ("year", "month", "avg_temperature"):
        frame[column] = pd.to_numeric(frame[column], errors="coerce")
    frame = frame.dropna(subset=list(REQUIRED_COLUMNS))
    frame = frame[frame["month"].between(1, 12)]
    if years is not None:
        frame = frame[frame["year"].between(int(years[0]), int(years[1]))]
    counties = list(counties)
    if counties:
        frame = frame[frame["county"].isin(counties)]
    frame = frame.astype({"year": int, "month": int})
    frame["Month"] = frame["month"].map(lambda month: MONTH_NAMES[month - 1])
    return frame.reset_index(drop=True)


def months_per_year(frame: pd.DataFrame) -> pd.Series:
    """Months available in each year for the county with the fewest, so a year is only as complete as its weakest county."""
    if frame.empty:
        return pd.Series(dtype=int)
    per_county = frame.groupby(["year", "county"])["month"].nunique()
    return per_county.groupby("year").min().sort_index()


def complete_years(frame: pd.DataFrame) -> list[int]:
    """Years in which every county in the frame has all twelve months."""
    months = months_per_year(frame)
    return [int(year) for year in months[months == 12].index]


def incomplete_years(frame: pd.DataFrame) -> dict[int, int]:
    """Years with fewer than twelve months for some county, mapped to the months of the weakest county."""
    months = months_per_year(frame)
    return {int(year): int(count) for year, count in months[months < 12].items()}


def yearly_means(frame: pd.DataFrame) -> pd.DataFrame:
    """Yearly mean temperature of each county, for complete years only.

    A partial year would be biased by the months it lacks, for example January to September is warmer
    than the full year.
    """
    columns = ["county", "year", "avg_temperature"]
    keep = frame[frame["year"].isin(complete_years(frame))]
    if keep.empty:
        return pd.DataFrame(columns=columns)
    return keep.groupby(["county", "year"], as_index=False)["avg_temperature"].mean()[columns]


def national_yearly_mean(yearly: pd.DataFrame) -> pd.DataFrame:
    """Mean of the county yearly means for each year."""
    return yearly.groupby("year", as_index=False)["avg_temperature"].mean()


def heatmap_matrix(frame: pd.DataFrame) -> pd.DataFrame:
    """County × month mean temperature over the selected years, warmest county (by annual mean) first."""
    matrix = frame.pivot_table(index="county", columns="Month", values="avg_temperature", aggfunc="mean")
    matrix = matrix.reindex(columns=MONTH_NAMES)
    return matrix.loc[matrix.mean(axis=1).sort_values(ascending=False, kind="stable").index]


def seasonal_pattern(frame: pd.DataFrame) -> pd.DataFrame:
    """Mean, lowest and highest temperature of each calendar month across the years.

    The counties are averaged first, so every year gives one value per month and the band shows how
    much that month varies from year to year, not how much the counties differ.
    """
    per_year = frame.groupby(["year", "month"])["avg_temperature"].mean()
    pattern = per_year.groupby("month").agg(mean="mean", minimum="min", maximum="max", years="count")
    pattern = pattern.reindex(range(1, 13))
    pattern.insert(0, "Month", MONTH_NAMES)
    return pattern.reset_index(drop=True)


def county_distribution_order(yearly: pd.DataFrame) -> list[str]:
    """Counties ordered by the median of their yearly means, warmest first."""
    medians = yearly.groupby("county")["avg_temperature"].median()
    return medians.sort_values(ascending=False, kind="stable").index.tolist()


def trend_slope_per_decade(years: Iterable[float], temperatures: Iterable[float]) -> float | None:
    """Least-squares slope in °C per decade, or None when there are too few years."""
    x = np.asarray(list(years), dtype=float)
    y = np.asarray(list(temperatures), dtype=float)
    if len(x) < MIN_YEARS_FOR_TREND or len(set(x)) < MIN_YEARS_FOR_TREND:
        return None
    return float(np.polyfit(x, y, 1)[0] * 10)


def default_trend_counties(yearly: pd.DataFrame, selected: Iterable[str] = ()) -> list[str]:
    """Counties the trend chart starts with: the sidebar counties, else the three warmest."""
    available = set(yearly["county"])
    chosen = [county for county in selected if county in available]
    if chosen:
        return sorted(chosen)
    return county_distribution_order(yearly)[:DEFAULT_TREND_COUNTIES]


def describe_partial_years(partial: dict[int, int]) -> str:
    """Sentence naming the years left out of the yearly charts."""
    if not partial:
        return ""
    parts = ", ".join(f"{year} ({months} of 12 months)" for year, months in sorted(partial.items()))
    return f"Left out because the year is incomplete: {parts}."


# --- charts ----------------------------------------------------------------------------------


def heatmap_figure(matrix: pd.DataFrame) -> go.Figure:
    """Draw the county by calendar-month heatmap of average temperature."""
    figure = go.Figure(go.Heatmap(
        z=matrix.values, x=MONTH_NAMES, y=matrix.index.tolist(), colorscale="RdYlBu_r",
        colorbar={"title": UNIT}, hovertemplate=f"%{{y}}<br>%{{x}}: %{{z:.1f}} {UNIT}<extra></extra>"))
    figure.update_layout(title=f"Average Temperature by County and Month ({UNIT})", xaxis_title="Month",
                         yaxis_title="County", height=max(320, 22 * len(matrix) + 120))
    figure.update_yaxes(autorange="reversed", type="category")
    return figure


def evolution_figure(yearly: pd.DataFrame, show_national: bool) -> go.Figure:
    """Draw the yearly average temperature per county, with an optional national mean line."""
    figure = px.line(yearly, x="year", y="avg_temperature", color="county", markers=not show_national,
                     title=f"Temperature Evolution Over Time ({UNIT})",
                     labels={"year": "Year", "avg_temperature": f"Average temperature ({UNIT})", "county": "County"})
    if show_national:
        figure.update_traces(opacity=0.25, line={"width": 1}, hovertemplate=f"%{{fullData.name}}, %{{x}}: %{{y:.1f}} {UNIT}<extra></extra>")
        national = national_yearly_mean(yearly)
        figure.add_trace(go.Scatter(x=national["year"], y=national["avg_temperature"], mode="lines+markers",
                                    name="All counties (mean)", line={"color": "#111111", "width": 4},
                                    hovertemplate=f"All counties, %{{x}}: %{{y:.1f}} {UNIT}<extra></extra>"))
        figure.update_layout(showlegend=False)
    figure.update_xaxes(dtick=1 if yearly["year"].nunique() <= 15 else None)
    return figure


def seasonal_figure(pattern: pd.DataFrame) -> go.Figure:
    """Draw the monthly mean temperature with the band between the coldest and the warmest year."""
    figure = go.Figure()
    figure.add_trace(go.Scatter(x=pattern["Month"], y=pattern["maximum"], mode="lines", line={"width": 0},
                                showlegend=False, hoverinfo="skip"))
    figure.add_trace(go.Scatter(x=pattern["Month"], y=pattern["minimum"], mode="lines", line={"width": 0},
                                fill="tonexty", fillcolor=BAND_COLOR, name="Lowest–highest year",
                                hovertemplate=f"%{{x}} lowest: %{{y:.1f}} {UNIT}<extra></extra>"))
    figure.add_trace(go.Scatter(x=pattern["Month"], y=pattern["mean"], mode="lines+markers",
                                line={"color": MEAN_COLOR, "width": 3}, name="Mean over the years",
                                hovertemplate=f"%{{x}}: %{{y:.1f}} {UNIT}<extra></extra>"))
    figure.update_layout(title=f"Monthly Temperature Pattern ({UNIT})", xaxis_title="Month",
                         yaxis_title=f"Temperature ({UNIT})")
    return figure


def distribution_figure(yearly: pd.DataFrame) -> go.Figure:
    """Draw one box of yearly mean temperatures per county, in the order of county_distribution_order."""
    order = county_distribution_order(yearly)
    figure = px.box(yearly, x="county", y="avg_temperature", color="county", points="outliers",
                    category_orders={"county": order}, title=f"County Temperature Comparison ({UNIT})",
                    labels={"county": "County", "avg_temperature": f"Yearly mean temperature ({UNIT})"})
    figure.update_layout(showlegend=False)
    return figure


def trend_figure(yearly: pd.DataFrame, counties: list[str]) -> tuple[go.Figure, dict[str, float | None]]:
    """Yearly means of the chosen counties with a dashed linear trend each, and the slopes in °C per decade."""
    data = yearly[yearly["county"].isin(counties)]
    figure = px.line(data, x="year", y="avg_temperature", color="county", markers=True,
                     title=f"Temperature Trend by County ({UNIT})",
                     labels={"year": "Year", "avg_temperature": f"Average temperature ({UNIT})", "county": "County"})
    colors = {trace.name: trace.line.color for trace in figure.data}
    slopes: dict[str, float | None] = {}
    for county, group in data.groupby("county"):
        slope = trend_slope_per_decade(group["year"], group["avg_temperature"])
        slopes[county] = slope
        if slope is None:
            continue
        fit = np.polyfit(group["year"], group["avg_temperature"], 1)
        years = [group["year"].min(), group["year"].max()]
        figure.add_trace(go.Scatter(x=years, y=[fit[0] * year + fit[1] for year in years], mode="lines",
                                    line={"dash": "dash", "color": colors.get(county)}, showlegend=False,
                                    hovertemplate=f"{county} trend: {slope:+.2f} {UNIT} per decade<extra></extra>"))
    figure.update_xaxes(dtick=1 if data["year"].nunique() <= 15 else None)
    return figure, slopes


def describe_slopes(slopes: dict[str, float | None]) -> str:
    """Format the per-county trend slopes (°C per year) as a comma-separated string, skipping missing slopes."""
    parts = [f"{county} {slope:+.2f}" for county, slope in sorted(slopes.items()) if slope is not None]
    return ", ".join(parts)


# --- page ------------------------------------------------------------------------------------


def render(client: Any, filters: dict[str, Any]) -> None:
    """Render county/month temperature summaries from MongoDB Gold data."""
    raw = client.get_monthly_stats()
    if raw.empty:
        st.info("No monthly temperature statistics are available yet. Run the batch pipeline first.")
        return

    missing = set(REQUIRED_COLUMNS) - set(raw.columns)
    if missing:
        st.error(f"Monthly statistics are missing required fields: {', '.join(sorted(missing))}.")
        return

    sidebar_counties = list(filters.get("counties") or [])
    monthly = prepare_monthly(raw, filters.get("years", (2000, 2026)), sidebar_counties)
    if monthly.empty:
        st.info("No temperature records match the selected counties and year range.")
        return

    matrix = heatmap_matrix(monthly)
    st.plotly_chart(heatmap_figure(matrix), width="stretch")
    st.caption(f"Cell colour is the mean monthly temperature of the county over the selected years, in {UNIT}. "
               "Counties are ordered from warmest to coldest annual mean.")

    yearly = yearly_means(monthly)
    partial_note = describe_partial_years(incomplete_years(monthly))
    if yearly.empty:
        st.info("The yearly charts need at least one complete year (all 12 months) in the selected range. "
                f"{partial_note}".strip())
    else:
        scope = "the selected counties" if sidebar_counties else "all counties, with the national mean in bold"
        st.plotly_chart(evolution_figure(yearly, show_national=not sidebar_counties), width="stretch")
        st.caption(f"Yearly mean temperature ({UNIT}) for {scope}. Each point is the mean of the 12 monthly values. "
                   f"{partial_note or 'Every year in the range is complete.'}")

    pattern = seasonal_pattern(monthly)
    st.plotly_chart(seasonal_figure(pattern), width="stretch")
    st.caption(f"Line: mean temperature ({UNIT}) of each calendar month over the years. Band: the coolest to warmest "
               "year for that month, after averaging the selected counties, so it shows year-to-year variation, "
               "not differences between counties.")

    if yearly.empty:
        return

    st.plotly_chart(distribution_figure(yearly), width="stretch")
    st.caption(f"Each box shows how the yearly mean temperature ({UNIT}) of a county varies over the complete years "
               "of the selected range. Counties are ordered from the highest to the lowest median.")

    counties = sorted(yearly["county"].unique().tolist())
    defaults = default_trend_counties(yearly, sidebar_counties)
    chosen = st.multiselect("Counties for the temperature trend", counties, default=defaults,
                            key="temperature_trend_" + "|".join(counties),
                            help="Starts with the counties selected in the sidebar, or the three warmest. "
                                 "It only changes this chart.")
    if not chosen:
        st.info("Select at least one county to display its temperature trend.")
        return
    figure, slopes = trend_figure(yearly, chosen)
    st.plotly_chart(figure, width="stretch")
    summary = describe_slopes(slopes)
    st.caption(f"Yearly mean temperature ({UNIT}); dashed lines are least-squares linear trends."
               + (f" Slope in {UNIT} per decade: {summary}." if summary else
                  f" At least {MIN_YEARS_FOR_TREND} complete years are needed to fit a trend.")
               + " The slope describes the selected years only; it is not a climate projection.")
