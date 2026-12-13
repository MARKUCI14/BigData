"""Clouded Apollo analytics dashboard entry point."""

from __future__ import annotations

import os
from dataclasses import dataclass, field
from datetime import datetime
from typing import Any, Callable

import streamlit as st

# Imports differ by launch location: from the repository root the package is src.*, in the Docker image it is top-level.
try:
    from src.storage.mongodb_client import MongoDBClient
    from src.dashboard.pages.historical_analysis import render as render_historical_analysis
    from src.dashboard.pages.temperature_analysis import render as render_temperature_analysis
    from src.dashboard.pages.correlation_analysis import render as render_correlation_analysis
    from src.dashboard.pages.realtime_monitoring import render as render_realtime_monitoring
except ModuleNotFoundError:  # Docker image can also expose storage as a top-level package.
    from storage.mongodb_client import MongoDBClient
    from dashboard.pages.historical_analysis import render as render_historical_analysis
    from dashboard.pages.temperature_analysis import render as render_temperature_analysis
    from dashboard.pages.correlation_analysis import render as render_correlation_analysis
    from dashboard.pages.realtime_monitoring import render as render_realtime_monitoring


PROJECT_TITLE = "Clouded Apollo (Parnassius mnemosyne) in Romania"
DESCRIPTION = (
    "Explore reported Clouded Apollo observations alongside county-level environmental "
    "temperatures. Observation records describe reported sightings, not population size."
)
SOURCES = (
    "Data sources: [iNaturalist](https://www.inaturalist.org/pages/about) observations · "
    "[Copernicus Climate Data Store](https://climate.copernicus.eu/climate-data-store) temperatures. "
    "Counts are reported sightings, not population estimates."
)
SLOGAN = "Team work dream work"
TEAM = (
    "Alixandrescu Elena-Adina",
    "Faur Ucu-Mihai",
    "Gergely Kinga",
    "Portik Márk-Krisztián",
    "Zoltáni Szabolcs",
)
PAGE_TITLES = (
    "📊 Historical Analysis",
    "🌡️ Temperature Analysis",
    "🔗 Correlation Analysis",
    "📡 Real-Time Monitoring",
)


@dataclass
class DashboardContext:
    """What the pages need: the client, the filter options and why data may be missing."""

    client: MongoDBClient | None = None
    connection_error: str | None = None
    counties: list[str] = field(default_factory=list)
    first_year: int = 2000
    last_year: int = field(default_factory=lambda: datetime.now().year)


@st.cache_resource
def get_mongodb_client() -> MongoDBClient:
    """Create one pooled MongoDB client per Streamlit server process."""
    return MongoDBClient(database=os.getenv("MONGO_DATABASE", "bigdata"))


def load_context() -> DashboardContext:
    """Connect to MongoDB and read the values that populate the sidebar filters."""
    context = DashboardContext()
    try:
        context.client = get_mongodb_client()
        context.counties = context.client.get_available_counties()
        year_range = context.client.get_year_range()
        if year_range is not None:
            context.first_year, context.last_year = year_range
    # Any failure is stored and shown by show_page as a warning.
    except Exception as exc:  # Keep the app usable while MongoDB is starting or empty.
        context.connection_error = str(exc)
    return context


def show_page(title: str, render: Callable[[Any, dict[str, Any]], None], name: str) -> None:
    """Show one page, or explain why there is no data to show."""
    context: DashboardContext = st.session_state["dashboard_context"]
    st.header(title)
    if context.connection_error:
        st.warning(
            "MongoDB is not available yet. Start the database service to load dashboard data. "
            f"Connection detail: {context.connection_error}"
        )
    elif context.client is not None and not context.counties:
        st.info(
            "MongoDB is connected, but no observation or temperature data is available yet. "
            "Run the batch pipeline or wait for the mongodb-seed service to finish."
        )
    elif context.client is not None:
        try:
            render(context.client, st.session_state["dashboard_filters"])
        except Exception as exc:
            st.error(f"Could not load {name}: {exc}")


def historical_page() -> None:
    """Render the Historical Analysis page."""
    show_page(PAGE_TITLES[0], render_historical_analysis, "historical analysis")


def temperature_page() -> None:
    """Render the Temperature Analysis page."""
    show_page(PAGE_TITLES[1], render_temperature_analysis, "temperature analysis")


def correlation_page() -> None:
    """Render the Correlation Analysis page."""
    show_page(PAGE_TITLES[2], render_correlation_analysis, "correlation analysis")


def realtime_page() -> None:
    """Render the Real-Time Monitoring page."""
    show_page(PAGE_TITLES[3], render_realtime_monitoring, "real-time monitoring")


def build_pages() -> list[Any]:
    """The four analytical sections, in navigation order."""
    entries = (
        (historical_page, "Historical Analysis", "📊", "historical-analysis"),
        (temperature_page, "Temperature Analysis", "🌡️", "temperature-analysis"),
        (correlation_page, "Correlation Analysis", "🔗", "correlation-analysis"),
        (realtime_page, "Real-Time Monitoring", "📡", "real-time-monitoring"),
    )
    return [
        st.Page(function, title=title, icon=icon, url_path=url_path, default=(position == 0))
        for position, (function, title, icon, url_path) in enumerate(entries)
    ]


def render_sidebar_filters(context: DashboardContext) -> None:
    """Show the global filters under the navigation and share their values with the pages."""
    with st.sidebar:
        st.subheader("Global filters")
        selected_counties = st.multiselect("County", context.counties, default=[], key="filter_counties")
        first_year, last_year = context.first_year, context.last_year
        if first_year > last_year:
            first_year, last_year = last_year, first_year
        if first_year == last_year:
            last_year += 1
        selected_years = st.slider(
            "Year range",
            min_value=first_year,
            max_value=last_year,
            value=(first_year, last_year),
            key="filter_years",
        )
    st.session_state["dashboard_filters"] = {
        "counties": selected_counties,
        "years": selected_years,
    }


def main() -> None:
    """Configure the page, load the shared filter context and run the selected page."""
    st.set_page_config(
        page_title="Clouded Apollo Analytics",
        page_icon="🦋",
        layout="wide",
    )
    st.title(PROJECT_TITLE)
    st.write(DESCRIPTION)
    st.caption(SOURCES)

    context = load_context()
    st.session_state["dashboard_context"] = context
    navigation = st.navigation(build_pages())
    render_sidebar_filters(context)
    navigation.run()

    st.divider()
    st.caption(f"{SLOGAN} · Clouded Apollo Big Data project · {' · '.join(TEAM)}")


if __name__ == "__main__":  # Streamlit runs the entry point as __main__.
    main()
