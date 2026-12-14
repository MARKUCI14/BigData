"""Tests for the dashboard entry point: navigation, header, filters, footer and empty states."""

from __future__ import annotations

import os
import uuid
from datetime import datetime, timedelta, timezone
from pathlib import Path

import pytest
import streamlit as st
from pymongo import MongoClient
from pymongo.errors import ServerSelectionTimeoutError
from streamlit.testing.v1 import AppTest


APP = Path(__file__).resolve().parents[1] / "src" / "dashboard" / "app.py"
pytestmark = pytest.mark.integration


def _seed(database) -> None:
    now = datetime.now(timezone.utc)
    database.observations.insert_many([
        {"observation_id": 1, "county": "Brașov", "year": 2021, "month": 6, "latitude": 45.6, "longitude": 25.6,
         "observed_on": datetime(2021, 6, 3, tzinfo=timezone.utc), "source": "batch"},
        {"observation_id": 2, "county": "Cluj", "year": 2022, "month": 5, "latitude": 46.8, "longitude": 23.6,
         "observed_on": datetime(2022, 5, 9, tzinfo=timezone.utc), "source": "stream",
         "timestamp": now - timedelta(minutes=1), "realtime_counted": True},
    ])
    database.monthly_statistics.insert_many([
        {"county": county, "year": year, "month": month, "avg_temperature": month * 2.0 + (year - 2010) * 0.1,
         "observation_count": int((county, year, month) in {("Brașov", 2021, 6), ("Cluj", 2022, 5)})}
        for county in ("Brașov", "Cluj", "Tulcea") for year in (2000, 2021, 2022) for month in range(1, 13)
    ])
    database.realtime_statistics.insert_one(
        {"county": "Cluj", "total_observations": 1, "last_updated": now, "recent_observations": []}
    )


@pytest.fixture
def dashboard_mongo_uri() -> str:
    uri = os.getenv("MONGO_TEST_URI", "mongodb://localhost:27018")
    client = MongoClient(uri, serverSelectionTimeoutMS=2000)
    try:
        client.admin.command("ping")
    except ServerSelectionTimeoutError:
        pytest.skip("MongoDB test service is unavailable; start it with docker compose -f docker-compose.test.yml up -d")
    finally:
        client.close()
    return uri


@pytest.fixture
def seeded_database(dashboard_mongo_uri, monkeypatch):
    mongo_uri = dashboard_mongo_uri
    name = f"bigdata_dashboard_{uuid.uuid4().hex}"
    client = MongoClient(mongo_uri, serverSelectionTimeoutMS=5000)
    _seed(client[name])
    monkeypatch.setenv("MONGO_URI", mongo_uri)
    monkeypatch.setenv("MONGO_DATABASE", name)
    try:
        yield name
    finally:
        client.drop_database(name)
        client.close()


@pytest.fixture(autouse=True)
def fresh_client_cache():
    """The dashboard caches one MongoDB client per process; every test needs its own."""
    st.cache_resource.clear()
    yield
    st.cache_resource.clear()


def _text(elements) -> str:
    return " ".join(element.value for element in elements)


def test_the_default_page_shows_the_header_sources_and_footer(seeded_database):
    app = AppTest.from_file(str(APP), default_timeout=60).run()

    assert not app.exception
    assert [title.value for title in app.title] == ["Clouded Apollo (Parnassius mnemosyne) in Romania"]
    assert "reported sightings, not population size" in _text(app.markdown)
    captions = _text(app.caption)
    assert "[iNaturalist](https://www.inaturalist.org/pages/about)" in captions
    assert "[Copernicus Climate Data Store](https://climate.copernicus.eu/climate-data-store)" in captions
    assert "not population estimates" in captions
    assert "Team work dream work" in captions
    for member in ("Alixandrescu Elena-Adina", "Faur Ucu-Mihai", "Gergely Kinga",
                   "Portik Márk-Krisztián", "Zoltáni Szabolcs"):
        assert member in captions
    assert [header.value for header in app.header] == ["📊 Historical Analysis"]


def test_the_page_settings_are_applied_before_anything_else(seeded_database, monkeypatch):
    calls = []
    original = st.set_page_config

    def record(*args, **kwargs):
        calls.append(kwargs)
        return original(*args, **kwargs)

    monkeypatch.setattr(st, "set_page_config", record)
    AppTest.from_file(str(APP), default_timeout=60).run()

    assert calls == [{"page_title": "Clouded Apollo Analytics", "page_icon": "🦋", "layout": "wide"}]


def test_the_sidebar_filters_are_filled_from_mongodb_and_there_is_no_second_navigation(seeded_database):
    app = AppTest.from_file(str(APP), default_timeout=60).run()

    assert app.sidebar.multiselect[0].options == ["Brașov", "Cluj", "Tulcea"]  # Tulcea has temperatures only
    assert app.sidebar.slider[0].value == (2000, 2022)
    assert len(app.sidebar.radio) == 0


def _collect_navigation():
    import streamlit as st

    from src.dashboard import app as dashboard

    st.session_state["navigation"] = [
        (page.title, page.icon, page.url_path) for page in dashboard.build_pages()
    ]


def test_the_navigation_lists_the_four_sections_in_order():
    from src.dashboard import app as dashboard

    app = AppTest.from_function(_collect_navigation, default_timeout=30).run()

    assert not app.exception
    assert app.session_state["navigation"] == [
        ("Historical Analysis", "📊", ""),  # the default page is served at the root URL
        ("Temperature Analysis", "🌡️", "temperature-analysis"),
        ("Correlation Analysis", "🔗", "correlation-analysis"),
        ("Real-Time Monitoring", "📡", "real-time-monitoring"),
    ]
    assert [f"{icon} {title}" for title, icon, _ in app.session_state["navigation"]] == list(dashboard.PAGE_TITLES)


def test_the_sidebar_filters_reach_the_page(seeded_database):
    app = AppTest.from_file(str(APP), default_timeout=60).run()
    assert [metric.value for metric in app.metric][:2] == ["1", "1"]  # the one historical sighting

    app.sidebar.multiselect[0].set_value(["Cluj"]).run()
    assert "Only live stream events" in app.info[0].value  # Cluj only has a streamed event

    app.sidebar.multiselect[0].set_value([]).run()
    app.sidebar.slider[0].set_value((2000, 2020)).run()
    assert app.info[0].value == "No observations are available for the selected year range."
    assert not app.exception


def _render_one_page(function_name: str):
    import streamlit as st

    from src.dashboard import app as dashboard

    st.session_state["dashboard_context"] = dashboard.load_context()
    st.session_state["dashboard_filters"] = {"counties": [], "years": (2000, 2022)}
    getattr(dashboard, function_name)()


@pytest.mark.parametrize(("function_name", "header"), [
    ("historical_page", "📊 Historical Analysis"),
    ("temperature_page", "🌡️ Temperature Analysis"),
    ("correlation_page", "🔗 Correlation Analysis"),
    ("realtime_page", "📡 Real-Time Monitoring"),
])
def test_every_page_renders_against_seeded_data(seeded_database, function_name, header):
    app = AppTest.from_function(_render_one_page, args=(function_name,), default_timeout=60).run()

    assert not app.exception, function_name
    assert not app.error, f"{function_name}: {[element.value for element in app.error]}"
    assert [element.value for element in app.header] == [header]


def test_an_empty_database_gives_an_informative_message_on_every_page(monkeypatch, dashboard_mongo_uri):
    name = f"bigdata_dashboard_empty_{uuid.uuid4().hex}"
    monkeypatch.setenv("MONGO_URI", dashboard_mongo_uri)
    monkeypatch.setenv("MONGO_DATABASE", name)

    app = AppTest.from_file(str(APP), default_timeout=60).run()

    assert not app.exception
    assert "MongoDB is connected, but no observation or temperature data is available yet." in app.info[0].value
    assert app.sidebar.multiselect[0].options == []
    assert [title.value for title in app.title] == ["Clouded Apollo (Parnassius mnemosyne) in Romania"]


def test_an_unreachable_mongodb_shows_a_warning_instead_of_failing(monkeypatch):
    monkeypatch.setenv("MONGO_URI", "mongodb://localhost:1/?serverSelectionTimeoutMS=100&connectTimeoutMS=100")
    monkeypatch.setenv("MONGO_DATABASE", "unreachable")

    app = AppTest.from_file(str(APP), default_timeout=60).run()

    assert not app.exception
    assert "MongoDB is not available yet" in app.warning[0].value
    assert "Connection detail" in app.warning[0].value
    assert "Team work dream work" in _text(app.caption)  # the footer still shows
