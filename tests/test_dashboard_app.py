"""Smoke test that renders every dashboard page against a seeded MongoDB database."""

from __future__ import annotations

import os
import uuid
from datetime import datetime, timedelta, timezone
from pathlib import Path

import pytest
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


def test_every_page_renders_and_filters_cover_temperature_only_data(seeded_database):
    app = AppTest.from_file(str(APP), default_timeout=60).run()

    assert not app.exception
    assert app.sidebar.multiselect[0].options == ["Brașov", "Cluj", "Tulcea"]
    assert app.sidebar.slider[0].value == (2000, 2022)

    for page in app.sidebar.radio[0].options:
        app.sidebar.radio[0].set_value(page).run()
        assert not app.exception, page
        assert not app.error, f"{page}: {[element.value for element in app.error]}"
