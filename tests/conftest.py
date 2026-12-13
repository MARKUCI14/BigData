"""Shared Spark and MongoDB fixtures for the processing and integration tests."""

from __future__ import annotations

import json
import os

import pytest
from pymongo import MongoClient
from pymongo.errors import ServerSelectionTimeoutError
from pyspark.sql import SparkSession


@pytest.fixture(scope="session")
def spark() -> SparkSession:
    session = (
        SparkSession.builder.master("local[*]")
        .appName("clouded-apollo-unit-tests")
        .config("spark.ui.enabled", "false")
        .config("spark.sql.shuffle.partitions", "2")
        .config("spark.sql.session.timeZone", "UTC")
        .getOrCreate()
    )
    session.sparkContext.setLogLevel("ERROR")
    yield session
    session.stop()


@pytest.fixture
def county_mapping_file(tmp_path):
    """A small county mapping: Brașov and Cluj with their ASCII and diacritic spellings."""
    mapping = tmp_path / "county_mapping.json"
    mapping.write_text(json.dumps({
        "county_mapping": {"brasov": "Brașov", "brașov": "Brașov", "cluj": "Cluj"},
        "canonical_counties": ["Brașov", "Cluj"],
    }), encoding="utf-8")
    return mapping


@pytest.fixture
def write_parquet(spark, tmp_path):
    """Write a small synthetic Bronze dataset: ``write(rows, schema, name="bronze")`` returns its path."""

    def write(rows, schema, name="bronze"):
        path = tmp_path / name
        spark.createDataFrame(rows, schema).write.parquet(str(path))
        return path

    return write


@pytest.fixture
def mongo_uri() -> str:
    """Return the test MongoDB URI, or skip when the test service is not running."""
    uri = os.getenv("MONGO_TEST_URI", "mongodb://localhost:27018")
    client = MongoClient(uri, serverSelectionTimeoutMS=2000)
    try:
        client.admin.command("ping")
    except ServerSelectionTimeoutError:
        pytest.skip("MongoDB test service is unavailable; start it with docker compose -f docker-compose.test.yml up -d")
    finally:
        client.close()
    return uri
