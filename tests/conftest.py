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


def resolve_mongo_uri() -> str:
    """Return the test MongoDB URI.

    When MONGO_TEST_URI is set (the test runner sets it), an unreachable MongoDB is a failure, so a broken test
    environment cannot pass silently. When it is not set, the tests that need MongoDB are skipped.
    """
    configured = "MONGO_TEST_URI" in os.environ
    uri = os.getenv("MONGO_TEST_URI", "mongodb://localhost:27018")
    client = MongoClient(uri, serverSelectionTimeoutMS=2000)
    try:
        client.admin.command("ping")
    except ServerSelectionTimeoutError:
        message = "MongoDB test service is unavailable; start it with docker compose -f docker-compose.test.yml up -d"
        if configured:
            pytest.fail(f"{message} (MONGO_TEST_URI={uri})", pytrace=False)
        pytest.skip(message)
    finally:
        client.close()
    return uri


@pytest.fixture
def mongo_uri() -> str:
    """The test MongoDB URI: fails when it is configured but unreachable, skips when it is not configured."""
    return resolve_mongo_uri()
