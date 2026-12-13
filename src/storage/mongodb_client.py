"""Read-only MongoDB access helpers used by the dashboard."""

from __future__ import annotations

import os
import time
from datetime import date, datetime
from typing import Any, Callable, TypeVar

import pandas as pd
from pymongo import MongoClient
from pymongo.errors import AutoReconnect, NetworkTimeout, ServerSelectionTimeoutError

T = TypeVar("T")
RETRYABLE_ERRORS = (AutoReconnect, NetworkTimeout, ServerSelectionTimeoutError)
DEFAULT_URI = "mongodb://localhost:27017"


class MongoDBClient:
    """Pooled MongoDB reader with bounded retries for transient connection errors.

    The connection string is the ``connection_string`` argument, else the ``MONGO_URI``
    environment variable, else ``mongodb://localhost:27017``. Reads share one connection pool
    of at most 50 connections. A read that fails with a connection error is attempted three
    times, with 0.2 s and 0.4 s pauses between attempts. Each attempt waits up to 5 s for a
    server, so an unreachable MongoDB raises after about 16 s.
    """

    def __init__(self, connection_string: str | None = None, database: str = "bigdata"):
        """Open a pooled client for the database; the URI comes from the argument, MONGO_URI or the localhost default."""
        # Argument first, then the environment, then the localhost default.
        uri = connection_string or os.getenv("MONGO_URI", DEFAULT_URI)
        self._client = MongoClient(
            uri,
            # The driver retries a failed read once; _retry adds longer pauses on top for transient outages.
            retryReads=True,
            serverSelectionTimeoutMS=5000,
            connectTimeoutMS=5000,
            maxPoolSize=50,
        )
        self._database = self._client[database]

    def close(self) -> None:
        """Close the connection pool."""
        self._client.close()

    def __enter__(self) -> MongoDBClient:
        """Return the client so it can be used in a with statement."""
        return self

    def __exit__(self, *_: object) -> None:
        """Close the connection pool when the with block ends."""
        self.close()

    def _retry(self, operation: Callable[[], T], attempts: int = 3) -> T:
        """Run a read, retrying connection errors with a doubling pause (0.2 s, 0.4 s) and re-raising the last error."""
        for attempt in range(attempts):
            try:
                return operation()
            except RETRYABLE_ERRORS:
                if attempt == attempts - 1:
                    raise
                # Exponential backoff: 0.2 s after the first failure, 0.4 s after the second.
                time.sleep(0.2 * (2**attempt))
        raise RuntimeError("Retry loop exited unexpectedly")

    def _frame(self, collection: str, query: dict[str, Any], sort: list[tuple[str, int]] | None = None,
               limit: int = 0) -> pd.DataFrame:
        """Query a collection (without the _id field) and return the documents as a DataFrame; sort and limit are optional."""
        def read() -> list[dict[str, Any]]:
            """Run the query and return all matching documents."""
            # Hide MongoDB's internal _id so it never reaches the DataFrame.
            cursor = self._database[collection].find(query, {"_id": 0})
            if sort:
                cursor = cursor.sort(sort)
            if limit:
                cursor = cursor.limit(limit)
            return list(cursor)

        return pd.DataFrame(self._retry(read))

    def get_monthly_stats(self, county: str | None = None, year: int | None = None,
                          month: int | None = None) -> pd.DataFrame:
        """Return monthly statistics, optionally for one county, year and month, ordered by year, month and county."""
        query: dict[str, Any] = {}
        if county is not None:
            query["county"] = county
        if year is not None:
            query["year"] = int(year)
        if month is not None:
            query["month"] = int(month)
        return self._frame("monthly_statistics", query, [("year", 1), ("month", 1), ("county", 1)])

    def get_observations(self, county: str | None = None,
                         year_range: tuple[int, int] | None = None) -> pd.DataFrame:
        """Return observations, optionally for one county and an inclusive year range, ordered by date."""
        query: dict[str, Any] = {}
        if county is not None:
            query["county"] = county
        if year_range is not None:
            start, end = year_range
            query["year"] = {"$gte": int(start), "$lte": int(end)}
        return self._frame("observations", query, [("observed_on", 1)])

    def get_correlations(self, group_type: str | None = None) -> pd.DataFrame:
        """Return the correlation rows, optionally of one group type (county, year or overall)."""
        query = {"group_type": group_type} if group_type is not None else {}
        return self._frame("correlations", query, [("group_type", 1), ("group_value", 1)])

    def get_realtime_stats(self, county: str | None = None) -> dict[str, Any] | list[dict[str, Any]] | None:
        """Return the real-time statistics of one county (a dict, or None), or a list for all counties sorted by name."""
        collection = self._database["realtime_statistics"]

        def read():
            """Run the query and return the document or documents."""
            if county is not None:
                return collection.find_one({"county": county}, {"_id": 0})
            return list(collection.find({}, {"_id": 0}).sort("county", 1))

        return self._retry(read)

    def get_latest_observations(
        self,
        limit: int = 20,
        realtime_only: bool = False,
        since: datetime | None = None,
        counties: list[str] | None = None,
    ) -> pd.DataFrame:
        """Return newest observations, optionally limited to streaming events and filters."""
        if limit < 0:
            raise ValueError("limit must be non-negative")
        query: dict[str, Any] = {}
        if realtime_only:
            query["realtime_counted"] = True
        if since is not None:
            query["timestamp"] = {"$gte": since}
        if counties:
            query["county"] = {"$in": counties}
        # Streaming events are ordered by arrival time, historical observations by sighting date.
        sort_field = "timestamp" if realtime_only or since is not None else "observed_on"
        return self._frame("observations", query, [(sort_field, -1)], limit)

    def count_stream_observations(self, since: datetime | None = None,
                                  counties: list[str] | None = None) -> int:
        """Count first-seen streaming observations, optionally since a UTC time."""
        # realtime_counted marks events counted once by the stream, so replays are not counted twice.
        query: dict[str, Any] = {"realtime_counted": True}
        if since is not None:
            query["timestamp"] = {"$gte": since}
        if counties:
            query["county"] = {"$in": counties}
        return self._retry(lambda: self._database["observations"].count_documents(query))

    def get_observation_count_by_county(self) -> pd.DataFrame:
        """Count the observations of every county, sorted by county name."""
        def aggregate():
            """Run the aggregation and return the rows."""
            return list(self._database["observations"].aggregate([
                {"$group": {"_id": "$county", "observation_count": {"$sum": 1}}},
                {"$project": {"_id": 0, "county": "$_id", "observation_count": 1}},
                {"$sort": {"county": 1}},
            ]))

        return pd.DataFrame(self._retry(aggregate))

    def get_available_counties(self) -> list[str]:
        """Return counties that have observations or monthly temperature statistics."""
        def read():
            """Collect the counties found in observations and monthly statistics."""
            counties = set(self._database["observations"].distinct("county"))
            counties.update(self._database["monthly_statistics"].distinct("county"))
            return sorted(value for value in counties if value)

        return self._retry(read)

    def get_year_range(self) -> tuple[int, int] | None:
        """Return the first and last year covered by observations or monthly statistics."""
        def read():
            """Aggregate the first and last year of both collections."""
            years = []
            for collection in ("observations", "monthly_statistics"):
                years.extend(self._database[collection].aggregate([
                    {"$match": {"year": {"$ne": None}}},
                    {"$group": {"_id": None, "first": {"$min": "$year"}, "last": {"$max": "$year"}}},
                ]))
            return years

        # A collection without years returns no group; ignore it.
        bounds = [item for item in self._retry(read) if item.get("first") is not None and item.get("last") is not None]
        if not bounds:
            return None
        return int(min(item["first"] for item in bounds)), int(max(item["last"] for item in bounds))

    def get_date_range(self) -> tuple[str, str]:
        """Return the first and last observation dates as ISO strings, or two empty strings when there are no observations."""
        def read():
            """Aggregate the minimum and maximum observation date."""
            return list(self._database["observations"].aggregate([
                {"$group": {"_id": None, "minimum": {"$min": "$observed_on"},
                            "maximum": {"$max": "$observed_on"}}}
            ]))

        rows = self._retry(read)
        if not rows or rows[0]["minimum"] is None or rows[0]["maximum"] is None:
            return "", ""

        def iso(value: date | datetime | Any) -> str:
            """Format a date or datetime as an ISO date string."""
            return value.date().isoformat() if isinstance(value, datetime) else value.isoformat()

        return iso(rows[0]["minimum"]), iso(rows[0]["maximum"])

    def get_collection_stats(self) -> dict[str, int]:
        """Return the document count of each serving collection."""
        names = ("observations", "monthly_statistics", "correlations", "realtime_statistics")
        return self._retry(lambda: {name: self._database[name].count_documents({}) for name in names})
