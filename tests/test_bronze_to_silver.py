"""Tests for Bronze observation standardization and quality flags."""

from __future__ import annotations

import json

import pytest

from src.processing.bronze_to_silver_observations import (
    deduplicate_observations,
    load_county_mapping,
    standardize_county,
    transform_observations,
)

SCHEMA = (
    "id long, observed_on string, latitude string, longitude string, county string, "
    "ingestion_timestamp string, source_file string"
)


@pytest.fixture
def write_bronze(write_parquet):
    """Write synthetic Bronze observations (the schema above) and return their path."""
    return lambda rows, name="bronze": write_parquet(rows, SCHEMA, name)


def _row(row_id=1, observed_on="2022-04-12", latitude="45.9", longitude="25.0", county="Cluj",
         ingested="2022-01-01", source="o.csv"):
    return (row_id, observed_on, latitude, longitude, county, ingested, source)


@pytest.fixture
def silver(spark, tmp_path, write_bronze, county_mapping_file):
    """Run the transformation on ``rows``; return the summary and the Silver rows ordered by id (null ids last)."""
    runs = []

    def run(rows, **options):
        runs.append(len(runs))
        destination = tmp_path / f"silver_{len(runs)}"
        summary = transform_observations(write_bronze(rows, f"bronze_{len(runs)}"), destination,
                                         county_mapping_file, spark=spark, **options)
        collected = spark.read.parquet(str(destination)).collect()
        return summary, sorted(collected, key=lambda row: (row.id is None, row.id or 0, row.latitude or 0))

    return run


def test_silver_standardizes_counties_validates_coordinates_dates_and_duplicates(spark, tmp_path):
    mapping = tmp_path / "county_mapping.json"
    mapping.write_text(json.dumps({
        "county_mapping": {"brasov": "Brașov", "cluj": "Cluj"},
        "canonical_counties": ["Brașov", "Cluj"],
    }), encoding="utf-8")
    bronze_path = tmp_path / "bronze"
    rows = [
        (1, "2022-04-12", "45.0", "25.0", " brasov ", "2022-04-13", "observations.csv"),
        (1, "2022-04-12", "45.1", "25.1", "Brașov", "2022-04-14", "observations.csv"),
        (2, "2022-05-20", "50.0", "25.0", "cluj", "2022-05-21", "observations.csv"),
        (3, "not-a-date", "46.0", "24.0", "Cluj", "2022-05-21", "observations.csv"),
        (4, "2022-06-01", "46.0", "24.0", "   ", "2022-06-02", "observations.csv"),
    ]
    schema = "id long, observed_on string, latitude string, longitude string, county string, ingestion_timestamp string, source_file string"
    spark.createDataFrame(rows, schema).write.parquet(str(bronze_path))

    summary = transform_observations(bronze_path, tmp_path / "silver", mapping, spark=spark)

    assert summary["input_rows"] == 5
    assert summary["output_rows"] == 2
    assert summary["invalid_date_rows"] == 1
    assert summary["missing_county_rows"] == 1
    assert summary["duplicate_rows"] == 1
    result = spark.read.parquet(str(tmp_path / "silver")).orderBy("id").collect()
    assert result[0].county == "Brașov"
    assert (result[0].year, result[0].month, result[0].day) == (2022, 4, 12)
    assert result[0].coordinates_validated is True
    assert result[1].county == "Cluj"
    assert result[1].coordinates_validated is False



def test_cedilla_spellings_map_to_the_canonical_county(spark, tmp_path, county_mapping_file, write_bronze):
    mapping = county_mapping_file
    bronze = write_bronze([
        (1, "2022-04-12", "45.0", "25.0", "Braşov", "2022-04-13", "o.csv"),  # cedilla ş (U+015F)
        (2, "2022-04-13", "45.0", "25.0", "BRAŞOV", "2022-04-13", "o.csv"),
        (3, "2022-04-14", "45.0", "25.0", "Brașov", "2022-04-13", "o.csv"),  # comma-below ș (U+0219)
    ])

    transform_observations(bronze, tmp_path / "silver", mapping, spark=spark)

    result = spark.read.parquet(str(tmp_path / "silver")).collect()
    assert {row.county for row in result} == {"Brașov"}
    assert all(row.county_validated for row in result)


def test_unknown_counties_are_kept_but_flagged(spark, tmp_path, county_mapping_file, write_bronze):
    mapping = county_mapping_file
    bronze = write_bronze([
        (1, "2022-04-12", "45.0", "25.0", "Cluj", "2022-04-13", "o.csv"),
        (2, "2022-04-13", "45.0", "25.0", "Atlantis", "2022-04-13", "o.csv"),
    ])

    summary = transform_observations(bronze, tmp_path / "silver", mapping, spark=spark)

    assert summary["output_rows"] == 2
    flags = {row.id: row.county_validated for row in spark.read.parquet(str(tmp_path / "silver")).collect()}
    assert flags == {1: True, 2: False}


def test_rerun_replaces_existing_silver_output(spark, tmp_path, county_mapping_file, write_bronze):
    mapping = county_mapping_file
    silver = tmp_path / "silver"

    first = write_bronze([
        (1, "2021-05-10", "45.0", "25.0", "Cluj", "2022-01-01", "o.csv"),
        (2, "2022-06-11", "45.0", "25.0", "Cluj", "2022-01-01", "o.csv"),
    ], name="bronze_first")
    transform_observations(first, silver, mapping, spark=spark)
    transform_observations(first, silver, mapping, spark=spark)
    assert spark.read.parquet(str(silver)).count() == 2

    second = write_bronze([(3, "2023-07-12", "45.0", "25.0", "Cluj", "2023-01-01", "o.csv")], name="bronze_second")
    transform_observations(second, silver, mapping, spark=spark)
    assert {p.name for p in silver.glob("year=*")} == {"year=2023"}
    assert [row.id for row in spark.read.parquet(str(silver)).collect()] == [3]


def test_dry_run_reports_metrics_without_writing(spark, tmp_path, county_mapping_file, write_bronze):
    mapping = county_mapping_file
    bronze = write_bronze([(1, "2022-04-12", "45.0", "25.0", "Cluj", "2022-04-13", "o.csv")])

    summary = transform_observations(bronze, tmp_path / "silver", mapping, dry_run=True, spark=spark)

    assert (summary["input_rows"], summary["output_rows"]) == (1, 1)
    assert not (tmp_path / "silver").exists()


# --- county standardization ---------------------------------------------------------------------------


def test_standardize_county_renames_the_legacy_column_and_cleans_the_values(spark):
    frame = spark.createDataFrame(
        [(1, " CLUJ "), (2, "brasov"), (3, "Atlantis "), (4, "   "), (5, None)],
        "id long, place_county_name string",
    )

    result = standardize_county(frame, {"brasov": "Brașov", "cluj": "Cluj"})

    assert "place_county_name" not in result.columns
    assert {row.id: row.county for row in result.collect()} == {
        1: "Cluj", 2: "Brașov", 3: "Atlantis", 4: None, 5: None}  # unknown names are trimmed, blanks become null


def test_standardize_county_needs_a_county_column(spark):
    with pytest.raises(ValueError, match="county"):
        standardize_county(spark.createDataFrame([(1,)], "id long"), {})


def test_the_mapping_file_is_normalized_and_validated(tmp_path):
    mapping = tmp_path / "mapping.json"
    mapping.write_text(json.dumps({"county_mapping": {" Braşov ": "Brașov"}, "canonical_counties": ["Brașov"]}),
                       encoding="utf-8")
    aliases, canonical = load_county_mapping(mapping)
    assert aliases == {"brașov": "Brașov"}  # trimmed, cedilla replaced by comma-below, lower-cased
    assert canonical == ["Brașov"]

    mapping.write_text(json.dumps({"county_mapping": {}, "canonical_counties": []}), encoding="utf-8")
    with pytest.raises(ValueError, match="must define county_mapping and canonical_counties"):
        load_county_mapping(mapping)


def test_bronze_without_the_required_columns_is_rejected(spark, tmp_path, county_mapping_file, write_parquet):
    bronze = write_parquet([(1, "2022-04-12")], "id long, observed_on string")
    with pytest.raises(ValueError, match="missing columns: latitude, longitude"):
        transform_observations(bronze, tmp_path / "silver", county_mapping_file, spark=spark)


# --- coordinate validation ----------------------------------------------------------------------------


def _validated(silver, cases):
    """Run the cases (label, latitude, longitude) and return the coordinates_validated flag per label."""
    rows = [_row(index, latitude=lat, longitude=lon) for index, (_, lat, lon) in enumerate(cases)]
    summary, result = silver(rows)
    assert summary["output_rows"] == len(cases)  # an invalid coordinate flags the row, it never drops it
    return {cases[row.id][0]: row.coordinates_validated for row in result}


def test_points_inside_the_bounding_box_are_valid_including_its_edges(silver):
    flags = _validated(silver, [
        ("centre", "45.9", "25.0"), ("south edge", "43.5", "25"), ("north edge", "48.5", "25"),
        ("west edge", "45", "20.0"), ("east edge", "45", "30.5")])
    assert all(flags.values()), flags


def test_points_just_outside_the_bounding_box_are_invalid(silver):
    flags = _validated(silver, [
        ("south", "43.49", "25"), ("north", "48.51", "25"), ("west", "45", "19.99"), ("east", "45", "30.51"),
        ("null island", "0", "0"), ("swapped", "25.0", "45.9")])
    assert not any(flags.values()), flags


def test_missing_and_non_numeric_coordinates_are_invalid_but_kept(silver):
    flags = _validated(silver, [("no latitude", None, "25"), ("no longitude", "45", None),
                                ("text", "abc", "25"), ("empty", "", "")])
    assert not any(flags.values()), flags


def test_the_check_is_a_bounding_box_not_the_national_border(silver):
    # Ruse, Bulgaria, lies inside the rectangle, so it passes: the flag cannot tell neighbouring countries apart.
    assert _validated(silver, [("Ruse, Bulgaria", "43.85", "25.95")]) == {"Ruse, Bulgaria": True}


# --- duplicate removal --------------------------------------------------------------------------------


def test_the_earliest_ingestion_wins_a_duplicate(silver):
    summary, rows = silver([_row(1, latitude="46.0", ingested="2022-02-01"),
                            _row(1, latitude="45.0", ingested="2022-01-01")])
    assert (summary["duplicate_rows"], summary["output_rows"]) == (1, 1)
    assert rows[0].latitude == 45.0


def test_ties_are_broken_by_the_remaining_columns_whatever_the_input_order(silver):
    first = _row(1, latitude="46.0", source="b.csv")
    second = _row(1, latitude="45.0", source="a.csv")
    assert silver([first, second])[1][0].latitude == 45.0
    assert silver([second, first])[1][0].latitude == 45.0


def test_three_copies_of_an_id_count_as_two_duplicates(silver):
    summary, rows = silver([_row(1, ingested="2022-01-01"), _row(1, ingested="2022-01-02"),
                            _row(1, ingested="2022-01-03"), _row(2)])
    assert (summary["duplicate_rows"], summary["output_rows"]) == (2, 2)
    assert [row.id for row in rows] == [1, 2]


def test_rows_without_an_id_are_never_treated_as_duplicates(silver):
    summary = silver([_row(None, latitude="45.1"), _row(None, latitude="45.2"), _row(5)])[0]
    assert (summary["duplicate_rows"], summary["output_rows"]) == (0, 3)


def test_deduplicate_observations_returns_the_frame_and_the_number_of_duplicates(spark):
    frame = spark.createDataFrame([(1, "b"), (1, "a"), (2, "c")], "id long, ingestion_timestamp string")
    unique, duplicates = deduplicate_observations(frame)
    assert duplicates == 1
    assert unique.columns == ["id", "ingestion_timestamp"]  # the helper rank column is removed
    assert sorted((row.id, row.ingestion_timestamp) for row in unique.collect()) == [(1, "a"), (2, "c")]


def test_deduplication_still_works_when_no_ordering_column_exists(spark):
    unique, duplicates = deduplicate_observations(spark.createDataFrame([(1,), (1,), (2,)], "id long"))
    assert (unique.count(), duplicates) == (2, 1)


# --- dates --------------------------------------------------------------------------------------------


def test_year_month_and_day_are_taken_from_the_date(silver):
    _, rows = silver([_row(1, "2021-12-31"), _row(2, "2022-01-01"), _row(3, "2020-02-29")])
    assert [(row.year, row.month, row.day) for row in rows] == [(2021, 12, 31), (2022, 1, 1), (2020, 2, 29)]


def test_unparseable_dates_are_dropped_and_counted(silver):
    bad = ["2021-02-29", "2022-13-01", "2022-04-31", "12/04/2022", "not-a-date", "", None]
    summary, rows = silver([_row(1)] + [_row(10 + index, value) for index, value in enumerate(bad)])
    assert summary["invalid_date_rows"] == len(bad)
    assert [row.id for row in rows] == [1]


def test_dates_with_a_time_part_or_without_padding_keep_their_calendar_date(silver):
    _, rows = silver([_row(1, "2022-04-12T10:30:00"), _row(2, "2022-04-12 10:30:00"), _row(3, "2022-4-2"),
                      _row(4, " 2022-04-12 ")])
    assert [(row.year, row.month, row.day) for row in rows] == [(2022, 4, 12), (2022, 4, 12), (2022, 4, 2),
                                                                 (2022, 4, 12)]


def test_every_row_invalid_gives_an_empty_summary(spark, tmp_path, county_mapping_file, write_bronze):
    summary = transform_observations(write_bronze([_row(1, "not-a-date")]), tmp_path / "silver",
                                     county_mapping_file, spark=spark)
    assert (summary["input_rows"], summary["output_rows"], summary["dropped_rows"]) == (1, 0, 1)
    assert summary["date_min"] is None and summary["date_max"] is None and summary["distinct_counties"] == 0
