# Batch processing layer

This page describes the Spark jobs that turn the raw CSV files into the Bronze, Silver and Gold layers. Stage order, commands and reuse rules are in the [batch pipeline](../../pipelines/batch-pipeline.md); field definitions are in the [data dictionary](../../data-dictionary.md). Paths of all files are listed in the [file map](file-map.md).

## Stages and code

| Layer step | Code | Reads | Writes |
| --- | --- | --- | --- |
| Raw to Bronze (observations) | `src/ingestion/ingest_observations.py` | `data/raw/Parnassius_obs_cleaned.csv` | `data/bronze/observations/`, partitioned by `year` |
| Raw to Bronze (temperatures) | `src/ingestion/ingest_temperatures.py` | `data/raw/Romania_County_Monthly_Temperatures_2000_2026.csv` | `data/bronze/temperatures/` (wide format, one row per county) |
| Bronze to Silver (observations) | `src/processing/bronze_to_silver_observations.py` | Bronze observations | `data/silver/observations/`, partitioned by `year` |
| Bronze to Silver (temperatures) | `src/processing/bronze_to_silver_temperatures.py` | Bronze temperatures | `data/silver/temperatures/`, partitioned by `year` (one row per county-month) |
| Silver to Gold (monthly statistics) | `src/processing/silver_to_gold.py` | Both Silver datasets | `data/gold/monthly_county_stats/`, partitioned by `year` |
| Gold analytics | `src/processing/compute_correlations.py` | Gold monthly statistics | Correlations, trends and seasonal outputs under `data/gold/` |
| Gold to serving store | `src/storage/load_to_mongodb.py` | Silver observations and Gold outputs | MongoDB collections (see [serving storage](07-serving-storage.md)) |

`src/processing/run_batch_pipeline.py` runs these stages in dependency order.

## Rules every job follows

- **Idempotent output:** each job overwrites its destination, so rerunning replaces earlier output, including year partitions that no longer apply.
- **Dry run:** each job accepts `--dry-run` to validate and log metrics without writing.
- **One county spelling:** observations and temperatures are matched to the canonical names in `config/county_mapping.json`. Matching ignores case, and the cedilla letters ş and ţ are read as ș and ț.
- **Flag, drop or keep:** rows that cannot be used are dropped with a logged count (an unparseable date, a missing county, a missing temperature, a duplicate observation ID). Rows that are merely suspicious are kept and flagged: `county_validated`, `coordinates_validated` and `temperature_validated`.
- **Quality log:** each job logs input and output counts and the reasons rows were dropped or flagged.

## Gold join

`silver_to_gold.py` starts from the temperature county-months and left-joins the observation counts, so every county-month has a row and an absent observation group becomes `observation_count = 0`. That zero means no record exists in the supplied file; it does not show the species was absent. A missing temperature stays null and gets no `temperature_category`.

The job logs the number of county-months with and without observations, the temperature range, and a warning when Silver observations have no matching temperature county-month, because those never reach Gold. Gold and Silver observation totals match when that warning is absent.

Temperature categories: below 5 °C is Cold, from 5 °C up to (not including) 15 °C is Mild, from 15 °C up to and including 25 °C is Warm, and above 25 °C is Hot.

## Tests

`tests/test_bronze_to_silver.py`, `tests/test_bronze_to_silver_temperatures.py` and `tests/test_silver_to_gold.py` cover the transformations, and `tests/test_ingestion.py` and `tests/test_ingest_temperatures.py` cover the Bronze ingestion. Run them with `docker compose -f docker-compose.test.yml run --rm tests`, as described in the [README](../../../README.md).
