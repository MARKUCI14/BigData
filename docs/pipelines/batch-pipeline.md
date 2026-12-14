# Historical Batch Pipeline

## Purpose

The batch pipeline processes the historical iNaturalist and Copernicus datasets repeatedly and produces county/month analytical outputs. It is orchestrated by `src/processing/run_batch_pipeline.py`.

## Stages and data layers

| Stage | Input | Output | Definition |
| --- | --- | --- | --- |
| `ingest-observations` | Raw iNaturalist CSV | `data/bronze/observations/` | Read and write source observations into the Bronze layer. |
| `ingest-temperatures` | Raw Copernicus CSV | `data/bronze/temperatures/` | Read and write monthly county temperature records into Bronze. |
| `silver-observations` | Bronze observations | `data/silver/observations/` | Validate and standardize observation dates, coordinates, and county names. |
| `silver-temperatures` | Bronze temperatures | `data/silver/temperatures/` | Validate and standardize temperature records and county names. |
| `gold-monthly-statistics` | Both Silver datasets | `data/gold/monthly_county_stats/` | Join/aggregate at county and month grain for analytical use. |
| `gold-analytics` | Gold monthly statistics | correlations, trends, seasonal outputs, metadata under `data/gold/` | Calculate descriptive and association metrics. |
| `gold-to-mongodb` | Gold outputs | MongoDB serving collections | Load precomputed results for low-latency dashboard queries. |

Parquet is the current file output format. Bronze, Silver, and Gold describe data quality and intended use, not separate storage products. The repository currently uses local filesystem folders rather than Delta Lake or Apache Iceberg tables.

## Running the pipeline

From the repository root, after dependencies and a Spark runtime are available:

```bash
spark-submit src/processing/run_batch_pipeline.py --stages all
```

Docker Compose also runs `scripts/seed_mongodb.py` after MongoDB and Spark become healthy. It runs the batch pipeline and loads the bundled raw CSV data when any of the MongoDB serving collections (`observations`, `monthly_statistics`, or `correlations`) is empty. It skips the load when all three already contain data. To explicitly rebuild the derived files and reload MongoDB, run `docker compose run --rm mongodb-seed --force`.

`scripts/run_pipeline.sh` wraps `spark-submit` for both places. Inside the Spark containers it uses the cluster at `spark://spark-master:7077` and passes the settings the cluster needs; on a machine with Spark installed it uses `spark-submit` from the PATH and `spark://localhost:7077`. Set `SPARK_MASTER` to use another master.

```bash
# inside the cluster (the scripts/ folder is mounted into spark-master)
docker exec spark-master /opt/spark/app/scripts/run_pipeline.sh --stages all
docker exec spark-master /opt/spark/app/scripts/run_pipeline.sh --force
docker exec spark-master /opt/spark/app/scripts/run_pipeline.sh --dry-run
```

The orchestrator supports `all`, `ingest`, `bronze-to-silver`, and `silver-to-gold` stage groups, plus `--force`, `--continue-on-error`, and `--dry-run`. Each stage logs its start time, end time, duration and status, and the run ends with a summary of every stage (`SUCCESS`, `FAILED`, `BLOCKED` by a failed dependency, or `SKIPPED`). The exit code is 1 when any stage failed or was blocked. The MongoDB load belongs to `all` only. With `--dry-run` it reads and counts the Gold and Silver input and checks the connection, but it does not create indexes or write, update or delete any document. Review [`config/spark-config.md`](../../config/spark-config.md) for cluster and connector configuration.

## Data quality and interpretation

- Preserve raw inputs so transformations can be repeated.
- Standardize county aliases through `config/county_mapping.json` before joining datasets.
- Keep missing values distinct from measured zero values.
- Report the covered date range and available county-months for every metric.
- Treat observation totals as reported sightings, not population estimates.
- Treat correlations as associations rather than causal effects.

## Verification status

All seven stages ran successfully on 2026-11-29 on a standalone Spark master and worker built from `clouded-apollo-spark:3.5.3` (Python 3.8 executors), with the checked-in CSV files and a separate MongoDB. The automated suite runs the same stages on small fixtures (`tests/test_integration.py`).

## Reusing outputs

Without `--force`, a stage is skipped when its outputs exist and are newer than every output of its dependencies (Spark's `_SUCCESS` marker time). Deleting `data/bronze/` and running without `--force` therefore rebuilds Bronze, Silver, and Gold, and a Silver stage that failed after a Bronze rebuild runs again on the next invocation. Changes to the code alone do not mark outputs stale; use `--force` after them.

