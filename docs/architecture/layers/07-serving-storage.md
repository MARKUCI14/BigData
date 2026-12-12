# Serving storage layer

This page describes how the batch results reach MongoDB, where the dashboard reads them. The collections, fields and indexes are listed in the [MongoDB schema](../../mongodb-schema.md); the Parquet inputs are described in the [batch processing layer](04-batch-processing.md).

## Batch load

`src/storage/load_to_mongodb.py` reads three Parquet datasets and writes them with `pymongo`. It runs as the last stage of `run_batch_pipeline.py` (`gold-to-mongodb`, part of `--stages all`) and can also be run on its own. It does not use the Spark MongoDB connector, so the batch pipeline needs no extra Spark packages.

| Parquet input | Collection | Unique key |
| --- | --- | --- |
| `data/silver/observations/` | `observations` | `observation_id` |
| `data/gold/monthly_county_stats/` | `monthly_statistics` | `county`, `year`, `month` |
| `data/gold/correlations/` | `correlations` | `group_type`, `group_value` |

Each county's Pearson `r` is also copied into its monthly documents as `correlation_coefficient`, so the dashboard can colour a county without a second query.

## How a load behaves

- **Upsert, not drop-and-reload.** Documents are written in bulk batches (500 per batch by default, `--batch-size`) with unordered upserts on the unique keys above. The collections are never emptied, so the dashboard keeps working during a load.
- **Idempotent.** Running the same load again leaves one document per key. Every document carries the load's `batch_loaded_at`, so on a rerun each existing document counts as *updated*, even when its other fields are identical.
- **Stale documents are removed after the writes.** Documents that the current load did not write are deleted, so MongoDB matches the latest Silver and Gold output. In `observations` this only affects documents whose `source` is not `stream`; observations that arrived through Kafka are kept. If an input has no rows, that collection is not pruned.
- **Nothing is written if an input cannot be read.** All three datasets are opened before the first write, so a missing path fails the load without changing MongoDB.
- **Rows without an observation `id` are skipped** with a warning.

## What the load logs

For each collection: `processed` (documents sent), `inserted`, `updated`, and `stale_removed`; then the total load time. `inserted + updated` equals `processed`. The same counts are returned by `run_load()`.

```
MongoDB observations: processed=71 inserted=0 updated=71 stale_removed=0
MongoDB monthly_statistics: processed=13482 inserted=0 updated=13482 stale_removed=0
MongoDB correlations: processed=70 inserted=0 updated=70 stale_removed=0
MongoDB batch load finished in 6.86 seconds
```

## Connection and dry run

The load reads `MONGO_URI` (default `mongodb://localhost:27017`) and `MONGO_DATABASE` (default `bigdata`), or the `--mongo-uri` and `--database` options. Credentials belong in `MONGO_URI` from the environment, never in code. `--dry-run` reads and counts the three inputs and checks the connection, but creates no index and writes or deletes nothing.

## Reloading

`docker compose run --rm mongodb-seed --force` rebuilds the Parquet files and reloads MongoDB. To reload only the existing Parquet files, run the loader on the cluster:

```bash
docker exec spark-master /opt/spark/bin/spark-submit \
  --master spark://spark-master:7077 \
  --conf spark.jars.packages= \
  --conf spark.executorEnv.PYTHONPATH=/opt/spark/app \
  /opt/spark/app/src/storage/load_to_mongodb.py \
  --observations /opt/spark/app/data/silver/observations \
  --monthly-statistics /opt/spark/app/data/gold/monthly_county_stats \
  --correlations /opt/spark/app/data/gold/correlations
```

Set `MONGO_URI=mongodb://mongodb:27017` for the command with `docker exec -e`; the default points at `localhost`, which is the wrong host inside the container. To load into a different database, for example to try a change, also set `MONGO_DATABASE`.
