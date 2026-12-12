# Stream processing layer

This page describes the Spark Structured Streaming job in `src/streaming/stream_processor.py`. The end-to-end flow, producer commands and the weather comparison are in the [streaming pipeline](../../pipelines/streaming-pipeline.md); the Compose service and cluster settings are in [Spark configuration](../../../config/spark-config.md). In the original issue text the architecture overview is called `docs/architecture/overview.md`; in this repository it is [system-overview.md](../system-overview.md).

## What the stream carries

The topic `butterfly-observations` carries **butterfly observations only**. It carries no weather events; temperature is joined later from the stored monthly statistics (see the streaming pipeline page).

| Field | Type | Meaning |
| --- | --- | --- |
| `id` | long | Stable observation identifier; the MongoDB unique key `observation_id`. |
| `observed_on` | date | Day of the sighting. |
| `latitude`, `longitude` | double | Location of the sighting. |
| `county` | string | County name; standardized to the canonical spelling. |
| `timestamp` | timestamp | When the event was produced. |
| `source` | string | Origin of the event; the loader treats `stream` documents as streamed. |

## What happens to each micro-batch

The job reads the topic every 10 seconds (`--trigger-interval`) and runs `process_micro_batch` through `foreachBatch`:

1. **Parse and validate.** Each Kafka value is parsed against the schema above. A message is rejected when it is not a JSON object, or when the `id`, `observed_on`, coordinates, `county`, `timestamp` or `source` is missing or invalid, when the county is not one of the 42 canonical counties after alias and cedilla normalization (`config/county_mapping.json`), or when the coordinates fall outside latitude 43.5 to 48.5 and longitude 20.0 to 30.5. A rejected message lists every failed check.
2. **Dead letters.** Rejected messages are written as Parquet to `data/bronze/dead_letters/streaming/batch_id=<N>/`, with the topic, partition, offset, raw value, `invalid_reason` and batch id. Nothing is written for a batch without rejections. A retried batch overwrites its own directory, so retries do not repeat dead letters.
3. **Upsert.** Accepted rows are de-duplicated by `id` inside the batch and upserted into the `observations` collection with the MongoDB Spark connector (`operationType=update`, `idFieldList=observation_id`, `upsertDocument=true`). A message replayed from Kafka updates its existing document instead of adding a second one.
4. **Real-time statistics.** The accepted rows also update `realtime_statistics` through `src/streaming/realtime_aggregator.py`, described in the next section.

If the upsert fails, the exception stops the batch and Spark retries it from the checkpoint.

## Real-time county statistics

`update_realtime_statistics` runs once per micro-batch, after the observations are upserted, and keeps one document per county in `realtime_statistics` (fields in the [MongoDB schema](../../mongodb-schema.md)).

- **Temperature association.** Each accepted observation is matched to the `monthly_statistics` document with the same county and the year and month of its `observed_on` date, and that document's `avg_temperature` is stored on the observation as `associated_temperature`. The value is a historical monthly mean, not a live measurement. When there is no such document, or its temperature is null, the value is null and the batch logs how many observations had none. The stream carries butterfly observations only; see the [streaming pipeline](../../pipelines/streaming-pipeline.md) for the county and time alignment.
- **Counting once.** Only observation ids that have not been counted before add to the statistics. A retried micro-batch and a message replayed from Kafka do not change the totals. The county document stores the stream run id and the last batch applied, and the whole update is skipped when the batch was already applied.
- **Update of a county document.** `total_observations` is increased by the new count (`$inc`), `latest_observation_date` only moves forward (`$max`), `recent_observations` appends the batch's observations and keeps the last 10 (`$push` with `$slice`), and `last_updated` is set.
- **One-minute windows.** The new observations are counted per county in tumbling one-minute windows on the event `timestamp` (the time the producer created the event, in UTC). The county document keeps the latest 60 windows as `window_counts` (`window_start`, `observations`), so it shows the last hour of activity at one-minute resolution. A window that spans two micro-batches is added up. The counts are written in the same update as the total, so they follow the same counting-once rule; a window older than the latest 60 is dropped. Documents written before `window_counts` existed get the field on their next update.
- **Order of `recent_observations`.** The list is in arrival order, oldest first. An event that arrives late, with an older `timestamp`, is appended after newer ones.

## Paths and settings

| Item | Default | Option |
| --- | --- | --- |
| Checkpoint | `data/checkpoints/streaming/` | `--checkpoint` |
| Dead letters | `data/bronze/dead_letters/streaming/` | `--dead-letter-output` |
| Trigger | `10 seconds` | `--trigger-interval` |
| Topic | `butterfly-observations` | `--topic` or `KAFKA_TOPIC` |
| Broker | `localhost:9092` (`kafka:29092` in Compose) | `--kafka-broker` or `KAFKA_BROKER` |
| MongoDB | `mongodb://localhost:27017`, database `bigdata` | `--mongo-uri`, `--database`, `MONGO_URI`, `MONGO_DATABASE` |

Generated checkpoints and dead letters are Git-ignored. The connector packages (Kafka source and `mongo-spark-connector` 10.4.0) come from `config/spark-defaults.conf` and `SPARK_PACKAGES` in the job.

## Starting, stopping and restarting

The job is the `spark-streaming` Compose service (`restart: unless-stopped`) and runs until stopped. It does not depend on the batch pipeline running: stopping the service, running `run_pipeline.sh` and starting the service again works, and the job continues from its checkpoint.

- **Fresh checkpoint:** the job starts at the newest Kafka offset (`startingOffsets=latest`), so events sent before the first start are not read.
- **Existing checkpoint:** the job resumes where it stopped, including events that arrived while it was down.
- **Restart from the newest offset:** stop the service, delete `data/checkpoints/streaming/`, and start it again. Replay behaviour changes with the checkpoint, so treat this as an operational decision.
- **After restarting `spark-master`:** the job's registration is lost; run `docker compose restart spark-streaming`.
