# Near-Real-Time Pipeline

## Purpose and target

The project proposal and architecture diagram call for a realistic stream of incoming weather measurements. Kafka is the transport layer; Spark Structured Streaming validates and processes events; MongoDB serves recent results to the dashboard.

## Current implementation

The current producer in `src/ingestion/observation_producer.py` replays historical butterfly observations or generates synthetic observation-shaped events. It publishes JSON to Kafka topic `butterfly-observations`, keyed by county. The current Spark consumer in `src/streaming/stream_processor.py` consumes that same observation contract, writes invalid records to a Parquet dead-letter path, upserts valid observations, and updates per-county real-time statistics in MongoDB.

Compose runs the consumer as the `spark-streaming` service on the standalone cluster (one core, 512 MiB executors). The producer runs on the host; see the [runbook](../runbook.md) for the commands.

The path was verified on 2026-11-29 in isolated containers with Kafka 7.6.0, MongoDB 7.0, and the project's Spark image: replayed and synthetic events were upserted, county statistics were updated, a malformed event was written to the dead-letter path, and replaying an already counted ID did not change the totals.

## Processing semantics

The consumer's schema, validation rules, paths and restart behaviour are listed on the [stream processing layer](../architecture/layers/06-stream-processing.md) page.

1. A producer sends JSON values to Kafka and awaits broker acknowledgment.
2. Spark reads the configured topic with Structured Streaming and uses checkpoint storage to track progress.
3. Each micro-batch is parsed against the event schema and checked for required fields, date, county, and coordinate validity.
4. Rejected values are written to a dead-letter Parquet directory with a reason and Kafka coordinates.
5. Accepted observations are de-duplicated by stable observation ID and upserted to MongoDB.
6. County-level real-time statistics, including observation counts per one-minute window, are updated by the aggregation module. Each observation ID is counted once, tagged with `realtime_counted`, so Kafka replays and retried micro-batches do not inflate the totals.

A payload that is not a JSON object is rejected with the single reason `invalid JSON message`; other rejections list every failed field check.

The consumer starts at `latest` in a fresh checkpoint. Changing or deleting checkpoints changes replay behavior and should be treated as an operational decision.

## How the stream supports the weather comparison

The stream carries **butterfly observations only**. It does not carry weather events, and Kafka holds no temperature data. The comparison with temperature happens at the county and calendar-month level:

- **County alignment:** the Kafka key and the event's `county` field use the county name. The stream processor maps it to the canonical name from `config/county_mapping.json`, the same names used for the monthly temperature records.
- **Time-window alignment:** each accepted event is matched to the `monthly_statistics` document with the same county, year and month, where year and month come from the event's `observed_on` date. That document's `avg_temperature` is stored on the observation as `associated_temperature`, or null when no matching month exists.
- **Where it shows up:** `associated_temperature` appears on streamed observations in `observations` and in each `recent_observations` entry of `realtime_statistics`, so the Real-Time Monitoring page can show a sighting next to its county-month temperature.

The temperature is a historical monthly mean, not a live measurement. The latest months in the Copernicus file may be missing, in which case the value stays null. This is a comparison against stored monthly temperatures, not a weather stream; the weather-stream gap below is unchanged.

The synthetic mode picks its counties from the distinct county names in the replay CSV, not from an independent list.

## Required alignment work

The team needs to resolve the mismatch between the weather stream in the proposal and observation stream in the code. To match the proposal, define the weather event fields and units, choose API versus simulation, decide the Kafka topic, implement the producer and consumer transformations, and update MongoDB/dashboard definitions. If the team instead chooses to stream butterfly observations, revise the proposal and architecture diagram so they describe that choice accurately.

