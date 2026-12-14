# Repository file map

This map connects the project's architecture layers to their current repository paths. The batch data lake uses local Parquet files organized into Bronze, Silver, and Gold layers.

| Area | Path | Purpose |
| --- | --- | --- |
| Raw source data | `data/raw/` | Version-controlled iNaturalist observations and Copernicus county temperature CSVs. |
| Bronze data | `data/bronze/` | Source-oriented ingested Parquet outputs. Generated files are Git-ignored. |
| Silver data | `data/silver/` | Validated and standardized Parquet outputs. Generated files are Git-ignored. |
| Gold data | `data/gold/` | Aggregated analytical Parquet outputs. Generated files are Git-ignored. |
| Batch and streaming ingestion | `src/ingestion/` | CSV ingestion and Kafka observation producer scripts. |
| Batch processing | `src/processing/` | Spark jobs for Bronze-to-Silver and Silver-to-Gold transformations and analytics. See [batch processing layer](04-batch-processing.md). |
| Stream processing | `src/streaming/` | Spark Structured Streaming consumer and real-time aggregation. See [stream processing layer](06-stream-processing.md). |
| Serving storage | `src/storage/` | `load_to_mongodb.py` writes the batch results; `mongodb_client.py` is the dashboard's read-only MongoDB client. See [serving storage layer](07-serving-storage.md). |
| Dashboard | `src/dashboard/` | Streamlit application. See [serving visualization layer](08-serving-visualization.md). |
| Application configuration | `config/` | County mapping, Spark defaults, and the Kafka topic and Spark cluster configuration (`kafka-config.md`, `spark-config.md`). |
| Container definitions | `docker/` | Custom Spark and Streamlit images and MongoDB initialization. |
| Local orchestration | `docker-compose.yml` | Local Kafka, Spark, MongoDB, and dashboard services. |
| Utility scripts | `scripts/` | Repository helper scripts, including `scripts/run_pipeline.sh`, which runs the batch pipeline through `spark-submit` inside or outside Docker. |
| Tests | `tests/` | Unit and integration test suite. `tests/fixtures/` holds the small real-data slice used by the end-to-end integration test. |
| Project documentation | `docs/` | Architecture, data model, pipeline, configuration, and development guides. `docs/assets/` holds the architecture image and the dashboard screenshots. |

The proposal's weather-event stream and the currently implemented butterfly-observation stream differ. See [the system overview](../system-overview.md) for that architecture gap and the current component status.
