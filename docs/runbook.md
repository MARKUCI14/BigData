# Runbook

Operational steps for the local Docker Compose environment, in the order they are normally run. Commands are run from the repository root. Service names, ports, and paths match `docker-compose.yml`.

## 1. Start the platform

```bash
docker compose up --build -d
docker compose ps
```

Startup order is enforced by Compose:

1. `zookeeper` → `kafka` → `kafka-init` creates the `butterfly-observations` topic (3 partitions, 7-day retention) and exits.
2. `mongodb` runs `docker/mongo/init-mongo.js` on a fresh volume.
3. `spark-master` and `spark-worker` start (2 cores, 2 GiB).
4. `mongodb-seed` runs `scripts/seed_mongodb.py`. If any of `observations`, `monthly_statistics`, or `correlations` is empty, it submits the batch pipeline to the cluster; otherwise it exits without changes.
5. `spark-streaming` submits `src/streaming/stream_processor.py` to the cluster (1 core, 512 MiB executors) and keeps running.
6. `streamlit` starts after the seed has finished.

| Interface | Address |
| --- | --- |
| Dashboard | <http://localhost:8501> |
| Spark master UI | <http://localhost:8080> |
| Spark worker UI | <http://localhost:8081> |
| Kafka from the host | `localhost:9092` |
| Kafka inside the Compose network | `kafka:29092` |
| MongoDB from the host | `mongodb://localhost:27017` |

The first start downloads the Kafka and MongoDB Spark connector packages from Maven Central into `/tmp/.ivy2` of the `spark-streaming` container, so it needs internet access. The batch seed does not use connector packages.

## 2. Check health

```bash
docker compose ps
docker compose logs mongodb-seed
docker compose logs -f spark-streaming
```

- `mongodb-seed` ends with `Batch pipeline finished successfully` on a first run, or `MongoDB already has batch data; skipping seed` afterwards.
- `spark-streaming` logs `Streaming consumer started` and then one `Kafka batch N complete: accepted=… rejected=…` line per micro-batch that contains data.
- The Spark master UI lists `Clouded Apollo Kafka stream` as a running application.

## 3. Rebuild the batch data

Reload everything from the CSV files in `data/raw/`:

```bash
docker compose run --rm mongodb-seed --force
```

`--force` rebuilds every Bronze, Silver, and Gold output and reloads MongoDB. Without `--force`, the orchestrator reuses existing outputs unless an upstream output is newer, so code changes alone do not trigger a rebuild. Run the forced reload after pulling a change that adds or alters Gold columns, for example the `temperature_anomaly` and `anomaly_*` fields; otherwise the old Gold files are loaded and the new fields stay null. Batch documents that no longer exist in the new outputs are removed; observations that arrived only through the stream (`source: "stream"`) are kept.

The pipeline can also run outside Docker on a machine with Java 17 and the Python dependencies:

```bash
python src/processing/run_batch_pipeline.py --stages all --force
```

`--stages` accepts `all`, `ingest`, `bronze-to-silver`, and `silver-to-gold`; `--dry-run` computes the quality metrics without writing, including in the MongoDB load, which only counts its input; `--continue-on-error` keeps running stages that do not depend on a failed one. The MongoDB load stage only runs with `--stages all` and reads `MONGO_URI` and `MONGO_DATABASE`.

## 4. Stream observation events

The producer runs on the host and needs the Python dependencies (`pip install -r requirements.txt`):

```bash
python src/ingestion/observation_producer.py --mode replay --count 10 --delay 1
python src/ingestion/observation_producer.py --mode synthetic --count 5
```

- `replay` sends rows of `data/raw/Parnassius_obs_cleaned.csv` with the current time as `timestamp`; without `--count` it sends every row once.
- `synthetic` sends random observations dated today; without `--count` it runs until interrupted.
- The broker defaults to `KAFKA_BROKER` or `localhost:9092`.

Within one trigger interval (10 seconds) the events appear on the dashboard's Real-Time Monitoring page; in a rehearsal, ten replayed events were all in MongoDB 20 seconds after the producer started. Each observation ID is counted once in `realtime_statistics`, even if it is replayed again later, so a second replay of the same rows changes nothing. Use `--mode synthetic` for new IDs, or reset the real-time state as described in the [presentation notes](presentation-notes.md#repeating-the-demo). The step-by-step demo for the presentation is in the [presentation notes](presentation-notes.md#live-demo).

Rejected events are written to `data/bronze/dead_letters/streaming/batch_id=<N>/` as Parquet with the Kafka topic, partition, offset, raw value, and `invalid_reason`.

## 5. Run the tests

```bash
docker compose -f docker-compose.test.yml run --rm tests
```

This builds a Python 3.11 + Java 17 image, starts a separate MongoDB on port 27018, and runs the whole suite. Pass pytest arguments after `tests`, for example `tests/test_stream_processor.py -q`. Add `--build` after changing a requirements file.

### What the unit tests cover

`pytest.ini` sets `testpaths = tests`, the repository root as the import path and the `integration` marker. The Spark tests use `master("local[*]")` through the `spark` fixture in `tests/conftest.py`, which also provides small synthetic datasets: `county_mapping_file` and `write_parquet`. The full suite takes about 2.5 minutes.

| File | What it pins down |
| --- | --- |
| `tests/test_ingestion.py` | Reading the observations CSV, the required columns, the metadata columns (`ingestion_timestamp`, `source_file`, `data_source`, `year`), accepted and skipped date shapes, empty and blank counties, and a header-only file. |
| `tests/test_bronze_to_silver.py` | County standardization (case, whitespace, cedilla spellings, unknown names), coordinate validation at and beyond the bounding box edges, duplicate removal (which row wins, null ids), date parsing and year, month and day extraction. |
| `tests/test_silver_to_gold.py` | Observation counts per county-month, the left join with temperatures, anomalies and the temperature categories at their boundaries. |
| `tests/test_correlations.py` | Pearson r against known values, undefined results for constant or tiny samples, and the p-value against the Student t distribution from n = 3 to very large samples. |
| `tests/test_mongodb_client.py` | The type each query method returns, the filters, empty results, pooling and retries. |
| `tests/test_architecture_diagrams.py` | The README embeds the same two diagrams as `docs/architecture-diagram.md`, every required component is drawn with its technology, and the dashboard is shown reading only MongoDB. |

The temperature ingestion and Silver steps are covered by `tests/test_ingest_temperatures.py` and `tests/test_bronze_to_silver_temperatures.py`.

### The integration test

`tests/test_integration.py` runs the real batch orchestrator (`run_pipeline(spark, "all")`) on a small slice of the real data and checks every layer: raw CSV, Bronze, Silver, Gold and MongoDB.

- **Input:** `tests/fixtures/observations_sample.csv` (8 observations) and `tests/fixtures/temperatures_sample.csv` (3 counties, 48 months). Five observations spell Brașov as "Brasov", so the county alias mapping is exercised. `tests/fixtures/README.md` explains where the rows come from and how to regenerate them.
- **Isolation:** every Bronze, Silver and Gold path is redirected to a temporary directory, and the MongoDB stage writes to a throwaway database named `bigdata_integration_<random>` on the test MongoDB. Your real `data/` folder and the real `bigdata` database are never touched.
- **Expected values:** the test computes the expected counts, temperatures, categories and anomalies in plain Python from the same CSV files, without Spark, and compares them with the Parquet files and the MongoDB documents.
- **Clean-up:** the temporary directory and the throwaway database are removed at the end, even when a test fails, and the test asserts that both are gone.
- **Run it:** `docker compose -f docker-compose.test.yml run --rm tests tests/test_integration.py`. It takes about 20 seconds.
- **Missing MongoDB:** when `MONGO_TEST_URI` is set (the Docker test runner sets it) and MongoDB cannot be reached, the test fails. Without `MONGO_TEST_URI`, MongoDB tests are skipped, so a plain `pytest` run on a laptop without Docker still works.

## 6. Stop and reset

| Goal | Command |
| --- | --- |
| Stop all services and keep data | `docker compose down` |
| Stop and delete ZooKeeper, Kafka, and MongoDB data | `docker compose down --volumes` |
| Reset only the Kafka cluster (topic and retained events) | `docker compose down`, `docker volume rm bigdata-zookeeper-data bigdata-zookeeper-log bigdata-kafka-data`, then delete `data/checkpoints/streaming/` |
| Stop the test database | `docker compose -f docker-compose.test.yml down` |
| Restart the stream from the newest Kafka offset | Stop `spark-streaming`, delete `data/checkpoints/streaming/`, start it again |

The streaming checkpoint stores the Kafka offsets and the Spark settings of the first run, including `spark.sql.shuffle.partitions`. Delete it only when you intend to skip or reprocess the events held in Kafka.

## Troubleshooting

| Symptom | Cause | Action |
| --- | --- | --- |
| `kafka` exits with `InconsistentClusterIdException: The Cluster ID ... doesn't match stored clusterId` | ZooKeeper state was lost (before ZooKeeper had volumes, every recreated container got a new cluster ID) while `bigdata-kafka-data` kept the old ID | Reset the Kafka cluster as in [Stop and reset](#6-stop-and-reset). The topic metadata is already gone with the old ZooKeeper state, so the retained events cannot be recovered; MongoDB is not affected. |
| `kafka` exits right after ZooKeeper was restarted, with `NodeExistsException` for `/brokers/ids/1` in `docker logs kafka` | ZooKeeper still holds the previous broker's session and has not expired it yet | Wait about 20 seconds, then `docker compose up -d --no-deps kafka kafka-init`. |
| `spark-streaming` stops with `NoSuchMethodError ... RowEncoder$.apply` | MongoDB Spark connector older than 10.3 on Spark 3.5 | Use `mongo-spark-connector_2.12:10.4.0` as configured in `config/spark-defaults.conf`. |
| `spark-submit` fails with `FileNotFoundException: /home/spark/.ivy2/...` | The `apache/spark` image has no home directory for the `spark` user | Keep `spark.jars.ivy /tmp/.ivy2` in `config/spark-defaults.conf`. |
| The producer fails with `ImportError: cannot import name 'NoBrokersAvailable'` | kafka-python 3.x is installed | `pip install "kafka-python>=2.0.3,<3"` (as pinned in `requirements.txt`). |
| The producer logs `Kafka broker localhost:9092 unavailable` | Kafka is not healthy yet, or the producer runs inside the Compose network | Check `docker compose ps`; inside the network use `--kafka-broker kafka:29092`. |
| Real-Time Monitoring shows "Streaming pipeline inactive" | No county statistics were updated in the last 5 minutes | Send events (step 4) and check `docker compose logs spark-streaming`. |
| Correlation Analysis shows no anomaly coefficients, or `gold-analytics` fails with `missing columns: temperature_anomaly` | Gold outputs were written by an older version of the pipeline | `docker compose run --rm mongodb-seed --force` |
| Dashboard reports that MongoDB has no data | The seed has not finished or failed | `docker compose logs mongodb-seed`, then `docker compose run --rm mongodb-seed --force`. |
