# Presentation notes

Materials for the final presentation and defense: a five-minute plan with timings, talking points per architecture layer, a live demo script, answers to likely questions, the team's responsibilities and the screenshots to fall back on.

The demo script was rehearsed on 2026-12-13 against the real Docker Compose stack, and the timings below are the ones measured then. Repeat the rehearsal on the presentation machine, because the first start downloads images and Spark connector packages.

## Five-minute plan

| Time | Section | What to say and show |
| --- | --- | --- |
| 0:00–0:25 | Research question | We ask how monthly county temperature is associated with recorded Clouded Apollo sightings in Romania. Sightings are not population counts. |
| 0:25–0:55 | Data | iNaturalist observations (71 records, 19 counties with sightings) and Copernicus monthly mean temperatures (42 counties, 2000–2026). The sample is small. |
| 0:55–1:35 | Architecture | Show the [end-to-end diagram](architecture-diagram.md): the batch path Bronze → Silver → Gold → MongoDB, the stream path Kafka → Spark Structured Streaming → MongoDB, and the dashboard that reads only MongoDB. |
| 1:35–2:00 | The platform is running | Terminal: `docker compose ps`. Browser: Spark master UI at `http://localhost:8080` with the stream running and the batch pipeline completed. |
| 2:00–2:25 | Data quality | County spellings standardized, invalid dates removed, duplicates dropped, suspicious coordinates flagged, rejected stream events kept in a dead-letter path. |
| 2:25–3:40 | Dashboard | Historical Analysis (about 20 s), Temperature Analysis (about 20 s), Correlation Analysis (about 35 s). |
| 3:40–4:35 | Live stream | Start the producer, explain Kafka → Spark while it runs, then show the Real-Time Monitoring page filling up. |
| 4:35–5:00 | Conclusion | What the pipeline shows, its limits, and what more data or a weather stream would add. |

If the defense allows more time, use the [extended script](#extended-script) below. If it allows less, drop the data-quality minute and talk about quality while the producer runs.

## Talking points by architecture layer

- **Sources.** Historical sightings from iNaturalist and monthly mean temperatures per county from Copernicus. The observation snapshot is small and cannot represent all sightings or the population.
- **Ingestion.** PySpark checks the required columns and adds ingestion metadata when it writes Bronze Parquet. A Python producer replays the observation CSV, or generates synthetic events, into Kafka.
- **Bronze and Silver.** Bronze stays close to the source. Silver standardizes county names (7 of the 19 spellings in the observation file are non-canonical, such as "Brasov"), parses dates, derives year, month and day, flags coordinates outside Romania's bounding box, removes duplicate IDs and turns the wide temperature columns into one row per county and month.
- **Gold.** The monthly job joins sighting counts to every county-month with a temperature (13,482 rows). A month without a sighting gets a count of 0. A missing temperature stays null. It adds the temperature anomaly, the difference from that county's long-term mean for the same calendar month. The analytics job computes Pearson correlations (raw temperature and anomaly), yearly trends and seasonal patterns.
- **Streaming.** Kafka (topic `butterfly-observations`, 3 partitions, keyed by county) carries observation events. Spark Structured Streaming validates each 10-second micro-batch, writes rejected events to a dead-letter path, upserts accepted observations and updates per-county statistics in MongoDB. The stream carries butterfly observations, not weather.
- **Serving and dashboard.** MongoDB holds dashboard-ready observations, monthly statistics, correlations and real-time statistics. Streamlit with Plotly shows four pages with county and year filters, and reads only MongoDB.
- **Runtime.** Docker Compose starts ZooKeeper, Kafka, Spark master and worker, MongoDB, a seed job, the streaming consumer and the dashboard.

## Live demo

### Before the presentation

1. Start the platform: `docker compose up --build -d`, then `docker compose ps`.
2. **Kafka may fail to start right after ZooKeeper restarts** (`NodeExists` for `/brokers/ids/1` in `docker logs kafka`). ZooKeeper still holds the old broker session. Wait about 20 seconds and run `docker compose up -d --no-deps kafka kafka-init`.
3. Run the batch pipeline once so that a completed application appears in the Spark UI: `docker compose run --rm mongodb-seed --force`. It took 33 seconds (the pipeline itself 29 s). The seed job skips when MongoDB already has data, so without `--force` a Spark master that was restarted shows no completed batch application.
4. The producer runs on the host. It needs only `kafka-python`: `pip install "kafka-python>=2.0.3,<3"` in a virtual environment.
5. Start from a clean real-time state (see [repeating the demo](#repeating-the-demo)), so that the page shows the stream starting from zero.
6. Open four browser tabs: the dashboard (`http://localhost:8501`), the Spark UI (`http://localhost:8080`), and a terminal for `docker compose ps` and one for the producer.

### Steps

| Step | Action | What the audience should see |
| --- | --- | --- |
| 1 | Terminal: `docker compose ps` | `zookeeper`, `kafka`, `mongodb`, `spark-master`, `spark-worker`, `spark-streaming` and `streamlit` running (the healthy ones marked healthy). `kafka-init` and `mongodb-seed` have exited with code 0, because they are one-off jobs. |
| 2 | Browser: `http://localhost:8080` | Spark Master with one alive worker. Running Applications: **Clouded Apollo Kafka stream**. Completed Applications: **Clouded Apollo batch pipeline**, FINISHED, about 30 s. See the [screenshot](#spark-master-ui). |
| 3 | Browser: `http://localhost:8501`, **Historical Analysis** | 71 total observations, 19 counties with sightings, Brașov the most active county. The yearly trend, the monthly distribution (May and June hold 92% of sightings) and the county ranking. |
| 4 | **Temperature Analysis** | Heatmap of mean temperature by county and month, the yearly evolution and the seasonal band. Counties warm and cool together, with a shared seasonal cycle. |
| 5 | **Correlation Analysis** | The default measure is the temperature anomaly. Switch to "Monthly mean temperature" and compare: r = 0.036 for the mean (p = 3.5 × 10⁻⁵, negligible in size) against r = −0.001 for the anomaly (p = 0.90). Point at the interpretation text. |
| 6 | **Real-Time Monitoring**, before the producer | Red banner "Streaming pipeline inactive" and "No streaming data available. Start the Kafka producer and Spark streaming consumer." |
| 7 | Terminal: `python src/ingestion/observation_producer.py --mode replay --count 10 --delay 1` | The producer logs ten "Published observation" lines in about 10 seconds. |
| 8 | Back to Real-Time Monitoring | Within about 10 to 20 seconds of the start the banner turns green ("Streaming pipeline active"), and the page shows 10 streaming observations in 6 counties, a bar chart per county, the newest events in the feed and their locations on the map. The page refreshes every 10 seconds by default. |
| 9 | Optional: `docker compose logs -f spark-streaming` | Lines such as `Kafka batch 5 complete: accepted=7 rejected=0`. |

Measured in the rehearsal: the producer started at 19:39:35, finished at 19:39:45, and all ten events were in MongoDB at 19:39:55.

### Repeating the demo

Each observation ID is counted once in `realtime_statistics`, even if it is replayed. A second `--mode replay --count 10` therefore changes nothing on the page. For a repeat run either send new IDs with `--mode synthetic --count 5`, or reset the real-time state first. The reset deletes only stream data and restores the batch documents; it does not touch the monthly statistics or the correlations:

```bash
docker exec mongodb mongosh --quiet bigdata --eval '
  db.observations.deleteMany({ batch_loaded_at: { $exists: false } });
  db.observations.updateMany({ realtime_counted: true },
    { $unset: { realtime_counted: "", realtime_batch_key: "", timestamp: "", associated_temperature: "" },
      $set: { source: "batch" } });
  db.realtime_statistics.deleteMany({});'
```

Afterwards the database holds the 71 batch observations again, and the page shows the inactive banner until the next events arrive.

### If something fails

Do not imply that a live run succeeded. Switch to the [screenshots](#screenshots-for-fallback-slides) and the architecture diagram, say that the live stack did not start, and walk through what each image shows. Typical causes:

- **Kafka exited** after a ZooKeeper restart: wait 20 seconds and start Kafka again (see step 2 above).
- **Real-Time page stays red** after the producer finished: check `docker compose logs spark-streaming`; the stream needs Kafka healthy before it starts and restarts itself until then.
- **Dashboard says MongoDB has no data:** `docker compose run --rm mongodb-seed --force`.
- **The replay shows no change:** the IDs were already counted (see above).

### What the Spark UI can show

The master UI lists applications: the running stream and the completed batch pipeline with their duration. It has a detail page per application (cores, memory, executors) but no list of Spark jobs, and the driver UI (port 4040) is not published to the host. Say "completed applications", not "completed jobs".

## Extended script

For a longer slot, add to the five-minute plan:

1. **Architecture (+1 min):** walk the [batch stage diagram](architecture-diagram.md#batch-pipeline-in-detail) and name the seven orchestrator stages and what each writes.
2. **Platform (+1 min):** show `docker compose logs mongodb-seed`, the per-stage `SUCCESS` summary, and the dead-letter folder `data/bronze/dead_letters/streaming/`.
3. **Dashboard (+2 min):** change the county and year filters, show the county comparison on the Correlation page and its "Limitations and methodology" section.
4. **Stream (+1 min):** send one event with an unknown county and show that it is rejected, not counted. Rehearsed: the log line `Kafka batch 9 complete: accepted=0 rejected=1` appeared about 20 seconds later, and `data/bronze/dead_letters/streaming/batch_id=9/` held one record with `invalid_reason = unknown county`, the topic, partition, offset and the raw message.

   ```bash
   python - <<'EOF'
   import json
   from kafka import KafkaProducer
   producer = KafkaProducer(bootstrap_servers="localhost:9092", value_serializer=lambda v: json.dumps(v).encode(),
                            key_serializer=lambda k: k.encode())
   event = {"id": 555000111, "observed_on": "2025-01-01", "latitude": 45.0, "longitude": 25.0,
            "county": "Atlantis", "timestamp": "2025-01-01T00:00:00Z", "source": "stream"}
   producer.send("butterfly-observations", key="Atlantis", value=event).get(timeout=30)
   producer.flush()
   EOF
   docker compose logs spark-streaming | grep "rejected=1"
   ```
5. **Questions:** use the section below.

## Anticipated questions

### Why a Lambda architecture?

The system is Lambda-inspired, with the three layers of the pattern. The **batch layer** recomputes everything from the immutable raw CSV files, so any result can be rebuilt (`mongodb-seed --force`). The **speed layer** (Kafka and Spark Structured Streaming) updates recent events and county totals within seconds. **MongoDB is the serving layer** that the dashboard queries. The two timings have different needs: full historical analytics are heavy and run on demand, while the stream must answer quickly.

Be precise about the differences from a textbook Lambda system. The stream does not carry the same events as the batch data: it replays or simulates observations, and the proposal's weather stream is not implemented. There is no general query-time merge of the two views. The batch and stream documents live in one `observations` collection, a batch reload keeps documents that only the stream wrote, and the Historical page has a checkbox that includes live stream events.

### How do you handle data quality issues?

- **Ingestion** checks the required columns, parses dates and records the source file and time. A date in an unsupported shape (for example `2022-4-2`) is skipped and counted instead of stopping the job.
- **Silver** standardizes county names against `config/county_mapping.json` (7 of the 19 spellings in the observation file, such as "Brasov", are non-canonical), drops rows without a valid date or county, removes duplicate IDs, casts coordinates and **flags** (does not drop) coordinates outside the bounding box and implausible temperatures. Each step logs how many rows it dropped.
- **Missing temperatures** stay null; they are never turned into zero.
- **The stream** validates every event and writes rejects, with the Kafka topic, partition, offset, raw value and reason, to a dead-letter Parquet path. Replayed events are idempotent: the same observation ID is stored and counted once.
- **Tests:** 413 automated tests, including an end-to-end test that runs the whole batch pipeline on a small slice of the real data and checks every layer against values computed independently in plain Python.

### What do the correlation results actually mean?

Pearson r measures the linear association between a county-month's temperature and its number of sightings. The p-value says how compatible that coefficient is with no association under the test's assumptions. Neither addresses observer effort, and neither shows that temperature causes sightings.

Temperature and sightings share a season: 92% of sightings fall in May and June, which are warm months. The raw coefficient therefore mostly reflects the season. On the supplied data it is r = 0.036 (p ≈ 3.5 × 10⁻⁵, n = 13,482 county-months): detectable only because n is large, negligible in size. Against the temperature anomaly, which removes the seasonal cycle, it is r = −0.001 (p = 0.90). Brașov, the busiest county, shows the same pattern (raw r = 0.151, p = 0.007; anomaly r = 0.035, p = 0.54). Only 47 of the 13,482 county-months contain a sighting. The honest conclusion is that sightings follow the season; the data do not show that unusually warm months produce more sightings. Rerun the pipeline before quoting these numbers if the source files change.

### How would this scale with more data?

Starting from what the code does today:

- **Batch:** the Spark jobs are distributed, so more rows need more workers and partitions (Gold is partitioned by year). The MongoDB loader reads Silver and Gold through the driver one row at a time (`toLocalIterator`) and sends bulk upserts, so very large loads would need a parallel loader, for example the Spark MongoDB connector's distributed write that the stream already uses for observations.
- **Stream:** more throughput needs more Kafka partitions (3 today, one broker, replication factor 1) and more Spark cores (one core for the stream today). The per-county aggregation collects each micro-batch's results on the driver, which is fine for county-level volumes but would need rework for much larger batches. Checkpoints should move to durable shared storage.
- **Storage:** Parquet on shared object storage, partitioned by the main query keys. Delta Lake or Iceberg would add transactions and schema evolution (not used today).
- **Serving:** MongoDB indexes exist on the lookup keys; sharding by county or date would come when measured load demands it.
- **Scope:** the current Compose setup is a development and demonstration environment, not a benchmark.

### Why MongoDB for serving?

The dashboard needs low-latency reads of precomputed records and small per-county documents that the stream updates in place. Documents with unique keys give simple idempotent upserts for both the batch loader and the stream. The Parquet files remain the analytical record, and MongoDB can always be rebuilt from them.

### Why Parquet files and not Delta Lake or Iceberg?

The proposal's diagram names them as options. The project uses local Parquet because it is enough for repeatable, rebuildable batch outputs and keeps the setup small. The cost is that there are no transactions, schema evolution or time travel; the decision record says to adopt one of them only through a separate decision.

### Why replay a CSV through Kafka?

The course brief asks for a real or realistically simulated stream. The producer replays the historical observations with the current time as the event timestamp, or generates synthetic ones, which exercises the real Kafka and Structured Streaming path without a live feed. It is a simulation, and the dashboard says "streaming observations".

### Where is the weather stream from the proposal?

It is not implemented. The proposal describes incoming weather events; the code streams butterfly observations. Closing the gap needs an agreed weather event schema and topic, and a source such as a weather API or a simulator. The decision is recorded in the Kafka event contract decision record and in the known limitations.

### Are 71 sightings enough?

Not for a firm conclusion. They support a descriptive analysis (when and where the sightings fall) and a demonstration of the pipeline. Correlations rest on very few non-zero months, and the dashboard shows the sample size next to each coefficient so that this is visible.

### Can someone reproduce your results?

Yes. `docker compose up --build -d` seeds MongoDB from the CSV files in the repository, `docker compose run --rm mongodb-seed --force` rebuilds everything, and `docker compose -f docker-compose.test.yml run --rm tests` runs the 413 tests.

## Team and responsibilities

The proposal assigns data acquisition, sorting and cleaning to the Bioinformatics students and architecture and pipeline planning to the Software Engineering students. The table below adds what the repository's history shows. **This part is a draft from git; the team should confirm or correct it before the presentation.**

| Team member | Degree area | Role in the proposal | What the repository shows |
| --- | --- | --- | --- |
| Alixandrescu Elena-Adina | Bioinformatics Applied in Lifesciences | Data acquisition, sorting and cleaning | No commits; the source datasets in `data/raw/` were committed by Zoltáni Szabolcs. *To be completed by the team.* |
| Faur Ucu-Mihai | Bioinformatics Applied in Lifesciences | Data acquisition, sorting and cleaning | No commits. *To be completed by the team.* |
| Gergely Kinga | Bioinformatics Applied in Lifesciences | Data acquisition, sorting and cleaning | No commits. *To be completed by the team.* |
| Portik Márk-Krisztián | Software Engineering | Architecture and pipelines | 88 commits (without merges). Most follow-up work: Silver, Gold and analytics refinements, dashboard pages, tests, documentation and diagrams. |
| Zoltáni Szabolcs | Software Engineering | Architecture and pipelines | 53 commits. Added the first version of most components: repository structure, Docker Compose, ingestion, the producer, Silver and Gold jobs, the orchestrator, the MongoDB loader, the streaming consumer, the real-time aggregation, the MongoDB read utilities and the first dashboard pages. Main committer on the streaming consumer. |

Commits per area (non-merge commits that name an issue):

| Area (issues) | Portik | Zoltáni |
| --- | --- | --- |
| Infrastructure (#1–#5) | 14 | 8 |
| Ingestion and simulator (#6–#8) | 5 | 5 |
| Silver, Gold, analytics (#9–#12) | 15 | 5 |
| Orchestrator, loader, streaming, data access (#13–#17) | 15 | 14 |
| Dashboard (#18–#22) | 18 | 8 |
| Tests (#23–#24) | 8 | 6 |
| Documentation (#25–#27) | 7 | 7 |

Six more commits by Portik do not name an issue. Commit counts show who committed, not how much work each person did.

## Screenshots for fallback slides

The images are in `docs/assets/screenshots/` and were captured from the running dashboard on the real batch data (71 observations). The Real-Time image shows 12 of those observations replayed as sample streaming events.

### Historical Analysis

![Historical Analysis page](assets/screenshots/historical-analysis.png)

### Temperature Analysis

![Temperature Analysis page](assets/screenshots/temperature-analysis.png)

### Correlation Analysis

![Correlation Analysis page](assets/screenshots/correlation-analysis.png)

### Real-Time Monitoring

![Real-Time Monitoring page](assets/screenshots/real-time-monitoring.png)

### Spark master UI

Captured during the rehearsal: the running stream and the completed batch pipeline (30 s). The completed "Clouded Apollo Kafka stream" with a 5 s duration is an earlier attempt that stopped because Kafka was not yet running; it restarts until Kafka is up.

![Spark master UI](assets/screenshots/spark-master-ui.png)
