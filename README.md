# Clouded Apollo Analytics in Romania

This project explores how monthly county-level temperature relates to recorded sightings of the Clouded Apollo (*Parnassius mnemosyne*) in Romania.

**Research question:** How are reported Clouded Apollo observations associated with environmental temperature across Romanian counties and months?

Reported sightings are not population estimates. Observer effort and reporting bias affect the records, and correlation does not establish causation.

## Team

**Team work dream work**

- Alixandrescu Elena-Adina — Bioinformatics Applied in Lifesciences
- Faur Ucu-Mihai — Bioinformatics Applied in Lifesciences
- Gergely Kinga — Bioinformatics Applied in Lifesciences
- Portik Márk-Krisztián — Software Engineering
- Zoltáni Szabolcs — Software Engineering

The Bioinformatics students acquired, sorted and cleaned the datasets; the Software Engineering students planned the architecture and the pipelines.

## Architecture

```mermaid
flowchart TB
  subgraph BATCH["Historical batch path"]
    direction TB
    OBS["SOURCE · iNaturalist observations<br/>CSV · data/raw"]
    TEMP["SOURCE · Copernicus county temperatures<br/>CSV · data/raw"]
    ING_OBS["INGESTION · ingest_observations.py<br/>Python · PySpark 3.5.3"]
    ING_TEMP["INGESTION · ingest_temperatures.py<br/>Python · PySpark 3.5.3"]
    BRONZE[("BRONZE · data/bronze<br/>Parquet · source-aligned")]
    SB1["SPARK BATCH 3.5.3<br/>bronze_to_silver_*.py<br/>cleaning, county names, unpivot"]
    SILVER[("SILVER · data/silver<br/>Parquet · validated, standardized")]
    SB2["SPARK BATCH 3.5.3<br/>silver_to_gold.py, compute_correlations.py<br/>joins, counts, Pearson r"]
    GOLD[("GOLD · data/gold<br/>Parquet · county-month statistics,<br/>correlations, trends")]
    LOADER["LOADER · load_to_mongodb.py<br/>Python · PyMongo 4.10"]
    OBS -- "CSV" --> ING_OBS
    TEMP -- "CSV" --> ING_TEMP
    ING_OBS --> BRONZE
    ING_TEMP --> BRONZE
    BRONZE --> SB1 --> SILVER --> SB2 --> GOLD
    SILVER -- "observations" --> LOADER
    GOLD -- "statistics" --> LOADER
  end

  subgraph STREAM["Streaming path"]
    direction TB
    SIM["SOURCE · Streaming simulator<br/>CSV replay or synthetic events"]
    PROD["INGESTION · observation_producer.py<br/>Python · kafka-python"]
    KAFKA["KAFKA · Apache Kafka 7.6.0<br/>topic butterfly-observations"]
    SS["SPARK STREAMING 3.5.3<br/>stream_processor.py<br/>10 s micro-batches"]
    DEAD[("DEAD LETTERS<br/>data/bronze/dead_letters<br/>Parquet · rejected events")]
    SIM -- "events" --> PROD
    PROD -- "JSON, key = county" --> KAFKA
    KAFKA -- "subscribe" --> SS
    SS -- "rejected" --> DEAD
  end

  subgraph MONGO["MongoDB 7.0 · database bigdata"]
    direction LR
    C_OBS[("observations")]
    C_MON[("monthly_<br/>statistics")]
    C_COR[("correlations")]
    C_RT[("realtime_<br/>statistics")]
  end

  DASH["DASHBOARD · Streamlit + Plotly<br/>Historical · Temperature · Correlation · Real-Time<br/>read-only PyMongo client"]

  LOADER -- "bulk upsert" --> C_OBS
  LOADER -- "bulk upsert" --> C_MON
  LOADER -- "bulk upsert" --> C_COR
  SS -- "upsert" --> C_OBS
  SS -- "county counts" --> C_RT
  C_MON -. "temperature lookup" .-> SS

  C_OBS --> DASH
  C_MON --> DASH
  C_COR --> DASH
  C_RT -- "polling" --> DASH

  subgraph KEY["Legend"]
    direction LR
    K1["Data source"] ~~~ K2["Python script"] ~~~ K3["Apache Kafka"] ~~~ K4["Apache Spark"] ~~~ K5["Parquet layer"] ~~~ K9["MongoDB"] ~~~ K10["Dashboard"]
  end
  DASH ~~~ KEY

  classDef source fill:#fff4d6,stroke:#b7791f,color:#1a1a1a;
  classDef python fill:#e3f2fd,stroke:#1565c0,color:#1a1a1a;
  classDef kafka fill:#e0f7fa,stroke:#00838f,color:#1a1a1a;
  classDef spark fill:#fde7f3,stroke:#ad1457,color:#1a1a1a;
  classDef bronze fill:#f5d9c0,stroke:#a0522d,color:#1a1a1a;
  classDef silver fill:#e6e9ee,stroke:#6b7280,color:#1a1a1a;
  classDef gold fill:#fff2b3,stroke:#b8860b,color:#1a1a1a;
  classDef dead fill:#fde2e2,stroke:#c0392b,color:#1a1a1a;
  classDef mongo fill:#dcedc8,stroke:#558b2f,color:#1a1a1a;
  classDef ui fill:#ede7f6,stroke:#5e35b1,color:#1a1a1a;
  classDef frame fill:#fafafa,stroke:#9e9e9e,color:#333333;
  class OBS,TEMP,SIM,K1 source;
  class ING_OBS,ING_TEMP,PROD,LOADER,K2 python;
  class KAFKA,K3 kafka;
  class SB1,SB2,SS,K4 spark;
  class BRONZE bronze;
  class SILVER silver;
  class GOLD,K5 gold;
  class DEAD dead;
  class C_OBS,C_MON,C_COR,C_RT,K9 mongo;
  class DASH,K10 ui;
  class BATCH,STREAM,MONGO,KEY frame;
```

The batch path processes historical sightings and climate data through Bronze, Silver, and Gold Parquet layers and loads the results into MongoDB. The streaming path currently carries butterfly observation events, replayed from the historical CSV or generated synthetically; it is not a live weather feed. The dashboard reads only MongoDB. The [architecture diagrams](docs/architecture-diagram.md) page holds the same diagrams and adds a stage-by-stage view of the batch pipeline, the Docker Compose services and the serving store.

### Streaming flow

```mermaid
flowchart TB
  SOURCE["Streaming simulator<br/>replay of data/raw observations<br/>or synthetic events"]
  PRODUCER["Producer · observation_producer.py<br/>Python · kafka-python"]
  TOPIC["Apache Kafka 7.6.0<br/>topic butterfly-observations<br/>3 partitions · key = county"]
  SPARK["Spark Structured Streaming 3.5.3 · stream_processor.py<br/>JSON parse, schema and range checks,<br/>county standardization · 10 s micro-batches"]
  VALID{"Valid<br/>observation?"}
  DEAD[("Dead-letter Parquet<br/>topic, partition, offset,<br/>raw value, reason")]
  UPSERT["Upsert by observation_id<br/>Spark MongoDB connector 10.4"]
  AGG["update_realtime_statistics · realtime_aggregator.py<br/>PyMongo · counts, 1-minute windows, recent events"]
  MONGO_OBS[("MongoDB 7.0<br/>observations")]
  MONGO_RT[("MongoDB 7.0<br/>realtime_statistics")]
  MONGO_MON[("MongoDB 7.0<br/>monthly_statistics")]
  DASH["Streamlit + Plotly<br/>Real-Time Monitoring page<br/>polls every 5 to 60 s"]

  SOURCE -- "events" --> PRODUCER
  PRODUCER -- "JSON message" --> TOPIC
  TOPIC -- "subscribe" --> SPARK
  SPARK --> VALID
  VALID -- "no" --> DEAD
  VALID -- "yes" --> UPSERT --> MONGO_OBS
  VALID -- "yes" --> AGG --> MONGO_RT
  MONGO_MON -. "temperature of the county-month" .-> AGG
  MONGO_OBS --> DASH
  MONGO_RT --> DASH

  classDef source fill:#fff4d6,stroke:#b7791f,color:#1a1a1a;
  classDef python fill:#e3f2fd,stroke:#1565c0,color:#1a1a1a;
  classDef kafka fill:#e0f7fa,stroke:#00838f,color:#1a1a1a;
  classDef spark fill:#fde7f3,stroke:#ad1457,color:#1a1a1a;
  classDef dead fill:#fde2e2,stroke:#c0392b,color:#1a1a1a;
  classDef mongo fill:#dcedc8,stroke:#558b2f,color:#1a1a1a;
  classDef ui fill:#ede7f6,stroke:#5e35b1,color:#1a1a1a;
  class SOURCE source;
  class PRODUCER,AGG python;
  class TOPIC kafka;
  class SPARK,UPSERT,VALID spark;
  class DEAD dead;
  class MONGO_OBS,MONGO_RT,MONGO_MON mongo;
  class DASH ui;
```


## Technology stack

| Component | Technology and version | Purpose |
| --- | --- | --- |
| Language | Python 3.11 (dashboard and test images); Python 3.8 in the Spark image | Ingestion, producer, storage utilities, dashboard |
| Batch and stream processing | Apache Spark / PySpark 3.5.3 (`apache/spark:3.5.3-python3`, Java 11) | Bronze, Silver and Gold jobs; Structured Streaming |
| Spark connectors | `spark-sql-kafka-0-10_2.12:3.5.3`, `mongo-spark-connector_2.12:10.4.0` | Read Kafka in the streaming job (`config/spark-defaults.conf`) |
| Data lake | Parquet files on the local filesystem (`data/`) | Bronze, Silver and Gold datasets |
| Event broker | Apache Kafka, Confluent Platform 7.6.0 (`cp-kafka`, `cp-zookeeper`) | Transport observation events |
| Kafka client | kafka-python ≥ 2.0.3 and < 3 | The observation producer |
| Serving store | MongoDB 7.0; PyMongo 4.10.1 in the Spark image, ≥ 4.6 in the dashboard | Dashboard queries, batch summaries and real-time totals |
| Dashboard | Streamlit ≥ 1.51, Plotly ≥ 5.24, pandas ≥ 2.1, SciPy ≥ 1.11 | Interactive pages. The built image has Streamlit 1.68.0, Plotly 7.2.0, pandas 3.1.2 and SciPy 1.17.1 |
| Containers | Docker and the Docker Compose plugin | Run all services locally |
| Tests | pytest ≥ 8.0, mongomock ≥ 4.1; test image with Python 3.11 and Java 17 | Unit and integration tests |

Dependency ranges are in [requirements.txt](requirements.txt), which includes the dashboard set in [requirements-dashboard.txt](requirements-dashboard.txt); test-only packages are in [requirements-dev.txt](requirements-dev.txt). The versions of the built images are those installed when the images were built, so a later rebuild can pick up newer releases within the ranges.

## Prerequisites

- Docker Desktop or Docker Engine with the Docker Compose plugin
- Python 3.11 or newer, only to run the pipeline or the producer from your own machine
- Java 11 or 17 (compatible with Spark 3.5), only to run PySpark outside Docker
- The repository's source CSV files in `data/raw/`

## Quick start

```bash
git clone https://github.com/MARKUCI14/BigData.git
cd BigData
docker compose up --build -d
docker compose ps
```

Then open [http://localhost:8501](http://localhost:8501) for the dashboard. Spark UI is at [http://localhost:8080](http://localhost:8080) and MongoDB is available at `mongodb://localhost:27017`.

Compose starts ZooKeeper, Kafka, Spark, MongoDB, the batch seed job, the Spark streaming consumer and the dashboard. On first startup it waits for MongoDB and Spark, then runs the bundled batch pipeline if the MongoDB `observations`, `monthly_statistics` or `correlations` collection is empty. The dashboard waits for this seed job to finish. Existing batch data is left in place; to reload it from the checked-in CSV files, run `docker compose run --rm mongodb-seed --force`. MongoDB data persists in its named volume across `docker compose down` and normal rebuilds. `docker compose down --volumes` deletes that data (and the Kafka and ZooKeeper volumes), and the next startup seeds MongoDB again. The `spark-streaming` service consumes the Kafka topic continuously.

### Run the pipeline and the producer yourself (optional)

After the services are up you can run the same code from your machine. This needs a virtual environment, Java, and the ports above published by Compose:

```bash
python -m venv .venv
# Windows PowerShell: .venv\Scripts\Activate.ps1
# macOS/Linux: source .venv/bin/activate
pip install -r requirements.txt

# Raw CSV -> Bronze -> Silver -> Gold -> MongoDB (localhost:27017)
python src/processing/run_batch_pipeline.py --stages all

# Send ten replayed observations to Kafka (localhost:9092); the dashboard's Real-Time page shows them
python src/ingestion/observation_producer.py --mode replay --count 10
```

The pipeline writes Parquet under `data/` and reuses a stage's output when it is newer than its inputs; add `--force` to rebuild everything and `--dry-run` to validate without writing. Inside the Spark containers, `docker exec spark-master /opt/spark/app/scripts/run_pipeline.sh --force` runs the same stages on the cluster. Options and the per-stage status summary are in the [batch pipeline page](docs/pipelines/batch-pipeline.md).

Settings for scripts run on your machine are in `.env.example` (copy it to `.env`). Processes running inside the Compose network need service names instead: `kafka:29092`, `mongodb:27017` and `spark-master:7077`. Compose configures its containers directly and does not read `.env`.

The dashboard has four pages in the sidebar: Historical Analysis (opens first), Temperature Analysis, Correlation Analysis and Real-Time Monitoring. The county and year filters under the navigation apply to every page. Pages, filters and what to expect when MongoDB is empty or not reachable are described in the [serving visualization layer](docs/architecture/layers/08-serving-visualization.md).

Images, ports and platform notes are in the [Docker setup guide](docs/dev-guide/setup.md); health checks, reloads, resets and troubleshooting are in the [runbook](docs/runbook.md). Stop the services with `docker compose down`.

### Run tests

The complete suite, including the MongoDB integration tests, runs in a container with Python 3.11 and Java 17, so no local Spark or Java installation is needed:

```bash
docker compose -f docker-compose.test.yml run --rm tests
```

Arguments after `tests` are passed to pytest, for example `docker compose -f docker-compose.test.yml run --rm tests tests/test_integration.py -v`. Rebuild the image with `--build` after changing a requirements file.

To run the tests from a local virtual environment instead, install Java 17 and the development dependencies, start only the test database, and run pytest:

```bash
pip install -r requirements-dev.txt
docker compose -f docker-compose.test.yml up -d mongodb-test
pytest -v
```

Tests marked `integration` (the end-to-end batch test in `tests/test_integration.py` and the real-time aggregation tests) use the MongoDB test service on port 27018. When `MONGO_TEST_URI` is set, as the Docker runner does, they fail if MongoDB cannot be reached; when it is not set they are skipped. Each test uses its own database and drops it. The integration test runs the whole batch pipeline on a small slice of the real data kept in `tests/fixtures/` and checks every layer. The GitHub Actions workflow in `.github/workflows/tests.yml` is currently disabled, so run the suite yourself before you open a pull request.

## Project structure

```text
Architecture.md         Architecture summary and known limitations
ProjectProposal.md      Original project proposal and bibliography
config/                 County aliases, Spark and Kafka configuration
data/raw/               Source observation and temperature CSV files
data/bronze/            Ingested source-aligned Parquet (generated)
data/silver/            Validated and standardized Parquet (generated)
data/gold/              Monthly statistics and analytical outputs (generated)
docker/                 MongoDB, Spark, Streamlit and test container files
docker-compose.yml      Local platform: Kafka, Spark, MongoDB, seed job, dashboard
docker-compose.test.yml Test runner and the test MongoDB
docs/                   Architecture, pipeline, schema and development docs
docs/assets/            Architecture image and dashboard screenshots
scripts/                Pipeline launcher, MongoDB seed job and connectivity helpers
src/ingestion/          CSV ingestion and Kafka observation producer
src/processing/         Bronze-to-Silver, Gold, analytics and orchestration
src/storage/            MongoDB batch loader and read-only query client
src/streaming/          Kafka Structured Streaming consumer and aggregations
src/dashboard/          Streamlit entry point and the four analytical pages
tests/                  Unit tests and the end-to-end integration test
tests/fixtures/         Small real-data slice used by the integration test
```

A directory-to-component reference is in the [repository file map](docs/architecture/layers/file-map.md).

## Data sources

- **iNaturalist observations:** `data/raw/Parnassius_obs_cleaned.csv` holds 71 observations of *Parnassius mnemosyne* with observation ID, date, coordinates and county name. iNaturalist is a community science platform: [About iNaturalist](https://www.inaturalist.org/pages/about) (reference 1).
- **Copernicus temperatures:** `data/raw/Romania_County_Monthly_Temperatures_2000_2026.csv` holds the monthly mean temperature in °C for 42 counties from January 2000 to September 2026, derived from Copernicus climate data: [Copernicus Climate Data Store](https://climate.copernicus.eu/climate-data-store) (reference 2).

The pipeline reads these local files. The two sources have different grains and coverage (a point in space and time against a county-month average), which the [data dictionary](docs/data-dictionary.md) and the [data notes](docs/data-notes.md) describe.

## Pipeline stages

The orchestrator `src/processing/run_batch_pipeline.py` runs seven stages in dependency order (stage names in brackets):

1. **Ingest to Bronze** (`ingest-observations`, `ingest-temperatures`): PySpark validates required source columns, adds ingestion metadata, and writes Parquet.
2. **Bronze to Silver** (`silver-observations`, `silver-temperatures`): parse dates and numeric coordinates, standardize county aliases, flag coordinates outside the broad Romania bounds, remove duplicate observation IDs, and unpivot monthly temperatures to one row per county and month.
3. **Silver to Gold** (`gold-monthly-statistics`): count observations by county, year and month, join them to the temperature months, compute the temperature anomaly and classify temperature bands.
4. **Gold analytics** (`gold-analytics`): calculate county, year and overall Pearson correlations with p-values, yearly trends and seasonal summaries. Each correlation is computed twice: against the monthly mean temperature and against the temperature anomaly (the difference from the county's long-term mean for that calendar month), which removes the seasonal cycle shared by temperature and the flight period.
5. **MongoDB serving** (`gold-to-mongodb`): upsert observations, monthly statistics and correlations for dashboard reads.
6. **Streaming:** replay or synthesize observation events to Kafka; Spark validates them, sends rejected messages to a dead-letter Parquet path, and upserts accepted observations and per-county real-time statistics to MongoDB.
7. **Dashboard:** query MongoDB to show historical observation patterns, temperature summaries, correlations and a live monitoring view.

For detailed component flows see the [batch pipeline](docs/pipelines/batch-pipeline.md), the [streaming pipeline](docs/pipelines/streaming-pipeline.md) and the [MongoDB data model](docs/data-model.md). Every field of every layer is defined in the [data dictionary](docs/data-dictionary.md).

## Dashboard screenshots

The screenshots show the dashboard on the batch data of this repository (71 observations, 42 counties of temperature data). The Real-Time Monitoring image uses 12 of the same observations replayed as sample streaming events, so that the page shows an active stream.

### Historical Analysis

Yearly trend, monthly distribution, county ranking and a map of the observation locations.

![Historical Analysis page](docs/assets/screenshots/historical-analysis.png)

### Temperature Analysis

County and month heatmap, yearly temperature evolution, the monthly pattern, a county comparison and a per-county trend with linear fits.

![Temperature Analysis page](docs/assets/screenshots/temperature-analysis.png)

### Correlation Analysis

Scatter of observations against temperature anomaly, the plain-language interpretation, a coefficient table with confidence intervals, a seasonal overlay and per-county panels.

![Correlation Analysis page](docs/assets/screenshots/correlation-analysis.png)

### Real-Time Monitoring

Stream status, counts per county, the newest events and a map. The events shown are sample replays.

![Real-Time Monitoring page](docs/assets/screenshots/real-time-monitoring.png)

## Known limitations

These are also recorded in [Architecture.md](Architecture.md#known-limitations).

- The observation dataset is small (71 records, 19 counties with sightings) and represents reported sightings, not population abundance.
- Citizen-science observations can be affected by observer effort, access, season and reporting behavior.
- Copernicus monthly county averages and sightings are aggregated at different grains; correlation is descriptive and does not demonstrate causality. On the supplied data the overall correlation with the monthly mean temperature is negligible (0.036), and it is undefined for about half of the groups.
- Missing temperature measurements remain null; absence of an observation record does not prove that butterflies were absent.
- The streaming implementation publishes butterfly observation events, while the original proposal discussed incoming weather events.
- Bronze, Silver and Gold are local Parquet folders (not Delta Lake or Iceberg), and Compose runs one Kafka broker, one Spark worker and one MongoDB instance.
- The Real-Time Monitoring page polls MongoDB; it is not a push connection.
- The automated tests run locally in Docker; the GitHub Actions workflow is disabled.
- The batch pipeline and the stream were verified in isolated containers; rehearse a full `docker compose up` on the presentation machine, because the first start downloads images and Spark connector packages.
- Opening a dashboard page address directly on a freshly started server can show a "Page not found" dialog once; open the start page first.

## Bibliography

1. iNaturalist. [About iNaturalist](https://www.inaturalist.org/pages/about).
2. Copernicus Climate Change Service. [Climate Data Store](https://climate.copernicus.eu/climate-data-store).
3. Haris, A., Józan, Z., Roller, L., Šima, P., & Tóth, S. (2024). Changes in Population Densities and Species Richness of Pollinators in the Carpathian Basin during the Last 50 Years (Hymenoptera, Diptera, Lepidoptera). *Diversity, 16*(6). [https://doi.org/10.3390/d16060328](https://doi.org/10.3390/d16060328).
4. Rákosy, L., Kovács, S., Stănescu, M., Székely, L., Corduneanu, C., Crișan, A., & Dincă, V. (2021). *Lista roșie a fluturilor din România = Romanian red list of Lepidoptera*. [https://www.researchgate.net/publication/373633048_Romanian_Red_List_of_Lepidoptera_2021](https://www.researchgate.net/publication/373633048_Romanian_Red_List_of_Lepidoptera_2021).
5. Vizauer, T.-C., Crișan, A., & Rákosy, L. (2025). The status of protected butterfly species in Romania in the context of national and EU legislation. *Entomologica Romanica, 29*, 48–65. [https://doi.org/10.24193/entomolrom.29.27](https://doi.org/10.24193/entomolrom.29.27).

## Further documentation

Start at the [documentation index](docs/README.md) for architecture decisions, component contracts, pipeline details, the MongoDB schema, presentation notes and the Git workflow.
