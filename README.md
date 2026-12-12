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

## Architecture

```mermaid
flowchart LR
  subgraph Historical[Historical batch]
    IN[iNaturalist observations CSV] --> IB[Python ingestion]
    WX[Copernicus county temperature CSV] --> WB[Python ingestion]
    IB --> B[(Bronze Parquet<br/>Data lake)]
    WB --> B
    B --> SP[Apache Spark / PySpark<br/>validation and standardization]
    SP --> S[(Silver Parquet<br/>Data lake)]
    S --> GP[Apache Spark / PySpark<br/>monthly aggregation and analytics]
    GP --> G[(Gold Parquet<br/>Data lake)]
    G --> ML[Python MongoDB batch loader]
  end
  subgraph Realtime[Streaming observations]
    SIM[Python observation replay or simulator] --> K[Apache Kafka<br/>butterfly-observations]
    K --> SS[Apache Spark Structured Streaming]
    SS --> MR[(MongoDB observations and realtime_statistics)]
  end
  ML --> M[(MongoDB serving collections)]
  M --> D[Streamlit and Plotly dashboard]
  G --> D
```

The batch path processes historical sightings and climate data through Bronze, Silver, and Gold Parquet layers. The streaming path currently carries butterfly observation events; it is not a live weather feed. See the [detailed architecture and streaming flow](docs/architecture-diagram.md).

### Streaming flow

```mermaid
flowchart LR
  SOURCE[Observation CSV replay or synthetic events]
  PRODUCER[Python Kafka producer<br/>JSON event keyed by county]
  TOPIC[Apache Kafka<br/>butterfly-observations]
  SPARK[Apache Spark Structured Streaming<br/>validation and aggregation]
  MONGO[(MongoDB<br/>observations and realtime_statistics)]
  DASH[Streamlit and Plotly<br/>Real-Time Monitoring]
  SOURCE --> PRODUCER --> TOPIC --> SPARK --> MONGO --> DASH
```

This streaming path handles observation events and is shown separately in [architecture diagrams](docs/architecture-diagram.md).

## Setup

From the repository root, create a virtual environment and install the Python dependencies:

```bash
python3 -m venv .venv
source .venv/bin/activate
pip install -r requirements.txt
```

Copy `.env.example` to `.env` and adjust the settings for the services you use. The example uses host addresses for scripts run directly on your computer. Processes running inside the Docker Compose network need service names instead: `kafka:29092`, `mongodb:27017`, and `spark-master:7077`. These are examples of values to set in the environment for those processes; Compose currently configures its containers directly and does not load `.env` as an `env_file`.

Use the source CSV files in `data/raw/` as inputs. Generated Parquet outputs go in `data/bronze/`, `data/silver/`, and `data/gold/`; those generated files are excluded from Git.

## Technology stack

| Component | Technology / version | Purpose |
| --- | --- | --- |
| Runtime | Python 3.11+ | Ingestion, producer, storage utilities, dashboard |
| Batch and stream processing | Apache Spark / PySpark 3.5 | Transform Parquet data and consume Kafka events |
| Historical data lake | Parquet (dependency versions in Spark runtime) | Bronze, Silver, and Gold datasets under `data/` |
| Event broker | Apache Kafka, Confluent Platform 7.6.0 | Transport observation events |
| Serving store | MongoDB 7.0 | Dashboard queries, batch summaries, and realtime totals |
| Dashboard | Streamlit ≥1.37; Plotly (see requirements) | Interactive historical, temperature, correlation, and realtime pages |
| Local services | Docker Compose plugin (version depends on Docker install) | Start the local infrastructure and dashboard |
| Unit/integration tests | pytest ≥8.0; mongomock ≥4.1 | Verify processing helpers and MongoDB query behavior |

Dependency versions are specified in [requirements.txt](requirements.txt), which includes the dashboard-only set in [requirements-dashboard.txt](requirements-dashboard.txt) used by the Streamlit image; test-only dependencies are in [requirements-dev.txt](requirements-dev.txt).

## Prerequisites

- Python 3.11 or newer
- Docker Desktop or Docker Engine with the Docker Compose plugin
- Java compatible with Spark 3.5 when running PySpark outside Docker
- The repository's source CSV files in `data/raw/`

## Quick start

Create a virtual environment, install dependencies, and configure local service addresses:

```bash
python -m venv .venv
# Windows PowerShell: .venv\Scripts\Activate.ps1
# macOS/Linux: source .venv/bin/activate
pip install -r requirements.txt
cp .env.example .env
```

Start the services:

```bash
docker compose up --build -d
docker compose ps
```

Compose starts Kafka, Spark, MongoDB, the batch seed job, the Spark streaming consumer, and the dashboard. The dashboard is served at [http://localhost:8501](http://localhost:8501). Spark UI is at [http://localhost:8080](http://localhost:8080), and MongoDB is available at `mongodb://localhost:27017`.

On first startup, Compose waits for MongoDB and Spark, then runs the bundled batch pipeline if the MongoDB `observations`, `monthly_statistics`, or `correlations` collections are empty. The dashboard waits for this seed job to finish. Existing batch data is left in place; to explicitly reload it from the checked-in CSV sources, run `docker compose run --rm mongodb-seed --force`. MongoDB data persists in its named volume across `docker compose down` and normal rebuilds. `docker compose down --volumes` deletes that data, after which the next startup seeds it again. The `spark-streaming` service consumes the Kafka topic continuously; the [runbook](docs/runbook.md) covers health checks, reloads, resets, and troubleshooting.

The dashboard has four pages in the sidebar: Historical Analysis (opens first), Temperature Analysis, Correlation Analysis and Real-Time Monitoring. The county and year filters under the navigation apply to every page. Pages, filters and what to expect when MongoDB is empty or not reachable are described in the [serving visualization layer](docs/architecture/layers/08-serving-visualization.md).

To run the batch pipeline again by hand, for example after changing a processing job, run `docker exec spark-master /opt/spark/app/scripts/run_pipeline.sh --force` (add `--dry-run` to check without writing). Options and the per-stage status summary are in the [batch pipeline page](docs/pipelines/batch-pipeline.md).

To send a finite replay of source observations to Kafka, run:

```bash
python src/ingestion/observation_producer.py --mode replay --count 10
```

Images, ports and platform notes are in the [Docker setup guide](docs/dev-guide/setup.md). Stop services with `docker compose down`. By default, ZooKeeper, Kafka, and MongoDB use named volumes; `docker compose down --volumes` also deletes their persisted data.

### Run tests

The complete suite, including the MongoDB integration tests, runs in a container with Python 3.11 and Java 17, so no local Spark or Java installation is needed:

```bash
docker compose -f docker-compose.test.yml run --rm tests
```

Arguments after `tests` are passed to pytest, for example `docker compose -f docker-compose.test.yml run --rm tests tests/test_stream_processor.py -q`. Rebuild the image with `--build` after changing a requirements file.

To run the tests from a local virtual environment instead, install Java 17 and the development dependencies, start only the test database, and run pytest:

```bash
pip install -r requirements-dev.txt
docker compose -f docker-compose.test.yml up -d mongodb-test
pytest -v
```

Tests marked `integration` (the end-to-end batch test and the real-time aggregation tests) use the MongoDB service on port 27018 and are skipped when it is not running. Each test creates and drops its own database. The same suite runs in GitHub Actions on every push and pull request (`.github/workflows/tests.yml`).

## Project structure

```text
config/                 County aliases and Spark configuration
data/raw/               Source observation and temperature CSV files
data/bronze/            Ingested source-aligned Parquet (generated)
data/silver/            Validated and standardized Parquet (generated)
data/gold/              Monthly statistics and analytical outputs (generated)
docker/                 MongoDB, Spark, and Streamlit container files
docs/                   Architecture, pipeline, schema, and development docs
scripts/                Local service and connectivity helpers
src/ingestion/          CSV ingestion and Kafka observation producer
src/processing/         Bronze-to-Silver, Gold, analytics, orchestration
src/storage/            MongoDB batch loader and query client
src/streaming/          Kafka Structured Streaming consumer and aggregations
src/dashboard/          Streamlit entry point and analytical pages
tests/                  Unit tests and the Docker-backed integration test
```

## Data sources

- **iNaturalist observations:** the repository's `Parnassius_obs_cleaned.csv` contains observation IDs, dates, coordinates, and county names. iNaturalist describes its community science platform at [iNaturalist About](https://www.inaturalist.org/pages/about).
- **Copernicus temperatures:** `Romania_County_Monthly_Temperatures_2000_2026.csv` contains county-level monthly mean temperatures in °C. Copernicus Climate Data Store information is available at [climate.copernicus.eu/climate-data-store](https://climate.copernicus.eu/climate-data-store).

The processing pipeline reads the provided local files. The source records and their derived aggregates have different sampling and coverage properties; see [data dictionary](docs/data-dictionary.md).

## Pipeline stages

1. **Ingest to Bronze:** PySpark validates required source columns, adds ingestion metadata, and writes Parquet.
2. **Bronze to Silver:** parse dates and numeric coordinates, standardize county aliases, flag coordinates outside the broad Romania bounds, remove duplicate observation IDs, and unpivot monthly temperatures.
3. **Silver to Gold:** count observations by county/year/month, join them to available temperature months, and classify temperature bands.
4. **Gold analytics:** calculate county, year, and overall Pearson correlations with p-values, yearly trends, and seasonal summaries. Each correlation is computed twice: against the monthly mean temperature and against the temperature anomaly (the difference from the county's long-term mean for that calendar month), which removes the seasonal cycle shared by temperature and the flight period.
5. **MongoDB serving:** upsert observations, monthly statistics, and correlations for dashboard reads.
6. **Streaming:** replay or synthesize observation events to Kafka; Spark validates and upserts accepted observations and per-county realtime statistics to MongoDB.
7. **Dashboard:** query MongoDB to show historical observation patterns, temperature summaries, correlations, and a live monitoring view.

For detailed component flows see [batch pipeline](docs/pipelines/batch-pipeline.md), [streaming pipeline](docs/pipelines/streaming-pipeline.md), and [MongoDB data model](docs/data-model.md).

## Dashboard screenshots

The dashboard contains Historical Analysis, Temperature Analysis, Correlation Analysis, and Real-Time Monitoring pages. Screenshots are not included yet; capture them after starting the app with representative MongoDB data so that each image reflects the rendered application rather than a placeholder. The pages and their required data are described in [dashboard documentation](docs/README.md).

## Known limitations

- The observation dataset is small (71 records in the supplied snapshot) and represents reported sightings, not population abundance.
- Citizen-science observations can be affected by observer effort, access, season, and reporting behavior.
- Copernicus monthly county averages and sightings are aggregated at different source grains; correlation is descriptive and does not demonstrate causality.
- Missing temperature measurements remain null; absence of an observation record does not prove that butterflies were absent.
- The streaming implementation publishes butterfly observation events, while the original proposal discussed incoming weather events.
- The batch pipeline and the streaming path were verified in isolated containers with the project's Spark image; rehearse a full `docker compose up` on the presentation machine, because the first start downloads images and Spark connector packages.

## References

1. iNaturalist. [About iNaturalist](https://www.inaturalist.org/pages/about).
2. Copernicus Climate Change Service. [Climate Data Store](https://climate.copernicus.eu/climate-data-store).
3. Haris, A., Józan, Z., Roller, L., Šima, P., & Tóth, S. (2024). Changes in Population Densities and Species Richness of Pollinators in the Carpathian Basin during the Last 50 Years (Hymenoptera, Diptera, Lepidoptera). *Diversity, 16*(6). [https://doi.org/10.3390/d16060328](https://doi.org/10.3390/d16060328).
4. Rákosy, L. et al. (2021). *Romanian Red List of Lepidoptera*. [Reference record](https://www.researchgate.net/publication/373633048_Romanian_Red_List_of_Lepidoptera_2021).
5. Vizauer, T.-C., Crișan, A., & Rákosy, L. (2025). The status of protected butterfly species in Romania in the context of national and EU legislation. *Entomologica Romanica, 29*, 48–65. [https://doi.org/10.24193/entomolrom.29.27](https://doi.org/10.24193/entomolrom.29.27).

## Further documentation

Start at the [documentation index](docs/README.md) for architecture decisions, component contracts, pipeline details, MongoDB schema, presentation notes, and the Git workflow. See the [repository file map](docs/architecture/layers/file-map.md) for a directory-to-component reference.
