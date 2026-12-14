# Clouded Apollo Analytics Architecture

The platform compares Romanian county-level monthly temperatures with reported Clouded Apollo (*Parnassius mnemosyne*) observations. Historical data uses a PySpark batch pipeline and Parquet medallion layers. A Kafka and Spark Structured Streaming path processes observation events, and MongoDB serves both paths to the Streamlit dashboard.

```mermaid
flowchart LR
  O[iNaturalist CSV] --> BI[PySpark ingestion] --> B[(Bronze Parquet)]
  T[Copernicus temperature CSV] --> BI
  B --> SJOB[PySpark cleaning and standardization] --> S[(Silver Parquet)]
  S --> GJOB[County-month aggregation and analytics] --> G[(Gold Parquet)]
  G --> L[MongoDB batch loader]
  R[Observation replay or simulator] --> K[Kafka]
  K --> SS[Spark Structured Streaming]
  SS --> M[(MongoDB)]
  L --> M
  M --> D[Streamlit and Plotly dashboard]
```

The Kafka path currently carries butterfly observation events, not weather events. Observation counts are recorded sightings, not population estimates; correlation describes association and does not establish causation.

See [detailed architecture diagrams](docs/architecture-diagram.md), [data dictionary](docs/data-dictionary.md), [system overview](docs/architecture/system-overview.md), [batch pipeline](docs/pipelines/batch-pipeline.md), and [streaming pipeline](docs/pipelines/streaming-pipeline.md). Docker Compose and the end-to-end service path are configured but should be validated on the target machine before a live demonstration.

## Known limitations

- **Small dataset.** The supplied snapshot has 71 observation records, from 19 counties. Only 47 of the 13,482 county-months in the temperature data contain a sighting. The counts are reported sightings, not population estimates, and a month without a record does not show that the butterfly was absent.
- **Observer effort.** Citizen-science records depend on where and when people looked and what they chose to report, so a pattern in the counts can reflect observer behavior rather than the butterflies.
- **Association, not causation.** Copernicus gives a monthly mean per county, while a sighting is a single point in space and time. The correlations are descriptive. On the supplied data the overall coefficient against the monthly mean temperature is 0.036, which is negligible in size, and the correlation is undefined for about half of the groups because their counts do not vary. See [data notes](docs/data-notes.md).
- **Missing temperatures.** A month without a measurement stays null in Silver and Gold; it is not filled in.
- **Observation stream only.** The Kafka stream carries butterfly observation events, replayed from the historical CSV or generated synthetically. The proposal's weather-event stream is not implemented.
- **Local storage and single-node services.** Bronze, Silver and Gold are local Parquet folders, not Delta Lake or Apache Iceberg tables. Docker Compose runs one Kafka broker (replication factor 1), one Spark worker and one MongoDB instance, so there is no fault tolerance.
- **Polling, not push.** The Real-Time Monitoring page polls MongoDB at an interval set in the sidebar; it is not a push connection. The other pages show the data of the last batch load.
- **No continuous integration.** The automated tests run locally in Docker (`docker compose -f docker-compose.test.yml run --rm tests`). The GitHub Actions workflow in `.github/workflows/tests.yml` is disabled.
- **Rehearse the full start.** The batch pipeline and the stream were verified in isolated containers. The first `docker compose up` downloads images and Spark connector packages, so rehearse it on the machine used for a demonstration.
- **First visit to a page address.** Opening a dashboard page address directly (for example `/correlation-analysis`) on a freshly started server can show a "Page not found" dialog once. Open the dashboard's start page first, then use the sidebar.

