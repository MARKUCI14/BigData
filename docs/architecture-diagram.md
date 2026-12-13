# Architecture Diagrams

The diagrams show the repository's implemented data paths. Historical temperature data is handled in the batch pipeline. Kafka currently carries Clouded Apollo observations, not weather events.

## End-to-end architecture

```mermaid
flowchart LR
  subgraph Sources[Source data]
    OBS[iNaturalist observation CSV]
    TEMP[Copernicus monthly county temperature CSV]
    REPLAY[Observation replay or synthetic generator]
  end

  subgraph Batch[Historical batch path]
    INGEST[Python and PySpark ingestion]
    BRONZE[(Bronze Parquet)]
    SILVER_JOB[PySpark validation, standardization, temperature unpivot]
    SILVER[(Silver Parquet)]
    GOLD_JOB[PySpark join, counts, trends, seasonal and correlation analytics]
    GOLD[(Gold Parquet)]
    MONGO_LOAD[Python MongoDB batch loader]
    OBS --> INGEST
    TEMP --> INGEST
    INGEST --> BRONZE --> SILVER_JOB --> SILVER --> GOLD_JOB --> GOLD --> MONGO_LOAD
  end

  subgraph Stream[Streaming observation path]
    PRODUCER[Python Kafka producer]
    KAFKA[Apache Kafka<br/>butterfly-observations]
    SPARK_STREAM[Spark Structured Streaming<br/>validation and micro-batch aggregation]
    DEAD[Dead-letter Parquet]
    REPLAY --> PRODUCER --> KAFKA --> SPARK_STREAM
    SPARK_STREAM --> DEAD
  end

  subgraph Serving[Serving and visualization]
    MONGO[(MongoDB<br/>observations, monthly_statistics,<br/>correlations, realtime_statistics)]
    DASH[Streamlit and Plotly dashboard]
  end

  MONGO_LOAD --> MONGO
  SPARK_STREAM --> MONGO
  MONGO --> DASH
  GOLD --> DASH
```

## Streaming flow

```mermaid
flowchart LR
  SOURCE[Observation CSV replay or synthetic events]
  PRODUCER[Python producer<br/>JSON event, county key]
  TOPIC[Kafka topic<br/>butterfly-observations]
  CONSUMER[Spark Structured Streaming<br/>schema validation and county normalization]
  VALID{Valid observation?}
  DEAD[Dead-letter Parquet<br/>reason, raw event, Kafka offset]
  MONGO_OBS[(MongoDB observations<br/>idempotent upsert)]
  AGG[Realtime county aggregation<br/>counts and recent events]
  MONGO_STATS[(MongoDB realtime_statistics)]
  DASH[Streamlit Real-Time Monitoring<br/>periodic MongoDB polling]

  SOURCE --> PRODUCER --> TOPIC --> CONSUMER --> VALID
  VALID -- no --> DEAD
  VALID -- yes --> MONGO_OBS
  VALID -- yes --> AGG --> MONGO_STATS
  MONGO_OBS --> DASH
  MONGO_STATS --> DASH
```

## Batch pipeline in detail

Every box is a stage of `src/processing/run_batch_pipeline.py`. A stage runs only after the stages it depends on succeeded, and it is skipped when its outputs are newer than its inputs (unless `--force` is given). The group on each stage is what `--stages` selects.

```mermaid
flowchart TB
  subgraph RAW["data/raw (checked in)"]
    RAW_OBS["Parnassius_obs_cleaned.csv<br/>id, observed_on, latitude, longitude, place_county_name"]
    RAW_TEMP["Romania_County_Monthly_Temperatures_2000_2026.csv<br/>County, one column per month (XYYYY.MM)"]
  end

  subgraph INGEST["group: ingest"]
    S1["ingest-observations<br/>required columns, date parsing,<br/>metadata columns, partition by year"]
    S2["ingest-temperatures<br/>drop row index, numeric months,<br/>metadata columns"]
  end

  subgraph BRONZE["data/bronze (source-aligned Parquet)"]
    B_OBS[("observations/<br/>year=YYYY")]
    B_TEMP[("temperatures/")]
  end

  subgraph SILVER_STAGES["group: bronze-to-silver"]
    S3["silver-observations<br/>canonical county, coordinate flag,<br/>drop invalid dates and duplicate ids"]
    S4["silver-temperatures<br/>canonical county, unpivot months<br/>to one row per county and month"]
  end

  subgraph SILVER["data/silver (validated Parquet)"]
    SV_OBS[("observations/<br/>year=YYYY")]
    SV_TEMP[("temperatures/<br/>year=YYYY")]
  end

  subgraph GOLD_STAGES["group: silver-to-gold"]
    S5["gold-monthly-statistics<br/>count per county-month, left join to temperatures,<br/>anomaly and temperature category"]
    S6["gold-analytics<br/>Pearson r and p-value (raw and anomaly),<br/>yearly trends, seasonal patterns"]
  end

  subgraph GOLD["data/gold (analytical Parquet)"]
    G_MONTHLY[("monthly_county_stats/<br/>year=YYYY")]
    G_CORR[("correlations/")]
    G_TREND[("trends/<br/>year=YYYY")]
    G_SEASON[("seasonal_patterns/")]
    G_META["analytics_metadata.json"]
  end

  S7["gold-to-mongodb (group: all only)<br/>bulk upserts on unique keys,<br/>removes documents of older loads"]
  MONGO[("MongoDB bigdata<br/>observations, monthly_statistics, correlations")]

  RAW_OBS --> S1 --> B_OBS --> S3 --> SV_OBS
  RAW_TEMP --> S2 --> B_TEMP --> S4 --> SV_TEMP
  SV_OBS --> S5
  SV_TEMP --> S5
  S5 --> G_MONTHLY --> S6
  S6 --> G_CORR
  S6 --> G_TREND
  S6 --> G_SEASON
  S6 --> G_META
  SV_OBS --> S7
  G_MONTHLY --> S7
  G_CORR --> S7
  S7 --> MONGO
```

`county_mapping.json` (in `config/`) supplies the canonical county names to both Silver stages. Details of each stage are in the [batch pipeline](pipelines/batch-pipeline.md) page and the fields of every dataset are in the [data dictionary](data-dictionary.md).

## Docker Compose runtime

The services of `docker-compose.yml` and their start order (an arrow means "starts after"). Host ports are shown in brackets.

```mermaid
flowchart LR
  ZK["zookeeper<br/>cp-zookeeper 7.6.0"]
  KAFKA["kafka<br/>cp-kafka 7.6.0 [9092]"]
  INIT["kafka-init<br/>creates butterfly-observations"]
  MONGODB["mongodb<br/>mongo 7.0 [27017]"]
  MASTER["spark-master<br/>Spark 3.5.3 [8080, 7077]"]
  WORKER["spark-worker<br/>Spark 3.5.3 [8081]"]
  SEED["mongodb-seed<br/>runs the batch pipeline once,<br/>when collections are empty"]
  STREAM["spark-streaming<br/>Structured Streaming consumer"]
  DASH["streamlit<br/>dashboard [8501]"]

  ZK --> KAFKA --> INIT
  MASTER --> WORKER
  MONGODB --> SEED
  MASTER --> SEED
  WORKER --> SEED
  INIT --> STREAM
  SEED --> STREAM
  SEED --> DASH
```

The producer (`src/ingestion/observation_producer.py`) is not a Compose service: run it by hand from the host (`localhost:9092`) when you want to send events.

## Serving store and dashboard

Which writer fills which MongoDB collection, and how the dashboard pages read them: every page goes through the same read-only client. The Correlation Analysis page recalculates its coefficients from `monthly_statistics` for the selected counties and years, so it does not read the precomputed `correlations` collection.

```mermaid
flowchart LR
  LOADER["load_to_mongodb.py<br/>(batch)"]
  STREAMJOB["stream_processor.py and<br/>realtime_aggregator.py (stream)"]

  subgraph MONGO["MongoDB database bigdata"]
    C_OBS[("observations")]
    C_MON[("monthly_statistics")]
    C_COR[("correlations")]
    C_RT[("realtime_statistics")]
  end

  CLIENT["mongodb_client.py<br/>read-only queries with retries"]

  subgraph PAGES["Streamlit pages"]
    P1["Historical Analysis"]
    P2["Temperature Analysis"]
    P3["Correlation Analysis"]
    P4["Real-Time Monitoring"]
  end

  LOADER --> C_OBS
  LOADER --> C_MON
  LOADER --> C_COR
  STREAMJOB --> C_OBS
  STREAMJOB --> C_RT
  C_OBS --> CLIENT
  C_MON --> CLIENT
  C_COR --> CLIENT
  C_RT --> CLIENT
  CLIENT --> P1
  CLIENT --> P2
  CLIENT --> P3
  CLIENT --> P4
```

Both writers add documents to `observations`: the batch loader writes `source = "batch"` documents, and the streaming job adds `source = "stream"` documents and the real-time fields. See the [MongoDB schema](mongodb-schema.md).

The historical batch path reads local source CSVs into Parquet and then MongoDB. Docker Compose defines the local service topology; see the [quick start](../README.md#quick-start) and [service configuration](../docker-compose.yml).
