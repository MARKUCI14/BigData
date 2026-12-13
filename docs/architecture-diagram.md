# Architecture Diagrams

These diagrams show the data paths that the repository implements. Historical temperature data goes through the batch pipeline. Kafka carries Clouded Apollo observation events, replayed from the historical CSV or generated synthetically; it does not carry weather events. The proposal's weather stream is a known gap (see [Architecture.md](../Architecture.md#known-limitations)), and the proposal's target architecture is drawn in the [system overview](architecture/system-overview.md#target-architecture).

The dashboard reads only MongoDB. Gold Parquet reaches the dashboard through the batch loader.

## End-to-end architecture

Colour shows the kind of component, as in the legend. Every component names its technology, and the Parquet layers show where the files are written under `data/`.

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

Reading the diagram from the top: the data sources are the three boxes marked SOURCE, the ingestion layer is the INGESTION boxes (Python scripts that write Bronze Parquet or publish to Kafka), the medallion layers are BRONZE, SILVER and GOLD, Spark processing is the SPARK boxes (batch and streaming), then MongoDB and the dashboard. In the legend, "Parquet layer" stands for the Bronze, Silver, Gold and dead-letter boxes, whose colours differ so the layers can be told apart.

The two paths meet in MongoDB. The batch path fills `observations` (`source = "batch"`), `monthly_statistics` and `correlations`. The streaming path adds `observations` (`source = "stream"`) and fills `realtime_statistics`. The dashed arrow is the one read inside the streaming path: each new event gets the monthly mean temperature of its county and month from `monthly_statistics`.

## Streaming flow

The stream carries one event per sighting. Spark validates each micro-batch, writes rejected messages to the dead-letter path, upserts accepted observations and updates the per-county statistics that the Real-Time Monitoring page polls.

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

Spark keeps its progress in a checkpoint directory (`data/checkpoints/streaming`), so a restarted job continues from the last committed micro-batch, and a replayed observation is counted once.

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
