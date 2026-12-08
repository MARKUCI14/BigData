# Spark Configuration

## Cluster

| Property | Value |
|----------|-------|
| Spark Master | `spark://spark-master:7077` |
| Spark Master UI | `http://localhost:8080` |
| Spark Worker UI | `http://localhost:8081` |
| Worker Memory | 2g |
| Worker Cores | 2 |

## Required Packages

The following Spark packages are required. `config/spark-defaults.conf` sets them as `spark.jars.packages` in the Compose Spark containers, so jobs submitted there need no `--packages` flag (the examples below pass it explicitly for submissions that do not use that file). The first submit downloads them and needs internet access.

```
org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.3
org.mongodb.spark:mongo-spark-connector_2.12:10.2.1
```

## spark-submit Examples

### Batch Processing (from host)
```bash
spark-submit \
  --master spark://localhost:7077 \
  --packages org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.3,org.mongodb.spark:mongo-spark-connector_2.12:10.2.1 \
  src/processing/run_batch_pipeline.py --stages all
```

### Batch Processing (from Docker)
```bash
docker exec spark-master /opt/spark/bin/spark-submit \
  --master spark://spark-master:7077 \
  --packages org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.3,org.mongodb.spark:mongo-spark-connector_2.12:10.2.1 \
  /opt/spark/app/src/processing/run_batch_pipeline.py --stages all
```

### Streaming Job
```bash
spark-submit \
  --master spark://localhost:7077 \
  --packages org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.3,org.mongodb.spark:mongo-spark-connector_2.12:10.2.1 \
  src/streaming/stream_processor.py
```

## Data Directories (inside Docker)

| Layer | Path |
|-------|------|
| Raw | `/opt/spark/app/data/raw/` |
| Bronze | `/opt/spark/app/data/bronze/` |
| Silver | `/opt/spark/app/data/silver/` |
| Gold | `/opt/spark/app/data/gold/` |
