# Spark Configuration

## Cluster

| Property | Value |
| --- | --- |
| Image | `clouded-apollo-spark:3.5.3`, built from `apache/spark:3.5.3-python3` (Python 3.8, Java 11) with `pymongo` |
| Spark Master | `spark://spark-master:7077` |
| Spark Master UI | `http://localhost:8080` |
| Spark Worker UI | `http://localhost:8081` |
| Worker Memory | 2g |
| Worker Cores | 2 |

Master, worker, `mongodb-seed`, and `spark-streaming` mount `data/`, `src/`, and `config/` under `/opt/spark/app`, so the driver and the executors see the same code and data paths. The master and worker also mount `scripts/` read-only, so the connectivity test below can be submitted from the master container.

## `config/spark-defaults.conf`

Mounted as `/opt/spark/conf/spark-defaults.conf` in the master, worker, and streaming containers:

| Property | Value | Reason |
| --- | --- | --- |
| `spark.jars.packages` | `org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.3,org.mongodb.spark:mongo-spark-connector_2.12:10.4.0` | Kafka source and MongoDB sink of the streaming job. Connector 10.2.x calls an encoder API that Spark 3.5 removed. |
| `spark.jars.ivy` | `/tmp/.ivy2` | The `spark` user of the image has no home directory, so the default Ivy cache path cannot be created. |

The package versions differ from the original issue text (`spark-sql-kafka-0-10_2.12:3.5.0`, `mongo-spark-connector_2.12:10.2.1`). The Kafka connector matches the cluster's Spark 3.5.3, and 10.2.x of the MongoDB connector does not work on Spark 3.5. The packages are downloaded from Maven Central on first use, so that first start needs internet access.

The batch pipeline needs no connector packages: `scripts/seed_mongodb.py` submits it with `spark.jars.packages` cleared and loads MongoDB through `pymongo`. `src/streaming/stream_processor.py` also sets the packages on its session builder, which takes effect when it is started with `python` instead of `spark-submit`.

## Jobs

### Connectivity test (`scripts/test_spark_job.py`)

Checks that the master and worker accept a job, that the job can read a source CSV, and that Parquet can be written to and read back from the mounted `data/` directory. Start the stack first (`docker compose up -d`), then:

```bash
docker exec spark-master /opt/spark/bin/spark-submit \
  --master spark://spark-master:7077 \
  /opt/spark/app/scripts/test_spark_job.py
```

The output prints the Spark version, the master (`spark://spark-master:7077` when it ran on the cluster), the CSV schema and row count, and the Parquet row count and first rows, and ends with `All tests passed!`. It writes `data/bronze/test/`, which Git ignores. The job finishes as an application in the master UI at `http://localhost:8080`. If `docker exec` reports that the script is missing, recreate the services with `docker compose up -d` so the `scripts/` mount is applied. Recreating or restarting `spark-master` drops the registration of the running streaming job, which does not reconnect on its own; run `docker compose restart spark-streaming` afterwards.

### Batch pipeline (`mongodb-seed` service)

```bash
/opt/spark/bin/spark-submit \
  --master spark://spark-master:7077 \
  --conf spark.jars.packages= \
  --conf spark.executorEnv.PYTHONPATH=/opt/spark/app \
  /opt/spark/app/src/processing/run_batch_pipeline.py --stages all
```

Started automatically when MongoDB has no batch data; rerun it with `docker compose run --rm mongodb-seed --force`.

### Streaming consumer (`spark-streaming` service)

```bash
/opt/spark/bin/spark-submit \
  --master spark://spark-master:7077 \
  --conf spark.driver.host=spark-streaming \
  --conf spark.cores.max=1 \
  --conf spark.executor.memory=512m \
  --conf spark.executorEnv.PYTHONPATH=/opt/spark/app \
  /opt/spark/app/src/streaming/stream_processor.py
```

`spark.driver.host` lets the executors on the worker connect back to the driver container. The core and memory caps leave one worker core free for a batch reload while the stream runs. The session sets `spark.sql.shuffle.partitions` to 8 (override with `SPARK_SHUFFLE_PARTITIONS`), because each micro-batch holds only a few events.

## Data Directories (inside Docker)

| Layer | Path |
| --- | --- |
| Raw | `/opt/spark/app/data/raw/` |
| Bronze | `/opt/spark/app/data/bronze/` |
| Silver | `/opt/spark/app/data/silver/` |
| Gold | `/opt/spark/app/data/gold/` |
| Streaming checkpoint | `/opt/spark/app/data/checkpoints/streaming/` |
| Streaming dead letters | `/opt/spark/app/data/bronze/dead_letters/streaming/` |
