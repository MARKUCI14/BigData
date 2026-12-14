# Docker Compose setup

This page lists what [docker-compose.yml](../../docker-compose.yml) defines, where it differs from Issue #2, and what to know per platform. For starting, checking, resetting and troubleshooting the stack, follow the [runbook](../runbook.md).

## Services

| Service | Image | Host ports | Purpose |
| --- | --- | --- | --- |
| `zookeeper` | `confluentinc/cp-zookeeper:7.6.0` | 2181 | Kafka coordination |
| `kafka` | `confluentinc/cp-kafka:7.6.0` | 9092 (host), 29092 (Docker network only) | Event broker |
| `kafka-init` | `confluentinc/cp-kafka:7.6.0` | none | One-shot job that creates `butterfly-observations` |
| `mongodb` | `mongo:7.0` | 27017 | Serving store; `docker/mongo/init-mongo.js` runs on a fresh volume |
| `spark-master` | built from `docker/spark/Dockerfile` | 8080 (UI), 7077 | Spark standalone master |
| `spark-worker` | same image | 8081 (UI) | Spark standalone worker (2 cores, 2 GB) |
| `mongodb-seed` | same image | none | One-shot job that runs the batch pipeline if batch collections are empty |
| `spark-streaming` | same image | none | Spark Structured Streaming consumer |
| `streamlit` | built from `docker/streamlit/Dockerfile` | 8501 | Dashboard |

All services share the `bigdata-net` network. ZooKeeper, Kafka and MongoDB data live in named volumes.

## Differences from the Issue #2 text

- **Spark image:** the issue named `bitnami/spark:3.5`. That image could not be pulled, so Spark uses `apache/spark:3.5.3-python3` (plus `pymongo`). See [ADR 005](../architecture/ADR-005-docker-compose-local-runtime.md).
- **MongoDB collections:** the issue named three. `init-mongo.js` creates four: `observations`, `monthly_statistics`, `correlations` and `realtime_statistics`. See the [data model](../data-model.md).
- **Architecture overview path:** the issue listed `docs/architecture/overview.md`. The overview is [system-overview.md](../architecture/system-overview.md) in the same folder; no separate `overview.md` is kept.
- **Extra services:** `kafka-init` (creates the topic, since broker auto-create is off), `mongodb-seed` and `spark-streaming` go beyond the issue's list.

## Running the batch pipeline by hand

`mongodb-seed` runs the pipeline on first start. To run it again yourself, use the wrapper in the mounted `scripts/` folder:

```bash
docker exec spark-master /opt/spark/app/scripts/run_pipeline.sh --force
```

See the [batch pipeline](../pipelines/batch-pipeline.md) for the options and the status summary.

## Configuration

Compose sets its service addresses directly and does not read `.env`. Use `.env.example` for scripts run on your computer. No credentials are configured.

## Platform notes

- **Linux:** the Spark containers run as the image's non-root `spark` user, which cannot write into a `./data` directory owned by your host user. Before the first start, run `chmod -R a+rwX data/` from the repository root. Docker Desktop on macOS and Windows does not need this.
- **Windows:** use Docker Desktop with the WSL 2 backend. `.gitattributes` forces LF line endings for files mounted into containers; if you cloned before it existed, re-clone.
- **Apple Silicon:** all base images are published for both amd64 and arm64.
- Only macOS on Apple Silicon has been run end to end. Report your platform when you record a Docker check.
