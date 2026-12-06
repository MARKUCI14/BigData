# Docker Compose setup

This guide starts the local environment defined in [docker-compose.yml](../../docker-compose.yml). Compose has not been verified end to end on every machine; report exactly what you ran and what passed.

## Services

| Service | Image | Host ports | Purpose |
| --- | --- | --- | --- |
| `zookeeper` | `confluentinc/cp-zookeeper:7.6.0` | 2181 | Kafka coordination |
| `kafka` | `confluentinc/cp-kafka:7.6.0` | 9092 (host), 29092 (Docker network only) | Event broker |
| `kafka-init` | `confluentinc/cp-kafka:7.6.0` | none | One-shot job that creates `butterfly-observations` |
| `mongodb` | `mongo:7.0` | 27017 | Serving store; `docker/mongo/init-mongo.js` runs on first start |
| `spark-master` | built from `docker/spark/Dockerfile` | 8080 (UI), 7077 | Spark standalone master |
| `spark-worker` | same image | 8081 (UI) | Spark standalone worker (2 cores, 2 GB) |
| `mongodb-seed` | same image | none | One-shot job that runs the batch pipeline if the batch collections are empty |
| `streamlit` | built from `docker/streamlit/Dockerfile` | 8501 | Dashboard |

All services share the `bigdata-net` network. Kafka and MongoDB data live in the named volumes `bigdata-kafka-data` and `bigdata-mongodb-data`.

### Differences from the original issue text

- **Spark image:** the issue named `bitnami/spark:3.5`. That image could not be pulled, so Spark uses `apache/spark:3.5.3-python3` (plus `pymongo`) built from `docker/spark/Dockerfile`. See [ADR 005](../architecture/ADR-005-docker-compose-local-runtime.md).
- **MongoDB collections:** the issue named three collections. `init-mongo.js` creates four: `observations`, `monthly_statistics`, `correlations` and `realtime_statistics`. The batch loader and dashboard use `correlations`. See the [data model](../data-model.md).

## Start

```bash
docker compose up --build -d
docker compose ps
```

Startup order is ZooKeeper, Kafka, topic creation, MongoDB, Spark master and worker, the seed job, then Streamlit. The first start can take several minutes because images are built and the seed job runs the full batch pipeline.

| Check | How |
| --- | --- |
| Kafka topic exists | `docker compose logs kafka-init` |
| Seed finished | `docker compose logs mongodb-seed` |
| MongoDB collections | `docker exec mongodb mongosh bigdata --eval "db.getCollectionNames()"` |
| Spark master | <http://localhost:8080> |
| Dashboard | <http://localhost:8501> |

## Platform notes

- **Linux:** the Spark containers run as the image's non-root `spark` user, which cannot write into a `./data` directory owned by your host user. Before the first start, run `chmod -R a+rwX data/` from the repository root. Docker Desktop on macOS and Windows does not need this.
- **Windows:** use Docker Desktop with the WSL 2 backend. `.gitattributes` forces LF line endings for the files mounted into containers; if you cloned before it existed, run `git add --renormalize .` or re-clone.
- **Apple Silicon and other ARM machines:** all images used are published for both amd64 and arm64.
- Not every platform has been tested; report which one you used when you record a Docker check.

## Spark connectors

[config/spark-defaults.conf](../../config/spark-defaults.conf) is mounted into the master and worker and sets `spark.jars.packages` to the Kafka and MongoDB connectors. Spark downloads them when a job is submitted, so jobs that use the connectors (such as the streaming consumer) need internet access the first time. The seed job clears this setting and loads MongoDB with `pymongo`, so it does not need the connectors.

## Configuration

Compose sets its service addresses directly and does not read `.env`. Use `.env.example` for scripts run on your computer (`localhost:9092`, `mongodb://localhost:27017`). Inside the Docker network use `kafka:29092`, `mongodb:27017` and `spark-master:7077`. No credentials are configured.

## Stop and reset

```bash
docker compose down            # keeps Kafka and MongoDB data
docker compose down --volumes  # also deletes both volumes; the next start re-seeds MongoDB
```

## Troubleshooting

- **Image pull or build fails:** check your network and Docker Desktop, then rerun `docker compose up --build`. Do not report Docker checks as passed if the images did not build.
- **Port already in use:** stop the local process using 2181, 8080, 8081, 8501, 9092, 7077 or 27017.
- **Dashboard container never starts:** Streamlit waits for `mongodb-seed` to complete. Read `docker compose logs mongodb-seed`.
- **Spark jobs cannot resolve connector packages:** the container needs internet access to Maven Central on first use.
