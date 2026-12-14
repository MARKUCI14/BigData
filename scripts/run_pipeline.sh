#!/usr/bin/env bash
# Run the batch pipeline (Bronze -> Silver -> Gold -> MongoDB) with spark-submit.
#
#   scripts/run_pipeline.sh [--stages all|ingest|bronze-to-silver|silver-to-gold]
#                           [--force] [--continue-on-error] [--dry-run]
#
# Inside the Spark containers (/opt/spark/bin/spark-submit exists) it uses the cluster
# at spark://spark-master:7077 and no extra packages (the batch pipeline needs no Kafka or
# Spark MongoDB connector; the loader writes with pymongo).
# On a host with Spark installed it uses spark-submit from PATH, spark://localhost:7077
# and downloads the connector packages from config/spark-defaults.conf.
# Set SPARK_MASTER to override the master URL in either place.
set -euo pipefail

SCRIPT_DIR="$(cd -- "$(dirname -- "${BASH_SOURCE[0]}")" && pwd)"
PROJECT_ROOT="$(cd -- "${SCRIPT_DIR}/.." && pwd)"

if [[ -x /opt/spark/bin/spark-submit ]]; then
  SPARK_SUBMIT=/opt/spark/bin/spark-submit
  SPARK_MASTER_URL="${SPARK_MASTER:-spark://spark-master:7077}"
  EXTRA_CONF=(--conf "spark.jars.packages=" --conf "spark.executorEnv.PYTHONPATH=${PROJECT_ROOT}")
elif command -v spark-submit >/dev/null 2>&1; then
  SPARK_SUBMIT=spark-submit
  SPARK_MASTER_URL="${SPARK_MASTER:-spark://localhost:7077}"
  EXTRA_CONF=(--properties-file "${PROJECT_ROOT}/config/spark-defaults.conf" --conf "spark.executorEnv.PYTHONPATH=${PROJECT_ROOT}")
else
  echo "spark-submit not found: run this inside the spark-master container or install Spark." >&2
  exit 127
fi

cd "${PROJECT_ROOT}"
exec "${SPARK_SUBMIT}" \
  --master "${SPARK_MASTER_URL}" \
  "${EXTRA_CONF[@]}" \
  "${PROJECT_ROOT}/src/processing/run_batch_pipeline.py" \
  "$@"
