# ADR 002 Shared Spark Platform for Batch and Stream Processing

- Status: Accepted for the current implementation
- Date: 2026-11-26

## Context

The project brief requires historical batch processing and near-real-time processing. The proposal selects Apache Spark for batch workloads and Spark Structured Streaming for Kafka events.

## Decision

Use PySpark for historical ingestion, cleaning, standardization, county/month aggregation, and analytics. Use Spark Structured Streaming with `foreachBatch` for Kafka micro-batches. Keep the two workflows separate at their input boundaries while sharing the Spark ecosystem and data conventions.

## Consequences

One technology family covers both processing modes, which simplifies deployment and knowledge transfer. Kafka and MongoDB connector packages must match the Spark, Scala, and Java runtime. Master, worker, batch seed, and streaming services share the `clouded-apollo-spark:3.5.3` image built from `apache/spark:3.5.3-python3`. The streaming job needs `spark-sql-kafka-0-10_2.12:3.5.3` and `mongo-spark-connector_2.12:10.4.0`; connector 10.2.x fails on Spark 3.5.

