# ADR 005 Docker Compose Local Runtime

- Status: Implemented in Compose configuration; startup, batch seed, and streaming path verified on macOS (Apple Silicon) on 2026-12-08
- Date: 2026-11-26

## Context

The team needs a reproducible local environment to demonstrate Kafka, Spark, MongoDB, and Streamlit working together. The project brief encourages containerization and deployment documentation.

## Decision

Use Docker Compose to define Zookeeper, Kafka, topic initialization, MongoDB, Spark master and worker, and Streamlit on a shared network with persistent Kafka and MongoDB volumes.

## Consequences

One Compose project describes service wiring and host ports. Spark master and worker use the Apache-published `apache/spark:3.5.3-python3` base through the same local image build, with explicit standalone master/worker commands. The original issue named `bitnami/spark:3.5`; that image could not be pulled, so it was not used. MongoDB initialization creates four collections (`observations`, `monthly_statistics`, `correlations`, `realtime_statistics`) rather than the three named in the issue, because the batch loader and dashboard use `correlations`. A `mongodb-seed` job runs the bundled batch pipeline on first start. Startup steps are in the [setup guide](../dev-guide/setup.md).

Windows, Linux, and amd64 hosts have not been tested.

