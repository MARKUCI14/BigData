# ADR 005 Docker Compose Local Runtime

- Status: Implemented
- Date: 2026-11-26

## Context

The team needs a reproducible local environment to demonstrate Kafka, Spark, MongoDB, and Streamlit working together. The project brief encourages containerization and deployment documentation.

## Decision

Use Docker Compose to define Zookeeper, Kafka, topic initialization, MongoDB, Spark master and worker, a one-off batch seed job, the Spark streaming consumer, and Streamlit on a shared network with persistent ZooKeeper, Kafka, and MongoDB volumes.

## Consequences

One Compose project describes service wiring and host ports. Spark master and worker use the Apache-published `apache/spark:3.5.3-python3` base through the same local image build, with explicit standalone master/worker commands. The batch and streaming jobs were verified with this image on an isolated standalone cluster. The first start needs internet access for images and Spark connector packages, so rehearse it on the presentation machine. The images and collections that differ from Issue #2 are listed in the [setup guide](../dev-guide/setup.md).

