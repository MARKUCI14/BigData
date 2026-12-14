# Project Documentation

This documentation defines the Clouded Apollo analytics platform, explains how its data moves through the system, and records important implementation decisions. It separates the architecture described by the project proposal from the parts currently present in the repository.

## Start here

| Document | What it defines |
| --- | --- |
| [Runbook](runbook.md) | Starting, checking, reloading, streaming, testing, resetting, and troubleshooting the local platform |
| [System architecture](architecture/system-overview.md) | Components, data flows, and the known gap between the target stream and current code |
| [Data model](data-model.md) | Historical records, Kafka events, analytical outputs, and MongoDB collections |
| [Architecture diagrams](architecture-diagram.md) | Canonical end-to-end and streaming diagrams (also embedded in the README) with technology labels, plus batch-stage, Docker Compose and serving-store diagrams |
| [Data dictionary](data-dictionary.md) | Field definitions across Bronze, Silver, and Gold, the analytics metadata and the streaming dead-letter records |
| [Data notes](data-notes.md) | How the correlations, trends and seasonal patterns are computed, and what they can and cannot show |
| [MongoDB schema](mongodb-schema.md) | Serving collections, document fields, writers, and indexes |
| [Presentation notes](presentation-notes.md) | Timed five-minute plan, rehearsed live-demo script, answers to anticipated questions, team responsibilities and fallback screenshots |
| [Batch pipeline](pipelines/batch-pipeline.md) | Bronze, Silver, and Gold processing for historical data |
| [Streaming pipeline](pipelines/streaming-pipeline.md) | Kafka producer, Spark consumer, validation, and MongoDB writes |
| [Architecture decisions](architecture/) | Reasons for the selected storage, processing, event, serving, and deployment patterns |
| [Docker Compose setup](dev-guide/setup.md) | Service images and ports, differences from Issue #2, and platform notes |
| [Development process](dev-guide/development-process.md) | Issue-to-PR steps, branch workflow, validation, and release process |
| [Commit message template](templates/commit-message.txt) | Optional Git commit template |
| [GitHub pull request template](../.github/PULL_REQUEST_TEMPLATE.md) | Automatically suggested PR description |
| [GitHub issue templates](../.github/ISSUE_TEMPLATE/) | Feature/task and bug report forms |
| [Kafka configuration](../config/kafka-config.md) | Topic, message transport, and connection details |
| [Spark configuration](../config/spark-config.md) | Cluster configuration and connector packages |
| [Git flow](Git-Flow.md) | Branch and integration workflow |

## Status vocabulary

- **Target** means required or planned by the proposal, course brief, or architecture diagram.
- **Implemented** means corresponding code or configuration exists in this repository. It does not mean the component has passed an end-to-end run.
- **Gap** means the current implementation differs from the target or still needs verification.

The Docker Compose stack, batch seed, streaming consumer, and dashboard pages are implemented. The batch pipeline and the Kafka → Spark → MongoDB stream were verified in isolated containers with the project's Spark image; a full `docker compose up` should still be rehearsed on the presentation machine. The Kafka stream currently carries butterfly observations; the proposal's weather-event stream remains an architecture gap.

For project setup, team details, data sources, pipeline stages, dashboard screenshots and limitations, see the [main README](../README.md); the limitations are also listed in [Architecture.md](../Architecture.md#known-limitations). The [architecture diagrams](architecture-diagram.md) and [data dictionary](data-dictionary.md) provide the system flow and processing-layer field definitions.

