# Kafka-to-Flink Fleet Streaming Pipeline

An independent portfolio project built with public or generated data to develop
hands-on skills. It is not employer work and contains no employer data.

**Status:** Implemented and tested locally on 2026-10-08 with a real Kafka broker and Flink job.

## Purpose

Replay generated fleet telemetry through Kafka and process it with Apache Flink using event time, watermarks, keyed windows and checkpoint recovery.

## Delivered

- Local Kafka service and Maven-packaged Flink development environment
- Reproducible telemetry producer with late and duplicate events
- Flink event-time aggregation pipeline
- Checkpoint configuration and bounded replay reconciliation
- Saved local throughput and correctness receipt
- Deliberate failure after a completed checkpoint, automatic restart and exact reconciliation
- Explicit late-event side output with measured counts
- Window-by-window comparison against Spark Structured Streaming

## Evidence status

| Claim | Evidence level | Evidence |
|---|---|---|
| Apache Flink | tested_local | event-time job recovered from an intentional failure across attempts 0 and 1 |
| Kafka | tested_local | deterministic 249-message replay completed through local Kafka |
| stream processing | tested_local | nine duplicates removed; 232 aggregated and eight late events reconciled to 240 unique events |
| performance | tested_local | Spark 4.0.1 matched all 20 Flink window counts, averages and maxima with zero delta |

Run `make test`, `make run`, or `make evidence`. See `docs/ARCHITECTURE.md`, `evidence/run_receipt.json`, and `evidence/spark_comparison_receipt.json`.

## Delivery method

The project uses a prioritized backlog, sprint goals, acceptance criteria,
decision records and retrospectives. These document Agile practices for this
independent project; they do not imply employment on a Scrum team.
