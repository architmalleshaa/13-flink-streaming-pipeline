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

## Evidence status

| Claim | Evidence level | Evidence |
|---|---|---|
| Apache Flink | tested_local | event-time job completed with watermarks, keyed state, windows and checkpoint configuration |
| Kafka | tested_local | deterministic 207-message replay completed through local Kafka |
| stream processing | tested_local | seven duplicates removed and 200 unique events reconciled across 21 window metrics |
| performance | tested_local | bounded local run processed 207 messages in nine seconds; no Spark comparison is claimed |

Run `make test`, `make run`, or `make evidence`. See `docs/ARCHITECTURE.md` and `evidence/run_receipt.json`.

## Delivery method

The project uses a prioritized backlog, sprint goals, acceptance criteria,
decision records and retrospectives. These document Agile practices for this
independent project; they do not imply employment on a Scrum team.
