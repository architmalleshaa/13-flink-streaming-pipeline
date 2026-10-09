# Kafka-to-Flink Fleet Streaming Pipeline

An independent portfolio project built with public or generated data to develop
hands-on skills. It is not employer work and contains no employer data.

**Status:** Planned. Scaffold and evidence gates created on 2026-10-08.
Nothing in this repository is resume-ready until evidence.json marks the
corresponding claim verified.

## Purpose

Replay generated fleet telemetry through Kafka and process it with Apache Flink using event time, watermarks, keyed windows and checkpoint recovery.

## Intended deliverables

- Containerized Kafka and Flink development environment
- Reproducible telemetry producer with late and duplicate events
- Flink event-time aggregation pipeline
- Checkpoint restart and replay tests
- Measured Flink-versus-Spark comparison

## Evidence status

| Intended claim | Status | Completion requirements |
|---|---|---|
| Apache_Flink | planned | real Flink job runs, event-time and watermark behavior tested, state and checkpoint recovery demonstrated |
| Kafka | planned | bounded producer and topics configured, replay input is reproducible |
| stream_processing | planned | late events measured, duplicate and replay handling verified, sink semantics documented |
| performance | planned | latency and throughput measured, comparison with Spark Structured Streaming recorded |

Run make status to display the evidence state. Make evidence must remain closed
until implementation, tests, measurements and evidence paths are complete.

## Delivery method

The project uses a prioritized backlog, sprint goals, acceptance criteria,
decision records and retrospectives. These document Agile practices for this
independent project; they do not imply employment on a Scrum team.
