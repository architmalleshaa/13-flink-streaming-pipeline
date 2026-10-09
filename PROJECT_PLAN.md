# Project Plan: Kafka-to-Flink Fleet Streaming Pipeline

## Problem

Replay generated fleet telemetry through Kafka and process it with Apache Flink using event time, watermarks, keyed windows and checkpoint recovery.

## Completion standard

1. A clean environment runs the documented setup, data, run and test flow.
2. Functional, failure-path and reproducibility tests pass.
3. Measurements are generated from saved runs rather than estimates.
4. The evidence ledger links every claim to code, tests and measured artifacts.
5. Archit completes the exercises and can explain architecture, trade-offs,
   failures and limitations.
6. Evidence is labeled planned, implemented, tested_local or verified_live without blocking accurate implementation wording.

## Deliverables

- Containerized Kafka and Flink development environment
- Reproducible telemetry producer with late and duplicate events
- Flink event-time aggregation pipeline
- Checkpoint restart and replay tests
- Measured Flink-versus-Spark comparison

## First sprint

- Define telemetry schema, event time and lateness policy
- Stand up Kafka and Flink locally
- Produce deterministic out-of-order events
- Implement and test the first keyed window

## Explicit non-claims

- The scaffold is not a completed project.
- No employer, production or team-Scrum experience is created by this work.
- No result may be stated until its measurement artifact is saved.
