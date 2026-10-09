# Evidence Ledger: Kafka-to-Flink Fleet Streaming Pipeline

Implementation and local-run evidence are recorded separately from hosted-platform verification.

| Claim | Implementation | Test or run evidence | Measured result | Status |
|---|---|---|---|---|
| Apache_Flink | `FleetStreamingJob.java` | Maven tests and bounded run | 21 event-time window metrics | tested_local |
| Kafka | deterministic producer and topic script | `run_pipeline.sh`, receipt | 207 messages replayed | tested_local |
| stream_processing | watermarks, keyed deduplication, one-minute windows | reconciliation receipt | 200 unique events after seven duplicate messages | tested_local |
| performance | elapsed-time instrumentation | `run_receipt.json` | 207 input messages in 9 seconds | tested_local |

## Review log

- 2026-10-08: Project scaffold created.
- 2026-10-08: Kafka-to-Flink bounded replay completed and reconciled; checkpoint recovery remains future work.
