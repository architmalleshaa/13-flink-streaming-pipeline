# Evidence Ledger: Kafka-to-Flink Fleet Streaming Pipeline

Implementation and local-run evidence are recorded separately from hosted-platform verification.

| Claim | Implementation | Test or run evidence | Measured result | Status |
|---|---|---|---|---|
| Apache_Flink | `FleetStreamingJob.java` | Maven tests, intentional failure and bounded recovery run | attempts 0 and 1; checkpoint recovery verified | tested_local |
| Kafka | deterministic producer and topic script | `run_pipeline.sh`, receipt | 249 messages replayed | tested_local |
| stream_processing | watermarks, keyed deduplication, one-minute windows, late side output | reconciliation receipt | 240 unique events: 232 aggregated and 8 late | tested_local |
| performance | elapsed-time instrumentation and Spark comparison | `run_receipt.json`, `spark_comparison_receipt.json` | Spark 4.0.1 matched all 20 Flink windows with zero metric delta | tested_local |

## Review log

- 2026-10-08: Project scaffold created.
- 2026-10-08: Kafka-to-Flink bounded replay completed and reconciled.
- 2026-10-09: Intentional failure restarted from checkpoint, eight late events were measured, and Spark Structured Streaming matched all 20 Flink windows.
