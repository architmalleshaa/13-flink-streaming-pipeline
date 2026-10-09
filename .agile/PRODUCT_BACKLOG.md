# Product Backlog: Kafka-to-Flink Fleet Streaming Pipeline

## Ordered work

1. **Story 1:** Define telemetry schema, event time and lateness policy.
   - Acceptance: implementation exists, its failure path is tested, and evidence is linked.
2. **Story 2:** Stand up Kafka and Flink locally.
   - Acceptance: implementation exists, its failure path is tested, and evidence is linked.
3. **Story 3:** Produce deterministic out-of-order events.
   - Acceptance: implementation exists, its failure path is tested, and evidence is linked.
4. **Story 4:** Implement and test the first keyed window.
   - Acceptance: implementation exists, its failure path is tested, and evidence is linked.

## Later work

- Add scale and performance measurement on a fixed dataset.
- Add recovery and reproducibility tests.
- Document trade-offs and the 100-times scale design.
- Complete the evidence ledger and interview explanations.
