# Retrospective

## Sprint 01 — 2026-10-08

- The deterministic producer made duplicate and out-of-order behavior repeatable.
- The bounded Kafka source let the evidence run finish predictably while still exercising the real broker and connector.
- Seven duplicate messages were removed and 200 unique events reconciled across the window output.
- A failure/restart-from-checkpoint experiment and Spark comparison remain separate future stories.
