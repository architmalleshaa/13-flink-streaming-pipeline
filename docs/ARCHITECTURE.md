# Architecture and Semantics

The generator creates a deterministic fleet telemetry stream with out-of-order timestamps and intentional duplicate event IDs. Kafka stores the replayable input in one partition. The bounded Flink job reads from the earliest offset to the topic's end offset, assigns event time with five seconds of allowed out-of-orderness, removes duplicate IDs with keyed state, and computes per-vehicle one-minute tumbling-window metrics.

The local run uses a filesystem sink and checkpointing every second. The sink finalizes output when the bounded job completes. The pipeline reconciles the sum of window event counts to the number of unique input IDs. This verifies duplicate handling for the measured replay. A restart-from-checkpoint recovery test remains future work and is not claimed by the current receipt.

The run uses Flink 2.2 libraries because its Kafka connector is available and compatible with the locally installed Kafka broker. Flink 2.3 is also installed on the Mac for CLI use, but Apache had not published its Kafka connector when this project was implemented.
