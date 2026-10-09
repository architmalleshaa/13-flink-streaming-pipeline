#!/usr/bin/env bash
set -euo pipefail
export JAVA_HOME="/opt/homebrew/opt/openjdk@17/libexec/openjdk.jdk/Contents/Home"
export PATH="/opt/homebrew/opt/openjdk@17/bin:$PATH"
topic="fleet-telemetry"; input_file="data/telemetry.jsonl"; output_dir="evidence/flink-output"; late_dir="evidence/flink-late-output"
checkpoint_dir="evidence/checkpoints"; marker="evidence/failure.marker"; attempts="evidence/restart-attempts.log"
mkdir -p data evidence; rm -rf "$output_dir" "$late_dir" "$checkpoint_dir" "$marker" "$attempts"
python3 scripts/generate_telemetry.py --events 240 --late-events 8 > "$input_file"
kafka-topics --bootstrap-server 127.0.0.1:9092 --delete --if-exists --topic "$topic"
kafka-topics --bootstrap-server 127.0.0.1:9092 --create --topic "$topic" --partitions 1 --replication-factor 1
kafka-console-producer --bootstrap-server 127.0.0.1:9092 --topic "$topic" < "$input_file" >/dev/null
start_epoch=$(date +%s)
mvn -q -DskipTests package
java -jar target/fleet-flink-pipeline-1.0.0.jar --brokers 127.0.0.1:9092 --topic "$topic" --output "$output_dir" --late-output "$late_dir" --checkpoint-dir "$checkpoint_dir" --failure-marker "$marker" --attempts-path "$attempts" --fail-after 80 --pause-ms 25
end_epoch=$(date +%s)
python3 scripts/summarize_run.py --input "$input_file" --output "$output_dir" --late-output "$late_dir" --attempts "$attempts" --elapsed "$((end_epoch-start_epoch))"
.venv/bin/python scripts/compare_spark.py --input "$input_file" --flink-output "$output_dir" --late-output "$late_dir"
