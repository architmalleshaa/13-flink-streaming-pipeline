#!/usr/bin/env python3
"""Compare Flink window aggregates with a real Spark Structured Streaming run."""
from __future__ import annotations

import argparse
import json
import tempfile
from datetime import datetime, timezone
from pathlib import Path

from pyspark.sql import SparkSession
from pyspark.sql import functions as F
from pyspark.sql.types import DoubleType, LongType, StringType, StructField, StructType


def read_sink(path: Path) -> list[dict]:
    rows = []
    for file in path.rglob("*"):
        if file.is_file() and not file.name.startswith("."):
            rows.extend(json.loads(line) for line in file.read_text().splitlines() if line)
    return rows


parser = argparse.ArgumentParser()
parser.add_argument("--input", required=True)
parser.add_argument("--flink-output", required=True)
parser.add_argument("--late-output", required=True)
args = parser.parse_args()

input_rows = [json.loads(line) for line in Path(args.input).read_text().splitlines() if line]
late_ids = {row["eventId"] for row in read_sink(Path(args.late_output))}
unique = {}
for row in input_rows:
    unique.setdefault(row["event_id"], row)
on_time = [row for event_id, row in unique.items() if event_id not in late_ids]

schema = StructType([
    StructField("event_id", StringType(), False),
    StructField("vehicle_id", StringType(), False),
    StructField("event_time_ms", LongType(), False),
    StructField("speed_mph", DoubleType(), False),
    StructField("engine_temp_f", DoubleType(), False),
])
spark = SparkSession.builder.master("local[2]").appName("flink-spark-evidence").config("spark.sql.session.timeZone", "UTC").getOrCreate()
spark.sparkContext.setLogLevel("ERROR")

with tempfile.TemporaryDirectory(prefix="spark-flink-compare-") as tmp:
    source = Path(tmp) / "source"
    checkpoint = Path(tmp) / "checkpoint"
    source.mkdir()
    (source / "events.jsonl").write_text("".join(json.dumps(row) + "\n" for row in on_time))
    stream = spark.readStream.schema(schema).json(str(source))
    timed = stream.withColumn("event_time", F.timestamp_millis("event_time_ms"))
    metrics = timed.groupBy("vehicle_id", F.window("event_time", "1 minute")).agg(
        F.count("*").alias("event_count"),
        F.avg("speed_mph").alias("average_speed_mph"),
        F.max("engine_temp_f").alias("maximum_engine_temp_f"),
    )
    query = metrics.writeStream.format("memory").queryName("spark_metrics").outputMode("complete").option("checkpointLocation", str(checkpoint)).trigger(availableNow=True).start()
    query.awaitTermination()
    spark_rows = spark.sql("select * from spark_metrics").collect()

spark_result = {
    (row.vehicle_id, int(row.window.start.timestamp() * 1000), int(row.window.end.timestamp() * 1000)): (
        row.event_count,
        float(row.average_speed_mph),
        float(row.maximum_engine_temp_f),
    )
    for row in spark_rows
}
flink_result = {
    (row["vehicleId"], row["windowStartMs"], row["windowEndMs"]): (
        row["eventCount"], row["averageSpeedMph"], row["maximumEngineTempF"]
    )
    for row in read_sink(Path(args.flink_output))
}
same_keys = set(spark_result) == set(flink_result)
common = set(spark_result) & set(flink_result)
max_avg_delta = max((abs(spark_result[key][1] - flink_result[key][1]) for key in common), default=0.0)
max_temp_delta = max((abs(spark_result[key][2] - flink_result[key][2]) for key in common), default=0.0)
counts_match = same_keys and all(spark_result[key][0] == flink_result[key][0] for key in spark_result)
verified = counts_match and max_avg_delta < 1e-9 and max_temp_delta < 1e-9
receipt = {
    "generated_at_utc": datetime.now(timezone.utc).isoformat(),
    "spark_version": spark.version,
    "execution_mode": "Spark Structured Streaming availableNow file source",
    "on_time_unique_events": len(on_time),
    "flink_window_rows": len(flink_result),
    "spark_window_rows": len(spark_result),
    "window_keys_match": same_keys,
    "event_counts_match": counts_match,
    "maximum_average_speed_delta": max_avg_delta,
    "maximum_temperature_delta": max_temp_delta,
    "comparison_verified": verified,
}
Path("evidence/spark_comparison_receipt.json").write_text(json.dumps(receipt, indent=2) + "\n")
spark.stop()
if not verified:
    raise RuntimeError(f"Flink/Spark comparison failed: {receipt}")
print(json.dumps(receipt, indent=2))
