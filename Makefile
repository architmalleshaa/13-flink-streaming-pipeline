.PHONY: help setup data run recovery-comparison status evidence test

help:
	@echo 'setup data run test status evidence'

setup:
	@command -v java
	@command -v mvn
	@command -v kafka-topics
	@command -v flink

data:
	python3 scripts/generate_telemetry.py > data/telemetry.jsonl

run:
	bash scripts/run_pipeline.sh

recovery-comparison: run

status:
	@python3 scripts/evidence_gate.py

evidence:
	@python3 scripts/evidence_gate.py

test:
	JAVA_HOME=/opt/homebrew/opt/openjdk@17/libexec/openjdk.jdk/Contents/Home mvn test
