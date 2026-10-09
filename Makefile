.PHONY: help status evidence test

help:
	@echo 'status   Show evidence state'
	@echo 'evidence Verify resume claim gate'
	@echo 'test     Reserved for implementation tests'

status:
	@python3 scripts/evidence_gate.py

evidence:
	@python3 scripts/evidence_gate.py --check

test:
	@echo 'Implementation has not started; no passing test claim is available.'
	@exit 2
