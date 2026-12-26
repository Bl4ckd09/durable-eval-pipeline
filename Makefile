MIN_GAIN ?= 0.05
APPROVAL_TIMEOUT_SECONDS ?= 300
DECISION ?= approve
WORKER_IDENTITY ?=

.PHONY: venv dev worker run approve test crash-demo

venv:
	uv sync --locked

dev:
	temporal server start-dev

worker:
	@WORKER_IDENTITY='$(WORKER_IDENTITY)' uv run --locked python -m eval_pipeline.worker

run:
	@MIN_GAIN='$(MIN_GAIN)' \
	APPROVAL_TIMEOUT_SECONDS='$(APPROVAL_TIMEOUT_SECONDS)' \
	WORKFLOW_ID='$(WORKFLOW_ID)' \
	uv run --locked python -m eval_pipeline.starter

approve:
	@test -n '$(REVIEW_ID)' || (echo 'Use the REVIEW_ID shown after evaluation' && exit 2)
	@test -n '$(WORKFLOW_ID)' || (echo 'Set WORKFLOW_ID=<id>' && exit 2)
	@uv run --locked python -m eval_pipeline.approve '$(WORKFLOW_ID)' '$(DECISION)' '$(REVIEW_ID)'

test:
	uv run --locked pytest -q

crash-demo:
	uv run --locked python scripts/crash_demo.py
