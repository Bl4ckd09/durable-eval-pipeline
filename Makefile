PYTHON := .venv/bin/python
PIP := .venv/bin/pip

CANDIDATES ?= concise-system-prompt|reasoning-first-prompt|tool-aware-prompt|safe-fallback-prompt
PROMOTION_THRESHOLD ?= 0.65
FLAKINESS_RATE ?= 0.35
PREVIOUS_BEST ?= stable-v1
APPROVAL_TIMEOUT_SECONDS ?= 300
ACTIVITY_DELAY_SECONDS ?= 3
MAX_ACTIVITY_ATTEMPTS ?= 6
DECISION ?= approve
WORKER_IDENTITY ?=

.PHONY: venv dev worker run approve test crash-demo

venv: .venv/.requirements-installed

.venv/.requirements-installed: requirements.txt
	@test -x $(PYTHON) || python3 -m venv .venv
	@$(PIP) install -r requirements.txt
	@touch $@

dev:
	temporal server start-dev

worker: venv
	@WORKER_IDENTITY='$(WORKER_IDENTITY)' $(PYTHON) -m eval_pipeline.worker

run: venv
	@CANDIDATES='$(CANDIDATES)' \
	PROMOTION_THRESHOLD='$(PROMOTION_THRESHOLD)' \
	FLAKINESS_RATE='$(FLAKINESS_RATE)' \
	PREVIOUS_BEST='$(PREVIOUS_BEST)' \
	APPROVAL_TIMEOUT_SECONDS='$(APPROVAL_TIMEOUT_SECONDS)' \
	ACTIVITY_DELAY_SECONDS='$(ACTIVITY_DELAY_SECONDS)' \
	MAX_ACTIVITY_ATTEMPTS='$(MAX_ACTIVITY_ATTEMPTS)' \
	WORKFLOW_ID='$(WORKFLOW_ID)' \
	WORKER_IDENTITY='$(WORKER_IDENTITY)' \
	$(PYTHON) -m eval_pipeline.starter

approve: venv
	@test -n '$(WORKFLOW_ID)' || (echo 'Set WORKFLOW_ID=<id>' && exit 2)
	@WORKER_IDENTITY='$(WORKER_IDENTITY)' \
	$(PYTHON) -m eval_pipeline.approve '$(WORKFLOW_ID)' '$(DECISION)'

test: venv
	@$(PYTHON) -m unittest discover -s tests -v

crash-demo: venv
	@echo 'Start make worker in another terminal before this command.'
	@echo 'Wait for at least one SCORE COMPLETE line, then stop that worker with Ctrl-C.'
	@echo 'Run make worker again. Completed activities will not print SCORE START again.'
	@CANDIDATES='crash-demo-a|crash-demo-b|crash-demo-c|crash-demo-d|crash-demo-e|crash-demo-f|crash-demo-g|crash-demo-h' \
	PROMOTION_THRESHOLD='0.25' \
	FLAKINESS_RATE='0.20' \
	PREVIOUS_BEST='stable-before-crash' \
	APPROVAL_TIMEOUT_SECONDS='600' \
	ACTIVITY_DELAY_SECONDS='3' \
	MAX_ACTIVITY_ATTEMPTS='8' \
	WORKER_IDENTITY='$(WORKER_IDENTITY)' \
	$(PYTHON) -m eval_pipeline.starter
