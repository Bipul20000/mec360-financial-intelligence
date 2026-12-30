PYTHON := .venv/bin/python
SERVICE ?= supervisor
FORCE ?= 0
STOP_FLAG = $(if $(filter 1,$(FORCE)),--force,)
.DEFAULT_GOAL := help
.PHONY: help start stop status logs restart test dashboard config ops-preview release-check
help:
	@printf '%s\n' 'make start     Start managed local stack' 'make stop      Stop managed stack (retain data)' 'make status    Show service and heartbeat status' 'make logs      Tail supervisor log (SERVICE=airflow|monitor|metabase)' 'make restart   Stop and start managed stack' 'make test      Lint, format check, and test' 'make dashboard Validate and rebuild Metabase dashboard' 'make config    Redacted runtime settings' 'make ops-preview DATE=YYYY-MM-DD  Inspect retained operations evidence' 'make release-check  Offline release validation' 'make product  Launch authenticated employee workspace' 'make product-credentials  Initialize local employee credentials'
start:
	@$(PYTHON) scripts/stack.py start
stop:
	@$(PYTHON) scripts/stack.py stop $(STOP_FLAG)
status:
	@$(PYTHON) scripts/stack.py status
logs:
	@$(PYTHON) scripts/stack.py logs $(SERVICE)
restart:
	@$(PYTHON) scripts/stack.py restart $(STOP_FLAG)
test:
	@$(PYTHON) -m ruff check .
	@$(PYTHON) -m ruff format --check .
	@$(PYTHON) -m pytest
dashboard:
	@$(PYTHON) scripts/build_dashboard.py --validate-sql
	@$(PYTHON) scripts/build_dashboard.py
config:
	@$(PYTHON) -m mec360.config

# Read-only financial and operational preview for an explicit business date.
ops-preview:
	@$(PYTHON) -m mec360.operations_suite --date "$(DATE)" --historical --preview
release-check: test
	@$(PYTHON) scripts/lock_runtime.py --check

.PHONY: analyst-plan analyst-setup analyst-sync analyst-preview
analyst-plan:
	@$(PYTHON) scripts/build_analyst_workspace.py --plan
analyst-setup:
	@$(PYTHON) -m mec360.analyst_bridge bootstrap
	@$(PYTHON) scripts/build_analyst_workspace.py
analyst-sync:
	@$(PYTHON) -m mec360.analyst_bridge sync
analyst-preview:
	@$(PYTHON) -m mec360.analyst_bridge preview

.PHONY: analyst-actions
analyst-actions:
	@$(PYTHON) scripts/build_analyst_workspace.py --actions

.PHONY: product product-credentials
product:
	@$(PYTHON) -m mec360.product
product-credentials:
	@$(PYTHON) -c 'from pathlib import Path; from mec360.product_auth import Auth; a=Auth(Path("data/product")); a.initialize(); print("Local employee credentials: data/product/initial-credentials.txt")'
