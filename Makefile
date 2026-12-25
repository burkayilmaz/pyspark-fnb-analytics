PYTHON ?= python3.12
PIPELINE ?= .venv/bin/fnb-pipeline
ARGS ?=
TABLE ?= silver.orders

help:
	@echo "Targets:"
	@echo "  setup          Create .venv and install project + dev dependencies"
	@echo "  setup-delta    Create .venv and install project + dev + Delta Lake extra"
	@echo "  generate       Generate deterministic synthetic POS CSVs into data/raw"
	@echo "  run            Run generate -> bronze -> silver -> gold (ARGS='--orders 5000')"
	@echo "  bronze         Ingest raw CSVs into the bronze Parquet layer"
	@echo "  silver         Clean, deduplicate and quarantine into the silver layer"
	@echo "  gold           Build gold analytics marts"
	@echo "  delta-run      Run the full pipeline as Delta tables in data-delta"
	@echo "  delta-history  Show Delta history (TABLE=gold.menu_engineering)"
	@echo "  delta-show     Show Delta rows (TABLE=... ARGS='--version 0 --limit 5')"
	@echo "  test           Run pytest (unit + Spark integration + Delta tests)"
	@echo "  lint           Run Ruff"
	@echo "  clean          Remove generated data, caches and Spark artifacts"

setup:
	$(PYTHON) -m venv .venv
	.venv/bin/python -m pip install --upgrade pip
	.venv/bin/python -m pip install -e ".[dev]"

setup-delta:
	$(PYTHON) -m venv .venv
	.venv/bin/python -m pip install --upgrade pip
	.venv/bin/python -m pip install -e ".[dev,delta]"

generate:
	$(PIPELINE) generate $(ARGS)

run:
	$(PIPELINE) run-all $(ARGS)

bronze:
	$(PIPELINE) bronze

silver:
	$(PIPELINE) silver

gold:
	$(PIPELINE) gold

delta-run:
	$(PIPELINE) run-all --format delta --data-dir data-delta $(ARGS)

delta-history:
	$(PIPELINE) history $(TABLE) --format delta --data-dir data-delta $(ARGS)

delta-show:
	$(PIPELINE) show $(TABLE) --format delta --data-dir data-delta $(ARGS)

test:
	SPARK_LOCAL_IP=127.0.0.1 .venv/bin/pytest

lint:
	.venv/bin/ruff check .

clean:
	rm -rf data/raw data/bronze data/silver data/gold data-delta
	rm -rf .pytest_cache .ruff_cache spark-warehouse metastore_db derby.log
