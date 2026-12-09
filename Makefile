.PHONY: setup lint test combustiveis-local olist-local streaming-local export portal-dev all

PY ?= python

setup:            ## Instala dependências de desenvolvimento
	$(PY) -m pip install -r requirements-dev.txt

lint:             ## Ruff (lint + import sort)
	ruff check .
	ruff format --check .

test:             ## Testes unitários (PySpark local + API)
	pytest

combustiveis-local: ## Projeto 1: extrai dados públicos e roda o medalhão em Spark local
	$(PY) projects/01-lakehouse-combustiveis/ingestion/extract.py --dest .data/landing --semesters 2
	$(PY) projects/01-lakehouse-combustiveis/src/jobs/run_local.py --landing .data/landing --out .data/lakehouse

olist-local:      ## Projeto 2: baixa a Olist e roda dbt build no DuckDB
	$(PY) projects/02-ecommerce-dbt/scripts/download_olist.py --dest .data/olist
	$(PY) projects/02-ecommerce-dbt/scripts/load_raw.py --csv-dir .data/olist --db projects/02-ecommerce-dbt/olist.duckdb
	cd projects/02-ecommerce-dbt && dbt build --profiles-dir profiles --target dev

streaming-local:  ## Projeto 3: gera eventos e processa com Structured Streaming local
	$(PY) projects/03-streaming-cdc/src/streaming/generator.py --out .data/stream --batches 6
	$(PY) projects/03-streaming-cdc/src/streaming/local_stream.py --input .data/stream --out .data/stream_out

export:           ## Exporta os agregados gold para o portal
	$(PY) portal/scripts/export_gold.py --lakehouse .data/lakehouse --dbt projects/02-ecommerce-dbt/olist.duckdb --dbt-target projects/02-ecommerce-dbt/target --stream .data/stream_out --out portal/data

portal-dev:       ## Sobe o portal localmente em http://localhost:8000
	cd portal && uvicorn app.main:app --reload

all: lint test combustiveis-local olist-local streaming-local export
