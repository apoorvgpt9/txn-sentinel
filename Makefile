SHELL := /bin/bash
.DEFAULT_GOAL := help
# Profiles started by `make up`. Tests pass a narrower set, e.g. `make up PROFILES=core`.
PROFILES ?= core,stream,batch,obs
COMPOSE := COMPOSE_PROFILES=$(PROFILES) docker compose
ALL_PROFILES := COMPOSE_PROFILES=core,stream,batch,obs docker compose
ifdef HTTPS_PROXY
export COMPOSE_FILE := docker-compose.yml:docker-compose.proxy.yml
endif

.PHONY: help up down test lint fmt e2e demo schema-demo backtest loc

help:
	@grep -E '^[a-z]+:.*## ' $(MAKEFILE_LIST) | sed 's/:.*## /\t/'

.env:
	cp .env.example .env

up: .env ## start the platform (all profiles unless PROFILES is set)
	$(COMPOSE) up -d --build --wait --wait-timeout 600
	COMPOSE_PROFILES=$(PROFILES) scripts/wait-setup.sh

down: ## stop everything and delete volumes
	$(ALL_PROFILES) down -v --remove-orphans

test: ## unit tests (no docker)
	uv run pytest tests/unit -q

lint: ## ruff lint + format check
	uv run ruff check .
	uv run ruff format --check .

fmt:
	uv run ruff check --fix .
	uv run ruff format .

e2e: up ## end-to-end tests against the compose stack (brings it up if needed)
	set -a; source .env; set +a; uv run pytest tests/e2e -v

demo: .env ## end-to-end scenario from an empty state with a pass/fail summary
	$(MAKE) down
	$(MAKE) up
	set -a; source .env; set +a; uv run python -m sentinel.demo

schema-demo: ## contract evolution: backward-compatible v2 accepted, breaking change rejected by the registry
	set -a; source .env; set +a; uv run python -m sentinel.contract

backtest: ## replay the last day of bronze Parquet through every rule version (runs inside the Airflow container)
	docker exec txn-sentinel-airflow-1 /opt/dbt-venv/bin/python -m sentinel.backtest

loc: ## hand-written Python + SQL line count (SPEC C4 budget: 5000)
	@scripts/loc.sh
