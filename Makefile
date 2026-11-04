.DEFAULT_GOAL := help
PY ?= python
COMPOSE ?= docker compose
ADMIN_KEY ?= dev-admin-key

help: ## Show targets
	@grep -E '^[a-zA-Z_-]+:.*?## ' $(MAKEFILE_LIST) | awk 'BEGIN {FS = ":.*?## "}; {printf "  \033[36m%-14s\033[0m %s\n", $$1, $$2}'

install: ## Install the package with dev tools
	$(PY) -m pip install -e ".[dev]"

up: ## Build and start the full stack (postgres, redis, api, 3 workers, scheduler x2, reaper, prometheus, grafana)
	$(COMPOSE) up -d --build
	@echo "Console:    http://localhost:8000"
	@echo "API docs:   http://localhost:8000/docs"
	@echo "Grafana:    http://localhost:3000"

down: ## Stop the stack
	$(COMPOSE) down

logs: ## Tail API and worker logs
	$(COMPOSE) logs -f api worker

seed: ## Create the demo tenant, schedules and a sample DAG
	$(COMPOSE) exec api python -m taskflow seed

scale: ## Scale workers, e.g. make scale N=6
	$(COMPOSE) up -d --scale worker=$(N)

migrate: ## Apply migrations to $$DATABASE_URL (e.g. your Neon database)
	$(PY) -m taskflow migrate

dev: ## Run the API with embedded workers against local postgres/redis
	EMBEDDED_WORKERS=true LOG_JSON=false $(PY) -m taskflow api --port 8000

lint: ## Ruff lint + format check + mypy
	ruff check .
	ruff format --check .
	mypy

fmt: ## Auto-format
	ruff format .
	ruff check --fix .

test: ## Run the test suite with coverage (testcontainers, or TEST_DATABASE_URL/TEST_REDIS_URL)
	pytest --cov --cov-report=term-missing

bench: ## Throughput benchmark with 1/2/4/8 worker processes
	$(PY) loadtest/benchmark.py --jobs 5000 --workers 1 2 4 8

locust: ## API load test (needs a running API and TASKFLOW_API_KEY)
	locust -f loadtest/locustfile.py --headless -u 50 -r 10 -t 60s --host http://localhost:8000

.PHONY: help install up down logs seed scale migrate dev lint fmt test bench locust
