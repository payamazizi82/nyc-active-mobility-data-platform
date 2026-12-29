.PHONY: help up down init seed run-pipeline test lint build logs clean up-core up-orchestration up-transformation down-volumes logs-airflow logs-spark

COMPOSE = docker compose
PROFILES = --profile core --profile orchestration --profile transformation

help:  ## Show this help message
	@grep -E '^[a-zA-Z_-]+:.*?## .*$$' $(MAKEFILE_LIST) | awk 'BEGIN {FS = ":.*?## "}; {printf "\033[36m%-20s\033[0m %s\n", $$1, $$2}'

# ─── Infrastructure ───────────────────────────────────────────────────────────

build:  ## Build all custom Docker images
	$(COMPOSE) $(PROFILES) build

up: build  ## Start all services (builds images first)
	$(COMPOSE) $(PROFILES) up -d
	@echo ""
	@echo "Services running:"
	@echo "  Airflow UI    -> http://localhost:8080"
	@echo "  MinIO UI      -> http://localhost:9001"
	@echo "  Spark UI      -> http://localhost:8082"

up-core:  ## Start only core services (MinIO + Postgres)
	$(COMPOSE) --profile core up -d

up-orchestration: up-core  ## Start core + Airflow
	$(COMPOSE) --profile orchestration up -d

up-transformation: up-core  ## Start core + Spark
	$(COMPOSE) --profile transformation up -d

down:  ## Stop and remove all containers
	$(COMPOSE) $(PROFILES) down

down-volumes:  ## Stop containers AND remove volumes (destructive!)
	$(COMPOSE) $(PROFILES) down -v

logs:  ## Follow logs from all running services
	$(COMPOSE) $(PROFILES) logs -f

logs-airflow:  ## Follow Airflow scheduler and webserver logs
	$(COMPOSE) $(PROFILES) logs -f airflow-scheduler airflow-api-server airflow-dag-processor

logs-spark:  ## Follow Spark logs
	$(COMPOSE) $(PROFILES) logs -f spark-master spark-worker

# ─── Initialization ───────────────────────────────────────────────────────────

init: ## Initialize MinIO buckets and Airflow connections
	@echo "Initializing MinIO buckets..."
	bash scripts/init_minio.sh
	@echo "Initialization complete."

# ─── Data ─────────────────────────────────────────────────────────────────────


# ─── Pipeline ─────────────────────────────────────────────────────────────────


# ─── Testing ──────────────────────────────────────────────────────────────────


# ─── Code Quality ─────────────────────────────────────────────────────────────


# ─── Utilities ────────────────────────────────────────────────────────────────

