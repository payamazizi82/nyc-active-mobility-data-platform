#!/usr/bin/env bash

set -e

# ─────────────────────────────────────────────────────────────────────────────
# Project root
# ─────────────────────────────────────────────────────────────────────────────

PROJECT_ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/../.." && pwd)"

# ─────────────────────────────────────────────────────────────────────────────
# Load .env
# ─────────────────────────────────────────────────────────────────────────────

set -a
source "$PROJECT_ROOT/.env"
set +a

echo "Initializing Airflow..."

# ─────────────────────────────────────────────────────────────────────────────
# Start PostgreSQL
# ─────────────────────────────────────────────────────────────────────────────

echo "Starting Airflow PostgreSQL..."
docker compose --profile orchestration up -d airflow-postgres

# ─────────────────────────────────────────────────────────────────────────────
# Wait for PostgreSQL
# ─────────────────────────────────────────────────────────────────────────────

echo "Waiting for PostgreSQL..."
until docker compose --profile orchestration exec -T airflow-postgres \
    pg_isready -U "${POSTGRES_USER:-airflow}" > /dev/null 2>&1
do
    sleep 2
done

echo "PostgreSQL is ready."

# ─────────────────────────────────────────────────────────────────────────────
# Airflow Database Migration
# ─────────────────────────────────────────────────────────────────────────────

echo "Running Airflow database migration..."

docker compose --profile orchestration run --rm airflow-scheduler \
    airflow db migrate

# ─────────────────────────────────────────────────────────────────────────────
# Airflow User Creation
# ─────────────────────────────────────────────────────────────────────────────

if docker compose --profile orchestration run --rm airflow-scheduler \
    airflow users list | grep -q "${_AIRFLOW_WWW_USER_USERNAME:-airflow}"
then
    echo "Airflow admin user already exists. Skipping."
else
    echo "Creating Airflow admin user..."

    docker compose --profile orchestration run --rm airflow-scheduler \
        airflow users create \
        --username "${_AIRFLOW_WWW_USER_USERNAME:-airflow}" \
        --firstname Admin \
        --lastname User \
        --role Admin \
        --email admin@example.com \
        --password "${_AIRFLOW_WWW_USER_PASSWORD:-airflow}"
fi

echo "Airflow initialization completed."
