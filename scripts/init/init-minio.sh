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

# ─────────────────────────────────────────────────────────────────────────────
# Configuration
# ─────────────────────────────────────────────────────────────────────────────

MINIO_SERVICE="minio"
MINIO_HOST="http://minio:9000"
MINIO_NETWORK="nyc-active-mobility-data-platform"

MC_IMAGE="minio/mc:RELEASE.2025-08-13T08-35-41Z"

BUCKET_NAME_BRONZE="bronze"
BUCKET_NAME_SILVER="silver"
BUCKET_NAME_GOLD="gold"
BUCKET_NAME_QUARANTINE="quarantine"
BUCKET_NAME_STAGING="staging"
POLICY_NAME="lakehouse-rw"

POLICY_FILE="$PROJECT_ROOT/scripts/init/lakehouse-rw-policy.json"

# ─────────────────────────────────────────────────────────────────────────────
# Validation
# ─────────────────────────────────────────────────────────────────────────────

: "${MINIO_ROOT_USER:?MINIO_ROOT_USER is not set in .env}"
: "${MINIO_ROOT_PASSWORD:?MINIO_ROOT_PASSWORD is not set in .env}"
: "${NYC_USER:?NYC_USER is not set in .env}"
: "${NYC_PASSWORD:?NYC_PASSWORD is not set in .env}"

if [[ ! -f "$POLICY_FILE" ]]; then
    echo "ERROR: Policy file not found:"
    echo "$POLICY_FILE"
    exit 1
fi

echo "=============================================="
echo "Initializing MinIO"
echo "=============================================="

# ─────────────────────────────────────────────────────────────────────────────
# Start MinIO
# ─────────────────────────────────────────────────────────────────────────────

echo
echo "Starting MinIO..."

docker compose up -d "$MINIO_SERVICE"

# ─────────────────────────────────────────────────────────────────────────────
# Wait for MinIO
# ─────────────────────────────────────────────────────────────────────────────

echo
echo "Waiting for MinIO to become ready..."

until docker compose exec -T "$MINIO_SERVICE" \
    curl -fsS http://localhost:9000/minio/health/ready \
    > /dev/null 2>&1
do
    sleep 2
done

echo "MinIO is ready."

# ─────────────────────────────────────────────────────────────────────────────
# Create temporary mc container
# ─────────────────────────────────────────────────────────────────────────────

MC_CONTAINER="minio-mc-init"

echo
echo "Running MinIO initialization..."

docker run --rm \
    --name "$MC_CONTAINER" \
    --network "$MINIO_NETWORK" \
    -v "$POLICY_FILE:/tmp/lakehouse-rw-policy.json:ro" \
    -e MINIO_ROOT_USER="$MINIO_ROOT_USER" \
    -e MINIO_ROOT_PASSWORD="$MINIO_ROOT_PASSWORD" \
    -e NYC_USER="$NYC_USER" \
    -e NYC_PASSWORD="$NYC_PASSWORD" \
    -e BUCKET_NAME_BRONZE="$BUCKET_NAME_BRONZE" \
    -e BUCKET_NAME_SILVER="$BUCKET_NAME_SILVER" \
    -e BUCKET_NAME_GOLD="$BUCKET_NAME_GOLD" \
    -e BUCKET_NAME_QUARANTINE="$BUCKET_NAME_QUARANTINE" \
    -e BUCKET_NAME_STAGING="$BUCKET_NAME_STAGING" \
    -e POLICY_NAME="$POLICY_NAME" \
    --entrypoint /bin/sh \
    "$MC_IMAGE" \
    -c '

        set -e

        echo "Configuring MinIO alias..."

        mc alias set minio \
            http://minio:9000 \
            "$MINIO_ROOT_USER" \
            "$MINIO_ROOT_PASSWORD"

        echo "Checking buckets..."

        for BUCKET_NAME in "$BUCKET_NAME_BRONZE" "$BUCKET_NAME_SILVER" "$BUCKET_NAME_GOLD" "$BUCKET_NAME_QUARANTINE" "$BUCKET_NAME_STAGING"; do
            if mc ls "minio/$BUCKET_NAME" >/dev/null 2>&1; then
                echo "Bucket already exists: $BUCKET_NAME"
            else
                echo "Creating bucket: $BUCKET_NAME"
                mc mb "minio/$BUCKET_NAME"
            fi
        done

        echo "Checking user..."

        if mc admin user info minio "$NYC_USER" >/dev/null 2>&1; then
            echo "User already exists: $NYC_USER"
        else
            echo "Creating user: $NYC_USER"

            mc admin user add \
                minio \
                "$NYC_USER" \
                "$NYC_PASSWORD"
        fi

        echo "Checking policy..."

        if mc admin policy info minio "$POLICY_NAME" >/dev/null 2>&1; then
            echo "Policy already exists: $POLICY_NAME"
        else
            echo "Creating policy: $POLICY_NAME"

            mc admin policy create \
                minio \
                "$POLICY_NAME" \
                /tmp/lakehouse-rw-policy.json
        fi

        echo "Attaching policy to user..."

        mc admin policy attach \
            minio \
            "$POLICY_NAME" \
            --user "$NYC_USER"

        echo
        echo "MinIO initialization completed."
    '

echo
echo "=============================================="
echo "MinIO initialization finished successfully."
echo "=============================================="
