#!/usr/bin/env bash
# ============================================================
# CRM Data Lakehouse – Local Deployment Script
# ============================================================
# This script:
#   1. Generates mock CRM data (10 clients)
#   2. Starts the Docker Compose stack (MinIO, REST Catalog, Spark)
#   3. Creates Iceberg tables and loads data via PySpark
#
# Prerequisites:
#   - Docker and Docker Compose installed
#   - Python 3.9+ with pip (for data generation only)
#
# Usage:
#   chmod +x local_deploy.sh
#   ./local_deploy.sh
# ============================================================

set -euo pipefail

SCRIPT_DIR="$(cd "$(dirname "$0")" && pwd)"

echo ""
echo "============================================================"
echo " CRM Data Lakehouse – Local Deployment (Docker)"
echo " Apache Iceberg | Spark | MinIO | REST Catalog"
echo "============================================================"
echo ""

# ------------------------------------------------------------------
# 0. Check prerequisites
# ------------------------------------------------------------------
echo "▶ Checking prerequisites..."

command -v docker >/dev/null 2>&1 || { echo "ERROR: docker not found. Please install Docker."; exit 1; }
command -v docker compose >/dev/null 2>&1 || docker compose version >/dev/null 2>&1 || {
    # Fallback to docker-compose (v1)
    command -v docker-compose >/dev/null 2>&1 || {
        echo "ERROR: docker compose not found. Please install Docker Compose."
        exit 1
    }
}

COMPOSE_CMD="docker compose"
$COMPOSE_CMD version >/dev/null 2>&1 || COMPOSE_CMD="docker-compose"

echo "  ✓ Docker and Docker Compose found"

# ------------------------------------------------------------------
# 1. Generate mock data (if not already present)
# ------------------------------------------------------------------
if [ ! -f "${SCRIPT_DIR}/data/dim_client.parquet" ]; then
    echo ""
    echo "▶ Installing Python dependencies..."
    pip3 install --quiet pandas pyarrow faker

    echo "▶ Generating mock CRM data (10 clients)..."
    python3 "${SCRIPT_DIR}/scripts/generate_mock_data.py"
    echo "  ✓ Mock data generated"
else
    echo "  ✓ Mock data already exists (skipping generation)"
fi

# ------------------------------------------------------------------
# 2. Start Docker Compose stack
# ------------------------------------------------------------------
echo ""
echo "▶ Starting Docker Compose stack..."
cd "${SCRIPT_DIR}"
$COMPOSE_CMD up -d

echo "  ✓ Containers started"
echo ""
echo "  Waiting for services to be ready..."

# Wait for MinIO to be healthy
echo -n "  MinIO: "
for i in $(seq 1 30); do
    if docker exec minio mc ready local >/dev/null 2>&1; then
        echo "ready"
        break
    fi
    echo -n "."
    sleep 2
done

# Wait for REST catalog
echo -n "  REST Catalog: "
for i in $(seq 1 30); do
    if docker exec iceberg-rest curl -sf http://localhost:8181/v1/config >/dev/null 2>&1; then
        echo "ready"
        break
    fi
    # Fallback: check if port is listening
    if docker exec iceberg-rest sh -c "ss -tlnp | grep 8181" >/dev/null 2>&1; then
        echo "ready"
        break
    fi
    echo -n "."
    sleep 2
done

# Wait for Spark
echo -n "  Spark: "
for i in $(seq 1 30); do
    if docker exec spark-iceberg pyspark --version >/dev/null 2>&1; then
        echo "ready"
        break
    fi
    echo -n "."
    sleep 3
done

echo ""

# ------------------------------------------------------------------
# 3. Create Iceberg tables and load data
# ------------------------------------------------------------------
echo "▶ Creating Iceberg tables and loading data..."
docker exec spark-iceberg spark-submit /home/iceberg/scripts/local_create_and_load.py

# ------------------------------------------------------------------
# 4. Summary
# ------------------------------------------------------------------
echo ""
echo "============================================================"
echo " ✓ CRM Data Lakehouse deployed successfully!"
echo "============================================================"
echo ""
echo " Access Points:"
echo "   Jupyter Notebook : http://localhost:8888"
echo "   Spark Master UI  : http://localhost:8080"
echo "   MinIO Console    : http://localhost:9001  (admin / password)"
echo "   MinIO S3 API     : http://localhost:9000"
echo "   REST Catalog     : http://localhost:8181"
echo ""
echo " Open the CRM_Analytics notebook in Jupyter to explore the data!"
echo ""
echo " Quick test via Spark SQL:"
echo "   docker exec -it spark-iceberg spark-sql"
echo "   > USE demo.crm;"
echo "   > SHOW TABLES;"
echo "   > SELECT * FROM dim_client;"
echo ""
echo " To stop all services:"
echo "   docker compose down"
echo ""
echo " To stop and remove all data:"
echo "   docker compose down -v"
echo ""
