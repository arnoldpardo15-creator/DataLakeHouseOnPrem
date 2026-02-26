#!/usr/bin/env bash
# ============================================================
# CRM Data Lakehouse – Full Deployment Script
# ============================================================
# This script:
#   1. Applies Terraform infrastructure (S3, Glue, Athena)
#   2. Generates mock CRM data (10 clients)
#   3. Creates Iceberg tables via Athena
#   4. Loads data into the Iceberg tables
#   5. Runs verification queries
#
# Prerequisites:
#   - AWS CLI configured (AWS_ACCESS_KEY_ID, AWS_SECRET_ACCESS_KEY, AWS_DEFAULT_REGION)
#   - Terraform >= 1.5 installed
#   - Python 3.9+ with pip
#
# Usage:
#   chmod +x deploy.sh
#   ./deploy.sh
# ============================================================

set -euo pipefail

SCRIPT_DIR="$(cd "$(dirname "$0")" && pwd)"
TERRAFORM_DIR="${SCRIPT_DIR}/terraform"
SCRIPTS_DIR="${SCRIPT_DIR}/scripts"

echo ""
echo "============================================================"
echo " CRM Data Lakehouse – Apache Iceberg on AWS"
echo "============================================================"
echo ""

# ------------------------------------------------------------------
# 0. Check prerequisites
# ------------------------------------------------------------------
echo "▶ Checking prerequisites..."

command -v terraform >/dev/null 2>&1 || { echo "ERROR: terraform not found"; exit 1; }
command -v python3 >/dev/null 2>&1 || { echo "ERROR: python3 not found"; exit 1; }
command -v aws >/dev/null 2>&1 || { echo "ERROR: aws CLI not found"; exit 1; }

# Verify AWS credentials
aws sts get-caller-identity > /dev/null 2>&1 || {
    echo "ERROR: AWS credentials not configured."
    echo "Set AWS_ACCESS_KEY_ID, AWS_SECRET_ACCESS_KEY, and AWS_DEFAULT_REGION."
    exit 1
}
echo "  ✓ All prerequisites OK"

# ------------------------------------------------------------------
# 1. Install Python dependencies
# ------------------------------------------------------------------
echo ""
echo "▶ Installing Python dependencies..."
pip3 install --quiet boto3 pandas pyarrow faker
echo "  ✓ Python dependencies installed"

# ------------------------------------------------------------------
# 2. Terraform – deploy infrastructure
# ------------------------------------------------------------------
echo ""
echo "▶ Deploying infrastructure with Terraform..."
cd "${TERRAFORM_DIR}"

terraform init -input=false
terraform apply -auto-approve -input=false

# Capture outputs
S3_BUCKET_NAME=$(terraform output -raw s3_bucket_name)
GLUE_DATABASE_NAME=$(terraform output -raw glue_database_name)
ATHENA_WORKGROUP=$(terraform output -raw athena_workgroup)
WAREHOUSE_LOCATION=$(terraform output -raw warehouse_location)
GLUE_ROLE_ARN=$(terraform output -raw glue_role_arn)

echo "  ✓ Infrastructure deployed"
echo "    S3 Bucket       : ${S3_BUCKET_NAME}"
echo "    Glue Database   : ${GLUE_DATABASE_NAME}"
echo "    Athena Workgroup: ${ATHENA_WORKGROUP}"
echo "    Warehouse       : ${WAREHOUSE_LOCATION}"

cd "${SCRIPT_DIR}"

# Export for Python scripts
export GLUE_DATABASE_NAME
export S3_BUCKET_NAME
export ATHENA_WORKGROUP
export WAREHOUSE_LOCATION
export GLUE_ROLE_ARN

# ------------------------------------------------------------------
# 3. Generate mock data
# ------------------------------------------------------------------
echo ""
echo "▶ Generating mock CRM data (10 clients)..."
python3 "${SCRIPTS_DIR}/generate_mock_data.py"
echo "  ✓ Mock data generated"

# ------------------------------------------------------------------
# 4. Create Iceberg tables
# ------------------------------------------------------------------
echo ""
echo "▶ Creating Apache Iceberg tables..."
python3 "${SCRIPTS_DIR}/create_iceberg_tables.py"
echo "  ✓ Iceberg tables created"

# ------------------------------------------------------------------
# 5. Load data into Iceberg tables
# ------------------------------------------------------------------
echo ""
echo "▶ Loading data into Iceberg tables..."
python3 "${SCRIPTS_DIR}/load_data.py"
echo "  ✓ Data loaded"

# ------------------------------------------------------------------
# 6. Verify data
# ------------------------------------------------------------------
echo ""
echo "▶ Running verification queries..."
python3 "${SCRIPTS_DIR}/verify_data.py"

echo ""
echo "============================================================"
echo " ✓ CRM Data Lakehouse deployed successfully!"
echo "============================================================"
echo ""
echo " Resources:"
echo "   S3 Bucket       : ${S3_BUCKET_NAME}"
echo "   Glue Database   : ${GLUE_DATABASE_NAME}"
echo "   Athena Workgroup: ${ATHENA_WORKGROUP}"
echo "   Warehouse       : ${WAREHOUSE_LOCATION}"
echo ""
echo " You can now query the data using:"
echo "   - AWS Athena Console (workgroup: ${ATHENA_WORKGROUP})"
echo "   - Any Iceberg-compatible tool (Spark, Trino, etc.)"
echo ""
echo " To tear down all resources:"
echo "   cd terraform && terraform destroy -auto-approve"
echo ""
