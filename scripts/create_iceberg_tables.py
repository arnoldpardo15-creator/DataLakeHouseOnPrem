"""
CRM Data Lakehouse – Create Apache Iceberg Tables via AWS Glue / Athena
========================================================================
Uses boto3 + Athena engine v3 (which has native Iceberg support) to
create Iceberg tables in the Glue catalog backed by S3.

Requirements:
  - AWS credentials configured (env vars or ~/.aws/credentials)
  - Terraform already applied (S3 bucket, Glue DB, Athena workgroup exist)

Usage:
  python create_iceberg_tables.py
"""

import json
import os
import sys
import time

import boto3

# ---------------------------------------------------------------------------
# Configuration – pulled from environment or Terraform outputs
# ---------------------------------------------------------------------------
REGION = os.environ.get("AWS_DEFAULT_REGION", "us-east-1")
GLUE_DB = os.environ.get("GLUE_DATABASE_NAME")
S3_BUCKET = os.environ.get("S3_BUCKET_NAME")
ATHENA_WG = os.environ.get("ATHENA_WORKGROUP")
WAREHOUSE = os.environ.get("WAREHOUSE_LOCATION")  # s3://bucket/warehouse/

if not all([GLUE_DB, S3_BUCKET, ATHENA_WG, WAREHOUSE]):
    print("ERROR: Set environment variables GLUE_DATABASE_NAME, S3_BUCKET_NAME, "
          "ATHENA_WORKGROUP, WAREHOUSE_LOCATION before running this script.")
    print("You can source them from Terraform outputs – see deploy.sh")
    sys.exit(1)

athena = boto3.client("athena", region_name=REGION)

# ---------------------------------------------------------------------------
# Helper – execute Athena SQL and wait for completion
# ---------------------------------------------------------------------------

def run_query(sql: str, description: str = "") -> dict:
    """Submit an Athena query and block until it finishes."""
    tag = description or sql[:80]
    print(f"  ▶ {tag} …")
    resp = athena.start_query_execution(
        QueryString=sql,
        QueryExecutionContext={"Database": GLUE_DB},
        WorkGroup=ATHENA_WG,
    )
    qid = resp["QueryExecutionId"]

    while True:
        status = athena.get_query_execution(QueryExecutionId=qid)
        state = status["QueryExecution"]["Status"]["State"]
        if state in ("SUCCEEDED",):
            print(f"    ✓ {tag}")
            return status
        if state in ("FAILED", "CANCELLED"):
            reason = status["QueryExecution"]["Status"].get(
                "StateChangeReason", "unknown"
            )
            print(f"    ✗ {tag}: {reason}")
            raise RuntimeError(f"Query failed: {reason}\nSQL: {sql}")
        time.sleep(1)


# ---------------------------------------------------------------------------
# DDL statements – Apache Iceberg table definitions
# ---------------------------------------------------------------------------

DDL_STATEMENTS = [
    # ---- Dimension: dim_date ----
    (
        "dim_date",
        f"""
        CREATE TABLE IF NOT EXISTS {GLUE_DB}.dim_date (
            date_key       INT,
            full_date      DATE,
            year           INT,
            quarter        STRING,
            month          INT,
            month_name     STRING,
            week_of_year   INT,
            day_of_week    INT,
            day_name       STRING,
            is_weekend     BOOLEAN
        )
        LOCATION '{WAREHOUSE}dim_date/'
        TBLPROPERTIES (
            'table_type' = 'ICEBERG',
            'format'     = 'PARQUET'
        )
        """,
    ),
    # ---- Dimension: dim_client ----
    (
        "dim_client",
        f"""
        CREATE TABLE IF NOT EXISTS {GLUE_DB}.dim_client (
            client_id      INT,
            client_name    STRING,
            industry       STRING,
            segment        STRING,
            tier           STRING,
            country        STRING,
            city           STRING,
            email          STRING,
            phone          STRING,
            created_date   DATE,
            is_active      BOOLEAN
        )
        LOCATION '{WAREHOUSE}dim_client/'
        TBLPROPERTIES (
            'table_type' = 'ICEBERG',
            'format'     = 'PARQUET'
        )
        """,
    ),
    # ---- Dimension: dim_product ----
    (
        "dim_product",
        f"""
        CREATE TABLE IF NOT EXISTS {GLUE_DB}.dim_product (
            product_id     INT,
            product_name   STRING,
            category       STRING,
            unit_price     DOUBLE,
            is_recurring   BOOLEAN
        )
        LOCATION '{WAREHOUSE}dim_product/'
        TBLPROPERTIES (
            'table_type' = 'ICEBERG',
            'format'     = 'PARQUET'
        )
        """,
    ),
    # ---- Dimension: dim_employee ----
    (
        "dim_employee",
        f"""
        CREATE TABLE IF NOT EXISTS {GLUE_DB}.dim_employee (
            employee_id    INT,
            employee_name  STRING,
            role           STRING,
            department     STRING,
            hire_date      DATE,
            is_active      BOOLEAN
        )
        LOCATION '{WAREHOUSE}dim_employee/'
        TBLPROPERTIES (
            'table_type' = 'ICEBERG',
            'format'     = 'PARQUET'
        )
        """,
    ),
    # ---- Dimension: dim_channel ----
    (
        "dim_channel",
        f"""
        CREATE TABLE IF NOT EXISTS {GLUE_DB}.dim_channel (
            channel_id     INT,
            channel_name   STRING,
            channel_type   STRING
        )
        LOCATION '{WAREHOUSE}dim_channel/'
        TBLPROPERTIES (
            'table_type' = 'ICEBERG',
            'format'     = 'PARQUET'
        )
        """,
    ),
    # ---- Dimension: dim_status ----
    (
        "dim_status",
        f"""
        CREATE TABLE IF NOT EXISTS {GLUE_DB}.dim_status (
            status_id        INT,
            status_name      STRING,
            status_category  STRING,
            sort_order       INT
        )
        LOCATION '{WAREHOUSE}dim_status/'
        TBLPROPERTIES (
            'table_type' = 'ICEBERG',
            'format'     = 'PARQUET'
        )
        """,
    ),
    # ---- Fact: fact_sales ----
    (
        "fact_sales",
        f"""
        CREATE TABLE IF NOT EXISTS {GLUE_DB}.fact_sales (
            sale_id            STRING,
            date_key           INT,
            client_id          INT,
            product_id         INT,
            employee_id        INT,
            channel_id         INT,
            status_id          INT,
            quantity           INT,
            unit_price         DOUBLE,
            discount_percent   INT,
            total_amount       DOUBLE
        )
        PARTITIONED BY (date_key)
        LOCATION '{WAREHOUSE}fact_sales/'
        TBLPROPERTIES (
            'table_type' = 'ICEBERG',
            'format'     = 'PARQUET'
        )
        """,
    ),
    # ---- Fact: fact_interactions ----
    (
        "fact_interactions",
        f"""
        CREATE TABLE IF NOT EXISTS {GLUE_DB}.fact_interactions (
            interaction_id    STRING,
            date_key          INT,
            client_id         INT,
            employee_id       INT,
            channel_id        INT,
            status_id         INT,
            interaction_type  STRING,
            duration_minutes  INT,
            notes             STRING
        )
        PARTITIONED BY (date_key)
        LOCATION '{WAREHOUSE}fact_interactions/'
        TBLPROPERTIES (
            'table_type' = 'ICEBERG',
            'format'     = 'PARQUET'
        )
        """,
    ),
    # ---- Fact: fact_support_tickets ----
    (
        "fact_support_tickets",
        f"""
        CREATE TABLE IF NOT EXISTS {GLUE_DB}.fact_support_tickets (
            ticket_id            STRING,
            date_key_created     INT,
            date_key_resolved    INT,
            client_id            INT,
            employee_id          INT,
            status_id            INT,
            priority             STRING,
            category             STRING,
            resolution_days      INT,
            satisfaction_score   INT
        )
        PARTITIONED BY (date_key_created)
        LOCATION '{WAREHOUSE}fact_support_tickets/'
        TBLPROPERTIES (
            'table_type' = 'ICEBERG',
            'format'     = 'PARQUET'
        )
        """,
    ),
]


def main():
    print(f"\n{'='*60}")
    print("CRM Data Lakehouse – Creating Iceberg Tables")
    print(f"  Database  : {GLUE_DB}")
    print(f"  Warehouse : {WAREHOUSE}")
    print(f"  Workgroup : {ATHENA_WG}")
    print(f"{'='*60}\n")

    for table_name, ddl in DDL_STATEMENTS:
        run_query(ddl, description=f"CREATE TABLE {table_name}")

    print(f"\n✓ All {len(DDL_STATEMENTS)} Iceberg tables created successfully.\n")


if __name__ == "__main__":
    main()
