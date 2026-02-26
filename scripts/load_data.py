"""
CRM Data Lakehouse – Load Mock Data into Iceberg Tables
========================================================
Reads local Parquet files, uploads them to S3 staging area,
then uses Athena INSERT INTO … SELECT to load data into
the Iceberg tables.

Requirements:
  - Iceberg tables already created (run create_iceberg_tables.py first)
  - Parquet files in ../data/ (run generate_mock_data.py first)
  - AWS credentials configured

Usage:
  python load_data.py
"""

import os
import sys
import time
from pathlib import Path

import boto3
import pandas as pd

# ---------------------------------------------------------------------------
# Configuration
# ---------------------------------------------------------------------------
REGION = os.environ.get("AWS_DEFAULT_REGION", "us-east-1")
GLUE_DB = os.environ.get("GLUE_DATABASE_NAME")
S3_BUCKET = os.environ.get("S3_BUCKET_NAME")
ATHENA_WG = os.environ.get("ATHENA_WORKGROUP")
WAREHOUSE = os.environ.get("WAREHOUSE_LOCATION")

DATA_DIR = Path(__file__).resolve().parent.parent / "data"

if not all([GLUE_DB, S3_BUCKET, ATHENA_WG, WAREHOUSE]):
    print("ERROR: Set environment variables GLUE_DATABASE_NAME, S3_BUCKET_NAME, "
          "ATHENA_WORKGROUP, WAREHOUSE_LOCATION before running.")
    sys.exit(1)

s3 = boto3.client("s3", region_name=REGION)
athena = boto3.client("athena", region_name=REGION)

STAGING_PREFIX = "staging/"

# ---------------------------------------------------------------------------
# Helper – Athena query runner
# ---------------------------------------------------------------------------
def run_query(sql: str, description: str = "") -> dict:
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
        if state == "SUCCEEDED":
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
# Upload Parquet to S3 staging, create external temp table, INSERT INTO Iceberg
# ---------------------------------------------------------------------------

# Mapping: table_name -> list of columns for INSERT SELECT
TABLE_COLUMNS = {
    "dim_date": [
        "date_key", "full_date", "year", "quarter", "month",
        "month_name", "week_of_year", "day_of_week", "day_name", "is_weekend",
    ],
    "dim_client": [
        "client_id", "client_name", "industry", "segment", "tier",
        "country", "city", "email", "phone", "created_date", "is_active",
    ],
    "dim_product": [
        "product_id", "product_name", "category", "unit_price", "is_recurring",
    ],
    "dim_employee": [
        "employee_id", "employee_name", "role", "department",
        "hire_date", "is_active",
    ],
    "dim_channel": ["channel_id", "channel_name", "channel_type"],
    "dim_status": ["status_id", "status_name", "status_category", "sort_order"],
    "fact_sales": [
        "sale_id", "date_key", "client_id", "product_id", "employee_id",
        "channel_id", "status_id", "quantity", "unit_price",
        "discount_percent", "total_amount",
    ],
    "fact_interactions": [
        "interaction_id", "date_key", "client_id", "employee_id",
        "channel_id", "status_id", "interaction_type", "duration_minutes", "notes",
    ],
    "fact_support_tickets": [
        "ticket_id", "date_key_created", "date_key_resolved", "client_id",
        "employee_id", "status_id", "priority", "category",
        "resolution_days", "satisfaction_score",
    ],
}

# Column types for staging tables (must match Parquet schema)
TABLE_SCHEMA = {
    "dim_date": """
        date_key INT, full_date DATE, year INT, quarter STRING,
        month INT, month_name STRING, week_of_year INT, day_of_week INT,
        day_name STRING, is_weekend BOOLEAN
    """,
    "dim_client": """
        client_id INT, client_name STRING, industry STRING, segment STRING,
        tier STRING, country STRING, city STRING, email STRING, phone STRING,
        created_date DATE, is_active BOOLEAN
    """,
    "dim_product": """
        product_id INT, product_name STRING, category STRING,
        unit_price DOUBLE, is_recurring BOOLEAN
    """,
    "dim_employee": """
        employee_id INT, employee_name STRING, role STRING, department STRING,
        hire_date DATE, is_active BOOLEAN
    """,
    "dim_channel": "channel_id INT, channel_name STRING, channel_type STRING",
    "dim_status": "status_id INT, status_name STRING, status_category STRING, sort_order INT",
    "fact_sales": """
        sale_id STRING, date_key INT, client_id INT, product_id INT,
        employee_id INT, channel_id INT, status_id INT, quantity INT,
        unit_price DOUBLE, discount_percent INT, total_amount DOUBLE
    """,
    "fact_interactions": """
        interaction_id STRING, date_key INT, client_id INT, employee_id INT,
        channel_id INT, status_id INT, interaction_type STRING,
        duration_minutes INT, notes STRING
    """,
    "fact_support_tickets": """
        ticket_id STRING, date_key_created INT, date_key_resolved INT,
        client_id INT, employee_id INT, status_id INT, priority STRING,
        category STRING, resolution_days INT, satisfaction_score INT
    """,
}


def upload_to_staging(table_name: str) -> str:
    """Upload local Parquet file to S3 staging and return the S3 prefix."""
    local_path = DATA_DIR / f"{table_name}.parquet"
    if not local_path.exists():
        raise FileNotFoundError(f"Missing: {local_path}")

    s3_key = f"{STAGING_PREFIX}{table_name}/{table_name}.parquet"
    print(f"  ↑ Uploading {local_path.name} → s3://{S3_BUCKET}/{s3_key}")
    s3.upload_file(str(local_path), S3_BUCKET, s3_key)
    return f"s3://{S3_BUCKET}/{STAGING_PREFIX}{table_name}/"


def load_table(table_name: str):
    """Load a single table: upload → staging table → INSERT INTO Iceberg."""
    staging_loc = upload_to_staging(table_name)
    staging_table = f"_staging_{table_name}"

    # Drop old staging table if exists
    run_query(
        f"DROP TABLE IF EXISTS {GLUE_DB}.{staging_table}",
        description=f"Drop staging table {staging_table}",
    )

    # Create external staging table pointing at the Parquet file
    schema = TABLE_SCHEMA[table_name]
    create_staging = f"""
        CREATE EXTERNAL TABLE {GLUE_DB}.{staging_table} (
            {schema}
        )
        STORED AS PARQUET
        LOCATION '{staging_loc}'
    """
    run_query(create_staging, description=f"Create staging table {staging_table}")

    # INSERT INTO the Iceberg table from the staging table
    cols = ", ".join(TABLE_COLUMNS[table_name])
    insert_sql = f"""
        INSERT INTO {GLUE_DB}.{table_name}
        SELECT {cols}
        FROM {GLUE_DB}.{staging_table}
    """
    run_query(insert_sql, description=f"INSERT INTO {table_name}")

    # Clean up staging table
    run_query(
        f"DROP TABLE IF EXISTS {GLUE_DB}.{staging_table}",
        description=f"Cleanup staging table {staging_table}",
    )


def main():
    print(f"\n{'='*60}")
    print("CRM Data Lakehouse – Loading Data into Iceberg Tables")
    print(f"  Database  : {GLUE_DB}")
    print(f"  S3 Bucket : {S3_BUCKET}")
    print(f"{'='*60}\n")

    # Load dimensions first, then facts
    load_order = [
        "dim_date", "dim_client", "dim_product", "dim_employee",
        "dim_channel", "dim_status",
        "fact_sales", "fact_interactions", "fact_support_tickets",
    ]

    for table_name in load_order:
        print(f"\n--- Loading {table_name} ---")
        load_table(table_name)

    print(f"\n{'='*60}")
    print("✓ All tables loaded successfully!")
    print(f"{'='*60}\n")


if __name__ == "__main__":
    main()
