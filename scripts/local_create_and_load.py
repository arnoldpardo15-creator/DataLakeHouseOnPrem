"""
CRM Data Lakehouse – Local Iceberg Table Creation & Data Loading
=================================================================
Uses PySpark with Iceberg REST Catalog (backed by MinIO) to:
  1. Create all dimension and fact Iceberg tables
  2. Load the generated Parquet mock data into them

This script is designed to run INSIDE the spark-iceberg container.

Usage (from inside container):
  spark-submit /home/iceberg/scripts/local_create_and_load.py

Or run via docker exec:
  docker exec spark-iceberg spark-submit /home/iceberg/scripts/local_create_and_load.py
"""

from pyspark.sql import SparkSession

# ---------------------------------------------------------------------------
# Spark Session – connects to the REST catalog (pre-configured in container)
# ---------------------------------------------------------------------------
spark = SparkSession.builder \
    .appName("CRM Lakehouse - Create & Load") \
    .getOrCreate()

# The tabulario/spark-iceberg image pre-configures a catalog named "demo"
# pointing to the REST catalog at http://rest:8181
CATALOG = "demo"
NAMESPACE = "crm"
DATA_DIR = "/home/iceberg/data"

print("=" * 60)
print("CRM Data Lakehouse – Creating Iceberg Tables & Loading Data")
print("=" * 60)


# ---------------------------------------------------------------------------
# 1. Create namespace
# ---------------------------------------------------------------------------
print("\n▶ Creating namespace...")
spark.sql(f"CREATE NAMESPACE IF NOT EXISTS {CATALOG}.{NAMESPACE}")
print(f"  ✓ Namespace {CATALOG}.{NAMESPACE} ready")


# ---------------------------------------------------------------------------
# 2. DDL – Create Iceberg tables
# ---------------------------------------------------------------------------
DDL_STATEMENTS = {
    "dim_date": f"""
        CREATE TABLE IF NOT EXISTS {CATALOG}.{NAMESPACE}.dim_date (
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
        USING iceberg
    """,
    "dim_client": f"""
        CREATE TABLE IF NOT EXISTS {CATALOG}.{NAMESPACE}.dim_client (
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
        USING iceberg
    """,
    "dim_product": f"""
        CREATE TABLE IF NOT EXISTS {CATALOG}.{NAMESPACE}.dim_product (
            product_id     INT,
            product_name   STRING,
            category       STRING,
            unit_price     DOUBLE,
            is_recurring   BOOLEAN
        )
        USING iceberg
    """,
    "dim_employee": f"""
        CREATE TABLE IF NOT EXISTS {CATALOG}.{NAMESPACE}.dim_employee (
            employee_id    INT,
            employee_name  STRING,
            role           STRING,
            department     STRING,
            hire_date      DATE,
            is_active      BOOLEAN
        )
        USING iceberg
    """,
    "dim_channel": f"""
        CREATE TABLE IF NOT EXISTS {CATALOG}.{NAMESPACE}.dim_channel (
            channel_id     INT,
            channel_name   STRING,
            channel_type   STRING
        )
        USING iceberg
    """,
    "dim_status": f"""
        CREATE TABLE IF NOT EXISTS {CATALOG}.{NAMESPACE}.dim_status (
            status_id        INT,
            status_name      STRING,
            status_category  STRING,
            sort_order       INT
        )
        USING iceberg
    """,
    "fact_sales": f"""
        CREATE TABLE IF NOT EXISTS {CATALOG}.{NAMESPACE}.fact_sales (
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
        USING iceberg
        PARTITIONED BY (date_key)
    """,
    "fact_interactions": f"""
        CREATE TABLE IF NOT EXISTS {CATALOG}.{NAMESPACE}.fact_interactions (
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
        USING iceberg
        PARTITIONED BY (date_key)
    """,
    "fact_support_tickets": f"""
        CREATE TABLE IF NOT EXISTS {CATALOG}.{NAMESPACE}.fact_support_tickets (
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
        USING iceberg
        PARTITIONED BY (date_key_created)
    """,
}

print("\n▶ Creating Iceberg tables...")
for table_name, ddl in DDL_STATEMENTS.items():
    spark.sql(ddl)
    print(f"  ✓ {CATALOG}.{NAMESPACE}.{table_name}")

print(f"\n  ✓ All {len(DDL_STATEMENTS)} tables created")


# ---------------------------------------------------------------------------
# 3. Load data from Parquet files into Iceberg tables
# ---------------------------------------------------------------------------
TABLE_LOAD_ORDER = [
    "dim_date", "dim_client", "dim_product", "dim_employee",
    "dim_channel", "dim_status",
    "fact_sales", "fact_interactions", "fact_support_tickets",
]

print("\n▶ Loading data into Iceberg tables...")
for table_name in TABLE_LOAD_ORDER:
    parquet_path = f"{DATA_DIR}/{table_name}.parquet"
    target = f"{CATALOG}.{NAMESPACE}.{table_name}"

    df = spark.read.parquet(parquet_path)
    row_count = df.count()

    df.writeTo(target).append()

    print(f"  ✓ {table_name:25s} → {row_count:>5} rows loaded")

print(f"\n  ✓ All data loaded successfully!")


# ---------------------------------------------------------------------------
# 4. Verify row counts
# ---------------------------------------------------------------------------
print("\n▶ Verifying row counts...")
print(f"  {'Table':<30s} {'Rows':>8}")
print(f"  {'─'*40}")
for table_name in TABLE_LOAD_ORDER:
    count = spark.sql(
        f"SELECT COUNT(*) AS cnt FROM {CATALOG}.{NAMESPACE}.{table_name}"
    ).collect()[0]["cnt"]
    print(f"  {table_name:<30s} {count:>8}")


# ---------------------------------------------------------------------------
# 5. Show table metadata (Iceberg snapshots)
# ---------------------------------------------------------------------------
print("\n▶ Iceberg table metadata (snapshots)...")
for table_name in ["fact_sales", "fact_interactions", "fact_support_tickets"]:
    snapshots = spark.sql(
        f"SELECT * FROM {CATALOG}.{NAMESPACE}.{table_name}.snapshots"
    )
    snapshot_count = snapshots.count()
    print(f"  {table_name}: {snapshot_count} snapshot(s)")

print("\n" + "=" * 60)
print("✓ CRM Data Lakehouse is ready!")
print("  Open Jupyter at http://localhost:8888 to explore the data")
print("=" * 60)

spark.stop()
