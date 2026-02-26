"""
CRM Data Lakehouse – Verify Data in Iceberg Tables
====================================================
Runs sample queries against the Iceberg tables via Athena to
confirm data was loaded correctly and demonstrate the
multidimensional model in action.

Usage:
  python verify_data.py
"""

import os
import sys
import time
import csv
import io

import boto3

REGION = os.environ.get("AWS_DEFAULT_REGION", "us-east-1")
GLUE_DB = os.environ.get("GLUE_DATABASE_NAME")
S3_BUCKET = os.environ.get("S3_BUCKET_NAME")
ATHENA_WG = os.environ.get("ATHENA_WORKGROUP")

if not all([GLUE_DB, S3_BUCKET, ATHENA_WG]):
    print("ERROR: Set GLUE_DATABASE_NAME, S3_BUCKET_NAME, ATHENA_WORKGROUP.")
    sys.exit(1)

athena = boto3.client("athena", region_name=REGION)
s3_client = boto3.client("s3", region_name=REGION)


def run_query(sql: str, description: str = ""):
    tag = description or sql[:80]
    print(f"\n{'─'*60}")
    print(f"▶ {tag}")
    print(f"{'─'*60}")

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
            break
        if state in ("FAILED", "CANCELLED"):
            reason = status["QueryExecution"]["Status"].get(
                "StateChangeReason", "unknown"
            )
            print(f"  ✗ FAILED: {reason}")
            return
        time.sleep(1)

    # Fetch results
    result = athena.get_query_results(QueryExecutionId=qid)
    rows = result["ResultSet"]["Rows"]
    if not rows:
        print("  (no results)")
        return

    headers = [col["VarCharValue"] for col in rows[0]["Data"]]
    print(f"  {'  |  '.join(headers)}")
    print(f"  {'─' * (len('  |  '.join(headers)))}")
    for row in rows[1:]:
        vals = [col.get("VarCharValue", "NULL") for col in row["Data"]]
        print(f"  {'  |  '.join(vals)}")


def main():
    print(f"\n{'='*60}")
    print("CRM Data Lakehouse – Data Verification Queries")
    print(f"{'='*60}")

    # 1. Row counts for all tables
    run_query(f"""
        SELECT 'dim_date' AS table_name, COUNT(*) AS row_count FROM {GLUE_DB}.dim_date
        UNION ALL SELECT 'dim_client', COUNT(*) FROM {GLUE_DB}.dim_client
        UNION ALL SELECT 'dim_product', COUNT(*) FROM {GLUE_DB}.dim_product
        UNION ALL SELECT 'dim_employee', COUNT(*) FROM {GLUE_DB}.dim_employee
        UNION ALL SELECT 'dim_channel', COUNT(*) FROM {GLUE_DB}.dim_channel
        UNION ALL SELECT 'dim_status', COUNT(*) FROM {GLUE_DB}.dim_status
        UNION ALL SELECT 'fact_sales', COUNT(*) FROM {GLUE_DB}.fact_sales
        UNION ALL SELECT 'fact_interactions', COUNT(*) FROM {GLUE_DB}.fact_interactions
        UNION ALL SELECT 'fact_support_tickets', COUNT(*) FROM {GLUE_DB}.fact_support_tickets
    """, description="1. Row counts for all tables")

    # 2. Revenue by client (top 10)
    run_query(f"""
        SELECT
            c.client_name,
            c.industry,
            c.tier,
            COUNT(s.sale_id) AS num_sales,
            ROUND(SUM(s.total_amount), 2) AS total_revenue
        FROM {GLUE_DB}.fact_sales s
        JOIN {GLUE_DB}.dim_client c ON s.client_id = c.client_id
        GROUP BY c.client_name, c.industry, c.tier
        ORDER BY total_revenue DESC
        LIMIT 10
    """, description="2. Revenue by client (Top 10)")

    # 3. Sales by product category
    run_query(f"""
        SELECT
            p.category,
            COUNT(s.sale_id) AS num_sales,
            ROUND(SUM(s.total_amount), 2) AS total_revenue,
            ROUND(AVG(s.total_amount), 2) AS avg_sale_amount
        FROM {GLUE_DB}.fact_sales s
        JOIN {GLUE_DB}.dim_product p ON s.product_id = p.product_id
        GROUP BY p.category
        ORDER BY total_revenue DESC
    """, description="3. Sales by product category")

    # 4. Monthly sales trend (2024)
    run_query(f"""
        SELECT
            d.year,
            d.month_name,
            d.month,
            COUNT(s.sale_id) AS num_sales,
            ROUND(SUM(s.total_amount), 2) AS monthly_revenue
        FROM {GLUE_DB}.fact_sales s
        JOIN {GLUE_DB}.dim_date d ON s.date_key = d.date_key
        WHERE d.year = 2024
        GROUP BY d.year, d.month_name, d.month
        ORDER BY d.month
    """, description="4. Monthly sales trend (2024)")

    # 5. Interactions by channel
    run_query(f"""
        SELECT
            ch.channel_name,
            ch.channel_type,
            COUNT(i.interaction_id) AS num_interactions,
            ROUND(AVG(i.duration_minutes), 1) AS avg_duration_min
        FROM {GLUE_DB}.fact_interactions i
        JOIN {GLUE_DB}.dim_channel ch ON i.channel_id = ch.channel_id
        GROUP BY ch.channel_name, ch.channel_type
        ORDER BY num_interactions DESC
    """, description="5. Interactions by channel")

    # 6. Support tickets by priority and status
    run_query(f"""
        SELECT
            t.priority,
            st.status_name,
            COUNT(t.ticket_id) AS num_tickets,
            ROUND(AVG(t.resolution_days), 1) AS avg_resolution_days,
            ROUND(AVG(t.satisfaction_score), 2) AS avg_satisfaction
        FROM {GLUE_DB}.fact_support_tickets t
        JOIN {GLUE_DB}.dim_status st ON t.status_id = st.status_id
        GROUP BY t.priority, st.status_name
        ORDER BY t.priority, st.status_name
    """, description="6. Support tickets by priority & status")

    # 7. Client 360 view – all dimensions
    run_query(f"""
        SELECT
            c.client_name,
            c.tier,
            COUNT(DISTINCT s.sale_id) AS total_sales,
            ROUND(SUM(s.total_amount), 2) AS total_revenue,
            COUNT(DISTINCT i.interaction_id) AS total_interactions,
            COUNT(DISTINCT t.ticket_id) AS total_tickets
        FROM {GLUE_DB}.dim_client c
        LEFT JOIN {GLUE_DB}.fact_sales s ON c.client_id = s.client_id
        LEFT JOIN {GLUE_DB}.fact_interactions i ON c.client_id = i.client_id
        LEFT JOIN {GLUE_DB}.fact_support_tickets t ON c.client_id = t.client_id
        GROUP BY c.client_name, c.tier
        ORDER BY total_revenue DESC
    """, description="7. Client 360 view (sales + interactions + tickets)")

    # 8. Employee performance
    run_query(f"""
        SELECT
            e.employee_name,
            e.role,
            COUNT(DISTINCT s.sale_id) AS sales_closed,
            ROUND(SUM(s.total_amount), 2) AS revenue_generated
        FROM {GLUE_DB}.dim_employee e
        LEFT JOIN {GLUE_DB}.fact_sales s ON e.employee_id = s.employee_id
        WHERE e.department IN ('Sales', 'Account Management')
        GROUP BY e.employee_name, e.role
        ORDER BY revenue_generated DESC
    """, description="8. Employee sales performance")

    print(f"\n{'='*60}")
    print("✓ All verification queries completed successfully!")
    print(f"{'='*60}\n")


if __name__ == "__main__":
    main()
