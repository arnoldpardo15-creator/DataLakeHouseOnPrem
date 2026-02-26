"""
CRM Data Lakehouse – Mock Data Generator
=========================================
Generates realistic CRM data for 10 clients following a star-schema
multidimensional model with the following tables:

Dimension tables:
  - dim_client        (10 clients)
  - dim_product       (15 products/services)
  - dim_employee      (8 sales reps / support agents)
  - dim_date          (2 years of dates)
  - dim_channel       (communication / sales channels)
  - dim_status        (lifecycle statuses)

Fact tables:
  - fact_sales        (sales transactions)
  - fact_interactions (customer interactions: calls, emails, meetings)
  - fact_support_tickets (support / service tickets)

Output: Parquet files in ../data/
"""

import os
import random
import uuid
from datetime import date, datetime, timedelta
from pathlib import Path

import pandas as pd
from faker import Faker

fake = Faker()
Faker.seed(42)
random.seed(42)

OUTPUT_DIR = Path(__file__).resolve().parent.parent / "data"
OUTPUT_DIR.mkdir(parents=True, exist_ok=True)

# ---------------------------------------------------------------
# Dimension: dim_date  (2024-01-01 → 2025-12-31)
# ---------------------------------------------------------------
def gen_dim_date() -> pd.DataFrame:
    start = date(2024, 1, 1)
    end = date(2025, 12, 31)
    dates = pd.date_range(start, end, freq="D")
    rows = []
    for d in dates:
        rows.append({
            "date_key": int(d.strftime("%Y%m%d")),
            "full_date": d.date(),
            "year": d.year,
            "quarter": f"Q{d.quarter}",
            "month": d.month,
            "month_name": d.strftime("%B"),
            "week_of_year": d.isocalendar()[1],
            "day_of_week": d.dayofweek,
            "day_name": d.strftime("%A"),
            "is_weekend": d.dayofweek >= 5,
        })
    return pd.DataFrame(rows)


# ---------------------------------------------------------------
# Dimension: dim_client  (10 clients)
# ---------------------------------------------------------------
INDUSTRIES = [
    "Technology", "Healthcare", "Finance", "Retail", "Manufacturing",
    "Education", "Real Estate", "Logistics", "Energy", "Media",
]
TIERS = ["Bronze", "Silver", "Gold", "Platinum"]
SEGMENTS = ["SMB", "Mid-Market", "Enterprise"]

def gen_dim_client() -> pd.DataFrame:
    rows = []
    for i in range(10):
        rows.append({
            "client_id": i + 1,
            "client_name": fake.company(),
            "industry": INDUSTRIES[i],
            "segment": random.choice(SEGMENTS),
            "tier": random.choice(TIERS),
            "country": fake.country(),
            "city": fake.city(),
            "email": fake.company_email(),
            "phone": fake.phone_number(),
            "created_date": fake.date_between(
                start_date=date(2023, 1, 1), end_date=date(2024, 3, 31)
            ),
            "is_active": random.choices([True, False], weights=[85, 15])[0],
        })
    return pd.DataFrame(rows)


# ---------------------------------------------------------------
# Dimension: dim_product  (15 CRM-related products / services)
# ---------------------------------------------------------------
PRODUCTS = [
    ("CRM Basic License", "Software", 49.99),
    ("CRM Professional License", "Software", 149.99),
    ("CRM Enterprise License", "Software", 499.99),
    ("Email Marketing Add-on", "Add-on", 29.99),
    ("Analytics Dashboard", "Add-on", 79.99),
    ("API Access Package", "Add-on", 99.99),
    ("Data Migration Service", "Service", 2500.00),
    ("Custom Integration", "Service", 5000.00),
    ("Onboarding Training", "Service", 1500.00),
    ("Premium Support Plan", "Support", 199.99),
    ("24/7 Phone Support", "Support", 299.99),
    ("Dedicated Account Manager", "Support", 999.99),
    ("Data Storage Upgrade (100GB)", "Infrastructure", 49.99),
    ("Data Storage Upgrade (1TB)", "Infrastructure", 199.99),
    ("Custom Reporting Module", "Add-on", 149.99),
]

def gen_dim_product() -> pd.DataFrame:
    rows = []
    for i, (name, category, price) in enumerate(PRODUCTS, start=1):
        rows.append({
            "product_id": i,
            "product_name": name,
            "category": category,
            "unit_price": price,
            "is_recurring": category in ("Software", "Add-on", "Support"),
        })
    return pd.DataFrame(rows)


# ---------------------------------------------------------------
# Dimension: dim_employee  (8 sales reps / agents)
# ---------------------------------------------------------------
ROLES = ["Sales Rep", "Sales Rep", "Sales Rep", "Sales Manager",
         "Support Agent", "Support Agent", "Support Lead", "Account Manager"]

def gen_dim_employee() -> pd.DataFrame:
    rows = []
    for i in range(8):
        rows.append({
            "employee_id": i + 1,
            "employee_name": fake.name(),
            "role": ROLES[i],
            "department": "Sales" if "Sales" in ROLES[i] else (
                "Support" if "Support" in ROLES[i] else "Account Management"
            ),
            "hire_date": fake.date_between(
                start_date=date(2020, 1, 1), end_date=date(2023, 12, 31)
            ),
            "is_active": True,
        })
    return pd.DataFrame(rows)


# ---------------------------------------------------------------
# Dimension: dim_channel
# ---------------------------------------------------------------
CHANNELS = [
    (1, "Email", "Digital"),
    (2, "Phone", "Traditional"),
    (3, "Web Chat", "Digital"),
    (4, "In-Person Meeting", "Traditional"),
    (5, "Video Call", "Digital"),
    (6, "Social Media", "Digital"),
    (7, "Partner Referral", "Indirect"),
]

def gen_dim_channel() -> pd.DataFrame:
    return pd.DataFrame(
        [{"channel_id": c[0], "channel_name": c[1], "channel_type": c[2]}
         for c in CHANNELS]
    )


# ---------------------------------------------------------------
# Dimension: dim_status
# ---------------------------------------------------------------
STATUSES = [
    (1, "New", "Lead", 1),
    (2, "Contacted", "Lead", 2),
    (3, "Qualified", "Lead", 3),
    (4, "Proposal Sent", "Opportunity", 4),
    (5, "Negotiation", "Opportunity", 5),
    (6, "Closed Won", "Opportunity", 6),
    (7, "Closed Lost", "Opportunity", 7),
    (8, "Open", "Ticket", 1),
    (9, "In Progress", "Ticket", 2),
    (10, "Resolved", "Ticket", 3),
    (11, "Closed", "Ticket", 4),
    (12, "Escalated", "Ticket", 5),
]

def gen_dim_status() -> pd.DataFrame:
    return pd.DataFrame(
        [{"status_id": s[0], "status_name": s[1],
          "status_category": s[2], "sort_order": s[3]}
         for s in STATUSES]
    )


# ---------------------------------------------------------------
# Fact: fact_sales  (~200 transactions)
# ---------------------------------------------------------------
def gen_fact_sales(dim_date: pd.DataFrame, dim_client: pd.DataFrame,
                   dim_product: pd.DataFrame, dim_employee: pd.DataFrame,
                   dim_channel: pd.DataFrame) -> pd.DataFrame:
    date_keys = dim_date["date_key"].tolist()
    client_ids = dim_client["client_id"].tolist()
    product_ids = dim_product["product_id"].tolist()
    product_prices = dict(zip(dim_product["product_id"], dim_product["unit_price"]))
    employee_ids = [e for e in dim_employee["employee_id"].tolist()
                    if dim_employee.loc[dim_employee["employee_id"] == e, "department"].values[0]
                    in ("Sales", "Account Management")]
    channel_ids = dim_channel["channel_id"].tolist()
    sales_statuses = [4, 5, 6, 7]  # Proposal Sent, Negotiation, Closed Won, Closed Lost

    rows = []
    for _ in range(200):
        product_id = random.choice(product_ids)
        quantity = random.randint(1, 10)
        unit_price = product_prices[product_id]
        discount_pct = random.choice([0, 0, 0, 5, 10, 15, 20])
        total = round(quantity * unit_price * (1 - discount_pct / 100), 2)
        rows.append({
            "sale_id": str(uuid.uuid4()),
            "date_key": random.choice(date_keys),
            "client_id": random.choice(client_ids),
            "product_id": product_id,
            "employee_id": random.choice(employee_ids),
            "channel_id": random.choice(channel_ids),
            "status_id": random.choice(sales_statuses),
            "quantity": quantity,
            "unit_price": unit_price,
            "discount_percent": discount_pct,
            "total_amount": total,
        })
    return pd.DataFrame(rows)


# ---------------------------------------------------------------
# Fact: fact_interactions  (~350 interactions)
# ---------------------------------------------------------------
INTERACTION_TYPES = ["Call", "Email", "Meeting", "Demo", "Follow-up"]

def gen_fact_interactions(dim_date: pd.DataFrame, dim_client: pd.DataFrame,
                          dim_employee: pd.DataFrame,
                          dim_channel: pd.DataFrame) -> pd.DataFrame:
    date_keys = dim_date["date_key"].tolist()
    client_ids = dim_client["client_id"].tolist()
    employee_ids = dim_employee["employee_id"].tolist()
    channel_ids = dim_channel["channel_id"].tolist()
    lead_statuses = [1, 2, 3]  # New, Contacted, Qualified

    rows = []
    for _ in range(350):
        duration = random.randint(5, 120) if random.random() > 0.3 else None
        rows.append({
            "interaction_id": str(uuid.uuid4()),
            "date_key": random.choice(date_keys),
            "client_id": random.choice(client_ids),
            "employee_id": random.choice(employee_ids),
            "channel_id": random.choice(channel_ids),
            "status_id": random.choice(lead_statuses),
            "interaction_type": random.choice(INTERACTION_TYPES),
            "duration_minutes": duration,
            "notes": fake.sentence(nb_words=10),
        })
    return pd.DataFrame(rows)


# ---------------------------------------------------------------
# Fact: fact_support_tickets  (~120 tickets)
# ---------------------------------------------------------------
PRIORITIES = ["Low", "Medium", "High", "Critical"]
TICKET_CATEGORIES = ["Bug Report", "Feature Request", "Account Issue",
                     "Billing", "Performance", "Data Import"]

def gen_fact_support_tickets(dim_date: pd.DataFrame, dim_client: pd.DataFrame,
                              dim_employee: pd.DataFrame) -> pd.DataFrame:
    date_keys = dim_date["date_key"].tolist()
    client_ids = dim_client["client_id"].tolist()
    support_employees = [e for e in dim_employee["employee_id"].tolist()
                         if dim_employee.loc[dim_employee["employee_id"] == e,
                                             "department"].values[0] == "Support"]
    ticket_statuses = [8, 9, 10, 11, 12]  # Open → Escalated

    rows = []
    for _ in range(120):
        created_key = random.choice(date_keys)
        resolution_days = random.randint(0, 14) if random.random() > 0.2 else None
        rows.append({
            "ticket_id": str(uuid.uuid4()),
            "date_key_created": created_key,
            "date_key_resolved": (
                int((datetime.strptime(str(created_key), "%Y%m%d")
                     + timedelta(days=resolution_days)).strftime("%Y%m%d"))
                if resolution_days is not None else None
            ),
            "client_id": random.choice(client_ids),
            "employee_id": random.choice(support_employees),
            "status_id": random.choice(ticket_statuses),
            "priority": random.choice(PRIORITIES),
            "category": random.choice(TICKET_CATEGORIES),
            "resolution_days": resolution_days,
            "satisfaction_score": (
                random.randint(1, 5) if resolution_days is not None else None
            ),
        })
    return pd.DataFrame(rows)


# ---------------------------------------------------------------
# Main – generate all tables and write Parquet files
# ---------------------------------------------------------------
def main():
    print("Generating dimension tables...")
    dim_date = gen_dim_date()
    dim_client = gen_dim_client()
    dim_product = gen_dim_product()
    dim_employee = gen_dim_employee()
    dim_channel = gen_dim_channel()
    dim_status = gen_dim_status()

    print("Generating fact tables...")
    fact_sales = gen_fact_sales(dim_date, dim_client, dim_product,
                                dim_employee, dim_channel)
    fact_interactions = gen_fact_interactions(dim_date, dim_client,
                                              dim_employee, dim_channel)
    fact_support_tickets = gen_fact_support_tickets(dim_date, dim_client,
                                                    dim_employee)

    tables = {
        "dim_date": dim_date,
        "dim_client": dim_client,
        "dim_product": dim_product,
        "dim_employee": dim_employee,
        "dim_channel": dim_channel,
        "dim_status": dim_status,
        "fact_sales": fact_sales,
        "fact_interactions": fact_interactions,
        "fact_support_tickets": fact_support_tickets,
    }

    for name, df in tables.items():
        path = OUTPUT_DIR / f"{name}.parquet"
        df.to_parquet(path, index=False, engine="pyarrow")
        print(f"  {name:25s} → {len(df):>5} rows  ({path})")

    print("\nDone! All Parquet files written to", OUTPUT_DIR)


if __name__ == "__main__":
    main()
