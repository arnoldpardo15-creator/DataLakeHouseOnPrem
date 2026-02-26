# CRM Data Lakehouse – Apache Iceberg

A CRM data lakehouse built on **Apache Iceberg** with a star-schema multidimensional model. Supports both **local deployment** (Docker Compose) and **AWS deployment** (Terraform).

## Architecture – Local (Docker Compose)

```
┌──────────────────────────────────────────────────────────────┐
│                   Docker Compose Stack                        │
│                                                              │
│  ┌───────────┐    ┌──────────────┐    ┌─────────────────┐   │
│  │  Spark 3.5│───▶│  Iceberg     │───▶│   MinIO (S3)    │   │
│  │  + Jupyter│    │  REST Catalog│    │  (Object Store)  │   │
│  │  (Query)  │    │  (Metadata)  │    │   Port 9000     │   │
│  └───────────┘    └──────────────┘    └─────────────────┘   │
│    Port 8888        Port 8181           Console: 9001       │
│                                                              │
│  ┌──────────────────────────────────────────────────────┐   │
│  │              Apache Iceberg Tables (Parquet)          │   │
│  │   dim_client | dim_product | dim_employee | dim_date  │   │
│  │   dim_channel | dim_status                            │   │
│  │   fact_sales | fact_interactions | fact_support_tickets│   │
│  └──────────────────────────────────────────────────────┘   │
└──────────────────────────────────────────────────────────────┘
```

### Component Mapping: Local vs AWS

| Component | Local (Docker) | AWS |
|-----------|---------------|-----|
| Object Storage | MinIO | Amazon S3 |
| Metadata Catalog | Iceberg REST Catalog | AWS Glue Data Catalog |
| Query Engine | Apache Spark 3.5 | Amazon Athena v3 |
| Interactive UI | Jupyter Notebook | Athena Console |
| Infrastructure | Docker Compose | Terraform |

## Star Schema – Multidimensional Model

```
                    ┌──────────────┐
                    │  dim_date    │
                    └──────┬───────┘
                           │
┌──────────────┐    ┌──────┴───────┐    ┌──────────────┐
│ dim_product  │────│  fact_sales  │────│ dim_employee  │
└──────────────┘    └──────┬───────┘    └──────────────┘
                           │
┌──────────────┐    ┌──────┴───────┐    ┌──────────────┐
│ dim_channel  │────│   fact_      │────│  dim_status   │
└──────────────┘    │ interactions │    └──────────────┘
                    └──────┬───────┘
                           │
                    ┌──────┴───────┐
                    │  dim_client  │
                    └──────┬───────┘
                           │
                    ┌──────┴───────┐
                    │   fact_      │
                    │  support_    │
                    │  tickets     │
                    └──────────────┘
```

### Dimension Tables
| Table | Description | Rows |
|-------|-------------|------|
| `dim_date` | Calendar dimension (2024-2025) | 731 |
| `dim_client` | 10 CRM clients with industry, segment, tier | 10 |
| `dim_product` | 15 CRM products & services | 15 |
| `dim_employee` | 8 sales reps & support agents | 8 |
| `dim_channel` | 7 communication channels | 7 |
| `dim_status` | 12 lifecycle statuses (leads, opportunities, tickets) | 12 |

### Fact Tables
| Table | Description | Rows |
|-------|-------------|------|
| `fact_sales` | Sales transactions (partitioned by date_key) | ~200 |
| `fact_interactions` | Customer interactions (partitioned by date_key) | ~350 |
| `fact_support_tickets` | Support tickets (partitioned by date_key_created) | ~120 |

## Project Structure

```
crm-datalakehouse/
├── docker-compose.yml                 # Local stack (MinIO, REST Catalog, Spark, Jupyter)
├── local_deploy.sh                    # One-click local deployment
├── deploy.sh                          # One-click AWS deployment
├── notebooks/
│   └── CRM_Analytics.ipynb            # Jupyter notebook with 12 analytical queries
├── scripts/
│   ├── generate_mock_data.py          # Generate realistic CRM mock data (10 clients)
│   ├── local_create_and_load.py       # PySpark: create Iceberg tables + load data (local)
│   ├── create_iceberg_tables.py       # Create Iceberg tables via Athena DDL (AWS)
│   ├── load_data.py                   # Load data into Iceberg via Athena (AWS)
│   └── verify_data.py                 # Run analytical queries to verify (AWS)
├── terraform/                         # AWS infrastructure (optional)
│   ├── main.tf                        # S3, Glue, Athena, IAM resources
│   ├── variables.tf                   # Configurable parameters
│   └── outputs.tf                     # Resource identifiers
├── data/                              # Generated Parquet files (gitignored)
└── README.md
```

## Quick Start – Local Deployment

### Prerequisites

- [Docker](https://docs.docker.com/get-docker/) and [Docker Compose](https://docs.docker.com/compose/install/)
- Python 3.9+ (for mock data generation only)

### One-Click Deploy

```bash
chmod +x local_deploy.sh
./local_deploy.sh
```

This will:
1. Generate mock CRM data for 10 clients (Parquet files)
2. Start Docker Compose stack (MinIO, Iceberg REST Catalog, Spark + Jupyter)
3. Create 9 Iceberg tables (6 dimensions + 3 facts)
4. Load all mock data into the Iceberg tables
5. Print access URLs for all services

### Access Points

| Service | URL | Credentials |
|---------|-----|-------------|
| Jupyter Notebook | http://localhost:8888 | - |
| Spark Master UI | http://localhost:8080 | - |
| MinIO Console | http://localhost:9001 | admin / password |
| MinIO S3 API | http://localhost:9000 | admin / password |
| REST Catalog | http://localhost:8181 | - |

### Manual Step-by-Step

```bash
# 1. Generate mock data
pip install pandas pyarrow faker
python scripts/generate_mock_data.py

# 2. Start the stack
docker compose up -d

# 3. Wait for services, then create tables and load data
docker exec spark-iceberg spark-submit /home/iceberg/scripts/local_create_and_load.py

# 4. Open Jupyter at http://localhost:8888 and run CRM_Analytics notebook
```

### Interactive Spark SQL

```bash
# Open a Spark SQL shell
docker exec -it spark-iceberg spark-sql

# Then run:
USE demo.crm;
SHOW TABLES;
SELECT * FROM dim_client;
```

## Sample Queries

```sql
-- Revenue by client
SELECT c.client_name, c.tier, SUM(s.total_amount) AS revenue
FROM demo.crm.fact_sales s
JOIN demo.crm.dim_client c ON s.client_id = c.client_id
GROUP BY c.client_name, c.tier
ORDER BY revenue DESC;

-- Monthly trend
SELECT d.month_name, COUNT(*) AS sales, SUM(s.total_amount) AS revenue
FROM demo.crm.fact_sales s
JOIN demo.crm.dim_date d ON s.date_key = d.date_key
WHERE d.year = 2024
GROUP BY d.month_name, d.month
ORDER BY d.month;

-- Client 360 view
SELECT c.client_name,
       COUNT(DISTINCT s.sale_id) AS sales,
       COUNT(DISTINCT i.interaction_id) AS interactions,
       COUNT(DISTINCT t.ticket_id) AS tickets
FROM demo.crm.dim_client c
LEFT JOIN demo.crm.fact_sales s ON c.client_id = s.client_id
LEFT JOIN demo.crm.fact_interactions i ON c.client_id = i.client_id
LEFT JOIN demo.crm.fact_support_tickets t ON c.client_id = t.client_id
GROUP BY c.client_name;

-- Iceberg time travel (snapshots)
SELECT * FROM demo.crm.fact_sales.snapshots;
SELECT * FROM demo.crm.fact_sales.history;
```

## AWS Deployment (Optional)

For deploying to AWS with S3, Glue, and Athena:

```bash
# 1. Configure AWS credentials
export AWS_ACCESS_KEY_ID="your-key"
export AWS_SECRET_ACCESS_KEY="your-secret"
export AWS_DEFAULT_REGION="us-east-1"

# 2. Deploy everything
chmod +x deploy.sh
./deploy.sh
```

See `terraform/` directory for infrastructure details.

## Teardown

```bash
# Local
docker compose down       # Stop services
docker compose down -v    # Stop and remove all data

# AWS
cd terraform && terraform destroy -auto-approve
```

## Technology Stack

- **Table Format**: Apache Iceberg (ACID transactions, schema evolution, time travel)
- **Storage**: MinIO (local) / Amazon S3 (AWS)
- **Catalog**: Iceberg REST Catalog (local) / AWS Glue (AWS)
- **Query Engine**: Apache Spark 3.5 (local) / Amazon Athena v3 (AWS)
- **Interactive**: Jupyter Notebooks
- **IaC**: Docker Compose (local) / Terraform (AWS)
- **Data Generation**: Python (Faker, Pandas, PyArrow)
