# E-Commerce Sales Analytics Pipeline

An end-to-end data engineering pipeline that generates synthetic e-commerce transactions via **AWS Lambda + API Gateway**, processes them through a full **Medallion Architecture** (Bronze → Silver → Gold) on **Databricks Community Edition + Delta Lake**, models them into a **Star Schema** with a **semantic layer of SQL views**, and renders an interactive **Seaborn dashboard** — all provisioned with **Terraform**.

---

## Architecture

```
┌────────────────────────────────────────────────────────────────────────────┐
│                           AWS  (Terraform-managed)                         │
│                                                                            │
│   ┌─────────────────────┐    GET /transactions?count=N                    │
│   │   API Gateway       │◄────────────────────────────────────────────┐   │
│   │   (HTTP API v2)     │                                             │   │
│   └──────────┬──────────┘                                             │   │
│              │ proxy                                                   │   │
│   ┌──────────▼──────────┐                                             │   │
│   │   Lambda            │   Python 3.12 · Faker · 256 MB · 30 s      │   │
│   │   (data generator)  │   Injects ~5% bad dates, ~3% null fields,  │   │
│   └─────────────────────┘   ~2% duplicate IDs                        │   │
└────────────────────────────────────────────────────────────────────────────┘
                          │ JSON response
                          │ requests.get() with retry
                          ▼
┌────────────────────────────────────────────────────────────────────────────┐
│                   Databricks Community Edition · Delta Lake                │
│                                                                            │
│   ┌─────────────────────────────────────────────────────────────────┐     │
│   │  BRONZE  bronze_transactions                                    │     │
│   │  Raw JSON → Spark DataFrame → add _ingested_at / _batch_id      │     │
│   │  append-only Delta table                                         │     │
│   └──────────────────────────────┬──────────────────────────────────┘     │
│                                  │                                         │
│   ┌──────────────────────────────▼──────────────────────────────────┐     │
│   │  SILVER  silver_transactions · silver_quarantine                │     │
│   │  Timestamp validate ▸ null-fill quantity ▸ SHA-256 email ▸      │     │
│   │  mask name ▸ Window dedup ▸ quarantine bad records              │     │
│   └──────────────────────────────┬──────────────────────────────────┘     │
│                                  │                                         │
│   ┌──────────────────────────────▼──────────────────────────────────┐     │
│   │  GOLD  Star Schema                                              │     │
│   │                                                                  │     │
│   │   dim_date ───┐                                                 │     │
│   │   dim_customer┼──── fact_orders  (revenue pre-computed)         │     │
│   │   dim_product ┼────                                             │     │
│   │   dim_region ─┘                                                 │     │
│   │                                                                  │     │
│   │  + Referential integrity checks                                  │     │
│   └──────────────────────────────┬──────────────────────────────────┘     │
│                                  │                                         │
│   ┌──────────────────────────────▼──────────────────────────────────┐     │
│   │  SEMANTIC LAYER  (6 × CREATE OR REPLACE VIEW)                   │     │
│   │  vw_kpi_sales_by_region · vw_kpi_sales_by_product               │     │
│   │  vw_kpi_sales_by_category · vw_kpi_daily_revenue                │     │
│   │  vw_kpi_order_status · vw_kpi_summary                           │     │
│   └──────────────────────────────┬──────────────────────────────────┘     │
│                                  │                                         │
│   ┌──────────────────────────────▼──────────────────────────────────┐     │
│   │  DASHBOARD  (Seaborn · 8 charts)                                │     │
│   │  KPI card · revenue bars · donuts · trend + rolling avg         │     │
│   │  status breakdown · weekday vs weekend · top-10 products        │     │
│   └─────────────────────────────────────────────────────────────────┘     │
└────────────────────────────────────────────────────────────────────────────┘
```

---

## Tech Stack

| Component | Technology |
|---|---|
| Data generator | AWS Lambda (Python 3.12, Faker) |
| API layer | AWS API Gateway HTTP API v2 |
| Infrastructure as Code | Terraform 1.14+ |
| Compute | Databricks Community Edition |
| Processing | PySpark 3.x, Spark SQL |
| Storage | Delta Lake — managed tables (Hive metastore) |
| Dimensional model | Star Schema — 4 dims + 1 fact, SCD Type 1 |
| Semantic layer | 6 × SQL `CREATE OR REPLACE VIEW` |
| Dashboard | Seaborn + Matplotlib — 8 charts |
| Version control | Git |

---

## Project Structure

```
Ecom-Pipeline/
├── terraform/                  # AWS infrastructure
│   ├── main.tf                 # Provider, backend, default tags
│   ├── variables.tf            # Input variables (project_name, region, …)
│   ├── lambda.tf               # Lambda function + layer resource
│   ├── api_gateway.tf          # HTTP API v2, route, stage, CORS
│   ├── iam.tf                  # Execution role + CloudWatch log policy
│   └── outputs.tf              # api_endpoint, lambda_function_name
│
├── lambda/
│   ├── handler.py              # Faker-based data generator (161 lines)
│   ├── requirements.txt        # faker==24.*
│   └── build.sh                # Builds function.zip + faker_layer.zip
│
├── notebooks/                  # Import into Databricks — run in order
│   ├── 00_test_connection.ipynb
│   ├── 01_bronze_ingestion.py  # Raw API → Delta (append)
│   ├── 02_silver_transformation.py  # Clean, dedup, PII mask, quarantine
│   ├── 03_gold_aggregation.py  # Star Schema (dim_* + fact_orders)
│   ├── 04_semantic_layer.py    # 6 × vw_kpi_* SQL views
│   └── 05_dashboard.py         # Seaborn dashboard (8 charts)
│
├── tests/
│   ├── test_lambda_handler.py  # pytest unit tests for Lambda handler
│   └── test_data_quality.py    # Databricks notebook — validates pipeline tables
│
├── docs/
│   ├── implementation_log.md   # Full day-by-day technical build log
│   └── blog_outline.md         # Blog post outline with section-by-section notes
│
├── .gitignore
└── README.md
```

---

## Quick Start

### Prerequisites

- AWS account with programmatic access (see IAM setup below)
- Terraform ≥ 1.14 installed
- Python ≥ 3.12 (for local Lambda testing)
- [Databricks Community Edition](https://community.cloud.databricks.com) account

### Step 1 — Deploy AWS Infrastructure

```bash
# 1. Build the Lambda deployment package and Faker layer
cd lambda
bash build.sh
cd ..

# 2. Deploy all AWS resources (Lambda + API Gateway + IAM + CloudWatch)
cd terraform
terraform init
terraform plan     # review before applying
terraform apply
```

Note the `api_endpoint` value in the Terraform output — you'll paste it into the Bronze notebook.

### Step 2 — Smoke-test the API

```bash
# Replace <your-endpoint> with the Terraform output value
curl "https://<your-endpoint>/transactions?count=5" | python -m json.tool
```

Expected response structure:
```json
{
  "record_count": 5,
  "generated_at": "2026-03-22T10:00:00",
  "transactions": [ { "order_id": "...", "product": "...", ... } ]
}
```

### Step 3 — Run the Databricks Pipeline

1. Sign in to [community.cloud.databricks.com](https://community.cloud.databricks.com)
2. Create a **Single-node cluster** (any DBR 13+ runtime)
3. Import notebooks: **Workspace → ⋮ → Import → File** — import each `.py` file from `notebooks/`
4. Open `01_bronze_ingestion.py` and update `API_ENDPOINT` with your Terraform output URL
5. Run notebooks **in order** on the same cluster (the tables created by each step are read by the next):

   | Step | Notebook | Creates |
   |---|---|---|
   | 1 | `01_bronze_ingestion` | `bronze_transactions` |
   | 2 | `02_silver_transformation` | `silver_transactions`, `silver_quarantine` |
   | 3 | `03_gold_aggregation` | `dim_date`, `dim_customer`, `dim_product`, `dim_region`, `fact_orders` |
   | 4 | `04_semantic_layer` | 6 × `vw_kpi_*` views |
   | 5 | `05_dashboard` | 8 Seaborn charts (rendered inline) |

---

## Data Quality Edge Cases

The Lambda data generator intentionally produces dirty data so the pipeline has realistic quality challenges to handle:

| Edge case | Rate | How pipeline handles it |
|---|---|---|
| Malformed timestamps (`"not-a-date"`, `""`) | ~5% | Silver: `to_timestamp()` → null → quarantine table |
| Missing `price` field | ~1.5% | Silver: cannot impute → quarantine table |
| Missing `quantity` field | ~1.5% | Silver: default to `1` (documented assumption) |
| Duplicate `order_id` | ~2% | Silver: Window dedup — keep latest by `_ingested_at` |
| PII (`customer_name`, `email`) | 100% | Silver: SHA-256 hash email, mask name to initials |

---

## Dimensional Model (Star Schema)

```
             dim_date
             (date_key INT PK)
                  │
dim_customer ─── fact_orders ─── dim_product
(customer_id)    (revenue,        (product_key INT SK)
                  quantity,
                  price)
                  │
             dim_region
             (region_key INT SK)
```

**Dimension strategy:**
- `dim_date` — derived calendar attributes (year, quarter, month, day, `is_weekend`)
- `dim_customer` — SCD Type 1 (always stores the latest masked record)
- `dim_product` — surrogate key via `ROW_NUMBER()`, category as flat attribute (Star not Snowflake)
- `dim_region` — surrogate key via `ROW_NUMBER()`

---

## Semantic Layer Views

| View | Business Question |
|---|---|
| `vw_kpi_sales_by_region` | Which regions drive the most revenue? |
| `vw_kpi_sales_by_product` | Which products sell the best? |
| `vw_kpi_sales_by_category` | Which categories contribute most revenue? |
| `vw_kpi_daily_revenue` | How does revenue trend day-by-day? (+ 7-day rolling avg) |
| `vw_kpi_order_status` | What is the return/pending/completed rate? |
| `vw_kpi_summary` | Headline KPIs (total revenue, orders, customers, AOV) |

---

## IAM Setup (Least Privilege)

Create an IAM user (`ecommerce-pipeline-dev`) with the following managed policies:
- `AWSLambda_FullAccess`
- `AmazonAPIGatewayAdministrator`
- `CloudWatchLogsFullAccess`

Plus a custom inline policy to allow `iam:PassRole` scoped to the project role only:

```json
{
  "Version": "2012-10-17",
  "Statement": [{
    "Effect": "Allow",
    "Action": "iam:PassRole",
    "Resource": "arn:aws:iam::*:role/ecommerce-pipeline-*"
  }]
}
```

---

## Running Tests

```bash
# Unit tests for the Lambda handler (no AWS credentials required)
cd tests
pip install pytest faker
pytest test_lambda_handler.py -v

# Data quality tests — import test_data_quality.py into Databricks and run after the pipeline
```

---

## Pipeline Build Log

Day-by-day notes are in [docs/implementation_log.md](docs/implementation_log.md).
Blog post outline is in [docs/blog_outline.md](docs/blog_outline.md).

---

## Status

- [x] Day 1: AWS infrastructure — Lambda, API Gateway, IAM, Terraform deploy
- [x] Day 2: Bronze layer — raw ingestion, managed Delta tables, metadata columns
- [x] Day 3: Silver layer — validation, dedup, PII masking, quarantine pattern
- [x] Day 4: Gold layer — Star Schema + semantic layer + Seaborn dashboard
- [x] Day 5: Hardening — retry logic, data quality tests, documentation

---

## License

MIT
