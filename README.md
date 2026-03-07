# Real-Time E-Commerce Sales Analytics Pipeline

An end-to-end data engineering pipeline that processes simulated e-commerce sales data using **AWS Lambda + API Gateway** as a data source and **Databricks Community Edition** for ETL processing through a **Medallion Architecture** (Bronze → Silver → Gold) on **Delta Lake**.

## Architecture

```
┌─────────────────────┐       HTTPS GET         ┌──────────────────────────────┐
│   AWS Lambda        │◄────────────────────────►│  API Gateway                 │
│   (Faker data gen)  │   /transactions?count=N  │  (HTTP API)                  │
└─────────────────────┘                          └──────────────┬───────────────┘
                                                                │
                                                   requests.get()
                                                                │
                                                 ┌──────────────▼───────────────┐
                                                 │  Databricks Community Edition │
                                                 │                              │
                                                 │  ┌──────────────────────┐    │
                                                 │  │  Bronze (raw JSON)   │    │
                                                 │  └──────────┬───────────┘    │
                                                 │             │                │
                                                 │  ┌──────────▼───────────┐    │
                                                 │  │  Silver (cleaned,    │    │
                                                 │  │  deduped, PII masked)│    │
                                                 │  └──────────┬───────────┘    │
                                                 │             │                │
                                                 │  ┌──────────▼───────────┐    │
                                                 │  │  Gold (aggregated    │    │
                                                 │  │  analytics tables)   │    │
                                                 │  └──────────┬───────────┘    │
                                                 │             │                │
                                                 │  ┌──────────▼───────────┐    │
                                                 │  │  SQL Dashboard       │    │
                                                 │  └──────────────────────┘    │
                                                 └──────────────────────────────┘
```

## Tech Stack

| Component        | Technology                        |
|------------------|-----------------------------------|
| Data Source       | AWS Lambda + API Gateway (Faker) |
| IaC              | Terraform                        |
| Compute          | Databricks Community Edition     |
| Processing       | PySpark, Spark SQL               |
| Storage          | Delta Lake (DBFS)                |
| Dashboard        | Databricks SQL Notebooks         |
| Version Control  | Git + GitHub                     |

## Project Structure

```
Ecom-Pipeline/
├── terraform/           # AWS infrastructure (Lambda, API Gateway, IAM)
│   ├── main.tf
│   ├── variables.tf
│   ├── lambda.tf
│   ├── api_gateway.tf
│   ├── iam.tf
│   └── outputs.tf
├── lambda/              # Lambda function code
│   ├── handler.py       # Faker-based data generator
│   ├── requirements.txt
│   └── build.sh         # Package Lambda + layer zips
├── notebooks/           # Databricks notebook exports (.py)
├── docs/                # Architecture diagrams, blog notes
├── .gitignore
└── README.md
```

## Quick Start

### 1. Deploy AWS Infrastructure

```bash
# Build Lambda artifacts
cd lambda && bash build.sh && cd ..

# Deploy with Terraform
cd terraform
terraform init
terraform plan
terraform apply
```

Copy the `api_endpoint` output — you'll use it in Databricks notebooks.

### 2. Test the API

```bash
curl "https://<your-api-endpoint>/transactions?count=5" | python -m json.tool
```

### 3. Set Up Databricks Community Edition

1. Sign up at [community.cloud.databricks.com](https://community.cloud.databricks.com)
2. Create a cluster
3. Import notebooks from the `notebooks/` directory
4. Set the API endpoint URL in the Bronze notebook configuration cell

## Data Quality Edge Cases

The Lambda data generator intentionally produces:
- **~5% malformed timestamps** (e.g., `"not-a-date"`, `"2026/13/45"`)
- **~3% missing fields** (`quantity` or `price` randomly removed)
- **~2% duplicate order IDs** (simulates retry/double-submit scenarios)
- **PII data** (customer names, emails) — anonymized in the Silver layer

## Pipeline Stages

| Layer   | Purpose                                     | Key Operations                                    |
|---------|---------------------------------------------|---------------------------------------------------|
| Bronze  | Raw ingestion — preserve source data as-is  | API call, append to Delta, add metadata columns   |
| Silver  | Cleaned, validated, business-ready data     | Dedupe, type casting, PII masking, quarantine bad |
| Gold    | Aggregated analytics for dashboards         | Group by region/product/date, revenue metrics     |

## Status

- [x] Day 1: Infrastructure & Setup
- [ ] Day 2: Data Generation & Bronze Layer
- [ ] Day 3: Silver Layer (Cleaning & Transformation)
- [ ] Day 4: Gold Layer & Dashboard
- [ ] Day 5: Hardening & Documentation

## License

MIT
