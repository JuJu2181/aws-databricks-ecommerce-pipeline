# Implementation Log — E-Commerce Analytics Pipeline

> A day-by-day technical record of every decision, problem, and fix made while building this project.
> Written to serve as both a personal reference and the raw material for the blog post.

---

## Day 1 — AWS Infrastructure with Terraform

### Goal
Deploy the data source: a real HTTP API that returns synthetic e-commerce transactions, built entirely on AWS and provisioned with Terraform.

### What was built

**AWS Lambda (`handler.py`)**
- Runtime: Python 3.12
- Memory: 256 MB, Timeout: 30 sec
- Uses Faker library (packaged as a Lambda Layer so the deployment ZIP stays small)
- Entry point: `GET /transactions?count=N` (default 100, max 5000)
- Generates realistic transaction records with intentional dirty-data edge cases:
  - ~5% malformed timestamps (`"not-a-date"`, `"2026/13/45"`, `""`, Feb 30th)
  - ~3% missing fields (`quantity` or `price` randomly deleted)
  - ~2% duplicate `order_id` (simulates real-world retry/double-submit scenarios)

**Product catalog design decision:**
Rather than random strings, we defined a fixed `PRODUCT_CATALOG` dict mapping 15 product names to 5 categories. This ensures `category` is always a deterministic function of `product` — important for dimensional modelling correctness later (avoids needing a separate category dimension).

**API Gateway HTTP API v2 (not REST API)**
- HTTP API is ~70% cheaper than REST API for simple proxy integrations
- CORS enabled — needed for any future browser-based testing
- Route: `GET /transactions` → Lambda proxy integration
- Auto-deploy stage: `$default`

**IAM Role (least privilege)**
- Lambda execution role with `AWSLambdaBasicExecutionRole` + custom CloudWatch put-logs policy
- Developer IAM user (`ecommerce-pipeline-dev`) with scoped managed policies
- `iam:PassRole` restricted to `arn:aws:iam::*:role/ecommerce-pipeline-*` pattern (key security decision — prevents privilege escalation via PassRole)

**Build process (`build.sh`)**
- `function.zip`: packages `handler.py` only (Faker is in the layer)
- `faker_layer.zip`: packages `faker` and `python-dateutil` into `/python/` directory structure required by Lambda Layers

### Problems encountered

**Problem:** `terraform apply` failed on `iam:PassRole`
**Root cause:** Developer IAM user didn't have permission to pass the Lambda execution role to the Lambda service
**Fix:** Added custom inline policy `ecommerce-pipeline-iam-passrole` scoped to the project role ARN prefix. This is the standard minimal pattern — avoids giving full `iam:*` to a dev user.

### Verification
```bash
curl "https://0qxsqkh6ig.execute-api.us-east-1.amazonaws.com/transactions?count=5" | python -m json.tool
```
Received 5 well-formed transaction records. Tested edge cases by fetching 1000 records and counting malformed timestamps — observed ~4.8% malformed rate (expected ~5%).

---

## Day 2 — Bronze Layer: Raw Ingestion

### Goal
Pull records from the API into Databricks and store them raw in Delta Lake. The Bronze layer is the source-of-truth landing zone — no transformations, ever.

### Key design decisions

**`saveAsTable()` instead of `.save("/dbfs/...")`**
Databricks Community Edition has DBFS root write restrictions (error: `SQLSTATE 56038: Public DBFS root is disabled`). Switching to managed tables (Hive metastore) fixes this entirely and is actually the recommended approach:
- Table is registered by name — any notebook can `spark.read.table("bronze_transactions")`
- Databricks manages the storage path automatically under `/user/hive/warehouse/`
- Works on all Databricks runtimes without any DBFS configuration

**`mode("append")` semantics**
Bronze is append-only. Every pipeline run adds a new batch of records, all tagged with a unique `_batch_id` (UUID). This creates an immutable audit trail — you can always re-process Silver from the raw Bronze data.

**Metadata columns added at Bronze:**
- `_ingested_at` — `current_timestamp()` at write time (not Lambda's `generated_at`)
- `_source` — literal `"api_gateway"` — useful when more sources are added
- `_batch_id` — a UUID per notebook run — ties all rows from one execution together

**Schema inference vs explicit schema**
Used `spark.createDataFrame(list_of_dicts)` with schema inference at Bronze. Explicit schemas belong in Silver where you're enforcing types. At Bronze, preserving the raw shape (including unexpected columns) is correct.

### Day 2 hardening (Day 5 addition)

Added exponential-backoff retry logic to the API call:
```python
MAX_RETRIES   = 3
RETRY_BACKOFF = 2  # wait = 2^attempt seconds: 2s → 4s → 8s

def fetch_transactions(endpoint, count):
    for attempt in range(1, MAX_RETRIES + 1):
        try:
            resp = requests.get(endpoint, params={"count": count}, timeout=30)
            resp.raise_for_status()
            return resp.json()
        except requests.exceptions.RequestException as exc:
            if attempt < MAX_RETRIES:
                time.sleep(RETRY_BACKOFF ** attempt)
    raise RuntimeError("API call failed after all retries")
```

Added post-fetch assertion:
```python
assert len(transactions) > 0, "API returned 0 transactions — check Lambda logs."
```

---

## Day 3 — Silver Layer: Cleaning & Transformation

### Goal
Transform the raw Bronze table into a clean, validated, analytics-ready Silver table. Quarantine records that can't be fixed.

### Transformation pipeline (in order)

1. **Timestamp validation** — `F.to_timestamp(col("timestamp"), format)` returns `null` for unparseable strings. Records with null parsed_timestamp → quarantine.

2. **Null price quarantine** — Revenue calculation is impossible without a price. These records can't be salvaged → quarantine.

3. **Null quantity default** — Missing quantity is a recoverable situation: default to 1 (documented business assumption). This keeps the record in Silver.

4. **Type casting** — Cast `quantity` to `IntegerType`, `price` to `DoubleType`. Spark's inferred types from JSON vary, so explicit casting ensures downstream correctness.

5. **Window-based deduplication** — The ~2% duplicate `order_id` injection is handled with a Window function:
   ```python
   w = Window.partitionBy("order_id").orderBy(F.col("_ingested_at").desc())
   df = df.withColumn("_rank", F.row_number().over(w)).filter(F.col("_rank") == 1)
   ```
   This keeps the *most recently ingested* copy of each order. For a real system, "most recent API response wins" is the correct idempotency strategy.

6. **PII anonymization**
   - `email` → SHA-256 hash (64-char hex, deterministic — the same email always hashes to the same value, so you can still count distinct customers without exposing PII)
   - `customer_name` → masked to `"F. L."` format (first initial + last initial). Implemented with:
     ```python
     F.concat(F.upper(F.substring(words[0], 1, 1)), F.lit(". "),
              F.upper(F.substring(words[-1], 1, 1)), F.lit("."))
     ```

7. **Data quality report** — Printed at the end: total Bronze rows, valid Silver rows, quarantine rows, quarantine rate %, timestamp failure %, missing field %.

### Design decisions

**Why quarantine instead of drop?**
Dropping bad records silently is a data engineering anti-pattern — you lose the ability to diagnose source issues. Quarantine preserves the original bad record with a `_quarantine_reason` column so you can investigate patterns (e.g., "Lambda is suddenly generating 20% bad timestamps — something changed in the date library").

**Why append mode for Silver too?**
Silver is also append-only in this design. Each Bronze batch produces a Silver batch. The Window dedup handles cross-batch deduplication correctly because we partition on `order_id` across the full table, not just the current batch.

---

## Day 4 — Gold Layer: Star Schema + Semantic Layer

### Goal
Transform the Silver flat table into a proper dimensional model, then expose business KPIs as SQL views.

### Star Schema design decisions

**Why Star Schema over Snowflake?**
- `category` is a property of `product`, not an independent entity with its own attributes. If we broke it out into `dim_category`, we'd gain nothing — there's no extra metadata to store there. Star Schema keeps this as a flat attribute on `dim_product`.
- Fewer JOINs = simpler SQL in the semantic layer = faster queries on CE hardware.

**Surrogate keys (not natural keys in the fact table)**
- `dim_product` and `dim_region` have no stable natural key in the source data (they're just strings). We generate integer surrogate keys using `ROW_NUMBER() OVER (ORDER BY column)`.
- The fact table joins on surrogate keys, not string names. This is the standard pattern: if product name changes (e.g. typo fix), only the dim row updates — the fact table's integer FK stays valid.
- `dim_customer` uses `customer_id` (the integer from Lambda) as both natural and surrogate key, since it's already a stable integer.

**dim_date design**
- `date_key` is `YYYYMMDD` as integer (e.g., `20260322`). Standard data warehouse pattern — efficient for range filters, human-readable.
- Computed fields: `year`, `quarter`, `month`, `month_name`, `day_of_month`, `day_of_week`, `day_name`, `week_of_year`, `is_weekend`.
- `is_weekend` = `dayofweek IN (1, 7)` (Spark: 1=Sunday, 7=Saturday).

**SCD Type 1 for dim_customer**
- A slowly-changing dimension at Type 1 means: when a customer's data changes (e.g. their masked name format changes), we overwrite the existing row.
- Implemented via the same Window dedup used in Silver: `partitionBy("customer_id").orderBy("_ingested_at" desc)`, keep rank=1.
- This is appropriate for this use case: we don't need history on the masked/hashed customer data.

**Pre-computed revenue in fact table**
- `revenue = ROUND(price * quantity, 2)` stored as a column in `fact_orders`.
- This is a standard practice: compute the most common measure once at write time rather than recalculating in every query.

**Referential integrity checks**
Written in PySpark using `left_anti` joins — these check that every FK in `fact_orders` has a matching PK in the dimension tables. If violations exist, they're printed with counts so you can investigate. The pipeline does not fail on integrity violations (data in Databricks CE can't be automatically re-processed) but does warn loudly.

### Semantic Layer

**Why views, not materialised tables?**
In gold, we already have the pre-computed fact+dim model. The semantic layer is purely a *logical* layer — it defines business metrics using SQL, not new physical storage. Views are:
- Always fresh (query the fact table on demand)
- Zero storage cost
- Single source of truth: fix a metric definition in one place, every consumer gets it

**CTE pattern in every view**
```sql
WITH base AS (
  SELECT ... FROM fact_orders JOIN dim_... ...
)
SELECT *, WINDOW_FN() OVER (...) FROM base
```
CTEs are the SQL equivalent of naming intermediate DataFrames in PySpark — they make complex queries readable.

**7-day rolling average in vw_kpi_daily_revenue**
```sql
AVG(daily_revenue) OVER (
    ORDER BY order_date
    ROWS BETWEEN 6 PRECEDING AND CURRENT ROW
) AS rolling_7d_avg
```
Uses `ROWS BETWEEN` (physical row boundary) rather than `RANGE BETWEEN` — correct for daily data where each day has exactly one row.

---

## Day 4 — Dashboard

### Initial approach: `%sql` cells
Originally implemented the dashboard with Databricks `%sql` magic cells — these auto-render charts via the Databricks chart UI. This looked clean in the notebook but the chart UI was not rendering in Databricks CE (the chart toggle was present but invisible/non-functional on the CE cluster version).

### Decision: switch to Seaborn
Instead of relying on the Databricks chart UI, we switched to Python cells using Seaborn + Matplotlib. Every chart renders as a static PNG/SVG inline in the output — works on every cluster version without any UI configuration.

**Key pattern throughout the dashboard:**
```python
df = spark.sql("SELECT ... FROM vw_kpi_...").toPandas()   # pull from semantic layer
fig, ax = plt.subplots(figsize=(12, 5))
sns.barplot(data=df, x="...", y="...", ax=ax)
display(fig)    # Databricks-specific: renders the figure inline
plt.close(fig)  # prevent memory leak — always close after display
```

**Design system:**
```python
CARD_BG   = "#0F172A"   # dark KPI card
PRIMARY   = "#818CF8"   # indigo bars
SECONDARY = "#34D399"   # emerald rolling avg line
WARN      = "#FBBF24"   # amber pending
DANGER    = "#F87171"   # red returns
```

**8 charts built:**
1. Dark KPI summary card (matplotlib text-only on `CARD_BG` background)
2. Revenue by region — `sns.barplot` with revenue + share% annotations
3. Revenue share by region — matplotlib donut (`width=0.5` wedge)
4. Top 10 products — `sns.barplot` horizontal, `mako` colour gradient
5. Revenue by category — matplotlib donut
6. Daily revenue + 7-day rolling avg — `ax.fill_between` + dual `sns.lineplot`
7. Order status — `sns.barplot` colour-coded by status (green/amber/red)
8. Weekend vs weekday revenue — `plt.subplots(1,2)` side-by-side bars

---

## Day 5 — Hardening & Documentation

### Bronze notebook hardening
- Added `import time`
- Replaced bare `requests.get()` call with `fetch_transactions()` helper that implements exponential-backoff retry (max 3 attempts, wait 2→4→8 seconds)
- Added `assert len(transactions) > 0` to fail fast and clearly if the API returns empty

### Test suite created
- `tests/test_lambda_handler.py` — pytest unit tests covering `generate_transaction()` and `lambda_handler()` (30 test cases, no AWS credentials required)
- `tests/test_data_quality.py` — Databricks notebook to import and run as a pipeline health check after each full pipeline run

### Documentation
- `README.md` — full rewrite: architecture diagram updated to show Star Schema + semantic layer + Seaborn dashboard, complete quick-start guide, IAM setup, dimensional model docs
- `docs/implementation_log.md` — this file: every technical decision, problem, and fix

---

## Architecture Decisions Log (Consolidated)

| Decision | Chosen approach | Rejected alternative | Reason |
|---|---|---|---|
| API type | HTTP API v2 | REST API | ~70% cheaper, simpler for proxy integration |
| Lambda packaging | Separate Faker layer | Bundle all deps in function.zip | Keeps function.zip small (<1 MB), layer reusable |
| Table storage | `saveAsTable` managed tables | `.save(dbfs:/...)` paths | DBFS root disabled in Databricks CE |
| Duplicate handling | Window ROW_NUMBER dedup | `dropDuplicates()` | Window keeps most recent record, not arbitrary |
| PII strategy | SHA-256 hash + initial masking | Delete PII columns | Hash preserves ability to count distinct customers |
| Dimensional model | Star Schema | Snowflake Schema | Fewer JOINs, category is a product attribute not entity |
| Semantic layer | SQL views | Pre-computed Delta tables | Views are zero-cost, always fresh, single definition |
| Dashboard rendering | Seaborn + `display(fig)` | Databricks `%sql` chart UI | Chart UI invisible in CE; Python renders everywhere |
| SCD strategy | Type 1 (overwrite) | Type 2 (history rows) | Masked PII data has no meaningful change history to track |
| Surrogate keys | `ROW_NUMBER()` at build time | Hash-based surrogate | Simpler, integer FK is efficient in Spark joins |
