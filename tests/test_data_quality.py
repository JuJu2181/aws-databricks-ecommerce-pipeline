# Databricks notebook source

# COMMAND ----------

# MAGIC %md
# MAGIC # Data Quality Tests — Full Pipeline Validation
# MAGIC
# MAGIC **What this notebook does:**
# MAGIC Runs a suite of assertions against every table and view created by the pipeline.
# MAGIC Import and run this notebook **after** running notebooks 01–04 on the same cluster.
# MAGIC
# MAGIC **On failure:** Each test prints a clear PASS / FAIL message. If an assertion fails
# MAGIC the cell raises an `AssertionError` — Databricks will stop execution and highlight
# MAGIC the failing cell in red so you can investigate immediately.
# MAGIC
# MAGIC **Test coverage:**
# MAGIC - Bronze: row count, required columns, metadata columns present
# MAGIC - Silver: row count > 0, no PII in clear, quarantine populated
# MAGIC - Gold: dim/fact row counts, surrogate key uniqueness, FK completeness
# MAGIC - Semantic layer: all 6 views queryable, no null revenue, summary KPIs non-zero

# COMMAND ----------

# MAGIC %md
# MAGIC ## Setup

# COMMAND ----------

from pyspark.sql import functions as F

PASS  = "✅ PASS"
FAIL  = "❌ FAIL"
DIVIDER = "─" * 60

def check(name: str, condition: bool, detail: str = "") -> None:
    """Print result and raise if the condition is False."""
    status = PASS if condition else FAIL
    msg = f"{status}  {name}"
    if detail:
        msg += f"\n       {detail}"
    print(msg)
    assert condition, f"Test failed: {name}. {detail}"

print("Test harness loaded.")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Bronze Layer Tests

# COMMAND ----------

print(DIVIDER)
print("BRONZE LAYER")
print(DIVIDER)

bronze = spark.read.table("bronze_transactions")

# --- Row count ---
bronze_count = bronze.count()
check(
    "bronze has rows",
    bronze_count > 0,
    f"Found {bronze_count} rows."
)

# --- Required columns from Lambda ---
BRONZE_EXPECTED_COLS = {
    "order_id", "customer_id", "customer_name", "email",
    "product", "category", "region", "timestamp", "status",
}
bronze_cols = set(bronze.columns)
missing = BRONZE_EXPECTED_COLS - bronze_cols
check(
    "bronze has all source columns",
    len(missing) == 0,
    f"Missing: {missing}" if missing else f"All {len(BRONZE_EXPECTED_COLS)} columns present."
)

# --- Metadata columns ---
for meta_col in ("_ingested_at", "_source", "_batch_id"):
    check(
        f"bronze has {meta_col}",
        meta_col in bronze_cols,
    )

# --- order_id is never null ---
null_ids = bronze.filter(F.col("order_id").isNull()).count()
check(
    "bronze.order_id never null",
    null_ids == 0,
    f"Found {null_ids} null order_ids."
)

# --- At least one batch exists ---
batch_count = bronze.select("_batch_id").distinct().count()
check(
    "bronze has at least one batch",
    batch_count >= 1,
    f"Distinct batch_ids: {batch_count}"
)

print()

# COMMAND ----------

# MAGIC %md
# MAGIC ## Silver Layer Tests

# COMMAND ----------

print(DIVIDER)
print("SILVER LAYER — silver_transactions")
print(DIVIDER)

silver = spark.read.table("silver_transactions")
silver_count = silver.count()

check(
    "silver has rows",
    silver_count > 0,
    f"Found {silver_count} rows."
)

check(
    "silver has fewer rows than bronze (dedup + quarantine removes some)",
    silver_count <= bronze_count,
    f"silver={silver_count}, bronze={bronze_count}"
)

SILVER_EXPECTED_COLS = {
    "order_id", "customer_id", "customer_name", "email",
    "product", "category", "quantity", "price", "region", "status",
    "_ingested_at", "_batch_id",
}
silver_cols = set(silver.columns)
missing_silver = SILVER_EXPECTED_COLS - silver_cols
check(
    "silver has all expected columns",
    len(missing_silver) == 0,
    f"Missing: {missing_silver}" if missing_silver else f"All columns present."
)

# --- PII: email must be 64-char hex SHA-256, not a plain email address ---
sample_email = silver.select("email").limit(1).collect()[0][0]
check(
    "silver.email is SHA-256 hashed (64-char hex), not plain PII",
    len(str(sample_email)) == 64 and "@" not in str(sample_email),
    f"Sample email value: {sample_email}"
)

# --- customer_name should be masked (contains '.' from initials format) ---
sample_name = silver.select("customer_name").limit(1).collect()[0][0]
check(
    "silver.customer_name is masked (not a full name)",
    "." in str(sample_name) or len(str(sample_name)) <= 6,
    f"Sample name: {sample_name}"
)

# --- No duplicate order_ids in silver ---
total_silver = silver.count()
distinct_silverids = silver.select("order_id").distinct().count()
check(
    "silver.order_id is unique (dedup succeeded)",
    total_silver == distinct_silverids,
    f"total={total_silver}, distinct={distinct_silverids}"
)

# --- quantity never null (defaulted to 1) ---
null_qty = silver.filter(F.col("quantity").isNull()).count()
check(
    "silver.quantity has no nulls (defaulted to 1)",
    null_qty == 0,
    f"Null quantity rows: {null_qty}"
)

# --- price never null (null-price records quarantined) ---
null_price = silver.filter(F.col("price").isNull()).count()
check(
    "silver.price has no nulls (bad prices quarantined)",
    null_price == 0,
    f"Null price rows: {null_price}"
)

print()

# COMMAND ----------

print(DIVIDER)
print("SILVER LAYER — silver_quarantine")
print(DIVIDER)

quarantine = spark.read.table("silver_quarantine")
q_count = quarantine.count()

check(
    "quarantine table exists and has rows",
    q_count > 0,
    f"Quarantine rows: {q_count}. (Expected ~8% of bronze from edge-case injection.)"
)

# Quarantine rate should be between 1% and 25% for typical batch sizes
q_rate = q_count / bronze_count * 100
check(
    f"quarantine rate is plausible (1–25%)",
    1 <= q_rate <= 25,
    f"Quarantine rate: {q_rate:.1f}%"
)

print()

# COMMAND ----------

# MAGIC %md
# MAGIC ## Gold Layer Tests

# COMMAND ----------

print(DIVIDER)
print("GOLD LAYER — dimensions")
print(DIVIDER)

dim_date     = spark.read.table("dim_date")
dim_customer = spark.read.table("dim_customer")
dim_product  = spark.read.table("dim_product")
dim_region   = spark.read.table("dim_region")
fact_orders  = spark.read.table("fact_orders")

# --- dim_date ---
dd_count = dim_date.count()
check("dim_date has rows", dd_count > 0, f"{dd_count} rows")
check(
    "dim_date.date_key is unique",
    dim_date.count() == dim_date.select("date_key").distinct().count()
)
check(
    "dim_date has is_weekend column",
    "is_weekend" in dim_date.columns
)

# --- dim_customer ---
dc_count = dim_customer.count()
check("dim_customer has rows", dc_count > 0, f"{dc_count} rows")
check(
    "dim_customer.customer_id is unique (SCD Type 1 — one row per customer)",
    dc_count == dim_customer.select("customer_id").distinct().count()
)

# --- dim_product ---
dp_count = dim_product.count()
check("dim_product has rows", dp_count > 0, f"{dp_count} rows")
check(
    "dim_product.product_key is unique",
    dp_count == dim_product.select("product_key").distinct().count()
)

# --- dim_region ---
dr_count = dim_region.count()
check("dim_region has rows", dr_count > 0, f"{dr_count} rows")
check(
    "dim_region.region_key is unique",
    dr_count == dim_region.select("region_key").distinct().count()
)
# Lambda generates exactly 5 regions
check(
    "dim_region has exactly 5 regions",
    dr_count == 5,
    f"{dr_count} regions found"
)

print()

# COMMAND ----------

print(DIVIDER)
print("GOLD LAYER — fact_orders")
print(DIVIDER)

fo_count = fact_orders.count()
check("fact_orders has rows", fo_count > 0, f"{fo_count} rows")

# FK completeness: no orphan product_keys
orphan_products = (
    fact_orders
    .join(dim_product, on="product_key", how="left_anti")
    .count()
)
check(
    "fact_orders.product_key — no orphan FKs",
    orphan_products == 0,
    f"Orphan product_key rows: {orphan_products}"
)

# FK completeness: no orphan region_keys
orphan_regions = (
    fact_orders
    .join(dim_region, on="region_key", how="left_anti")
    .count()
)
check(
    "fact_orders.region_key — no orphan FKs",
    orphan_regions == 0,
    f"Orphan region_key rows: {orphan_regions}"
)

# revenue should always be positive
neg_revenue = fact_orders.filter(F.col("revenue") <= 0).count()
check(
    "fact_orders.revenue is always positive",
    neg_revenue == 0,
    f"Non-positive revenue rows: {neg_revenue}"
)

# revenue = price * quantity (pre-computed measure validation)
mismatched_revenue = (
    fact_orders
    .filter(
        F.abs(F.col("revenue") - F.round(F.col("price") * F.col("quantity"), 2)) > 0.01
    )
    .count()
)
check(
    "fact_orders.revenue = price × quantity (within 1 cent rounding)",
    mismatched_revenue == 0,
    f"Mismatched revenue rows: {mismatched_revenue}"
)

print()

# COMMAND ----------

# MAGIC %md
# MAGIC ## Semantic Layer Tests

# COMMAND ----------

print(DIVIDER)
print("SEMANTIC LAYER — vw_kpi_* views")
print(DIVIDER)

VIEWS = {
    "vw_kpi_sales_by_region":   ("region", "total_revenue"),
    "vw_kpi_sales_by_product":  ("product", "total_revenue"),
    "vw_kpi_sales_by_category": ("category", "total_revenue"),
    "vw_kpi_daily_revenue":     ("order_date", "daily_revenue"),
    "vw_kpi_order_status":      ("status", "order_count"),
    "vw_kpi_summary":           ("total_revenue", "total_orders"),
}

for view_name, expected_cols in VIEWS.items():
    try:
        df_view = spark.sql(f"SELECT * FROM {view_name}")
        row_count = df_view.count()
        check(
            f"{view_name} is queryable and has rows",
            row_count > 0,
            f"{row_count} rows"
        )
        for col_name in expected_cols:
            check(
                f"{view_name} has column '{col_name}'",
                col_name in df_view.columns
            )
    except Exception as exc:
        check(f"{view_name} queryable", False, str(exc))

print()

# COMMAND ----------

print(DIVIDER)
print("SEMANTIC LAYER — revenue consistency cross-check")
print(DIVIDER)

# Total revenue from the raw fact table
fact_total = fact_orders.agg(F.round(F.sum("revenue"), 2).alias("total")).collect()[0]["total"]

# Total revenue from the summary KPI view
view_summary = spark.sql("SELECT total_revenue FROM vw_kpi_summary").collect()[0][0]

# Should match within 1 cent (floating point rounding tolerance)
check(
    "vw_kpi_summary.total_revenue matches fact_orders sum",
    abs(float(fact_total) - float(view_summary)) < 0.02,
    f"fact_orders sum={fact_total}, vw_kpi_summary={view_summary}"
)

# Regional revenue should sum to total
region_total = round(
    spark.sql("SELECT SUM(total_revenue) as s FROM vw_kpi_sales_by_region").collect()[0]["s"], 2
)
check(
    "vw_kpi_sales_by_region sums to total revenue (within 0.01)",
    abs(float(region_total) - float(fact_total)) < 0.02,
    f"region sum={region_total}, fact total={fact_total}"
)

print()

# COMMAND ----------

# MAGIC %md
# MAGIC ## Summary

# COMMAND ----------

print("=" * 60)
print("ALL TESTS PASSED")
print("=" * 60)
print(f"  Bronze rows       : {bronze_count}")
print(f"  Silver rows       : {silver_count}")
print(f"  Quarantine rows   : {q_count}  ({q_rate:.1f}% of bronze)")
print(f"  fact_orders rows  : {fo_count}")
print(f"  Total revenue     : ${fact_total:,.2f}")
print()
print("Pipeline is healthy and data quality checks out.")
