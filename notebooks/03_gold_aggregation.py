# Databricks notebook source

# COMMAND ----------

# MAGIC %md
# MAGIC # 03 — Gold Layer: Star Schema Dimensional Model
# MAGIC
# MAGIC **Why dimensional modelling?**
# MAGIC The Silver table is a clean, flat transaction log — one row per order. That's great for
# MAGIC storage and auditing, but it's not optimised for analytics queries. Dimensional modelling
# MAGIC restructures the same data into a **Star Schema** that makes business queries faster,
# MAGIC clearer, and more maintainable.
# MAGIC
# MAGIC **Star Schema vs Snowflake Schema — which one here?**
# MAGIC - **Star**: One fact table surrounded by flat dimension tables (single join per dimension)
# MAGIC - **Snowflake**: Dimensions further normalised into sub-dimensions (e.g. Product → Category)
# MAGIC
# MAGIC We use **Star Schema** because:
# MAGIC - Our dimensions are naturally flat (region has no sub-regions worth breaking out)
# MAGIC - `category` is just an attribute of `product`, not an independent entity with extra attributes
# MAGIC - Star queries need fewer JOINs — simpler SQL in the semantic layer
# MAGIC - Industry standard for analytics/BI use cases at this scale
# MAGIC
# MAGIC **What this notebook builds:**
# MAGIC
# MAGIC ```
# MAGIC                   ┌─────────────┐
# MAGIC                   │  dim_date   │
# MAGIC                   │  (date_key) │
# MAGIC                   └──────┬──────┘
# MAGIC                          │
# MAGIC ┌──────────────┐   ┌─────┴──────┐   ┌───────────────┐
# MAGIC │ dim_customer │───│ fact_orders│───│  dim_product  │
# MAGIC │(customer_id) │   │            │   │ (product_key) │
# MAGIC └──────────────┘   └─────┬──────┘   └───────────────┘
# MAGIC                          │
# MAGIC                   ┌──────┴──────┐
# MAGIC                   │ dim_region  │
# MAGIC                   │(region_key) │
# MAGIC                   └─────────────┘
# MAGIC ```
# MAGIC
# MAGIC **Dimension tables** (one row per unique entity):
# MAGIC - `dim_date` — calendar attributes for every date in the data
# MAGIC - `dim_customer` — one row per customer (latest masked version)
# MAGIC - `dim_product` — one row per product with surrogate key
# MAGIC - `dim_region` — one row per region with surrogate key
# MAGIC
# MAGIC **Fact table** (one row per transaction, FK references to each dim):
# MAGIC - `fact_orders` — measures (revenue, quantity, price) + foreign keys
# MAGIC
# MAGIC **Key concepts you'll learn:**
# MAGIC - Surrogate keys — integer PKs that Spark generates, independent of source data
# MAGIC - Natural keys vs surrogate keys — and why we use surrogates in the fact table
# MAGIC - Degenerate dimensions — attributes kept directly in the fact table (e.g. `status`)
# MAGIC - Pre-computed measures — adding `revenue = price * quantity` to the fact table
# MAGIC - Referential integrity checks — validating FK relationships programmatically

# COMMAND ----------

# MAGIC %md
# MAGIC ## Step 1: Imports and Configuration

# COMMAND ----------

from pyspark.sql import functions as F
from pyspark.sql import Window

# Source — the cleaned Silver table
SILVER_TABLE_NAME = "silver_transactions"

# Dimension table names
DIM_DATE_TABLE     = "dim_date"
DIM_CUSTOMER_TABLE = "dim_customer"
DIM_PRODUCT_TABLE  = "dim_product"
DIM_REGION_TABLE   = "dim_region"

# Fact table name
FACT_ORDERS_TABLE  = "fact_orders"

print("Dimensional model configuration:")
print(f"  Source  : {SILVER_TABLE_NAME}")
print(f"  Dims    : {DIM_DATE_TABLE}, {DIM_CUSTOMER_TABLE}, {DIM_PRODUCT_TABLE}, {DIM_REGION_TABLE}")
print(f"  Fact    : {FACT_ORDERS_TABLE}")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Step 2: Read Silver Data

# COMMAND ----------

df_silver = spark.read.table(SILVER_TABLE_NAME)

print(f"Silver row count : {df_silver.count()}")
print(f"Columns          : {df_silver.columns}")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Step 3: Build dim_date
# MAGIC
# MAGIC **What is a date dimension?**
# MAGIC A date dimension is the most universal dimension in any data warehouse. Instead of
# MAGIC storing raw timestamps in the fact table and computing date parts in every query,
# MAGIC we pre-compute all calendar attributes once here. Any query that needs "revenue by
# MAGIC month" or "orders on weekends" can just join to dim_date and filter — no date
# MAGIC arithmetic needed in the query itself.
# MAGIC
# MAGIC **date_key design:** We use `YYYYMMDD` as an integer (e.g. `20260319`).
# MAGIC This is a standard pattern — it's readable, sortable, and joins efficiently.
# MAGIC
# MAGIC **`F.date_trunc("day", col)`** — strips the time component from a timestamp,
# MAGIC leaving only the date part. Used to group all orders from the same day together.

# COMMAND ----------

df_dim_date = (
    df_silver
    # Extract just the date part (strip time) from each transaction's timestamp
    .select(F.date_trunc("day", F.col("timestamp")).alias("order_date"))
    .distinct()
    # date_key: YYYYMMDD as integer — compact, sortable, human-readable
    .withColumn("date_key",      F.date_format("order_date", "yyyyMMdd").cast("int"))
    # Calendar attributes — pre-computed so queries are simple
    .withColumn("day_of_week_num", F.dayofweek("order_date"))           # 1=Sun, 7=Sat
    .withColumn("day_name",        F.date_format("order_date", "EEEE")) # "Monday" etc.
    .withColumn("day_of_month",    F.dayofmonth("order_date"))
    .withColumn("week_of_year",    F.weekofyear("order_date"))
    .withColumn("month_num",       F.month("order_date"))
    .withColumn("month_name",      F.date_format("order_date", "MMMM"))
    .withColumn("quarter",         F.quarter("order_date"))
    .withColumn("year",            F.year("order_date"))
    # Boolean flag — easy weekend vs weekday filtering
    .withColumn("is_weekend",
        F.when(F.dayofweek("order_date").isin(1, 7), True).otherwise(False)
    )
    .select(
        "date_key", "order_date", "day_of_week_num", "day_name",
        "day_of_month", "week_of_year", "month_num", "month_name",
        "quarter", "year", "is_weekend"
    )
    .orderBy("date_key")
)

print(f"dim_date rows: {df_dim_date.count()}")
df_dim_date.show(5, truncate=False)

# COMMAND ----------

# Write dim_date — overwrite each run (SCD Type 1: always keep latest snapshot)
(
    df_dim_date
    .write.format("delta")
    .mode("overwrite").option("overwriteSchema", "true")
    .saveAsTable(DIM_DATE_TABLE)
)
print(f"Written: {DIM_DATE_TABLE}")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Step 4: Build dim_customer
# MAGIC
# MAGIC **What is a surrogate key?**
# MAGIC In dimensional modelling, dimension tables use a *surrogate key* — an integer primary
# MAGIC key generated by the pipeline, independent of the source system's ID. This insulates
# MAGIC the fact table from changes in the source system's ID scheme.
# MAGIC
# MAGIC **For dim_customer:** our `customer_id` (1000–9999) is already a stable integer, so it
# MAGIC serves as both the natural key and the surrogate key. In a real system you'd generate
# MAGIC a fresh surrogate, but re-using a clean integer natural key is an accepted shortcut.
# MAGIC
# MAGIC **SCD Type 1 strategy:** If a customer_id appeared across multiple batches (the same
# MAGIC customer bought again), we keep only the most recently ingested version of their
# MAGIC masked name and hashed email. This is Slowly Changing Dimension Type 1 — overwrite.

# COMMAND ----------

# Window: for each customer_id, rank records by ingestion time (newest = rank 1)
customer_window = Window.partitionBy("customer_id").orderBy(F.col("_ingested_at").desc())

df_dim_customer = (
    df_silver
    .select("customer_id", "customer_name", "email", "_ingested_at")
    # Keep only the most recent record per customer (SCD Type 1)
    .withColumn("_rank", F.row_number().over(customer_window))
    .filter(F.col("_rank") == 1)
    .drop("_rank", "_ingested_at")
    .orderBy("customer_id")
)

print(f"dim_customer rows: {df_dim_customer.count()}")
df_dim_customer.show(5, truncate=False)

# COMMAND ----------

(
    df_dim_customer
    .write.format("delta")
    .mode("overwrite").option("overwriteSchema", "true")
    .saveAsTable(DIM_CUSTOMER_TABLE)
)
print(f"Written: {DIM_CUSTOMER_TABLE}")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Step 5: Build dim_product
# MAGIC
# MAGIC **Surrogate key generation with `row_number()`:**
# MAGIC Products don't have a numeric ID in the source data — they're identified only by name.
# MAGIC We generate an integer surrogate key using `row_number()` over an alphabetically
# MAGIC ordered window. This makes the product_key stable across runs (same product always
# MAGIC gets the same key, as long as no new products are introduced).
# MAGIC
# MAGIC **Note on category:** `category` is an *attribute* of `product` here — every time a
# MAGIC product appears, it always has the same category. We keep it in dim_product rather
# MAGIC than creating a separate dim_category because adding another table and another JOIN
# MAGIC only makes sense if category had its own attributes (e.g. department manager, margin
# MAGIC target). Our category is just a label — it belongs in dim_product. This is the
# MAGIC deliberate choice that keeps our schema a *star* not a *snowflake*.

# COMMAND ----------

# Order by product name to get stable, deterministic surrogate keys across runs
product_window = Window.orderBy("product")

df_dim_product = (
    df_silver
    .select("product", "category")
    .distinct()
    .withColumn("product_key", F.row_number().over(product_window))  # surrogate key
    .select("product_key", "product", "category")
    .orderBy("product_key")
)

print(f"dim_product rows: {df_dim_product.count()}")
df_dim_product.show(truncate=False)

# COMMAND ----------

(
    df_dim_product
    .write.format("delta")
    .mode("overwrite").option("overwriteSchema", "true")
    .saveAsTable(DIM_PRODUCT_TABLE)
)
print(f"Written: {DIM_PRODUCT_TABLE}")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Step 6: Build dim_region
# MAGIC
# MAGIC Simple dimension — 5 regions, each with a surrogate key. In a real-world system this
# MAGIC table might also include region attributes like `country`, `currency`, `timezone`, or
# MAGIC `data_residency_zone` (for GDPR compliance). We keep it minimal for now but the
# MAGIC surrogate key means you can add those attributes later without changing the fact table.

# COMMAND ----------

region_window = Window.orderBy("region")

df_dim_region = (
    df_silver
    .select("region")
    .distinct()
    .withColumn("region_key", F.row_number().over(region_window))  # surrogate key
    .select("region_key", "region")
    .orderBy("region_key")
)

print(f"dim_region rows: {df_dim_region.count()}")
df_dim_region.show(truncate=False)

# COMMAND ----------

(
    df_dim_region
    .write.format("delta")
    .mode("overwrite").option("overwriteSchema", "true")
    .saveAsTable(DIM_REGION_TABLE)
)
print(f"Written: {DIM_REGION_TABLE}")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Step 7: Build fact_orders
# MAGIC
# MAGIC **What goes in a fact table?**
# MAGIC A fact table contains:
# MAGIC - **Foreign keys** — integer references to each dimension (not the name/label, just the key)
# MAGIC - **Measures** — numeric values you aggregate (revenue, quantity, price)
# MAGIC - **Degenerate dimensions** — low-cardinality attributes that don't warrant their own
# MAGIC   dimension table (here: `status` — only 3 values, no extra attributes)
# MAGIC - **Audit columns** — `_ingested_at`, `_batch_id` from Silver for lineage
# MAGIC
# MAGIC **What does NOT go in the fact table:**
# MAGIC - Text labels like `"US-East"` or `"Wireless Headphones"` — those live in dims
# MAGIC - PII like email or customer_name — those are in dim_customer
# MAGIC - Redundant columns that can be derived by joining to a dim
# MAGIC
# MAGIC **`revenue` as a pre-computed measure:**
# MAGIC `price × quantity` is computed here and stored as `revenue`. This is intentional —
# MAGIC it's a measure, not a derivation. Storing it avoids computing a multiplication on
# MAGIC every query and makes the semantic layer cleaner.
# MAGIC
# MAGIC **Build process:** join Silver with each dimension table to resolve natural keys
# MAGIC (e.g. `"US-East"`) into surrogate keys (e.g. `3`), then keep only the required columns.

# COMMAND ----------

# Re-read dims from the tables we just wrote — ensures we use committed data
df_prod = spark.read.table(DIM_PRODUCT_TABLE).select("product_key", "product")
df_reg  = spark.read.table(DIM_REGION_TABLE).select("region_key", "region")

df_fact_orders = (
    df_silver
    # Join product dimension: resolve product name → product_key
    .join(df_prod, on="product", how="left")
    # Join region dimension: resolve region name → region_key
    .join(df_reg,  on="region",  how="left")
    # Compute date_key from the timestamp (YYYYMMDD integer, matches dim_date.date_key)
    .withColumn(
        "date_key",
        F.date_format(F.date_trunc("day", F.col("timestamp")), "yyyyMMdd").cast("int")
    )
    # Pre-compute revenue measure: price × quantity
    .withColumn("revenue", F.round(F.col("price") * F.col("quantity"), 2))
    # Select only fact table columns — drop redundant text labels (now in dims)
    .select(
        "order_id",      # natural key — kept for debugging and deduplication
        "customer_id",   # FK → dim_customer (also natural key here)
        "product_key",   # FK → dim_product  (surrogate)
        "region_key",    # FK → dim_region   (surrogate)
        "date_key",      # FK → dim_date     (YYYYMMDD integer)
        "quantity",      # measure
        "price",         # measure (unit price)
        "revenue",       # measure (pre-computed: price × quantity)
        "status",        # degenerate dimension — kept in fact, no separate dim needed
        "_ingested_at",  # audit: when this record entered the pipeline
        "_batch_id",     # audit: which API call produced this record
    )
)

print(f"fact_orders rows: {df_fact_orders.count()}")
print(f"(Should equal Silver: {df_silver.count()})")
df_fact_orders.show(5, truncate=False)

# COMMAND ----------

(
    df_fact_orders
    .write.format("delta")
    .mode("overwrite").option("overwriteSchema", "true")
    .saveAsTable(FACT_ORDERS_TABLE)
)
print(f"Written: {FACT_ORDERS_TABLE}")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Step 8: Referential Integrity Checks
# MAGIC
# MAGIC In a relational database, foreign key constraints enforce that every FK in the fact
# MAGIC table points to a valid row in the dimension table. Delta Lake doesn't enforce FK
# MAGIC constraints automatically (neither does most distributed storage), so we validate
# MAGIC manually. These checks catch bugs in the dimensional model build logic.
# MAGIC
# MAGIC **What we're checking:**
# MAGIC - No null foreign keys in fact_orders → every transaction must be joinable to every dim
# MAGIC - No orphan keys → fact FKs that have no matching row in the dim (would return nulls on join)
# MAGIC - Row count equality → fact_orders must have the same count as Silver (no rows lost in joins)

# COMMAND ----------

df_fact = spark.read.table(FACT_ORDERS_TABLE)
df_date = spark.read.table(DIM_DATE_TABLE)
df_cust = spark.read.table(DIM_CUSTOMER_TABLE)

print("=" * 55)
print("  REFERENTIAL INTEGRITY REPORT")
print("=" * 55)

# 1. Null FK checks
for col_name in ["product_key", "region_key", "date_key", "customer_id"]:
    null_count = df_fact.filter(F.col(col_name).isNull()).count()
    status = "✅" if null_count == 0 else f"❌  {null_count} nulls"
    print(f"  {col_name:15s} null FKs  : {status}")

# 2. Orphan key checks — FKs in fact that don't exist in the dim
dim_product_keys = [r.product_key for r in spark.read.table(DIM_PRODUCT_TABLE).select("product_key").collect()]
dim_region_keys  = [r.region_key  for r in spark.read.table(DIM_REGION_TABLE).select("region_key").collect()]
dim_date_keys    = [r.date_key    for r in df_date.select("date_key").collect()]

orphan_product = df_fact.filter(~F.col("product_key").isin(dim_product_keys)).count()
orphan_region  = df_fact.filter(~F.col("region_key").isin(dim_region_keys)).count()
orphan_date    = df_fact.filter(~F.col("date_key").isin(dim_date_keys)).count()

print(f"  product_key    orphans  : {'✅' if orphan_product == 0 else f'❌  {orphan_product}'}")
print(f"  region_key     orphans  : {'✅' if orphan_region == 0 else f'❌  {orphan_region}'}")
print(f"  date_key       orphans  : {'✅' if orphan_date == 0 else f'❌  {orphan_date}'}")

# 3. Row count equality
silver_count = df_silver.count()
fact_count   = df_fact.count()
print(f"\n  Silver rows     : {silver_count}")
print(f"  fact_orders rows: {fact_count}  {'✅' if silver_count == fact_count else '❌ MISMATCH'}")
print("=" * 55)

# COMMAND ----------

# MAGIC %md
# MAGIC ## Step 9: Schema Summary
# MAGIC
# MAGIC Quick reference of what was built.

# COMMAND ----------

# MAGIC %sql
# MAGIC -- Show all Gold tables created in this notebook
# MAGIC SHOW TABLES LIKE 'dim_*';

# COMMAND ----------

# MAGIC %sql
# MAGIC SHOW TABLES LIKE 'fact_*';

# COMMAND ----------

# MAGIC %md
# MAGIC ## ✅ Star Schema Complete
# MAGIC
# MAGIC **What you built:**
# MAGIC
# MAGIC | Table | Type | Rows | Description |
# MAGIC |---|---|---|---|
# MAGIC | `dim_date` | Dimension | ~30 | Calendar attributes for each day in the data |
# MAGIC | `dim_customer` | Dimension | ~3,500 | Unique customers (SCD Type 1, latest version) |
# MAGIC | `dim_product` | Dimension | 15 | Products with surrogate keys + category |
# MAGIC | `dim_region` | Dimension | 5 | Regions with surrogate keys |
# MAGIC | `fact_orders` | Fact | = Silver | One row per transaction, FK refs to all dims |
# MAGIC
# MAGIC **Why `overwrite` for all Gold tables?**
# MAGIC The Gold dimensional model is always a *full rebuild* from Silver. Dimensions use
# MAGIC SCD Type 1 (overwrite with latest). The fact table is rebuilt to match whatever Silver
# MAGIC contains. In production you would use `MERGE INTO` (upserts) for incremental loads,
# MAGIC but for a batch learning pipeline, full overwrite is correct and simpler.
# MAGIC
# MAGIC **Next:** Run `04_semantic_layer` to build the KPI views on top of this schema.

