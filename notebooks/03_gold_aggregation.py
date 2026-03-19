# Databricks notebook source

# COMMAND ----------

# MAGIC %md
# MAGIC # 03 — Gold Layer: Aggregations
# MAGIC
# MAGIC **What is the Gold layer?**
# MAGIC Gold is the *analytics-ready* layer — pre-aggregated tables optimised for dashboards,
# MAGIC reports, and business queries. Where Silver is one clean row per transaction, Gold is
# MAGIC one summarised row per business dimension (region, product, day).
# MAGIC
# MAGIC **Think of it like this:**
# MAGIC - Bronze = raw receipt tape
# MAGIC - Silver = cleaned, itemised spreadsheet
# MAGIC - Gold = management summary report
# MAGIC
# MAGIC **What this notebook builds — three Gold tables:**
# MAGIC
# MAGIC | Table | Grain | Key Metric |
# MAGIC |---|---|---|
# MAGIC | `gold_sales_by_region` | One row per region | Total revenue, order count, avg order value |
# MAGIC | `gold_sales_by_product` | One row per product + category | Revenue, units sold, rank |
# MAGIC | `gold_daily_revenue` | One row per calendar day | Daily revenue + 7-day rolling average |
# MAGIC
# MAGIC **Key concepts you'll learn:**
# MAGIC - `groupBy().agg()` — the PySpark equivalent of SQL `GROUP BY`
# MAGIC - `Window` functions for rankings and rolling calculations
# MAGIC - `F.sum()`, `F.count()`, `F.avg()`, `F.round()` — aggregate functions
# MAGIC - `F.date_trunc()` — truncate a timestamp to day/week/month
# MAGIC - Writing multiple Gold tables in one notebook
# MAGIC - Registering tables as SQL views for the dashboard notebook

# COMMAND ----------

# MAGIC %md
# MAGIC ## Step 1: Imports and Configuration

# COMMAND ----------

from pyspark.sql import functions as F
from pyspark.sql import Window

# Source — the cleaned Silver table
SILVER_TABLE_NAME = "silver_transactions"

# Gold table names — one per aggregation
GOLD_REGION_TABLE   = "gold_sales_by_region"
GOLD_PRODUCT_TABLE  = "gold_sales_by_product"
GOLD_DAILY_TABLE    = "gold_daily_revenue"

print("Gold layer configuration:")
print(f"  Source  : {SILVER_TABLE_NAME}")
print(f"  Targets : {GOLD_REGION_TABLE}, {GOLD_PRODUCT_TABLE}, {GOLD_DAILY_TABLE}")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Step 2: Load Silver Data
# MAGIC
# MAGIC We read the entire Silver table as the input for all three Gold aggregations.
# MAGIC It's a single read — we reuse `df_silver` for all three `groupBy` operations below.
# MAGIC
# MAGIC **Why read Silver and not Bronze for Gold?**
# MAGIC Gold always reads from Silver, never from Bronze. If you read Bronze:
# MAGIC - Duplicates would inflate revenue numbers
# MAGIC - Malformed timestamps would break date truncation
# MAGIC - Raw PII would leak into analytics tables
# MAGIC
# MAGIC Silver already solved all of those problems.

# COMMAND ----------

df_silver = spark.read.table(SILVER_TABLE_NAME)

print(f"Silver row count : {df_silver.count()}")
print(f"Columns          : {df_silver.columns}")

# COMMAND ----------

# Quick sanity check — confirm key columns have no nulls before aggregating
for col in ["order_id", "region", "product", "category", "price", "quantity", "timestamp"]:
    null_count = df_silver.filter(F.col(col).isNull()).count()
    print(f"  {col:15s} null count: {null_count}")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Step 3: Gold Table 1 — Sales by Region
# MAGIC
# MAGIC **What this answers:** Which geographic regions drive the most revenue?
# MAGIC
# MAGIC **Columns produced:**
# MAGIC - `region` — US-East, US-West, EU-West, EU-Central, APAC
# MAGIC - `total_revenue` — sum of (price × quantity) across all orders in that region
# MAGIC - `order_count` — total number of orders
# MAGIC - `avg_order_value` — revenue / order_count (how much each order is worth on average)
# MAGIC - `revenue_share_pct` — what % of total revenue this region contributes
# MAGIC
# MAGIC **`groupBy("region").agg(...)`** — groups all rows with the same region value together,
# MAGIC then applies the aggregate functions to each group independently.

# COMMAND ----------

# First compute total revenue across ALL regions — needed for the percentage column
total_revenue_all = df_silver.agg(
    F.sum(F.col("price") * F.col("quantity")).alias("total")
).collect()[0]["total"]

print(f"Total revenue across all regions: ${total_revenue_all:,.2f}")

# COMMAND ----------

df_gold_region = (
    df_silver
    .groupBy("region")
    .agg(
        # Sum of price × quantity = revenue for this region
        F.round(F.sum(F.col("price") * F.col("quantity")), 2).alias("total_revenue"),
        # Count of distinct orders
        F.count("order_id").alias("order_count"),
        # Average revenue per order
        F.round(F.avg(F.col("price") * F.col("quantity")), 2).alias("avg_order_value"),
    )
    # Add revenue share — what % of total revenue does this region contribute
    .withColumn(
        "revenue_share_pct",
        F.round((F.col("total_revenue") / total_revenue_all) * 100, 1)
    )
    # Sort by revenue descending — highest revenue region first
    .orderBy(F.col("total_revenue").desc())
)

print("Gold — Sales by Region:")
df_gold_region.show(truncate=False)

# COMMAND ----------

# Write to Gold managed table — overwrite because this is a full recalculation
# Gold tables use overwrite (not append) — they are always recomputed from Silver
(
    df_gold_region
    .write
    .format("delta")
    .mode("overwrite")               # Gold is recomputed each run, not appended to
    .option("overwriteSchema", "true")
    .saveAsTable(GOLD_REGION_TABLE)
)

print(f"Written: {GOLD_REGION_TABLE}")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Step 4: Gold Table 2 — Sales by Product
# MAGIC
# MAGIC **What this answers:** Which products and categories sell the most units and revenue?
# MAGIC
# MAGIC **Columns produced:**
# MAGIC - `product`, `category`
# MAGIC - `total_revenue` — sum of price × quantity for this product
# MAGIC - `units_sold` — total quantity sold
# MAGIC - `order_count` — number of orders containing this product
# MAGIC - `avg_unit_price` — average selling price
# MAGIC - `revenue_rank` — 1 = highest revenue product
# MAGIC
# MAGIC **`row_number().over(window)`** — assigns a sequential rank to each row.
# MAGIC Here we use it to rank products by revenue so the dashboard can show a Top 10 list.

# COMMAND ----------

# Window for ranking products by revenue — no partition (rank across ALL products)
rank_window = Window.orderBy(F.col("total_revenue").desc())

df_gold_product = (
    df_silver
    .groupBy("product", "category")
    .agg(
        F.round(F.sum(F.col("price") * F.col("quantity")), 2).alias("total_revenue"),
        F.sum("quantity").alias("units_sold"),
        F.count("order_id").alias("order_count"),
        F.round(F.avg("price"), 2).alias("avg_unit_price"),
    )
    # Add revenue rank — useful for Top 10 / Top 5 queries in the dashboard
    .withColumn("revenue_rank", F.row_number().over(rank_window))
    .orderBy("revenue_rank")
)

print("Gold — Sales by Product (Top 10):")
df_gold_product.show(10, truncate=False)

# COMMAND ----------

(
    df_gold_product
    .write
    .format("delta")
    .mode("overwrite")
    .option("overwriteSchema", "true")
    .saveAsTable(GOLD_PRODUCT_TABLE)
)

print(f"Written: {GOLD_PRODUCT_TABLE}")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Step 5: Gold Table 3 — Daily Revenue
# MAGIC
# MAGIC **What this answers:** How does revenue trend over time? What's the 7-day rolling average?
# MAGIC
# MAGIC **Columns produced:**
# MAGIC - `order_date` — the calendar date (timestamp truncated to day)
# MAGIC - `daily_revenue` — total revenue for that day
# MAGIC - `order_count` — number of orders placed that day
# MAGIC - `rolling_7d_avg` — average daily revenue over the preceding 7 days (smooths spikes)
# MAGIC
# MAGIC **`F.date_trunc("day", col)`** — strips the time portion from a timestamp, leaving only
# MAGIC the date. `2026-03-19T14:32:00` → `2026-03-19T00:00:00`. This groups all transactions
# MAGIC from the same day into one row.
# MAGIC
# MAGIC **Rolling window:** `Window.orderBy("order_date").rowsBetween(-6, 0)` means:
# MAGIC "for each row, look at the current row and the 6 rows before it" — that's 7 rows total,
# MAGIC i.e. a 7-day window.

# COMMAND ----------

# Window for the 7-day rolling average — ordered by date, looking back 6 rows
rolling_window = (
    Window
    .orderBy(F.col("order_date").cast("long"))  # cast to long for range arithmetic
    .rowsBetween(-6, 0)                          # current day + 6 days before = 7 days
)

df_gold_daily = (
    df_silver
    # Truncate timestamp to day — groups all same-day transactions together
    .withColumn("order_date", F.date_trunc("day", F.col("timestamp")))
    .groupBy("order_date")
    .agg(
        F.round(F.sum(F.col("price") * F.col("quantity")), 2).alias("daily_revenue"),
        F.count("order_id").alias("order_count"),
    )
    .orderBy("order_date")
    # Add rolling 7-day average — useful for trend lines in the dashboard
    .withColumn(
        "rolling_7d_avg",
        F.round(F.avg("daily_revenue").over(rolling_window), 2)
    )
)

print("Gold — Daily Revenue (last 10 days shown):")
df_gold_daily.orderBy(F.col("order_date").desc()).show(10, truncate=False)

# COMMAND ----------

(
    df_gold_daily
    .write
    .format("delta")
    .mode("overwrite")
    .option("overwriteSchema", "true")
    .saveAsTable(GOLD_DAILY_TABLE)
)

print(f"Written: {GOLD_DAILY_TABLE}")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Step 6: Verify All Three Gold Tables

# COMMAND ----------

for table in [GOLD_REGION_TABLE, GOLD_PRODUCT_TABLE, GOLD_DAILY_TABLE]:
    count = spark.read.table(table).count()
    print(f"  {table:30s}: {count} rows")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Step 7: Cross-Check — Gold Revenue Must Match Silver Revenue
# MAGIC
# MAGIC This is a critical data quality check. The total revenue in each Gold table must
# MAGIC equal the total revenue in Silver (they're all derived from the same source).
# MAGIC If the numbers don't match, something is wrong with the aggregation logic.

# COMMAND ----------

silver_total = df_silver.agg(
    F.round(F.sum(F.col("price") * F.col("quantity")), 2).alias("total")
).collect()[0]["total"]

region_total = spark.read.table(GOLD_REGION_TABLE).agg(
    F.round(F.sum("total_revenue"), 2).alias("total")
).collect()[0]["total"]

product_total = spark.read.table(GOLD_PRODUCT_TABLE).agg(
    F.round(F.sum("total_revenue"), 2).alias("total")
).collect()[0]["total"]

daily_total = spark.read.table(GOLD_DAILY_TABLE).agg(
    F.round(F.sum("daily_revenue"), 2).alias("total")
).collect()[0]["total"]

print("=" * 50)
print("  GOLD LAYER — CROSS-CHECK REPORT")
print("=" * 50)
print(f"  Silver total revenue       : ${silver_total:>12,.2f}")
print(f"  Gold (by region) total     : ${region_total:>12,.2f}  {'✅' if abs(silver_total - region_total) < 1 else '❌ MISMATCH'}")
print(f"  Gold (by product) total    : ${product_total:>12,.2f}  {'✅' if abs(silver_total - product_total) < 1 else '❌ MISMATCH'}")
print(f"  Gold (daily) total         : ${daily_total:>12,.2f}  {'✅' if abs(silver_total - daily_total) < 1 else '❌ MISMATCH'}")
print("=" * 50)

# COMMAND ----------

# MAGIC %md
# MAGIC ## ✅ Gold Layer Complete
# MAGIC
# MAGIC **What you built:**
# MAGIC - `gold_sales_by_region` — revenue, orders, avg order value, revenue share % per region
# MAGIC - `gold_sales_by_product` — revenue, units sold, rank per product/category
# MAGIC - `gold_daily_revenue` — daily revenue trend with 7-day rolling average
# MAGIC
# MAGIC **Why Gold uses `overwrite` but Bronze/Silver use `append`:**
# MAGIC Bronze and Silver are *historical records* — every batch is added.
# MAGIC Gold is a *current snapshot* — it's always recomputed from the full Silver dataset.
# MAGIC Running Gold twice gives the same result (idempotent), which is the correct behaviour.
# MAGIC
# MAGIC **Next:** Run `04_dashboard` to visualise these Gold tables.
