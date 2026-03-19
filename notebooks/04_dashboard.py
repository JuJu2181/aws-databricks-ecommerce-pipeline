# Databricks notebook source

# COMMAND ----------

# MAGIC %md
# MAGIC # 04 — Dashboard: E-Commerce Sales Analytics
# MAGIC
# MAGIC **What this notebook does:**
# MAGIC Queries the three Gold Delta tables and renders interactive visualisations using
# MAGIC Databricks' built-in chart features and the `display()` function.
# MAGIC
# MAGIC **How Databricks visualisations work:**
# MAGIC When you call `display(dataframe)`, Databricks renders an interactive table below
# MAGIC the cell. You can click the **chart icon (bar chart symbol)** on that output to
# MAGIC switch to a chart view. Chart type, axes, and groupings are configured via the UI —
# MAGIC no extra chart library needed on Community Edition.
# MAGIC
# MAGIC **Charts in this dashboard:**
# MAGIC 1. Revenue by Region — Bar chart
# MAGIC 2. Top 10 Products by Revenue — Horizontal bar chart
# MAGIC 3. Revenue by Category — Pie chart
# MAGIC 4. Daily Revenue Trend + 7-day rolling average — Line chart
# MAGIC 5. Summary KPI card — Plain text metrics
# MAGIC
# MAGIC ⚠️ **Run `03_gold_aggregation` first** — this notebook only reads, it doesn't build.

# COMMAND ----------

# MAGIC %md
# MAGIC ## Step 1: Verify Gold Tables Exist

# COMMAND ----------

from pyspark.sql import functions as F

GOLD_REGION_TABLE  = "gold_sales_by_region"
GOLD_PRODUCT_TABLE = "gold_sales_by_product"
GOLD_DAILY_TABLE   = "gold_daily_revenue"
SILVER_TABLE_NAME  = "silver_transactions"

# Confirm all tables are accessible before running the dashboard
for table in [GOLD_REGION_TABLE, GOLD_PRODUCT_TABLE, GOLD_DAILY_TABLE, SILVER_TABLE_NAME]:
    try:
        count = spark.read.table(table).count()
        print(f"  ✅  {table:30s} — {count} rows")
    except Exception as e:
        print(f"  ❌  {table:30s} — NOT FOUND. Run 03_gold_aggregation first.")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Step 2: Summary KPI Metrics
# MAGIC
# MAGIC Before any charts, print a text summary card with the headline numbers.
# MAGIC This is the equivalent of the "executive summary" row at the top of a BI dashboard.

# COMMAND ----------

df_region  = spark.read.table(GOLD_REGION_TABLE)
df_product = spark.read.table(GOLD_PRODUCT_TABLE)
df_daily   = spark.read.table(GOLD_DAILY_TABLE)
df_silver  = spark.read.table(SILVER_TABLE_NAME)

# Aggregate summary numbers
total_revenue  = df_region.agg(F.sum("total_revenue")).collect()[0][0]
total_orders   = df_region.agg(F.sum("order_count")).collect()[0][0]
avg_order_val  = round(total_revenue / total_orders, 2) if total_orders else 0
total_products = df_product.count()
date_range     = df_daily.agg(
    F.min("order_date").alias("from_date"),
    F.max("order_date").alias("to_date")
).collect()[0]

# Quarantine rate
total_bronze = spark.sql("SELECT COUNT(*) FROM bronze_transactions").collect()[0][0]
total_silver_rows = df_silver.count()
pass_rate = round((total_silver_rows / total_bronze) * 100, 1) if total_bronze else 0

print("=" * 52)
print("   E-COMMERCE PIPELINE — DASHBOARD SUMMARY")
print("=" * 52)
print(f"   Total Revenue       : ${total_revenue:>12,.2f}")
print(f"   Total Orders        : {total_orders:>13,}")
print(f"   Avg Order Value     : ${avg_order_val:>12,.2f}")
print(f"   Products Tracked    : {total_products:>13}")
print(f"   Date Range          : {date_range['from_date']} → {date_range['to_date']}")
print(f"   Data Quality (pass) : {pass_rate:>12}%")
print("=" * 52)

# COMMAND ----------

# MAGIC %md
# MAGIC ## Chart 1: Revenue by Region — Bar Chart
# MAGIC
# MAGIC **How to turn this into a bar chart in Databricks:**
# MAGIC 1. Run this cell — you'll see a table output
# MAGIC 2. Click the **chart icon** (bar chart symbol) at the bottom left of the output
# MAGIC 3. In the chart settings panel on the right:
# MAGIC    - Chart type: **Bar**
# MAGIC    - X axis: `region`
# MAGIC    - Y axis: `total_revenue`
# MAGIC    - Group by: (leave empty)
# MAGIC 4. Click **Apply** — the bar chart appears

# COMMAND ----------

display(
    spark.read.table(GOLD_REGION_TABLE)
    .select("region", "total_revenue", "order_count", "avg_order_value", "revenue_share_pct")
    .orderBy(F.col("total_revenue").desc())
)

# COMMAND ----------

# MAGIC %md
# MAGIC ## Chart 2: Top 10 Products by Revenue — Bar Chart
# MAGIC
# MAGIC **Chart settings:**
# MAGIC - Chart type: **Bar**
# MAGIC - X axis: `product`
# MAGIC - Y axis: `total_revenue`
# MAGIC - Check "Horizontal" to make it a horizontal bar chart (easier to read product names)

# COMMAND ----------

display(
    spark.read.table(GOLD_PRODUCT_TABLE)
    .filter(F.col("revenue_rank") <= 10)  # Top 10 only
    .select("revenue_rank", "product", "category", "total_revenue", "units_sold")
    .orderBy("revenue_rank")
)

# COMMAND ----------

# MAGIC %md
# MAGIC ## Chart 3: Revenue by Category — Pie Chart
# MAGIC
# MAGIC **Chart settings:**
# MAGIC - Chart type: **Pie**
# MAGIC - Keys: `category`
# MAGIC - Values: `total_revenue`

# COMMAND ----------

display(
    spark.read.table(GOLD_PRODUCT_TABLE)
    .groupBy("category")
    .agg(F.round(F.sum("total_revenue"), 2).alias("total_revenue"))
    .orderBy(F.col("total_revenue").desc())
)

# COMMAND ----------

# MAGIC %md
# MAGIC ## Chart 4: Daily Revenue Trend — Line Chart
# MAGIC
# MAGIC This shows both the raw daily revenue and the 7-day rolling average on the same chart.
# MAGIC The rolling average smooths out day-to-day volatility to reveal the underlying trend.
# MAGIC
# MAGIC **Chart settings:**
# MAGIC - Chart type: **Line**
# MAGIC - X axis: `order_date`
# MAGIC - Y axis: `daily_revenue` AND `rolling_7d_avg` (add both)
# MAGIC - This gives you two lines — actual vs smoothed trend

# COMMAND ----------

display(
    spark.read.table(GOLD_DAILY_TABLE)
    .select("order_date", "daily_revenue", "rolling_7d_avg", "order_count")
    .orderBy("order_date")
)

# COMMAND ----------

# MAGIC %md
# MAGIC ## Chart 5: Order Volume by Status — Bar Chart
# MAGIC
# MAGIC Shows the breakdown of completed vs returned vs pending orders.
# MAGIC High return rates might indicate product quality issues.
# MAGIC
# MAGIC **Chart settings:**
# MAGIC - Chart type: **Bar**
# MAGIC - X axis: `status`
# MAGIC - Y axis: `order_count`

# COMMAND ----------

display(
    df_silver
    .groupBy("status")
    .agg(
        F.count("order_id").alias("order_count"),
        F.round(F.sum(F.col("price") * F.col("quantity")), 2).alias("revenue")
    )
    .orderBy(F.col("order_count").desc())
)

# COMMAND ----------

# MAGIC %md
# MAGIC ## Chart 6: Revenue Share % by Region — Pie Chart
# MAGIC
# MAGIC **Chart settings:**
# MAGIC - Chart type: **Pie**
# MAGIC - Keys: `region`
# MAGIC - Values: `revenue_share_pct`

# COMMAND ----------

display(
    spark.read.table(GOLD_REGION_TABLE)
    .select("region", "revenue_share_pct")
    .orderBy(F.col("revenue_share_pct").desc())
)

# COMMAND ----------

# MAGIC %md
# MAGIC ## SQL Queries — Alternative Way to Query Gold Tables
# MAGIC
# MAGIC Because the Gold tables are registered in the Hive metastore, you can also query
# MAGIC them directly with `%sql` cells — no Python needed. This is useful for ad-hoc
# MAGIC analysis and is closer to how BI tools like Tableau or Power BI would query them.

# COMMAND ----------

# MAGIC %sql
# MAGIC -- Top 5 regions by revenue
# MAGIC SELECT region, total_revenue, order_count, revenue_share_pct
# MAGIC FROM gold_sales_by_region
# MAGIC ORDER BY total_revenue DESC

# COMMAND ----------

# MAGIC %sql
# MAGIC -- Top 10 products
# MAGIC SELECT revenue_rank, product, category, total_revenue, units_sold
# MAGIC FROM gold_sales_by_product
# MAGIC WHERE revenue_rank <= 10
# MAGIC ORDER BY revenue_rank

# COMMAND ----------

# MAGIC %sql
# MAGIC -- Daily revenue for the last 7 days
# MAGIC SELECT order_date, daily_revenue, rolling_7d_avg
# MAGIC FROM gold_daily_revenue
# MAGIC ORDER BY order_date DESC
# MAGIC LIMIT 7

# COMMAND ----------

# MAGIC %md
# MAGIC ## ✅ Dashboard Complete
# MAGIC
# MAGIC **What you built:**
# MAGIC - KPI summary card (revenue, orders, avg order value, data quality %)
# MAGIC - Bar chart: Revenue by region
# MAGIC - Bar chart: Top 10 products by revenue
# MAGIC - Pie chart: Revenue by category
# MAGIC - Line chart: Daily revenue trend + 7-day rolling average
# MAGIC - Bar chart: Order volume by status
# MAGIC - Pie chart: Regional revenue share
# MAGIC - SQL cells for ad-hoc querying
# MAGIC
# MAGIC **How to save charts as a Databricks Dashboard:**
# MAGIC 1. In the notebook toolbar, click **View** → **+ New Dashboard**
# MAGIC 2. Drag any cell outputs onto the dashboard canvas
# MAGIC 3. Resize and arrange as you like
# MAGIC 4. Click **Present** to view it in full screen
# MAGIC
# MAGIC **Next:** Day 5 — hardening (error handling, scheduling, README, blog)
