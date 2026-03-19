# Databricks notebook source

# COMMAND ----------

# MAGIC %md
# MAGIC # 05 — Dashboard: E-Commerce Sales Analytics
# MAGIC
# MAGIC **What this notebook does:**
# MAGIC Renders interactive visualisations by querying the `vw_kpi_*` semantic layer views.
# MAGIC All business logic and metric definitions live in the views — this notebook only
# MAGIC selects, displays, and formats.
# MAGIC
# MAGIC **How Databricks visualisations work:**
# MAGIC When you call `display(dataframe)` or run a `%sql` cell, Databricks renders an
# MAGIC interactive table. Click the **chart icon (bar chart symbol)** at the bottom left
# MAGIC of the output to switch to a chart. Configure axes and chart type in the panel.
# MAGIC
# MAGIC **Charts in this dashboard:**
# MAGIC 1. Headline KPIs — Summary card
# MAGIC 2. Revenue by Region — Bar chart
# MAGIC 3. Revenue Share by Region — Pie chart
# MAGIC 4. Top 10 Products by Revenue — Horizontal bar chart
# MAGIC 5. Revenue by Category — Pie chart
# MAGIC 6. Daily Revenue Trend + 7-day Rolling Average — Line chart
# MAGIC 7. Order Status Breakdown — Bar chart
# MAGIC
# MAGIC ⚠️ **Run 03_gold_aggregation then 04_semantic_layer first** — this notebook only reads.

# COMMAND ----------

# MAGIC %md
# MAGIC ## Step 1: Verify Semantic Layer Views Exist

# COMMAND ----------

from pyspark.sql import functions as F

views = [
    "vw_kpi_sales_by_region",
    "vw_kpi_sales_by_product",
    "vw_kpi_sales_by_category",
    "vw_kpi_daily_revenue",
    "vw_kpi_order_status",
    "vw_kpi_summary",
]

print("Checking semantic layer views:")
all_ok = True
for view in views:
    try:
        spark.sql(f"SELECT 1 FROM {view} LIMIT 1").collect()
        print(f"  ✅  {view}")
    except Exception:
        print(f"  ❌  {view} — NOT FOUND. Run 04_semantic_layer first.")
        all_ok = False

if all_ok:
    print("\nAll views ready. Proceed to run dashboard cells.")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Chart 1: Headline KPI Summary Card
# MAGIC
# MAGIC A single-row summary of the pipeline's key numbers.
# MAGIC Run this cell — it prints a formatted text card, no chart configuration needed.

# COMMAND ----------

row = spark.sql("SELECT * FROM vw_kpi_summary").collect()[0]

print("=" * 56)
print("   E-COMMERCE PIPELINE — HEADLINE KPIs")
print("=" * 56)
print(f"   Total Revenue       : ${row['total_revenue']:>13,.2f}")
print(f"   Total Orders        : {row['total_orders']:>14,}")
print(f"   Avg Order Value     : ${row['avg_order_value']:>13,.2f}")
print(f"   Unique Customers    : {row['unique_customers']:>14,}")
print(f"   Unique Products     : {row['unique_products']:>14,}")
print(f"   Date Range          : {row['first_order_date']} → {row['last_order_date']}")
print(f"   Days of Data        : {row['days_of_data']:>14}")
print("=" * 56)

# COMMAND ----------

# MAGIC %md
# MAGIC ## Chart 2: Revenue by Region — Bar Chart
# MAGIC
# MAGIC **Chart settings (click the chart icon after running):**
# MAGIC - Chart type: **Bar**
# MAGIC - X axis: `region`
# MAGIC - Y axis: `total_revenue`
# MAGIC - Click **Apply**

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT region, total_revenue, order_count, avg_order_value, revenue_share_pct
# MAGIC FROM vw_kpi_sales_by_region
# MAGIC ORDER BY total_revenue DESC

# COMMAND ----------

# MAGIC %md
# MAGIC ## Chart 3: Revenue Share by Region — Pie Chart
# MAGIC
# MAGIC **Chart settings:**
# MAGIC - Chart type: **Pie**
# MAGIC - Keys: `region`
# MAGIC - Values: `revenue_share_pct`

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT region, revenue_share_pct
# MAGIC FROM vw_kpi_sales_by_region
# MAGIC ORDER BY revenue_share_pct DESC

# COMMAND ----------

# MAGIC %md
# MAGIC ## Chart 4: Top 10 Products by Revenue — Horizontal Bar Chart
# MAGIC
# MAGIC **Chart settings:**
# MAGIC - Chart type: **Bar** → check **Horizontal**
# MAGIC - X axis: `product`
# MAGIC - Y axis: `total_revenue`

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT revenue_rank, product, category, total_revenue, units_sold, avg_unit_price
# MAGIC FROM vw_kpi_sales_by_product
# MAGIC WHERE revenue_rank <= 10
# MAGIC ORDER BY revenue_rank

# COMMAND ----------

# MAGIC %md
# MAGIC ## Chart 5: Revenue by Category — Pie Chart
# MAGIC
# MAGIC **Chart settings:**
# MAGIC - Chart type: **Pie**
# MAGIC - Keys: `category`
# MAGIC - Values: `total_revenue`

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT category, total_revenue, units_sold, order_count, product_count, revenue_share_pct
# MAGIC FROM vw_kpi_sales_by_category
# MAGIC ORDER BY total_revenue DESC

# COMMAND ----------

# MAGIC %md
# MAGIC ## Chart 6: Daily Revenue Trend + 7-day Rolling Average — Line Chart
# MAGIC
# MAGIC **Chart settings:**
# MAGIC - Chart type: **Line**
# MAGIC - X axis: `order_date`
# MAGIC - Y axis: add both `daily_revenue` AND `rolling_7d_avg`
# MAGIC - This renders two lines — actual daily vs smoothed trend

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT order_date, day_name, is_weekend, daily_revenue, rolling_7d_avg, order_count
# MAGIC FROM vw_kpi_daily_revenue
# MAGIC ORDER BY order_date

# COMMAND ----------

# MAGIC %md
# MAGIC ## Chart 7: Order Status Breakdown — Bar Chart
# MAGIC
# MAGIC **Chart settings:**
# MAGIC - Chart type: **Bar**
# MAGIC - X axis: `status`
# MAGIC - Y axis: `order_count`
# MAGIC
# MAGIC A high `returned` percentage relative to `completed` is a business red flag.

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT status, order_count, total_revenue, avg_order_value, pct_of_orders
# MAGIC FROM vw_kpi_order_status
# MAGIC ORDER BY order_count DESC

# COMMAND ----------

# MAGIC %md
# MAGIC ## Bonus: Weekend vs Weekday Revenue
# MAGIC
# MAGIC Uses the `is_weekend` flag from `dim_date` — available because we built a proper
# MAGIC date dimension. This query would require a `DAYOFWEEK()` call on every row without the dim.

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT
# MAGIC   CASE WHEN is_weekend THEN 'Weekend' ELSE 'Weekday' END AS day_type,
# MAGIC   COUNT(order_date)               AS num_days,
# MAGIC   ROUND(SUM(daily_revenue), 2)    AS total_revenue,
# MAGIC   ROUND(AVG(daily_revenue), 2)    AS avg_daily_revenue,
# MAGIC   SUM(order_count)                AS total_orders
# MAGIC FROM vw_kpi_daily_revenue
# MAGIC GROUP BY is_weekend
# MAGIC ORDER BY is_weekend

# COMMAND ----------

# MAGIC %md
# MAGIC ## How to Save as a Databricks Dashboard
# MAGIC
# MAGIC 1. Notebook toolbar → **View** → **+ New Dashboard**
# MAGIC 2. Drag any cell outputs (charts) onto the dashboard canvas
# MAGIC 3. Resize and arrange
# MAGIC 4. Click **Present** for full-screen — take a screenshot for the blog
# MAGIC
# MAGIC ## ✅ Dashboard Complete
# MAGIC
# MAGIC **Full pipeline summary:**
# MAGIC
# MAGIC ```
# MAGIC AWS Lambda (Faker)  →  API Gateway
# MAGIC         ↓
# MAGIC   01_bronze_ingestion      → bronze_transactions (raw, append)
# MAGIC         ↓
# MAGIC   02_silver_transformation → silver_transactions (clean, deduped, PII-safe)
# MAGIC                            → silver_quarantine  (bad records)
# MAGIC         ↓
# MAGIC   03_gold_aggregation      → dim_date, dim_customer, dim_product, dim_region
# MAGIC                            → fact_orders (star schema)
# MAGIC         ↓
# MAGIC   04_semantic_layer        → vw_kpi_* (SQL views, semantic layer)
# MAGIC         ↓
# MAGIC   05_dashboard             → Charts & KPI cards
# MAGIC ```
