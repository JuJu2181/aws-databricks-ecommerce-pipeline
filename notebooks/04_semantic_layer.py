# Databricks notebook source

# COMMAND ----------

# MAGIC %md
# MAGIC # 04 — Semantic Layer: KPI Views
# MAGIC
# MAGIC **What is a semantic layer?**
# MAGIC A semantic layer sits between the physical data (fact/dim tables) and the consumers
# MAGIC of that data (dashboards, BI tools, analysts). It defines *business metrics* as
# MAGIC reusable SQL views so that:
# MAGIC - Every dashboard and query uses the **same definition** of "revenue" or "order count"
# MAGIC - Analysts query friendly view names (`vw_kpi_sales_by_region`) not raw table joins
# MAGIC - If the underlying schema changes, you fix it in the view — not in 20 dashboards
# MAGIC
# MAGIC **Why SQL `CREATE OR REPLACE VIEW` and not pre-computed Delta tables?**
# MAGIC - Views are **always fresh** — they re-query the fact/dim tables every time they're called
# MAGIC - Views have **zero storage cost** — no data duplication
# MAGIC - Views are the correct abstraction for a semantic layer — they express business logic,
# MAGIC   not physical storage
# MAGIC - For larger scale, you'd promote hot views to materialised tables; for CE + batch, views are ideal
# MAGIC
# MAGIC **Views built in this notebook:**
# MAGIC
# MAGIC | View | Business Question |
# MAGIC |---|---|
# MAGIC | `vw_kpi_sales_by_region` | Which regions drive the most revenue? |
# MAGIC | `vw_kpi_sales_by_product` | Which products sell the most? |
# MAGIC | `vw_kpi_sales_by_category` | Which categories contribute most revenue? |
# MAGIC | `vw_kpi_daily_revenue` | How does revenue trend over time? |
# MAGIC | `vw_kpi_order_status` | What is the return / pending rate? |
# MAGIC | `vw_kpi_summary` | What are the headline KPIs? |
# MAGIC
# MAGIC **Pattern used throughout this notebook:**
# MAGIC Each view uses a **CTE (Common Table Expression)** for clarity.
# MAGIC ```sql
# MAGIC WITH intermediate AS (
# MAGIC   SELECT ... FROM fact_orders JOIN dim_... ...
# MAGIC )
# MAGIC SELECT *, window_function() OVER (...) FROM intermediate
# MAGIC ```
# MAGIC CTEs split complex queries into named, readable steps — the same way we split
# MAGIC PySpark pipelines into multiple `withColumn` calls.

# COMMAND ----------

# MAGIC %md
# MAGIC ## Step 1: Verify the Star Schema Exists
# MAGIC
# MAGIC All six views depend on the tables built in `03_gold_aggregation`.
# MAGIC Confirm they exist before running the view creation cells.

# COMMAND ----------

required_tables = ["fact_orders", "dim_date", "dim_customer", "dim_product", "dim_region"]

for table in required_tables:
    try:
        count = spark.read.table(table).count()
        print(f"  ✅  {table:20s} — {count} rows")
    except Exception:
        print(f"  ❌  {table:20s} — NOT FOUND. Run 03_gold_aggregation first.")

# COMMAND ----------

# MAGIC %md
# MAGIC ## View 1: vw_kpi_sales_by_region
# MAGIC
# MAGIC **Business question:** Which regions drive the most revenue and how concentrated is it?
# MAGIC
# MAGIC **Design notes:**
# MAGIC - Joins `fact_orders` with `dim_region` to bring in the region name label
# MAGIC - `SUM(fo.revenue)` — uses the pre-computed `revenue` measure from the fact table
# MAGIC - `revenue_share_pct` — each region's share of total revenue. Uses a window function
# MAGIC   `SUM(...) OVER ()` (no PARTITION BY = window spans entire result set) to compute
# MAGIC   the grand total inline without a subquery
# MAGIC - `CROSS JOIN (SELECT SUM(revenue) ...)` pattern used inside CTE for portability

# COMMAND ----------

# MAGIC %sql
# MAGIC CREATE OR REPLACE VIEW vw_kpi_sales_by_region AS
# MAGIC WITH region_agg AS (
# MAGIC   SELECT
# MAGIC     dr.region,
# MAGIC     ROUND(SUM(fo.revenue), 2)        AS total_revenue,
# MAGIC     COUNT(fo.order_id)               AS order_count,
# MAGIC     ROUND(AVG(fo.revenue), 2)        AS avg_order_value
# MAGIC   FROM fact_orders fo
# MAGIC   JOIN dim_region dr ON fo.region_key = dr.region_key
# MAGIC   GROUP BY dr.region
# MAGIC ),
# MAGIC grand_total AS (
# MAGIC   SELECT SUM(total_revenue) AS all_revenue FROM region_agg
# MAGIC )
# MAGIC SELECT
# MAGIC   ra.region,
# MAGIC   ra.total_revenue,
# MAGIC   ra.order_count,
# MAGIC   ra.avg_order_value,
# MAGIC   ROUND(ra.total_revenue / gt.all_revenue * 100, 1) AS revenue_share_pct
# MAGIC FROM region_agg ra
# MAGIC CROSS JOIN grand_total gt
# MAGIC ORDER BY ra.total_revenue DESC

# COMMAND ----------

-- Verify: should return 5 rows (one per region)
SELECT * FROM vw_kpi_sales_by_region

# COMMAND ----------

# MAGIC %md
# MAGIC ## View 2: vw_kpi_sales_by_product
# MAGIC
# MAGIC **Business question:** Which products generate the most revenue and sell the most units?
# MAGIC
# MAGIC **Design notes:**
# MAGIC - `revenue_rank` uses `ROW_NUMBER() OVER (ORDER BY total_revenue DESC)` —
# MAGIC   assigns rank 1 to the highest-revenue product. Useful for "Top 10" filters.
# MAGIC - `avg_unit_price` is the average selling price per unit across all orders for that product

# COMMAND ----------

# MAGIC %sql
# MAGIC CREATE OR REPLACE VIEW vw_kpi_sales_by_product AS
# MAGIC WITH product_agg AS (
# MAGIC   SELECT
# MAGIC     dp.product,
# MAGIC     dp.category,
# MAGIC     ROUND(SUM(fo.revenue), 2)   AS total_revenue,
# MAGIC     SUM(fo.quantity)            AS units_sold,
# MAGIC     COUNT(fo.order_id)          AS order_count,
# MAGIC     ROUND(AVG(fo.price), 2)     AS avg_unit_price
# MAGIC   FROM fact_orders fo
# MAGIC   JOIN dim_product dp ON fo.product_key = dp.product_key
# MAGIC   GROUP BY dp.product, dp.category
# MAGIC )
# MAGIC SELECT
# MAGIC   ROW_NUMBER() OVER (ORDER BY total_revenue DESC) AS revenue_rank,
# MAGIC   product,
# MAGIC   category,
# MAGIC   total_revenue,
# MAGIC   units_sold,
# MAGIC   order_count,
# MAGIC   avg_unit_price
# MAGIC FROM product_agg
# MAGIC ORDER BY revenue_rank

# COMMAND ----------

# MAGIC %sql
# MAGIC -- Verify: should return 15 rows (one per product)
# MAGIC SELECT * FROM vw_kpi_sales_by_product

# COMMAND ----------

# MAGIC %md
# MAGIC ## View 3: vw_kpi_sales_by_category
# MAGIC
# MAGIC **Business question:** Which product categories contribute the most to revenue?
# MAGIC
# MAGIC **Design notes:**
# MAGIC - Groups by `category` (an attribute of `dim_product`) not by individual product
# MAGIC - `product_count` — how many distinct products are in this category
# MAGIC - This is a *roll-up* of the product view — less granular, higher level
# MAGIC - In a Snowflake schema, `category` would be a separate dim table; in our Star
# MAGIC   schema it's an attribute of `dim_product`, so we still get the same grouping

# COMMAND ----------

# MAGIC %sql
# MAGIC CREATE OR REPLACE VIEW vw_kpi_sales_by_category AS
# MAGIC WITH category_agg AS (
# MAGIC   SELECT
# MAGIC     dp.category,
# MAGIC     ROUND(SUM(fo.revenue), 2)        AS total_revenue,
# MAGIC     SUM(fo.quantity)                 AS units_sold,
# MAGIC     COUNT(fo.order_id)               AS order_count,
# MAGIC     COUNT(DISTINCT dp.product)       AS product_count
# MAGIC   FROM fact_orders fo
# MAGIC   JOIN dim_product dp ON fo.product_key = dp.product_key
# MAGIC   GROUP BY dp.category
# MAGIC ),
# MAGIC grand_total AS (
# MAGIC   SELECT SUM(total_revenue) AS all_revenue FROM category_agg
# MAGIC )
# MAGIC SELECT
# MAGIC   ca.category,
# MAGIC   ca.total_revenue,
# MAGIC   ca.units_sold,
# MAGIC   ca.order_count,
# MAGIC   ca.product_count,
# MAGIC   ROUND(ca.total_revenue / gt.all_revenue * 100, 1) AS revenue_share_pct
# MAGIC FROM category_agg ca
# MAGIC CROSS JOIN grand_total gt
# MAGIC ORDER BY ca.total_revenue DESC

# COMMAND ----------

# MAGIC %sql
# MAGIC -- Verify: should return 5 rows (Electronics, Accessories, Clothing, Fitness, Home)
# MAGIC SELECT * FROM vw_kpi_sales_by_category

# COMMAND ----------

# MAGIC %md
# MAGIC ## View 4: vw_kpi_daily_revenue
# MAGIC
# MAGIC **Business question:** How does daily revenue trend? What is the 7-day rolling average?
# MAGIC
# MAGIC **Design notes:**
# MAGIC - Joins `fact_orders` with `dim_date` to use `order_date` (already truncated to day)
# MAGIC - `rolling_7d_avg` uses a **window function over an aggregate** — the CTE trick is
# MAGIC   needed here: first aggregate to daily totals, then apply the window function in the
# MAGIC   outer SELECT. You cannot apply a window function directly over an aggregate in the
# MAGIC   same SELECT level — the CTE separates the two operations cleanly.
# MAGIC - `ROWS BETWEEN 6 PRECEDING AND CURRENT ROW` — includes the current row and the 6
# MAGIC   rows before it (7 total), ordered by date = a 7-day trailing average
# MAGIC - `day_name` and `is_weekend` from `dim_date` enable weekend analysis without joins

# COMMAND ----------

# MAGIC %sql
# MAGIC CREATE OR REPLACE VIEW vw_kpi_daily_revenue AS
# MAGIC WITH daily_agg AS (
# MAGIC   SELECT
# MAGIC     dd.order_date,
# MAGIC     dd.day_name,
# MAGIC     dd.is_weekend,
# MAGIC     ROUND(SUM(fo.revenue), 2) AS daily_revenue,
# MAGIC     COUNT(fo.order_id)        AS order_count
# MAGIC   FROM fact_orders fo
# MAGIC   JOIN dim_date dd ON fo.date_key = dd.date_key
# MAGIC   GROUP BY dd.order_date, dd.day_name, dd.is_weekend
# MAGIC )
# MAGIC SELECT
# MAGIC   order_date,
# MAGIC   day_name,
# MAGIC   is_weekend,
# MAGIC   daily_revenue,
# MAGIC   order_count,
# MAGIC   -- 7-day rolling average: current day + 6 preceding days
# MAGIC   ROUND(
# MAGIC     AVG(daily_revenue) OVER (
# MAGIC       ORDER BY order_date
# MAGIC       ROWS BETWEEN 6 PRECEDING AND CURRENT ROW
# MAGIC     ), 2
# MAGIC   ) AS rolling_7d_avg
# MAGIC FROM daily_agg
# MAGIC ORDER BY order_date

# COMMAND ----------

# MAGIC %sql
# MAGIC -- Verify: should return ~30 rows (one per day in the data range)
# MAGIC SELECT * FROM vw_kpi_daily_revenue ORDER BY order_date DESC LIMIT 10

# COMMAND ----------

# MAGIC %md
# MAGIC ## View 5: vw_kpi_order_status
# MAGIC
# MAGIC **Business question:** What percentage of orders are completed vs returned vs pending?
# MAGIC
# MAGIC **Design notes:**
# MAGIC - `status` is a *degenerate dimension* — stored directly in `fact_orders` (no dim table)
# MAGIC - High return or pending rates are business red flags; this view surfaces them clearly
# MAGIC - `pct_of_orders` uses `SUM(COUNT(*)) OVER ()` — a nested aggregate window function
# MAGIC   that computes the grand total order count across all statuses in one pass

# COMMAND ----------

# MAGIC %sql
# MAGIC CREATE OR REPLACE VIEW vw_kpi_order_status AS
# MAGIC WITH status_agg AS (
# MAGIC   SELECT
# MAGIC     status,
# MAGIC     COUNT(order_id)              AS order_count,
# MAGIC     ROUND(SUM(revenue), 2)       AS total_revenue,
# MAGIC     ROUND(AVG(revenue), 2)       AS avg_order_value
# MAGIC   FROM fact_orders
# MAGIC   GROUP BY status
# MAGIC ),
# MAGIC grand_total AS (
# MAGIC   SELECT SUM(order_count) AS all_orders FROM status_agg
# MAGIC )
# MAGIC SELECT
# MAGIC   sa.status,
# MAGIC   sa.order_count,
# MAGIC   sa.total_revenue,
# MAGIC   sa.avg_order_value,
# MAGIC   ROUND(sa.order_count / gt.all_orders * 100, 1) AS pct_of_orders
# MAGIC FROM status_agg sa
# MAGIC CROSS JOIN grand_total gt
# MAGIC ORDER BY sa.order_count DESC

# COMMAND ----------

# MAGIC %sql
# MAGIC -- Verify: should return 3 rows (completed, returned, pending)
# MAGIC SELECT * FROM vw_kpi_order_status

# COMMAND ----------

# MAGIC %md
# MAGIC ## View 6: vw_kpi_summary
# MAGIC
# MAGIC **Business question:** What are the headline pipeline KPIs in one place?
# MAGIC
# MAGIC **Design notes:**
# MAGIC - This is a *single-row summary view* — returns exactly one row with all top-level metrics
# MAGIC - Joins `fact_orders` with `dim_date` to get date range without extra computation
# MAGIC - `unique_customers` — distinct customer IDs, useful for customer acquisition tracking
# MAGIC - Dashboards typically pin this view's values to a "summary card" row at the top

# COMMAND ----------

# MAGIC %sql
# MAGIC CREATE OR REPLACE VIEW vw_kpi_summary AS
# MAGIC SELECT
# MAGIC   ROUND(SUM(fo.revenue), 2)          AS total_revenue,
# MAGIC   COUNT(fo.order_id)                 AS total_orders,
# MAGIC   ROUND(AVG(fo.revenue), 2)          AS avg_order_value,
# MAGIC   COUNT(DISTINCT fo.customer_id)     AS unique_customers,
# MAGIC   COUNT(DISTINCT fo.product_key)     AS unique_products,
# MAGIC   MIN(dd.order_date)                 AS first_order_date,
# MAGIC   MAX(dd.order_date)                 AS last_order_date,
# MAGIC   DATEDIFF(MAX(dd.order_date), MIN(dd.order_date)) + 1 AS days_of_data
# MAGIC FROM fact_orders fo
# MAGIC JOIN dim_date dd ON fo.date_key = dd.date_key

# COMMAND ----------

# MAGIC %sql
# MAGIC -- Verify: should return exactly 1 row
# MAGIC SELECT * FROM vw_kpi_summary

# COMMAND ----------

# MAGIC %md
# MAGIC ## Step 2: Verify All Views Exist and Return Data

# COMMAND ----------

views = [
    "vw_kpi_sales_by_region",
    "vw_kpi_sales_by_product",
    "vw_kpi_sales_by_category",
    "vw_kpi_daily_revenue",
    "vw_kpi_order_status",
    "vw_kpi_summary",
]

print("Semantic layer view validation:")
print("=" * 55)
for view in views:
    try:
        count = spark.sql(f"SELECT COUNT(*) AS n FROM {view}").collect()[0]["n"]
        print(f"  ✅  {view:35s} — {count} rows")
    except Exception as e:
        print(f"  ❌  {view:35s} — ERROR: {e}")
print("=" * 55)

# COMMAND ----------

# MAGIC %md
# MAGIC ## Step 3: Revenue Cross-Check
# MAGIC
# MAGIC All revenue-based views must produce the same total revenue as the fact table.
# MAGIC If any view returns a different total, there is a bug in the join or aggregation logic.

# COMMAND ----------

# MAGIC %sql
# MAGIC -- Total revenue comparison across all views
# MAGIC SELECT 'fact_orders (source)'      AS source, ROUND(SUM(revenue), 2) AS total_revenue FROM fact_orders
# MAGIC UNION ALL
# MAGIC SELECT 'vw_kpi_sales_by_region'    AS source, SUM(total_revenue)     AS total_revenue FROM vw_kpi_sales_by_region
# MAGIC UNION ALL
# MAGIC SELECT 'vw_kpi_sales_by_product'   AS source, SUM(total_revenue)     AS total_revenue FROM vw_kpi_sales_by_product
# MAGIC UNION ALL
# MAGIC SELECT 'vw_kpi_sales_by_category'  AS source, SUM(total_revenue)     AS total_revenue FROM vw_kpi_sales_by_category
# MAGIC UNION ALL
# MAGIC SELECT 'vw_kpi_daily_revenue'      AS source, SUM(daily_revenue)     AS total_revenue FROM vw_kpi_daily_revenue
# MAGIC UNION ALL
# MAGIC SELECT 'vw_kpi_summary'            AS source, total_revenue          AS total_revenue FROM vw_kpi_summary

# COMMAND ----------

# MAGIC %md
# MAGIC ## ✅ Semantic Layer Complete
# MAGIC
# MAGIC **What you built:**
# MAGIC
# MAGIC | View | Joins | Business Logic |
# MAGIC |---|---|---|
# MAGIC | `vw_kpi_sales_by_region` | fact + dim_region | Revenue, order count, avg order value, % share |
# MAGIC | `vw_kpi_sales_by_product` | fact + dim_product | Revenue, units, rank, avg price |
# MAGIC | `vw_kpi_sales_by_category` | fact + dim_product | Category roll-up with revenue share |
# MAGIC | `vw_kpi_daily_revenue` | fact + dim_date | Daily totals + 7-day rolling average |
# MAGIC | `vw_kpi_order_status` | fact only | Status breakdown with % |
# MAGIC | `vw_kpi_summary` | fact + dim_date | Single-row headline KPIs |
# MAGIC
# MAGIC **The full pipeline is now:**
# MAGIC ```
# MAGIC API Gateway (Lambda)
# MAGIC   → Bronze (raw)
# MAGIC     → Silver (clean, PII-safe)
# MAGIC       → Gold: dim_* + fact_orders (star schema)
# MAGIC         → Semantic layer: vw_kpi_* (SQL views)
# MAGIC           → Dashboard (05_dashboard)
# MAGIC ```
# MAGIC
# MAGIC **Next:** Run `05_dashboard` to build visualisations on top of these views.
