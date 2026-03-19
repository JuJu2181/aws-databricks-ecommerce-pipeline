# Databricks notebook source

# COMMAND ----------

# MAGIC %md
# MAGIC # 05 — Dashboard: E-Commerce Sales Analytics
# MAGIC
# MAGIC **What this notebook does:**
# MAGIC Renders a Seaborn-powered dashboard by querying the `vw_kpi_*` semantic layer views.
# MAGIC All business logic and metric definitions live in those views — this notebook only
# MAGIC fetches data and visualises it.
# MAGIC
# MAGIC **Charts in this dashboard:**
# MAGIC 1. Headline KPIs — Dark summary card
# MAGIC 2. Revenue by Region — Bar chart with annotations
# MAGIC 3. Revenue Share by Region — Donut chart
# MAGIC 4. Top 10 Products by Revenue — Horizontal bar chart
# MAGIC 5. Revenue by Category — Donut chart
# MAGIC 6. Daily Revenue Trend + 7-day Rolling Average — Area + line chart
# MAGIC 7. Order Status Breakdown — Colour-coded bar chart
# MAGIC 8. Weekend vs Weekday Revenue — Side-by-side comparison bars
# MAGIC
# MAGIC ⚠️ **Run 03_gold_aggregation then 04_semantic_layer first** — this notebook only reads.

# COMMAND ----------

# MAGIC %md
# MAGIC ## Step 1: Imports & Seaborn Dashboard Theme

# COMMAND ----------

import matplotlib.pyplot as plt
import matplotlib.ticker as mticker
import seaborn as sns
import pandas as pd
import numpy as np
import warnings
warnings.filterwarnings("ignore")

# ── Colour system ──────────────────────────────────────────────────────────
CARD_BG   = "#0F172A"   # slate-900  — dark KPI card background
PAGE_BG   = "#F8FAFC"   # slate-50   — chart area background
PRIMARY   = "#818CF8"   # indigo-400 — primary bars / lines
SECONDARY = "#34D399"   # emerald-400 — secondary / rolling avg lines
WARN      = "#FBBF24"   # amber-400  — pending status
DANGER    = "#F87171"   # red-400    — returned status
TEXT_DARK = "#1E293B"   # slate-800  — axis titles, headings
TEXT_MED  = "#475569"   # slate-600  — tick labels, subtitles
TEXT_LITE = "#CBD5E1"   # slate-300  — text on dark backgrounds

# 6-stop categorical palette — accessible & visually distinct
CAT6 = ["#818CF8", "#34D399", "#FBBF24", "#F87171", "#60A5FA", "#A78BFA"]

# ── Global seaborn theme ───────────────────────────────────────────────────
sns.set_theme(
    style="ticks",
    font_scale=1.05,
    rc={
        "figure.facecolor":  PAGE_BG,
        "axes.facecolor":    "white",
        "axes.edgecolor":    "#E2E8F0",
        "axes.linewidth":    0.8,
        "axes.spines.top":   False,
        "axes.spines.right": False,
        "grid.color":        "#F1F5F9",
        "grid.linewidth":    0.8,
        "axes.titlesize":    13,
        "axes.titleweight":  "bold",
        "axes.labelsize":    11,
        "axes.labelcolor":   TEXT_MED,
        "xtick.labelsize":   10,
        "ytick.labelsize":   10,
        "xtick.color":       TEXT_MED,
        "ytick.color":       TEXT_MED,
        "legend.frameon":    False,
        "legend.fontsize":   10,
    },
)

print("✅  Seaborn", sns.__version__, "ready — modern-ticks theme loaded")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Step 2: Verify Semantic Layer Views

# COMMAND ----------

VIEWS = [
    "vw_kpi_sales_by_region",
    "vw_kpi_sales_by_product",
    "vw_kpi_sales_by_category",
    "vw_kpi_daily_revenue",
    "vw_kpi_order_status",
    "vw_kpi_summary",
]

all_ok = True
for v in VIEWS:
    try:
        spark.sql(f"SELECT 1 FROM {v} LIMIT 1").collect()
        print(f"  ✅  {v}")
    except Exception:
        print(f"  ❌  {v} — NOT FOUND. Run 04_semantic_layer first.")
        all_ok = False

if all_ok:
    print("\nAll views ready — run the chart cells below ▶")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Chart 1: Headline KPI Card
# MAGIC
# MAGIC A dark banner card showing the six headline numbers.
# MAGIC No axes — pure matplotlib text layout over a slate-900 background.

# COMMAND ----------

row = spark.sql("SELECT * FROM vw_kpi_summary").collect()[0]

fig, ax = plt.subplots(figsize=(12, 2.8))
fig.patch.set_facecolor(CARD_BG)
ax.set_facecolor(CARD_BG)
ax.set_xlim(0, 6)
ax.set_ylim(0, 1)
ax.axis("off")

# Title banner
ax.text(3, 0.93, "E-COMMERCE PIPELINE — HEADLINE KPIs",
        ha="center", va="center", fontsize=10.5, fontweight="bold", color=TEXT_LITE)

# Six KPI tiles
kpis = [
    ("Total Revenue",    f"${row['total_revenue']:,.0f}"),
    ("Total Orders",     f"{row['total_orders']:,}"),
    ("Avg Order Value",  f"${row['avg_order_value']:.2f}"),
    ("Unique Customers", f"{row['unique_customers']:,}"),
    ("Unique Products",  f"{row['unique_products']:,}"),
    ("Days of Data",     str(row['days_of_data'])),
]
for i, (label, value) in enumerate(kpis):
    x = i + 0.5
    ax.text(x, 0.60, value, ha="center", va="center",
            fontsize=17, fontweight="bold", color=PRIMARY)
    ax.text(x, 0.28, label, ha="center", va="center",
            fontsize=8.5, color="#94A3B8")

# Date range footer
date_range = f"Date range: {row['first_order_date']}  →  {row['last_order_date']}"
ax.text(3, 0.06, date_range, ha="center", va="center",
        fontsize=8, color="#64748B")

plt.tight_layout()
display(fig)
plt.close(fig)

# COMMAND ----------

# MAGIC %md
# MAGIC ## Chart 2: Revenue by Region — Bar Chart
# MAGIC
# MAGIC Each bar is annotated with the absolute revenue amount and its percentage share.

# COMMAND ----------

df = spark.sql("""
    SELECT region, total_revenue, revenue_share_pct
    FROM vw_kpi_sales_by_region
    ORDER BY total_revenue DESC
""").toPandas()

fig, ax = plt.subplots(figsize=(9, 4.5))
sns.barplot(data=df, x="region", y="total_revenue",
            palette=CAT6[:len(df)], ax=ax)

max_rev = df["total_revenue"].max()
for i, (rev, share) in enumerate(zip(df["total_revenue"], df["revenue_share_pct"])):
    ax.text(i, rev + max_rev * 0.012,
            f"${rev:,.0f}\n({share:.1f}%)",
            ha="center", va="bottom", fontsize=9, color=TEXT_MED)

ax.set_title("Revenue by Region")
ax.set_xlabel("Region")
ax.set_ylabel("Total Revenue ($)")
ax.set_ylim(0, max_rev * 1.20)
ax.yaxis.set_major_formatter(mticker.FuncFormatter(lambda x, _: f"${x:,.0f}"))
sns.despine()
plt.tight_layout()
display(fig)
plt.close(fig)

# COMMAND ----------

# MAGIC %md
# MAGIC ## Chart 3: Revenue Share by Region — Donut Chart
# MAGIC
# MAGIC A donut (hollow pie) chart — the hole draws the eye to the proportions.

# COMMAND ----------

df = spark.sql("""
    SELECT region, revenue_share_pct
    FROM vw_kpi_sales_by_region
    ORDER BY revenue_share_pct DESC
""").toPandas()

fig, ax = plt.subplots(figsize=(7, 5))
fig.patch.set_facecolor(PAGE_BG)

wedges, texts, autotexts = ax.pie(
    df["revenue_share_pct"],
    labels=df["region"],
    autopct="%1.1f%%",
    colors=CAT6[:len(df)],
    startangle=90,
    pctdistance=0.78,
    wedgeprops=dict(width=0.5, edgecolor="white", linewidth=2),
)
for t in autotexts:
    t.set_fontsize(9)
    t.set_color("white")
    t.set_fontweight("bold")
for t in texts:
    t.set_fontsize(10)
    t.set_color(TEXT_DARK)

ax.text(0, 0, "Revenue\nShare", ha="center", va="center",
        fontsize=10, color=TEXT_MED)
ax.set_title("Revenue Share by Region", pad=16)

plt.tight_layout()
display(fig)
plt.close(fig)

# COMMAND ----------

# MAGIC %md
# MAGIC ## Chart 4: Top 10 Products by Revenue — Horizontal Bar Chart
# MAGIC
# MAGIC Bars sorted ascending so the highest-revenue product appears at the top.
# MAGIC Each bar is annotated with revenue and units sold.
# MAGIC Colour gradient uses the seaborn `mako` sequential palette.

# COMMAND ----------

df = spark.sql("""
    SELECT product, category, total_revenue, units_sold
    FROM vw_kpi_sales_by_product
    WHERE revenue_rank <= 10
    ORDER BY total_revenue ASC
""").toPandas()

fig, ax = plt.subplots(figsize=(9, 5.5))
sns.barplot(data=df, x="total_revenue", y="product",
            palette=sns.color_palette("mako", len(df)), ax=ax)

max_rev = df["total_revenue"].max()
for i, (rev, units) in enumerate(zip(df["total_revenue"], df["units_sold"])):
    ax.text(rev + max_rev * 0.008, i,
            f"${rev:,.0f}  ({units} units)",
            va="center", fontsize=8.5, color=TEXT_MED)

ax.set_title("Top 10 Products by Revenue")
ax.set_xlabel("Total Revenue ($)")
ax.set_ylabel("")
ax.set_xlim(0, max_rev * 1.30)
ax.xaxis.set_major_formatter(mticker.FuncFormatter(lambda x, _: f"${x:,.0f}"))
sns.despine()
plt.tight_layout()
display(fig)
plt.close(fig)

# COMMAND ----------

# MAGIC %md
# MAGIC ## Chart 5: Revenue by Category — Donut Chart
# MAGIC
# MAGIC Category-level roll-up — one level above the product view.

# COMMAND ----------

df = spark.sql("""
    SELECT category, total_revenue, revenue_share_pct
    FROM vw_kpi_sales_by_category
    ORDER BY total_revenue DESC
""").toPandas()

fig, ax = plt.subplots(figsize=(7, 5))
fig.patch.set_facecolor(PAGE_BG)

wedges, texts, autotexts = ax.pie(
    df["total_revenue"],
    labels=df["category"],
    autopct="%1.1f%%",
    colors=CAT6[:len(df)],
    startangle=140,
    pctdistance=0.78,
    wedgeprops=dict(width=0.5, edgecolor="white", linewidth=2),
)
for t in autotexts:
    t.set_fontsize(9)
    t.set_color("white")
    t.set_fontweight("bold")
for t in texts:
    t.set_fontsize(10)
    t.set_color(TEXT_DARK)

ax.text(0, 0, "Revenue\nby Category", ha="center", va="center",
        fontsize=9.5, color=TEXT_MED)
ax.set_title("Revenue by Category (% share)", pad=16)

plt.tight_layout()
display(fig)
plt.close(fig)

# COMMAND ----------

# MAGIC %md
# MAGIC ## Chart 6: Daily Revenue Trend + 7-day Rolling Average
# MAGIC
# MAGIC - **Shaded area** (indigo) — actual daily revenue
# MAGIC - **Dashed line** (emerald) — 7-day rolling average, pre-computed in the semantic view
# MAGIC
# MAGIC The rolling average smooths out day-of-week variance so the underlying trend is clear.

# COMMAND ----------

df = spark.sql("""
    SELECT order_date, daily_revenue, rolling_7d_avg
    FROM vw_kpi_daily_revenue
    ORDER BY order_date
""").toPandas()
df["order_date"] = pd.to_datetime(df["order_date"])

fig, ax = plt.subplots(figsize=(12, 4.5))

# Shaded fill under the daily revenue curve
ax.fill_between(df["order_date"], df["daily_revenue"],
                alpha=0.12, color=PRIMARY)

sns.lineplot(data=df, x="order_date", y="daily_revenue",
             color=PRIMARY, linewidth=1.3, label="Daily Revenue", ax=ax)
sns.lineplot(data=df, x="order_date", y="rolling_7d_avg",
             color=SECONDARY, linewidth=2.2, linestyle="--",
             label="7-day Rolling Avg", ax=ax)

ax.set_title("Daily Revenue Trend + 7-day Rolling Average")
ax.set_xlabel("Date")
ax.set_ylabel("Revenue ($)")
ax.yaxis.set_major_formatter(mticker.FuncFormatter(lambda x, _: f"${x:,.0f}"))
ax.legend(loc="upper left")
fig.autofmt_xdate(rotation=30)
sns.despine()
plt.tight_layout()
display(fig)
plt.close(fig)

# COMMAND ----------

# MAGIC %md
# MAGIC ## Chart 7: Order Status Breakdown
# MAGIC
# MAGIC Bars colour-coded by business meaning:
# MAGIC - **Emerald** = completed  (healthy)
# MAGIC - **Amber**   = pending    (neutral)
# MAGIC - **Red**     = returned   (flag for investigation)

# COMMAND ----------

df = spark.sql("""
    SELECT status, order_count, pct_of_orders
    FROM vw_kpi_order_status
    ORDER BY order_count DESC
""").toPandas()

STATUS_COLORS = {"completed": SECONDARY, "pending": WARN, "returned": DANGER}
colors = [STATUS_COLORS.get(s, PRIMARY) for s in df["status"]]

fig, ax = plt.subplots(figsize=(7, 4))
sns.barplot(data=df, x="status", y="order_count", palette=colors, ax=ax)

max_cnt = df["order_count"].max()
for i, (cnt, pct) in enumerate(zip(df["order_count"], df["pct_of_orders"])):
    ax.text(i, cnt + max_cnt * 0.012,
            f"{cnt:,}\n({pct:.1f}%)",
            ha="center", va="bottom", fontsize=9, color=TEXT_MED)

ax.set_title("Order Status Breakdown")
ax.set_xlabel("Status")
ax.set_ylabel("Number of Orders")
ax.set_ylim(0, max_cnt * 1.22)
sns.despine()
plt.tight_layout()
display(fig)
plt.close(fig)

# COMMAND ----------

# MAGIC %md
# MAGIC ## Chart 8: Weekend vs Weekday Revenue
# MAGIC
# MAGIC Uses the `is_weekend` flag baked into `dim_date` — no `DAYOFWEEK()` expression needed.
# MAGIC
# MAGIC **Left panel:** average daily revenue. **Right panel:** total order count.

# COMMAND ----------

df = spark.sql("""
    SELECT
        CASE WHEN is_weekend THEN 'Weekend' ELSE 'Weekday' END AS day_type,
        ROUND(AVG(daily_revenue), 2) AS avg_daily_revenue,
        SUM(order_count)             AS total_orders
    FROM vw_kpi_daily_revenue
    GROUP BY is_weekend
    ORDER BY is_weekend
""").toPandas()

fig, axes = plt.subplots(1, 2, figsize=(10, 4))
fig.patch.set_facecolor(PAGE_BG)

# Left: avg daily revenue
sns.barplot(data=df, x="day_type", y="avg_daily_revenue",
            palette=[PRIMARY, SECONDARY], ax=axes[0])
for i, v in enumerate(df["avg_daily_revenue"]):
    axes[0].text(i, v + df["avg_daily_revenue"].max() * 0.012,
                 f"${v:,.0f}", ha="center", va="bottom",
                 fontsize=10, fontweight="bold", color=TEXT_MED)
axes[0].set_title("Avg Daily Revenue")
axes[0].set_xlabel("")
axes[0].set_ylabel("Avg Revenue per Day ($)")
axes[0].set_ylim(0, df["avg_daily_revenue"].max() * 1.22)
axes[0].yaxis.set_major_formatter(mticker.FuncFormatter(lambda x, _: f"${x:,.0f}"))

# Right: total orders
sns.barplot(data=df, x="day_type", y="total_orders",
            palette=[PRIMARY, SECONDARY], ax=axes[1])
for i, v in enumerate(df["total_orders"]):
    axes[1].text(i, v + df["total_orders"].max() * 0.012,
                 f"{v:,}", ha="center", va="bottom",
                 fontsize=10, fontweight="bold", color=TEXT_MED)
axes[1].set_title("Total Orders")
axes[1].set_xlabel("")
axes[1].set_ylabel("Number of Orders")
axes[1].set_ylim(0, df["total_orders"].max() * 1.22)

sns.despine()
fig.suptitle("Weekend vs Weekday Comparison", fontsize=14,
             fontweight="bold", color=TEXT_DARK, y=1.03)
plt.tight_layout()
display(fig)
plt.close(fig)

# COMMAND ----------

# MAGIC %md
# MAGIC ## ✅ Dashboard Complete
# MAGIC
# MAGIC **Full pipeline summary:**
# MAGIC
# MAGIC ```
# MAGIC AWS Lambda (Faker)  →  API Gateway
# MAGIC         ↓
# MAGIC   01_bronze_ingestion      → bronze_transactions   (raw, append)
# MAGIC         ↓
# MAGIC   02_silver_transformation → silver_transactions   (clean, deduped, PII-safe)
# MAGIC                            → silver_quarantine     (bad records)
# MAGIC         ↓
# MAGIC   03_gold_aggregation      → dim_date, dim_customer, dim_product, dim_region
# MAGIC                            → fact_orders           (star schema)
# MAGIC         ↓
# MAGIC   04_semantic_layer        → vw_kpi_*              (SQL views, semantic layer)
# MAGIC         ↓
# MAGIC   05_dashboard             → Seaborn charts + KPI card
# MAGIC ```
# MAGIC
# MAGIC **How to save as a Databricks Dashboard:**
# MAGIC 1. Notebook toolbar → **View** → **+ New Dashboard**
# MAGIC 2. Drag cell outputs onto the canvas
# MAGIC 3. Click **Present** for full-screen — screenshot for your blog/portfolio
