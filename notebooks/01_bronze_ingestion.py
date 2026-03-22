# Databricks notebook source

# COMMAND ----------

# MAGIC %md
# MAGIC # 01 — Bronze Layer: Raw Ingestion
# MAGIC
# MAGIC **What is the Bronze layer?**
# MAGIC In the Medallion Architecture, Bronze is the *raw landing zone*. The rule is simple:
# MAGIC **store data exactly as it arrived — no transformations, no cleaning.** This gives you
# MAGIC a permanent audit trail so you can always re-process from the original source.
# MAGIC
# MAGIC **What this notebook does:**
# MAGIC 1. Calls the API Gateway endpoint (our synthetic e-commerce data source)
# MAGIC 2. Converts the JSON response into a Spark DataFrame
# MAGIC 3. Adds ingestion metadata columns (`_ingested_at`, `_source`, `_batch_id`)
# MAGIC 4. Appends the raw records to a Bronze Delta table on DBFS
# MAGIC
# MAGIC **Key concepts you'll learn:**
# MAGIC - `spark.createDataFrame()` — create a DataFrame from Python objects
# MAGIC - `withColumn()` — add or transform a column
# MAGIC - `.write.format("delta").mode("append")` — write data as Delta Lake format
# MAGIC - Why we use `append` mode (not `overwrite`) for incremental data

# COMMAND ----------

# MAGIC %md
# MAGIC ## Step 1: Configuration
# MAGIC
# MAGIC We define all variables at the top of the notebook so they're easy to find and change.
# MAGIC `API_ENDPOINT` — the URL Terraform deployed for us.
# MAGIC `BRONZE_TABLE_NAME` — the name for the managed Delta table in the Hive metastore.
# MAGIC Using a table name (via `saveAsTable`) instead of a raw DBFS path is the recommended
# MAGIC Databricks approach — it avoids DBFS root permission issues and lets you query the
# MAGIC table by name in SQL cells from any notebook.
# MAGIC `BATCH_SIZE` — how many records to pull per run (simulate a batch load).

# COMMAND ----------

import time
import uuid
import requests
from datetime import datetime

from pyspark.sql import functions as F
from pyspark.sql.types import (
    StructType, StructField,
    StringType, IntegerType, DoubleType
)

# ── Update this with your API Gateway URL ──────────────────────────────────────
API_ENDPOINT = "https://0qxsqkh6ig.execute-api.us-east-1.amazonaws.com/transactions"

# Managed Delta table name — stored in the Hive metastore, not a raw DBFS path.
# This avoids the "Public DBFS root is disabled" error in Databricks workspaces.
BRONZE_TABLE_NAME = "bronze_transactions"

# How many records to pull per run — increase this for load testing later
BATCH_SIZE = 500

# A unique ID for this run — useful for debugging which batch a record came from
BATCH_ID = str(uuid.uuid4())

print(f"Batch ID    : {BATCH_ID}")
print(f"Batch size  : {BATCH_SIZE} records")
print(f"Target table: {BRONZE_TABLE_NAME}")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Step 2: Call the API and Fetch Raw JSON
# MAGIC
# MAGIC **Why `requests.get()`?**
# MAGIC Databricks notebooks run on a JVM-based cluster, but Python cells have full access to
# MAGIC Python's standard library and installable packages. `requests` is pre-installed on
# MAGIC Databricks clusters, so no `%pip install` needed here.
# MAGIC
# MAGIC **Production hardening: retry with exponential backoff**
# MAGIC Lambda functions can cold-start (first invocation after idle takes 1–3 s extra).
# MAGIC Rather than letting a single transient error fail the entire pipeline run, we retry
# MAGIC up to 3 times with wait intervals of 2 s → 4 s → 8 s before raising a hard failure.
# MAGIC This pattern is standard in any production data pipeline.
# MAGIC
# MAGIC **What the API returns:**
# MAGIC ```json
# MAGIC {
# MAGIC   "record_count": 500,
# MAGIC   "generated_at": "2026-03-19T10:00:00",
# MAGIC   "transactions": [ { ...record... }, { ...record... } ]
# MAGIC }
# MAGIC ```
# MAGIC We only need the `transactions` list for our DataFrame.
# MAGIC
# MAGIC **Retry strategy:**
# MAGIC Lambda can cold-start (first invocation after idle period takes 1–3 s extra).
# MAGIC We use a simple exponential backoff: wait 2 s, then 4 s, then 8 s, then fail.
# MAGIC This makes the notebook resilient to transient network blips without hanging forever.

# COMMAND ----------

MAX_RETRIES   = 3
RETRY_BACKOFF = 2   # seconds — doubles on each attempt (2 → 4 → 8)

def fetch_transactions(endpoint: str, count: int) -> dict:
    """Call the API with exponential-backoff retry. Returns the parsed JSON payload."""
    last_error = None
    for attempt in range(1, MAX_RETRIES + 1):
        try:
            print(f"Attempt {attempt}/{MAX_RETRIES} — GET {endpoint}?count={count}")
            resp = requests.get(endpoint, params={"count": count}, timeout=30)
            resp.raise_for_status()
            return resp.json()
        except requests.exceptions.RequestException as exc:
            last_error = exc
            if attempt < MAX_RETRIES:
                wait = RETRY_BACKOFF ** attempt
                print(f"  ⚠ Attempt {attempt} failed: {exc}. Retrying in {wait}s …")
                time.sleep(wait)
            else:
                print(f"  ✗ All {MAX_RETRIES} attempts failed.")
    raise RuntimeError(
        f"API call failed after {MAX_RETRIES} attempts. Last error: {last_error}"
    )

payload      = fetch_transactions(API_ENDPOINT, BATCH_SIZE)
transactions = payload["transactions"]

assert len(transactions) > 0, "API returned 0 transactions — check Lambda logs."

print(f"\nRecords received : {len(transactions)}")
print(f"API generated at : {payload['generated_at']}")
print(f"\nSample record (first one):")
print(transactions[0])

# COMMAND ----------

# MAGIC %md
# MAGIC ## Step 3: Create a Spark DataFrame from the JSON Records
# MAGIC
# MAGIC **What is a DataFrame?**
# MAGIC A Spark DataFrame is a distributed table — similar to a Pandas DataFrame but designed
# MAGIC to run across a cluster. You can think of it like a spreadsheet with named columns and
# MAGIC typed data, but one that can handle billions of rows.
# MAGIC
# MAGIC **`spark.createDataFrame(list_of_dicts)`**
# MAGIC Spark inspects the Python dicts and *infers the schema* (column names and data types)
# MAGIC automatically. This is fine for Bronze — we want to preserve the raw shape of the data.
# MAGIC
# MAGIC ⚠️ **Pitfall to be aware of:**
# MAGIC If some records are missing `quantity` or `price` (our intentional edge cases), Spark
# MAGIC will still create the column but fill those rows with `null`. This is exactly what we
# MAGIC want — nulls are handled in the Silver layer, not here.

# COMMAND ----------

# Create a Spark DataFrame from the list of Python dicts
# Spark will infer the schema by sampling the data
df_raw = spark.createDataFrame(transactions)

print(f"DataFrame shape: {df_raw.count()} rows × {len(df_raw.columns)} columns")
print("\nInferred schema:")
df_raw.printSchema()

# COMMAND ----------

# MAGIC %md
# MAGIC ## Step 4: Preview the Raw Data
# MAGIC
# MAGIC Before writing anything, always inspect the data. Look for:
# MAGIC - Are all expected columns present?
# MAGIC - Do you see any `null` values in `quantity` or `price`? (our missing-field edge cases)
# MAGIC - Do you see strange values in the `timestamp` column? (our malformed-date edge cases)
# MAGIC
# MAGIC `show()` prints the first N rows to the screen.
# MAGIC `truncate=False` means don't cut off long strings.

# COMMAND ----------

# Show 10 rows — scan visually for edge cases
df_raw.show(10, truncate=False)

# COMMAND ----------

# Count how many edge-case records came in this batch
null_count   = df_raw.filter(F.col("quantity").isNull() | F.col("price").isNull()).count()
# Malformed timestamps: a valid ISO timestamp like 2026-01-01T00:00:00 will cast cleanly;
# anything else (e.g. "not-a-date") will return null when cast to timestamp
bad_ts_count = df_raw.filter(
    F.to_timestamp(F.col("timestamp"), "yyyy-MM-dd'T'HH:mm:ss").isNull()
).count()

print(f"Records with missing quantity/price : {null_count}")
print(f"Records with malformed timestamp    : {bad_ts_count}")
print(f"Total edge-case records             : {null_count + bad_ts_count}")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Step 5: Add Ingestion Metadata Columns
# MAGIC
# MAGIC **Why add metadata?**
# MAGIC Raw data alone doesn't tell you *when* it arrived or *which batch* it came from.
# MAGIC Adding metadata columns to Bronze records lets you:
# MAGIC - Audit when data was loaded
# MAGIC - Debug issues by tracing a record back to its batch
# MAGIC - Build incremental logic in Silver (process only new Bronze records)
# MAGIC
# MAGIC **`withColumn(name, expression)`** — adds a new column (or replaces an existing one).
# MAGIC `F.current_timestamp()` — Spark function that returns the current date/time.
# MAGIC `F.lit(value)` — wraps a constant Python value into a Spark column expression.

# COMMAND ----------

df_bronze = (
    df_raw
    # When this record was written to the Bronze table
    .withColumn("_ingested_at", F.current_timestamp())
    # Where the data came from — useful when you add more sources later
    .withColumn("_source", F.lit("api_gateway"))
    # Which API call produced this record — ties all rows from one run together
    .withColumn("_batch_id", F.lit(BATCH_ID))
)

print("Columns after adding metadata:")
print(df_bronze.columns)

# COMMAND ----------

# MAGIC %md
# MAGIC ## Step 6: Write to the Bronze Delta Table
# MAGIC
# MAGIC **What is Delta Lake?**
# MAGIC Delta Lake is an open-source storage layer that sits on top of Parquet files and adds:
# MAGIC - **ACID transactions** — writes either fully succeed or fully fail, no partial writes
# MAGIC - **Schema enforcement** — prevents you from accidentally writing wrong data
# MAGIC - **Time travel** — query historical versions of the table
# MAGIC - **Audit log** — every write is tracked in a `_delta_log/` folder
# MAGIC
# MAGIC **`mode("append")` vs `mode("overwrite")`:**
# MAGIC - `append` — adds new records to the table (what we want for incremental loads)
# MAGIC - `overwrite` — deletes all existing data and replaces it (destructive — don't use for Bronze)
# MAGIC
# MAGIC **`saveAsTable(name)` vs `.save(path)`:**
# MAGIC - `saveAsTable` writes a *managed table* registered in the Hive metastore. Databricks
# MAGIC   handles the storage location automatically. This is the recommended approach because
# MAGIC   it avoids DBFS root permission restrictions and makes the table queryable by name.
# MAGIC - `.save(path)` writes to a raw DBFS path — blocked in most Databricks workspaces.
# MAGIC
# MAGIC ⚠️ **Pitfall:** The first time you run this, the table doesn't exist yet. Delta handles
# MAGIC this gracefully — it creates the table automatically on the first `append` write.

# COMMAND ----------

(
    df_bronze
    .write
    .format("delta")                  # use Delta Lake format (not plain Parquet or CSV)
    .mode("append")                   # add to existing data, don't replace it
    .saveAsTable(BRONZE_TABLE_NAME)   # register as a managed table in the Hive metastore
)

print(f"Write complete. Table: {BRONZE_TABLE_NAME}")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Step 7: Verify the Write
# MAGIC
# MAGIC After every write, confirm the data landed correctly.
# MAGIC Run this notebook a second time to see `mode("append")` stacking batches —
# MAGIC the count should increase by BATCH_SIZE each run.

# COMMAND ----------

# Read back what we just wrote — spark.read.table() reads a managed table by name
df_check = spark.read.table(BRONZE_TABLE_NAME)

total_rows = df_check.count()
print(f"Total rows in Bronze table: {total_rows}")
print(f"(Expected: multiples of {BATCH_SIZE} — one per notebook run)\n")

# Show the distinct batch IDs — one row per run
print("Batches in Bronze table (distinct _batch_id + _ingested_at):")
(
    df_check
    .select("_batch_id", "_ingested_at")
    .distinct()
    .orderBy("_ingested_at")
    .show(truncate=False)
)

# COMMAND ----------

# MAGIC %md
# MAGIC ## Step 8: Optional — Inspect Table Details
# MAGIC
# MAGIC With managed tables you can use SQL commands to inspect the table instead of
# MAGIC browsing DBFS directly. `DESCRIBE DETAIL` shows the storage location, schema,
# MAGIC number of files, and Delta table properties.
# MAGIC
# MAGIC You can also browse the storage path via:
# MAGIC **Catalog** (left sidebar) → default → Tables → bronze_transactions

# COMMAND ----------

# Show table metadata: storage location, size, number of files, Delta version
display(spark.sql(f"DESCRIBE DETAIL {BRONZE_TABLE_NAME}"))

# COMMAND ----------

# Show Delta transaction history — one entry per write operation
display(spark.sql(f"DESCRIBE HISTORY {BRONZE_TABLE_NAME}"))

# COMMAND ----------

# MAGIC %md
# MAGIC ## ✅ Bronze Layer Complete
# MAGIC
# MAGIC **What you built:**
# MAGIC - Called a live AWS API from inside Databricks
# MAGIC - Converted JSON records into a Spark DataFrame
# MAGIC - Added metadata columns for auditability
# MAGIC - Wrote raw data to a Delta Lake table with append semantics
# MAGIC
# MAGIC **What to notice:**
# MAGIC - Bronze has no cleaning — nulls, malformed timestamps, duplicates are all present
# MAGIC - That's intentional — Bronze is your source of truth, warts and all
# MAGIC - All cleaning happens in the Silver layer (next notebook)
# MAGIC
# MAGIC **Next:** Run `02_silver_transformation` to clean, validate, and anonymize the Bronze data.
