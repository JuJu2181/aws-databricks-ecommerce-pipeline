# Databricks notebook source

# COMMAND ----------

# MAGIC %md
# MAGIC # 02 — Silver Layer: Cleaning & Transformation
# MAGIC
# MAGIC **What is the Silver layer?**
# MAGIC Silver is the *cleaned, validated, business-ready* version of your data. You read from
# MAGIC Bronze, apply a set of well-defined transformations, and write the output to a new Delta
# MAGIC table. The two tables always coexist — Bronze preserves the original, Silver preserves
# MAGIC the cleaned version.
# MAGIC
# MAGIC **What this notebook does — in order:**
# MAGIC 1. Reads the Bronze Delta table
# MAGIC 2. Validates timestamps — quarantines records with bad dates
# MAGIC 3. Handles missing `quantity` / `price` fields
# MAGIC 4. Casts columns to correct data types
# MAGIC 5. Deduplicates by `order_id` (keep the latest record per ID)
# MAGIC 6. Anonymizes PII: hashes `email`, masks `customer_name`
# MAGIC 7. Writes bad records to a `_quarantine` Delta table
# MAGIC 8. Writes clean records to the Silver Delta table
# MAGIC 9. Prints a data quality report
# MAGIC
# MAGIC **Key concepts you'll learn:**
# MAGIC - `Window` functions — process rows relative to other rows in a group
# MAGIC - `when()` / `otherwise()` — conditional column logic (like SQL CASE WHEN)
# MAGIC - `to_timestamp()` — parse strings into timestamps, nulling out bad values
# MAGIC - `sha2()` — cryptographic hash for PII anonymization
# MAGIC - `filter()` — split a DataFrame into two subsets

# COMMAND ----------

# MAGIC %md
# MAGIC ## Step 1: Imports and Configuration

# COMMAND ----------

from pyspark.sql import functions as F
from pyspark.sql import Window
from pyspark.sql.types import (
    StructType, StructField,
    StringType, IntegerType, DoubleType, TimestampType
)

# Source — the Bronze managed table we wrote in the previous notebook
BRONZE_TABLE_NAME     = "bronze_transactions"

# Destinations — Silver (clean) and Quarantine (bad records) as managed tables
SILVER_TABLE_NAME     = "silver_transactions"
QUARANTINE_TABLE_NAME = "silver_quarantine"

# The timestamp format that the Lambda function produces for valid records
TIMESTAMP_FORMAT = "yyyy-MM-dd'T'HH:mm:ss"

print("Config loaded.")
print(f"  Source     : {BRONZE_TABLE_NAME}")
print(f"  Target     : {SILVER_TABLE_NAME}")
print(f"  Quarantine : {QUARANTINE_TABLE_NAME}")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Step 2: Read the Bronze Table
# MAGIC
# MAGIC We read as a Delta table — same format we wrote in the Bronze notebook.
# MAGIC `spark.read` (without `.stream`) is a batch read: loads everything available right now.
# MAGIC This is fine for our daily batch pipeline.

# COMMAND ----------

df_bronze = spark.read.table(BRONZE_TABLE_NAME)

print(f"Bronze row count: {df_bronze.count()}")
print("\nSchema:")
df_bronze.printSchema()

# COMMAND ----------

# Quick preview to remind ourselves what Bronze looks like
df_bronze.show(5, truncate=False)

# COMMAND ----------

# MAGIC %md
# MAGIC ## Step 3: Timestamp Validation — Separate Valid vs Quarantine Records
# MAGIC
# MAGIC **The problem:**
# MAGIC Our Lambda injects ~5% malformed timestamps like `"not-a-date"`, `"2026/13/45"`, `""`.
# MAGIC If we cast these directly with `to_timestamp()`, they silently become `null`, which is
# MAGIC better than crashing — but we want to *know* about bad records, not just lose them.
# MAGIC
# MAGIC **The solution — a quarantine table:**
# MAGIC 1. Try to parse every `timestamp` string using the known format
# MAGIC 2. Records where parsing succeeds → Silver
# MAGIC 3. Records where parsing fails (returns null) → Quarantine table for investigation
# MAGIC
# MAGIC This is the production-standard pattern for data quality in pipelines.
# MAGIC
# MAGIC **`to_timestamp(column, format)`:**
# MAGIC Attempts to parse a string column into a TimestampType.
# MAGIC Returns `null` (not an error) if parsing fails — this is intentional and useful.

# COMMAND ----------

# Add a parsed timestamp column — null means the original string was invalid
df_with_ts = df_bronze.withColumn(
    "_parsed_timestamp",
    F.to_timestamp(F.col("timestamp"), TIMESTAMP_FORMAT)
)

# Split into two DataFrames based on whether the timestamp parsed successfully
df_valid      = df_with_ts.filter(F.col("_parsed_timestamp").isNotNull())
df_quarantine = df_with_ts.filter(F.col("_parsed_timestamp").isNull())

valid_count      = df_valid.count()
quarantine_count = df_quarantine.count()

print(f"Valid records      : {valid_count}")
print(f"Quarantine records : {quarantine_count}")
print(f"Quarantine rate    : {quarantine_count / (valid_count + quarantine_count) * 100:.1f}%")

# COMMAND ----------

# Preview the quarantine records — you should see the malformed timestamps from Lambda
print("Sample quarantine records (malformed timestamps):")
df_quarantine.select("order_id", "timestamp", "_ingested_at", "_batch_id").show(10, truncate=False)

# COMMAND ----------

# MAGIC %md
# MAGIC ## Step 4: Handle Missing Fields (null quantity / price)
# MAGIC
# MAGIC **The problem:**
# MAGIC ~3% of records from Lambda have `quantity` OR `price` deleted entirely.
# MAGIC When Spark read these from Bronze, those fields became `null`.
# MAGIC
# MAGIC **Strategy:**
# MAGIC - Missing `price` → unfixable (we can't guess a price) → send to quarantine
# MAGIC - Missing `quantity` → default to `1` (a reasonable business assumption: if someone
# MAGIC   ordered something without specifying quantity, assume it was one item)
# MAGIC
# MAGIC **`when(condition, value).otherwise(fallback)`:**
# MAGIC This is PySpark's equivalent of SQL `CASE WHEN ... THEN ... ELSE ... END`.
# MAGIC It evaluates the condition row by row and returns the appropriate value.

# COMMAND ----------

# Records missing price are un-recoverable for revenue calculations — quarantine them
df_missing_price = df_valid.filter(F.col("price").isNull())
df_valid         = df_valid.filter(F.col("price").isNotNull())

print(f"Records quarantined (missing price): {df_missing_price.count()}")

# Add these to the quarantine DataFrame
df_quarantine = df_quarantine.unionByName(df_missing_price, allowMissingColumns=True)

# COMMAND ----------

# Records missing quantity get defaulted to 1 — we document this assumption
df_valid = df_valid.withColumn(
    "quantity",
    F.when(F.col("quantity").isNull(), F.lit(1))   # default: assume 1 item ordered
     .otherwise(F.col("quantity"))
)

# Verify no more nulls in quantity
remaining_null_qty = df_valid.filter(F.col("quantity").isNull()).count()
print(f"Remaining null quantity after default: {remaining_null_qty}  (should be 0)")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Step 5: Cast Columns to Correct Data Types
# MAGIC
# MAGIC **Why do we need type casting?**
# MAGIC When Spark inferred the schema from our JSON dicts in Bronze, it made reasonable
# MAGIC guesses — but `quantity` might have been read as `long`, `price` as `double`, etc.
# MAGIC Explicit casting makes the Silver schema predictable and stable.
# MAGIC
# MAGIC **`cast(DataType)`:**
# MAGIC Converts a column to the specified type. If conversion is impossible for a row,
# MAGIC it returns `null` for that row (rather than failing the whole job).

# COMMAND ----------

df_typed = (
    df_valid
    # Replace the raw string timestamp with the properly typed parsed version
    .withColumn("timestamp", F.col("_parsed_timestamp").cast(TimestampType()))
    # Ensure numeric types are consistent
    .withColumn("quantity", F.col("quantity").cast(IntegerType()))
    .withColumn("price",    F.col("price").cast(DoubleType()))
    # customer_id from JSON is a long — cast down to int (values are 1000-9999)
    .withColumn("customer_id", F.col("customer_id").cast(IntegerType()))
    # Drop the helper column we used for validation — not needed in Silver
    .drop("_parsed_timestamp")
)

print("Schema after type casting:")
df_typed.printSchema()

# COMMAND ----------

# MAGIC %md
# MAGIC ## Step 6: Deduplicate by order_id
# MAGIC
# MAGIC **The problem:**
# MAGIC ~2% of records from Lambda reuse an existing `order_id` (simulating duplicate API
# MAGIC submissions — common in real systems where clients retry failed requests).
# MAGIC
# MAGIC **Strategy — keep the most recently ingested record per order_id:**
# MAGIC We use a **Window function** to rank records within each `order_id` group by
# MAGIC `_ingested_at` descending (newest first = rank 1), then keep only rank 1.
# MAGIC
# MAGIC **Why Window functions instead of just `dropDuplicates()`?**
# MAGIC `dropDuplicates(["order_id"])` picks an arbitrary row among duplicates.
# MAGIC The Window approach is deterministic — we always keep the *latest* version.
# MAGIC This matters when a later batch corrects an earlier batch's record.

# COMMAND ----------

# Define a window: for each order_id, order rows by _ingested_at newest first
window_spec = Window.partitionBy("order_id").orderBy(F.col("_ingested_at").desc())

df_ranked = df_typed.withColumn(
    "_rank",
    F.row_number().over(window_spec)
    # row_number() assigns 1 to the first row in each partition (newest record)
)

# Count duplicates before dropping them
total_before_dedup = df_ranked.count()
df_deduped = df_ranked.filter(F.col("_rank") == 1).drop("_rank")
total_after_dedup  = df_deduped.count()

print(f"Before dedup: {total_before_dedup} rows")
print(f"After dedup : {total_after_dedup} rows")
print(f"Duplicates removed: {total_before_dedup - total_after_dedup}")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Step 7: Anonymize PII (email + customer_name)
# MAGIC
# MAGIC **Why anonymize?**
# MAGIC `email` and `customer_name` are Personally Identifiable Information (PII).
# MAGIC In a real system, analytics teams shouldn't have direct access to real customer emails.
# MAGIC We apply two different techniques:
# MAGIC
# MAGIC **Email → SHA-256 hash:**
# MAGIC A cryptographic one-way hash — the same email always hashes to the same value
# MAGIC (so you can still join on customer identity), but you can't reverse it back to the
# MAGIC original email. `sha2(column, 256)` applies SHA-256.
# MAGIC
# MAGIC **customer_name → initial + asterisks:**
# MAGIC We keep only the first character of the name and replace the rest with `***`.
# MAGIC e.g. `"John Smith"` → `"J***"`
# MAGIC `substring(col, 1, 1)` extracts one character starting at position 1.
# MAGIC `concat()` joins multiple string expressions into one.

# COMMAND ----------

df_anonymized = (
    df_deduped
    # Hash the email — same input always → same hash, but irreversible
    .withColumn(
        "email",
        F.sha2(F.col("email"), 256)
    )
    # Mask customer_name: keep first initial, replace rest with ***
    .withColumn(
        "customer_name",
        F.concat(
            F.substring(F.col("customer_name"), 1, 1),
            F.lit("***")
        )
    )
)

# Verify PII anonymization
print("Sample after PII anonymization:")
df_anonymized.select("order_id", "customer_id", "customer_name", "email").show(5, truncate=False)

# COMMAND ----------

# MAGIC %md
# MAGIC ## Step 8: Write the Quarantine Table
# MAGIC
# MAGIC Write bad records first so they're preserved regardless of what happens with Silver.
# MAGIC We add a `_quarantine_reason` column to record why the record was rejected.

# COMMAND ----------

# Add quarantine reason column — useful for debugging and reporting
df_quarantine_final = df_quarantine.withColumn(
    "_quarantine_reason",
    F.when(
        F.to_timestamp(F.col("timestamp"), TIMESTAMP_FORMAT).isNull(),
        F.lit("malformed_timestamp")
    ).when(
        F.col("price").isNull(),
        F.lit("missing_price")
    ).otherwise(F.lit("unknown"))
)

(
    df_quarantine_final
    .write
    .format("delta")
    .mode("append")
    .saveAsTable(QUARANTINE_TABLE_NAME)   # managed table — no DBFS root needed
)

print(f"Quarantine table written: {df_quarantine_final.count()} records")
print(f"Table: {QUARANTINE_TABLE_NAME}")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Step 9: Write the Silver Table
# MAGIC
# MAGIC Silver uses `mode("append")` just like Bronze. We use `saveAsTable()` to write a
# MAGIC managed Delta table registered in the Hive metastore — the same approach as Bronze.
# MAGIC
# MAGIC **Schema enforcement note:** On the first run, the table is created with the Silver
# MAGIC schema. On subsequent runs, `saveAsTable` with `append` enforces that the incoming
# MAGIC DataFrame matches the existing table schema — mismatches will raise an error,
# MAGIC which is exactly what we want (fail loud, not silent data corruption).

# COMMAND ----------

(
    df_anonymized
    .write
    .format("delta")
    .mode("append")                      # incremental — never overwrite Silver
    .saveAsTable(SILVER_TABLE_NAME)      # managed table — no DBFS root needed
)

print(f"Silver table written: {df_anonymized.count()} records")
print(f"Table: {SILVER_TABLE_NAME}")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Step 10: Data Quality Report
# MAGIC
# MAGIC After every pipeline run, print a summary. This is your first step toward
# MAGIC observability — knowing what happened without having to manually dig through the data.

# COMMAND ----------

# Read both tables for the report
df_silver_all      = spark.read.table(SILVER_TABLE_NAME)
df_quarantine_all  = spark.read.table(QUARANTINE_TABLE_NAME)

total_bronze     = df_bronze.count()
total_silver     = df_silver_all.count()
total_quarantine = df_quarantine_all.count()

print("=" * 50)
print("  SILVER LAYER — DATA QUALITY REPORT")
print("=" * 50)
print(f"  Bronze input records   : {total_bronze}")
print(f"  Silver output records  : {total_silver}")
print(f"  Quarantine records     : {total_quarantine}")
print(f"  Pass rate              : {total_silver / total_bronze * 100:.1f}%")
print("=" * 50)
print("\nQuarantine breakdown by reason:")
(
    df_quarantine_all
    .groupBy("_quarantine_reason")
    .count()
    .show()
)
print("\nSilver — Revenue by region (quick sanity check):")
(
    df_silver_all
    .groupBy("region")
    .agg(
        F.count("order_id").alias("order_count"),
        F.round(F.sum(F.col("price") * F.col("quantity")), 2).alias("total_revenue")
    )
    .orderBy("total_revenue", ascending=False)
    .show()
)

# COMMAND ----------

# MAGIC %md
# MAGIC ## ✅ Silver Layer Complete
# MAGIC
# MAGIC **What you built:**
# MAGIC - Validated timestamps and quarantined malformed records
# MAGIC - Handled null fields: defaulted quantity to 1, quarantined missing price
# MAGIC - Cast all columns to correct, stable data types
# MAGIC - Deduplicated using Window functions (always keeps the latest record)
# MAGIC - Anonymized PII: SHA-256 email hash, initial-masked customer name
# MAGIC - Wrote bad records to a quarantine table for investigation
# MAGIC - Wrote clean records to the Silver Delta table
# MAGIC
# MAGIC **What to check:**
# MAGIC - Silver count should be less than Bronze (duplicates + quarantined removed)
# MAGIC - No raw emails visible in Silver (all 64-char hex strings)
# MAGIC - customer_name looks like "J***", "M***", etc.
# MAGIC - Revenue by region looks reasonable (non-zero, all 5 regions present)
# MAGIC
# MAGIC **Next:** Run `03_gold_aggregation` to build analytics-ready aggregate tables.
