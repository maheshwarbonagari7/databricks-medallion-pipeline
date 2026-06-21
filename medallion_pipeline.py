# Databricks notebook source
# MAGIC %md
# MAGIC # Retail Transactions — Medallion Pipeline (Bronze → Silver → Gold)
# MAGIC
# MAGIC A PySpark data-engineering pipeline that ingests messy raw retail data and
# MAGIC refines it through the **medallion architecture** into analytics-ready tables.
# MAGIC
# MAGIC | Layer | Purpose | What happens here |
# MAGIC |-------|---------|-------------------|
# MAGIC | **Bronze** | Raw landing | Ingest source files as-is + ingestion metadata |
# MAGIC | **Silver** | Cleaned & conformed | Type-cast, dedupe, standardise, validate, join |
# MAGIC | **Gold** | Business aggregates | Curated tables for BI / reporting |
# MAGIC
# MAGIC Designed for **Azure Databricks + Delta Lake**. It also runs locally on plain
# MAGIC Spark for testing — set `WRITE_FORMAT = "parquet"` (see config cell).

# COMMAND ----------

# MAGIC %md
# MAGIC ## 0. Configuration & Spark session
# MAGIC In Databricks, `spark` already exists and `WRITE_FORMAT` should be `"delta"`.
# MAGIC Locally, the session is created on the fly and Parquet is used.

# COMMAND ----------

import os

# "delta" in Databricks (native); "parquet" for local runs without Delta jars.
WRITE_FORMAT = os.environ.get("WRITE_FORMAT", "delta")

# Base path. In Databricks use a DBFS / mount path, e.g. "/mnt/lake/retail".
BASE = os.environ.get("LAKE_BASE", "./lake")
RAW_DIR = os.environ.get("RAW_DIR", "./data/raw")

PATHS = {
    "bronze_txn":  f"{BASE}/bronze/transactions",
    "bronze_cust": f"{BASE}/bronze/customers",
    "silver_txn":  f"{BASE}/silver/transactions",
    "gold_daily":  f"{BASE}/gold/daily_category_revenue",
    "gold_cust":   f"{BASE}/gold/customer_metrics",
    "gold_monthly":f"{BASE}/gold/monthly_revenue",
}

# Create a local Spark session only if one isn't already provided (Databricks provides it).
try:
    spark  # noqa: F821  (provided by Databricks)
except NameError:
    from pyspark.sql import SparkSession
    spark = (SparkSession.builder.appName("medallion-pipeline")
             .master("local[2]").config("spark.ui.enabled", "false")
             .config("spark.sql.shuffle.partitions", "4").getOrCreate())
    spark.sparkContext.setLogLevel("ERROR")

print(f"Spark {spark.version} | write format: {WRITE_FORMAT}")

# COMMAND ----------

# MAGIC %md
# MAGIC ## 1. Bronze — raw ingestion
# MAGIC Read source files **as strings**, preserving the data exactly as it arrived, and
# MAGIC stamp each row with ingestion metadata for lineage/auditing.

# COMMAND ----------

from pyspark.sql import functions as F

def write_table(df, path, mode="overwrite", partition_by=None):
    """Write helper that works for both Delta (Databricks) and Parquet (local)."""
    w = df.write.format(WRITE_FORMAT).mode(mode)
    if partition_by:
        w = w.partitionBy(partition_by)
    w.save(path)

# Read raw transactions and customers (all columns as string at the bronze layer)
bronze_txn = (spark.read.option("header", True).option("inferSchema", False)
              .csv(f"{RAW_DIR}/transactions_raw.csv")
              .withColumn("_ingested_at", F.current_timestamp())
              .withColumn("_source_file", F.lit("transactions_raw.csv")))

bronze_cust = (spark.read.option("header", True).option("inferSchema", False)
               .csv(f"{RAW_DIR}/customers_raw.csv")
               .withColumn("_ingested_at", F.current_timestamp())
               .withColumn("_source_file", F.lit("customers_raw.csv")))

write_table(bronze_txn, PATHS["bronze_txn"])
write_table(bronze_cust, PATHS["bronze_cust"])

print(f"Bronze transactions: {bronze_txn.count():,} rows (raw, incl. duplicates & dirty values)")
print(f"Bronze customers:    {bronze_cust.count():,} rows")
bronze_txn.show(5, truncate=False)

# COMMAND ----------

# MAGIC %md
# MAGIC ## 2. Silver — clean, conform, validate
# MAGIC The heart of the pipeline. We:
# MAGIC 1. **Parse multi-format dates** (`yyyy-MM-dd`, `dd/MM/yyyy`, `yyyy/MM/dd`) with `coalesce`
# MAGIC 2. **Standardise categoricals** (trim + lowercase region/category/channel)
# MAGIC 3. **Cast types** (quantity → int, price → double)
# MAGIC 4. **Validate** — drop rows with null customer, null/zero/negative quantity
# MAGIC 5. **Deduplicate** on the business key
# MAGIC 6. **Enrich** by joining the deduped customer dimension

# COMMAND ----------

from pyspark.sql.window import Window

# --- clean the customer dimension: dedupe + standardise region ---
silver_cust = (bronze_cust
    .withColumn("customer_id", F.col("customer_id").cast("int"))
    .withColumn("region", F.initcap(F.trim(F.lower(F.col("region")))))
    .dropDuplicates(["customer_id"]))

# --- clean transactions ---
# try_to_date returns NULL instead of throwing on a format mismatch (ANSI-safe),
# so coalesce can fall through the candidate formats cleanly.
parsed_date = F.coalesce(
    F.try_to_date("txn_date", "yyyy-MM-dd"),
    F.try_to_date("txn_date", "dd/MM/yyyy"),
    F.try_to_date("txn_date", "yyyy/MM/dd"),
)

silver_txn = (bronze_txn
    .withColumn("transaction_id", F.col("transaction_id").cast("long"))
    .withColumn("customer_id",   F.col("customer_id").cast("int"))
    .withColumn("txn_date",      parsed_date)
    .withColumn("category",      F.initcap(F.trim(F.lower("category"))))
    .withColumn("channel",       F.lower(F.trim("channel")))
    .withColumn("quantity",      F.col("quantity").cast("int"))
    .withColumn("unit_price",    F.col("unit_price").cast("double"))
    .withColumn("line_revenue",  F.col("quantity") * F.col("unit_price"))
    # data-quality filters
    .filter(F.col("customer_id").isNotNull())
    .filter(F.col("quantity") > 0)
    .filter(F.col("txn_date").isNotNull())
)

# deduplicate: keep the first occurrence per transaction_id
w = Window.partitionBy("transaction_id").orderBy(F.col("_ingested_at"))
silver_txn = (silver_txn
    .withColumn("_rn", F.row_number().over(w))
    .filter(F.col("_rn") == 1).drop("_rn"))

# enrich with customer region
silver_txn = (silver_txn.join(
    silver_cust.select("customer_id", "region"), on="customer_id", how="left"))

write_table(silver_txn, PATHS["silver_txn"], partition_by="category")

print(f"Silver transactions: {silver_txn.count():,} rows (cleaned, deduped, validated)")
silver_txn.select("transaction_id", "customer_id", "txn_date", "category",
                  "channel", "quantity", "unit_price", "line_revenue", "region").show(5)

# COMMAND ----------

# MAGIC %md
# MAGIC ## 3. Gold — business aggregates
# MAGIC Curated tables a BI tool (Power BI) or analyst would consume directly.

# COMMAND ----------

# 3a. Daily revenue by category & channel
gold_daily = (silver_txn.groupBy("txn_date", "category", "channel")
    .agg(F.round(F.sum("line_revenue"), 2).alias("revenue"),
         F.sum("quantity").alias("units"),
         F.countDistinct("transaction_id").alias("orders")))
write_table(gold_daily, PATHS["gold_daily"], partition_by="category")

# 3b. Customer-level metrics (RFM-style) with window functions
cust_w = Window.partitionBy("customer_id")
gold_cust = (silver_txn
    .withColumn("first_order", F.min("txn_date").over(cust_w))
    .withColumn("last_order",  F.max("txn_date").over(cust_w))
    .groupBy("customer_id", "region", "first_order", "last_order")
    .agg(F.countDistinct("transaction_id").alias("orders"),
         F.round(F.sum("line_revenue"), 2).alias("lifetime_value"),
         F.round(F.avg("line_revenue"), 2).alias("avg_line_value")))
write_table(gold_cust, PATHS["gold_cust"])

# 3c. Monthly revenue trend with month-on-month growth
monthly = (silver_txn
    .withColumn("month", F.date_format("txn_date", "yyyy-MM"))
    .groupBy("month").agg(F.round(F.sum("line_revenue"), 2).alias("revenue")))
mw = Window.orderBy("month")
gold_monthly = (monthly
    .withColumn("prev", F.lag("revenue").over(mw))
    .withColumn("mom_growth_pct",
                F.round(100.0 * (F.col("revenue") - F.col("prev")) / F.col("prev"), 1))
    .drop("prev"))
write_table(gold_monthly, PATHS["gold_monthly"])

print("Gold tables written.")
print("\nMonthly revenue trend:")
gold_monthly.show(24, truncate=False)
print("Top customers by lifetime value:")
gold_cust.orderBy(F.desc("lifetime_value")).show(5)

# COMMAND ----------

# MAGIC %md
# MAGIC ## 4. Delta Lake features  *(Databricks only)*
# MAGIC The cells below demonstrate Delta capabilities that make this production-grade:
# MAGIC **MERGE upserts** (incremental loads), **schema enforcement**, and **time travel**.
# MAGIC They are guarded so a local Parquet run skips them cleanly.

# COMMAND ----------

if WRITE_FORMAT == "delta":
    from delta.tables import DeltaTable

    # --- Incremental upsert (MERGE): apply a batch of new/updated transactions ---
    # In production this batch would be the next day's file. Here we re-key a sample.
    updates = (silver_txn.limit(100)
               .withColumn("unit_price", F.col("unit_price") * 1.10))  # price correction
    target = DeltaTable.forPath(spark, PATHS["silver_txn"])
    (target.alias("t").merge(
        updates.alias("s"), "t.transaction_id = s.transaction_id")
        .whenMatchedUpdateAll()
        .whenNotMatchedInsertAll()
        .execute())
    print("MERGE upsert applied to silver_txn.")

    # --- Time travel: read a previous version of the table ---
    history = target.history(5)
    history.select("version", "timestamp", "operation").show(truncate=False)
    v0 = spark.read.format("delta").option("versionAsOf", 0).load(PATHS["silver_txn"])
    print(f"Version 0 row count (time travel): {v0.count():,}")
else:
    print("WRITE_FORMAT is 'parquet' (local run) — skipping Delta-only MERGE / time-travel demo.")
    print("These run automatically in Databricks where Delta is native.")

# COMMAND ----------

# MAGIC %md
# MAGIC ## 5. Pipeline summary / data-quality report

# COMMAND ----------

raw_n    = bronze_txn.count()
silver_n = spark.read.format(WRITE_FORMAT).load(PATHS["silver_txn"]).count()
dropped  = raw_n - silver_n
print("=" * 50)
print("PIPELINE SUMMARY")
print("=" * 50)
print(f"Bronze (raw) transactions : {raw_n:,}")
print(f"Silver (clean) transactions: {silver_n:,}")
print(f"Rows removed in cleaning    : {dropped:,} ({100*dropped/raw_n:.1f}%)")
print(f"  (duplicates, null customer, invalid quantity, unparseable dates)")
print("Gold tables: daily_category_revenue, customer_metrics, monthly_revenue")
