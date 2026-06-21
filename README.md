# Databricks Medallion Pipeline — Retail Transactions

A production-style **PySpark** data-engineering pipeline that ingests messy raw retail
data and refines it through the **medallion architecture** (Bronze → Silver → Gold) into
analytics-ready tables. Built for **Azure Databricks + Delta Lake**, and runnable locally
on plain Spark for testing.

> **Stack:** PySpark · Delta Lake · Azure Databricks · medallion architecture
> **Skills shown:** Spark DataFrame transformations, window functions, multi-format
> data cleaning, deduplication, schema enforcement, Delta `MERGE` upserts, time travel,
> partitioning, and a Bronze/Silver/Gold lakehouse design.

---

## The architecture

```
   raw CSV files                BRONZE                 SILVER                  GOLD
 (messy, untyped)   ──►   raw landing + ──►   cleaned, typed,   ──►   business aggregates
                          ingestion meta      deduped, validated      (BI-ready tables)
```

| Layer | Purpose | What happens |
|-------|---------|--------------|
| **Bronze** | Raw landing zone | Source files stored as-is (all strings) + `_ingested_at`, `_source_file` lineage columns |
| **Silver** | Cleaned & conformed | Multi-format date parsing, type casting, categorical standardisation, validation filters, deduplication, customer enrichment |
| **Gold** | Curated marts | `daily_category_revenue`, `customer_metrics`, `monthly_revenue` |

## The data-quality story

The raw feed is deliberately messy — exactly what lands in a real bronze layer:
mixed-case and whitespace-padded categories (`"clothing "`, `"WEB"`), three different date
formats, null customer IDs, null/zero/negative quantities, and ~150 duplicate rows.

Running the pipeline on **12,150 raw transactions** produces **9,441 clean rows** — the
Silver layer removes **2,709 rows (22.3%)** as duplicates, invalid quantities, missing
customers and unparseable dates, then enriches each transaction with its customer region.

## Key techniques

- **ANSI-safe date parsing** — `try_to_date` across three formats wrapped in `coalesce`, so a format mismatch yields `NULL` rather than failing the job.
- **Deduplication** — `row_number()` over a `transaction_id` window, keeping the earliest ingested record.
- **Window functions** — customer lifetime metrics (`min`/`max`/`countDistinct` per customer) and month-on-month growth via `lag()`.
- **Partitioning** — Silver and daily-Gold tables partitioned by `category` for query pruning.
- **Delta Lake features** *(Databricks)* — incremental `MERGE` upserts, schema enforcement, and time-travel (`versionAsOf`) to read prior table states.

## Repository structure

```
databricks-medallion-pipeline/
├── README.md
├── requirements.txt
├── notebooks/
│   └── medallion_pipeline.py   ← Databricks notebook source (Bronze→Silver→Gold)
├── scripts/
│   └── generate_raw.py         ← regenerates the messy raw data (seeded)
└── data/raw/
    ├── transactions_raw.csv
    └── customers_raw.csv
```

## How to run

**In Azure Databricks (the intended target):**
1. Import `notebooks/medallion_pipeline.py` as a notebook (*Workspace → Import*).
2. Upload the two raw CSVs to a volume / DBFS path and point `RAW_DIR` and `LAKE_BASE` at lakehouse paths.
3. Leave `WRITE_FORMAT = "delta"`. Run all — the Delta `MERGE` and time-travel cells execute natively.

**Locally (for testing — no Delta jars needed):**
```bash
pip install -r requirements.txt
python3 scripts/generate_raw.py
WRITE_FORMAT=parquet RAW_DIR=./data/raw LAKE_BASE=./lake python3 notebooks/medallion_pipeline.py
```
In local mode the Delta-only cell is skipped automatically with a clear message.

## Example output

```
Monthly revenue trend (Gold):
+-------+---------+--------------+
|month  |revenue  |mom_growth_pct|
+-------+---------+--------------+
|2024-01|128482.05|NULL          |
|2024-02|123354.95|-4.0          |
|2025-03|139753.79|35.7          |
 ...

PIPELINE SUMMARY
Bronze (raw) transactions  : 12,150
Silver (clean) transactions: 9,441
Rows removed in cleaning   : 2,709 (22.3%)
```

---

*Data is synthetic and generated purely for demonstration.*
