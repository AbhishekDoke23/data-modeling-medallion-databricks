# 🥇 Data Modeling — Medallion Architecture on Databricks

This folder demonstrates how to design and build a **production-style data pipeline using the Medallion Architecture (Bronze → Silver → Gold)** on Databricks with Delta Lake. It covers incremental data ingestion, data quality enforcement, Star Schema modeling, and Slowly Changing Dimensions (SCD Type 1 & Type 2).

The work is split across five Databricks notebooks:

| File | Layer | What it demonstrates |
|---|---|---|
| `Source.py` | Source | Raw OLTP source table — initial and incremental loads |
| `Bronze.py` | Bronze | Watermark-based incremental ingestion into the raw layer |
| `Silver.py` | Silver | Enrichment, deduplication, and MERGE upsert |
| `Gold.py` | Gold | Star Schema — dimension tables, fact table, surrogate keys |
| `SCDs.py` | Gold | SCD Type 1 (overwrite) and SCD Type 2 (full history) |

---

## Table of Contents

1. [Medallion Architecture Overview](#1-medallion-architecture-overview)
2. [Source Layer](#2-source-layer)
3. [Bronze Layer — Raw Ingestion](#3-bronze-layer--raw-ingestion)
4. [Silver Layer — Enrichment & Upsert](#4-silver-layer--enrichment--upsert)
5. [Gold Layer — Star Schema](#5-gold-layer--star-schema)
6. [SCD Type 1 — Overwrite In-Place](#6-scd-type-1--overwrite-in-place)
7. [SCD Type 2 — Full History](#7-scd-type-2--full-history)
8. [Interview Quick Reference](#8-interview-quick-reference)

---

## 1. Medallion Architecture Overview

The **Medallion Architecture** is a data design pattern that organises data into three progressive quality layers. Each layer refines the data further, making it more reliable and analytics-ready.

```
┌─────────────────────────────────────────────────────────────────┐
│  SOURCE  (OLTP / Operational Database)                          │
│  Raw transactional data — orders, customers, products           │
└──────────────────────────┬──────────────────────────────────────┘
                           │  Incremental load (watermark filter)
                           ▼
┌─────────────────────────────────────────────────────────────────┐
│  BRONZE LAYER  (Raw Zone)                                       │
│  • Exact copy of source data — no transformations               │
│  • Append-only or full-replace per batch                        │
│  • Preserves raw data for reprocessing / debugging              │
└──────────────────────────┬──────────────────────────────────────┘
                           │  Enrich + deduplicate + MERGE
                           ▼
┌─────────────────────────────────────────────────────────────────┐
│  SILVER LAYER  (Cleansed Zone)                                  │
│  • Data quality rules applied (NULL removal, deduplication)     │
│  • Enrichment columns added (uppercase name, processDate)       │
│  • MERGE upsert keeps the table current                         │
└──────────────────────────┬──────────────────────────────────────┘
                           │  Star Schema modeling
                           ▼
┌─────────────────────────────────────────────────────────────────┐
│  GOLD LAYER  (Analytics Zone)                                   │
│  • Dimension tables (DimCustomers, DimProducts, etc.)           │
│  • Fact table (FactSales) with surrogate key foreign keys       │
│  • Optimised for BI tools, dashboards, and reporting            │
└─────────────────────────────────────────────────────────────────┘
```

### Why Medallion?

| Layer | Purpose | Who reads it |
|---|---|---|
| Bronze | Raw archive — never lose source data | Data engineers (debugging, reprocessing) |
| Silver | Clean, trusted data | Data analysts, ML engineers |
| Gold | Business-ready aggregations and models | BI tools, dashboards, executives |

> 💡 **Interview Tip:** The key selling point of Medallion is **separation of concerns** — each layer has one job. If a transformation bug is found, you can reprocess from Bronze without re-ingesting from the source. Bronze is your safety net.

---

## 2. Source Layer

**File:** `Source.py`

The source table simulates an **OLTP (Online Transaction Processing)** database — the kind of operational system that generates raw business data (e.g., an e-commerce order management system).

### Schema

```sql
CREATE TABLE IF NOT EXISTS datamodeling.default.source_data
(
    order_id        INT PRIMARY KEY,   -- unique order identifier
    order_date      DATE,              -- used as the watermark column for incremental loads
    customer_id     INT,
    customer_name   VARCHAR(100),
    customer_email  VARCHAR(100),
    product_id      INT,
    product_name    VARCHAR(100),
    product_category VARCHAR(50),
    quantity        INT,
    unit_price      DECIMAL(10, 2),
    payment_type    VARCHAR(50),
    country         VARCHAR(50),
    last_updated    DATE               -- tracks when the record was last modified in the source
)
```

### Two-Phase Load Pattern

The notebook demonstrates two load phases:

**Phase 1 — Initial Load** (3 orders on 2024-07-01):
```sql
INSERT INTO datamodeling.default.source_data VALUES 
(1001, '2024-07-01', 1, 'Alice Johnson', ...),
(1002, '2024-07-01', 2, 'Bob Smith', ...),
(1003, '2024-07-01', 3, 'Charlie Brown', ...);
```

**Phase 2 — Incremental Load** (2 new orders on 2024-07-02):
```sql
-- Note: customer_id=1 (Alice) appears again — tests the Silver MERGE upsert
INSERT INTO datamodeling.default.source_data VALUES 
(1004, '2024-07-02', 4, 'David Lee', ...),
(1005, '2024-07-02', 1, 'Alice Johnson', ...);
```

> 💡 **Interview Tip:** The `last_updated` column is critical for **Change Data Capture (CDC)**. In production, you'd use this column (or a database transaction log) to detect which records changed since the last pipeline run, rather than scanning the entire table.

---

## 3. Bronze Layer — Raw Ingestion

**File:** `Bronze.py`

The Bronze layer ingests data from the source using a **watermark-based incremental load**. It stores data exactly as it arrives — no transformations, no cleansing.

### Watermark Pattern

```python
# Check if bronze table exists — if yes, get the last loaded date as the watermark.
# If no (first run), default to '1000-01-01' to load ALL records.
if spark.catalog.tableExists("datamodeling.bronze.bronze_table"):
    last_load_date = spark.sql(
        "SELECT max(order_date) FROM datamodeling.bronze.bronze_table"
    ).collect()[0][0]
else:
    last_load_date = '1000-01-01'
```

```python
# Only pull records newer than the watermark — incremental filter.
spark.sql(f"""
    SELECT * FROM datamodeling.default.source_data
    WHERE order_date > '{last_load_date}'
""").createOrReplaceTempView("bronze_source")
```

```sql
-- Write to bronze — raw copy, no transformations.
CREATE OR REPLACE TABLE datamodeling.bronze.bronze_table
AS SELECT * FROM bronze_source
```

### How the Watermark Works

| Run | `last_load_date` | Records loaded |
|---|---|---|
| First run (table doesn't exist) | `1000-01-01` | All 3 records (2024-07-01) |
| Second run (after incremental insert) | `2024-07-01` | 2 new records (2024-07-02) |

> 💡 **Interview Tip:** The `collect()[0][0]` pattern extracts a single scalar value from a Spark DataFrame. It's fine for a single-row aggregation like `MAX()`, but never use `collect()` on large DataFrames — it pulls all data to the driver and causes OOM errors.

> 💡 **Interview Tip:** `CREATE OR REPLACE TABLE … AS SELECT` (CTAS) is an atomic operation in Delta Lake — it either fully succeeds or fully fails. This makes it safe for pipeline retries.

---

## 4. Silver Layer — Enrichment & Upsert

**File:** `Silver.py`

The Silver layer applies **data quality rules and enrichment** to the Bronze data, then uses a **MERGE upsert** to keep the silver table current.

### Enrichment Step

```python
# Add two enrichment columns before loading into silver:
#   Customer_Name_Upper — standardised uppercase name for consistent joins/reporting
#   processDate         — audit column recording when this record was processed
spark.sql("""
    SELECT *,
        upper(customer_name) AS Customer_Name_Upper,
        date(current_timestamp()) AS processDate
    FROM datamodeling.bronze.bronze_table
""").createOrReplaceTempView("silver_source")
```

### Idempotent Table Creation

```python
# First run: create the silver table from silver_source (initial load).
# Subsequent runs: table already exists — skip creation, go straight to MERGE.
# This prevents accidental data loss from re-running the notebook.
if spark.catalog.tableExists('datamodeling.silver.silver_table'):
    pass
else:
    spark.sql("""
        CREATE TABLE IF NOT EXISTS datamodeling.silver.silver_table
        AS SELECT * FROM silver_source
    """)
```

### Silver MERGE (Upsert)

```sql
-- Upsert: update existing orders, insert new ones.
-- order_id is the natural key used to match records.
MERGE INTO datamodeling.silver.silver_table
USING silver_source
ON datamodeling.silver.silver_table.order_id = silver_source.order_id
WHEN MATCHED THEN UPDATE SET *      -- overwrite if order already exists
WHEN NOT MATCHED THEN INSERT *      -- insert if brand new
```

### Why MERGE at the Silver Layer?

Without MERGE, re-running the pipeline would create **duplicate rows**. MERGE ensures the silver table always reflects the current state of each order — no duplicates, no stale data.

> 💡 **Interview Tip:** The Silver MERGE is an **SCD Type 1 pattern** — it overwrites existing records without preserving history. If you needed to track how an order changed over time (e.g., status updates), you'd use SCD Type 2 here instead.

> 💡 **Interview Tip:** `UPDATE SET *` is a shorthand that updates ALL columns in the target row with the corresponding source values. It's convenient but risky if the source and target schemas differ — always verify schema compatibility first.

---

## 5. Gold Layer — Star Schema

**File:** `Gold.py`

The Gold layer transforms the clean Silver data into a **Star Schema** — the standard data warehouse design pattern optimised for analytical queries.

### Star Schema Diagram

```
                         ┌─────────────────┐
                         │  DimCustomers   │
                         │  ─────────────  │
                         │  customer_id    │
                         │  customer_name  │
                         │  customer_email │
                         │  DimCustomerKey │◄─────────────┐
                         └─────────────────┘              │
                                                          │
┌─────────────────┐      ┌──────────────────────────┐    │   ┌─────────────────┐
│  DimProducts    │      │        FactSales          │    │   │   DimRegions    │
│  ─────────────  │      │  ──────────────────────  │    │   │  ─────────────  │
│  product_id     │      │  DimSaleKey    (FK)       │    │   │  country        │
│  product_name   │◄─────┤  DimCustomerKey (FK)      ├────┘   │  DimRegionKey   │◄──┐
│  product_cat    │      │  DimProductKey  (FK)      │        └─────────────────┘   │
│  DimProductKey  │      │  DimRegionKey   (FK)      ├───────────────────────────────┘
└─────────────────┘      │  DimPaymentKey  (FK)      │
                         │  quantity      (measure)  │    ┌─────────────────┐
                         │  unit_price    (measure)  ├───►│  DimPayments    │
                         └──────────────┬────────────┘    │  ─────────────  │
                                        │                  │  payment_type   │
                                        ▼                  │  DimPaymentKey  │
                               ┌─────────────────┐        └─────────────────┘
                               │    DimSales     │
                               │  ─────────────  │
                               │  order_id       │
                               │  order_date     │
                               │  DimSaleKey     │
                               └─────────────────┘
```

### Surrogate Key Pattern (CTE + ROW_NUMBER)

All dimension tables use the same two-step pattern:

```sql
-- Step 1 (CTE): deduplicate natural keys using DISTINCT
-- Step 2 (outer SELECT): assign surrogate key with ROW_NUMBER()
CREATE OR REPLACE TABLE datamodeling.gold.DimCustomers
AS
WITH rem_dup AS (
    SELECT DISTINCT(customer_id), customer_email, customer_name, Customer_Name_Upper
    FROM datamodeling.silver.silver_table
)
SELECT *,
    -- No PARTITION BY = single global sequence across all customers
    -- ORDER BY customer_id = consistent key assignment
    ROW_NUMBER() OVER (ORDER BY customer_id) AS DimCustomerKey
FROM rem_dup;
```

### Fact Table — Resolving Surrogate Keys

```sql
-- FactSales: measures (quantity, unit_price) + foreign keys to all 5 dimensions.
-- LEFT JOIN preserves all fact rows even if a dimension lookup fails.
CREATE OR REPLACE TABLE datamodeling.gold.FactSales AS
SELECT
    S.DimSaleKey,
    C.DimCustomerKey,   -- resolved via customer_id
    P.DimProductKey,    -- resolved via product_id
    R.DimRegionKey,     -- resolved via country
    PY.DimPaymentKey,   -- resolved via payment_type
    F.quantity,
    F.unit_price
FROM datamodeling.silver.silver_table F
LEFT JOIN datamodeling.gold.dimcustomers C ON F.customer_id  = C.customer_id
LEFT JOIN datamodeling.gold.dimproducts  P ON F.product_id   = P.product_id
LEFT JOIN datamodeling.gold.dimregions   R ON F.country      = R.country
LEFT JOIN datamodeling.gold.dimpayments PY ON F.payment_type = PY.payment_type
LEFT JOIN datamodeling.gold.dimsales     S ON F.order_id     = S.order_id;
```

### Dimension Tables Summary

| Table | Natural Key | Surrogate Key | Attributes |
|---|---|---|---|
| DimCustomers | customer_id | DimCustomerKey | name, email, uppercase name |
| DimProducts | product_id | DimProductKey | name, category |
| DimPayments | payment_type | DimPaymentKey | payment method |
| DimRegions | country | DimRegionKey | country |
| DimSales | order_id | DimSaleKey | full order record |

> 💡 **Interview Tip:** Why 5 dimensions including DimSales? In a strict Star Schema, DimSales would typically be the fact table itself. Here it acts as a **degenerate dimension** — carrying descriptive order attributes alongside the fact measures. This is a valid pattern when you need to query order details without joining back to the fact table.

> 💡 **Interview Tip:** `LEFT JOIN` vs `INNER JOIN` in the fact table load — always use `LEFT JOIN`. An `INNER JOIN` silently drops fact rows when a dimension record is missing (late-arriving dimension), causing **data loss** that's hard to detect.

---

## 6. SCD Type 1 — Overwrite In-Place

**File:** `SCDs.py`

**SCD Type 1** is the simplest way to handle dimension changes: **overwrite the old value with the new one**. No history is kept — only the current state exists.

### When to Use SCD Type 1
- You only need the **current state** of the data
- Historical values are not needed for reporting
- Examples: fixing a typo in a product name, updating a contact email

### The MERGE

```sql
-- SCD Type 1 MERGE:
-- Match condition: prod_id (natural key)
-- WHEN MATCHED AND src.processDate >= trg.processDate:
--   Only update if source is newer — prevents stale data overwriting fresh data.
--   UPDATE SET * overwrites all columns in-place.
-- WHEN NOT MATCHED: INSERT * — adds new products.
MERGE INTO datamodeling.gold.scdtyp1_table AS trg
USING src
ON src.prod_id = trg.prod_id
WHEN MATCHED AND src.processDate >= trg.processDate THEN UPDATE SET *
WHEN NOT MATCHED THEN INSERT *
```

### Walkthrough

**Before MERGE** — `scdtyp1_table`:

| prod_id | prod_name | prod_cat | processDate |
|---|---|---|---|
| 1 | prod1 | cat1 | 2024-07-01 |
| 2 | prod2 | cat2 | 2024-07-01 |
| 3 | prod3 | cat3 | 2024-07-01 |

**Source update:** `prod_id=3` category changes to `'newcategory'`

**After MERGE** — `scdtyp1_table`:

| prod_id | prod_name | prod_cat | processDate |
|---|---|---|---|
| 1 | prod1 | cat1 | 2024-07-01 |
| 2 | prod2 | cat2 | 2024-07-01 |
| 3 | prod3 | **newcategory** | 2024-07-01 |

The old category `'cat3'` is **gone forever** — that's SCD Type 1.

> 💡 **Interview Tip:** The `WHEN MATCHED AND src.processDate >= trg.processDate` condition is a **safety guard** — it prevents an older source record from overwriting a newer target record. This is important in pipelines where records can arrive out of order.

---

## 7. SCD Type 2 — Full History

**File:** `SCDs.py`

**SCD Type 2** preserves the **complete history** of dimension changes. Instead of overwriting, it expires the old row and inserts a new one. Every version of a record is kept.

### Extra Columns Required

| Column | Purpose | Active value | Expired value |
|---|---|---|---|
| `start_date` | When this version became active | timestamp of insert | unchanged |
| `end_date` | When this version was superseded | `3000-01-01` (sentinel) | timestamp of expiry |
| `is_current` | Is this the active version? | `'Y'` | `'N'` |

### The Dual-MERGE Pattern

SCD Type 2 requires **two sequential MERGE statements**:

#### MERGE-1: Expire Changed Records

```sql
-- Find rows in the target that have changed in the source.
-- Mark them as expired: set end_date = now, is_current = 'N'.
-- Does NOT insert the new version yet — that's MERGE-2's job.
MERGE INTO datamodeling.gold.scdtype2_table AS trg
USING src
ON src.prod_id = trg.prod_id
AND trg.is_current = 'Y'                    -- only look at active rows
WHEN MATCHED AND (
    src.prod_cat    <> trg.prod_cat OR       -- category changed
    src.processDate <> trg.processDate OR    -- date changed
    src.prod_name   <> trg.prod_name         -- name changed
) THEN
    UPDATE SET
        trg.end_date   = current_timestamp(),  -- record when this version expired
        trg.is_current = 'N'                   -- mark as historical
```

#### MERGE-2: Insert New Version

```sql
-- After MERGE-1, changed rows have is_current = 'N'.
-- So they no longer match the condition (trg.is_current = 'Y').
-- This means they fall into WHEN NOT MATCHED → INSERT.
-- Both updated records AND brand-new products are inserted as fresh active rows.
MERGE INTO datamodeling.gold.scdtype2_table AS trg
USING src
ON trg.prod_id = src.prod_id
AND trg.is_current = 'Y'
WHEN NOT MATCHED THEN INSERT (
    prod_id, prod_name, prod_cat, processDate,
    start_date, end_date, is_current
) VALUES (
    src.prod_id, src.prod_name, src.prod_cat, src.processDate,
    src.start_date,       -- current_timestamp (active from now)
    src.end_date,         -- 3000-01-01 (no end date yet)
    src.is_current        -- 'Y'
)
```

### Walkthrough

**Initial load** — `scdtype2_table` after first MERGE pair:

| prod_id | prod_cat | start_date | end_date | is_current |
|---|---|---|---|---|
| 1 | cat1 | 2024-07-01 | 3000-01-01 | Y |
| 2 | cat2 | 2024-07-01 | 3000-01-01 | Y |
| 3 | cat3 | 2024-07-01 | 3000-01-01 | Y |

**Source update:** `prod_id=3` category changes to `'newcategory'`

**After second MERGE pair** — `scdtype2_table`:

| prod_id | prod_cat | start_date | end_date | is_current |
|---|---|---|---|---|
| 1 | cat1 | 2024-07-01 | 3000-01-01 | Y |
| 2 | cat2 | 2024-07-01 | 3000-01-01 | Y |
| 3 | cat3 | 2024-07-01 | **2024-07-02** | **N** |
| 3 | **newcategory** | **2024-07-02** | 3000-01-01 | **Y** |

Both versions of `prod_id=3` are preserved — that's SCD Type 2.

### SCD Type 1 vs SCD Type 2

| Attribute | SCD Type 1 | SCD Type 2 |
|---|---|---|
| History preserved? | ❌ No — overwritten | ✅ Yes — full history |
| Rows per entity | 1 (always current) | Multiple (one per version) |
| Extra columns | None | `start_date`, `end_date`, `is_current` |
| MERGE operations | 1 | 2 (expire then insert) |
| Storage cost | Low | Higher |
| Use case | Typo corrections, current-state only | Audit trails, historical reporting |
| Example | Fix product name | Track customer address changes |

> 💡 **Interview Tip:** The most important thing to explain about SCD Type 2 is **why two MERGEs are needed**. MERGE-1 expires the old row. MERGE-2 inserts the new version. You can't do both in one MERGE because the `WHEN MATCHED` and `WHEN NOT MATCHED` clauses can't both fire for the same row in a single statement.

> 💡 **Interview Tip:** The sentinel value `end_date = '3000-01-01'` (or `9999-12-31`) is a common pattern for "no end date yet". It avoids NULL handling in date comparisons and makes it easy to filter active records: `WHERE end_date = '3000-01-01'` or `WHERE is_current = 'Y'`.

---

## 8. Interview Quick Reference

A self-contained cheat sheet — read this the night before an interview.

---

### Medallion Architecture
- Three layers: **Bronze** (raw), **Silver** (cleansed), **Gold** (analytics-ready).
- Bronze = exact copy of source, no transformations. Silver = quality rules + enrichment + MERGE. Gold = Star Schema for BI.
- Key benefit: if a transformation bug is found, reprocess from Bronze without re-ingesting from source.
- Each layer is stored as a **Delta Lake table** — supports ACID transactions, time travel, and schema enforcement.

### Incremental Loading (Bronze)
- Watermark pattern: `WHERE order_date > last_load_date` — only load new records.
- First run: `last_load_date = '1000-01-01'` → loads everything. Subsequent runs: `MAX(order_date)` from bronze.
- `spark.catalog.tableExists()` — checks if a table exists before querying it (avoids AnalysisException on first run).
- `collect()[0][0]` — extracts a scalar value from a Spark DataFrame. Only safe for single-row results.

### Silver MERGE
- `MERGE INTO … USING … ON …` — upsert: update existing rows, insert new ones.
- `WHEN MATCHED THEN UPDATE SET *` — overwrites all columns. `WHEN NOT MATCHED THEN INSERT *` — inserts new row.
- Silver MERGE is SCD Type 1 — always current state, no history.
- `upper(customer_name)` + `date(current_timestamp())` — enrichment columns added at Silver layer.

### Star Schema (Gold)
- **Fact table**: measures (quantity, unit_price) + foreign keys to all dimensions.
- **Dimension tables**: descriptive context (who, what, where, how paid).
- Surrogate key pattern: `WITH rem_dup AS (SELECT DISTINCT …) SELECT *, ROW_NUMBER() OVER (ORDER BY …) AS Key FROM rem_dup`.
- `LEFT JOIN` in fact table load — preserves all fact rows even if a dimension lookup fails.
- 5 dimensions in this model: DimCustomers, DimProducts, DimPayments, DimRegions, DimSales.

### SCD Type 1
- Overwrite in-place — no history. One row per entity, always current.
- `WHEN MATCHED AND src.processDate >= trg.processDate THEN UPDATE SET *` — date guard prevents stale overwrites.
- Use when: typo corrections, current-state reporting, no audit trail needed.

### SCD Type 2
- Full history — multiple rows per entity, one per version.
- Extra columns: `start_date`, `end_date`, `is_current` (`'Y'`/`'N'`).
- Dual-MERGE pattern: **MERGE-1** expires changed rows (`is_current = 'N'`), **MERGE-2** inserts new version.
- Sentinel value: `end_date = '3000-01-01'` means "currently active".
- Filter active records: `WHERE is_current = 'Y'` or `WHERE end_date = '3000-01-01'`.
- Use when: audit trails, historical reporting, regulatory compliance.

### Key Keywords
- `MERGE INTO … USING … ON` — upsert statement
- `WHEN MATCHED THEN UPDATE SET *` — SCD Type 1 overwrite
- `WHEN NOT MATCHED THEN INSERT *` — insert new records
- `ROW_NUMBER() OVER (ORDER BY …)` — surrogate key generation
- `spark.catalog.tableExists()` — idempotent pipeline check
- `CREATE OR REPLACE TABLE … AS SELECT` — atomic CTAS in Delta Lake
- `is_current = 'Y'` / `end_date = '3000-01-01'` — SCD Type 2 active record filter

---

*Built on Databricks | PySpark | Delta Lake | Medallion Architecture | Star Schema | SCD Patterns*
