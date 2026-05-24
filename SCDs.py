# Databricks notebook source

# MAGIC %md
# MAGIC ### **SCD TYPE - 1**

# COMMAND ----------

# MAGIC %sql
# MAGIC -- SCD Type 1 source table — simulates a product catalog from an operational system.
# MAGIC -- processDate tracks when the record was last updated in the source.
# MAGIC CREATE TABLE datamodeling.default.scdtyp1_source
# MAGIC (
# MAGIC   prod_id INT,
# MAGIC   prod_name STRING,
# MAGIC   prod_cat STRING,
# MAGIC   processDate DATE
# MAGIC )

# COMMAND ----------

# MAGIC %sql
# MAGIC -- Initial seed data — 3 products loaded into the source table.
# MAGIC INSERT INTO datamodeling.default.scdtyp1_source
# MAGIC VALUES
# MAGIC (1,'prod1','cat1',CURRENT_DATE()),
# MAGIC (2,'prod2','cat2',CURRENT_DATE()),
# MAGIC (3,'prod3','cat3',CURRENT_DATE())

# COMMAND ----------

# MAGIC %sql
# MAGIC -- SCD Type 1 target dimension table in the Gold layer.
# MAGIC -- No history columns (start_date, end_date, is_current) — Type 1 only keeps current state.
# MAGIC CREATE TABLE datamodeling.gold.scdtyp1_table
# MAGIC (
# MAGIC   prod_id INT,
# MAGIC   prod_name STRING,
# MAGIC   prod_cat STRING,
# MAGIC   processDate DATE
# MAGIC )

# COMMAND ----------

# Register source as a temp view so the MERGE SQL cell can reference it.
spark.sql("select * from datamodeling.default.scdtyp1_source").createOrReplaceTempView("src")

# COMMAND ----------

# MAGIC %sql
# MAGIC -- SCD Type 1 MERGE — overwrites existing records in-place; no history preserved.
# MAGIC -- Match condition: prod_id is the natural key.
# MAGIC -- WHEN MATCHED AND src.processDate >= trg.processDate:
# MAGIC --   Only update if the source record is newer or equal — prevents older data overwriting newer.
# MAGIC --   UPDATE SET * overwrites all columns with source values (name, category, date).
# MAGIC -- WHEN NOT MATCHED: INSERT * — adds brand-new products that don't exist in the target yet.
# MAGIC MERGE INTO datamodeling.gold.scdtyp1_table AS trg
# MAGIC USING src
# MAGIC ON src.prod_id = trg.prod_id
# MAGIC WHEN MATCHED AND src.processDate >= trg.processDate THEN UPDATE SET *
# MAGIC WHEN NOT MATCHED THEN INSERT *

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT * FROM datamodeling.gold.scdtyp1_table

# COMMAND ----------

# MAGIC %sql
# MAGIC -- Simulate a product category change in the source system.
# MAGIC -- prod_id=3 category changes from 'cat3' to 'newcategory'.
# MAGIC -- Re-running the MERGE above will overwrite the old category — demonstrating SCD Type 1 behaviour.
# MAGIC UPDATE datamodeling.default.scdtyp1_source SET prod_cat = 'newcategory'
# MAGIC WHERE prod_id = 3

# COMMAND ----------

# MAGIC %md
# MAGIC # **SCD TYPE 2**

# COMMAND ----------

# MAGIC %md
# MAGIC ### **Source Creation**

# COMMAND ----------

# MAGIC %sql
# MAGIC -- SCD Type 2 source table — same structure as Type 1 source.
# MAGIC -- The difference is entirely in how the target table handles changes.
# MAGIC CREATE TABLE datamodeling.default.scdtyp2_source
# MAGIC (
# MAGIC   prod_id INT,
# MAGIC   prod_name STRING,
# MAGIC   prod_cat STRING,
# MAGIC   processDate DATE
# MAGIC )

# COMMAND ----------

# MAGIC %sql
# MAGIC -- Initial seed data — same 3 products as Type 1 for easy comparison.
# MAGIC INSERT INTO datamodeling.default.scdtyp2_source
# MAGIC VALUES
# MAGIC (1,'prod1','cat1',CURRENT_DATE()),
# MAGIC (2,'prod2','cat2',CURRENT_DATE()),
# MAGIC (3,'prod3','cat3',CURRENT_DATE())

# COMMAND ----------

# MAGIC %md
# MAGIC ### **Target Table**

# COMMAND ----------

# MAGIC %sql
# MAGIC -- SCD Type 2 target table — has 3 extra columns compared to Type 1:
# MAGIC --   start_date:  when this version of the record became active
# MAGIC --   end_date:    when this version was superseded (9999/3000 = still active)
# MAGIC --   is_current:  'Y' = active record, 'N' = expired/historical record
# MAGIC -- Multiple rows can exist for the same prod_id — each row is a different version.
# MAGIC CREATE TABLE datamodeling.gold.scdtype2_table
# MAGIC (
# MAGIC   prod_id INT,
# MAGIC   prod_name STRING,
# MAGIC   prod_cat STRING,
# MAGIC   processDate DATE,
# MAGIC   start_date DATE,
# MAGIC   end_date DATE,
# MAGIC   is_current STRING
# MAGIC )

# COMMAND ----------

# MAGIC %md
# MAGIC **Adding additional 3 columns for SCD Type - 2**

# COMMAND ----------

# Enrich the source with SCD Type 2 tracking columns before the MERGE:
#   start_date  = current_timestamp (this version is active from now)
#   end_date    = '3000-01-01'      (sentinel value meaning "no end date yet" = currently active)
#   is_current  = 'Y'               (flag marking this as the active version)
# These columns are added to the source view so MERGE-2 can insert them directly.
spark.sql("""SELECT *,
        current_timestamp as start_date,
        CAST('3000-01-01' AS TIMESTAMP) as end_date,
        'Y' as is_current
FROM datamodeling.default.scdtyp2_source""").createOrReplaceTempView("src")

# COMMAND ----------

# MAGIC %md
# MAGIC ### **SCD TYPE 2 MEGE CONDISTIONS**
# MAGIC
# MAGIC **MERGE-1** : This command will check if we have any data in the target table that is updated in the source, and will mark it as expired. 

# COMMAND ----------

# MAGIC %sql
# MAGIC -- MERGE-1: Expire changed records (SCD Type 2 — Step 1 of 2).
# MAGIC -- Purpose: find rows in the target that have changed in the source and mark them as expired.
# MAGIC -- Match condition: prod_id matches AND target row is currently active (is_current = 'Y').
# MAGIC -- WHEN MATCHED AND any attribute changed (prod_cat, processDate, or prod_name):
# MAGIC --   Set end_date = current_timestamp (record the exact moment this version expired).
# MAGIC --   Set is_current = 'N' (mark as historical — no longer the active version).
# MAGIC -- After this MERGE, the changed rows are expired but the new version is NOT yet inserted.
# MAGIC -- MERGE-2 handles the insertion of the new version.
# MAGIC MERGE INTO datamodeling.gold.scdtype2_table AS trg
# MAGIC USING src 
# MAGIC ON src.prod_id = trg.prod_id
# MAGIC AND trg.is_current = 'Y'
# MAGIC
# MAGIC -- When We have New Data With Updates
# MAGIC WHEN MATCHED AND (
# MAGIC   src.prod_cat <> trg.prod_cat OR
# MAGIC   src.processDate <> trg.processDate OR
# MAGIC   src.prod_name <> trg.prod_name
# MAGIC ) THEN 
# MAGIC   UPDATE SET 
# MAGIC     trg.end_date = current_timestamp(),
# MAGIC     trg.is_current = 'N'

# COMMAND ----------

# MAGIC %md
# MAGIC **MERGE-2** : This command will bring all the non-expired commands bcz we have filter of "is_current = 'Y'". So, this will not bring the updated records as well bcz previous MERGE command marked it as expired. So all the new records [including updated] will be inserted in this MERGE.

# COMMAND ----------

# MAGIC %sql
# MAGIC -- MERGE-2: Insert new and updated records (SCD Type 2 — Step 2 of 2).
# MAGIC -- Match condition: prod_id matches AND target row is currently active (is_current = 'Y').
# MAGIC -- Because MERGE-1 already set is_current = 'N' for changed rows, those rows no longer
# MAGIC -- match this condition — so the updated records fall into WHEN NOT MATCHED and are INSERTED
# MAGIC -- as brand-new rows with start_date = now, end_date = 3000-01-01, is_current = 'Y'.
# MAGIC -- Truly new products (no existing row at all) also fall into WHEN NOT MATCHED and are inserted.
# MAGIC -- Result: the target table now has BOTH the expired old version AND the new active version
# MAGIC -- for any changed product — giving us full history.
# MAGIC MERGE INTO datamodeling.gold.scdtype2_table AS trg
# MAGIC USING src 
# MAGIC ON trg.prod_id = src.prod_id 
# MAGIC AND trg.is_current = 'Y' 
# MAGIC
# MAGIC WHEN NOT MATCHED THEN INSERT 
# MAGIC (
# MAGIC   prod_id,
# MAGIC   prod_name,
# MAGIC   prod_cat,
# MAGIC   processDate,
# MAGIC   start_date,
# MAGIC   end_date,
# MAGIC   is_current
# MAGIC ) VALUES (
# MAGIC   src.prod_id,
# MAGIC   src.prod_name,
# MAGIC   src.prod_cat,
# MAGIC   src.processDate,
# MAGIC   src.start_date,
# MAGIC   src.end_date,
# MAGIC   src.is_current
# MAGIC )

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT * FROM datamodeling.gold.scdtype2_table

# COMMAND ----------
