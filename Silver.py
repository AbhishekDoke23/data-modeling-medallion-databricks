# Databricks notebook source

# Silver transformation — enrich the bronze data before loading into the silver table.
# Two enrichment columns are added:
#   Customer_Name_Upper: uppercased customer name for consistent formatting
#   processDate: the date this record was processed (audit/lineage column)
# Result is registered as a temp view for the MERGE statement below.
spark.sql("""
SELECT * ,
      upper(customer_name) as Customer_Name_Upper,
      date(current_timestamp()) as processDate
FROM datamodeling.bronze.bronze_table""").createOrReplaceTempView("silver_source")

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT * FROM silver_source

# COMMAND ----------

# MAGIC %md
# MAGIC ### **MERGE Using PySpark**

# COMMAND ----------

# Idempotent table creation — only create the silver table if it doesn't already exist.
# On the first run: creates the table from the silver_source view (initial load).
# On subsequent runs: the table already exists, so we skip creation and go straight to MERGE.
# This pattern prevents accidental data loss from re-running the notebook.
if spark.catalog.tableExists('datamodeling.silver.silver_table'):
    pass


else:
    spark.sql("""
                CREATE TABLE IF NOT EXISTS datamodeling.silver.silver_table
                AS 
                SELECT * FROM silver_source""")

# COMMAND ----------

# MAGIC %md
# MAGIC ### **MERGE USING SQL**

# COMMAND ----------

# MAGIC %sql
# MAGIC CREATE TABLE IF NOT EXISTS datamodeling.silver.silver_table
# MAGIC                 AS 
# MAGIC                 SELECT * FROM silver_source

# COMMAND ----------

# MAGIC %sql
# MAGIC -- Silver MERGE (upsert) — synchronises the silver table with the latest bronze data.
# MAGIC -- Match condition: order_id is the natural key used to identify the same record.
# MAGIC -- WHEN MATCHED:     UPDATE SET * — overwrites all columns if the order already exists
# MAGIC --                   (handles corrections or re-processed records from bronze).
# MAGIC -- WHEN NOT MATCHED: INSERT * — adds brand-new orders that don't exist in silver yet.
# MAGIC -- This is an SCD Type 1 pattern at the silver layer — no history, always current state.
# MAGIC MERGE INTO datamodeling.silver.silver_table
# MAGIC USING silver_source
# MAGIC ON datamodeling.silver.silver_table.order_id = silver_source.order_id
# MAGIC WHEN MATCHED THEN UPDATE SET *
# MAGIC WHEN NOT MATCHED THEN INSERT *

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT * FROM datamodeling.silver.silver_table

# COMMAND ----------
