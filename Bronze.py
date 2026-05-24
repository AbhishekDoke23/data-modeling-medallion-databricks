# Databricks notebook source

# Watermark pattern — check if the bronze table already exists.
# If it does, read the maximum order_date as the high-water mark.
# If it doesn't exist yet (first run), default to '1000-01-01' so ALL records are loaded.
# This avoids a full reload on every pipeline run — only new records are ingested.
if spark.catalog.tableExists("datamodeling.bronze.bronze_table"):
    last_load_date = spark.sql("SELECT max(order_date) FROM datamodeling.bronze.bronze_table").collect()[0][0]
else:
    last_load_date = '1000-01-01'

# COMMAND ----------

last_load_date

# COMMAND ----------

# Incremental filter — only pull source records with order_date AFTER the last load date.
# Results are registered as a temp view so the next SQL cell can reference it.
# f-string interpolation injects the Python variable into the SQL query at runtime.
spark.sql(f"""SELECT * FROM datamodeling.default.source_data
WHERE order_date > '{last_load_date}'""").createOrReplaceTempView("bronze_source")

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT * FROM bronze_source

# COMMAND ----------

# MAGIC %sql
# MAGIC -- Bronze layer — raw ingestion. No transformations applied.
# MAGIC -- CREATE OR REPLACE overwrites the bronze table with the latest incremental batch.
# MAGIC -- Bronze stores data exactly as it arrives from the source — no cleansing or enrichment.
# MAGIC CREATE OR REPLACE TABLE datamodeling.bronze.bronze_table
# MAGIC AS
# MAGIC SELECT * FROM bronze_source

# COMMAND ----------
