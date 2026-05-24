# Databricks notebook source

# MAGIC %md
# MAGIC ### **Dim Customers**

# COMMAND ----------

# MAGIC %sql
# MAGIC -- DimCustomers — dimension table for customer context.
# MAGIC -- Step 1 (CTE rem_dup): deduplicate by customer_id using DISTINCT — one row per customer.
# MAGIC -- Step 2 (outer SELECT): assign a surrogate key DimCustomerKey using ROW_NUMBER().
# MAGIC --   ROW_NUMBER() OVER (ORDER BY customer_id) — no PARTITION BY, so a single global sequence.
# MAGIC --   Surrogate key is preferred over natural key (customer_id) because natural keys can change.
# MAGIC CREATE OR REPLACE TABLE datamodeling.gold.DimCustomers
# MAGIC AS
# MAGIC WITH rem_dup AS
# MAGIC (
# MAGIC SELECT 
# MAGIC   DISTINCT(customer_id),
# MAGIC   customer_email,
# MAGIC   customer_name,
# MAGIC   Customer_Name_Upper
# MAGIC FROM datamodeling.silver.silver_table
# MAGIC )
# MAGIC SELECT * ,
# MAGIC       row_number() OVER (ORDER BY customer_id) as DimCustomerKey
# MAGIC FROM rem_dup

# COMMAND ----------

# MAGIC %md
# MAGIC ### **Dim Products**

# COMMAND ----------

# MAGIC %sql
# MAGIC -- DimProducts — dimension table for product context.
# MAGIC -- CTE rem_dup deduplicates by product_id; outer query assigns DimProductKey surrogate key.
# MAGIC -- ORDER BY product_id ensures consistent key assignment across pipeline runs
# MAGIC -- (as long as no new products are inserted mid-run).
# MAGIC CREATE OR REPLACE TABLE datamodeling.gold.DimProducts
# MAGIC AS
# MAGIC WITH rem_dup AS
# MAGIC (
# MAGIC SELECT 
# MAGIC   DISTINCT(product_id),
# MAGIC   product_name,
# MAGIC   product_category
# MAGIC FROM 
# MAGIC   datamodeling.silver.silver_table
# MAGIC )
# MAGIC SELECT * ,
# MAGIC       row_number() OVER (ORDER BY product_id) as DimProductKey
# MAGIC FROM rem_dup

# COMMAND ----------

# MAGIC %sql
# MAGIC select * from datamodeling.gold.dimproducts

# COMMAND ----------

# MAGIC %md
# MAGIC ### **Dim Payments**

# COMMAND ----------

# MAGIC %sql
# MAGIC -- DimPayments — dimension table for payment method context.
# MAGIC -- Deduplicates payment_type values (e.g., 'Credit Card', 'PayPal') and assigns a surrogate key.
# MAGIC -- Separating payment type into its own dimension allows easy filtering/grouping in FactSales queries.
# MAGIC CREATE OR REPLACE TABLE datamodeling.gold.DimPayments
# MAGIC WITH rem_dup AS 
# MAGIC (
# MAGIC SELECT 
# MAGIC   DISTINCT(payment_type)
# MAGIC FROM datamodeling.silver.silver_table
# MAGIC ) 
# MAGIC SELECT *, row_number() OVER (ORDER BY payment_type) as DimPaymentKey FROM rem_dup

# COMMAND ----------

# MAGIC   %sql
# MAGIC   SELECT * FROM datamodeling.gold.DimPayments

# COMMAND ----------

# MAGIC %md
# MAGIC ### **Dim Region**

# COMMAND ----------

# MAGIC %sql
# MAGIC -- DimRegions — dimension table for geographic context.
# MAGIC -- Deduplicates country values and assigns DimRegionKey surrogate key.
# MAGIC -- In a production DWH, this would typically include region, continent, and timezone columns.
# MAGIC CREATE OR REPLACE TABLE datamodeling.gold.DimRegions
# MAGIC WITH rem_dup AS 
# MAGIC (
# MAGIC SELECT 
# MAGIC   DISTINCT(country)
# MAGIC FROM datamodeling.silver.silver_table
# MAGIC ) 
# MAGIC SELECT *, row_number() OVER (ORDER BY country) as DimRegionKey FROM rem_dup

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT * FROM datamodeling.gold.dimregions

# COMMAND ----------

# MAGIC %md
# MAGIC ### **Dim Sales**

# COMMAND ----------

# MAGIC %sql
# MAGIC -- DimSales — a denormalised dimension that carries the full order record.
# MAGIC -- DimSaleKey is the surrogate key for each individual sale/order.
# MAGIC -- This dimension is used in FactSales to link measures back to the full order context.
# MAGIC -- Note: in a strict Star Schema, this would typically be the fact table itself;
# MAGIC -- here it acts as a bridge dimension carrying descriptive order attributes.
# MAGIC CREATE OR REPLACE TABLE datamodeling.gold.DimSales
# MAGIC AS
# MAGIC SELECT 
# MAGIC  row_number() OVER (ORDER BY order_id) as DimSaleKey,
# MAGIC  order_id,
# MAGIC  order_date,
# MAGIC  customer_id,
# MAGIC  customer_name,
# MAGIC  customer_email,
# MAGIC  product_id,
# MAGIC  product_name,
# MAGIC  product_category,
# MAGIC  payment_type,
# MAGIC  country,
# MAGIC  last_updated,
# MAGIC  Customer_Name_Upper,
# MAGIC  processDate
# MAGIC FROM
# MAGIC   datamodeling.silver.silver_table

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT * FROM datamodeling.gold.dimsales

# COMMAND ----------

# MAGIC %md
# MAGIC ### **FACT TABLE**

# COMMAND ----------

# MAGIC %sql
# MAGIC -- FactSales — the central fact table of the Star Schema.
# MAGIC -- Stores measurable business events: quantity sold and unit price per order.
# MAGIC -- All dimension foreign keys are resolved via LEFT JOINs on natural keys:
# MAGIC --   C.DimCustomerKey  ← joined on customer_id
# MAGIC --   P.DimProductKey   ← joined on product_id
# MAGIC --   R.DimRegionKey    ← joined on country
# MAGIC --   PY.DimPaymentKey  ← joined on payment_type
# MAGIC --   S.DimSaleKey      ← joined on order_id
# MAGIC -- LEFT JOIN is used to preserve all fact rows even if a dimension lookup fails (late-arriving dimension).
# MAGIC CREATE OR REPLACE TABLE datamodeling.gold.FactSales
# MAGIC AS
# MAGIC SELECT 
# MAGIC   S.DimSaleKey,
# MAGIC   C.DimCustomerKey,
# MAGIC   P.DimProductKey,
# MAGIC   R.DimRegionKey,
# MAGIC   PY.DimPaymentKey,
# MAGIC   F.quantity,
# MAGIC   F.unit_price
# MAGIC FROM 
# MAGIC   datamodeling.silver.silver_table F
# MAGIC LEFT JOIN 
# MAGIC   datamodeling.gold.dimcustomers C
# MAGIC   ON F.customer_id = C.customer_id
# MAGIC LEFT JOIN 
# MAGIC   datamodeling.gold.dimproducts P
# MAGIC   ON F.product_id = P.product_id
# MAGIC LEFT JOIN 
# MAGIC   datamodeling.gold.dimregions R
# MAGIC   ON F.country = R.country
# MAGIC LEFT JOIN 
# MAGIC   datamodeling.gold.dimpayments PY
# MAGIC   ON F.payment_type = PY.payment_type
# MAGIC LEFT JOIN 
# MAGIC   datamodeling.gold.dimsales S
# MAGIC   ON F.order_id = S.order_id

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT * FROM datamodeling.gold.FactSales

# COMMAND ----------
