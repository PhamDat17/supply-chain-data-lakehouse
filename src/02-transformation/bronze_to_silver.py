# Databricks notebook source
# MAGIC %md
# MAGIC **Data Engineering Pipeline: Bronze To Silver Layer (Pyspar - Unity Catalog)**
# MAGIC
# MAGIC - **Domain:** Global Supply Chain Analytics
# MAGIC
# MAGIC - **Description:** Reads raw tables from Unity Catalog, sanitizes schemas, enforces precise data types, flattens JSON metrics, and persists clean datasets back into the Silver Catalog Layer.

# COMMAND ----------

# MAGIC %md
# MAGIC Import necessary libraries

# COMMAND ----------

from pyspark.sql import SparkSession
from pyspark.sql.functions import col, lower, regexp_replace, to_date, to_timestamp, current_timestamp

# COMMAND ----------

# MAGIC %md
# MAGIC Initialize spark session

# COMMAND ----------

spark = SparkSession.builder.appName("SupplyChainBronzeToSilver").getOrCreate()
print("INFO: Spark Session verified.")

# COMMAND ----------

# MAGIC %md
# MAGIC Define bronze table paths from unity catalog

# COMMAND ----------

BRONZE_ORDERS_TABLE = "workspace.default.data_co_supply_chain_dataset"
BRONZE_CURRENCY_TABLE = "workspace.default.raw_rate"

# COMMAND ----------

# MAGIC %md
# MAGIC Define target silver table paths for unity catalog

# COMMAND ----------

SILVER_ORDERS_TABLE = "workspace.default.silver_dataco_orders"
SILVER_CURRENCY_TABLE = "workspace.default.silver_currency_rates"

# COMMAND ----------

# MAGIC %md
# MAGIC ##PART A: TRANSFORMING DATACO ORDERS (BRONZE -> SILVER)

# COMMAND ----------

print(f"INFO: Loading raw DataCo orders from Bronze Table: {BRONZE_ORDERS_TABLE}")
df_raw_orders = spark.table(BRONZE_ORDERS_TABLE)

def sanitize_column_names(df):
    """
    Utility function to standardize column headers to enterprise snake_case. Removes leading/trailing spaces, converts to lowercase, and replaces special characters.
    """
    for col_name in df.columns:
        clean_name = col_name.strip().lower()
        clean_name = clean_name.replace(" ", "_") \
                               .replace("-", "_") \
                               .replace("(", "") \
                               .replace(")", "") \
                               .replace(":", "")
        df = df.withColumnRenamed(col_name, clean_name)
    return df

print("INFO: Standardizing schema metadata to snake_case structure...")
df_silver_orders = sanitize_column_names(df_raw_orders)

# Enforce strict data types for financial metrics and parse strings into Timestamps
print("INFO: Enforcing data types and parsing transaction timestamps...")
df_silver_orders = df_silver_orders \
    .withColumn("shipping_date_parsed", to_timestamp(col("shipping_date_dateorders"), "M/d/yyyy H:mm")) \
    .withColumn("order_date_parsed", to_timestamp(col("order_date_dateorders"), "M/d/yyyy H:mm")) \
    .withColumn("sales_amount", col("sales").cast("decimal(18,2)")) \
    .withColumn("order_profit", col("benefit_per_order").cast("decimal(18,2)")) \
    .withColumn("ingestion_timestamp", current_timestamp())

# Drop legacy unparsed or unformatted columns to free system execution memory
df_silver_orders = df_silver_orders.drop(
    "shipping_date_dateorders", 
    "order_date_dateorders", 
    "sales", 
    "benefit_per_order"
)

# COMMAND ----------

# MAGIC %md
# MAGIC ##PART B: PARSING CURRENCY EXCHANGE RATES JSON (BRONZE -> SILVER) 

# COMMAND ----------

print(f"INFO: Loading raw currency JSON from Bronze Table: {BRONZE_CURRENCY_TABLE}")
df_raw_currency = spark.table(BRONZE_CURRENCY_TABLE)

print("INFO: Flattening nested currency matrix schema...")
# Extract specific nodes from the nested structure using Spark SQL dot-notation
df_silver_currency = df_raw_currency.select(
    col("base_code").alias("base_currency"),
    col("conversion_rates.VND").cast("decimal(18,2)").alias("usd_to_vnd_rate"),
    to_date(col("time_last_update_utc").substr(6, 11), "dd MMM yyyy").alias("rate_effective_date"),
    current_timestamp().alias("ingestion_timestamp")
)

# COMMAND ----------

# MAGIC %md
# MAGIC ##PART C: PERSISTING TRANSFORMED DATA TO SILVER LAYER (UNITY CATALOG)

# COMMAND ----------

print(f"INFO: Saving optimized datasets to Silver Table: {SILVER_ORDERS_TABLE}")
# In enterprise environments, delta tables handle ACID transactions seamlessly
df_silver_orders.write \
    .format("delta") \
    .mode("overwrite") \
    .saveAsTable(SILVER_ORDERS_TABLE)

print(f"INFO: Saving optimized currency tracking to Silver Table: {SILVER_CURRENCY_TABLE}")
df_silver_currency.write \
    .format("delta") \
    .mode("overwrite") \
    .saveAsTable(SILVER_CURRENCY_TABLE)

print("SUCCESS: Bronze to Silver pipeline completed efficiently using Unity Catalog architecture.")