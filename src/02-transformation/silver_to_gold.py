# Databricks notebook source
# MAGIC %md
# MAGIC **Data Engineering Pipeline: Silver To Gold Layer (Spark SQL)**
# MAGIC
# MAGIC - **Domain:** Global Supply Chain Analytics
# MAGIC
# MAGIC - **Description:** Generates optimized Dimension and Fact tables. Implements a robust currency conversion logic (USD to VND) with a date-match fallback mechanism to handle historical data gaps.

# COMMAND ----------

# MAGIC %md
# MAGIC ##BUILD DIMENSION - CUSTOMERS

# COMMAND ----------

# Extracts unique customer profiles
spark.sql("""
    CREATE OR REPLACE TABLE workspace.default.gold_dim_customers AS
    SELECT 
        customer_id AS customer_key,
        customer_fname AS first_name,
        customer_lname AS last_name,
        customer_segment AS segment,
        customer_city AS city,
        customer_state AS state,
        customer_country AS country
    FROM workspace.default.silver_dataco_orders
    WHERE customer_id IS NOT NULL
    GROUP BY 1, 2, 3, 4, 5, 6, 7
""")
print("INFO: Dimension table 'gold_dim_customers' created successfully.")

# COMMAND ----------

# MAGIC %md
# MAGIC ##BUILD DIMENSION - PRODUCTS

# COMMAND ----------

# Extracts unique product catalog information
spark.sql("""
    CREATE OR REPLACE TABLE workspace.default.gold_dim_products AS
    SELECT 
        product_card_id AS product_key,
        product_name,
        category_name,
        department_name,
        CAST(product_price AS DECIMAL(18,2)) AS unit_price_usd
    FROM workspace.default.silver_dataco_orders
    WHERE product_card_id IS NOT NULL
    GROUP BY 1, 2, 3, 4, 5
""")
print("INFO: Dimension table 'gold_dim_products' created successfully.")

# COMMAND ----------

# MAGIC %md
# MAGIC ##BUILD FACT TABLE - SALES & SUPPLY CHAIN PERFORMANCE

# COMMAND ----------

# The central table containing quantitative metrics, foreign keys, and the API currency JOIN
spark.sql("""
    CREATE OR REPLACE TABLE workspace.default.gold_fact_sales AS
    WITH latest_exchange_rate AS (
        SELECT usd_to_vnd_rate 
        FROM workspace.default.silver_currency_rates 
        ORDER BY ingestion_timestamp DESC 
        LIMIT 1
    )
    SELECT 
        o.order_item_id AS fact_sales_key,
        o.order_id,
        o.customer_id AS customer_key,
        o.product_card_id AS product_key,
        o.order_date_parsed AS order_timestamp,
        o.shipping_date_parsed AS shipping_timestamp,
        o.delivery_status,
        o.late_delivery_risk,
        o.sales_amount AS sales_usd,
        o.order_profit AS profit_usd,
        
        -- Use matched date rate, fallback to latest API rate, fallback to stable default
        CAST(
            COALESCE(c.usd_to_vnd_rate, (SELECT usd_to_vnd_rate FROM latest_exchange_rate), 25450.00) 
            AS DECIMAL(18,2)
        ) AS applied_exchange_rate,
        
        -- Currency Conversion Calculations
        CAST(
            o.sales_amount * COALESCE(c.usd_to_vnd_rate, (SELECT usd_to_vnd_rate FROM latest_exchange_rate), 25450.00) 
            AS DECIMAL(18,2)
        ) AS sales_vnd,
        
        CAST(
            o.order_profit * COALESCE(c.usd_to_vnd_rate, (SELECT usd_to_vnd_rate FROM latest_exchange_rate), 25450.00) 
            AS DECIMAL(18,2)
        ) AS profit_vnd
        
    FROM workspace.default.silver_dataco_orders o
    
    -- Enterprise Left Join with Currency Table
    LEFT JOIN workspace.default.silver_currency_rates c
        ON TO_DATE(o.order_date_parsed) = c.rate_effective_date
""")
print("INFO: Fact table 'gold_fact_sales' created successfully with VND currency conversion.")
print("SUCCESS: Silver to Gold pipeline completed! Star Schema is fully optimized and ready for BI Tools.")

# COMMAND ----------

# MAGIC %md
# MAGIC ##DATA QUALITY VERIFICATION

# COMMAND ----------

# Verify that the metrics in the Fact table are populated and converted to VND successfully
print("INFO: Displaying data sample from gold_fact_sales...")
df_fact_check = spark.table("workspace.default.gold_fact_sales")
display(df_fact_check.select("order_id", "sales_usd", "applied_exchange_rate", "sales_vnd", "delivery_status").limit(5))

# COMMAND ----------

# Print out row counts to ensure no data loss during transformations
print(f"Total Rows in Customer Dim: {spark.table('workspace.default.gold_dim_customers').count()}")
print(f"Total Rows in Product Dim: {spark.table('workspace.default.gold_dim_products').count()}")
print(f"Total Rows in Sales Fact: {spark.table('workspace.default.gold_fact_sales').count()}")