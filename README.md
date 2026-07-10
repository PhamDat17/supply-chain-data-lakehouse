# Automated Supply Chain Data Lakehouse & Constant Currency Analytics Pipeline

[![Python](https://img.shields.io/badge/Python-3.9+-blue.svg?style=flat-square&logo=python)](https://www.python.org/)
[![PySpark](https://img.shields.io/badge/Apache_Spark-PySpark-orange.svg?style=flat-square&logo=apachespark)](https://spark.apache.org/)
[![Databricks](https://img.shields.io/badge/Databricks-Community_Edition-red.svg?style=flat-square&logo=databricks)](https://community.cloud.databricks.com/)
[![PowerBI](https://img.shields.io/badge/Power_BI-Desktop-yellow.svg?style=flat-square&logo=powerbi)](https://powerbi.microsoft.com/)
[![Azure](https://img.shields.io/badge/Azure-Azurite_Storage-blue.svg?style=flat-square&logo=microsoftazure)](https://azure.microsoft.com/)

An enterprise-grade, end-to-end Data Engineering and Business Intelligence pipeline. This project ingests flat-file supply chain transaction records alongside real-time exchange rate JSON payloads from an external REST API, processes them through a structured Medallion Architecture on Databricks, models a highly optimized Star Schema, and delivers strategic operational dashboards using a Constant Currency financial approach on Power BI.

---

## 1. Business Scenario & Problem Statement

Global distribution networks operating across cross-border markets often suffer from data fragmentation and exposure to macroeconomic volatility. In this project, a global logistics and e-commerce firm facing data silo issues requires a single, consolidated platform to monitor global revenue streams and operational delivery risks. 

**Two distinct engineering challenges were addressed:**
1. **System Real-Time Mapping:** Integrating massive on-premise static transactional logs (~140,000 shipment records) with external daily financial rates fetched via API to evaluate localized market impacts.
2. **Operational Performance Isolation:** Mitigating foreign exchange (FX) volatility from historical data gaps to ensure senior executives can distinguish true sales contractions from currency depreciation.

---

## 2. Data Lakehouse Architecture

The pipeline is built upon a modern **Data Lakehouse paradigm**, which completely decouples the storage layer from the distributed compute engine. By adopting the **Medallion Architecture (Bronze ➔ Silver ➔ Gold)**, the system guarantees data reliability, ACID compliance, and optimized read-heavy performance for downstream BI applications.

![Data Lakehouse Architecture](docs/architecture_diagram.png)

### Core Architectural Components:

*   ** Data Sources (Internal & External):** 
    Integrates static internal enterprise data (140,000+ FMCG supply chain logs via `.csv`) with dynamic external macroeconomic data (daily USD/VND foreign exchange rates fetched via REST API).
*   ** Extraction & Ingestion Layer (Python & Azure Blob Storage):** 
    Follows an **ELT (Extract, Load, Transform)** approach. Automated Python scripts handle API requests, manage timeout/HTTP errors, and serialize hierarchical JSON payloads. Data is ingested into an Azure Blob Storage emulator (Microsoft Azurite) with an **idempotent design**, ensuring that repeated pipeline executions safely overwrite/update partitioned paths without duplicating historical records.
*   ** Distributed Compute Layer (Azure Databricks):** 
    Acts as the core processing engine. The Databricks cluster mounts the raw data lake and executes distributed transformations:
    *   **PySpark API** is utilized for programmatic schema enforcement, data type casting, and string sanitization.
    *   **Spark SQL** is leveraged for advanced dimensional modeling and complex table joins. 
    *   *All processed tables are persisted in **Delta Lake format**, enabling ACID transactions and unified batch/streaming capabilities.*
*   ** Serving & Analytics Layer (Power BI):** 
    Connects directly to the Databricks Gold tables via an encrypted Personal Access Token (PAT). The dashboard utilizes the **Import Data Model** to cache the Star Schema locally, ensuring sub-second visual rendering and seamless self-service DAX calculations for end-users.

---

## 3. Data Modeling & Transformations (Medallion Layers)

The core objective of this layer is to progressively structure, validate, and enrich data, moving from chaotic raw formats into a pristine **Star Schema** optimized for downstream analytical engines. The pipeline adheres strictly to the Medallion Data Lakehouse architecture.

![Star Schema Model](docs/star_schema_model.png)

### Bronze Layer (Raw Landing Zone)
* **Objective:** Serve as the immutable historical archive.
* **Engineering Logic:** Raw data (CSVs and JSONs) is ingested in its native format into partitioned storage paths (e.g., `ingest_date=YYYY-MM-DD`). This partitioning strategy drastically optimizes downstream read operations via **Predicate Pushdown** and ensures strict data lineage and auditability.

### Silver Layer (Cleansing & Conformance)
* **Objective:** Filter, clean, and conform data to establish a single source of truth (SSOT).
* **Engineering Logic (PySpark):** 
  * **Schema Sanitization:** Dynamically strips special characters and spaces from dirty headers, programmatically converting them into enterprise-standard `snake_case`.
  * **Data Typing:** Enforces strict `Timestamp` parsing and `Decimal(18,2)` casting on financial and logistical metrics, preventing silent downstream calculation failures.
  * **JSON Flattening:** Parses and extracts deeply nested currency nodes into a tabular format using Spark SQL dot-notation.
  * **Delta Lake Conversion:** Writes the conformed DataFrames as **Delta Tables** (`format("delta")`) to unlock ACID transactions, schema enforcement, and time-travel capabilities.

### Gold Layer (Business Dimensional Modeling)
* **Objective:** Denormalize the Silver tables into a highly read-optimized **Star Schema** tailored for Business Intelligence consumption.
* **Engineering Logic (Spark SQL):** 
  * **Dimension Tables:** Generates `gold_dim_customers` (Demographics/Geo) and `gold_dim_products` (Item Master/Hierarchy) to eliminate data redundancy and optimize filter contexts in Power BI.
  * **Fact Table (`gold_fact_sales`):** Centralizes granular transactional metrics and converted localized financials (`sales_vnd`, `profit_vnd`).
  * **Data-Loss Protection & Fallback Mechanism:** Merging 3-year historical shipment logs with a live API currency feed inevitably creates `Null-Date` gaps. The Spark SQL pipeline elegantly mitigates this via a precise `LEFT JOIN`. If an exact date match fails, the pipeline invokes a `COALESCE` fallback algorithm—applying either the latest available API rate or pegging a safe benchmark tier (26,244.10 VND/USD). This defensive programming approach ensures robust, uninterrupted enterprise revenue accounting.

---

## 4. Analytical Insights & Data Storytelling (Power BI)

The optimized Gold tables were consumed directly by Power BI Desktop using a high-performance **Import Data Model** driven entirely by programmatic DAX metrics. The analytical dashboard is divided into three functional layers to support structured executive decision-making.

### Page 1: Executive Financial Performance
**Objective:** Provide a high-level overview of the company's financial health and identify primary revenue and profit drivers over a 3-year period (2015-2017).

![Executive Performance](docs/page1_executive.png)

**Key Business Insights:**
* **High-Volume, Low-Margin Model:** The supply chain network processed over 63,600 orders, generating a massive 956.68B VND in total revenue. However, the overall Gross Margin remains tight at 10.79%, indicating a business model highly sensitive to operational costs and logistics efficiency.
* **The "Consumer" Segment is the Core Cash Cow:** The B2C (Consumer) segment dominates the market, contributing 496.88B VND (>50% of total revenue), significantly outpacing the Corporate and Home Office segments. 
* **Niche Products Drive Profitability:** Despite tight overall margins, specific sporting goods act as the primary profit engines. "Fishing" and "Cleats" are the undisputed top performers, contributing nearly 33B VND in combined profit. This suggests that the company commands better pricing power or lower supply chain costs in these specific categories.
* **Critical Q4 2017 Anomaly:** Historical revenue trends show steady monthly performance (averaging 25B - 30B VND). However, the 2017 trendline reveals a sharp, unprecedented drop in revenue during November and December. 
> **Strategic Recommendation:** The operations team must immediately investigate the Q4 2017 anomaly to determine if the revenue collapse was caused by severe supply chain disruptions, port congestions, or peak-season inventory stockouts.

---

### Page 2: Logistics & Delivery Operations
**Objective:** Evaluate supply chain efficiency, identify delivery bottlenecks, and assess operational risks across regions and product categories.

![Logistics Operations](docs/page2_logistics.png)

**Key Business Insights:**
* **Systemic Fulfillment Crisis:** The logistics network is currently under severe distress, suffering from a staggering **54.78% Late Delivery Rate**. Out of 63,629 total orders, over 34,800 failed to meet the promised Service Level Agreement (SLA). This suggests a fundamental disconnect between the estimated shipping times provided to customers and the actual fulfillment capacity of the warehouses.
* **Geographic Bottlenecks in the Primary Market:** Geospatial analysis instantly highlights the North American continent as the epicenter of logistical failures. The intense concentration of late deliveries in this region points toward potential capacity issues with local courier partners or misaligned routing strategies.
* **Critical Risk in Handling Bulky/Specialized Goods:** The Pareto principle applies heavily to product delays. "Golf Bags & Carts" face a catastrophic late delivery rate of nearly 69%, followed closely by "Lacrosse" and "Pet Supplies" (~60%). These categories—likely requiring special handling, heavier weight classes, or non-standard packaging—are breaking the current logistics pipeline.
> **Strategic Recommendation:** Immediate carrier renegotiations are required for non-standard package sizes (Golf Bags/Lacrosse). Furthermore, the company must recalibrate its customer-facing SLA estimations to prevent massive customer dissatisfaction.

---

### Page 3: Currency Impact & Market Deep-Dive
**Objective:** Integrate external macroeconomic factors (live currency exchange rates via API) with internal sales data to evaluate localized financial performance and product-level profitability.

![Currency Impact](docs/page3_currency.png)

**Key Business Insights:**
* **Constant Currency Financial Translation:** The automated API pipeline successfully bridged global revenue ($36.45M USD) into a localized view (956.68B VND). To handle historical data gaps, the pipeline utilized a robust fallback logic, applying a constant exchange rate (pegged at 26,244 VND/USD). This "Constant Currency" approach is vital as it isolates true operational performance from foreign exchange (FX) volatility.
* **Macro Revenue Contraction in 2017 (Operational, not FX-driven):** By pegging the exchange rate, the YoY analysis definitively proves that the revenue drop in 2017 (down to 310B VND from the 323B-324B baseline) was an internal operational issue, not a side-effect of currency depreciation. This macro view directly corroborates the Q4 2017 supply chain disruption detected in the Executive summary.
* **"Fat Head, Long Tail" Product Distribution:** The matrix deep-dive confirms a highly concentrated revenue stream. The "Fishing" category is the undisputed flagship, driving over 181B VND (nearly 20% of total revenue). Along with "Cleats" and "Camping & Hiking", the data visually demonstrates that the business relies heavily on its top 3-4 categories.
> **Strategic Recommendation:** Supply chain resources, warehouse capacity, and safety stock must be heavily prioritized toward the top 4 flagship categories to prevent costly stockouts, while low-performing "long tail" products should be evaluated for catalog rationalization.

---

## 5. Project Directory Structure

```text
supply-chain-data-lakehouse/
├── data/                         # Local data dir (Ignored in Git)
├── dashboards/
│   ├── Supply_Chain_Dashboard.pbix
│   └── Supply_Chain_Report.pdf   
├── docs/
│   ├── architecture_diagram.png  
│   ├── star_schema_model.png     
│   ├── page1_executive.png       
│   ├── page2_logistics.png       
│   └── page3_currency.png        
├── src/
│   ├── 01_ingestion/
│   │   └── currency_ingestion.py # API request & Azurite blob upload
│   └── 02_transformation/
│       ├── bronze_to_silver.py   # PySpark data cleansing
│       └── silver_to_gold.py     # Spark SQL dimensional modeling inside PySpark
├── .gitignore                    
└── README.md                     
```

---

## 6. How to Replicate and Run Locally

### Prerequisites
* Python 3.9+
* VS Code with the **Azurite** Extension
* Azure Storage Explorer
* Databricks Community Edition Account
* Power BI Desktop

### Step 1: Set Up Local Blob Storage (Bronze Layer)
1. In VS Code, activate the Azurite Emulator (`Ctrl+Shift+P` -> `Azurite: Start`). Verify port `10000` is running.
2. Open Azure Storage Explorer, connect to the local emulator, and create a blob container named `supply-chain-lakehouse`.
3. Create the directory `01-bronze/dataco_orders/` and upload your raw transaction CSV (`DataCoSupplyChainDataset.csv`) into it.

### Step 2: Execute Ingestion Pipeline
In your terminal, navigate to the project root, set up your secure environment variables, and trigger the script:

```bash
pip install requests azure-storage-blob
export EXCHANGE_RATE_API_KEY="your_actual_api_key_here"
python src/01_ingestion/currency_ingestion.py
```
*The script will fetch the latest currency rates and stream the JSON payload into `01-bronze/currency_rates/ingest_date=YYYY-MM-DD/`.*

### Step 3: Run Databricks Lakehouse Transformations
1. Upload your Bronze CSV and JSON files into your Databricks Workspace Catalog.
2. Execute `src/02_transformation/bronze_to_silver.py` to standardize schemas and enforce data types.
3. Execute `src/02_transformation/silver_to_gold.py` to structure the analytical Star Schema and compute converted revenue metrics.

### Step 4: Connect to Power BI
1. Extract your Databricks Cluster connection details (Server Hostname, HTTP Path) and generate a Personal Access Token (PAT).
2. Open Power BI -> Get Data -> Databricks -> Input details and load the 3 Gold tables (`gold_fact_sales`, `gold_dim_customers`, `gold_dim_products`).
```