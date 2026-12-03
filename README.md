#  Medallion Data Warehouse in Databricks

Firstly, I would like to thank **Baraa Khatib Salkini** for introducing the topic of
**data lakehouse** and for providing all the sources necessary to create this project! 🙏

This project implements a multi-layer data pipeline (**Bronze → Silver → Gold**)
in **Databricks** using **Delta** tables and orchestration via **Databricks Jobs**
on **Serverless**. The goal is to build a star-schema analytical model while
handling historical product versions and consistent key naming.

## 🏗️ Architecture & Project Structure

Data flows through three logical layers wired together as a single directed
acyclic graph (**DAG**) inside one Databricks Job:

* 🥉 **Bronze (`bronze_layer`)** — raw ingested source datasets as a Volume (such as CRM and ERP extracts).

* 🥈 **Silver (`silver_layer_*`)** — cleaned and standardized intermediate tables (including `crm_sales`, `crm_customers`, `crm_products`, `erp_customers`, `erp_location`, and `erp_categories`), covering format standardization and character normalization (such as replacing `_` with `-` in category values).

* 🥇 **Gold** (**`gold_layer_*`)** — dimensional star-schema tables ready for analytics and BI:

  * 👤 `dim_customers` — customer dimension combining CRM and ERP attributes,

  * 📦 `dim_products` — product dimension tracking historical versions (`product_start_date`, `product_end_date`) alongside category attributes,

  * 💰 `fact_sales` — sales fact table built on `silver.crm_sales` with `sales_key`, `customer_key`, and `product_key`.

### 📁 Example Directory & Job Task Layout

```
├── code/
│   ├── bronze_layer/
│   │   └── bronze/
│   │       └── Bronze.ipynb                    # Task: bronze
│   ├── silver_layer/
│   │   ├── crm/
│   │   │   ├── Silver_crm_cust_info.ipynb      # Task: silver_crm_customers
│   │   │   ├── Silver_crm_prd_info.ipynb       # Task: silver_crm_products
│   │   │   └── Silver_crm_sales_details.ipynb  # Task: silver_crm_sales
│   │   └── erp/
│   │       ├── Silver_erp_cust_az12.ipynb      # Task: silver_erp_customers
│   │       ├── Silver_erp_loc_a101.ipynb       # Task: silver_erp_location
│   │       └── Silver_erp_px_cat_g1v2.ipynb    # Task: silver_erp_categories
│   └── gold_layer/
│       └── gold/
│           ├── Gold_dim_Customers.ipynb        # Task: gold_dim_customers
│           ├── Gold_dim_Products.ipynb         # Task: gold_dim_products
│           └── Gold_fact_Sales.ipynb           # Task: gold_fact_sales
├── images/
│   └── ...
└── README.md                                   # You are here :D


```

### 🔗 Databricks Job Task Dependencies & Schedule

![Data Pipeline Graph](images/data_pipeline_graph.png)

1. 🚀 `bronze` runs first.

2. ⚙️ Silver tasks run after `bronze` completes.

3. 🧩 Gold dimension tasks (`gold_dim_customers`, `gold_dim_products`) run once their respective Silver dependencies succeed.

4. 📊 `gold_fact_sales` runs only after both Gold dimensions and `silver_crm_sales` finish, ensuring load order and referential consistency.

* ⏰ **Schedule Trigger (Test):** Configured in Databricks Jobs to run daily at **08:00:00** to verify automated daily execution.

![Data Pipeline Timeline](images/data_pipeline_timeline.png)

## 🛠️ Skills & Tech Stack

* ⚡ **PySpark:** Used for flexible data ingestion, reading/writing Delta tables, cleaning, and data normalization across pipeline stages.

* 🧮 **SQL:** Used in building the Gold layer modeling logic (`dim_customers`, `dim_products`, `fact_sales`) because SQL is widely readable and transparent for most business users and analysts reviewing dimensional rules.

* 🧱 **Databricks & Delta Lake:** Used to store curated multi-layer tables (`de_project`) and orchestrate end-to-end execution via Databricks Jobs on Serverless compute.

* 🌟 **Dimensional Modeling (Star Schema):** Designed dimension and fact tables with surrogate/foreign keys (`*_key`) and effective date ranges (`product_start_date`, `product_end_date`) to support analytical querying.

## 📋 Setup & Prerequisites

* 🔐 **Databricks Workspace & Unity Catalog:** A Databricks workspace with Unity Catalog enabled and permissions to create/write to schemas and Delta tables in the target catalog (`de_project`).

* 🗂️ **Raw Source Files in a Volume:** Place the CRM and ERP source extracts in your configured Databricks **Volume** rather than committing raw data files directly into Git (keeping the repository lightweight, avoiding accidental sensitive/large file commits, and reflecting a real lakehouse ingestion pattern).

* ☁️ **Serverless Compute & Job Orchestration:** Configure a Databricks Job using **Serverless** compute with notebook tasks linked according to the dependency graph above (`bronze` → Silver tasks → Gold dimensions → `gold_fact_sales`), including a daily schedule trigger (e.g., **08:00:00**) when testing automated runs.

## 🧩 Challenges & Solutions

1. 🔑 **Product Key Alignment Across Sales and Product Dimension**

   * Product numbers in `dim_products` include a prefix, so joining with `crm_sales` extracts the matching substring (`SUBSTRING(product_number, 7)`) and aligns formatting.

2. 🗓️ **Historical Product Versions & Date Ranges (SCD-like Logic)**

   * Versions in `dim_products` carry effective start dates (`product_start_date`, such as `2011-07-01`, `2012-07-01`, and `2013-07-01`) and end dates (`product_end_date`) set to the day prior to the next version's start date (or `null` for the active version).

   * Joining `fact_sales` to `dim_products` matches both the product identifier and whether `sales_order_date` falls within the active version window.

3. 📉 **Late-2010 Sales Orders vs. Product Version History (`18.429` Unmatched `product_key` Rows)**

   * `crm_sales` contains orders from late 2010, whereas version history in `dim_products` starts in mid-2011.

   * A `LEFT JOIN` is used so no sales transactions are dropped, leaving `product_key` as `null` when no version is recorded for that period rather than artificially assigning later pricing or version attributes.

4. 🧹 **Consistent `*_key` Naming & Fact Table Cleanup**

   * Standardized key names across the model (`sales_key` generated deterministically via `ROW_NUMBER()`, `customer_key`, `product_key`) and removed the redundant `sales_product_number` column from `fact_sales`.

## ✅ Data Quality & Reconciliation

* ⚖️ **Volume & Revenue Parity:** Reconciled `silver.crm_sales` against `gold.fact_sales` with **60.398** rows and **29.356.250,00** in total sales (`sales_total`) matching across both layers with no fan-out or dropped records.

* 🔍 **Foreign Key Behavior:** Verified **0** rows with `customer_key IS NULL` and **18.429** rows with `product_key IS NULL`, matching the expected late-2010 pre-history gap in `dim_products`.

## 🎯 Design Decisions

* 🧪 **Transformation-Only Notebooks:** Removed non-transformative analytical and reconciliation queries from pipeline notebooks so each task focuses solely on deterministic layer transformations.

* ⭐ **Clean Star-Schema Fact Table:** Kept `gold.fact_sales` focused on surrogate/foreign keys (`sales_key`, `customer_key`, `product_key`), order/shipping/due dates, and sales measures after removing `sales_product_number`.

* 🔄 **Full Refresh Strategy:** Used full table overwrites across the pipeline given the current dataset scale and single-DAG orchestration model.

## 🏆 Key Outcomes

* 🤖 Built an automated **Bronze → Silver → Gold** pipeline in Databricks orchestrated via a single **Serverless** Job with clear task dependencies.

* 🏷️ Standardized dimension and fact keys (`*_key`) and aligned historical product version windows with sales order dates.

* 📈 Produced a clean, verified Gold star schema (`dim_customers`, `dim_products`, `fact_sales`) ready for downstream BI and reporting.