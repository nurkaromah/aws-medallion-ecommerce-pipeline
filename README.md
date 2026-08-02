# 🚀 AWS Serverless Data Pipeline (Medallion Architecture)

This project implements a modern, **Serverless** data lakehouse architecture on AWS to process e-commerce transaction data.
The entire pipeline is fully automated and orchestrated with a **100% success rate**.

---

## 📊 Data Pipeline Architecture Diagram
![Architecture Diagram](architecture_diagram.png)

---

## 🛠️ Pipeline Workflow & AWS Services

* 📥 **Bronze Layer (S3 & Lambda)** 
  Automates raw `.csv` data ingestion. 
  Converts data to `.parquet` format via S3 Event Triggers. 
  Optimizes storage capacity and accelerates query performance.

* 🎛️ **Central Orchestrator (Step Functions)** 
  Controls the end-to-end execution flow from hulu to hilir. 
  Executes tasks sequentially, integrated, and fully automated. 
  Runs successfully with a full green status without manual intervention.

* 🧹 **Silver Layer (AWS Glue Job - Cleansing)** 
  Validates and cleanses transactional data. 
  Applies strict business filters exclusively for `delivered` status. 
  Eliminates records with missing (`NULL`) logistics timestamps.

* 👑 **Gold Layer (AWS Glue Job - Star Schema)** 
  Transforms staging tables into dimensional models. 
  Generates the main fact table named `olist_fact_sales`. 
  Implements an analytical **Star Schema** structure.

* 🔍 **Analytics (Glue Crawler & Amazon Athena)** 
  Updates the metadata schema data catalog automatically. 
  Enables high-performance SQL analytics on analytical layers.
  Optimizes complex metrics like `COUNT DISTINCT` for unique orders.

---

## 📈 Data Validation & Test Results

* ✅ **Zero Authorization Errors:** Successfully resolved AWS IAM policy conflicts (Free from Error 403/400).
* ✅ **High Data Ingestion Integrity:** Ingested **112,650 raw records** from the source database.
* ✅ **Strict Quality Filter:** Successfully isolated and removed **2,453 anomaly rows (2.18%)** that did not meet the `delivered` or timestamp criteria.
* ✅ **Verified Fact Table:** Loaded **110,197 clean transaction rows** into the final `olist_fact_sales` table with 100% data integrity.
