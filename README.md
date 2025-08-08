# 🎶 Project: Data Pipelines with Apache Airflow – Sparkify

## 📌 Introduction
Sparkify, a music streaming company, is looking to **automate and monitor** their data warehouse ETL pipelines.  
To achieve this, they have chosen **Apache Airflow** for its flexibility, dynamic task building, monitoring capabilities, and support for backfills.

Your role as a **Data Engineer** is to:
- Build **high-grade, dynamic pipelines** using Airflow.
- Implement **custom operators** for staging, loading, and data quality checks.
- Ensure that the pipelines are **monitored**, **reusable**, and capable of catching data quality issues.

---

## 🎯 Project Objectives
- Automate ETL processes with Apache Airflow.
- Ingest JSON logs and song metadata from **Amazon S3**.
- Load and transform data into **Amazon Redshift**.
- Implement **data quality checks** after ETL steps.
- Create **custom Airflow operators** to handle:
  - Staging data from S3 to Redshift.
  - Loading fact and dimension tables.
  - Running quality checks.
- Ensure **task dependencies** form a coherent data flow.

---

## 📂 Data Sources
- **Log Data (JSON)**: Records of user activity within the Sparkify music app.
- **Song Metadata (JSON)**: Information about songs users listen to.

Both datasets are stored in **Amazon S3** and need to be processed into **Amazon Redshift**.

---

## 🛠 Tools & Technologies
- **Apache Airflow** – Workflow orchestration.
- **Amazon S3** – Raw data storage.
- **Amazon Redshift** – Data warehouse.
- **Python** – Operator implementation.
- **SQL** – Transformations (provided via helper class).

---

## 🔄 Pipeline Workflow
1. **Stage Data**  
   - Load raw JSON logs and song metadata from S3 into Redshift staging tables.

2. **Load Fact Table**  
   - Populate the fact table `songplays` from staging data.

3. **Load Dimension Tables**  
   - Populate dimension tables: `users`, `songs`, `artists`, `time`.

4. **Run Data Quality Checks**  
   - Verify row counts and check for null values in key columns.

---

## 📜 Custom Operators
- **StageToRedshiftOperator** – Copies data from S3 to Redshift staging tables.
- **LoadFactOperator** – Loads data into fact tables.
- **LoadDimensionOperator** – Loads data into dimension tables.
- **DataQualityOperator** – Runs validation tests on loaded data.

---

## ✅ Deliverables
- `dags/sparkify_dag.py` – Defines DAG structure and task dependencies.
- `plugins/operators/` – Contains custom operator definitions.
- `plugins/helpers/sql_queries.py` – Contains SQL transformation queries.
- Fully functional Airflow DAG that:
  - Stages → Loads → Validates data.

---
