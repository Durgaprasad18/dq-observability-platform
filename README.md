# Databricks Medallion Data Quality & Observability Platform

A production-style Databricks Medallion architecture processing the Olist Brazilian E-Commerce dataset, featuring automated data quality gates, quarantine handling, LLM-based root-cause diagnosis of data quality failures, and a multi-persona Streamlit observability dashboard.

## Problem Statement

Enterprise data pipelines often fail silently or drop corrupted records without visibility. This project tackles data pipeline reliability and trust by building:
1. **Strict DQ Enforcement**: Enforcing multi-rule data quality checks across Bronze and Silver layers rather than allowing silent schema or data drift.
2. **Quarantine Instead of Drop**: Capturing invalid records with full lineage, metadata, and failure reasons in a centralized quarantine table for auditability and diagnosis.
3. **Automated LLM Root-Cause Diagnosis**: Leveraging Databricks-hosted LLMs to automatically analyze quarantine failures, cluster failure patterns, and suggest actionable fixes.
4. **Multi-Persona Executive & Technical Visibility**: Providing real-time operational metrics, SLA tracking, and financial reconciliation through a role-based Streamlit dashboard.

---

## Architecture & Data Flow

```
[ Landing (CSV/S3/ABFSS) ]
       │
       ▼ (Auto Loader / cloudFiles with schema rescue)
[ Bronze Layer (Raw Delta Tables + Metadata processing_time) ]
       │
       ▼ (7-Rule DQ Gate + Quarantine + MERGE INTO)
[ Silver Layer (Cleaned Delta Tables + silver.quarantine + silver.quarantine_diagnosis) ]
       │
       ▼ (Referential checks, Aggregations, SLA Evaluation)
[ Gold Layer (fact_orders, dim_sellers, dim_products) ]
       │
       ├─────────────────────────┬─────────────────────────┐
       ▼                         ▼                         ▼
[ LLM Diagnosis ]       [ Databricks System ]    [ Streamlit Dashboard ]
(quarantine_diagnosis)  (lakeflow & billing)     (Data Eng / Ops / Finance)
```

### Pipeline Stages
1. **Bronze (`bronze/landing_to_bronze.ipynb`)**: Ingests raw CSV files from landing storage using Databricks Auto Loader (`cloudFiles`) with schema rescue mode enabled (`cloudFiles.schemaEvolutionMode = "rescue"`). Appends a `processing_time` timestamp.
2. **Silver (`silver/bronze_to_silver.py`)**: Applies deterministic data quality rules per table configuration (`TABLE_CONFIG`), writes failing rows to `silver.quarantine`, and upserts valid records into Silver Delta tables via `MERGE INTO`.
3. **Gold (`gold/gold_layer.py`)**: Computes order-level aggregates, delivery SLA statuses (`delivery_sla_status`), and dimensions (`dim_sellers`, `dim_products`), upserting into Gold Delta tables and logging completeness metrics.
4. **Diagnostics (`diagnostics/quarantine_diagnosis.py`)**: Pulls daily failures from `silver.quarantine`, groups them by failure pattern, prompts the Databricks-hosted LLM service, and writes root-cause analyses to `silver.quarantine_diagnosis`.
5. **Observability Dashboard (`streamlit_dashboard/`)**: Multi-page Streamlit application connecting via Databricks SQL Connector to surface data engineer quarantine monitoring, operational SLA tracking, and financial metrics.

---

## Repo Layout

```text
dq-observability-platform/
├── bronze/
│   ├── DDL Script.ipynb
│   └── landing_to_bronze.ipynb
│   └── README or landing setup notes (TODO: verify)
│
│   
├── silver/
│   └── bronze_to_silver.py
├── gold/
│   └── gold_layer.py
├── diagnostics/
│   └── quarantine_diagnosis.py
└── streamlit_dashboard/
    ├── app.py
    ├── app.yaml
    ├── db_utils.py
    ├── queries.py
    ├── requirements.txt
    └── pages/
        ├── 1_Data_Engineers.py
        ├── 2_Operations.py
        └── 3_Finance.py
```

---

## Data Quality Checks Implemented

As defined in `silver/bronze_to_silver.py` (`TABLE_CONFIG`), the following checks are actively implemented:

| Table | Primary ID Col (`id_col`) | Implemented DQ Checks |
|---|---|---|
| `customers` | `customer_id` | Null check on ID, Zip code cast & validation (`zip_col`) |
| `sellers` | `seller_id` | Null check on ID, Zip code cast & validation (`zip_col`) |
| `orders` | `order_id` | Null check on ID, Duplicate check (`dup_check: True`) |
| `products` | `product_id` | Null check on ID |
| `payments` | `order_id` | Null check on ID, Range check (`payment_value >= 0`) |
| `order_items` | `order_id` | Null check on ID |
| `reviews` | `review_id` | Null check on ID, Regex format check (`^[0-9a-f]{32}$`), Extra format check on `order_id`, Duplicate check (`dup_check: True`) |
| **All Tables** | `processing_time` | Table-level **Freshness Check** (`FRESHNESS_CUTOFF_HOURS = 72`): flags tables where max processing time exceeds 72 hours. |

---

## How the LLM Diagnosis Step Works

Implemented in `diagnostics/quarantine_diagnosis.py`:
1. Queries `silver.quarantine` filtered for the execution run date (`run_date`).
2. Groups failures by `(table_name, check_name, column_name)` to aggregate failure counts, sample failure reasons, and failing record JSON snapshots.
3. Builds a structured prompt including up to 5 sample records and failure reasons.
4. Calls the Databricks AI Gateway endpoint (`/ai-gateway/mlflow/v1/responses`) using the workspace API token and model service (`project01_databricks01.silver.dq_diagnosis_llm`).
5. Parses the JSON response to extract `root_cause`, `category` (e.g., `source_data_quality`, `ingestion_bug`, `schema_drift`, `upstream_system_change`, `business_rule_edge_case`, `unknown`), `suggested_fix`, and `confidence`.
6. Appends results to `silver.quarantine_diagnosis`.

---

## How to Deploy the Dashboard

The dashboard is built as a Databricks App or local Streamlit app.

1. **Prerequisites**:
   - Python 3.10+
   - Install dependencies: `pip install -r streamlit_dashboard/requirements.txt`
2. **Environment Configuration**:
   - Set `DATABRICKS_HOST` and `DATABRICKS_TOKEN` (when running locally, or rely on `databricks configure` CLI profile).
   - Set `DATABRICKS_HTTP_PATH` to your SQL Warehouse HTTP path (e.g., `/sql/1.0/warehouses/...`).
3. **Running Locally**:
   ```bash
   cd streamlit_dashboard
   streamlit run app.py
   ```
4. **Databricks Apps Deployment**:
   - Configured via `streamlit_dashboard/app.yaml`. The `DATABRICKS_HTTP_PATH` must be set to your SQL Warehouse's HTTP path (e.g., `/sql/1.0/warehouses/...`). The checked-in `app.yaml` uses a placeholder value; replace it with your actual warehouse ID before deploying.

---

## Known Limitations

- **Databricks Workspace Dependency**: Everything currently runs exclusively inside a Databricks workspace with Unity Catalog enabled (`project01_databricks01`). Local execution requires valid Databricks CLI authentication and network access to the workspace.
- **No Automated Tests / CI**: There is currently no test suite (pytest) or CI/CD pipeline (GitHub Actions) configured in the repository.
- **Hardcoded Configuration**: Table configs, schemas, and catalog names are hardcoded in Python scripts and notebooks rather than loaded from external validated configuration files (YAML).
- **System Tables Unverified**: Dashboard queries relying on Databricks system tables (`system.lakeflow.job_run_timeline`, `system.billing.usage`) assume system schemas are enabled in your specific workspace region and edition.
