# Architecture & Design Decisions

## Data Flow Diagram

```mermaid
graph TD
    subgraph Landing
        L[CSV Files / ABFSS Storage]
    end

    subgraph Bronze Layer
        L -->|Auto Loader cloudFiles| B[Bronze Delta Tables]
    end

    subgraph Silver Layer
        B -->|Null, Format, Zip, Range, Dup Checks| S_Clean[Silver Cleaned Delta Tables]
        B -->|Failing Rows| Q[silver.quarantine]
        B -->|Table Level Freshness| Q
    end

    subgraph Gold Layer
        S_Clean -->|Referential Checks & Aggregations| G[Gold Tables: fact_orders, dim_sellers, dim_products]
        G -->|Completeness Logging| Q
    end

    subgraph Observability & Diagnostics
        Q -->|Grouped Failures & Samples| AI[Diagnostics Script / LLM Gateway]
        AI -->|Insert Diagnosed Patterns| QD[silver.quarantine_diagnosis]
        QD -->|Read Queries| SB[Streamlit Dashboard]
        G -->|Read Queries| SB
        Sys[Databricks System Tables: lakeflow / billing] -->|Read Queries| SB
    end
```

---

## Design Decisions

1. **Auto Loader Rescue Mode (`cloudFiles.schemaEvolutionMode = "rescue"`)**:
   - *Evidence*: `bronze/landing_to_bronze.ipynb` uses `.option("cloudFiles.schemaEvolutionMode", "rescue")`.
   - *Rationale*: Prevents pipeline failure upon encountering malformed or unexpected columns by preserving them in a `_rescued_data` column (which is dropped subsequently during ingestion).

2. **Quarantine Instead of Drop (`silver.quarantine`)**:
   - *Evidence*: `silver/bronze_to_silver.py` and `gold/gold_layer.py` define `write_to_quarantine` functions saving failing records to Delta tables rather than terminating processing or silently discarding data.
   - *Rationale*: Preserves complete data lineage, enables auditing, and feeds downstream AI root-cause diagnostics.

3. **Explicit MERGE Keys per Table**:
   - *Evidence*: `MERGE_KEYS` in `silver/bronze_to_silver.py` and `GOLD_MERGE_KEYS` in `gold/gold_layer.py` explicitly map composite or single primary keys (e.g., `["order_id", "order_item_id"]` for `order_items` / `fact_orders`).
   - *Rationale*: Ensures idempotent upserts (`MERGE INTO`) without duplication across pipeline reruns.

4. **Aggregate-Level LLM Diagnosis**:
   - *Evidence*: `diagnostics/quarantine_diagnosis.py` groups quarantine records by `(table_name, check_name, column_name)` before prompting the LLM.
   - *Rationale*: Reduces token consumption and cost by summarizing failure patterns and representative samples per group rather than invoking the LLM per individual failing row.

5. **Dashboard Reads Gold & System Tables Only**:
   - *Evidence*: `streamlit_dashboard/queries.py` queries `CATALOG.gold.*`, `CATALOG.silver.quarantine_diagnosis`, and Databricks system tables (`system.lakeflow.*`, `system.billing.*`).
   - *Rationale*: Decouples the presentation layer from raw ingestion, ensuring dashboards interact with validated, structured models and pre-computed diagnostics.
