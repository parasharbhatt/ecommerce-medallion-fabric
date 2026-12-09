# End-to-End E-Commerce Medallion Architecture on Microsoft Fabric

An end-to-end cloud data engineering and business intelligence platform built on **Microsoft Fabric (OneLake, Data Factory, PySpark, Direct Lake Power BI)** with an ephemeral **Azure Blob Storage** source layer, **watermark-based incremental ingestion**, **multi-year Time Intelligence (2024–2026)**, and **Dynamic Row-Level Security (RLS)**.

## Architecture Diagram

```mermaid
flowchart LR
    subgraph External["Upstream Source (4-Hr Ephemeral Sandbox)"]
        PY["Python Multi-Year Seeder<br/>(2024-2026 CSV & JSON)"] --> BLOB["Azure Blob Storage<br/>(SAS URI Auth)"]
    end

    subgraph Fabric["Microsoft Fabric Trial (Persistent 60-Day Hub)"]
        ADF["Data Factory Pipeline<br/>(pl_master_medallion)"]
        WM[("Control Table<br/>pipeline_watermark")]
        
        subgraph OneLake["OneLake Medallion Lakehouse (lh_ecommerce)"]
            BRZ["Bronze Layer<br/>Files/raw/ (Immutable CSV/JSON)"]
            SLV["Silver Layer (Delta)<br/>Schema Enforced, Deduplicated, MERGE"]
            GLD["Gold Layer (V-Order Delta)<br/>Star Schema + CLV/MRR + Dynamic RLS"]
        end

        PBI["Power BI Direct Lake<br/>Time Intelligence DAX + USERPRINCIPALNAME() RLS"]
    end

    GIT["GitHub Repo<br/>(CI/CD Source Control)"] <--> Fabric

    BLOB -->|Copy Data Activity| ADF
    ADF --> BRZ
    WM <-->|Read / Update Watermark| SLV
    BRZ -->|nb_silver_transform| SLV
    SLV -->|nb_gold_modeling| GLD
    GLD -->|Zero-Copy Direct Lake| PBI
```

## Key Engineering Highlights
* **Hybrid Environment Isolation:** Decouples a 4-hour ephemeral Pluralsight Azure Sandbox data source from a persistent 60-day Microsoft Fabric Lakehouse using SAS URI authentication and local `.env` secret management.
* **Incremental Watermark Pattern:** Tracks high-watermarks per entity (`orders`, `customers`, `products`, `clickstream`) in a Delta control table (`pipeline_watermark`) and executes idempotent `MERGE INTO` upserts.
* **V-Order & Star Schema Optimization:** Models a continuous 3-year date dimension (`dim_date`), `dim_customer`, `dim_product`, and `fact_sales` with `OPTIMIZE` and V-Order enabled for sub-second **Direct Lake** queries.
* **Dynamic Row-Level Security (RLS):** Secures regional sales data via `dim_region_security` and `USERPRINCIPALNAME()` in Power BI.
