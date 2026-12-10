# End-to-End E-Commerce Medallion Architecture on Microsoft Fabric

**Project Category:** `Data Engineering` • `Cloud Analytics` • `Business Intelligence` • `Lakehouse Architecture`

**Tools & Technologies:** 
![Microsoft Fabric](https://shields.io)
![PySpark](https://shields.io)
![Azure](https://shields.io)
![Power BI](https://shields.io)
![Python](https://shields.io)
![GitHub](https://shields.io)

---

## Executive Summary
An end-to-end cloud data platform built on **Microsoft Fabric** implementing a **Bronze → Silver → Gold Medallion Architecture** to track multi-year retail operations (2024–2026), user clickstream sessions, Customer Lifetime Value (CLV), and Monthly Recurring Revenue (MRR). 

To simulate an upstream production source system while operating within cloud sandbox constraints, raw CSV and JSON datasets are generated via Python and staged in an ephemeral **Azure Blob Storage** container, ingested incrementally via **Fabric Data Factory**, transformed with **PySpark & Delta Lake (`MERGE INTO`)**, and visualized in zero-copy **Power BI Direct Lake** mode with **Dynamic Row-Level Security (RLS)**.

---

## System Architecture Diagram

```mermaid
flowchart LR
    subgraph External["Upstream Source (4-Hr Ephemeral Azure Sandbox)"]
        PY["Python Multi-Year Seeder<br/>(2024-2026 CSV & JSON)"] --> BLOB["Azure Blob Storage<br/>(SAS URI Auth)"]
    end

    subgraph Fabric["Microsoft Fabric Trial (Persistent 60-Day Hub)"]
        ADF["Data Factory Pipeline<br/>(pl_master_medallion)"]
        WM[("Control Tables<br/>pipeline_watermark & audit_log")]
        
        subgraph OneLake["OneLake Medallion Lakehouse (lh_ecommerce)"]
            BRZ["Bronze Layer<br/>Files/raw/ (Immutable Binary)"]
            SLV["Silver Layer (Delta)<br/>Schema Enforced, Deduplicated, MERGE"]
            GLD["Gold Layer (V-Order Delta)<br/>Star Schema + CLV/MRR + RLS Security"]
        end

        SM["Direct Lake Semantic Model<br/>(sm_ecommerce_medallion)"]
        PBI["2-Page Power BI Dashboard<br/>(Ecommerce_Executive_Dashboard)"]
    end

    GIT["GitHub Repository<br/>(Two-Way Git Sync)"] <--> Fabric

    BLOB -->|4 Parallel Copy Activities| ADF
    ADF --> BRZ
    WM <-->|Watermark Filter & Update| SLV
    ADF -.->|On Failure Audit| WM
    BRZ -->|nb_silver_transform| SLV
    SLV -->|nb_gold_modeling| GLD
    GLD -->|Zero-Copy Direct Lake| SM
    SM -->|Multi-Year DAX + Dynamic RLS| PBI
```

---

## Updated Project Structure

```text
ecommerce-medallion-fabric/
├── .env                                            # [IGNORED] Local credentials (SAS URL, Connection String)
├── .env.example                                    # [COMMITTED] Template of required environment variables
├── .gitignore                                      # [COMMITTED] Blocks .env, raw data, and Python cache
├── README.md                                       # [COMMITTED] Project documentation & architecture
├── requirements.txt                                # [COMMITTED] Local Python dependencies
├── scripts/
│   └── upload_to_sandbox.py                        # Multi-year (2024-2026) & --incremental data generator
└── fabric_workspace/                               # Root folder synced with Microsoft Fabric Git Integration
    ├── lh_ecommerce.Lakehouse/                     # Unified OneLake Bronze/Silver/Gold Lakehouse definition
    ├── nb_init_control.Notebook/                   # Initializes pipeline_watermark & pipeline_audit_log
    ├── nb_silver_transform.Notebook/               # Incremental watermark filter, deduplication & Delta MERGE
    ├── nb_gold_modeling.Notebook/                  # Star Schema, CLV/MRR KPIs, Dynamic RLS & V-Order OPTIMIZE
    ├── nb_log_failure.Notebook/                    # Failure audit logging notebook triggered on pipeline errors
    ├── pl_master_medallion.DataPipeline/           # Master orchestration pipeline (4 Copy -> Silver -> Gold)
    ├── sm_ecommerce_medallion.SemanticModel/       # Direct Lake semantic model, TMDL, Time Intelligence DAX & RLS
    └── Ecommerce_Executive_Dashboard.Report/       # 2-page interactive Power BI report (Executive & CLV views)
```

---

## Key Engineering Highlights

* **Hybrid Environment Isolation & Secret Hygiene:** Decouples an ephemeral 4-hour Azure Blob Storage source from a persistent 60-day Microsoft Fabric Lakehouse using SAS URI authentication and local `.env` isolation.
* **Incremental Watermark Pattern:** Tracks high-watermarks per source table (`orders`, `customers`, `products`, `clickstream`) in `pipeline_watermark`, deduplicating late-arriving records via PySpark window functions (`row_number()`) and executing idempotent `MERGE INTO` upserts.
* **V-Order Star Schema & Direct Lake:** Models a continuous 3-year date dimension (`dim_date`), `dim_customer`, `dim_product`, and `fact_sales` with `spark.sql.parquet.vorder.enabled` and `OPTIMIZE` compaction for sub-second **Direct Lake on OneLake** queries.
* **Multi-Year Time Intelligence & Dynamic RLS:** Implements 15 DAX measures (`GMV`, `AOV`, `Return Rate %`, `YTD`, `PY`, `YoY Growth %`, `MoM Growth %`, `Rolling 12M`, `CLV`) and enforces regional data governance via `dim_region_security` and `USERPRINCIPALNAME()`.
* **Capacity-Aware Compute Tuning:** Configured with a 10-minute Spark session timeout on a Starter Pool to prevent F4 trial capacity throttling.

---

## Setup & Incremental Testing Workflow

1. **Configure Environment:** Copy `.env.example` to `.env` and populate `AZURE_STORAGE_CONNECTION_STRING`.
2. **Install Dependencies:** `pip install -r requirements.txt`
3. **Seed Initial Multi-Year Data (2024–2026):**
   ```bash
   python scripts/upload_to_sandbox.py
   ```
4. **Simulate Incremental Delta Batch:**
   ```bash
   python scripts/upload_to_sandbox.py --incremental
   ```
5. **Execute Pipeline:** Run `pl_master_medallion` in Microsoft Fabric—only records newer than `pipeline_watermark` are merged into Silver and reflected live in `Ecommerce_Executive_Dashboard`.
