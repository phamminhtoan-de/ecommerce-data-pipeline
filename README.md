# Olist E-Commerce Enterprise Medallion Data Pipeline

> An end-to-end data engineering pipeline extracting Olist e-commerce data from SQL Server (OLTP) into a PostgreSQL Data Warehouse following the Medallion architecture (Bronze → Silver → Gold) with dbt Core and Apache Airflow 3.1.

[![Python](https://img.shields.io/badge/Python-3.12-3776AB.svg?style=flat&logo=python&logoColor=white)](https://www.python.org/)
[![Airflow](https://img.shields.io/badge/Apache_Airflow-3.1-017CEE.svg?style=flat&logo=apacheairflow&logoColor=white)](https://airflow.apache.org/)
[![PostgreSQL](https://img.shields.io/badge/PostgreSQL-16-4169E1.svg?style=flat&logo=postgresql&logoColor=white)](https://www.postgresql.org/)
[![dbt](https://img.shields.io/badge/dbt-1.12-FF694B.svg?style=flat&logo=dbt&logoColor=white)](https://www.getdbt.com/)
[![Docker](https://img.shields.io/badge/Docker-Compose-2496ED.svg?style=flat&logo=docker&logoColor=white)](https://www.docker.com/)
[![SQL Server](https://img.shields.io/badge/SQL_Server-2022-CC292B.svg?style=flat&logo=microsoftsqlserver&logoColor=white)](https://www.microsoft.com/sql-server)
[![CI](https://github.com/phamminhtoan-de/ecommerce-data-pipeline/actions/workflows/ci.yml/badge.svg)](https://github.com/phamminhtoan-de/ecommerce-data-pipeline/actions/workflows/ci.yml)

---

## 1. Overview

- **Project overview:**
  An enterprise-style Data Engineering pipeline implementing the **Medallion Architecture (`Bronze` -> `Silver` -> `Gold`)**. It extracts Olist e-commerce data from **Microsoft SQL Server (OLTP)**, loads raw records **append-only** into a **PostgreSQL Data Warehouse**, cleans and deduplicates records in **Silver**, and builds a **Kimball Star Schema** in **Gold** using **dbt Core**, orchestrated automatically by **Apache Airflow 3.1**.
- **Project objectives:**
  - Decouple Python **Extract & Load (`E-L`)** completely from dbt SQL **Transform (`T`)**.
  - Guarantee **Idempotency** (safe reruns without corrupting data), support chunk-level **Crash Recovery** using ACID transactions and checkpoints, and enforce automated **Schema Contract / Schema Evolution**.
  - Automate multi-layer data quality tracking (`Source` -> `Silver` -> `Gold Schema` -> `Business Rules`) with **GitHub Actions CI** backed by a `postgres:16` service container.
- **Business problem:**
  OLTP transactions in SQL Server evolve through multiple order states (`created` -> `shipped` -> `delivered`) and can introduce duplicate records, missing foreign keys, or upstream column changes. Overwriting data in place or cleaning it with ad-hoc scripts risks losing audit history, creates bottlenecks when reloading large tables, and makes root-cause analysis difficult when BI revenue reports drift.

---

## 2. Architecture

### System Architecture
The platform is separated into 4 operational layers:
1. **Upstream OLTP (Windows Host):** SQL Server (`READ COMMITTED`, configured via `SRC_DB_TIMEZONE`).
2. **Orchestration Layer (Docker Compose — Apache Airflow 3.1 `LocalExecutor`):** Runs 4 background containers (`airflow_metadb`, `airflow-apiserver`, `airflow-scheduler`, `airflow-dag-processor`) plus 1 init container (`airflow-init`), connecting to host databases via `host.docker.internal`.
3. **Ingestion Engine (`/opt/etl_venv` / `.venv`):** Runs separate Source/Target preflight checks, validates Schema Contracts, streams chunks via `psycopg2` `COPY`, commits atomic checkpoints, and evolves schemas automatically (`ALTER TABLE ADD COLUMN`).
4. **PostgreSQL Data Warehouse & dbt Core:** Hosts `bronze` (raw tables + `_etl_watermarks`, `_etl_run_history`), `etl_metadata` (`_pipeline_checkpoints`, `_pipeline_chunk_checkpoints`), `silver` (cleaned models + `snp_sellers`), `gold` (Star Schema), `test_failures` (stored dbt test violations), and `monitoring` (`monitoring.error_records`).

### Data Flow

```mermaid
flowchart TD
    subgraph S0["0. Orchestration Layer (Apache Airflow 3.1 - LocalExecutor & TaskGroups)"]
        direction LR
        AF_SRC["1a. check_source_sqlserver<br/>(--preflight-source)"] --> AF_EL["3. TaskGroup: extract_load_bronze<br/>(7 parallel bronze_&lt;table&gt; --skip-validate)"]
        AF_TGT["1b. check_target_postgres<br/>(--preflight-target)"] --> AF_INIT["2a. init_bronze_schema<br/>(--init-schema)"]
        AF_INIT --> AF_EL
        AF_EL --> AF_VAL["4a. validate_bronze<br/>(--validate-only --run-id)"]
        AF_EL --> AF_TB["4b. dbt_test_bronze_source<br/>(source:*)"]
        AF_EL --> AF_FR["4c. dbt_source_freshness<br/>(24h warn / 48h error)"]
        AF_DP["2b. dbt_deps"] --> AF_TB
        AF_DP --> AF_FR
        AF_TB --> AF_CB["4d. collect_bronze_errors<br/>(all_done -> monitoring.error_records)"] --> AF_BG["4e. bronze_quality_gate"]
        AF_VAL --> AF_SLV["5. TaskGroup: dbt_silver<br/>(7 parallel silver_&lt;model&gt; tasks)"]
        AF_BG --> AF_SLV
        AF_FR --> AF_SLV
        AF_SLV --> AF_TS["6. dbt_test_silver<br/>(staging --exclude source:*)"]
        AF_TS --> AF_CS["6b. collect_silver_errors (all_done)"] --> AF_SG["6c. silver_quality_gate"]
        AF_SG --> AF_SNP["7. dbt_snapshot<br/>(snp_sellers SCD2)"]
        AF_SNP --> AF_GLD["8. TaskGroup: dbt_gold<br/>(Dim -> Fact Star Schema)"]
        AF_GLD --> AF_TGS["9a. dbt_test_gold_schema<br/>(marts,test_type:generic)"]
        AF_GLD --> AF_TBR["9b. TaskGroup: dbt_test_business_rules<br/>(6 rule_assert_* tasks)"]
        AF_TGS --> AF_CG["9c. collect_gold_errors (all_done)"]
        AF_TBR --> AF_CG
        AF_CG --> AF_GG["9d. gold_quality_gate"]
    end

    subgraph S1["1. Upstream OLTP Layer (Windows Host)"]
        SS["SQL Server 2022<br/>READ COMMITTED • SRC_DB_TIMEZONE"]
    end

    subgraph S2["2. Ingestion & Quality Guard (Python)"]
        direction TB
        BC["Baseline & Schema Contract<br/>(schema_manager.py, validator.py)"]
        INIT["Bootstrap DDL & Checkpoint<br/>(schema_manager.py, state_store.py)"]
        EX["Chunked Streamer & Loader<br/>(extractor.py, loader.py)"]
        EVO["Schema Evolution & Monitoring<br/>(schema_manager.py, quality_monitor.py)"]
        SS --> BC --> INIT --> EX --> EVO
    end

    subgraph S3["3. PostgreSQL DWH (bronze, etl_metadata, silver, gold)"]
        direction TB
        BRZ["Bronze Append-Only<br/>orders (lookback 60d), reviews (lookback 3d) &amp; 5 full tables"]
        SLV["Silver Cleaned Models &amp; Snapshot<br/>(ROW_NUMBER + incremental merge + snp_sellers)"]
        GLD["Gold Star Schema<br/>5 Dims (dim_customer/dim_seller SCD2) + 2 Facts"]
        EVO --> BRZ --> SLV --> GLD
    end

    S0 -.->|"Orchestrated via host.docker.internal"| S2
```

---

## 3. Tech Stack

| Component | Technology / Version | Role |
|-----------|----------------------|------|
| **SQL Server (OLTP)** | Microsoft SQL Server 2022 (`ODBC Driver 18`) | Upstream transactional database (`E_commerce`, `READ COMMITTED`, `SRC_DB_TIMEZONE`) |
| **Python** | 3.12 (`SQLAlchemy`, `pyodbc`, `psycopg2`, `pandas`, `PyYAML`, `python-dotenv`, `unittest`) | Parallel extraction/loading engine, Schema Contract/Evolution enforcement, and automated tests |
| **PostgreSQL** | 16 | Target Data Warehouse (`bronze`, `etl_metadata`, `silver`, `gold`, `test_failures`, `monitoring`) and Airflow metadata DB (`airflow_metadb`) |
| **dbt** | `dbt-postgres==1.11.0`, `dbt_utils` | Incremental merge SQL transforms in Silver, `dbt snapshot` (SCD Type 2), Gold Star Schema, freshness checks, and 4-tier tests |
| **Airflow** | Apache Airflow `3.1.0` (`LocalExecutor`) | Orchestrates [olist_medallion_elt.py](airflow/dags/olist_medallion_elt.py) via `TaskGroup`s with exponential-backoff retries, `max_active_tasks=3`, and failure webhooks |
| **Docker** | Docker Compose + custom [airflow/Dockerfile](airflow/Dockerfile) | Packages Airflow 3.1, Microsoft ODBC Driver 18 for SQL Server, and an isolated `/opt/etl_venv` for ETL & dbt |
| **CI/CD** | [GitHub Actions CI](.github/workflows/ci.yml) | Runs `python-unit-tests`, `dbt-validation` (with `postgres:16`), `airflow-dag` and `docker-build` jobs automatically |

---

## 4. Data Sources

Source data is extracted from a **SQL Server OLTP (`E_commerce`)** database populated with the [Brazilian E-Commerce Public Dataset by Olist](https://www.kaggle.com/datasets/olistbr/brazilian-ecommerce). All 7 tables and ingestion strategies are configured centrally in [src/config/extract_rules.yaml](src/config/extract_rules.yaml):

| Source Table (SQL Server) | Load Strategy | Target Bronze Table | Notes |
|---------------------------|---------------|---------------------|-------|
| `orders` | `lookback_window` (60 days) | `bronze.olist_orders_dataset` | Captures order status changes across a 60-day lookback |
| `order_reviews` | `lookback_window` (3 days) | `bronze.olist_order_reviews_dataset` | Captures updated review scores and comments |
| `customers` | `full` reload | `bronze.olist_customers_dataset` | Full reload of customer records |
| `order_items` | `full` reload | `bronze.olist_order_items_dataset` | Full reload of order line items |
| `order_payments` | `full` reload | `bronze.olist_order_payments_dataset` | Full reload of payment records |
| `products` | `full` reload | `bronze.olist_products_dataset` | Full reload of the product catalog |
| `sellers` | `full` reload | `bronze.olist_sellers_dataset` | Full reload of seller records |

Every Bronze table adds two audit columns (`_extracted_at`, `_batch_id`) and updates checkpoints/watermarks within ACID transactions.

---

## 5. Project Structure

```text
ecommerce-data-pipeline/
├── ci/check_sellers.py               # Two-load SCD2 and order tests
├── .github/workflows/ci.yml          # GitHub Actions CI: Unit + Live Postgres 16 Tests, dbt Build/Test, Docker Build
├── .env.example                      # Environment template for SQL Server, Postgres, alerts & Airflow
├── .gitignore                        # Ignores .venv, logs, target, dbt_packages, .env
├── requirements.txt                  # Python dependencies for ETL & tests
├── docker-compose.yml                # 5 Airflow 3.1 services (metadb, init, apiserver, scheduler, dag-processor)
├── main.py                           # Unified CLI entrypoint (--preflight-*, --init-schema, --table, --validate-only, --collect-errors, --quality-gate)
│
├── airflow/
│   ├── Dockerfile                    # Airflow 3.1 + ODBC Driver 18 + /opt/etl_venv image
│   └── dags/
│       └── olist_medallion_elt.py    # Main Bronze -> Silver -> Gold DAG, callbacks & config
│
├── docs/
│   ├── olap_olist.drawio             # Gold Star Schema diagram (OLAP)
│   └── oltp_olist.drawio             # Upstream SQL Server schema diagram (OLTP)
│
├── sql/
│   ├── validate_table.sql            # Row counts and primary key checks for each selected table
│   └── bronze/bronze_ddl.sql         # DDL for 7 Bronze tables, _etl_watermarks & _etl_run_history
│
├── src/
│   ├── config/                       # settings.py (.env loader, SQLAlchemy URI) & extract_rules.yaml
│   ├── ingestion/                    # extractor.py (dynamic SQL + chunk generator), loader.py (COPY + ACID commits)
│   ├── core.py                       # Source/Target DB connections, UTC logger & webhook alerts
│   ├── schema_manager.py             # Bronze DDL bootstrap, Schema Contract (PK guard) & Schema Evolution (ADD COLUMN)
│   ├── state_store.py                # Checkpoints (_pipeline_checkpoints), watermarks & _etl_run_history
│   ├── validator.py                  # Source baseline capture & Bronze row/column/timestamp reconciliation
│   └── quality_monitor.py            # Normalizes dbt failures into monitoring.error_records (JSONB) + Quality Gate
│
├── tests/                            # Unit and live PostgreSQL integration tests
│   ├── test_validator.py             # Table selection, key checks and batch validation
│   ├── test_dbt_artifacts.py
│   ├── test_schema_contract.py       # Schema Contract & Evolution type mapping tests
│   ├── test_extract_query.py         # Dynamic SQL builder tests (Watermark, Resume >=, Timezone)
│   ├── test_state_and_alert.py       # Checkpoint schema & Webhook alert guard tests
│   ├── test_airflow_orchestration.py # DAG AST, TaskGroup, CLI flags & --skip-validate/--validate-only roundtrip tests
│   └── test_integration_pipeline.py  # End-to-end crash recovery & live Postgres ACID/Schema Evolution tests
│
├── dbt_transform/
│   ├── dbt_project.yml               # silver/gold schemas, lock/statement timeouts, store_failures -> test_failures
│   ├── packages.yml                  # Declares dbt-labs/dbt_utils
│   ├── profiles.yml                  # PostgreSQL target config (threads: 4, connect_timeout: 60)
│   ├── macros/                       # generate_schema_name.sql, full_row_tests.sql (incl. unique_combination)
│   ├── snapshots/snp_sellers.sql     # SCD Type 2 snapshot tracking seller location changes
│   ├── models/staging/               # sources.yml, schema.yml & 7 stg_* models (6 merges and 1 full table)
│   ├── models/marts/                 # schema.yml, 5 Dimensions & 2 Facts (fact_orders, fact_sales)
│   └── tests/                        # 6 singular tests enforcing Gold business rules
│
└── logs/
    ├── pipeline.log                  # UTC Python Extract & Load log
    ├── dbt.log                       # dbt execution & test log
    ├── run_state/                    # Per-run_id JSON baseline/stat snapshots for --validate-only
    └── airflow/                      # Per-task & DAG processor logs for Apache Airflow
```

---

## 6. Data Pipeline & Workflow

### 6.1. Bronze Layer (`bronze`, `etl_metadata`)
- Ingests raw data according to [extract_rules.yaml](src/config/extract_rules.yaml): `lookback_window` for `orders` (60 days) and `order_reviews` (3 days), and `full` reload for the remaining 5 tables (`customers`, `order_items`, `order_payments`, `products`, `sellers`).
- Appends `_extracted_at` and `_batch_id` audit columns and updates checkpoints/watermarks transactionally.

### 6.2. Silver Layer & Snapshot (`silver`)
- Six `stg_*` models run `materialized='incremental'` with `incremental_strategy='merge'`, `unique_key`, and a unique index. `stg_sellers` mirrors the full Bronze table so snapshot hard deletes close missing sellers. Locations include historical seller addresses.
- Deduplicates rows using `ROW_NUMBER() OVER (PARTITION BY pk ORDER BY _extracted_at DESC)`, casts types, and normalizes strings (`lower(trim(...))`).
- Snapshot [snp_sellers.sql](dbt_transform/snapshots/snp_sellers.sql) tracks historical seller location changes using the `check` strategy (SCD Type 2).

Only run the seller snapshot after a complete, validated Bronze reload. A missing seller closes the open version at snapshot time. Older orders keep their original location. A partial source extract can look like a mass deletion, so investigate unexpected row-count drops before retrying. Keep the snapshot table when rebuilding Gold.

### 6.3. Gold Layer & Airflow Orchestration (`gold`)
- Builds 5 Dimensions (`dim_date`, `dim_location`, `dim_product`, SCD Type 2 `dim_customer`, and SCD Type 2 `dim_seller` from `snp_sellers`) plus 2 Facts (`fact_orders`, `fact_sales`) using surrogate keys from `dbt_utils.generate_surrogate_key`.
- Airflow orchestrates stages sequentially via `TaskGroup`s (`extract_load_bronze` → `dbt_silver` → `dbt_snapshot` → `dbt_gold` → `dbt_test_business_rules`), gated by 3 Collector + Quality Gate branches (`bronze_quality_gate`, `silver_quality_gate`, `gold_quality_gate`) to stop invalid data from progressing downstream.

---

## 7. Data Modeling

The PostgreSQL warehouse (`olist_dwh`) is organized into **6 schemas**:

| Schema | Role | Key Objects |
|--------|------|-------------|
| `bronze` | Append-only raw data & ingestion history | 7 raw source tables, `_etl_watermarks`, `_etl_run_history` |
| `etl_metadata` | Crash-recovery checkpoints | `_pipeline_checkpoints`, `_pipeline_chunk_checkpoints` |
| `silver` | Cleaned & deduplicated staging layer | 6 incremental models and a rebuilt `stg_sellers` + `snp_sellers` snapshot (SCD Type 2) |
| `gold` | BI-ready Kimball Star Schema | 5 Dimensions (`dim_date`, `dim_location`, `dim_product`, `dim_customer` SCD2, `dim_seller` SCD2) & 2 Facts (`fact_orders`, `fact_sales`) |
| `test_failures` | Full failing rows from dbt tests | Auto-created via `+store_failures: true` |
| `monitoring` | Centralized data quality failure table | `monitoring.error_records` (with `row_data JSONB`) |

- **Surrogate keys & referential integrity:** All surrogate keys are generated via `dbt_utils.generate_surrogate_key`. Dimension tables include unknown-member rows (`-1`/`-2`/`-3` or UUID `00000000-0000-0000-0000-000000000000`) to preserve Fact-to-Dimension referential integrity.
- **Design diagrams:** See [docs/oltp_olist.drawio](docs/oltp_olist.drawio) (SQL Server OLTP source model) and [docs/olap_olist.drawio](docs/olap_olist.drawio) (Gold Star Schema).

---

## 8. Data Quality & Testing

[The PostgreSQL regression](ci/check_sellers.py) loads two sellers, removes one on the next load and repeats the snapshot. It checks that only the surviving seller is current and both historical locations still resolve. The Airflow job imports the DAG on Airflow 3.1.0.

Order IDs can repeat across extracts. Bronze checks uniqueness within each batch, and Silver checks the deduplicated ID. Test artifacts are isolated by Airflow run. Both the collector and gate require matching dbt invocation IDs in `manifest.json` and `run_results.json`. Missing, skipped or empty test results block progression. Source freshness must succeed before the Silver tasks run.

The pipeline enforces a 4-tier quality framework paired with automated Python tests:

| Test Tier | Mechanism / Selector | Validation Scope | Configuration |
|:----------|:---------------------|:-----------------|:--------------|
| **1. Schema & Source / Bronze** | `schema_manager.py`, `validator.py`, `source freshness`, `source:*` | Blocks missing upstream PK columns; reconciles row counts and timestamps against baseline; freshness alerts (24h warn / 48h error); raw `not_null` / `unique` checks. | [src/schema_manager.py](src/schema_manager.py)<br>[dbt_transform/models/staging/sources.yml](dbt_transform/models/staging/sources.yml) |
| **2. Silver Staging** | `staging --exclude source:*` | `not_null`, `unique`, `unique_combination`, and `accepted_values` for `order_status`, `payment_type`, and `review_score`. | [dbt_transform/models/staging/schema.yml](dbt_transform/models/staging/schema.yml) |
| **3. Gold Schema** | `marts,test_type:generic` | Surrogate key uniqueness and foreign-key `relationships` between Facts and all Dimensions. | [dbt_transform/models/marts/schema.yml](dbt_transform/models/marts/schema.yml) |
| **4. Gold Business Rules** | 6 singular tests (`assert_*.sql`) | Reconciles revenue and item counts between `fact_orders` and `fact_sales`, checks order timestamp chronology, non-negative prices/freight, and review scores 1–5. | [dbt_transform/tests/](dbt_transform/tests/) |

Every dbt test violation stores the full failing row (`select *`) in `test_failures` (configured via `+store_failures: true` in [dbt_transform/dbt_project.yml](dbt_transform/dbt_project.yml#L34-L37)). [quality_monitor.py](src/quality_monitor.py) (invoked via `main.py --collect-errors` / `--quality-gate`) normalizes those failures with `run_id`, `layer`, `table_name`, `test_name`, `column_name`, `error_reason`, `severity`, and `row_data JSONB` into **`monitoring.error_records`**.

Airflow `collect_*_errors` tasks use `trigger_rule="all_done"` so all failure records are collected even when `dbt test` fails; `*_quality_gate` then checks the `severity = 'error'` threshold to decide whether to continue or halt the DAG.

Run the full Python test suite (Unit Tests, DAG AST, Crash/Resume & Live PostgreSQL Integration):

```powershell
.\.venv\Scripts\python.exe -m unittest discover -s tests -v
```

---

## 9. Installation & Configuration

### Prerequisites

- **Python** 3.12 (or 3.11+)
- **PostgreSQL** 15/16 and **Microsoft SQL Server** 2017/2019/2022
- **Microsoft ODBC Driver 18 for SQL Server** (or Driver 17)
- **Docker Desktop / Docker Compose** (for containerized Airflow)

### Installation

1. **Clone the repository and create a virtual environment:**
   ```powershell
   git clone https://github.com/phamminhtoan-de/ecommerce-data-pipeline.git
   cd ecommerce-data-pipeline
   python -m venv .venv
   .\.venv\Scripts\Activate.ps1
   ```
   *(On Linux/macOS: `python3 -m venv .venv && source .venv/bin/activate`)*
2. **Install Python dependencies:**
   ```powershell
   pip install --upgrade pip
   pip install -r requirements.txt
   ```
3. **Install dbt packages (`dbt_utils`) if running dbt locally:**
   ```powershell
   cd dbt_transform
   ..\.venv\Scripts\dbt.exe deps
   cd ..
   ```

### Environment Configuration

Create `.env` from [`.env.example`](.env.example):

```powershell
Copy-Item .env.example .env
```

Fill in all environment groups in `.env`:

```ini
# Logging
LOG_LEVEL_CONSOLE=INFO
LOG_LEVEL_FILE=DEBUG

# Upstream SQL Server (OLTP)
SRC_DB_DRIVER=ODBC Driver 18 for SQL Server
SRC_DB_SERVER=localhost
SRC_DB_PORT=1433
SRC_DB_NAME=E_commerce
SRC_DB_TRUSTED_CONNECTION=no
SRC_DB_TRUST_SERVER_CERTIFICATE=yes
SRC_DB_USER=sa
SRC_DB_PASSWORD=YourStrongPassword

# Target PostgreSQL Data Warehouse
TGT_DB_HOST=localhost
TGT_DB_PORT=5432
TGT_DB_NAME=olist_dwh
TGT_DB_USER=postgres
TGT_DB_PASSWORD=YourPostgresPassword
TGT_DB_SCHEMA=bronze

# Operations & Alerting
ETL_MAX_WORKERS=4
SRC_DB_TIMEZONE=UTC
ALERT_WEBHOOK_URL=
ALERT_ON_SCRIPT_ERROR=true

# Apache Airflow 3.1 (Docker Compose)
AIRFLOW_UID=50000
AIRFLOW_PORT=8080
AIRFLOW_ADMIN_USER=admin
AIRFLOW_ADMIN_PASSWORD=admin
AIRFLOW_DB_USER=airflow
AIRFLOW_DB_PASSWORD=airflow
AIRFLOW_DB_NAME=airflow
AIRFLOW_FERNET_KEY=your_fernet_key
AIRFLOW_JWT_SECRET=your_jwt_secret
```

*(Note: when run via [docker-compose.yml](docker-compose.yml#L26-L36), Airflow containers automatically override `SRC_DB_SERVER=host.docker.internal`, `TGT_DB_HOST=host.docker.internal`, and `ALERT_ON_SCRIPT_ERROR=false` to avoid duplicate alerts during Airflow retries.)*

Per-table extraction rules (`strategy`, `chunksize`, `lookback_days`, `primary_keys`, `columns`) are defined in [src/config/extract_rules.yaml](src/config/extract_rules.yaml).

---

## 10. Execution & Monitoring

### Option 1: Apache Airflow + Docker Compose (Recommended)

```powershell
# Build & start the Airflow 3.1 stack
docker compose up -d --build
```

Once containers show `Up (healthy)` (`docker compose ps`), open **http://localhost:8080**, select DAG **`olist_medallion_elt`**, and click **Trigger DAG** (`full_refresh` defaults to `false`; scheduled daily at **02:00 `Asia/Ho_Chi_Minh`**).

```powershell
# Stop Airflow containers (preserves airflow_metadb_data volume)
docker compose down
```

### Option 2: Local CLI

Run the pipeline locally in PowerShell. Each load initializes its schemas by default. Airflow passes `--skip-init-schema` because its upstream task already initialized them.

Use the same `--run-id` for loading and validation to reconcile incremental row counts. Without it, `--validate-only` checks columns and primary keys for incremental tables and logs a warning that batch counts were skipped. Full loads still get row-count checks and date comparisons when a watermark column is configured.

```powershell
# 1. Check connections & initialize Bronze schema + metadata tables
.\.venv\Scripts\python.exe main.py --preflight-source
.\.venv\Scripts\python.exe main.py --preflight-target
.\.venv\Scripts\python.exe main.py --init-schema

# 2. Load Bronze layer (all 7 tables in parallel, sequentially, or a single table)
.\.venv\Scripts\python.exe main.py
.\.venv\Scripts\python.exe main.py --sequential
.\.venv\Scripts\python.exe main.py --table orders --skip-validate --run-id local_run_1
.\.venv\Scripts\python.exe main.py --validate-only --table orders --run-id local_run_1

# 3. Run dbt transformations & tests
cd dbt_transform
..\.venv\Scripts\dbt.exe source freshness
..\.venv\Scripts\dbt.exe test --select source:*
..\.venv\Scripts\dbt.exe run --select staging
..\.venv\Scripts\dbt.exe test --select staging --exclude source:*
..\.venv\Scripts\dbt.exe snapshot
..\.venv\Scripts\dbt.exe run --select marts
..\.venv\Scripts\dbt.exe test --select marts,test_type:generic
..\.venv\Scripts\dbt.exe test --select test_type:singular
cd ..
```

### Monitoring & Logging

- **Airflow Web UI (`http://localhost:8080`):** Monitor every table and model across 4 `TaskGroup`s (`extract_load_bronze`, `dbt_silver`, `dbt_gold`, `dbt_test_business_rules`), 3 Collector + Quality Gate branches, and preflight/bootstrap tasks.
- **Data Quality Monitoring (`monitoring.error_records`):** Query all errors across Bronze, Silver, and Gold from a single centralized table:
  ```sql
  SELECT layer, table_name, test_name, severity, error_reason, COUNT(*) AS total_errors
  FROM monitoring.error_records
  GROUP BY layer, table_name, test_name, severity, error_reason
  ORDER BY total_errors DESC;
  ```
- **Webhook Alerting ([core.py](src/core.py) & [olist_medallion_elt.py](airflow/dags/olist_medallion_elt.py)):** Sends Slack/Discord notifications when an Airflow task fails after retries (`on_failure_callback`).
- **Layered Logs & Metadata Tables:**
  - `logs/pipeline.log`: UTC Python Extract & Load log (`RotatingFileHandler`).
  - `logs/dbt.log`: dbt SQL compilation and test output log.
  - `logs/airflow/`: Detailed Airflow task-attempt and `dag_processor` logs.
  - Tables `etl_metadata._pipeline_checkpoints`, `etl_metadata._pipeline_chunk_checkpoints`, `bronze._etl_watermarks`, and `bronze._etl_run_history` store chunk state, high-watermarks, and per-batch load history.

---

## 11. Results & Future Improvements

### Results & Output

- Full end-to-end pipeline running from SQL Server to PostgreSQL across all 6 target schemas: `bronze`, `etl_metadata`, `silver`, `gold`, `test_failures`, and `monitoring` (`monitoring.error_records`).
- Local Python test suite validates unit tests, DAG `TaskGroup` structure, `IN_PROGRESS` -> `>= watermark` crash recovery, ACID chunk rollback, Schema Evolution, and `monitoring.error_records` collection + Quality Gates live against PostgreSQL.
- [GitHub Actions CI](.github/workflows/ci.yml) runs 4 automated jobs: `python-unit-tests` (with `postgres:16`), `dbt-validation` (Bronze bootstrap + full Medallion build/test on `postgres:16`), `airflow-dag` and `docker-build`.
- Gold tables are ready for BI queries, for example:

```sql
-- Monthly revenue & average customer satisfaction score
SELECT
    d.year,
    d.month,
    d.month_name,
    COUNT(DISTINCT fo.order_key) AS total_orders,
    SUM(fo.total_order_amount) AS gross_revenue,
    ROUND(AVG(fo.review_score), 2) AS avg_satisfaction_score
FROM gold.fact_orders fo
INNER JOIN gold.dim_date d ON fo.purchase_date_key = d.date_key
WHERE fo.order_status = 'delivered'
GROUP BY d.year, d.month, d.month_name
ORDER BY d.year, d.month;
```

### Future Improvements

- **Decouple `Extract` and `Load` via a Landing Zone (Parquet / MinIO / S3):** Persist intermediate chunks as Parquet in object storage so PostgreSQL loads can retry independently without re-querying SQL Server.
- **Per-table end-to-end lineage:** Let smaller tables (`sellers`, `products`) advance from `bronze_<table>` -> `silver_stg_<table>` immediately without waiting on large tables (`order_items`).
- **BI Dashboards & dbt Docs Hosting:** Connect the `gold` schema directly to Metabase, Apache Superset, or Power BI and publish `dbt docs generate` artifacts automatically.
- **Expanded CI/CD:** Add a SQL Server container to CI to test live ODBC extraction end-to-end in GitHub Actions.

---

## 12. References & Author

### References

- [Brazilian E-Commerce Public Dataset by Olist](https://www.kaggle.com/datasets/olistbr/brazilian-ecommerce)
- [Apache Airflow Documentation](https://airflow.apache.org/docs/)
- [dbt Core Documentation](https://docs.getdbt.com/docs/introduction)
- [PostgreSQL Documentation](https://www.postgresql.org/docs/)

### Author

- **Author:** Toan Pham ([@phamminhtoan-de](https://github.com/phamminhtoan-de) · phamminhtoan318@gmail.com)
- **Dataset:** [Brazilian E-Commerce Public Dataset by Olist](https://www.kaggle.com/datasets/olistbr/brazilian-ecommerce)
- **License:** MIT License
