# Walmart End-to-End Data Engineering Pipeline (Neon Agentic DB, Databricks, dbt & Airflow 3)

An end-to-end, production-style Lakehouse data engineering pipeline built with **Neon (Agentic Serverless PostgreSQL)**, **Databricks (Unity Catalog & Delta Lake)**, **dbt Core**, and **Apache Airflow 3 (Docker)**.

The pipeline provisions and populates a cloud-hosted **Neon PostgreSQL agentic database** via AI agent and MCP integration—creating schemas from DDL, bulk-loading CSVs, and running ad-hoc analysis on isolated database forks using natural language. It then ingests transactional retail data into Databricks using **idempotent, cursor-based incremental CDC-style upserts**, transforms the data through a **Medallion Architecture (`Bronze` → `Silver Technical` → `Silver Business` → `Gold`)**, implements **metadata-driven SQL generation with Jinja**, tracks historical changes via **Slowly Changing Dimensions (SCD Type 2)**, enforces **automated data quality gates**, and orchestrates the full workflow in **containerized Apache Airflow 3**.

---

## Architecture Overview

![Pipeline Architecture](docs/images/architecture.png)

### End-to-End Data Flow

1. **OLTP Source Layer — Neon Agentic Database (Serverless PostgreSQL + AI Agent)**
   - Connected **Neon PostgreSQL** to an AI coding agent in VS Code via **MCP (Model Context Protocol)** to manage the source OLTP database through natural-language prompts instead of manual SQL administration.
   - Instructed the agent to provision the source schema and execute `Walmart_dataset/ddl/walmart_schema.sql` to create all 6 normalized tables (`customers`, `stores`, `products`, `employees`, `orders`, `order_items`), then generate and run bulk CSV ingestion scripts (`COPY` / `copy_expert`) from `Walmart_dataset/data/`.
   - Leveraged **Neon database branching/forking** as a safety guardrail—creating instant database forks for AI-assisted primary key discovery, row-count checks, and ad-hoc analytical queries without risking mutations or downtime on the primary production database.

2. **Ingestion & Bronze Layer — Databricks Lakehouse (`walmart.bronze`)**
   - Connects directly to Neon PostgreSQL via Databricks Lakehouse ingestion pipelines using `updated_timestamp` watermark cursors and primary-key `MERGE` (upsert) logic.
   - Guarantees **idempotency (exactly-once behavior)**: re-running the ingestion job processes only newly inserted or modified records without creating duplicates.
   - Materializes all 6 source entities as managed **Delta Lake** tables under Unity Catalog (`walmart.bronze`).

3. **Silver Technical Layer — Incremental Models & Data Quality (`walmart.silver_t`)**
   - Managed by **dbt Core (`dbt-databricks`)** using a custom `generate_schema_name` macro (`macros/custom_schema.sql`) for clean Unity Catalog schema routing.
   - Builds 6 incremental Delta models (`orders_t`, `products_t`, `employees_t`, `stores_t`, `customers_t`, `order_items_t`) configured with `materialized='incremental'`, `unique_key` upserts, `coalesce(max(updated_timestamp), '1900-01-01')` watermarks, and `processed_at` audit timestamps.
   - Enforces automated schema and business-rule tests (`unique`, `not_null`, and positive product price validation) prior to downstream processing.

4. **Silver Business Layer — Metadata-Driven One Big Table (`walmart.silver_b`)**
   - Dynamically constructs a denormalized **One Big Table (`obt`)** spanning 57+ attributes across all 6 business entities.
   - Uses a **declarative Jinja configuration array** (`table`, `columns`, `alias`, `join_condition`) and control-flow loops (`{% for %}`, `{% if loop.first %}`, `{% if not loop.last %}`) so new tables or columns can be onboarded by updating metadata rather than rewriting static SQL joins.
   - Validated by custom singular SQL tests (`tests/test_obt.sql`) verifying key integrity across joined entities.

5. **Gold Serving Layer — Dimensional Star Schema & SCD Type 2 (`walmart.gold`)**
   - **Ephemeral Staging Models (`models/gold/ephemeral/`)**: 5 non-materialized CTE models (`ephemeral_customers`, `ephemeral_products`, `ephemeral_stores`, `ephemeral_employees`, `ephemeral_orders`) that deduplicate dimension attributes (`SELECT DISTINCT`) from `obt` without incurring extra storage costs.
   - **SCD Type 2 Dimensions (`snapshots/`)**: 5 declarative YAML dbt Snapshots (`dim_customers`, `dim_products`, `dim_stores`, `dim_employees`, `dim_orders`) using `strategy: timestamp` on `updated_timestamp` with `dbt_valid_from` and `dbt_valid_to` (`9999-12-31`) to preserve full historical attribute changes.
   - **Fact Table (`models/gold/fact/fact_orders.sql`)**: Star Schema fact table linking all dimension keys (`order_id`, `order_item_id`, `product_id`, `store_id`, `employee_id`, `customer_id`) with additive numeric metrics (`total_amount`, `quantity`, `unit_price`, `line_amount`).

6. **Orchestration Layer — Apache Airflow 3 (`airflow/dags/orchestrate.py`)**
   - Runs in Docker (`CeleryExecutor`, PostgreSQL metadata DB, Redis broker) using a custom `Dockerfile` pre-installed with `dbt-core`, `dbt-databricks`, and `databricks-sdk`.
   - Triggers the Databricks ingestion job via the **Databricks Python SDK (`WorkspaceClient.jobs.run_now`)** and actively polls `get_run` until terminal completion before executing granular dbt build and test tasks.

---

## Tech Stack

| Layer | Technology | Purpose |
| :--- | :--- | :--- |
| **Agentic OLTP Source Database** | Neon (Serverless PostgreSQL) + MCP Agent | AI-driven DDL execution, automated CSV `COPY` loading, natural-language querying, and isolated database forks |
| **Data Lakehouse & Compute** | Databricks (Unity Catalog, Delta Lake, Serverless SQL Warehouse) | Bronze ingestion, ACID Delta storage, and distributed SQL execution |
| **Data Transformation & Modeling** | dbt Core (`dbt-databricks`), Jinja2 | Incremental models, metadata-driven OBT, ephemeral CTEs, SCD Type 2 snapshots, and data tests |
| **Workflow Orchestration** | Apache Airflow 3 (TaskFlow SDK & `BashOperator`) | End-to-end DAG scheduling, Databricks SDK polling, and layer-by-layer quality gates |
| **Containerization & Tooling** | Docker, Docker Compose, `uv` | Reproducible Airflow runtime and fast Python dependency management |

---

## Repository Structure

```text
walmart_dbt/
├── Walmart_dataset/
│   ├── data/                         # Simulated retail CSV datasets (customers, orders, products, etc.)
│   └── ddl/
│       └── walmart_schema.sql        # PostgreSQL DDL script for creating source tables
├── airflow/
│   ├── dags/
│   │   └── orchestrate.py            # Airflow 3 DAG orchestrating Databricks CDC & dbt layers
│   ├── walmart_project/              # dbt project mounted into Airflow containers (/opt/airflow/walmart_project)
│   │   ├── macros/
│   │   │   └── custom_schema.sql     # Overrides generate_schema_name for clean Unity Catalog schemas
│   │   ├── models/
│   │   │   ├── source/
│   │   │   │   └── sources.yml       # Unity Catalog walmart.bronze source definitions
│   │   │   ├── silver_t/             # 6 incremental technical models + properties.yml tests
│   │   │   ├── silver_b/
│   │   │   │   └── obt.sql           # Metadata-driven Jinja One Big Table (OBT)
│   │   │   └── gold/
│   │   │       ├── ephemeral/        # 5 non-materialized DISTINCT dimension staging CTEs
│   │   │       └── fact/
│   │   │           └── fact_orders.sql # Gold Star Schema fact table
│   │   ├── snapshots/                # 5 YAML SCD Type 2 dimension snapshots (dim_*)
│   │   ├── tests/
│   │   │   └── test_obt.sql          # Custom singular data quality test on OBT
│   │   └── dbt_project.yml           # Project materialization and schema configuration
│   ├── Dockerfile                    # Custom Airflow 3 image with dbt-databricks & databricks-sdk
│   ├── docker-compose.yaml           # Multi-container Airflow 3 stack (CeleryExecutor, Postgres, Redis)
│   └── requirements.txt              # Container Python dependencies
├── docs/
│   └── images/                       # Architecture diagram and execution screenshots
├── pyproject.toml                    # Local Python project metadata (managed via uv)
├── uv.lock                           # Locked dependency versions
├── .python-version                   # Pinned Python version
└── .gitignore                        # Excludes credentials (.env, profiles.yml), logs, venvs, and target/
```

---

## Airflow DAG Workflow (`orchestrate`)

The `orchestrate` DAG enforces strict sequential dependencies and quality gates so corrupted data never propagates downstream:

```text
ingest_cdc ──▶ clean_target ──▶ source_freshness ──▶ silver_technical ──▶ silver_technical_tests
                                                                                    │
gold_facts ◀── gold_dimensions ◀── gold_ephermeral ◀── silver_business_tests ◀── silver_business
```

1. **`ingest_cdc`**: Triggers the Databricks ingestion job via `WorkspaceClient.jobs.run_now()` and polls run lifecycle status until `SUCCESS`.
2. **`clean_target`**: Clears stale `target/` and `logs/` artifacts inside the container before dbt compilation.
3. **`source_freshness`**: Validates source table availability in `walmart.bronze`.
4. **`silver_technical`**: Executes `dbt run --select silver_t` to incrementally upsert all 6 technical Delta tables.
5. **`silver_technical_tests`**: Executes `dbt test --select silver_t` (primary key uniqueness, non-null checks, positive pricing).
6. **`silver_business`**: Executes `dbt run --select silver_b` to build the metadata-driven `obt` table.
7. **`silver_business_tests`**: Executes `dbt test --select silver_b` to validate key completeness across joined entities.
8. **`gold_ephermeral`**: Compiles the 5 ephemeral dimension models (`dbt run --select gold/ephermeral`).
9. **`gold_dimensions`**: Executes `dbt snapshot` to update all 5 SCD Type 2 dimension tables (`dim_*`).
10. **`gold_facts`**: Executes `dbt run --select gold/fact` to populate `fact_orders`.

---

## Pipeline Execution Screenshots

### 1. Apache Airflow 3 End-to-End DAG Run
![Airflow DAG Run](docs/images/airflow_dag.png)

### 2. Databricks Unity Catalog Medallion Layers (`bronze`, `silver_t`, `silver_b`, `gold`)
![Databricks Unity Catalog](docs/images/databricks_catalog.png)

### 3. Databricks Incremental CDC Ingestion Pipeline
![Databricks CDC Pipeline](docs/images/databricks_cdc_pipeline.png)

### 4. Neon Agentic PostgreSQL Source Database
![Neon Database](docs/images/neon_database.png)

---

## Getting Started & Local Setup

### Prerequisites
- **Docker Desktop** (with WSL 2 enabled on Windows)
- **Python 3.11 or 3.12** & [`uv`](https://docs.astral.sh/uv/)
- **Neon PostgreSQL** account & database (with MCP agent integration enabled in VS Code)
- **Databricks** workspace with Unity Catalog (`walmart` catalog) and a SQL Warehouse

### 1. Initialize & Populate the Neon Agentic Database
1. Create a PostgreSQL database in [Neon](https://neon.tech/) and connect it to your VS Code AI agent via MCP (or configure your Neon connection string in a local `.env` file).
2. Prompt the agent with `Walmart_dataset/ddl/walmart_schema.sql` to create the 6 normalized retail tables, then instruct it to bulk-load the CSV files from `Walmart_dataset/data/` using PostgreSQL `COPY`.
3. Create an instant Neon database fork/branch before running exploratory natural-language queries or schema checks against the source data.

### 2. Configure Databricks & Local Environment Variables
1. In Databricks Unity Catalog, create a catalog named `walmart` with a `bronze` schema, and configure an incremental ingestion job pulling from Neon into `walmart.bronze`.
2. Create a local `airflow/walmart_project/profiles.yml` (ignored by Git):
   ```yaml
   walmart_project:
     outputs:
       dev:
         catalog: walmart
         host: <your-databricks-workspace-host>
         http_path: <your-sql-warehouse-http-path>
         schema: dbt_schema
         threads: 1
         token: <your-databricks-pat>
         type: databricks
     target: dev
   ```
3. Create `airflow/.env` (ignored by Git) with your Airflow UID and Databricks credentials:
   ```env
   AIRFLOW_UID=50000
   DATABRICKS_HOST=https://<your-databricks-workspace-host>
   DATABRICKS_TOKEN=<your-databricks-pat>
   DATABRICKS_JOB_ID=<your-databricks-ingestion-job-id>
   ```

### 3. Launch Apache Airflow 3 in Docker
```bash
cd airflow
docker compose up -d --build
```
Access the Airflow UI at **`http://localhost:8080`**, enable the **`orchestrate`** DAG, and trigger a run.
