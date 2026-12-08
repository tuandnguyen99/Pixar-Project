# Pixar ELT Pipeline: SQL Server → Snowflake → dbt (Airflow & Docker)

An end-to-end **ELT Data Pipeline** demo that extracts raw tables from **Microsoft SQL Server**, loads them into **Snowflake**, transforms them into a **Star Schema** with automated data quality tests using **dbt Core**, and orchestrates the entire workflow with **Apache Airflow** inside **Docker Compose**.

---

## Demo Preview

### 1. ELT Pipeline: SQL Server → Snowflake → dbt (`sqlserver_to_snowflake_dbt`)
![SQL Server to Snowflake dbt DAG](assets/airflow_sqlserver_to_snowflake.png)

### 2. BI Export & Cleaning: Snowflake Marts → Clean CSV/Excel → Power BI (`snowflake_marts_to_csv_and_pbi`)
![Airflow DAG Grid & Graph](assets/airflow_dag_demo.png)

> Interactive HTML Dashboard & Star Schema Demo: [`demo/pixar_pbi_demo.html`](demo/pixar_pbi_demo.html) · Power BI Report: [`powerbi/Pixar_Report.pbix`](powerbi/Pixar_Report.pbix) · Clean Star Schema CSVs & Excel: [`exports/`](exports/)

---

## 1. Tech Stack

| Layer | Tool / Version | Purpose |
| :--- | :--- | :--- |
| **Containerization** | Docker & Docker Compose | Reproducible local environment (Airflow, ODBC Driver 18, dbt-snowflake, Postgres) |
| **Orchestration** | Apache Airflow `2.10.4` (`LocalExecutor`) | Schedules and runs 6 parallel Extract/Load tasks followed by `dbt build` |
| **Source Database** | Microsoft SQL Server (`pyodbc` + `msodbcsql18`) | Hosts the raw `pixar_legacy.*` dataset |
| **Cloud Data Warehouse** | Snowflake (`snowflake-connector-python[pandas]`) | Stores 3 data layers: `RAW` → `ANALYTICS_staging` → `ANALYTICS_marts` |
| **Transformation & Testing** | dbt Core (`dbt-snowflake`) | SQL-based modeling into a Star Schema + 18 automated data quality tests |
| **Metadata Store** | PostgreSQL `16` | Airflow metadata database (DAG runs, task states, logs) |

---

## 2. Architecture & Data Flow

```text
[SQL Server: xomdata_dataset.pixar_legacy.*]
   ├── pixar_legacy.academy
   ├── pixar_legacy.box_office
   ├── pixar_legacy.genres
   ├── pixar_legacy.pixar_films
   ├── pixar_legacy.pixar_people
   └── pixar_legacy.public_response
          │
          │  (1) Airflow: 6 parallel PythonOperator tasks
          │      Chunked read (50,000 rows/batch) + write_pandas
          ▼
[Snowflake: PIXAR_DB.RAW]
   ├── ACADEMY, BOX_OFFICE, GENRES, PIXAR_FILMS, PIXAR_PEOPLE, PUBLIC_RESPONSE
          │
          │  (2) dbt: Staging Layer (Views)
          │      Safe casting, trimming, deduplication, MD5 surrogate keys
          ▼
[Snowflake: PIXAR_DB.ANALYTICS_staging]
   ├── stg_academy, stg_box_office, stg_genres,
   │   stg_pixar_films, stg_pixar_people, stg_public_response
          │
          │  (3) dbt: Marts Layer (Tables - Star Schema) + 18 Data Tests
          ▼
[Snowflake: PIXAR_DB.ANALYTICS_marts]
   ├── dim_films            (Dimension: film metadata)
   ├── fct_film_performance (Fact: budget, box office, profit, ROI, ratings, Oscar counts)
   ├── fct_academy_awards   (Fact: Academy Award nominations & wins)
   ├── dim_film_genres      (Bridge/Dimension: film genres & subgenres)
   └── dim_film_people      (Bridge/Dimension: directors, writers, composers, producers)
          │
          │  (4) Airflow DAG 2: snowflake_marts_to_csv_and_pbi
          │      Export CSVs + Build Star Schema Excel + Push to Power BI Web
          ▼
[Local Output & BI: Desktop/Pixar/ & Power BI Web]
   ├── *.csv                  (5 Marts tables exported with UTF-8 BOM)
   ├── Pixar_Marts_Demo.xlsx  (5 formatted Excel Tables ready for Power BI)
   └── Power BI Push Dataset  (Optional automated sync via Azure AD REST API)
```

---

## 3. Key Engineering Logic

### A. Extract & Load (`dags/sqlserver_to_snowflake_dbt.py`)
- **Dynamic Parallel Task Generation:** Reads comma-separated table names from `MSSQL_SOURCE_TABLES` and dynamically generates 6 parallel `PythonOperator` tasks (`extract_academy`, `extract_box_office`, etc.) running concurrently under `LocalExecutor`. `dbt_build_marts` only triggers after all 6 upstream extracts succeed.
- **Memory-Safe Chunked Extraction:** Uses `pd.read_sql(..., chunksize=50_000)` to stream large tables in batches without exhausting container memory.
- **Idempotency & Auditability:** Sets `overwrite=True` on the first chunk (`chunk_idx == 0`) to prevent duplicate rows on re-runs, and `overwrite=False` for subsequent chunks. Appends a `_LOADED_AT` (UTC) ingestion timestamp to every record.
- **Environment-Driven Config:** Zero hardcoded credentials—Airflow (`os.environ`) and dbt (`env_var()`) both read from `.env`.

### B. Transform & Data Quality (`dbt_project/`)
- **Staging Layer (Views):**
  - Generates deterministic surrogate keys (`film_key = MD5(LOWER(TRIM(FILM)))`) to join reliably across all 6 source tables.
  - Applies safe casting (`TRY_TO_DATE`) and deduplicates records using `ROW_NUMBER() OVER (PARTITION BY ... ORDER BY _LOADED_AT DESC)`.
- **Marts Layer (Star Schema Tables):**
  - `fct_film_performance` joins film metadata, box office financials (`profit_worldwide`, `roi_ratio`), critic/audience scores (Rotten Tomatoes, Metacritic, IMDb, CinemaScore), and aggregated Oscar nominations/wins.
- **Automated Testing (`dbt build`):** Executes **29 steps** in one command (11 models + 18 schema tests covering `not_null`, `unique`, and `relationships` referential integrity checks back to `dim_films.film_key`).

### C. BI Export & Power BI Sync (`dags/snowflake_to_csv_and_pbi.py`)
- **Automated CSV Export (`export_snowflake_marts_to_csv`):** Queries all 5 `ANALYTICS_MARTS` tables from Snowflake and saves them as UTF-8 BOM `.csv` files in `/opt/airflow/exports` (mounted to local `Desktop/Pixar`).
- **Automated Cleaning & Date Dimension (`clean_exported_marts`):** Strips redundant columns, fixes truncated crew names (`Ronnie del Carmen`, `Mychael Danna`), deduplicates `dim_film_people` & `dim_film_genres`, generates `dim_date.csv`, and adds `DECADE`, `RELEASE_ERA`, `HAS_BUDGET_FLAG`, and `IS_VALID_NOMINATION`.
- **Star Schema Excel Builder (`build_star_schema_excel`):** Uses `openpyxl` to combine all 6 `.csv` files (`dim_date` + 5 marts) into `Pixar_Marts_Demo.xlsx` with typed columns and formatted Excel Tables for one-click Power BI import.
- **Power BI Web Push (`push_to_powerbi_web`):** Authenticates via Azure AD OAuth2 (`client_credentials`) and refreshes Power BI Push Datasets via REST API in 10,000-row batches when `PBI_*` credentials are provided.

---

## 4. Repository Structure

```text
.
├── Dockerfile                  # Airflow 2.10.4 + Microsoft ODBC Driver 18 + dbt-snowflake
├── docker-compose.yaml         # Postgres, airflow-init, webserver, scheduler
├── requirements.txt            # pyodbc, pandas, snowflake-connector-python, dbt-snowflake
├── .env.example                # Environment template (copy to .env before running)
├── dags/
│   ├── sqlserver_to_snowflake_dbt.py   # DAG 1: SQL Server -> Snowflake RAW -> dbt Marts
│   └── snowflake_to_csv_and_pbi.py     # DAG 2: Snowflake Marts -> CSV + .xlsx -> Power BI Web
└── dbt_project/
    ├── dbt_project.yml
    ├── profiles.yml
    └── models/
        ├── staging/            # sources.yml, stg_*.sql, schema.yml
        └── marts/              # dim_*.sql, fct_*.sql, schema.yml
```

---

## 5. Quick Start

1. **Configure environment variables:**
   ```bash
   cp .env.example .env
   # Fill in your SQL Server and Snowflake credentials in .env
   ```
2. **Build the Docker image and initialize Airflow:**
   ```bash
   docker compose up airflow-init
   ```
3. **Start Airflow Webserver & Scheduler:**
   ```bash
   docker compose up -d
   ```
4. **Run the pipeline:**
   - Open `http://localhost:8080` (`admin` / `admin`).
   - Unpause **`sqlserver_to_snowflake_dbt`** and click **Trigger DAG**.
5. **Run dbt manually (optional):**
   ```bash
   docker compose exec airflow-scheduler bash -c "cd /opt/airflow/dbt_project && dbt build --profiles-dir ."
   ```
6. **Verify output in Snowflake:**
   ```sql
   SELECT f.film_title, f.release_year, p.profit_worldwide, p.roi_ratio, p.oscar_wins
   FROM PIXAR_DB.ANALYTICS_MARTS.FCT_FILM_PERFORMANCE p
   JOIN PIXAR_DB.ANALYTICS_MARTS.DIM_FILMS f ON p.film_key = f.film_key
   ORDER BY p.profit_worldwide DESC NULLS LAST;
   ```
