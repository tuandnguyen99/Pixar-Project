import os
from datetime import datetime, timedelta

import pandas as pd
import requests
import snowflake.connector
from airflow import DAG
from airflow.operators.python import PythonOperator

EXPORT_DIR = "/opt/airflow/exports"
MARTS_TABLES = [
    "DIM_FILMS",
    "FCT_FILM_PERFORMANCE",
    "FCT_ACADEMY_AWARDS",
    "DIM_FILM_GENRES",
    "DIM_FILM_PEOPLE",
]


def export_snowflake_marts_to_csv(**context) -> None:
    """Pull Pixar Marts tables from Snowflake and save as CSV files to Desktop/Pixar."""
    os.makedirs(EXPORT_DIR, exist_ok=True)

    sf_database = os.environ["SNOWFLAKE_DATABASE"]
    marts_schema = f"{os.environ.get('SNOWFLAKE_ANALYTICS_SCHEMA', 'ANALYTICS')}_MARTS"

    conn = snowflake.connector.connect(
        user=os.environ["SNOWFLAKE_USER"],
        password=os.environ["SNOWFLAKE_PASSWORD"],
        account=os.environ["SNOWFLAKE_ACCOUNT"],
        role=os.environ.get("SNOWFLAKE_ROLE", "ACCOUNTADMIN"),
        warehouse=os.environ["SNOWFLAKE_WAREHOUSE"],
        database=sf_database,
        schema=marts_schema,
    )

    try:
        for table in MARTS_TABLES:
            query = f"SELECT * FROM {sf_database}.{marts_schema}.{table}"
            df = pd.read_sql(query, conn)
            out_path = os.path.join(EXPORT_DIR, f"{table.lower()}.csv")
            df.to_csv(out_path, index=False, encoding="utf-8-sig")
            print(f"Exported {len(df)} rows -> {out_path}")
    finally:
        conn.close()


def push_csv_to_powerbi_web(**context) -> None:
    """Push exported CSV tables to Power BI Service Push Dataset via REST API (requires Azure AD App)."""
    tenant_id = os.environ.get("PBI_TENANT_ID", "").strip()
    client_id = os.environ.get("PBI_CLIENT_ID", "").strip()
    client_secret = os.environ.get("PBI_CLIENT_SECRET", "").strip()
    workspace_id = os.environ.get("PBI_WORKSPACE_ID", "").strip()
    dataset_id = os.environ.get("PBI_DATASET_ID", "").strip()

    if not all([tenant_id, client_id, client_secret, workspace_id, dataset_id]):
        print(
            "Power BI REST API credentials (PBI_TENANT_ID, PBI_CLIENT_ID, PBI_CLIENT_SECRET, "
            "PBI_WORKSPACE_ID, PBI_DATASET_ID) are not set in .env.\n"
            "CSV files are ready in /Users/richardnguyen/Desktop/Pixar for manual upload to https://app.powerbi.com."
        )
        return

    token_url = f"https://login.microsoftonline.com/{tenant_id}/oauth2/v2.0/token"
    token_resp = requests.post(
        token_url,
        data={
            "grant_type": "client_credentials",
            "client_id": client_id,
            "client_secret": client_secret,
            "scope": "https://analysis.windows.net/powerbi/api/.default",
        },
        timeout=30,
    )
    token_resp.raise_for_status()
    access_token = token_resp.json()["access_token"]
    headers = {
        "Authorization": f"Bearer {access_token}",
        "Content-Type": "application/json",
    }

    base_url = f"https://api.powerbi.com/v1.0/myorg/groups/{workspace_id}/datasets/{dataset_id}/tables"

    for table in MARTS_TABLES:
        csv_path = os.path.join(EXPORT_DIR, f"{table.lower()}.csv")
        df = pd.read_csv(csv_path)
        df = df.where(pd.notnull(df), None)
        rows = df.to_dict(orient="records")

        # Clear old rows before pushing fresh snapshot
        del_resp = requests.delete(f"{base_url}/{table}/rows", headers=headers, timeout=30)
        del_resp.raise_for_status()

        # Power BI Push API allows max 10,000 rows per request
        for i in range(0, len(rows), 10_000):
            batch = rows[i : i + 10_000]
            post_resp = requests.post(
                f"{base_url}/{table}/rows",
                headers=headers,
                json={"rows": batch},
                timeout=30,
            )
            post_resp.raise_for_status()

        print(f"Pushed {len(rows)} rows -> Power BI table {table}")


default_args = {
    "owner": "data-engineering",
    "retries": 1,
    "retry_delay": timedelta(minutes=1),
}

with DAG(
    dag_id="snowflake_marts_to_csv_and_pbi",
    description="Export Snowflake Marts to Desktop/Pixar CSV and push to Power BI Web",
    default_args=default_args,
    start_date=datetime(2026, 1, 1),
    schedule="@daily",
    catchup=False,
    tags=["snowflake", "csv", "powerbi", "etl"],
) as dag:

    export_csv = PythonOperator(
        task_id="export_snowflake_marts_to_csv",
        python_callable=export_snowflake_marts_to_csv,
    )

    push_pbi = PythonOperator(
        task_id="push_to_powerbi_web",
        python_callable=push_csv_to_powerbi_web,
    )

    export_csv >> push_pbi
