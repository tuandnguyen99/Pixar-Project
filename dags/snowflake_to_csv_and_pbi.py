import csv
import os
from datetime import datetime, timedelta

import openpyxl
import pandas as pd
import requests
import snowflake.connector
from airflow import DAG
from airflow.operators.python import PythonOperator
from openpyxl.utils import get_column_letter
from openpyxl.worksheet.table import Table, TableStyleInfo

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


def _parse_cell_value(val: str):
    """Convert CSV string values into numeric/boolean types for clean Excel & Power BI import."""
    if val == "":
        return None
    if val.lower() in ("true", "false"):
        return val.lower() == "true"
    try:
        return float(val) if "." in val else int(val)
    except ValueError:
        return val


def build_star_schema_excel(**context) -> None:
    """Combine the 5 exported CSV files into a Power BI-ready Star Schema Excel workbook."""
    wb = openpyxl.Workbook()
    wb.remove(wb.active)

    for table in MARTS_TABLES:
        sheet_name = table.lower()
        csv_path = os.path.join(EXPORT_DIR, f"{sheet_name}.csv")
        ws = wb.create_sheet(title=sheet_name)

        with open(csv_path, encoding="utf-8-sig") as f:
            rows = list(csv.reader(f))

        for r_idx, row in enumerate(rows, start=1):
            ws.append(row if r_idx == 1 else [_parse_cell_value(v) for v in row])

        max_row = len(rows)
        max_col = len(rows[0])
        if max_row >= 1 and max_col >= 1:
            ref = f"A1:{get_column_letter(max_col)}{max_row}"
            excel_table = Table(displayName=sheet_name, ref=ref)
            excel_table.tableStyleInfo = TableStyleInfo(
                name="TableStyleMedium9", showRowStripes=True
            )
            ws.add_table(excel_table)

        for col_idx in range(1, max_col + 1):
            col_letter = get_column_letter(col_idx)
            max_len = max(
                (len(str(ws.cell(row=r, column=col_idx).value or "")) for r in range(1, min(max_row + 1, 50))),
                default=10,
            )
            ws.column_dimensions[col_letter].width = min(max(max_len + 4, 12), 45)

    out_xlsx = os.path.join(EXPORT_DIR, "Pixar_Marts_Demo.xlsx")
    wb.save(out_xlsx)
    print(f"Built Star Schema Excel workbook -> {out_xlsx}")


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
            "Pixar_Marts_Demo.xlsx and CSV files are ready in /Users/richardnguyen/Desktop/Pixar "
            "for upload to https://app.powerbi.com."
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

        del_resp = requests.delete(f"{base_url}/{table}/rows", headers=headers, timeout=30)
        del_resp.raise_for_status()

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
    description="Export Snowflake Marts to Desktop/Pixar CSV + Star Schema Excel and push to Power BI Web",
    default_args=default_args,
    start_date=datetime(2026, 1, 1),
    schedule="@daily",
    catchup=False,
    tags=["snowflake", "csv", "excel", "powerbi", "etl"],
) as dag:

    export_csv = PythonOperator(
        task_id="export_snowflake_marts_to_csv",
        python_callable=export_snowflake_marts_to_csv,
    )

    build_excel = PythonOperator(
        task_id="build_star_schema_excel",
        python_callable=build_star_schema_excel,
    )

    push_pbi = PythonOperator(
        task_id="push_to_powerbi_web",
        python_callable=push_csv_to_powerbi_web,
    )

    export_csv >> build_excel >> push_pbi
