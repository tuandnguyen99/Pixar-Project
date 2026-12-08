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
EXCEL_SHEETS = ["dim_date"] + [t.lower() for t in MARTS_TABLES]
PERSON_NAME_FIXES = {
    "del Carmen": "Ronnie del Carmen",
    "Mychael": "Mychael Danna",
}
VALID_NOMINATION_STATUSES = {"Nominated", "Won", "Won Special Achievement"}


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


def clean_exported_marts(**context) -> None:
    """Clean & standardize exported CSVs and generate dim_date.csv before Excel/PBI."""
    films_path = os.path.join(EXPORT_DIR, "dim_films.csv")
    perf_path = os.path.join(EXPORT_DIR, "fct_film_performance.csv")
    awards_path = os.path.join(EXPORT_DIR, "fct_academy_awards.csv")
    genres_path = os.path.join(EXPORT_DIR, "dim_film_genres.csv")
    people_path = os.path.join(EXPORT_DIR, "dim_film_people.csv")

    # 1. Clean dim_films & build dim_date
    df_films = pd.read_csv(films_path, encoding="utf-8-sig")
    df_films.columns = [c.strip() for c in df_films.columns]
    df_films["FILM_KEY"] = df_films["FILM_KEY"].astype(str).str.strip()
    df_films["FILM_TITLE"] = df_films["FILM_TITLE"].astype(str).str.strip()
    df_films["FILM_RATING"] = df_films["FILM_RATING"].astype(str).str.strip()
    df_films["RELEASE_DATE"] = pd.to_datetime(df_films["RELEASE_DATE"]).dt.strftime("%Y-%m-%d")
    df_films["RELEASE_YEAR"] = pd.to_numeric(df_films["RELEASE_YEAR"]).astype("Int64")
    df_films["RUN_TIME_MINUTES"] = pd.to_numeric(df_films["RUN_TIME_MINUTES"]).astype("Int64")
    df_films["DECADE"] = (df_films["RELEASE_YEAR"] // 10 * 10).astype(str) + "s"
    df_films["RELEASE_ERA"] = df_films["RELEASE_YEAR"].apply(
        lambda y: "Pre-COVID" if y < 2020 else ("COVID-Disney+" if y <= 2022 else "Post-COVID")
    )
    df_films = df_films.drop_duplicates(subset=["FILM_KEY"])
    df_films.to_csv(films_path, index=False, encoding="utf-8-sig")

    dates = pd.date_range(
        start=pd.to_datetime(df_films["RELEASE_DATE"]).min(),
        end=pd.to_datetime(df_films["RELEASE_DATE"]).max(),
        freq="D",
    )
    df_date = pd.DataFrame({
        "DATE_KEY": dates.strftime("%Y%m%d").astype(int),
        "DATE": dates.strftime("%Y-%m-%d"),
        "YEAR": dates.year,
        "QUARTER": "Q" + dates.quarter.astype(str),
        "MONTH_NO": dates.month,
        "MONTH_NAME": dates.strftime("%b"),
    })
    df_date.to_csv(os.path.join(EXPORT_DIR, "dim_date.csv"), index=False, encoding="utf-8-sig")

    # 2. Clean fct_film_performance
    df_perf = pd.read_csv(perf_path, encoding="utf-8-sig")
    df_perf.columns = [c.strip() for c in df_perf.columns]
    df_perf = df_perf.drop(columns=[c for c in ("FILM_TITLE", "RELEASE_DATE", "RELEASE_YEAR") if c in df_perf.columns])
    df_perf["FILM_KEY"] = df_perf["FILM_KEY"].astype(str).str.strip()
    df_perf["HAS_BUDGET_FLAG"] = pd.to_numeric(df_perf["BUDGET"], errors="coerce").notna()
    df_perf = df_perf.drop_duplicates(subset=["FILM_KEY"])
    df_perf.to_csv(perf_path, index=False, encoding="utf-8-sig")

    # 3. Clean fct_academy_awards
    df_awards = pd.read_csv(awards_path, encoding="utf-8-sig")
    df_awards.columns = [c.strip() for c in df_awards.columns]
    df_awards = df_awards.drop(columns=[c for c in ("FILM_TITLE",) if c in df_awards.columns])
    df_awards["FILM_KEY"] = df_awards["FILM_KEY"].astype(str).str.strip()
    df_awards["AWARD_STATUS"] = df_awards["AWARD_STATUS"].astype(str).str.strip()
    df_awards["IS_WINNER"] = df_awards["IS_WINNER"].astype(str).str.strip().str.lower().isin({"true", "1", "yes"})
    df_awards["IS_VALID_NOMINATION"] = df_awards["AWARD_STATUS"].isin(VALID_NOMINATION_STATUSES)
    df_awards.to_csv(awards_path, index=False, encoding="utf-8-sig")

    # 4. Clean dim_film_genres
    df_genres = pd.read_csv(genres_path, encoding="utf-8-sig")
    df_genres.columns = [c.strip() for c in df_genres.columns]
    df_genres = df_genres.drop(columns=[c for c in ("FILM_TITLE",) if c in df_genres.columns])
    df_genres["FILM_KEY"] = df_genres["FILM_KEY"].astype(str).str.strip()
    df_genres["GENRE_CATEGORY"] = df_genres["GENRE_CATEGORY"].astype(str).str.strip()
    df_genres["GENRE_VALUE"] = df_genres["GENRE_VALUE"].astype(str).str.strip()
    df_genres = df_genres.drop_duplicates(subset=["FILM_KEY", "GENRE_CATEGORY", "GENRE_VALUE"])
    df_genres.to_csv(genres_path, index=False, encoding="utf-8-sig")

    # 5. Clean dim_film_people (fix truncated names & remove Brave/Luca duplicates)
    df_people = pd.read_csv(people_path, encoding="utf-8-sig")
    df_people.columns = [c.strip() for c in df_people.columns]
    df_people = df_people.drop(columns=[c for c in ("FILM_TITLE",) if c in df_people.columns])
    df_people["FILM_KEY"] = df_people["FILM_KEY"].astype(str).str.strip()
    df_people["ROLE_TYPE"] = df_people["ROLE_TYPE"].astype(str).str.strip()
    df_people["PERSON_NAME"] = df_people["PERSON_NAME"].astype(str).str.strip().replace(PERSON_NAME_FIXES)
    df_people = df_people.drop_duplicates(subset=["FILM_KEY", "ROLE_TYPE", "PERSON_NAME"])
    df_people.to_csv(people_path, index=False, encoding="utf-8-sig")

    print(
        f"Cleaned marts: films={len(df_films)}, date={len(df_date)}, perf={len(df_perf)}, "
        f"awards={len(df_awards)}, genres={len(df_genres)}, people={len(df_people)}"
    )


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

    for sheet_name in EXCEL_SHEETS:
        csv_path = os.path.join(EXPORT_DIR, f"{sheet_name}.csv")
        if not os.path.exists(csv_path):
            continue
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

    clean_marts = PythonOperator(
        task_id="clean_exported_marts",
        python_callable=clean_exported_marts,
    )

    build_excel = PythonOperator(
        task_id="build_star_schema_excel",
        python_callable=build_star_schema_excel,
    )

    push_pbi = PythonOperator(
        task_id="push_to_powerbi_web",
        python_callable=push_csv_to_powerbi_web,
    )

    export_csv >> clean_marts >> build_excel >> push_pbi
