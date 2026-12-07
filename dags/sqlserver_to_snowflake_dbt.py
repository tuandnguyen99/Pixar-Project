import os
from datetime import datetime, timedelta, timezone

import pandas as pd
import pyodbc
import snowflake.connector
from airflow import DAG
from airflow.operators.bash import BashOperator
from airflow.operators.python import PythonOperator
from snowflake.connector.pandas_tools import write_pandas


def extract_sqlserver_to_snowflake(source_table: str, **context) -> None:
    """Extract raw data from a SQL Server table in chunks and load into Snowflake RAW schema."""
    mssql_conn_str = (
        "DRIVER={ODBC Driver 18 for SQL Server};"
        f"SERVER={os.environ['MSSQL_HOST']},{os.environ.get('MSSQL_PORT', '1433')};"
        f"DATABASE={os.environ['MSSQL_DB']};"
        f"UID={os.environ['MSSQL_USER']};"
        f"PWD={os.environ['MSSQL_PASSWORD']};"
        "TrustServerCertificate=yes;"
    )

    sf_database = os.environ["SNOWFLAKE_DATABASE"]
    sf_raw_schema = os.environ.get("SNOWFLAKE_RAW_SCHEMA", "RAW")
    target_table = source_table.split(".")[-1].strip().upper()

    sf_conn = snowflake.connector.connect(
        user=os.environ["SNOWFLAKE_USER"],
        password=os.environ["SNOWFLAKE_PASSWORD"],
        account=os.environ["SNOWFLAKE_ACCOUNT"],
        role=os.environ.get("SNOWFLAKE_ROLE", "ACCOUNTADMIN"),
        warehouse=os.environ["SNOWFLAKE_WAREHOUSE"],
        database=sf_database,
    )

    try:
        with sf_conn.cursor() as cur:
            cur.execute(f"CREATE DATABASE IF NOT EXISTS {sf_database}")
            cur.execute(f"CREATE SCHEMA IF NOT EXISTS {sf_database}.{sf_raw_schema}")
            cur.execute(f"USE SCHEMA {sf_database}.{sf_raw_schema}")

        loaded_at = datetime.now(timezone.utc).isoformat()
        total_rows = 0

        with pyodbc.connect(mssql_conn_str) as mssql_conn:
            query = f"SELECT * FROM {source_table}"
            for chunk_idx, df in enumerate(pd.read_sql(query, mssql_conn, chunksize=50_000)):
                if df.empty:
                    continue

                df.columns = [str(col).strip().upper() for col in df.columns]
                df["_LOADED_AT"] = loaded_at

                success, nchunks, nrows, _ = write_pandas(
                    conn=sf_conn,
                    df=df,
                    table_name=target_table,
                    database=sf_database,
                    schema=sf_raw_schema,
                    auto_create_table=True,
                    overwrite=(chunk_idx == 0),
                )
                if not success:
                    raise RuntimeError(f"write_pandas failed at chunk {chunk_idx} for {source_table}")

                total_rows += nrows
                print(
                    f"[{source_table}] Chunk {chunk_idx}: loaded {nrows} rows "
                    f"({nchunks} chunks) into {sf_database}.{sf_raw_schema}.{target_table}"
                )

        print(
            f"Finished loading {total_rows} total rows from {source_table} "
            f"-> {sf_database}.{sf_raw_schema}.{target_table}"
        )
    finally:
        sf_conn.close()


default_args = {
    "owner": "data-engineering",
    "retries": 2,
    "retry_delay": timedelta(minutes=2),
}

with DAG(
    dag_id="sqlserver_to_snowflake_dbt",
    description="Extract raw tables from SQL Server -> Snowflake RAW -> dbt Star Schema",
    default_args=default_args,
    start_date=datetime(2026, 1, 1),
    schedule="@daily",
    catchup=False,
    tags=["sqlserver", "snowflake", "dbt", "elt"],
) as dag:

    raw_tables_env = os.environ.get("MSSQL_SOURCE_TABLES") or os.environ.get("MSSQL_SOURCE_TABLE", "")
    raw_tables = [t.strip() for t in raw_tables_env.split(",") if t.strip()]

    extract_tasks = [
        PythonOperator(
            task_id=f"extract_{table.split('.')[-1].strip().lower()}",
            python_callable=extract_sqlserver_to_snowflake,
            op_kwargs={"source_table": table},
        )
        for table in raw_tables
    ]

    dbt_build = BashOperator(
        task_id="dbt_build_marts",
        bash_command="cd /opt/airflow/dbt_project && dbt build --profiles-dir .",
    )

    extract_tasks >> dbt_build