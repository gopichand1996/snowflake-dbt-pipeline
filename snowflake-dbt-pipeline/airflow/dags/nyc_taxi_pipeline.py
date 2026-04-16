"""
NYC Taxi Data Pipeline DAG
Orchestrates: ingestion → dbt staging → dbt intermediate → dbt marts
Schedule: Monthly, on the 5th of each month (data is available with lag)
"""

from datetime import datetime, timedelta
from airflow import DAG
from airflow.operators.python import PythonOperator
from airflow.operators.bash import BashOperator
from airflow.providers.snowflake.operators.snowflake import SnowflakeOperator
from airflow.utils.dates import days_ago
import sys
import os

sys.path.insert(0, os.path.join(os.path.dirname(__file__), "../../scripts"))
from ingest_nyc_taxi import run_ingestion

# ── Default Args ─────────────────────────────────────────────────────────────
default_args = {
    "owner": "data-engineering",
    "depends_on_past": False,
    "retries": 2,
    "retry_delay": timedelta(minutes=5),
    "email_on_failure": True,
    "email_on_retry": False,
    "email": ["data-alerts@yourcompany.com"],
}

DBT_PROJECT_DIR = os.getenv("DBT_PROJECT_DIR", "/opt/airflow/dbt")
DBT_PROFILES_DIR = os.getenv("DBT_PROFILES_DIR", "/opt/airflow/dbt")


# ── Helper ────────────────────────────────────────────────────────────────────
def ingest_task(**context):
    """Pull execution date and ingest the prior month's data."""
    execution_date = context["execution_date"]
    # Ingest the previous month (data released ~1 month later)
    if execution_date.month == 1:
        year, month = execution_date.year - 1, 12
    else:
        year, month = execution_date.year, execution_date.month - 1

    run_ingestion(year=year, month=month)


# ── DAG Definition ────────────────────────────────────────────────────────────
with DAG(
    dag_id="nyc_taxi_pipeline",
    default_args=default_args,
    description="End-to-end NYC Taxi ETL: ingest → dbt → Snowflake marts",
    schedule_interval="0 6 5 * *",   # 06:00 UTC on the 5th of each month
    start_date=datetime(2024, 1, 1),
    catchup=False,
    max_active_runs=1,
    tags=["nyc_taxi", "dbt", "snowflake", "etl"],
) as dag:

    # ── Task 1: Ingest raw data ───────────────────────────────────────────────
    ingest_raw = PythonOperator(
        task_id="ingest_raw_nyc_taxi",
        python_callable=ingest_task,
        provide_context=True,
        doc_md="Downloads NYC TLC Parquet file and loads into Snowflake RAW schema.",
    )

    # ── Task 2: dbt deps ──────────────────────────────────────────────────────
    dbt_deps = BashOperator(
        task_id="dbt_deps",
        bash_command=f"cd {DBT_PROJECT_DIR} && dbt deps --profiles-dir {DBT_PROFILES_DIR}",
    )

    # ── Task 3: dbt staging ───────────────────────────────────────────────────
    dbt_staging = BashOperator(
        task_id="dbt_run_staging",
        bash_command=(
            f"cd {DBT_PROJECT_DIR} && "
            f"dbt run --select staging --profiles-dir {DBT_PROFILES_DIR} --target prod"
        ),
    )

    # ── Task 4: dbt staging tests ─────────────────────────────────────────────
    dbt_test_staging = BashOperator(
        task_id="dbt_test_staging",
        bash_command=(
            f"cd {DBT_PROJECT_DIR} && "
            f"dbt test --select staging --profiles-dir {DBT_PROFILES_DIR} --target prod"
        ),
    )

    # ── Task 5: dbt intermediate ──────────────────────────────────────────────
    dbt_intermediate = BashOperator(
        task_id="dbt_run_intermediate",
        bash_command=(
            f"cd {DBT_PROJECT_DIR} && "
            f"dbt run --select intermediate --profiles-dir {DBT_PROFILES_DIR} --target prod"
        ),
    )

    # ── Task 6: dbt marts ─────────────────────────────────────────────────────
    dbt_marts = BashOperator(
        task_id="dbt_run_marts",
        bash_command=(
            f"cd {DBT_PROJECT_DIR} && "
            f"dbt run --select marts --profiles-dir {DBT_PROFILES_DIR} --target prod"
        ),
    )

    # ── Task 7: dbt full test ─────────────────────────────────────────────────
    dbt_test_all = BashOperator(
        task_id="dbt_test_all",
        bash_command=(
            f"cd {DBT_PROJECT_DIR} && "
            f"dbt test --profiles-dir {DBT_PROFILES_DIR} --target prod"
        ),
    )

    # ── Task 8: Generate dbt docs ─────────────────────────────────────────────
    dbt_docs = BashOperator(
        task_id="dbt_generate_docs",
        bash_command=(
            f"cd {DBT_PROJECT_DIR} && "
            f"dbt docs generate --profiles-dir {DBT_PROFILES_DIR} --target prod"
        ),
    )

    # ── Task 9: Row count audit ───────────────────────────────────────────────
    row_count_audit = SnowflakeOperator(
        task_id="row_count_audit",
        sql="""
            SELECT
                'mart_trips_daily_summary' AS table_name,
                COUNT(*) AS row_count,
                CURRENT_TIMESTAMP() AS audited_at
            FROM ANALYTICS.MARTS.MART_TRIPS_DAILY_SUMMARY
            UNION ALL
            SELECT
                'mart_trips_by_zone',
                COUNT(*),
                CURRENT_TIMESTAMP()
            FROM ANALYTICS.MARTS.MART_TRIPS_BY_ZONE;
        """,
        snowflake_conn_id="snowflake_default",
    )

    # ── Dependencies ──────────────────────────────────────────────────────────
    (
        ingest_raw
        >> dbt_deps
        >> dbt_staging
        >> dbt_test_staging
        >> dbt_intermediate
        >> dbt_marts
        >> dbt_test_all
        >> dbt_docs
        >> row_count_audit
    )
