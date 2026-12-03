"""Daily vendor pipeline: land one day of files in S3, check it, then build and test the warehouse.

    land_day  ->  check_landing  ->  dbt_build
                  (skips the run      (loads that day into the facts, updates the
                   if the day has      Type 2 price snapshot, rebuilds dimensions and
                   no files)           runs all tests; a failed reconciliation fails the run)

Each run processes the day given by its logical date ({{ ds }}), so a backfill over a date
range loads history one day at a time. max_active_runs=1 keeps days in order: the
high-water-mark load skips any day that lands after a later one (see
dbt_vendor/tests/assert_no_missing_load_days.sql), and DuckDB allows one writer at a time.
"""
import os
from datetime import datetime, timedelta
from pathlib import Path

from airflow.providers.standard.operators.bash import BashOperator
from airflow.sdk import DAG

PROJECT_DIR = Path(os.environ.get("VENDOR_PROJECT_DIR", Path(__file__).resolve().parents[2]))
PYTHON = PROJECT_DIR / "venv" / "bin" / "python"
AWS_CLI = PROJECT_DIR / "venv" / "bin" / "aws"
DBT = PROJECT_DIR / "venv" / "bin" / "dbt"
BUCKET = os.environ.get("S3_BUCKET", "vendor-pipeline-landing-078548899699")
LANDING_ROOT = f"s3://{BUCKET}/landing"

ENV = {
    "LANDING_ROOT": LANDING_ROOT,
    "AWS_REGION": os.environ.get("AWS_REGION", "us-east-2"),
}

default_args = {
    "owner": "data-eng",
    "retries": 2,
    "retry_delay": timedelta(minutes=1),
    "retry_exponential_backoff": True,
    "execution_timeout": timedelta(minutes=30),
}

with DAG(
    dag_id="vendor_pipeline",
    description="Daily S3 -> dbt (DuckDB) star schema with incremental facts and Type 2 prices",
    schedule="@daily",
    start_date=datetime(2024, 1, 1),
    end_date=datetime(2024, 12, 31),
    catchup=False,          # history is loaded with an explicit backfill
    max_active_runs=1,
    default_args=default_args,
    tags=["vendor", "dbt", "s3"],
) as dag:

    # Simulates the day's file drop: copy that day's partitions (if any) to S3.
    # `aws s3 sync` only copies new or changed files, so a rerun is a no-op.
    land_day = BashOperator(
        task_id="land_day",
        cwd=str(PROJECT_DIR),
        env=ENV,
        append_env=True,
        bash_command=(
            "for t in sales purchases; do "
            "  if [ -d landing/$t/load_date={{ ds }} ]; then "
            f"    {AWS_CLI} s3 sync landing/$t/load_date={{{{ ds }}}} "
            f"      {LANDING_ROOT}/$t/load_date={{{{ ds }}}} --only-show-errors; "
            "    echo \"landed $t {{ ds }}\"; "
            "  fi; "
            "done"
        ),
    )

    check_landing = BashOperator(
        task_id="check_landing",
        cwd=str(PROJECT_DIR),
        env=ENV,
        append_env=True,
        bash_command=f"{PYTHON} scripts/check_landing_day.py --date {{{{ ds }}}}",
        skip_on_exit_code=99,   # no files that day -> skip, don't fail
    )

    dbt_build = BashOperator(
        task_id="dbt_build",
        cwd=str(PROJECT_DIR / "dbt_vendor"),
        env=ENV,
        append_env=True,
        bash_command=f"{DBT} build --profiles-dir . --vars '{{run_date: {{{{ ds }}}}}}'",
    )

    land_day >> check_landing >> dbt_build
