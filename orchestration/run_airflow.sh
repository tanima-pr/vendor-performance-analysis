#!/usr/bin/env bash
# Start Airflow locally (scheduler + UI on http://localhost:8080) for the vendor pipeline.
# Local development only: every visitor is treated as admin, so there is no login page.
#
# Usage: orchestration/run_airflow.sh
# Backfill a month (in another terminal, same env vars):
#   venv-airflow/bin/airflow backfill create --dag-id vendor_pipeline \
#       --from-date 2024-01-01 --to-date 2024-01-31 --max-active-runs 1
set -euo pipefail
cd "$(dirname "$0")/.."

export PATH="$PWD/venv-airflow/bin:$PATH"   # standalone launches its components as `airflow ...`
export AIRFLOW_HOME="$PWD/orchestration/airflow_home"
export AIRFLOW__CORE__DAGS_FOLDER="$PWD/orchestration/dags"
export AIRFLOW__CORE__LOAD_EXAMPLES=False
export AIRFLOW__CORE__SIMPLE_AUTH_MANAGER_ALL_ADMINS=True
export AIRFLOW__API__PORT="${AIRFLOW_PORT:-8080}"

exec venv-airflow/bin/airflow standalone
