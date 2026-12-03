#!/usr/bin/env bash
# What CI runs for the dbt warehouse, on synthetic data (runnable locally too):
#   1. build the CI landing files
#   2. load days one at a time, the way Airflow does (with a skipped empty day)
#   3. rerun a day and check it adds 0 rows (idempotency)
#   4. check the Type 2 price history picked up the repricing
#   5. a deliberately broken file must FAIL the build
# Exits non-zero if any step does not behave as expected.
set -euo pipefail
cd "$(dirname "$0")/.."            # dbt_vendor/

PY="${PYTHON:-python}"
DBT="${DBT:-dbt}"
WORK="$(mktemp -d)"
export LANDING_ROOT="$WORK/landing"
export DUCKDB_PATH="$WORK/ci.duckdb"
export DBT_TARGET_PATH="$WORK/target" DBT_LOG_PATH="$WORK/logs"   # never touch a local dev build
trap 'rm -rf "$WORK"' EXIT

count() { "$PY" -c "import duckdb; print(duckdb.connect('$DUCKDB_PATH', read_only=True).sql(\"$1\").fetchall()[0][0])"; }

echo "== 1. CI landing data"
"$PY" ci/make_ci_landing.py --out "$LANDING_ROOT"

echo "== 2. Load day by day (2024-01-04 has no files and is skipped, as in Airflow)"
for day in 2024-01-01 2024-01-02 2024-01-03 2024-01-05; do
  "$DBT" build --profiles-dir . --vars "{run_date: $day}"
done
rows=$(count "select count(*) from marts.fct_sales")
days=$(count "select count(distinct load_date) from marts.fct_sales")
echo "fct_sales: $rows rows over $days days"
[ "$days" = 4 ] || { echo "expected 4 loaded days"; exit 1; }

echo "== 3. Rerun a day: must add 0 rows"
"$DBT" build --profiles-dir . --vars "{run_date: 2024-01-03}" --select fct_sales fct_purchases
again=$(count "select count(*) from marts.fct_sales")
[ "$again" = "$rows" ] || { echo "rerun changed fct_sales from $rows to $again rows"; exit 1; }
echo "rerun OK: still $again rows"

echo "== 4. Type 2 history: 3 brands repriced on 2024-01-03 -> 3 brands with 2 periods"
two=$(count "select count(*) from (select brand_id from marts.dim_product_price_history group by 1 having count(*) = 2)")
[ "$two" = 3 ] || { echo "expected 3 brands with 2 price periods, got $two"; exit 1; }
echo "price history OK"

echo "== 5. Broken file must fail the build"
"$PY" - "$LANDING_ROOT" <<'EOF'
import sys, pandas as pd
path = f"{sys.argv[1]}/sales/load_date=2024-01-05/part-000.parquet"
df = pd.read_parquet(path)
pd.concat([df, df.head(1)]).to_parquet(path, index=False)   # a duplicated row: same product/store/day twice
print("injected a duplicate sales row into 2024-01-05")
EOF
if "$DBT" build --profiles-dir . --vars "{run_date: 2024-01-05}"; then
  echo "build PASSED on a broken file -- tests are not catching it"; exit 1
fi
echo "broken file correctly failed the build"
echo "== CI OK"
