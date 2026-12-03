# v2: Orchestrated warehouse (Airflow + dbt + S3)

The original pipeline and the Spark layer reload the whole year every run. Version 2 runs it the
way a production pipeline would: raw files land in **S3** one day at a time, **Airflow** schedules
a run per day, and **dbt** loads only that day into a **star schema**, keeps **Type 2** price
history, and fails the run if anything doesn't reconcile to the cent.

```mermaid
flowchart LR
    A[Raw CSVs<br/>15.2M rows] -->|split_daily.py| B[Daily Parquet<br/>load_date=YYYY-MM-DD]
    B -->|land_day| C[(S3<br/>private, encrypted)]
    subgraph Airflow["Airflow DAG: vendor_pipeline (one run per day)"]
        direction LR
        L[land_day] --> K[check_landing<br/>skip if no files,<br/>fail if unreadable]
        K --> D[dbt_build]
    end
    C --> K
    D --> S[stg_ views]
    S --> F[fct_sales<br/>fct_purchases<br/>incremental]
    S --> M[dim_vendor · dim_product<br/>dim_store · dim_date]
    S --> P[snap_product_prices<br/>SCD Type 2]
    F --> T{32 tests incl.<br/>reconciliation<br/>to the cent}
```

## What each part does

| Path | What it does |
|---|---|
| `scripts/split_daily.py` | Splits the raw CSVs into daily Parquet partitions (sales by `SalesDate`, purchases by `ReceivingDate`) to simulate daily file drops |
| `scripts/upload_to_s3.sh` | Syncs the partitions to S3 (only new or changed files) |
| `scripts/check_s3_counts.py` | Reconciles S3 against the local copy: rows, days and dollar totals |
| `scripts/make_price_versions.py` | Lands the real price list plus two **simulated** repricings (seeded, ~3% of brands each) to demonstrate Type 2 history |
| `scripts/check_landing_day.py` | The Airflow check: counts a day's rows in S3; exit 99 = no files (skip), exit 1 = unreadable (fail) |
| `orchestration/dags/vendor_pipeline.py` | The DAG: `land_day → check_landing → dbt_build`, daily, retries with backoff, `max_active_runs=1` |
| `orchestration/run_airflow.sh` | Starts Airflow 3.4 locally (scheduler + UI on :8080) |
| `dbt_vendor/` | dbt project on DuckDB: staging views, 4 dimensions, 2 incremental facts, a snapshot and 32 tests |
| `dbt_vendor/ci/` | Synthetic real-grain data and the CI script (see below) |

## The star schema

| Model | Grain | Notes |
|---|---|---|
| `fct_sales` | one product per store per day | 12,825,363 rows; incremental by `load_date` |
| `fct_purchases` | one purchase-order receipt line | 2,372,474 rows; incremental; adds `lead_time_days` |
| `dim_product` | one row per brand | built from sales **and** purchases: 751 brands are sold but never purchased |
| `dim_vendor` | one row per vendor | two vendor numbers appear under two names; the most frequent is kept |
| `dim_store` | one row per store | city parsed from `InventoryId`; blank cities ignored |
| `dim_date` | one row per day | covers every date the facts reference |
| `dim_product_price_history` | one row per brand per price period | from `snap_product_prices`; `valid_from` / `valid_to`, current row ends 9999-12-31 |

## How a day is loaded

- Airflow passes the run's date: `dbt build --vars '{run_date: 2024-03-15}'`.
- The facts use `delete+insert` on `load_date`, so **re-running a day replaces it: 0 rows added**.
- Without a date, dbt loads everything after the latest loaded day (high-water mark).
- The snapshot only versions a brand when **its** price changes, and dates the new row by when
  the change took effect, not when the snapshot ran.

## Tests (32) and what they caught

- Keys unique and not null; every fact row joins to every dimension.
- **Reconciliation:** for each loaded day, each fact matches the raw files to the row and the cent.
- **Type 2 validity:** one current row per brand; periods never overlap or leave gaps.
- **Completeness (warning):** no skipped days below the latest loaded day.

Three problems these found while building it:

1. **Floating-point drift.** The reconciliation failed now and then. The raw dollars are
   floats; adding 12.8M floats in parallel gave $…952.01, .02 or .03 depending on order. The test
   now converts each value to exact whole cents before adding.
2. **Silent gaps.** Loading 2024-01-01, 07-01 and 10-01 and then running without a date left 182
   days unloaded, while every other test passed. That's why the completeness check exists, and
   why the DAG runs one day at a time, in order.
3. **A stale snapshot input.** `dbt snapshot` on its own reused a view still holding an old date
   and recorded no price changes. The DAG runs `dbt build`, which rebuilds the view first.

## Results

| Check | Result |
|---|---|
| Full year in the warehouse vs raw files | 12,825,363 sales rows, $452,062,952.02; 2,372,474 purchase rows, $321,900,765.53: exact match |
| S3 vs local | same rows, days and totals |
| Rerun a day | 0 rows added |
| Price history | 11,542 brands with 1 price period, 710 with 2, 9 with 3 (simulated changes) |
| Airflow backfill, January 2024 | 31 of 31 days green, about 20 s per day; matches the raw files exactly |
| Day with no files (2024-03-27) | run succeeds, load steps skipped |
| Truncated Parquet file (2024-02-01) | `check_landing` failed on all 3 attempts ("No magic bytes found"); `dbt_build` never ran; after restoring the file and clearing the run, it went green |

## CI (GitHub Actions)

- **dbt-warehouse:** builds a small synthetic dataset with the real data's quirks (a vendor with
  two names, blank cities, a missing size, a day with no files, a repricing), then checks that
  day-by-day loads pass, a rerun adds 0 rows, the price history is right, and that a duplicated
  row **fails** the build.
- **airflow-dag:** the DAG imports cleanly, has its three tasks and runs one day at a time.

## Run it

```bash
# Python 3.11. Warehouse + scripts:
pip install -r requirements-dbt.txt

# 1. Daily partitions (+ simulated price lists) from the raw CSVs
python scripts/split_daily.py --raw-dir /path/to/raw_csvs
python scripts/make_price_versions.py --raw-dir /path/to/raw_csvs

# 2. Optional: put them in S3 (credentials from `aws configure`, never in code)
S3_BUCKET=your-bucket scripts/upload_to_s3.sh
python scripts/check_s3_counts.py --bucket your-bucket

# 3. Build the warehouse (local files; set LANDING_ROOT=s3://your-bucket/landing for S3)
cd dbt_vendor && dbt build --profiles-dir .

# 4. Airflow, in its own virtualenv
python -m venv venv-airflow
venv-airflow/bin/pip install "apache-airflow==3.4.0" \
  --constraint https://raw.githubusercontent.com/apache/airflow/constraints-3.4.0/constraints-3.11.txt
orchestration/run_airflow.sh            # UI on http://localhost:8080
venv-airflow/bin/airflow backfill create --dag-id vendor_pipeline \
  --from-date 2024-01-01 --to-date 2024-01-31 --max-active-runs 1

# 5. The CI checks, locally
bash dbt_vendor/ci/run_ci.sh
```

## Limits, stated plainly

- Airflow runs locally (`airflow standalone`, no login), not on a managed service.
- The warehouse is DuckDB on one machine. The same dbt models would run on Snowflake with a
  profile change; the incremental and snapshot logic is standard dbt.
- Price changes after 2024-01-01 are simulated; the dataset has a single price list.
- The S3 bucket is in `us-east-2` because the AWS free-plan account only allows that region.
