"""Reconcile the daily partitions in S3 against the local landing/ copy.

Compares row counts, distinct days and dollar totals per table, and exits non-zero on any mismatch.
Credentials come from the standard AWS chain (~/.aws/credentials, env vars), never from this repo.
"""
import argparse
import sys

import duckdb

CHECKS = {
    "sales": "SalesDollars",
    "purchases": "Dollars",
}


def summary(con, path, dollar_col):
    return con.sql(f"""
        select count(*), count(distinct load_date), round(sum({dollar_col}), 2)
        from read_parquet('{path}/*/*.parquet', hive_partitioning = true)
    """).fetchall()[0]


def main(bucket, local_dir, region):
    con = duckdb.connect()
    con.sql("install httpfs; load httpfs; install aws; load aws;")
    con.sql(f"create secret s3_creds (type s3, provider credential_chain, region '{region}')")

    ok = True
    for table, dollar_col in CHECKS.items():
        remote = summary(con, f"s3://{bucket}/landing/{table}", dollar_col)
        local = summary(con, f"{local_dir}/{table}", dollar_col)
        match = remote == local
        ok &= match
        print(f"{table:<10} s3={remote}  local={local}  {'OK' if match else 'MISMATCH'}")
    return 0 if ok else 1


if __name__ == "__main__":
    ap = argparse.ArgumentParser()
    ap.add_argument("--bucket", default="vendor-pipeline-landing-078548899699")
    ap.add_argument("--local-dir", default="landing")
    ap.add_argument("--region", default="us-east-2")
    a = ap.parse_args()
    sys.exit(main(a.bucket, a.local_dir, a.region))
