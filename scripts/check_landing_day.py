"""Check that one day's partitions have landed before the pipeline transforms them.

Exit codes (the Airflow task maps them):
    0   files found for the day; row counts printed
    99  no files for the day at all -> Airflow marks the task SKIPPED (2024 has 4 such days)
    1   something is wrong (e.g. a file is unreadable) -> the task fails and retries
"""
import argparse
import os
import sys

import duckdb

TABLES = ["sales", "purchases"]


def count_rows(con, root, table, day):
    """(files, rows) in one table's partition for one day. Raises duckdb.Error if a file is unreadable.

    Shared with the Lambda version of this check (aws/handler.py).
    """
    pattern = f"{root}/{table}/load_date={day}/*.parquet"
    files = con.sql(f"select file from glob('{pattern}')").fetchall()
    if not files:
        return 0, 0
    rows = con.sql(f"select count(*) from read_parquet('{pattern}')").fetchall()[0][0]
    return len(files), rows


def main(day, root, region):
    con = duckdb.connect()
    if root.startswith("s3://"):
        con.sql("install httpfs; load httpfs; install aws; load aws;")
        con.sql(f"create secret s3_creds (type s3, provider credential_chain, region '{region}')")

    found = {}
    for table in TABLES:
        files, rows = count_rows(con, root, table, day)
        found[table] = rows
        if files:
            print(f"{table:<10} {day}: {files} file(s), {rows:,} rows")

    if not any(found.values()):
        print(f"No files for {day} in {root}; nothing to load.")
        return 99
    for table, rows in found.items():
        if rows == 0:
            print(f"Note: no {table} for {day} (some days have none).")
    return 0


if __name__ == "__main__":
    ap = argparse.ArgumentParser()
    ap.add_argument("--date", required=True)
    ap.add_argument("--root", default=os.environ.get("LANDING_ROOT", "landing"))
    ap.add_argument("--region", default=os.environ.get("AWS_REGION", "us-east-2"))
    a = ap.parse_args()
    sys.exit(main(a.date, a.root, a.region))
