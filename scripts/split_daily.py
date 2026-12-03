"""Split raw sales/purchases CSVs into daily Parquet partitions (simulates daily file drops).

Output layout (Hive-style, so DuckDB/Spark can read `load_date` as a column):
    landing/sales/load_date=2024-01-01/part-000.parquet
    landing/purchases/load_date=2024-01-02/part-000.parquet

Sales are partitioned by SalesDate; purchases by ReceivingDate (the day stock arrives).
"""
import argparse
import os
import shutil

import pandas as pd

SOURCES = {"sales": "SalesDate", "purchases": "ReceivingDate"}


def split(raw_dir, out_dir, chunksize=1_000_000):
    for name, date_col in SOURCES.items():
        target = os.path.join(out_dir, name)
        # Start clean so a rerun never duplicates rows.
        shutil.rmtree(target, ignore_errors=True)
        total = 0
        reader = pd.read_csv(os.path.join(raw_dir, f"{name}.csv"),
                             chunksize=chunksize, low_memory=False)
        for i, chunk in enumerate(reader):
            chunk["load_date"] = pd.to_datetime(chunk[date_col]).dt.strftime("%Y-%m-%d")
            for day, part in chunk.groupby("load_date"):
                path = os.path.join(target, f"load_date={day}")
                os.makedirs(path, exist_ok=True)
                part.drop(columns="load_date").to_parquet(
                    os.path.join(path, f"part-{i:03d}.parquet"), index=False)
            total += len(chunk)
        print(f"{name}: {total:,} rows split")


if __name__ == "__main__":
    ap = argparse.ArgumentParser()
    ap.add_argument("--raw-dir", required=True)
    ap.add_argument("--out-dir", default="landing")
    a = ap.parse_args()
    split(a.raw_dir, a.out_dir)
