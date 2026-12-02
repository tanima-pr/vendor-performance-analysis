"""Write dated versions of the product price list (SIMULATED price changes, to demonstrate SCD Type 2).

The source dataset has a single purchase_prices.csv with no history. This script lands it as the
2024-01-01 price list, then writes later price lists in which a seeded random ~3% of brands change
price, the way a supplier would send an updated list:

    landing/prices/effective_date=2024-01-01/prices.parquet   (original file, unchanged)
    landing/prices/effective_date=2024-07-01/prices.parquet   (~3% of brands repriced)
    landing/prices/effective_date=2024-10-01/prices.parquet   (another ~3% repriced)

Seeded, so every run writes the same files.
"""
import argparse
import os
import shutil

import numpy as np
import pandas as pd

VERSIONS = ["2024-01-01", "2024-07-01", "2024-10-01"]
CHANGE_SHARE = 0.03          # share of brands repriced in each new version
CHANGE_RANGE = (-0.10, 0.15)  # price move per changed brand: -10% to +15%


def main(raw_dir, out_dir, seed=42):
    prices = pd.read_csv(os.path.join(raw_dir, "purchase_prices.csv"))
    prices["VendorName"] = prices["VendorName"].str.strip()
    rng = np.random.default_rng(seed)

    target = os.path.join(out_dir, "prices")
    shutil.rmtree(target, ignore_errors=True)

    current = prices.copy()
    for i, effective_date in enumerate(VERSIONS):
        if i > 0:
            changed = rng.random(len(current)) < CHANGE_SHARE
            move = 1 + rng.uniform(*CHANGE_RANGE, size=len(current))
            current = current.copy()
            current.loc[changed, "Price"] = (current.loc[changed, "Price"] * move[changed]).round(2)
            current.loc[changed, "PurchasePrice"] = (current.loc[changed, "PurchasePrice"] * move[changed]).round(2)
            print(f"{effective_date}: {changed.sum():,} of {len(current):,} brands repriced")
        else:
            print(f"{effective_date}: {len(current):,} brands (original price list)")

        path = os.path.join(target, f"effective_date={effective_date}")
        os.makedirs(path, exist_ok=True)
        current.to_parquet(os.path.join(path, "prices.parquet"), index=False)


if __name__ == "__main__":
    ap = argparse.ArgumentParser()
    ap.add_argument("--raw-dir", required=True)
    ap.add_argument("--out-dir", default="landing")
    ap.add_argument("--seed", type=int, default=42)
    a = ap.parse_args()
    main(a.raw_dir, a.out_dir, a.seed)
