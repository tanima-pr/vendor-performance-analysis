"""Small synthetic landing/ for CI: same columns, partitions and grain as the real data.

GitHub can't hold the real 1.9 GB of CSVs, so CI builds dbt on this instead. It deliberately
includes the awkward cases found in the real data, so the models are tested against them:
  - a vendor number that appears under two names (dim_vendor keeps the most frequent)
  - a store whose city is blank on some rows (dim_store ignores blanks)
  - a product with a missing size on one row (dim_product keeps the most common size)
  - brands that are sold but never purchased (dim_product must combine both sources)
  - a PO that receives the same item twice on one day (purchase line key)
  - a day with no files at all (Airflow skips it; tests must not expect it)
  - a second price list where a few brands change price (Type 2 snapshot)

    python dbt_vendor/ci/make_ci_landing.py --out ci_landing
"""
import argparse
import os
import random
import shutil

import pandas as pd

DAYS = ["2024-01-01", "2024-01-02", "2024-01-03", "2024-01-05"]  # 2024-01-04 has no files
STORES = {1: "HARDERSFIELD", 2: "PEMBROKE", 3: "TYWARDREATH"}
VENDORS = {1128: "BROWN-FORMAN CORP", 2000: "SOUTHERN WINE & SPIRITS NE", 3960: "DIAGEO NORTH AMERICA INC"}


def main(out, seed=7):
    random.seed(seed)
    shutil.rmtree(out, ignore_errors=True)

    brands = []
    for b in range(1, 21):
        vendor = list(VENDORS)[b % 3]
        cost = round(random.uniform(5, 40), 2)
        brands.append(dict(Brand=100 + b, Description=f"CI Product {b}", Size="750mL", Volume=750.0,
                           VendorNumber=vendor, PurchasePrice=cost, Price=round(cost * 1.4, 2)))
    purchased = brands[:15]  # brands 116-120 are sold but never purchased

    def inv(store, brand, blank_city=False):
        return f"{store}_{'' if blank_city else STORES[store]}_{brand}"

    sales, purchases, po = [], [], 9000
    for d, day in enumerate(DAYS):
        for store in STORES:
            for br in random.sample(brands, 8):  # each product at most once per store per day
                qty = random.randint(1, 12)
                vname = "SOUTHERN GLAZERS W&S OF NE" if br["VendorNumber"] == 2000 and d == 3 else VENDORS[br["VendorNumber"]]
                sales.append(dict(
                    InventoryId=inv(store, br["Brand"], blank_city=(store == 2 and d == 1)),
                    Store=store, Brand=br["Brand"], Description=br["Description"],
                    Size=None if (br["Brand"] == 101 and d == 2) else br["Size"],
                    SalesQuantity=qty, SalesDollars=round(br["Price"] * qty, 2), SalesPrice=br["Price"],
                    SalesDate=day, Volume=br["Volume"], Classification=1, ExciseTax=round(0.79 * qty, 2),
                    VendorNo=br["VendorNumber"], VendorName=vname + "  "))
            for br in random.sample(purchased, 4):
                po += 1
                # PO 9001 receives the same item twice on one day, in different quantities (as the real data does)
                for qty in ([6, 12] if po == 9001 else [random.randint(6, 48)]):
                    purchases.append(dict(
                        InventoryId=inv(store, br["Brand"]), Store=store, Brand=br["Brand"],
                        Description=f"  {br['Description']}  ", Size=br["Size"],
                        VendorNumber=br["VendorNumber"], VendorName=VENDORS[br["VendorNumber"]] + "  ",
                        PONumber=po, PODate="2023-12-28", ReceivingDate=day, InvoiceDate=day, PayDate="2024-02-10",
                        PurchasePrice=br["PurchasePrice"], Quantity=qty,
                        Dollars=round(br["PurchasePrice"] * qty, 2), Classification=1))

    for name, rows, date_col in [("sales", sales, "SalesDate"), ("purchases", purchases, "ReceivingDate")]:
        df = pd.DataFrame(rows)
        for day, part in df.groupby(date_col):
            path = os.path.join(out, name, f"load_date={day}")
            os.makedirs(path, exist_ok=True)
            part.to_parquet(os.path.join(path, "part-000.parquet"), index=False)
        print(f"{name}: {len(df)} rows over {df[date_col].nunique()} days")

    prices = pd.DataFrame(brands)[["Brand", "Description", "Price", "Size", "Volume", "PurchasePrice", "VendorNumber"]]
    prices["Classification"] = 1
    prices["VendorName"] = prices["VendorNumber"].map(VENDORS)
    for effective_date, changed in [("2024-01-01", []), ("2024-01-03", [101, 105, 110])]:
        version = prices.copy()
        mask = version["Brand"].isin(changed)
        version.loc[mask, "Price"] = (version.loc[mask, "Price"] * 1.10).round(2)
        version.loc[mask, "PurchasePrice"] = (version.loc[mask, "PurchasePrice"] * 1.10).round(2)
        path = os.path.join(out, "prices", f"effective_date={effective_date}")
        os.makedirs(path, exist_ok=True)
        version.to_parquet(os.path.join(path, "prices.parquet"), index=False)
    print("prices: 2 price lists (3 brands repriced on 2024-01-03)")


if __name__ == "__main__":
    ap = argparse.ArgumentParser()
    ap.add_argument("--out", default="ci_landing")
    main(ap.parse_args().out)
