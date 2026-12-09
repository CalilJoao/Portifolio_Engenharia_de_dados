"""Carrega os CSVs da Olist no schema olist_raw do DuckDB (equivalente local da task load_raw).

python scripts/load_raw.py --csv-dir .data/olist --db projects/02-ecommerce-dbt/olist.duckdb
"""

from __future__ import annotations

import argparse
from pathlib import Path

import duckdb

TABLES = {
    "customers": "olist_customers_dataset.csv",
    "orders": "olist_orders_dataset.csv",
    "order_items": "olist_order_items_dataset.csv",
    "order_payments": "olist_order_payments_dataset.csv",
    "order_reviews": "olist_order_reviews_dataset.csv",
    "products": "olist_products_dataset.csv",
    "sellers": "olist_sellers_dataset.csv",
    "category_translation": "product_category_name_translation.csv",
}


def load(csv_dir: Path, db_path: Path) -> dict[str, int]:
    con = duckdb.connect(str(db_path))
    con.execute("create schema if not exists olist_raw")
    counts = {}
    for table, filename in TABLES.items():
        path = (csv_dir / filename).as_posix()
        con.execute(
            f"""
            create or replace table olist_raw.{table} as
            select *, current_timestamp as _loaded_at
            from read_csv('{path}', header = true, auto_detect = true, quote = '"', escape = '"',
                          sample_size = -1, all_varchar = false)
            """
        )
        counts[table] = con.execute(f"select count(*) from olist_raw.{table}").fetchone()[0]
    con.close()
    return counts


def main() -> None:
    parser = argparse.ArgumentParser()
    parser.add_argument("--csv-dir", type=Path, required=True)
    parser.add_argument("--db", type=Path, required=True)
    args = parser.parse_args()
    for table, n in load(args.csv_dir, args.db).items():
        print(f"olist_raw.{table}: {n:,} linhas")


if __name__ == "__main__":
    main()
