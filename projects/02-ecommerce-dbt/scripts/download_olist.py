"""Baixa os CSVs do Brazilian E-Commerce Public Dataset by Olist.

Fonte primária: Kaggle (olistbr/brazilian-ecommerce, CC BY-NC-SA 4.0). Para rodar sem
credenciais no CI usamos um espelho público no GitHub; a integridade é conferida pela
contagem de linhas esperada.
"""

from __future__ import annotations

import argparse
import logging
from pathlib import Path

import requests

MIRROR = "https://raw.githubusercontent.com/spdrio/Brazilian-E-Commerce-Public-Dataset-by-Olist/master/files"
FILES = {
    "olist_customers_dataset.csv": 99_441,
    "olist_order_items_dataset.csv": 112_650,
    "olist_order_payments_dataset.csv": 103_886,
    "olist_order_reviews_dataset.csv": None,  # comentários multilinha: contagem de linhas físicas não vale
    "olist_orders_dataset.csv": 99_441,
    "olist_products_dataset.csv": 32_951,
    "olist_sellers_dataset.csv": 3_095,
    "product_category_name_translation.csv": 71,
}


def main() -> None:
    parser = argparse.ArgumentParser()
    parser.add_argument("--dest", type=Path, required=True)
    args = parser.parse_args()
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")
    args.dest.mkdir(parents=True, exist_ok=True)
    for name, expected_rows in FILES.items():
        target = args.dest / name
        if not target.exists():
            resp = requests.get(f"{MIRROR}/{name}", timeout=300)
            resp.raise_for_status()
            target.write_bytes(resp.content)
        lines = target.read_bytes().count(b"\n")
        if expected_rows and abs(lines - expected_rows) > 1:
            raise SystemExit(f"{name}: esperado ~{expected_rows} linhas, veio {lines}")
        logging.info("%s ok (%s linhas)", name, lines)


if __name__ == "__main__":
    main()
