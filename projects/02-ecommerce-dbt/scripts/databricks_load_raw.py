"""Task load_raw do job Databricks: CSVs do Volume -> tabelas Delta em <catalog>.olist_raw."""

from __future__ import annotations

import argparse

from pyspark.sql import SparkSession
from pyspark.sql import functions as F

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


def main() -> None:
    parser = argparse.ArgumentParser()
    parser.add_argument("--catalog", required=True)
    parser.add_argument("--schema", required=True)
    parser.add_argument("--volume", required=True)
    args = parser.parse_args()

    spark = SparkSession.builder.getOrCreate()
    for table, filename in TABLES.items():
        df = (
            spark.read.option("header", "true")
            .option("inferSchema", "true")
            .option("multiLine", "true")  # comentários de review com quebra de linha
            .option("quote", '"')
            .option("escape", '"')
            .csv(f"{args.volume}/{filename}")
        )
        # remove BOM do primeiro cabeçalho (product_category_name_translation.csv tem)
        df = df.toDF(*[c.replace("﻿", "").strip() for c in df.columns])
        df = df.withColumn("_loaded_at", F.current_timestamp())
        target = f"`{args.catalog}`.`{args.schema}`.`{table}`"
        df.write.mode("overwrite").option("overwriteSchema", "true").saveAsTable(target)
        print(f"{target}: {spark.table(target).count():,} linhas")


if __name__ == "__main__":
    main()
