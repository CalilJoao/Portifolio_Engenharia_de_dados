"""Ponto de entrada das tasks do job no Databricks (serverless).

Uso (definido em resources/combustiveis.job.yml):
    databricks_entry.py --layer bronze|silver|gold --catalog workspace --schema combustiveis --src <path>
"""

from __future__ import annotations

import argparse
import json
import logging
import sys


def main() -> None:
    parser = argparse.ArgumentParser()
    parser.add_argument("--layer", required=True, choices=["bronze", "silver", "gold"])
    parser.add_argument("--catalog", default="workspace")
    parser.add_argument("--schema", default="combustiveis")
    parser.add_argument("--src", required=True, help="Pasta src/ do bundle no workspace")
    parser.add_argument("--full-refresh", default="false")
    args = parser.parse_args()

    sys.path.insert(0, args.src)
    from combustiveis import pipeline
    from combustiveis.config import TABLE_COMMENTS
    from combustiveis.io import UnityCatalog
    from pyspark.sql import SparkSession

    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(name)s - %(message)s")
    spark = SparkSession.builder.getOrCreate()
    catalog = UnityCatalog(spark, args.catalog, args.schema, comments=TABLE_COMMENTS)
    volume_root = f"/Volumes/{args.catalog}/{args.schema}"

    if args.layer == "bronze":
        result = pipeline.run_bronze_autoloader(
            spark, catalog, landing=f"{volume_root}/landing", checkpoints=f"{volume_root}/checkpoints"
        )
    elif args.layer == "silver":
        result = pipeline.run_silver(spark, catalog, full_refresh=args.full_refresh.lower() == "true")
        # Passa as métricas para a task gold via task values (aparecem na UI do job).
        try:
            from databricks.sdk.runtime import dbutils

            dbutils.jobs.taskValues.set(key="dq_metrics", value=json.dumps(result))
        except Exception:  # noqa: BLE001 - fora de um job, ignora
            pass
    else:
        counts = pipeline.run_gold(spark, catalog)
        metrics = {}
        try:
            from databricks.sdk.runtime import dbutils

            metrics = json.loads(
                dbutils.jobs.taskValues.get(taskKey="silver", key="dq_metrics", default="{}")
            )
        except Exception:  # noqa: BLE001
            pass
        result = pipeline.record_quality(spark, catalog, metrics, counts)

    print(json.dumps(result, ensure_ascii=False, default=str, indent=2))


if __name__ == "__main__":
    main()
