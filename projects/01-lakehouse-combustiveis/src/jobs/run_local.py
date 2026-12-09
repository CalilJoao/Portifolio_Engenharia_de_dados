"""Executa o medalhão completo num Spark local (CI e desenvolvimento).

    python src/jobs/run_local.py --landing .data/landing --out .data/lakehouse

Usa exatamente as mesmas funções do job Databricks; só o armazenamento muda (Parquet).
"""

from __future__ import annotations

import argparse
import json
import logging
import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

from combustiveis import pipeline  # noqa: E402
from combustiveis.io import LocalCatalog  # noqa: E402
from pyspark.sql import SparkSession  # noqa: E402


def local_spark(app: str = "combustiveis-local") -> SparkSession:
    return (
        SparkSession.builder.appName(app)
        .master("local[*]")
        .config("spark.sql.session.timeZone", "America/Sao_Paulo")
        .config("spark.sql.shuffle.partitions", "8")
        .config("spark.driver.memory", "4g")
        .config("spark.ui.enabled", "false")
        .getOrCreate()
    )


def main() -> None:
    parser = argparse.ArgumentParser()
    parser.add_argument("--landing", required=True)
    parser.add_argument("--out", required=True)
    args = parser.parse_args()

    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")
    spark = local_spark()
    spark.sparkContext.setLogLevel("WARN")
    catalog = LocalCatalog(spark, args.out)
    landing = str(Path(args.landing).resolve())

    bronze_counts = pipeline.run_bronze_batch(spark, catalog, landing)
    metrics = pipeline.run_silver(spark, catalog, full_refresh=True)
    counts = pipeline.run_gold(spark, catalog)
    quality = pipeline.record_quality(spark, catalog, metrics, {**bronze_counts, **counts})
    print(json.dumps(quality, ensure_ascii=False, indent=2))
    spark.stop()


if __name__ == "__main__":
    main()
