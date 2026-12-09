"""Orquestração das camadas. Usado pelo job Databricks e pela execução local do CI."""

from __future__ import annotations

import json
import logging
from datetime import UTC, datetime

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F

from combustiveis import bronze, gold, silver
from combustiveis.io import Catalog
from combustiveis.quality import summarize

log = logging.getLogger("combustiveis")


# --------------------------------------------------------------------------- bronze
def run_bronze_batch(spark: SparkSession, catalog: Catalog, landing: str) -> dict[str, int]:
    """Bronze em modo batch (local/CI): relê o landing inteiro e sobrescreve."""
    precos = bronze.read_anp_batch(spark, f"{landing}/anp/precos/")
    catalog.overwrite("bronze_anp_precos", precos)
    catalog.overwrite("bronze_bcb_series", bronze.read_json_snapshot(spark, f"{landing}/bcb/"))
    catalog.overwrite("bronze_ibge_municipios", bronze.read_json_snapshot(spark, f"{landing}/ibge/"))
    return {"bronze_anp_precos": catalog.read("bronze_anp_precos").count()}


def run_bronze_autoloader(spark: SparkSession, catalog, landing: str, checkpoints: str) -> dict[str, int]:
    """Bronze incremental (Databricks): Auto Loader + trigger availableNow.

    Cada execução processa apenas arquivos que chegaram desde a anterior e encerra,
    o que dá semântica de streaming exactly-once com custo de job batch.
    """
    stream = bronze.read_anp_stream(spark, f"{landing}/anp/precos/", f"{checkpoints}/anp_precos/schema")
    query = (
        stream.writeStream.option("checkpointLocation", f"{checkpoints}/anp_precos/checkpoint")
        .option("mergeSchema", "true")
        .trigger(availableNow=True)
        .toTable(catalog.fqn("bronze_anp_precos").replace("`", ""))
    )
    query.awaitTermination()
    catalog._comment("bronze_anp_precos")
    catalog.overwrite("bronze_bcb_series", bronze.read_json_snapshot(spark, f"{landing}/bcb/"))
    catalog.overwrite("bronze_ibge_municipios", bronze.read_json_snapshot(spark, f"{landing}/ibge/"))
    progress = query.lastProgress or {}
    return {"bronze_anp_precos_novas_linhas": int(progress.get("numInputRows", 0))}


# --------------------------------------------------------------------------- silver
def run_silver(spark: SparkSession, catalog: Catalog, full_refresh: bool = False) -> dict:
    """Silver incremental: só linhas da bronze mais novas que a marca d'água da silver."""
    municipios = silver.build_silver_municipios(catalog.read("bronze_ibge_municipios"))
    catalog.overwrite("silver_municipios", municipios)
    catalog.overwrite(
        "silver_indicadores", silver.build_silver_indicadores(catalog.read("bronze_bcb_series"))
    )

    bronze_precos = catalog.read("bronze_anp_precos")
    watermark = None if full_refresh else catalog.max_value("silver_precos", "_ingested_at")
    if watermark is not None:
        bronze_precos = bronze_precos.filter(F.col("_ingested_at") > F.lit(watermark))
        log.info("Silver incremental a partir de %s", watermark)

    valid, quarantine, checked = silver.build_silver_precos(bronze_precos, catalog.read("silver_municipios"))
    checked = checked.cache()
    metrics = summarize(checked)
    if metrics["_total"] == 0:
        log.info("Nenhuma linha nova na bronze; silver inalterada.")
        checked.unpersist()
        return metrics

    if full_refresh:
        catalog.overwrite("silver_precos", valid)
    else:
        catalog.merge("silver_precos", valid, keys=["id"])
    quarantine_out = quarantine.withColumn("_dq_falhas", F.concat_ws(",", "_dq_falhas")).drop("_dq_alertas")
    catalog.append("silver_precos_quarentena", quarantine_out)
    checked.unpersist()
    return metrics


# --------------------------------------------------------------------------- gold
GOLD_TABLES = (
    "gold_precos_semanais",
    "gold_precos_mensais_real",
    "gold_ranking_municipios",
    "gold_bandeiras",
    "gold_paridade_etanol",
)


def run_gold(spark: SparkSession, catalog: Catalog) -> dict[str, int]:
    precos: DataFrame = catalog.read("silver_precos").cache()
    municipios = catalog.read("silver_municipios")
    indicadores = catalog.read("silver_indicadores")
    outputs = {
        "gold_precos_semanais": gold.precos_semanais(precos),
        "gold_precos_mensais_real": gold.precos_mensais_real(precos, indicadores),
        "gold_ranking_municipios": gold.ranking_municipios(precos, municipios),
        "gold_bandeiras": gold.bandeiras(precos),
        "gold_paridade_etanol": gold.paridade_etanol(precos),
    }
    counts = {}
    for name, df in outputs.items():
        catalog.overwrite(name, df)
        counts[name] = catalog.read(name).count()
    precos.unpersist()
    return counts


def record_quality(spark: SparkSession, catalog: Catalog, metrics: dict, counts: dict) -> dict:
    """Grava uma linha de observabilidade por execução (consumida pelo portal e pelo Power BI)."""
    total = metrics.get("_total", 0)
    criticas = metrics.get("_quarentena", 0)
    row = {
        "executado_em": datetime.now(UTC).isoformat(timespec="seconds"),
        "linhas_avaliadas": total,
        "linhas_quarentena": criticas,
        "taxa_aprovacao_pct": round(100 * (1 - criticas / total), 3) if total else None,
        "taxa_match_ibge_pct": round(100 * (1 - metrics.get("municipio_sem_codigo_ibge", 0) / total), 3)
        if total
        else None,
        "regras_json": json.dumps(
            {k: v for k, v in metrics.items() if not k.startswith("_")}, ensure_ascii=False
        ),
        "contagens_json": json.dumps(counts, ensure_ascii=False),
    }
    catalog.append("gold_qualidade", spark.createDataFrame([row]))
    return row
