"""Camada bronze: dado como chegou, só com cabeçalhos padronizados e metadados de linhagem."""

from __future__ import annotations

from collections import defaultdict

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F

from combustiveis.config import CANONICAL_COLUMNS, COLUMN_ALIASES
from combustiveis.text import normalize_header

ANP_CSV_OPTIONS = {"header": "true", "sep": ";", "encoding": "UTF-8", "quote": '"', "escape": '"'}


def standardize_anp_columns(df: DataFrame, source_col: str | None = None) -> DataFrame:
    """Mapeia cabeçalhos variáveis da ANP para o layout canônico (todas as colunas string).

    Se dois arquivos usarem nomes diferentes para o mesmo campo (ex.: "Estado - Sigla" e "UF"),
    as duas colunas existem após a união de schemas; aqui elas são coalescidas em uma só.
    """
    by_canonical: dict[str, list[str]] = defaultdict(list)
    for column in df.columns:
        canonical = COLUMN_ALIASES.get(normalize_header(column))
        if canonical:
            by_canonical[canonical].append(column)

    projections = []
    for canonical in CANONICAL_COLUMNS:
        sources = [F.col(f"`{c}`").cast("string") for c in by_canonical.get(canonical, [])]
        if not sources:
            expr = F.lit(None).cast("string")
        elif len(sources) == 1:
            expr = sources[0]
        else:
            expr = F.coalesce(*sources)
        projections.append(F.trim(expr).alias(canonical))

    source = F.col(source_col) if source_col else F.input_file_name()
    projections += [
        source.alias("_source_file"),
        F.current_timestamp().alias("_ingested_at"),
    ]
    if "_rescued_data" in df.columns:
        projections.append(F.col("_rescued_data"))
    return df.select(*projections)


def read_anp_batch(spark: SparkSession, path: str) -> DataFrame:
    """Leitura batch (CI / execução local)."""
    raw = spark.read.options(**ANP_CSV_OPTIONS).csv(path)
    raw = raw.withColumn("_file", F.col("_metadata.file_path"))
    return standardize_anp_columns(raw, source_col="_file")


def read_anp_stream(spark: SparkSession, path: str, schema_location: str) -> DataFrame:
    """Leitura incremental com Auto Loader (Databricks): só arquivos novos são processados."""
    raw = (
        spark.readStream.format("cloudFiles")
        .option("cloudFiles.format", "csv")
        .option("cloudFiles.schemaLocation", schema_location)
        .option("cloudFiles.inferColumnTypes", "false")
        .option("cloudFiles.schemaEvolutionMode", "addNewColumns")
        # O arquivo mensal do mês corrente é republicado toda semana com mais linhas:
        # reprocessamos o arquivo inteiro e a silver deduplica por id (MERGE).
        .option("cloudFiles.allowOverwrites", "true")
        .options(**ANP_CSV_OPTIONS)
        .load(path)
        .withColumn("_file", F.col("_metadata.file_path"))
    )
    return standardize_anp_columns(raw, source_col="_file")


def read_json_snapshot(spark: SparkSession, path: str) -> DataFrame:
    """Séries do BCB e municípios do IBGE chegam como JSON Lines (snapshot completo)."""
    return (
        spark.read.json(path)
        .withColumn("_source_file", F.col("_metadata.file_path"))
        .withColumn("_ingested_at", F.current_timestamp())
    )
