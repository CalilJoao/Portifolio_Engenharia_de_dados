"""Motor mínimo de qualidade de dados: regras declarativas -> coluna de falhas.

Cada regra é um par (nome, condição que DEVE ser verdadeira). Nulos contam como falha,
o que evita o erro clássico de ``WHERE NOT cond`` descartar silenciosamente registros nulos.
"""

from __future__ import annotations

from dataclasses import dataclass

from pyspark.sql import Column, DataFrame
from pyspark.sql import functions as F

FAILURES_COL = "_dq_falhas"


@dataclass(frozen=True)
class Rule:
    name: str
    condition: Column
    critical: bool = True  # crítica -> quarentena; não crítica -> só métrica


def apply_rules(df: DataFrame, rules: list[Rule]) -> DataFrame:
    """Adiciona ``_dq_falhas`` (críticas) e ``_dq_alertas`` (não críticas)."""

    def failures(selected: list[Rule]) -> Column:
        if not selected:
            return F.array().cast("array<string>")
        checks = [F.when(~F.coalesce(r.condition, F.lit(False)), F.lit(r.name)) for r in selected]
        return F.array_compact(F.array(*checks))

    return df.withColumn(FAILURES_COL, failures([r for r in rules if r.critical])).withColumn(
        "_dq_alertas", failures([r for r in rules if not r.critical])
    )


def split_valid(df: DataFrame) -> tuple[DataFrame, DataFrame]:
    """Separa registros válidos dos que vão para a quarentena."""
    valid = df.filter(F.size(FAILURES_COL) == 0).drop(FAILURES_COL)
    quarantine = df.filter(F.size(FAILURES_COL) > 0).withColumn("_quarentena_em", F.current_timestamp())
    return valid, quarantine


def summarize(df_with_rules: DataFrame) -> dict[str, int]:
    """Conta falhas e alertas por regra (uma única passada nos dados)."""
    exploded = df_with_rules.select(
        F.explode(F.concat(F.col(FAILURES_COL), F.col("_dq_alertas"))).alias("regra")
    )
    counts = {
        row["regra"]: int(row["n"])
        for row in exploded.groupBy("regra").agg(F.count("*").alias("n")).collect()
    }
    counts["_total"] = df_with_rules.count()
    counts["_quarentena"] = df_with_rules.filter(F.size(FAILURES_COL) > 0).count()
    return counts
