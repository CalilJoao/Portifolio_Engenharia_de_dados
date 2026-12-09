"""Camada gold: agregados prontos para BI, API e análises."""

from __future__ import annotations

from pyspark.sql import DataFrame, Window
from pyspark.sql import functions as F

from combustiveis.config import MIN_COLETAS_RANKING, PARIDADE_ETANOL


def _price_stats(prefix: str = "preco") -> list:
    return [
        F.round(F.avg("valor_venda"), 4).alias(f"{prefix}_medio"),
        F.round(F.percentile_approx("valor_venda", 0.5, 1000), 4).alias(f"{prefix}_mediano"),
        F.round(F.min("valor_venda"), 4).alias(f"{prefix}_min"),
        F.round(F.max("valor_venda"), 4).alias(f"{prefix}_max"),
        F.round(F.stddev("valor_venda"), 4).alias(f"{prefix}_desvio"),
        F.countDistinct("cnpj").alias("qtd_postos"),
        F.count("*").alias("qtd_coletas"),
    ]


def precos_semanais(silver: DataFrame) -> DataFrame:
    return silver.groupBy("semana", "regiao_sigla", "uf", "produto").agg(*_price_stats())


def precos_mensais_real(silver: DataFrame, indicadores: DataFrame) -> DataFrame:
    """Preço nacional mensal em R$ correntes, R$ constantes (IPCA) e US$ (PTAX).

    Meses sem IPCA divulgado (o IBGE publica com ~10 dias de defasagem) herdam o último
    índice disponível, para o preço real do mês corrente não sumir.
    """
    mensal = silver.groupBy("ano_mes", "produto").agg(
        F.round(F.avg("valor_venda"), 4).alias("preco_nominal"),
        F.countDistinct("cnpj").alias("qtd_postos"),
    )
    # Forward-fill do índice no calendário dos indicadores (não no calendário de cada produto).
    calendario = Window.orderBy("ano_mes").rowsBetween(Window.unboundedPreceding, 0)
    ind = indicadores.withColumn("ipca_indice_ff", F.last("ipca_indice", ignorenulls=True).over(calendario))
    # Base de preços constantes = último índice IPCA publicado.
    base = (
        indicadores.filter(F.col("ipca_indice").isNotNull())
        .agg(F.max_by("ipca_indice", "ano_mes").alias("base"))
        .collect()[0]["base"]
    )
    joined = mensal.join(ind, "ano_mes", "left")
    if base:
        joined = joined.withColumn("ipca_indice_ff", F.coalesce("ipca_indice_ff", F.lit(base)))
    by_product = Window.partitionBy("produto").orderBy("ano_mes")
    return (
        joined.withColumn(
            "preco_real",
            F.round(F.col("preco_nominal") * F.lit(base) / F.col("ipca_indice_ff"), 4)
            if base
            else F.lit(None).cast("double"),
        )
        .withColumn("preco_usd", F.round(F.try_divide("preco_nominal", "ptax_media"), 4))
        .withColumn(
            "var_mensal_pct",
            F.round((F.col("preco_nominal") / F.lag("preco_nominal", 1).over(by_product) - 1) * 100, 2),
        )
        .withColumn(
            "var_12m_pct",
            F.round((F.col("preco_nominal") / F.lag("preco_nominal", 12).over(by_product) - 1) * 100, 2),
        )
        .select(
            "ano_mes",
            "produto",
            "preco_nominal",
            "preco_real",
            "preco_usd",
            "ptax_media",
            "ipca_var_mensal",
            "var_mensal_pct",
            "var_12m_pct",
            "qtd_postos",
        )
    )


def ranking_municipios(silver: DataFrame, municipios: DataFrame) -> DataFrame:
    """Ranking do último mês com dados (por produto), no Brasil e dentro da UF."""
    ultimo_mes = silver.agg(F.max("ano_mes")).collect()[0][0]
    base = (
        silver.filter(F.col("ano_mes") == F.lit(ultimo_mes))
        .groupBy("produto", "uf", "regiao_sigla", "municipio_norm", "cod_ibge")
        .agg(
            F.round(F.avg("valor_venda"), 4).alias("preco_medio"),
            F.countDistinct("cnpj").alias("qtd_postos"),
            F.count("*").alias("qtd_coletas"),
        )
        .filter(F.col("qtd_coletas") >= MIN_COLETAS_RANKING)
    )
    nomes = municipios.select("cod_ibge", F.col("municipio_nome"))
    ranked = (
        base.join(nomes, "cod_ibge", "left")
        .withColumn("municipio", F.coalesce("municipio_nome", "municipio_norm"))
        .withColumn("rank_brasil", F.rank().over(Window.partitionBy("produto").orderBy("preco_medio")))
        .withColumn("rank_uf", F.rank().over(Window.partitionBy("produto", "uf").orderBy("preco_medio")))
        .withColumn("ano_mes", F.lit(ultimo_mes).cast("date"))
    )
    return ranked.select(
        "ano_mes",
        "produto",
        "uf",
        "regiao_sigla",
        "cod_ibge",
        "municipio",
        "preco_medio",
        "qtd_postos",
        "qtd_coletas",
        "rank_brasil",
        "rank_uf",
    )


def bandeiras(silver: DataFrame) -> DataFrame:
    """Quanto cada bandeira cobra a mais (ou a menos) que os postos bandeira branca."""
    por_bandeira = silver.groupBy("ano_mes", "produto", "bandeira").agg(
        F.round(F.avg("valor_venda"), 4).alias("preco_medio"),
        F.countDistinct("cnpj").alias("qtd_postos"),
    )
    branca = por_bandeira.filter(F.col("bandeira") == "BRANCA").select(
        "ano_mes", "produto", F.col("preco_medio").alias("preco_branca")
    )
    return por_bandeira.join(branca, ["ano_mes", "produto"], "left").withColumn(
        "spread_vs_branca_pct",
        F.round((F.col("preco_medio") / F.col("preco_branca") - 1) * 100, 2),
    )


def paridade_etanol(silver: DataFrame) -> DataFrame:
    """Razão etanol/gasolina por UF e semana: abaixo de 70% o etanol compensa."""
    precos = (
        silver.filter(F.col("produto").isin("ETANOL", "GASOLINA_C"))
        .groupBy("semana", "uf")
        .pivot("produto", ["ETANOL", "GASOLINA_C"])
        .agg(F.avg("valor_venda"))
    )
    return (
        precos.withColumnRenamed("ETANOL", "preco_etanol")
        .withColumnRenamed("GASOLINA_C", "preco_gasolina")
        .withColumn("razao", F.round(F.try_divide("preco_etanol", "preco_gasolina"), 4))
        .withColumn("etanol_compensa", F.col("razao") < F.lit(PARIDADE_ETANOL))
        .withColumn("preco_etanol", F.round("preco_etanol", 4))
        .withColumn("preco_gasolina", F.round("preco_gasolina", 4))
        .filter(F.col("razao").isNotNull())
    )
