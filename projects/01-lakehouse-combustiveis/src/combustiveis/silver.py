"""Camada silver: tipagem, limpeza, deduplicação, enriquecimento e qualidade."""

from __future__ import annotations

from pyspark.sql import Column, DataFrame, Window
from pyspark.sql import functions as F

from combustiveis.config import PRICE_BOUNDS, PRODUCTS, UF_REGIAO
from combustiveis.quality import Rule, apply_rules, split_valid

_ACCENTED = "ÁÀÂÃÄÉÈÊËÍÌÎÏÓÒÔÕÖÚÙÛÜÇÑ"
_PLAIN = "AAAAAEEEEIIIIOOOOOUUUUCN"


def normalize_text(col: Column) -> Column:
    """Equivalente Spark de ``text.normalize_place`` (sem UDF, roda vetorizado)."""
    value = F.translate(F.upper(F.trim(col)), _ACCENTED, _PLAIN)
    value = F.regexp_replace(value, "['`]", "")
    value = F.regexp_replace(value, "[^A-Z0-9 ]", " ")
    return F.trim(F.regexp_replace(value, "\\s+", " "))


def parse_decimal_br(col: Column) -> Column:
    """'5,79' -> 5.79 ; tolera '5.79' e vazios (vira nulo em vez de quebrar com ANSI)."""
    cleaned = F.regexp_replace(F.trim(col), ",", ".")
    return F.when(cleaned == "", None).otherwise(cleaned).try_cast("double")


def parse_date_br(col: Column) -> Column:
    """Aceita dd/MM/yyyy (padrão ANP) e yyyy-MM-dd."""
    return F.to_date(
        F.coalesce(
            F.try_to_timestamp(col, F.lit("dd/MM/yyyy")),
            F.try_to_timestamp(col, F.lit("yyyy-MM-dd")),
        )
    )


def _map_from_dict(mapping: dict[str, str]) -> Column:
    return F.create_map(*[F.lit(x) for kv in mapping.items() for x in kv])


def build_silver_municipios(bronze_municipios: DataFrame) -> DataFrame:
    return (
        bronze_municipios.select(
            F.col("id").cast("int").alias("cod_ibge"),
            F.col("nome").alias("municipio_nome"),
            F.upper("uf_sigla").alias("uf"),
            F.col("uf_nome"),
            F.col("regiao_sigla"),
            F.col("regiao_nome"),
        )
        .withColumn("municipio_norm", normalize_text(F.col("municipio_nome")))
        .dropDuplicates(["uf", "municipio_norm"])
    )


def silver_precos_rules() -> list[Rule]:
    low, high = PRICE_BOUNDS
    return [
        Rule("data_coleta_invalida", F.col("data_coleta").isNotNull()),
        Rule("uf_invalida", F.col("uf").isin(list(UF_REGIAO))),
        Rule("produto_desconhecido", F.col("produto").isNotNull()),
        Rule("preco_venda_fora_da_faixa", F.col("valor_venda").between(low, high)),
        Rule("cnpj_invalido", F.length("cnpj") == 14),
        Rule("municipio_sem_codigo_ibge", F.col("cod_ibge").isNotNull(), critical=False),
        Rule("preco_compra_ausente", F.col("valor_compra").isNotNull(), critical=False),
    ]


def build_silver_precos(bronze: DataFrame, municipios: DataFrame) -> tuple[DataFrame, DataFrame, DataFrame]:
    """Retorna (válidos, quarentena, df_com_regras) — o último alimenta as métricas de DQ."""
    product_code = _map_from_dict({k: v[0] for k, v in PRODUCTS.items()})
    product_unit = _map_from_dict({k: v[2] for k, v in PRODUCTS.items()})
    regiao = _map_from_dict(UF_REGIAO)

    produto_norm = normalize_text(F.col("produto"))
    typed = bronze.select(
        parse_date_br(F.col("data_coleta")).alias("data_coleta"),
        F.upper(F.trim("uf")).alias("uf"),
        F.col("municipio"),
        normalize_text(F.col("municipio")).alias("municipio_norm"),
        F.col("revenda"),
        F.lpad(F.regexp_replace("cnpj", "[^0-9]", ""), 14, "0").alias("cnpj"),
        F.col("bairro"),
        F.regexp_replace("cep", "[^0-9]", "").alias("cep"),
        produto_norm.alias("produto_original"),
        product_code[produto_norm].alias("produto"),
        product_unit[produto_norm].alias("unidade"),
        parse_decimal_br(F.col("valor_venda")).alias("valor_venda"),
        parse_decimal_br(F.col("valor_compra")).alias("valor_compra"),
        F.coalesce(normalize_text(F.col("bandeira")), F.lit("NAO INFORMADA")).alias("bandeira"),
        F.col("_source_file"),
        F.col("_ingested_at"),
    )
    typed = (
        typed.withColumn("regiao_sigla", regiao[F.col("uf")])
        .withColumn("semana", F.date_trunc("week", "data_coleta").cast("date"))
        .withColumn("ano_mes", F.trunc("data_coleta", "month"))
        .withColumn("bandeira_tipo", F.when(F.col("bandeira") == "BRANCA", "BRANCA").otherwise("BANDEIRADA"))
        .withColumn(
            "id",
            F.sha2(F.concat_ws("|", "cnpj", "produto", F.col("data_coleta").cast("string")), 256),
        )
    )

    # A mesma coleta pode aparecer no arquivo mensal e depois no semestral: fica a mais recente.
    latest_first = Window.partitionBy("id").orderBy(
        F.col("_ingested_at").desc(), F.col("_source_file").desc()
    )
    deduped = typed.withColumn("_rn", F.row_number().over(latest_first)).filter("_rn = 1").drop("_rn")

    enriched = deduped.join(
        F.broadcast(municipios.select("uf", "municipio_norm", "cod_ibge")),
        on=["uf", "municipio_norm"],
        how="left",
    )
    checked = apply_rules(enriched, silver_precos_rules())
    valid, quarantine = split_valid(checked)
    return valid, quarantine, checked


def build_silver_indicadores(bronze_series: DataFrame) -> DataFrame:
    """IPCA mensal encadeado em índice + PTAX média mensal, numa tabela por mês."""
    series = bronze_series.select(
        F.col("serie"),
        F.trunc(parse_date_br(F.col("data")), "month").alias("ano_mes"),
        parse_decimal_br(F.col("valor").cast("string")).alias("valor"),
    ).filter(F.col("ano_mes").isNotNull() & F.col("valor").isNotNull())

    ipca = (
        series.filter(F.col("serie") == "ipca")
        .groupBy("ano_mes")
        .agg(F.first("valor").alias("ipca_var_mensal"))
    )
    order = Window.orderBy("ano_mes").rowsBetween(Window.unboundedPreceding, Window.currentRow)
    ipca = ipca.withColumn("ipca_indice", F.exp(F.sum(F.log1p(F.col("ipca_var_mensal") / 100)).over(order)))

    ptax = (
        series.filter(F.col("serie") == "ptax_venda")
        .groupBy("ano_mes")
        .agg(F.avg("valor").alias("ptax_media"))
    )
    return ipca.join(ptax, "ano_mes", "full_outer").orderBy("ano_mes")
