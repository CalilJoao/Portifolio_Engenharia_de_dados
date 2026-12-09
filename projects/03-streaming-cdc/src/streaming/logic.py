"""Lógica pura (DataFrame -> DataFrame) do Projeto 3, testável sem Databricks."""

from __future__ import annotations

from pyspark.sql import DataFrame, Window
from pyspark.sql import functions as F
from pyspark.sql import types as T

EVENT_TYPES = ["created", "paid", "shipped", "delivered", "canceled"]
STATUS_RANK = {"created": 1, "paid": 2, "shipped": 3, "delivered": 4, "canceled": 5}

EVENT_SCHEMA = T.StructType(
    [
        T.StructField("event_id", T.StringType()),
        T.StructField("order_id", T.StringType()),
        T.StructField("customer_id", T.StringType()),
        T.StructField("event_type", T.StringType()),
        T.StructField("event_ts", T.StringType()),
        T.StructField("amount", T.DoubleType()),
        T.StructField("state", T.StringType()),
        T.StructField("category", T.StringType()),
        T.StructField("payment_type", T.StringType()),
    ]
)

CDC_SCHEMA = T.StructType(
    [
        T.StructField("customer_id", T.StringType()),
        T.StructField("name", T.StringType()),
        T.StructField("email", T.StringType()),
        T.StructField("state", T.StringType()),
        T.StructField("tier", T.StringType()),
        T.StructField("operation", T.StringType()),
        T.StructField("sequence_num", T.LongType()),
        T.StructField("op_ts", T.StringType()),
    ]
)

TRACKED = ["name", "email", "state", "tier"]


def clean_events(df: DataFrame) -> DataFrame:
    """Tipagem + regras de qualidade (as mesmas expectations do pipeline Lakeflow)."""
    return (
        df.withColumn("event_ts", F.to_timestamp("event_ts"))
        .filter(F.col("order_id").isNotNull())
        .filter(F.col("event_type").isin(EVENT_TYPES))
        .filter(F.col("amount") > 0)
        .filter(F.col("event_ts").isNotNull())
    )


def windowed_sales(df: DataFrame, window: str = "15 minutes") -> DataFrame:
    """Vendas pagas por janela de tempo e UF (funciona em batch e em streaming)."""
    paid = df.filter(F.col("event_type") == "paid")
    return (
        paid.groupBy(F.window("event_ts", window).alias("janela"), "state")
        .agg(F.count("*").alias("pedidos_pagos"), F.round(F.sum("amount"), 2).alias("receita"))
        .select(
            F.col("janela.start").alias("janela_inicio"),
            F.col("janela.end").alias("janela_fim"),
            "state",
            "pedidos_pagos",
            "receita",
        )
    )


def order_status_current(events: DataFrame) -> DataFrame:
    """SCD tipo 1: status mais recente de cada pedido (empate em event_ts -> etapa mais avançada)."""
    rank = F.create_map(*[F.lit(x) for kv in STATUS_RANK.items() for x in kv])
    w = Window.partitionBy("order_id").orderBy(F.col("event_ts").desc(), rank[F.col("event_type")].desc())
    return (
        events.withColumn("_rn", F.row_number().over(w))
        .filter("_rn = 1")
        .select(
            "order_id",
            "customer_id",
            F.col("event_type").alias("status_atual"),
            F.col("event_ts").alias("atualizado_em"),
            "amount",
            "state",
            "category",
            "payment_type",
        )
    )


def scd2_from_changelog(changelog: DataFrame) -> DataFrame:
    """Reconstrói a SCD tipo 2 a partir do log CDC completo das chaves afetadas.

    Mesma semântica do AUTO CDC ... STORED AS SCD TYPE 2:
      * ordem dada por sequence_num (não pela ordem de chegada) -> tolera eventos fora de ordem;
      * __START_AT / __END_AT recebem o sequence_num de abertura/fechamento da versão;
      * DELETE fecha a versão vigente e não abre outra;
      * UPDATE sem mudança nas colunas rastreadas não gera versão nova.
    Recalcular por chave é idempotente: reprocessar o mesmo lote dá o mesmo resultado.
    """
    by_key = Window.partitionBy("customer_id").orderBy("sequence_num")
    dedup = changelog.dropDuplicates(["customer_id", "sequence_num"])
    attrs = F.concat_ws("|", *[F.coalesce(F.col(c), F.lit("")) for c in TRACKED])
    flagged = (
        dedup.withColumn("_attrs", attrs)
        .withColumn("_prev_attrs", F.lag("_attrs").over(by_key))
        .withColumn("_prev_op", F.lag("operation").over(by_key))
        .withColumn(
            "_starts_version",
            (F.col("operation") != "DELETE")
            & (
                F.col("_prev_attrs").isNull()
                | (F.col("_prev_op") == "DELETE")
                | (F.col("_attrs") != F.col("_prev_attrs"))
            ),
        )
    )
    # boundaries: começos de versão e deletes encerram a versão anterior
    boundaries = flagged.filter(F.col("_starts_version") | (F.col("operation") == "DELETE"))
    boundaries = boundaries.withColumn("_next_seq", F.lead("sequence_num").over(by_key))
    versions = boundaries.filter(F.col("_starts_version"))
    return versions.select(
        "customer_id",
        *TRACKED,
        F.col("sequence_num").alias("__START_AT"),
        F.col("_next_seq").alias("__END_AT"),
        F.col("op_ts").alias("valido_desde"),
        F.col("_next_seq").isNull().alias("is_current"),
    )
