"""Lakeflow Spark Declarative Pipeline (serverless) do Projeto 3.

Grafo:
  landing/order_events  -> bronze_order_events (Auto Loader) -> silver_order_events (expectations + dedup)
                                                               -> gold_vendas_janela_15min (janela + watermark)
                                                               -> gold_status_pedidos (AUTO CDC SCD1)
  landing/customers_cdc -> bronze_customers_cdc (Auto Loader) -> clientes_scd2 (AUTO CDC SCD2)
                                                               -> gold_clientes_atuais (view materializada)

`spark` é injetado pelo runtime do pipeline.
"""

from pyspark import pipelines as dp
from pyspark.sql import functions as F

LANDING = spark.conf.get("landing_path")  # definido em resources/streaming.yml
WATERMARK = "30 minutes"
EVENT_TYPES = "('created', 'paid', 'shipped', 'delivered', 'canceled')"


# ------------------------------------------------------------------ eventos de pedidos
@dp.table(comment="Eventos brutos de pedidos (JSON) via Auto Loader", table_properties={"quality": "bronze"})
def bronze_order_events():
    return (
        spark.readStream.format("cloudFiles")
        .option("cloudFiles.format", "json")
        .option("cloudFiles.schemaHints", "amount DOUBLE, event_ts STRING")
        .load(f"{LANDING}/order_events")
        .withColumn("_source_file", F.col("_metadata.file_path"))
        .withColumn("_ingested_at", F.current_timestamp())
    )


@dp.table(
    comment="Eventos tipados, válidos e deduplicados dentro do watermark",
    table_properties={"quality": "silver"},
)
@dp.expect_or_drop("order_id_presente", "order_id IS NOT NULL")
@dp.expect_or_drop("tipo_valido", f"event_type IN {EVENT_TYPES}")
@dp.expect_or_drop("valor_positivo", "amount > 0")
@dp.expect("timestamp_valido", "event_ts IS NOT NULL")
def silver_order_events():
    return (
        spark.readStream.table("bronze_order_events")
        .withColumn("event_ts", F.to_timestamp("event_ts"))
        .withWatermark("event_ts", WATERMARK)
        .dropDuplicatesWithinWatermark(["event_id"])
    )


@dp.table(
    comment="Pedidos pagos e receita por janela de 15 minutos e UF", table_properties={"quality": "gold"}
)
def gold_vendas_janela_15min():
    return (
        spark.readStream.table("silver_order_events")
        .filter("event_type = 'paid'")
        .withWatermark("event_ts", WATERMARK)
        .groupBy(F.window("event_ts", "15 minutes").alias("janela"), "state")
        .agg(F.count("*").alias("pedidos_pagos"), F.round(F.sum("amount"), 2).alias("receita"))
        .select(
            F.col("janela.start").alias("janela_inicio"),
            F.col("janela.end").alias("janela_fim"),
            "state",
            "pedidos_pagos",
            "receita",
        )
    )


# Status atual de cada pedido (SCD1): o evento mais recente vence, mesmo que chegue fora de ordem.
dp.create_streaming_table("gold_status_pedidos", comment="Status mais recente por pedido (AUTO CDC SCD1)")
dp.create_auto_cdc_flow(
    target="gold_status_pedidos",
    source="silver_order_events",
    keys=["order_id"],
    sequence_by=F.struct("event_ts", "event_id"),
    column_list=[
        "order_id",
        "customer_id",
        "event_type",
        "event_ts",
        "amount",
        "state",
        "category",
        "payment_type",
    ],
    stored_as_scd_type=1,
)


# ------------------------------------------------------------------ CDC de clientes
@dp.table(
    comment="Feed CDC de clientes (INSERT/UPDATE/DELETE) via Auto Loader",
    table_properties={"quality": "bronze"},
)
def bronze_customers_cdc():
    return (
        spark.readStream.format("cloudFiles")
        .option("cloudFiles.format", "json")
        .option("cloudFiles.schemaHints", "sequence_num BIGINT")
        .load(f"{LANDING}/customers_cdc")
        .withColumn("_ingested_at", F.current_timestamp())
    )


dp.create_streaming_table(
    "clientes_scd2",
    comment="Histórico completo de clientes (SCD tipo 2) com __START_AT/__END_AT",
    expect_all_or_drop={
        "chave_presente": "customer_id IS NOT NULL",
        "sequencia_presente": "sequence_num IS NOT NULL",
    },
)
dp.create_auto_cdc_flow(
    target="clientes_scd2",
    source="bronze_customers_cdc",
    keys=["customer_id"],
    sequence_by=F.col("sequence_num"),
    apply_as_deletes=F.expr("operation = 'DELETE'"),
    except_column_list=["operation", "sequence_num", "_rescued_data", "_ingested_at"],
    stored_as_scd_type=2,
    track_history_column_list=["name", "email", "state", "tier"],
)


@dp.materialized_view(comment="Foto atual dos clientes ativos (versão vigente da SCD2)")
def gold_clientes_atuais():
    return spark.read.table("clientes_scd2").filter(F.col("__END_AT").isNull())
