"""Structured Streaming local (CI): o mesmo raciocínio do pipeline Lakeflow, em Spark puro.

    python local_stream.py --input .data/stream --out .data/stream_out

* Eventos: fonte de arquivos com 1 arquivo por micro-lote, watermark de 30 min,
  deduplicação dentro do watermark e janela de 15 min (append, só janelas fechadas).
* Clientes: foreachBatch acumula o changelog CDC e recalcula a SCD2 das chaves afetadas.
* Ao final grava métricas (linhas descartadas pelo watermark, duplicatas, throughput).
"""

from __future__ import annotations

import argparse
import json
import shutil
import sys
from datetime import UTC, datetime
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

from pyspark.sql import DataFrame, SparkSession  # noqa: E402

from streaming import logic  # noqa: E402

WATERMARK = "30 minutes"


def spark_session() -> SparkSession:
    return (
        SparkSession.builder.appName("streaming-local")
        .master("local[2]")
        .config("spark.sql.shuffle.partitions", "4")
        .config("spark.ui.enabled", "false")
        .config("spark.sql.session.timeZone", "UTC")
        .getOrCreate()
    )


def run(spark: SparkSession, input_dir: Path, out: Path) -> dict:
    shutil.rmtree(out, ignore_errors=True)
    out.mkdir(parents=True)
    ck = out / "_checkpoints"

    raw = (
        spark.readStream.schema(logic.EVENT_SCHEMA)
        .option("maxFilesPerTrigger", 1)
        .json(str(input_dir / "order_events"))
    )
    events = (
        logic.clean_events(raw)
        .withWatermark("event_ts", WATERMARK)
        .dropDuplicatesWithinWatermark(["event_id"])
    )

    silver_q = (
        events.writeStream.format("parquet")
        .option("path", str(out / "silver_order_events"))
        .option("checkpointLocation", str(ck / "silver"))
        .trigger(availableNow=True)
        .start()
    )
    windows_q = (
        logic.windowed_sales(events)
        .writeStream.outputMode("append")
        .format("parquet")
        .option("path", str(out / "gold_vendas_janela"))
        .option("checkpointLocation", str(ck / "windows"))
        .trigger(availableNow=True)
        .start()
    )

    changelog_path = out / "_customers_changelog"

    def upsert_scd2(batch: DataFrame, batch_id: int) -> None:
        batch = batch.persist()
        if batch.isEmpty():
            return
        batch.write.mode("append").parquet(str(changelog_path))
        full = spark.read.parquet(str(changelog_path))
        logic.scd2_from_changelog(full).write.mode("overwrite").parquet(str(out / "gold_clientes_scd2"))
        batch.unpersist()

    cdc_q = (
        spark.readStream.schema(logic.CDC_SCHEMA)
        .option("maxFilesPerTrigger", 1)
        .json(str(input_dir / "customers_cdc"))
        .writeStream.foreachBatch(upsert_scd2)
        .option("checkpointLocation", str(ck / "cdc"))
        .trigger(availableNow=True)
        .start()
    )
    for q in (silver_q, windows_q, cdc_q):
        q.awaitTermination()

    silver = spark.read.parquet(str(out / "silver_order_events"))
    logic.order_status_current(silver).write.mode("overwrite").parquet(str(out / "gold_status_pedidos"))

    raw_count = spark.read.schema(logic.EVENT_SCHEMA).json(str(input_dir / "order_events")).count()
    dropped = sum(
        op.get("numRowsDroppedByWatermark", 0)
        for p in windows_q.recentProgress
        for op in p.get("stateOperators", [])
    )
    scd2 = spark.read.parquet(str(out / "gold_clientes_scd2"))
    metrics = {
        "executado_em": datetime.now(UTC).isoformat(timespec="seconds"),
        "eventos_recebidos": raw_count,
        "eventos_silver": silver.count(),
        "duplicatas_removidas_ou_tardios": raw_count - silver.count(),
        "linhas_descartadas_watermark_janelas": int(dropped),
        "micro_lotes": len(windows_q.recentProgress),
        "janelas_fechadas": spark.read.parquet(str(out / "gold_vendas_janela")).count(),
        "clientes_versoes": scd2.count(),
        "clientes_ativos": scd2.filter("is_current").count(),
        "pedidos": spark.read.parquet(str(out / "gold_status_pedidos")).count(),
    }
    (out / "metrics.json").write_text(json.dumps(metrics, ensure_ascii=False, indent=2), encoding="utf-8")
    return metrics


def main() -> None:
    parser = argparse.ArgumentParser()
    parser.add_argument("--input", required=True, type=Path)
    parser.add_argument("--out", required=True, type=Path)
    args = parser.parse_args()
    spark = spark_session()
    spark.sparkContext.setLogLevel("ERROR")
    print(json.dumps(run(spark, args.input.resolve(), args.out.resolve()), indent=2, ensure_ascii=False))
    spark.stop()


if __name__ == "__main__":
    main()
