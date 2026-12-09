from __future__ import annotations

import json
import sys
from pathlib import Path

import pytest

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "src"))

from streaming import generator, local_stream, logic  # noqa: E402


@pytest.fixture(scope="module")
def spark():
    session = local_stream.spark_session()
    session.sparkContext.setLogLevel("ERROR")
    yield session
    session.stop()


def _read_jsonl(folder: Path) -> list[dict]:
    return [
        json.loads(line) for p in sorted(folder.glob("*.json")) for line in p.read_text().splitlines() if line
    ]


def test_generator_is_deterministic_and_resumable(tmp_path):
    generator.write_batches(tmp_path / "a", 5)
    generator.write_batches(tmp_path / "b", 3)
    generator.write_batches(tmp_path / "b", 2)  # retoma do lote 3 com o mesmo estado
    for sub in ("order_events", "customers_cdc"):
        assert _read_jsonl(tmp_path / "a" / sub) == _read_jsonl(tmp_path / "b" / sub)


def test_generator_injects_streaming_problems(tmp_path):
    generator.write_batches(tmp_path, 5)
    events = _read_jsonl(tmp_path / "order_events")
    ids = [e["event_id"] for e in events]
    assert len(ids) > len(set(ids)), "deveria haver duplicatas"
    assert any(e["event_id"].startswith("ev-late-") for e in events), "deveria haver evento tardio demais"
    ops = {c["operation"] for c in _read_jsonl(tmp_path / "customers_cdc")}
    assert {"INSERT", "UPDATE"} <= ops


def _changes(spark, rows):
    return spark.createDataFrame(rows, schema=logic.CDC_SCHEMA)


def test_scd2_handles_out_of_order_noop_and_delete(spark):
    rows = [
        ("c1", "Ana", "a@x", "SP", "bronze", "INSERT", 1, "t1"),
        ("c1", "Ana", "a@x", "RJ", "bronze", "UPDATE", 3, "t3"),  # chega antes do seq 2
        ("c1", "Ana", "a@x", "SP", "prata", "UPDATE", 2, "t2"),
        ("c1", "Ana", "a@x", "RJ", "bronze", "UPDATE", 4, "t4"),  # sem mudança -> sem versão nova
        ("c2", "Bia", "b@x", "MG", "bronze", "INSERT", 5, "t5"),
        ("c2", "Bia", "b@x", "MG", "bronze", "DELETE", 6, "t6"),
        ("c1", "Ana", "a@x", "RJ", "bronze", "UPDATE", 3, "t3"),  # reentrega duplicada
    ]
    hist = {
        (r["customer_id"], r["__START_AT"]): r
        for r in logic.scd2_from_changelog(_changes(spark, rows)).collect()
    }
    assert sorted(hist) == [("c1", 1), ("c1", 2), ("c1", 3), ("c2", 5)]
    assert (hist[("c1", 1)]["__END_AT"], hist[("c1", 2)]["__END_AT"], hist[("c1", 3)]["__END_AT"]) == (
        2,
        3,
        None,
    )
    assert hist[("c1", 2)].tier == "prata"
    assert hist[("c1", 3)].is_current is True
    assert hist[("c2", 5)]["__END_AT"] == 6 and hist[("c2", 5)].is_current is False  # DELETE fecha a versão


def test_order_status_current_picks_latest_event(spark):
    rows = [
        ("e1", "p1", "c1", "created", "2026-01-05T09:00:00", 10.0, "SP", "x", "pix"),
        ("e3", "p1", "c1", "shipped", "2026-01-05T11:00:00", 10.0, "SP", "x", "pix"),
        ("e2", "p1", "c1", "paid", "2026-01-05T10:00:00", 10.0, "SP", "x", "pix"),  # chega por último
    ]
    events = logic.clean_events(spark.createDataFrame(rows, schema=logic.EVENT_SCHEMA))
    status = logic.order_status_current(events).collect()
    assert [(r.order_id, r.status_atual) for r in status] == [("p1", "shipped")]


def test_local_streaming_end_to_end(spark, tmp_path):
    generator.write_batches(tmp_path / "in", 6)
    metrics = local_stream.run(spark, tmp_path / "in", tmp_path / "out")
    assert metrics["micro_lotes"] >= 6
    assert metrics["eventos_silver"] < metrics["eventos_recebidos"]  # duplicatas e tardios saíram
    silver = spark.read.parquet(str(tmp_path / "out" / "silver_order_events"))
    assert silver.groupBy("event_id").count().filter("count > 1").count() == 0
    assert silver.filter(silver.event_id.startswith("ev-late-")).count() == 0  # além do watermark
    assert metrics["janelas_fechadas"] > 0
    assert metrics["clientes_ativos"] <= metrics["clientes_versoes"]
