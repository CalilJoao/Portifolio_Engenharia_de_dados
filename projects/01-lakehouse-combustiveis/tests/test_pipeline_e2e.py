"""Teste de integração: landing -> bronze -> silver -> gold com o mesmo código do job Databricks."""

from __future__ import annotations

import json

import pytest
from combustiveis import pipeline
from combustiveis.io import LocalCatalog
from pyspark.sql import functions as F


@pytest.fixture(scope="module")
def lakehouse(spark, landing, tmp_path_factory):
    catalog = LocalCatalog(spark, tmp_path_factory.mktemp("lakehouse"))
    pipeline.run_bronze_batch(spark, catalog, str(landing))
    metrics = pipeline.run_silver(spark, catalog, full_refresh=True)
    counts = pipeline.run_gold(spark, catalog)
    quality = pipeline.record_quality(spark, catalog, metrics, counts)
    return catalog, metrics, counts, quality


def test_all_gold_tables_are_populated(lakehouse):
    _, _, counts, _ = lakehouse
    assert set(counts) == set(pipeline.GOLD_TABLES)
    assert all(n > 0 for n in counts.values()), counts


def test_quality_record(lakehouse):
    catalog, _, _, quality = lakehouse
    assert quality["linhas_avaliadas"] == 22  # após deduplicação
    assert quality["linhas_quarentena"] == 4
    assert (
        json.loads(quality["regras_json"])["municipio_sem_codigo_ibge"] == 2
    )  # 1 válida + 1 em quarentena (UF XX)
    assert catalog.read("gold_qualidade").count() == 1


def test_real_price_equals_nominal_in_base_month(lakehouse):
    catalog, *_ = lakehouse
    rows = (
        catalog.read("gold_precos_mensais_real")
        .filter(F.col("produto") == "GASOLINA_C")
        .orderBy("ano_mes")
        .collect()
    )
    last = rows[-1]
    assert str(last.ano_mes) == "2026-01-01"
    assert last.preco_real == pytest.approx(last.preco_nominal)  # mês-base herda o último IPCA
    first = rows[0]
    assert first.preco_real > first.preco_nominal  # preços antigos sobem quando trazidos a valor presente
    assert first.preco_usd == pytest.approx(first.preco_nominal / 5.35, rel=1e-3)


def test_ranking_uses_last_month_and_min_collections(lakehouse):
    catalog, *_ = lakehouse
    ranking = (
        catalog.read("gold_ranking_municipios")
        .filter(F.col("produto") == "GASOLINA_C")
        .orderBy("rank_brasil")
        .collect()
    )
    assert [r.municipio for r in ranking] == ["São Paulo", "Salvador"]  # Goiânia tem só 1 coleta
    assert ranking[0].rank_brasil == 1 and ranking[0].rank_uf == 1


def test_ethanol_parity_and_brand_spread(lakehouse):
    catalog, *_ = lakehouse
    goiania = catalog.read("gold_paridade_etanol").filter(F.col("uf") == "GO").collect()[0]
    assert goiania.razao == pytest.approx(3.89 / 6.39, rel=1e-3)
    assert goiania.etanol_compensa is True
    vibra = (
        catalog.read("gold_bandeiras")
        .filter(
            (F.col("bandeira") == "VIBRA ENERGIA")
            & (F.col("produto") == "GASOLINA_C")
            & (F.col("ano_mes") == "2025-10-01")
        )
        .collect()[0]
    )
    assert vibra.spread_vs_branca_pct == pytest.approx((6.19 / 5.99 - 1) * 100, abs=0.01)


def test_incremental_silver_is_idempotent(spark, lakehouse):
    catalog, *_ = lakehouse
    before = catalog.read("silver_precos").count()
    metrics = pipeline.run_silver(spark, catalog)  # sem dados novos na bronze
    assert metrics["_total"] == 0
    assert catalog.read("silver_precos").count() == before
