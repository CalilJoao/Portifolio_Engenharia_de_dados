from __future__ import annotations

import pytest
from combustiveis import bronze, silver
from combustiveis.text import normalize_place
from pyspark.sql import functions as F


@pytest.fixture(scope="module")
def bronze_df(spark, landing):
    return bronze.read_anp_batch(spark, f"{landing}/anp/precos/")


@pytest.fixture(scope="module")
def municipios(spark, landing):
    return silver.build_silver_municipios(bronze.read_json_snapshot(spark, f"{landing}/ibge/"))


@pytest.fixture(scope="module")
def silver_result(bronze_df, municipios):
    valid, quarantine, checked = silver.build_silver_precos(bronze_df, municipios)
    return valid.cache(), quarantine.cache(), checked.cache()


def test_spark_normalize_matches_python(spark):
    names = ["Sant'Ana do Livramento", "SÃO PAULO", "Goiânia", "  Embu-Guaçu "]
    df = spark.createDataFrame([(n,) for n in names], ["n"]).select(
        silver.normalize_text(F.col("n")).alias("x")
    )
    assert [r.x for r in df.collect()] == [normalize_place(n) for n in names]


def test_parsers(spark):
    df = spark.createDataFrame(
        [("5,79", "06/10/2025"), ("", "31/02/2025"), ("6.10", "2025-10-07")], ["v", "d"]
    )
    rows = df.select(
        silver.parse_decimal_br(F.col("v")).alias("v"), silver.parse_date_br(F.col("d")).alias("d")
    ).collect()
    assert rows[0].v == pytest.approx(5.79) and str(rows[0].d) == "2025-10-06"
    assert rows[1].v is None and rows[1].d is None
    assert rows[2].v == pytest.approx(6.10) and str(rows[2].d) == "2025-10-07"


def test_bronze_has_canonical_columns_and_lineage(bronze_df):
    assert {"uf", "produto", "valor_venda", "_source_file", "_ingested_at"} <= set(bronze_df.columns)
    assert bronze_df.count() == 23  # 14 semestrais + 9 mensais, tudo preservado na bronze


def test_quarantine_catches_each_critical_rule(silver_result):
    _, quarantine, _ = silver_result
    reasons = {r for row in quarantine.select("_dq_falhas").collect() for r in row._dq_falhas}
    assert reasons == {
        "preco_venda_fora_da_faixa",
        "data_coleta_invalida",
        "uf_invalida",
        "produto_desconhecido",
    }
    assert quarantine.count() == 4


def test_deduplication_and_products(silver_result):
    valid, _, _ = silver_result
    assert valid.count() == 18  # 23 - 1 duplicada - 4 inválidas
    assert valid.groupBy("id").count().filter("count > 1").count() == 0
    assert {r.produto for r in valid.select("produto").distinct().collect()} == {
        "GASOLINA_C",
        "ETANOL",
        "DIESEL_S10",
        "GNV",
    }


def test_ibge_enrichment_and_non_critical_alert(silver_result):
    valid, _, checked = silver_result
    livramento = valid.filter(F.col("uf") == "RS").select("cod_ibge").distinct().collect()
    assert [r.cod_ibge for r in livramento] == [4317103]  # com e sem apóstrofo casam
    sem_codigo = valid.filter(F.col("cod_ibge").isNull()).select("municipio").distinct().collect()
    assert [r.municipio for r in sem_codigo] == ["CIDADE INEXISTENTE"]  # fica na silver, só alerta
    alertas = checked.filter(F.array_contains("_dq_alertas", "municipio_sem_codigo_ibge")).count()
    assert alertas == 2  # a linha com UF "XX" também não casa (e já está na quarentena)


def test_indicadores_chain_ipca(spark, landing):
    ind = silver.build_silver_indicadores(bronze.read_json_snapshot(spark, f"{landing}/bcb/")).collect()
    by_month = {str(r.ano_mes): r for r in ind}
    expected = 1.0048 * 1.0009
    assert by_month["2025-10-01"].ipca_indice == pytest.approx(expected)
    assert by_month["2025-10-01"].ptax_media == pytest.approx(5.35)
    assert by_month["2026-01-01"].ipca_indice is None  # IPCA ainda não divulgado
