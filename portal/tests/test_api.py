"""Testes da API com os dados publicados em portal/data (Olist e streaming são reais)."""

from __future__ import annotations

import pytest
from app.main import DATA, app
from fastapi.testclient import TestClient

client = TestClient(app)
needs_olist = pytest.mark.skipif(
    not (DATA / "olist" / "kpis_mensais.parquet").exists(), reason="dados olist não publicados"
)
needs_stream = pytest.mark.skipif(
    not (DATA / "streaming" / "janelas.parquet").exists(), reason="dados streaming não publicados"
)


def test_health_and_index():
    assert client.get("/api/health").json()["status"] == "ok"
    page = client.get("/")
    assert page.status_code == 200 and "João Rossini" in page.text


def test_openapi_lists_all_domains():
    tags = {
        t
        for path in client.get("/api/openapi.json").json()["paths"].values()
        for op in path.values()
        for t in op["tags"]
    }
    assert {"geral", "combustíveis", "e-commerce", "streaming"} <= tags


def test_input_validation_rejects_bad_values():
    assert client.get("/api/combustiveis/precos-mensais", params={"produto": "QUEROSENE"}).status_code == 422
    assert client.get("/api/combustiveis/ranking", params={"ordem": "aleatorio"}).status_code == 422
    assert client.get("/api/combustiveis/ranking", params={"limite": 1000}).status_code == 422
    assert client.get("/api/combustiveis/precos-semanais", params={"uf": "XX"}).status_code == 422
    assert client.get("/api/streaming/clientes/1;drop/historico").status_code in (404, 422)


@needs_olist
def test_olist_endpoints_return_real_marts():
    kpis = client.get("/api/olist/kpis-mensais").json()
    assert len(kpis) >= 18 and all(r["is_representative_month"] for r in kpis)
    cats = client.get("/api/olist/categorias", params={"limite": 5}).json()
    assert [c["gmv_rank"] for c in cats] == [1, 2, 3, 4, 5]
    tiers = {r["tier"] for r in client.get("/api/olist/vendedores").json()}
    assert tiers == {"ouro", "prata", "atencao", "iniciante"}
    assert client.get("/api/olist/vendedores", params={"tier": "ouro", "limite": 3}).status_code == 200


@needs_stream
def test_streaming_scd2_history_is_ordered():
    example = client.get("/api/streaming/clientes/exemplos").json()[0]
    hist = client.get(f"/api/streaming/clientes/{example['customer_id']}/historico").json()
    starts = [h["__START_AT"] for h in hist]
    assert starts == sorted(starts) and len(hist) == example["versoes"]
    assert sum(h["is_current"] for h in hist) <= 1
    assert client.get("/api/streaming/clientes/cli-99999/historico").status_code == 404


def test_parquet_files_are_downloadable():
    files = client.get("/api/arquivos").json()
    if files:
        assert client.get(files[0]["url"]).status_code == 200
