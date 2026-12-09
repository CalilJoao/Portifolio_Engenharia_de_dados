"""API de dados + site do portfólio.

Camada de serving: DuckDB lê os Parquet gold publicados pelo CI e responde em JSON.
Tudo é somente leitura, as consultas são parametrizadas e os filtros validados.

    uvicorn app.main:app --reload       (a partir de portal/)
"""

from __future__ import annotations

import json
import os
import re
import threading
from datetime import date, datetime
from decimal import Decimal
from pathlib import Path
from typing import Annotated, Any

import duckdb
from fastapi import FastAPI, HTTPException, Query
from fastapi.middleware.cors import CORSMiddleware
from fastapi.middleware.gzip import GZipMiddleware
from fastapi.responses import FileResponse, JSONResponse
from fastapi.staticfiles import StaticFiles

ROOT = Path(__file__).resolve().parents[1]
DATA = Path(os.environ.get("PORTAL_DATA_DIR", ROOT / "data"))
STATIC = ROOT / "static"

PRODUTOS = {
    "GASOLINA_C": "Gasolina comum",
    "GASOLINA_ADITIVADA": "Gasolina aditivada",
    "ETANOL": "Etanol hidratado",
    "DIESEL_S10": "Diesel S10",
    "DIESEL_S500": "Diesel S500",
    "GNV": "GNV",
}
UFS = {
    "AC", "AL", "AP", "AM", "BA", "CE", "DF", "ES", "GO", "MA", "MT", "MS", "MG", "PA",
    "PB", "PR", "PE", "PI", "RJ", "RN", "RS", "RO", "RR", "SC", "SP", "SE", "TO",
}  # fmt: skip

app = FastAPI(
    title="Portfólio de Engenharia de Dados — API",
    description=(
        "Camada de serving dos três projetos do portfólio: preços de combustíveis (ANP/IBGE/BCB), "
        "e-commerce dimensional (Olist + dbt) e streaming com CDC. Dados gold publicados pelo CI."
    ),
    version="1.0.0",
    docs_url="/api/docs",
    redoc_url=None,
    openapi_url="/api/openapi.json",
)
app.add_middleware(GZipMiddleware, minimum_size=1024)
app.add_middleware(CORSMiddleware, allow_origins=["*"], allow_methods=["GET"], allow_headers=["*"])

_local = threading.local()


def con() -> duckdb.DuckDBPyConnection:
    """Uma conexão DuckDB em memória por thread (o pool do FastAPI usa várias)."""
    if not hasattr(_local, "con"):
        _local.con = duckdb.connect()
    return _local.con


def parquet(rel: str) -> str:
    path = DATA / rel
    if not path.exists():
        raise HTTPException(
            status_code=503, detail=f"Dados de '{rel}' ainda não publicados. Rode o workflow data-refresh."
        )
    return f"read_parquet('{path.as_posix()}')"


def _jsonable(value: Any) -> Any:
    if isinstance(value, datetime | date):
        return value.isoformat()
    if isinstance(value, Decimal):
        return float(value)
    return value


def rows(sql: str, params: list | None = None) -> list[dict]:
    cur = con().execute(sql, params or [])
    cols = [d[0] for d in cur.description]
    return [{c: _jsonable(v) for c, v in zip(cols, r, strict=True)} for r in cur.fetchall()]


def cached(payload: Any, max_age: int = 600) -> JSONResponse:
    return JSONResponse(payload, headers={"Cache-Control": f"public, max-age={max_age}"})


def check_produto(produto: str) -> str:
    if produto not in PRODUTOS:
        raise HTTPException(422, f"produto deve ser um de {sorted(PRODUTOS)}")
    return produto


def check_uf(uf: str | None) -> str | None:
    if uf is not None and uf.upper() not in UFS:
        raise HTTPException(422, "uf inválida")
    return uf.upper() if uf else None


# ============================================================ geral
@app.get("/api/health", tags=["geral"])
def health() -> dict:
    return {"status": "ok", "dados": DATA.exists()}


@app.get(
    "/api/meta",
    tags=["geral"],
    summary="Metadados da última publicação (contagens por camada, testes, datas)",
)
def meta() -> JSONResponse:
    path = DATA / "meta.json"
    if not path.exists():
        raise HTTPException(503, "meta.json ainda não publicado")
    return cached(json.loads(path.read_text(encoding="utf-8")), 120)


@app.get(
    "/api/arquivos", tags=["geral"], summary="Arquivos Parquet publicados (fonte do Power BI e downloads)"
)
def arquivos() -> JSONResponse:
    files = [
        {
            "arquivo": p.relative_to(DATA).as_posix(),
            "url": f"/data/{p.relative_to(DATA).as_posix()}",
            "bytes": p.stat().st_size,
        }
        for p in sorted(DATA.rglob("*.parquet"))
    ]
    return cached(files, 300)


# ============================================================ combustíveis
@app.get("/api/combustiveis/produtos", tags=["combustíveis"])
def produtos() -> dict:
    return PRODUTOS


@app.get(
    "/api/combustiveis/precos-mensais",
    tags=["combustíveis"],
    summary="Preço nacional mensal: nominal, real (IPCA) e em US$",
)
def precos_mensais(produto: str = "GASOLINA_C") -> JSONResponse:
    check_produto(produto)
    return cached(
        rows(
            f"SELECT * FROM {parquet('combustiveis/precos_mensais_real.parquet')} WHERE produto = ? ORDER BY ano_mes",
            [produto],
        )
    )


@app.get(
    "/api/combustiveis/precos-semanais",
    tags=["combustíveis"],
    summary="Série semanal por UF (ou Brasil, ponderado por coletas)",
)
def precos_semanais(produto: str = "GASOLINA_C", uf: str | None = None) -> JSONResponse:
    check_produto(produto)
    uf = check_uf(uf)
    src = parquet("combustiveis/precos_semanais.parquet")
    if uf:
        sql = f"SELECT semana, uf, preco_medio, preco_mediano, preco_min, preco_max, qtd_postos FROM {src} WHERE produto = ? AND uf = ? ORDER BY semana"
        return cached(rows(sql, [produto, uf]))
    sql = f"""
        SELECT semana, 'BR' AS uf,
               round(sum(preco_medio * qtd_coletas) / sum(qtd_coletas), 4) AS preco_medio,
               sum(qtd_postos) AS qtd_postos
        FROM {src} WHERE produto = ? GROUP BY semana ORDER BY semana"""
    return cached(rows(sql, [produto]))


@app.get(
    "/api/combustiveis/ultima-semana",
    tags=["combustíveis"],
    summary="Preço médio por UF na semana mais recente",
)
def ultima_semana(produto: str = "GASOLINA_C") -> JSONResponse:
    check_produto(produto)
    src = parquet("combustiveis/precos_semanais.parquet")
    sql = f"""
        SELECT semana, uf, regiao_sigla, preco_medio, qtd_postos
        FROM {src}
        WHERE produto = ? AND semana = (SELECT max(semana) FROM {src} WHERE produto = ?)
        ORDER BY preco_medio"""
    return cached(rows(sql, [produto, produto]))


@app.get(
    "/api/combustiveis/ranking", tags=["combustíveis"], summary="Municípios mais baratos/caros no último mês"
)
def ranking(
    produto: str = "GASOLINA_C",
    uf: str | None = None,
    ordem: Annotated[str, Query(pattern="^(baratos|caros)$")] = "baratos",
    limite: Annotated[int, Query(ge=1, le=100)] = 10,
) -> JSONResponse:
    check_produto(produto)
    uf = check_uf(uf)
    direction = "ASC" if ordem == "baratos" else "DESC"
    where, params = "produto = ?", [produto]
    if uf:
        where += " AND uf = ?"
        params.append(uf)
    sql = f"SELECT * FROM {parquet('combustiveis/ranking_municipios.parquet')} WHERE {where} ORDER BY preco_medio {direction} LIMIT {limite}"
    return cached(rows(sql, params))


@app.get(
    "/api/combustiveis/paridade-etanol",
    tags=["combustíveis"],
    summary="Etanol x gasolina por UF na semana mais recente",
)
def paridade() -> JSONResponse:
    src = parquet("combustiveis/paridade_etanol.parquet")
    return cached(rows(f"SELECT * FROM {src} WHERE semana = (SELECT max(semana) FROM {src}) ORDER BY razao"))


@app.get(
    "/api/combustiveis/bandeiras",
    tags=["combustíveis"],
    summary="Spread de preço por bandeira contra bandeira branca (último mês)",
)
def bandeiras(produto: str = "GASOLINA_C", minimo_postos: Annotated[int, Query(ge=1)] = 30) -> JSONResponse:
    check_produto(produto)
    src = parquet("combustiveis/bandeiras.parquet")
    sql = f"""SELECT * FROM {src}
              WHERE produto = ? AND qtd_postos >= ? AND ano_mes = (SELECT max(ano_mes) FROM {src})
              ORDER BY spread_vs_branca_pct DESC"""
    return cached(rows(sql, [produto, minimo_postos]))


@app.get(
    "/api/combustiveis/qualidade",
    tags=["combustíveis"],
    summary="Histórico de qualidade de dados por execução",
)
def qualidade() -> JSONResponse:
    data = rows(f"SELECT * FROM {parquet('combustiveis/qualidade.parquet')} ORDER BY executado_em DESC")
    for r in data:
        r["regras"] = json.loads(r.pop("regras_json") or "{}")
        r["contagens"] = json.loads(r.pop("contagens_json") or "{}")
    return cached(data)


# ============================================================ olist
@app.get("/api/olist/kpis-mensais", tags=["e-commerce"])
def kpis_mensais(somente_representativos: bool = True) -> JSONResponse:
    where = "WHERE is_representative_month" if somente_representativos else ""
    return cached(
        rows(f"SELECT * FROM {parquet('olist/kpis_mensais.parquet')} {where} ORDER BY month_start"), 3600
    )


@app.get("/api/olist/categorias", tags=["e-commerce"])
def categorias(limite: Annotated[int, Query(ge=1, le=100)] = 15) -> JSONResponse:
    return cached(
        rows(f"SELECT * FROM {parquet('olist/categorias.parquet')} ORDER BY gmv_rank LIMIT {limite}"), 3600
    )


@app.get("/api/olist/entregas-uf", tags=["e-commerce"])
def entregas_uf() -> JSONResponse:
    return cached(
        rows(f"SELECT * FROM {parquet('olist/entregas_uf.parquet')} ORDER BY late_delivery_pct DESC"), 3600
    )


@app.get(
    "/api/olist/coortes",
    tags=["e-commerce"],
    summary="Matriz de retenção (coortes com ao menos 100 clientes)",
)
def coortes(meses: Annotated[int, Query(ge=1, le=24)] = 12) -> JSONResponse:
    sql = f"""SELECT * FROM {parquet("olist/coortes.parquet")}
              WHERE cohort_size >= 100 AND months_since_first <= ? ORDER BY cohort_month, months_since_first"""
    return cached(rows(sql, [meses]), 3600)


@app.get("/api/olist/vendedores", tags=["e-commerce"])
def vendedores(
    tier: Annotated[str | None, Query(pattern="^(ouro|prata|atencao|iniciante)$")] = None,
    limite: Annotated[int, Query(ge=1, le=200)] = 20,
) -> JSONResponse:
    src = parquet("olist/vendedores.parquet")
    if tier:
        return cached(
            rows(f"SELECT * FROM {src} WHERE tier = ? ORDER BY gmv DESC LIMIT {limite}", [tier]), 3600
        )
    summary = rows(
        f"SELECT tier, count(*) AS vendedores, round(sum(gmv), 2) AS gmv FROM {src} GROUP BY tier ORDER BY gmv DESC"
    )
    return cached(summary, 3600)


# ============================================================ streaming
@app.get("/api/streaming/metricas", tags=["streaming"])
def streaming_metricas() -> JSONResponse:
    path = DATA / "streaming" / "metricas.json"
    if not path.exists():
        raise HTTPException(503, "métricas de streaming ainda não publicadas")
    return cached(json.loads(path.read_text(encoding="utf-8")))


@app.get(
    "/api/streaming/janelas",
    tags=["streaming"],
    summary="Receita por janela de 15 minutos (somente janelas fechadas pelo watermark)",
)
def janelas() -> JSONResponse:
    sql = f"""SELECT janela_inicio, sum(pedidos_pagos) AS pedidos_pagos, round(sum(receita), 2) AS receita
              FROM {parquet("streaming/janelas.parquet")} GROUP BY 1 ORDER BY 1"""
    return cached(rows(sql))


@app.get("/api/streaming/status-pedidos", tags=["streaming"])
def status_pedidos() -> JSONResponse:
    return cached(rows(f"SELECT * FROM {parquet('streaming/status_pedidos.parquet')}"))


@app.get(
    "/api/streaming/clientes/exemplos",
    tags=["streaming"],
    summary="Clientes com mais versões na SCD2 (bons para inspecionar)",
)
def clientes_exemplos(limite: Annotated[int, Query(ge=1, le=50)] = 8) -> JSONResponse:
    sql = f"""SELECT customer_id, count(*) AS versoes, bool_or(is_current) AS ativo
              FROM {parquet("streaming/clientes_scd2.parquet")} GROUP BY 1 ORDER BY versoes DESC, customer_id LIMIT {limite}"""
    return cached(rows(sql))


@app.get(
    "/api/streaming/clientes/{customer_id}/historico",
    tags=["streaming"],
    summary="Linha do tempo SCD2 de um cliente",
)
def cliente_historico(customer_id: str) -> JSONResponse:
    if not re.fullmatch(r"cli-\d{5}", customer_id):
        raise HTTPException(422, "customer_id no formato cli-00000")
    data = rows(
        f'SELECT * FROM {parquet("streaming/clientes_scd2.parquet")} WHERE customer_id = ? ORDER BY "__START_AT"',
        [customer_id],
    )
    if not data:
        raise HTTPException(404, "cliente não encontrado")
    return cached(data)


# ============================================================ arquivos estáticos
@app.get("/", include_in_schema=False)
def index() -> FileResponse:
    return FileResponse(STATIC / "index.html")


app.mount("/data", StaticFiles(directory=DATA, check_dir=False), name="data")
app.mount(
    "/dbt-docs", StaticFiles(directory=STATIC / "dbt-docs", html=True, check_dir=False), name="dbt-docs"
)
app.mount("/", StaticFiles(directory=STATIC), name="static")
