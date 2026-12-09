from __future__ import annotations

import json
import sys
from pathlib import Path

import pytest

PROJECT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(PROJECT / "src"))
sys.path.insert(0, str(PROJECT / "ingestion"))

HEADER_OFICIAL = (
    '"Regiao - Sigla";"Estado - Sigla";"Municipio";"Revenda";"CNPJ da Revenda";"Nome da Rua";"Numero Rua";'
    '"Complemento";"Bairro";"Cep";"Produto";"Data da Coleta";"Valor de Venda";"Valor de Compra";'
    '"Unidade de Medida";"Bandeira"'
)


def _row(regiao, uf, mun, revenda, cnpj, produto, data, venda, bandeira, compra=""):
    return ";".join(
        [
            regiao,
            uf,
            mun,
            revenda,
            cnpj,
            "RUA A",
            "10",
            "",
            "CENTRO",
            "01001-000",
            produto,
            data,
            venda,
            compra,
            "R$ / litro",
            bandeira,
        ]
    )


# Semestral: UTF-8 com BOM, ';' e o cabeçalho oficial da ANP.
SEMESTRAL_ROWS = [
    _row(
        "SE",
        "SP",
        "SAO PAULO",
        "POSTO A",
        "12.345.678/0001-90",
        "GASOLINA",
        "06/10/2025",
        "6,19",
        "VIBRA ENERGIA",
        "5,70",
    ),
    _row(
        "SE",
        "SP",
        "SAO PAULO",
        "POSTO A",
        "12.345.678/0001-90",
        "GASOLINA",
        "06/10/2025",
        "6,19",
        "VIBRA ENERGIA",
        "5,70",
    ),  # duplicada
    _row(
        "SE",
        "SP",
        "SAO PAULO",
        "POSTO A",
        "12.345.678/0001-90",
        "ETANOL",
        "06/10/2025",
        "4,09",
        "VIBRA ENERGIA",
    ),
    _row(
        "SE", "SP", "SAO PAULO", "POSTO B", "98.765.432/0001-10", "GASOLINA", "06/10/2025", "5,99", "BRANCA"
    ),
    _row("SE", "SP", "SAO PAULO", "POSTO B", "98.765.432/0001-10", "ETANOL", "06/10/2025", "3,99", "BRANCA"),
    _row(
        "NE", "BA", "SALVADOR", "POSTO C", "11.111.111/0001-11", "GASOLINA", "07/10/2025", "6,49", "IPIRANGA"
    ),
    _row("NE", "BA", "SALVADOR", "POSTO C", "11.111.111/0001-11", "ETANOL", "07/10/2025", "4,79", "IPIRANGA"),
    _row(
        "S",
        "RS",
        "SANT'ANA DO LIVRAMENTO",
        "POSTO D",
        "22.222.222/0001-22",
        "DIESEL S10",
        "10/11/2025",
        "6,05",
        "RAIZEN",
    ),
    _row(
        "S",
        "RS",
        "SANTANA DO LIVRAMENTO",
        "POSTO D",
        "22.222.222/0001-22",
        "GNV",
        "10/11/2025",
        "4,99",
        "RAIZEN",
    ),
    _row(
        "CO",
        "GO",
        "CIDADE INEXISTENTE",
        "POSTO E",
        "33.333.333/0001-33",
        "GASOLINA",
        "10/11/2025",
        "6,39",
        "BRANCA",
    ),
    # inválidas -> quarentena
    _row(
        "SE", "SP", "SAO PAULO", "POSTO X", "44.444.444/0001-44", "GASOLINA", "06/10/2025", "0,00", "BRANCA"
    ),
    _row(
        "SE", "SP", "SAO PAULO", "POSTO Y", "55.555.555/0001-55", "GASOLINA", "31/02/2025", "6,00", "BRANCA"
    ),
    _row(
        "SE", "XX", "SAO PAULO", "POSTO Z", "66.666.666/0001-66", "GASOLINA", "06/10/2025", "6,00", "BRANCA"
    ),
    _row(
        "SE", "SP", "SAO PAULO", "POSTO W", "77.777.777/0001-77", "QUEROSENE", "06/10/2025", "6,00", "BRANCA"
    ),
]

# Mensal: cp1252, separador ',', cabeçalho variante, menos colunas e acentos nos nomes.
MENSAL_HEADER = "Regiao,Estado,Municipio,Revenda,CNPJ da Revenda,Produto,Data da Coleta,Valor de Venda,Unidade de Medida,Bandeira,Coluna Nova"
MENSAL_ROWS = [
    'SE,SP,SÃO PAULO,POSTO A,12.345.678/0001-90,GASOLINA,05/01/2026,"6,29",R$ / litro,VIBRA ENERGIA,x',
    'SE,SP,SÃO PAULO,POSTO B,98.765.432/0001-10,GASOLINA,05/01/2026,"6,09",R$ / litro,BRANCA,x',
    'SE,SP,SÃO PAULO,POSTO F,88.888.888/0001-88,GASOLINA,12/01/2026,"6,15",R$ / litro,SHELL,x',
    'SE,SP,SÃO PAULO,POSTO A,12.345.678/0001-90,ETANOL,05/01/2026,"4,19",R$ / litro,VIBRA ENERGIA,x',
    'NE,BA,SALVADOR,POSTO C,11.111.111/0001-11,GASOLINA,06/01/2026,"6,59",R$ / litro,IPIRANGA,x',
    'NE,BA,SALVADOR,POSTO G,99.999.999/0001-99,GASOLINA,06/01/2026,"6,69",R$ / litro,BRANCA,x',
    'NE,BA,SALVADOR,POSTO H,10.101.010/0001-10,GASOLINA,13/01/2026,"6,79",R$ / litro,BRANCA,x',
    'CO,GO,GOIÂNIA,POSTO I,12.121.212/0001-12,ETANOL,06/01/2026,"3,89",R$ / litro,BRANCA,x',
    'CO,GO,GOIÂNIA,POSTO I,12.121.212/0001-12,GASOLINA,06/01/2026,"6,39",R$ / litro,BRANCA,x',
]

MUNICIPIOS = [
    {
        "id": 3550308,
        "nome": "São Paulo",
        "uf_sigla": "SP",
        "uf_nome": "São Paulo",
        "regiao_sigla": "SE",
        "regiao_nome": "Sudeste",
    },
    {
        "id": 2927408,
        "nome": "Salvador",
        "uf_sigla": "BA",
        "uf_nome": "Bahia",
        "regiao_sigla": "NE",
        "regiao_nome": "Nordeste",
    },
    {
        "id": 4317103,
        "nome": "Sant'Ana do Livramento",
        "uf_sigla": "RS",
        "uf_nome": "Rio Grande do Sul",
        "regiao_sigla": "S",
        "regiao_nome": "Sul",
    },
    {
        "id": 5208707,
        "nome": "Goiânia",
        "uf_sigla": "GO",
        "uf_nome": "Goiás",
        "regiao_sigla": "CO",
        "regiao_nome": "Centro-Oeste",
    },
]

IPCA = [("01/09/2025", "0.48"), ("01/10/2025", "0.09"), ("01/11/2025", "0.18"), ("01/12/2025", "0.33")]
PTAX = [("01/10/2025", "5.40"), ("02/10/2025", "5.30"), ("03/11/2025", "5.35"), ("05/01/2026", "5.50")]


def raw_semestral() -> bytes:
    return ("﻿" + HEADER_OFICIAL + "\n" + "\n".join(SEMESTRAL_ROWS) + "\n").encode("utf-8")


def raw_mensal() -> bytes:
    return (MENSAL_HEADER + "\r\n" + "\r\n".join(MENSAL_ROWS) + "\r\n").encode("cp1252")


@pytest.fixture(scope="session")
def landing(tmp_path_factory) -> Path:
    """Landing idêntico ao produzido pelo extrator (passa pela mesma normalização)."""
    import sources

    root = tmp_path_factory.mktemp("landing")
    precos = root / "anp" / "precos"
    precos.mkdir(parents=True)
    for name, raw in (
        ("anp_semestral_2025_2.csv", raw_semestral()),
        ("anp_mensal_2026_01_gasolina_etanol.csv", raw_mensal()),
    ):
        text, _ = sources.normalize_csv(raw)
        (precos / name).write_text(text, encoding="utf-8")
    (root / "ibge").mkdir()
    (root / "ibge" / "municipios.jsonl").write_text(
        "\n".join(json.dumps(m, ensure_ascii=False) for m in MUNICIPIOS), encoding="utf-8"
    )
    (root / "bcb").mkdir()
    series = [{"serie": "ipca", "codigo": 433, "data": d, "valor": v} for d, v in IPCA]
    series += [{"serie": "ptax_venda", "codigo": 1, "data": d, "valor": v} for d, v in PTAX]
    (root / "bcb" / "series.jsonl").write_text("\n".join(json.dumps(s) for s in series), encoding="utf-8")
    return root


@pytest.fixture(scope="session")
def spark():
    from jobs.run_local import local_spark

    session = local_spark("tests")
    session.sparkContext.setLogLevel("ERROR")
    yield session
    session.stop()
