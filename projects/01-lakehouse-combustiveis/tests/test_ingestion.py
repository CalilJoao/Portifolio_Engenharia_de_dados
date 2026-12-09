from __future__ import annotations

import csv
import io

import sources
from combustiveis.config import CANONICAL_COLUMNS
from combustiveis.text import normalize_header, normalize_place
from conftest import raw_mensal, raw_semestral

HTML = """
<a href="https://www.gov.br/anp/x/arquivos/shpc/dsas/ca/ca-2025-01.zip">1º sem</a>
<a href="https://www.gov.br/anp/x/arquivos/shpc/dsas/ca/ca-2025-02.zip">2º sem</a>
<a href="https://www.gov.br/anp/x/arquivos/shpc/dsas/ca/ca-2024-02.zip">2º sem 24</a>
<a href="https://www.gov.br/anp/x/arquivos/shpc/dsan/2025/precos-gasolina-etanol-12.csv">dez</a>
<a href="https://www.gov.br/anp/x/arquivos/shpc/dsan/2026/01-dados-abertos-precos-gasolina-etanol.csv">jan</a>
<a href="https://www.gov.br/anp/x/arquivos/shpc/dsan/2026/02-cados-abertos-preco-gasolina-etanol.csv">fev typo</a>
<a href="https://www.gov.br/anp/x/arquivos/shpc/dsan/2026/04-dados-abertos-precos-diesel-gnv">abr sem extensão</a>
<a href="https://www.gov.br/anp/x/arquivos/shpc/dsan/2026/01-dados-abertos-precos-glp.csv">glp (ignorar)</a>
"""


def test_normalize_header_variants():
    assert normalize_header('"Estado - Sigla"') == "estado_sigla"
    assert normalize_header("﻿Regiao - Sigla") == "regiao_sigla"
    assert normalize_header("Município") == "municipio"


def test_normalize_place_handles_accents_and_apostrophes():
    assert normalize_place("Sant'Ana do Livramento") == "SANTANA DO LIVRAMENTO"
    assert normalize_place("  São   Paulo ") == "SAO PAULO"
    assert normalize_place("Goiânia") == "GOIANIA"


def test_parse_anp_links_is_robust_to_inconsistent_names():
    files = sources.parse_anp_links(HTML)
    kinds = {(f.kind, f.year, f.period) for f in files}
    assert ("semestral", 2025, 2) in kinds
    assert ("mensal", 2026, 2) in kinds  # nome com typo
    assert ("mensal", 2026, 4) in kinds  # link sem .csv
    assert not any("glp" in f.url for f in files)


def test_select_anp_files_takes_last_semesters_and_uncovered_months():
    selected = sources.select_anp_files(sources.parse_anp_links(HTML), semesters=2)
    semestrais = [(f.year, f.period) for f in selected if f.kind == "semestral"]
    mensais = [(f.year, f.period) for f in selected if f.kind == "mensal"]
    assert semestrais == [(2025, 1), (2025, 2)]
    assert (2025, 12) not in mensais  # coberto pelo ZIP do 2º semestre
    assert mensais == [(2026, 1), (2026, 2), (2026, 4)]


def test_normalize_csv_canonical_layout_from_cp1252_comma_file():
    text, meta = sources.normalize_csv(raw_mensal())
    rows = list(csv.reader(io.StringIO(text), delimiter=";"))
    assert rows[0] == CANONICAL_COLUMNS
    assert meta["encoding_original"] in ("cp1252", "latin-1")
    assert meta["delimitador_original"] == ","
    assert "Coluna Nova" in meta["colunas_descartadas"]
    assert "valor_compra" in meta["colunas_ausentes"]
    first = dict(zip(rows[0], rows[1], strict=True))
    assert first["municipio"] == "SÃO PAULO"
    assert first["valor_venda"] == "6,29"
    assert first["uf"] == "SP"


def test_normalize_csv_official_header_with_bom():
    text, meta = sources.normalize_csv(raw_semestral())
    assert text.splitlines()[0] == ";".join(CANONICAL_COLUMNS)
    assert meta["encoding_original"] == "utf-8-sig"
    assert meta["colunas_descartadas"] == []


def test_flatten_municipio_falls_back_when_microrregiao_is_null():
    novo = {
        "id": 5101837,
        "nome": "Boa Esperança do Norte",
        "microrregiao": None,
        "regiao-imediata": {
            "regiao-intermediaria": {
                "UF": {
                    "sigla": "MT",
                    "nome": "Mato Grosso",
                    "regiao": {"sigla": "CO", "nome": "Centro-Oeste"},
                }
            }
        },
    }
    flat = sources.flatten_municipio(novo)
    assert flat["uf_sigla"] == "MT" and flat["regiao_sigla"] == "CO"
