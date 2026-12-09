"""Normalização de texto usada tanto na ingestão (Python puro) quanto no Spark."""

from __future__ import annotations

import re
import unicodedata

_NON_ALNUM = re.compile(r"[^a-z0-9]+")
_SPACES = re.compile(r"\s+")


def strip_accents(value: str) -> str:
    """Remove acentos preservando as letras base: 'São Paulo' -> 'Sao Paulo'."""
    nfkd = unicodedata.normalize("NFKD", value)
    return "".join(ch for ch in nfkd if not unicodedata.combining(ch))


def normalize_header(header: str) -> str:
    """Converte cabeçalhos heterogêneos da ANP em snake_case estável.

    >>> normalize_header('"Estado - Sigla"')
    'estado_sigla'
    >>> normalize_header("﻿Regiao - Sigla")
    'regiao_sigla'
    >>> normalize_header("Valor de Venda")
    'valor_de_venda'
    """
    cleaned = strip_accents(header.replace("﻿", "").strip().strip('"').lower())
    return _NON_ALNUM.sub("_", cleaned).strip("_")


def normalize_place(name: str | None) -> str | None:
    """Chave de junção para nomes de municípios (ANP x IBGE).

    Caixa alta, sem acento, sem pontuação e com espaços colapsados:
    "Sant'Ana do Livramento" -> "SANTANA DO LIVRAMENTO".
    """
    if name is None:
        return None
    value = strip_accents(name).upper().replace("'", "").replace("`", "")
    value = re.sub(r"[^A-Z0-9 ]", " ", value)
    return _SPACES.sub(" ", value).strip()
