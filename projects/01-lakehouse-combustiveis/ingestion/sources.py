"""Extratores das fontes públicas. Rodam fora do Databricks (GitHub Actions).

Por que fora? O Databricks Free Edition restringe a internet de saída a domínios
confiáveis; gov.br e a API do BCB não estão garantidos nessa lista. O padrão
"extrair na borda, processar no lakehouse" é o mesmo usado em ambientes corporativos
com rede privada.
"""

from __future__ import annotations

import csv
import io
import json
import logging
import re
import time
import zipfile
from dataclasses import dataclass
from datetime import date
from pathlib import Path

import requests

log = logging.getLogger("ingestion")

ANP_PAGE = "https://www.gov.br/anp/pt-br/centrais-de-conteudo/dados-abertos/serie-historica-de-precos-de-combustiveis"
BCB_URL = "https://api.bcb.gov.br/dados/serie/bcdata.sgs.{code}/dados"
IBGE_URL = "https://servicodados.ibge.gov.br/api/v1/localidades/municipios"
USER_AGENT = "Mozilla/5.0 (portfolio-engenharia-de-dados; +https://github.com/CalilJoao/Portifolio_Engenharia_de_dados)"


def http_get(
    url: str, *, params: dict | None = None, retries: int = 4, timeout: int = 120
) -> requests.Response:
    """GET com retry exponencial: fontes governamentais oscilam com frequência."""
    last_error: Exception | None = None
    for attempt in range(retries):
        try:
            resp = requests.get(url, params=params, timeout=timeout, headers={"User-Agent": USER_AGENT})
            if resp.status_code == 200:
                return resp
            last_error = RuntimeError(f"HTTP {resp.status_code} em {url}")
        except requests.RequestException as exc:  # pragma: no cover - rede
            last_error = exc
        wait = 2**attempt * 3
        log.warning("Falha (%s). Nova tentativa em %ss", last_error, wait)
        time.sleep(wait)
    raise RuntimeError(f"Desisti de {url}: {last_error}")


# --------------------------------------------------------------------------- ANP
@dataclass(frozen=True, order=True)
class AnpFile:
    year: int
    period: int  # semestre (1-2) para ZIP; mês (1-12) para mensal
    kind: str  # "semestral" | "mensal"
    url: str

    @property
    def last_month(self) -> tuple[int, int]:
        return (self.year, self.period * 6) if self.kind == "semestral" else (self.year, self.period)

    @property
    def name(self) -> str:
        if self.kind == "semestral":
            return f"anp_semestral_{self.year}_{self.period}"
        product = "diesel_gnv" if "diesel" in self.url else "gasolina_etanol"
        return f"anp_mensal_{self.year}_{self.period:02d}_{product}"


_SEMESTER_RE = re.compile(r'href="([^"]*/shpc/dsas/ca/ca-(\d{4})-0([12])\.zip)"')
_MONTHLY_RE = re.compile(r'href="([^"]*/shpc/dsan/(\d{4})/([^"]+))"')
_MONTH_IN_NAME = re.compile(r"(?:^(\d{2})-)|(?:-(\d{2})(?:\.csv)?$)")


def parse_anp_links(html: str) -> list[AnpFile]:
    """Extrai os links de combustíveis automotivos da página de dados abertos.

    A ANP não segue um padrão único de nomes (há até typos como "cados-abertos"),
    por isso a detecção é por pasta + produto, e o mês é inferido do nome do arquivo.
    """
    files: set[AnpFile] = set()
    for url, year, sem in _SEMESTER_RE.findall(html):
        files.add(AnpFile(int(year), int(sem), "semestral", url))
    for url, year, fname in _MONTHLY_RE.findall(html):
        lower = fname.lower()
        if not ("diesel-gnv" in lower or "gasolina-etanol" in lower):
            continue
        match = _MONTH_IN_NAME.search(lower)
        if not match:
            continue
        month = int(match.group(1) or match.group(2))
        if 1 <= month <= 12:
            files.add(AnpFile(int(year), month, "mensal", url))
    return sorted(files)


def select_anp_files(files: list[AnpFile], semesters: int) -> list[AnpFile]:
    """Últimos N semestres em ZIP + meses posteriores ainda sem ZIP semestral."""
    semestral = sorted(f for f in files if f.kind == "semestral")[-semesters:] if semesters else []
    covered_until = max((f.last_month for f in semestral), default=(0, 0))
    monthly = [f for f in files if f.kind == "mensal" and f.last_month > covered_until]
    return semestral + sorted(monthly)


def _decode(raw: bytes) -> tuple[str, str]:
    for encoding in ("utf-8-sig", "cp1252", "latin-1"):
        try:
            return raw.decode(encoding), encoding
        except UnicodeDecodeError:
            continue
    raise ValueError("encoding não reconhecido")  # pragma: no cover - latin-1 sempre decodifica


def normalize_csv(raw: bytes) -> tuple[str, dict]:
    """Converte qualquer variante da ANP para um CSV canônico: UTF-8, ';' e cabeçalho fixo.

    Normalizar o cabeçalho na borda garante que todos os arquivos do landing tenham as
    mesmas colunas na mesma ordem. Colunas desconhecidas são descartadas e registradas
    no manifesto, o que torna mudanças de layout da fonte visíveis (schema drift).
    """
    from combustiveis.config import CANONICAL_COLUMNS, COLUMN_ALIASES
    from combustiveis.text import normalize_header

    text, encoding = _decode(raw)
    first_line = text.split("\n", 1)[0]
    delimiter = ";" if first_line.count(";") >= first_line.count(",") else ","
    reader = csv.reader(io.StringIO(text), delimiter=delimiter)
    header = next(reader)
    positions: dict[str, int] = {}
    dropped: list[str] = []
    for idx, name in enumerate(header):
        canonical = COLUMN_ALIASES.get(normalize_header(name))
        if canonical and canonical not in positions:
            positions[canonical] = idx
        else:
            dropped.append(name.strip())
    missing = [c for c in CANONICAL_COLUMNS if c not in positions]

    out = io.StringIO()
    writer = csv.writer(out, delimiter=";", quoting=csv.QUOTE_MINIMAL, lineterminator="\n")
    writer.writerow(CANONICAL_COLUMNS)
    rows = 0
    for row in reader:
        if not row or all(not cell.strip() for cell in row):
            continue
        writer.writerow(
            row[positions[c]].strip() if c in positions and positions[c] < len(row) else ""
            for c in CANONICAL_COLUMNS
        )
        rows += 1
    meta = {
        "encoding_original": encoding,
        "delimitador_original": delimiter,
        "linhas": rows,
        "colunas_descartadas": dropped,
        "colunas_ausentes": missing,
    }
    return out.getvalue(), meta


def extract_anp(dest: Path, semesters: int, html: str | None = None) -> list[dict]:
    html = html if html is not None else http_get(ANP_PAGE).text
    files = select_anp_files(parse_anp_links(html), semesters)
    if not files:
        raise RuntimeError("Nenhum arquivo da ANP encontrado: o layout da página mudou?")
    out_dir = dest / "anp" / "precos"
    out_dir.mkdir(parents=True, exist_ok=True)
    manifest = []
    for f in files:
        log.info("ANP: baixando %s", f.url)
        payload = http_get(f.url, timeout=600).content
        blobs: list[tuple[str, bytes]] = []
        if f.url.endswith(".zip") or payload[:2] == b"PK":
            with zipfile.ZipFile(io.BytesIO(payload)) as zf:
                blobs = [(n, zf.read(n)) for n in zf.namelist() if n.lower().endswith(".csv")]
        else:
            blobs = [(f.url.rsplit("/", 1)[-1], payload)]
        for idx, (inner_name, blob) in enumerate(blobs):
            text, meta = normalize_csv(blob)
            target = out_dir / f"{f.name}{'' if len(blobs) == 1 else f'_{idx}'}.csv"
            target.write_text(text, encoding="utf-8")
            manifest.append(
                {"fonte": "anp", "url": f.url, "arquivo_interno": inner_name, "destino": target.name, **meta}
            )
    return manifest


# --------------------------------------------------------------------------- BCB
def extract_bcb(dest: Path, start: date, today: date | None = None) -> list[dict]:
    """SGS em janelas anuais (a API limita consultas de séries diárias a 10 anos)."""
    from combustiveis.config import BCB_SERIES

    today = today or date.today()
    out_dir = dest / "bcb"
    out_dir.mkdir(parents=True, exist_ok=True)
    manifest = []
    for serie, code in BCB_SERIES.items():
        records = []
        for year in range(start.year, today.year + 1):
            params = {
                "formato": "json",
                "dataInicial": f"01/01/{year}",
                "dataFinal": f"31/12/{year}" if year < today.year else today.strftime("%d/%m/%Y"),
            }
            resp = http_get(BCB_URL.format(code=code), params=params)
            records += [{"serie": serie, "codigo": code, **r} for r in resp.json()]
        target = out_dir / f"{serie}.jsonl"
        target.write_text("\n".join(json.dumps(r, ensure_ascii=False) for r in records), encoding="utf-8")
        manifest.append(
            {"fonte": "bcb", "serie": serie, "codigo": code, "destino": target.name, "linhas": len(records)}
        )
    return manifest


# --------------------------------------------------------------------------- IBGE
def flatten_municipio(m: dict) -> dict:
    """A API às vezes traz ``microrregiao`` nulo (municípios novos); cai para região imediata."""
    uf = None
    micro = m.get("microrregiao") or {}
    if micro:
        uf = micro.get("mesorregiao", {}).get("UF")
    if not uf:
        uf = (m.get("regiao-imediata") or {}).get("regiao-intermediaria", {}).get("UF")
    uf = uf or {}
    regiao = uf.get("regiao") or {}
    return {
        "id": m["id"],
        "nome": m["nome"],
        "uf_sigla": uf.get("sigla"),
        "uf_nome": uf.get("nome"),
        "regiao_sigla": regiao.get("sigla"),
        "regiao_nome": regiao.get("nome"),
    }


def extract_ibge(dest: Path) -> list[dict]:
    data = http_get(IBGE_URL).json()
    rows = [flatten_municipio(m) for m in data]
    out_dir = dest / "ibge"
    out_dir.mkdir(parents=True, exist_ok=True)
    target = out_dir / "municipios.jsonl"
    target.write_text("\n".join(json.dumps(r, ensure_ascii=False) for r in rows), encoding="utf-8")
    return [{"fonte": "ibge", "destino": target.name, "linhas": len(rows)}]
