"""Regras de negócio e dicionários de domínio, centralizados e versionados."""

from __future__ import annotations

# Aliases de cabeçalho -> nome canônico na bronze/silver.
# A ANP já mudou o layout algumas vezes; novos aliases entram aqui, não no código.
COLUMN_ALIASES: dict[str, str] = {
    "regiao_sigla": "regiao_sigla",
    "regiao": "regiao_sigla",
    "estado_sigla": "uf",
    "estado": "uf",
    "uf": "uf",
    "municipio": "municipio",
    "revenda": "revenda",
    "nome_da_revenda": "revenda",
    "cnpj_da_revenda": "cnpj",
    "cnpj": "cnpj",
    "nome_da_rua": "logradouro",
    "numero_rua": "numero",
    "complemento": "complemento",
    "bairro": "bairro",
    "cep": "cep",
    "produto": "produto",
    "data_da_coleta": "data_coleta",
    "data_coleta": "data_coleta",
    "valor_de_venda": "valor_venda",
    "valor_de_compra": "valor_compra",
    "unidade_de_medida": "unidade",
    "bandeira": "bandeira",
}

CANONICAL_COLUMNS: list[str] = [
    "regiao_sigla",
    "uf",
    "municipio",
    "revenda",
    "cnpj",
    "logradouro",
    "numero",
    "complemento",
    "bairro",
    "cep",
    "produto",
    "data_coleta",
    "valor_venda",
    "valor_compra",
    "unidade",
    "bandeira",
]
# O landing já chega com nomes canônicos: eles também são aliases válidos de si mesmos.
COLUMN_ALIASES.update({c: c for c in CANONICAL_COLUMNS})

# Produto ANP (normalizado sem acento, caixa alta) -> (código canônico, rótulo, unidade)
PRODUCTS: dict[str, tuple[str, str, str]] = {
    "GASOLINA": ("GASOLINA_C", "Gasolina comum", "R$/l"),
    "GASOLINA COMUM": ("GASOLINA_C", "Gasolina comum", "R$/l"),
    "GASOLINA ADITIVADA": ("GASOLINA_ADITIVADA", "Gasolina aditivada", "R$/l"),
    "ETANOL": ("ETANOL", "Etanol hidratado", "R$/l"),
    "ETANOL HIDRATADO": ("ETANOL", "Etanol hidratado", "R$/l"),
    "DIESEL": ("DIESEL_S500", "Diesel S500", "R$/l"),
    "DIESEL S500": ("DIESEL_S500", "Diesel S500", "R$/l"),
    "OLEO DIESEL": ("DIESEL_S500", "Diesel S500", "R$/l"),
    "DIESEL S10": ("DIESEL_S10", "Diesel S10", "R$/l"),
    "OLEO DIESEL S10": ("DIESEL_S10", "Diesel S10", "R$/l"),
    "GNV": ("GNV", "Gás natural veicular", "R$/m3"),
}

UF_REGIAO: dict[str, str] = {
    "AC": "N", "AP": "N", "AM": "N", "PA": "N", "RO": "N", "RR": "N", "TO": "N",
    "AL": "NE", "BA": "NE", "CE": "NE", "MA": "NE", "PB": "NE", "PE": "NE", "PI": "NE", "RN": "NE", "SE": "NE",
    "DF": "CO", "GO": "CO", "MT": "CO", "MS": "CO",
    "ES": "SE", "MG": "SE", "RJ": "SE", "SP": "SE",
    "PR": "S", "RS": "S", "SC": "S",
}  # fmt: skip

# Faixas de preço plausíveis (R$). Fora disso o registro vai para a quarentena.
PRICE_BOUNDS: tuple[float, float] = (1.0, 20.0)

# Mínimo de coletas para um município entrar em rankings (evita ruído estatístico).
MIN_COLETAS_RANKING = 3

# Regra clássica do consumidor: etanol compensa se custar < 70% da gasolina.
PARIDADE_ETANOL = 0.70

# Séries do SGS / Banco Central do Brasil
BCB_SERIES: dict[str, int] = {
    "ipca": 433,  # IPCA - variação % mensal
    "ptax_venda": 1,  # Dólar americano (venda) - diário
}

TABLE_COMMENTS: dict[str, str] = {
    "bronze_anp_precos": "Coletas brutas da ANP (LPC), cabeçalhos normalizados, tudo string. Fonte: gov.br/anp",
    "bronze_bcb_series": "Séries do SGS/BCB (IPCA mensal e PTAX diária) como chegaram da API",
    "bronze_ibge_municipios": "Municípios do IBGE (API de localidades), achatados na ingestão",
    "silver_precos": "Coletas tipadas, deduplicadas e enriquecidas com código IBGE. Grão: posto x produto x data",
    "silver_precos_quarentena": "Registros que falharam regras críticas de qualidade, com o motivo",
    "silver_indicadores": "IPCA (índice encadeado) e PTAX média por mês",
    "silver_municipios": "Dimensão de municípios IBGE com chave normalizada para junção",
    "gold_precos_semanais": "Preço médio/mediano por semana, UF e produto",
    "gold_precos_mensais_real": "Preço médio nacional mensal nominal, real (IPCA) e em US$ (PTAX)",
    "gold_ranking_municipios": "Ranking de municípios por preço no último mês disponível",
    "gold_bandeiras": "Preço médio por bandeira e spread contra postos bandeira branca",
    "gold_paridade_etanol": "Razão etanol/gasolina por UF e semana (compensa abaixo de 70%)",
    "gold_qualidade": "Métricas de qualidade de dados por execução",
}
