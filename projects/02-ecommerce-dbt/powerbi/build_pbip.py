"""Gera o Power BI Project (PBIP) do Projeto 2 a partir de uma especificação em código.

    python powerbi/build_pbip.py            # gera powerbi/OlistEcommerce.*
    python powerbi/build_pbip.py --check    # gera e valida cada JSON contra os schemas oficiais

Por que gerar em vez de versionar só o que o Desktop salvou? Porque o relatório vira
código revisável: medidas, relacionamentos e layout mudam por pull request, com diff legível.
O modelo semântico sai em TMDL e o relatório em PBIR (formato aberto do Power BI Project).
"""

from __future__ import annotations

import argparse
import hashlib
import json
import shutil
import uuid
from pathlib import Path

HERE = Path(__file__).resolve().parent
NAME = "OlistEcommerce"
SM = HERE / f"{NAME}.SemanticModel"
RP = HERE / f"{NAME}.Report"

SCHEMA = "https://developer.microsoft.com/json-schemas/fabric"
S_PBIP = f"{SCHEMA}/pbip/pbipProperties/1.0.0/schema.json"
S_PBISM = f"{SCHEMA}/item/semanticModel/definitionProperties/1.0.0/schema.json"
S_PBIR = f"{SCHEMA}/item/report/definitionProperties/2.0.0/schema.json"
S_VERSION = f"{SCHEMA}/item/report/definition/versionMetadata/1.0.0/schema.json"
S_REPORT = f"{SCHEMA}/item/report/definition/report/2.0.0/schema.json"
S_PAGES = f"{SCHEMA}/item/report/definition/pagesMetadata/1.0.0/schema.json"
S_PAGE = f"{SCHEMA}/item/report/definition/page/2.0.0/schema.json"
S_VISUAL = f"{SCHEMA}/item/report/definition/visualContainer/2.0.0/schema.json"

PORTAL_DATA_URL = "https://dados.joaorossini.com/data/powerbi/"
T = "\t"

# Paleta do portfólio (mesma do portal): azul petróleo + âmbar, acessível em fundo claro
PALETTE = ["#0F4C5C", "#E36414", "#5F0F40", "#9A031E", "#2A9D8F", "#FB8B24", "#264653", "#8AB17D"]


def stable_id(*parts: str) -> str:
    """Ids de 20 hex determinísticos: regenerar não muda nomes de pasta (diff limpo)."""
    return hashlib.sha1("|".join(parts).encode()).hexdigest()[:20]


def stable_guid(*parts: str) -> str:
    return str(uuid.UUID(hashlib.md5("|".join(parts).encode()).hexdigest()))


# =============================================================================== modelo
# (nome, tipo TMDL, formatString | None, summarizeBy)
COLUMNS: dict[str, list[tuple[str, str, str | None, str]]] = {
    "fct_orders": [
        ("order_id", "string", None, "none"),
        ("customer_unique_id", "string", None, "none"),
        ("customer_key", "string", None, "none"),
        ("order_date", "dateTime", "dd/mm/yyyy", "none"),
        ("order_status", "string", None, "none"),
        ("delivery_status", "string", None, "none"),
        ("is_late", "boolean", None, "none"),
        ("is_delivered", "boolean", None, "none"),
        ("delivery_days", "int64", "0", "none"),
        ("estimated_days", "int64", "0", "none"),
        ("delay_days", "int64", "0", "none"),
        ("items_count", "int64", "0", "sum"),
        ("items_value", "double", "#,##0.00", "sum"),
        ("freight_value", "double", "#,##0.00", "sum"),
        ("order_value", "double", "#,##0.00", "sum"),
        ("payment_value", "double", "#,##0.00", "sum"),
        ("main_payment_type", "string", None, "none"),
        ("installments_max", "int64", "0", "none"),
        ("review_score", "double", "0.0", "none"),
    ],
    "fct_order_items": [
        ("order_item_key", "string", None, "none"),
        ("order_id", "string", None, "none"),
        ("product_id", "string", None, "none"),
        ("seller_id", "string", None, "none"),
        ("item_price", "double", "#,##0.00", "sum"),
        ("freight_value", "double", "#,##0.00", "sum"),
    ],
    "dim_customers": [
        ("customer_key", "string", None, "none"),
        ("customer_unique_id", "string", None, "none"),
        ("version_number", "int64", "0", "none"),
        ("city", "string", None, "none"),
        ("state", "string", None, "none"),
        ("state_name", "string", None, "none"),
        ("region", "string", None, "none"),
        ("valid_from", "dateTime", "dd/mm/yyyy hh:nn", "none"),
        ("valid_to", "dateTime", "dd/mm/yyyy hh:nn", "none"),
        ("is_current", "boolean", None, "none"),
    ],
    "dim_products": [
        ("product_id", "string", None, "none"),
        ("category_name_pt", "string", None, "none"),
        ("category_name_en", "string", None, "none"),
        ("weight_band", "string", None, "none"),
        ("weight_g", "double", "#,##0", "none"),
    ],
    "dim_sellers": [
        ("seller_id", "string", None, "none"),
        ("city", "string", None, "none"),
        ("state", "string", None, "none"),
        ("region", "string", None, "none"),
    ],
    "dim_date": [
        ("date_day", "dateTime", "dd/mm/yyyy", "none"),
        ("year", "int64", "0", "none"),
        ("quarter", "int64", "0", "none"),
        ("month", "int64", "0", "none"),
        ("month_name_pt", "string", None, "none"),
        ("month_start", "dateTime", "mmm/yyyy", "none"),
        ("day_of_week", "int64", "0", "none"),
        ("day_name_pt", "string", None, "none"),
        ("is_weekend", "boolean", None, "none"),
    ],
}

TABLE_SOURCE = {
    "fct_orders": "olist_core",
    "fct_order_items": "olist_core",
    "dim_customers": "olist_core",
    "dim_products": "olist_core",
    "dim_sellers": "olist_core",
    "dim_date": "olist_core",
}

DESCRIPTIONS = {
    "fct_orders": "Fato de pedidos (1 linha por pedido) - dbt: olist_core.fct_orders",
    "fct_order_items": "Fato de itens (1 linha por item) - dbt: olist_core.fct_order_items",
    "dim_customers": "Clientes SCD tipo 2 (uma linha por versão de endereço)",
    "dim_products": "Produtos com categoria traduzida",
    "dim_sellers": "Vendedores",
    "dim_date": "Calendário (marcado como tabela de datas)",
}

# (nome, DAX, formato, pasta, descrição)
MEASURES = [
    ("Pedidos", "COUNTROWS ( fct_orders )", "#,##0", "Volume", "Quantidade de pedidos"),
    (
        "Clientes Ativos",
        "DISTINCTCOUNT ( fct_orders[customer_unique_id] )",
        "#,##0",
        "Volume",
        "Pessoas distintas (customer_unique_id)",
    ),
    ("GMV", "SUM ( fct_orders[items_value] )", "R$ #,##0", "Receita", "Valor bruto dos itens vendidos"),
    ("Frete", "SUM ( fct_orders[freight_value] )", "R$ #,##0", "Receita", "Valor de frete cobrado"),
    ("Ticket Médio", "DIVIDE ( [GMV], [Pedidos] )", "R$ #,##0.00", "Receita", "GMV por pedido"),
    (
        "GMV Mês Anterior",
        "CALCULATE ( [GMV], DATEADD ( dim_date[date_day], -1, MONTH ) )",
        "R$ #,##0",
        "Receita\\Tempo",
        "GMV do mês anterior (inteligência de tempo)",
    ),
    (
        "GMV MoM %",
        "DIVIDE ( [GMV] - [GMV Mês Anterior], [GMV Mês Anterior] )",
        "0.0%",
        "Receita\\Tempo",
        "Variação mês contra mês",
    ),
    (
        "GMV YoY %",
        "VAR _anoAnterior = CALCULATE ( [GMV], SAMEPERIODLASTYEAR ( dim_date[date_day] ) )\nRETURN\n    DIVIDE ( [GMV] - _anoAnterior, _anoAnterior )",
        "0.0%",
        "Receita\\Tempo",
        "Variação contra o mesmo período do ano anterior",
    ),
    (
        "GMV Acumulado Ano",
        "TOTALYTD ( [GMV], dim_date[date_day] )",
        "R$ #,##0",
        "Receita\\Tempo",
        "GMV acumulado no ano",
    ),
    (
        "GMV Itens",
        "SUM ( fct_order_items[item_price] )",
        "R$ #,##0",
        "Produtos",
        "GMV pela fato de itens (para cortes por produto e vendedor)",
    ),
    (
        "% do GMV",
        "DIVIDE ( [GMV Itens], CALCULATE ( [GMV Itens], REMOVEFILTERS ( dim_products ) ) )",
        "0.00%",
        "Produtos",
        "Participação da categoria/produto no GMV total",
    ),
    (
        "Pedidos Entregues",
        "CALCULATE ( [Pedidos], fct_orders[is_delivered] = TRUE () )",
        "#,##0",
        "Logística",
        "Pedidos com data de entrega",
    ),
    (
        "Pedidos Atrasados",
        "CALCULATE ( [Pedidos], fct_orders[is_late] = TRUE () )",
        "#,##0",
        "Logística",
        "Entregues após a data estimada",
    ),
    (
        "% Atraso",
        "DIVIDE ( [Pedidos Atrasados], [Pedidos Entregues] )",
        "0.0%",
        "Logística",
        "Atrasados sobre entregues",
    ),
    (
        "Prazo Médio (dias)",
        "CALCULATE ( AVERAGE ( fct_orders[delivery_days] ), fct_orders[is_delivered] = TRUE () )",
        "0.0",
        "Logística",
        "Dias entre compra e entrega",
    ),
    (
        "Frete % do Pedido",
        "DIVIDE ( [Frete], [GMV] + [Frete] )",
        "0.0%",
        "Logística",
        "Peso do frete no valor total",
    ),
    (
        "Nota Média",
        "AVERAGE ( fct_orders[review_score] )",
        "0.00",
        "Satisfação",
        "Média das avaliações (1 a 5)",
    ),
    (
        "% Detratores",
        "VAR _avaliados = CALCULATE ( [Pedidos], NOT ISBLANK ( fct_orders[review_score] ) )\nVAR _ruins = CALCULATE ( [Pedidos], fct_orders[review_score] <= 2 )\nRETURN\n    DIVIDE ( _ruins, _avaliados )",
        "0.0%",
        "Satisfação",
        "Pedidos com nota 1 ou 2",
    ),
    (
        "Título Dinâmico",
        '"Olist | " & FORMAT ( [Pedidos], "#,##0" ) & " pedidos, nota média " & FORMAT ( [Nota Média], "0.00" )',
        None,
        "Apoio",
        "Texto para títulos dinâmicos",
    ),
]

RELATIONSHIPS = [
    ("fct_orders", "customer_key", "dim_customers", "customer_key"),
    ("fct_orders", "order_date", "dim_date", "date_day"),
    ("fct_order_items", "order_id", "fct_orders", "order_id"),
    ("fct_order_items", "product_id", "dim_products", "product_id"),
    ("fct_order_items", "seller_id", "dim_sellers", "seller_id"),
]


def tmdl_name(name: str) -> str:
    return name if name.replace("_", "").isalnum() else "'" + name.replace("'", "''") + "'"


def build_semantic_model() -> None:
    d = SM / "definition"
    (d / "tables").mkdir(parents=True, exist_ok=True)
    write_json(SM / "definition.pbism", {"$schema": S_PBISM, "version": "4.2", "settings": {}})
    (d / "database.tmdl").write_text("database\n\tcompatibilityLevel: 1567\n\n", encoding="utf-8")

    tables = ["_Medidas", *COLUMNS]
    model = [
        "model Model",
        f"{T}culture: pt-BR",
        f"{T}defaultPowerBIDataSourceVersion: powerBI_V3",
        f"{T}discourageImplicitMeasures",
        f"{T}sourceQueryCulture: pt-BR",
        "",
        *[f"ref table {tmdl_name(t)}" for t in tables],
        "",
        "ref cultureInfo pt-BR",
        "",
    ]
    (d / "model.tmdl").write_text("\n".join(model), encoding="utf-8")
    (d / "cultures").mkdir(exist_ok=True)
    (d / "cultures" / "pt-BR.tmdl").write_text("cultureInfo pt-BR\n\n", encoding="utf-8")

    expressions = f'''/// Origem dos dados: "Portal" (Parquet público, funciona sem credenciais) ou "Databricks" (SQL Warehouse)
expression FonteDados = "Portal" meta [IsParameterQuery=true, List={{"Portal", "Databricks"}}, DefaultValue="Portal", Type="Text", IsParameterQueryRequired=true]
{T}queryGroup: Parametros

{T}annotation PBI_ResultType = Text

/// URL base dos Parquet publicados pelo portal (camada gold do dbt)
expression PortalBaseUrl = "{PORTAL_DATA_URL}" meta [IsParameterQuery=true, Type="Text", IsParameterQueryRequired=true]
{T}queryGroup: Parametros

{T}annotation PBI_ResultType = Text

/// Host do workspace Databricks, ex.: dbc-xxxx.cloud.databricks.com
expression DatabricksHost = "dbc-xxxx.cloud.databricks.com" meta [IsParameterQuery=true, Type="Text", IsParameterQueryRequired=true]
{T}queryGroup: Parametros

{T}annotation PBI_ResultType = Text

/// HTTP Path do SQL Warehouse, ex.: /sql/1.0/warehouses/abc123
expression DatabricksHttpPath = "/sql/1.0/warehouses/xxxx" meta [IsParameterQuery=true, Type="Text", IsParameterQueryRequired=true]
{T}queryGroup: Parametros

{T}annotation PBI_ResultType = Text

expression DatabricksCatalog = "workspace" meta [IsParameterQuery=true, Type="Text", IsParameterQueryRequired=true]
{T}queryGroup: Parametros

{T}annotation PBI_ResultType = Text

/// Carrega uma tabela da camada gold a partir da fonte escolhida em FonteDados
expression CarregarTabela =
{T}{T}(schema as text, tabela as text) as table =>
{T}{T}let
{T}{T}    Origem =
{T}{T}        if FonteDados = "Databricks" then
{T}{T}            Databricks.Catalogs(DatabricksHost, DatabricksHttpPath, [Catalog = null, Database = null, EnableAutomaticProxyDiscovery = null])
{T}{T}                {{[Name = DatabricksCatalog, Kind = "Database"]}}[Data]
{T}{T}                {{[Name = schema, Kind = "Schema"]}}[Data]
{T}{T}                {{[Name = tabela, Kind = "Table"]}}[Data]
{T}{T}        else
{T}{T}            Parquet.Document(Binary.Buffer(Web.Contents(PortalBaseUrl, [RelativePath = tabela & ".parquet"])))
{T}{T}in
{T}{T}    Origem
{T}queryGroup: Funcoes

{T}annotation PBI_ResultType = Function

'''
    (d / "expressions.tmdl").write_text(expressions, encoding="utf-8")

    # tabela de medidas
    lines = ["/// Medidas explícitas do modelo (implícitas desabilitadas)", "table _Medidas", ""]
    for name, dax, fmt, folder, desc in MEASURES:
        lines.append(f"{T}/// {desc}")
        if "\n" in dax:
            lines.append(f"{T}measure {tmdl_name(name)} =")
            lines += [f"{T}{T}{T}{line}" for line in dax.split("\n")]
        else:
            lines.append(f"{T}measure {tmdl_name(name)} = {dax}")
        if fmt:
            lines.append(f"{T}{T}formatString: {fmt}")
        lines.append(f"{T}{T}displayFolder: {folder}")
        lines.append("")
    lines += [
        f"{T}column Coluna",
        f"{T}{T}dataType: string",
        f"{T}{T}isHidden",
        f"{T}{T}summarizeBy: none",
        f"{T}{T}isNameInferred",
        f"{T}{T}sourceColumn: [Coluna]",
        "",
        f"{T}partition _Medidas = calculated",
        f"{T}{T}mode: import",
        f'{T}{T}source = DATATABLE ( "Coluna", STRING, {{ {{ "" }} }} )',
        "",
    ]
    (d / "tables" / "_Medidas.tmdl").write_text("\n".join(lines), encoding="utf-8")

    for table, cols in COLUMNS.items():
        out = [f"/// {DESCRIPTIONS[table]}", f"table {table}"]
        if table == "dim_date":
            out.append(f"{T}dataCategory: Time")
        out.append("")
        for col, dtype, fmt, summarize in cols:
            out.append(f"{T}column {col}")
            out.append(f"{T}{T}dataType: {dtype}")
            if table == "dim_date" and col == "date_day":
                out.append(f"{T}{T}isKey")
            if fmt:
                out.append(f"{T}{T}formatString: {fmt}")
            out.append(f"{T}{T}summarizeBy: {summarize}")
            out.append(f"{T}{T}sourceColumn: {col}")
            if table == "dim_date" and col == "month_name_pt":
                out.append(f"{T}{T}sortByColumn: month")
            if table == "dim_date" and col == "day_name_pt":
                out.append(f"{T}{T}sortByColumn: day_of_week")
            out.append("")
        out += [
            f"{T}partition {table} = m",
            f"{T}{T}mode: import",
            f"{T}{T}source =",
            f"{T}{T}{T}{T}let",
            f'{T}{T}{T}{T}    Fonte = CarregarTabela("{TABLE_SOURCE[table]}", "{table}"),',
            f"{T}{T}{T}{T}    Colunas = Table.SelectColumns(Fonte, {{{', '.join(chr(34) + c[0] + chr(34) for c in cols)}}})",
            f"{T}{T}{T}{T}in",
            f"{T}{T}{T}{T}    Colunas",
            "",
        ]
        (d / "tables" / f"{table}.tmdl").write_text("\n".join(out), encoding="utf-8")

    rel = []
    for f_table, f_col, t_table, t_col in RELATIONSHIPS:
        rel += [
            f"relationship {stable_guid(f_table, f_col, t_table, t_col)}",
            f"{T}fromColumn: {f_table}.{f_col}",
            f"{T}toColumn: {t_table}.{t_col}",
            "",
        ]
    (d / "relationships.tmdl").write_text("\n".join(rel), encoding="utf-8")


# =============================================================================== relatório
def lit(value: str) -> dict:
    return {"expr": {"Literal": {"Value": value}}}


def measure(prop: str, entity: str = "_Medidas") -> dict:
    return {
        "field": {"Measure": {"Expression": {"SourceRef": {"Entity": entity}}, "Property": prop}},
        "queryRef": f"{entity}.{prop}",
        "nativeQueryRef": prop,
    }


def column(entity: str, prop: str) -> dict:
    return {
        "field": {"Column": {"Expression": {"SourceRef": {"Entity": entity}}, "Property": prop}},
        "queryRef": f"{entity}.{prop}",
        "nativeQueryRef": prop,
        "active": True,
    }


def visual(
    page: str,
    key: str,
    vtype: str,
    pos: tuple[int, int, int, int],
    roles: dict,
    title: str,
    z: int,
    sort: dict | None = None,
) -> dict:
    x, y, w, h = pos
    body: dict = {
        "visualType": vtype,
        "query": {"queryState": {role: {"projections": projs} for role, projs in roles.items()}},
        "visualContainerObjects": {
            "title": [{"properties": {"show": lit("true"), "text": lit(f"'{title}'")}}],
        },
        "drillFilterOtherVisuals": True,
    }
    if sort:
        body["query"]["sortDefinition"] = sort
    return {
        "$schema": S_VISUAL,
        "name": stable_id(page, key),
        "position": {"x": x, "y": y, "z": z, "width": w, "height": h, "tabOrder": z},
        "visual": body,
    }


def sort_desc_by_measure(prop: str) -> dict:
    return {
        "sort": [
            {
                "field": {"Measure": {"Expression": {"SourceRef": {"Entity": "_Medidas"}}, "Property": prop}},
                "direction": "Descending",
            }
        ],
        "isDefaultSort": False,
    }


def pages_spec() -> list[tuple[str, str, list[dict]]]:
    executive = "visao-executiva"
    logistics = "logistica"
    products = "produtos-vendedores"
    kpi_w, gap = 236, 12
    cards = ["GMV", "Pedidos", "Ticket Médio", "Nota Média", "% Atraso"]
    exec_visuals = [
        visual(
            executive,
            f"card-{m}",
            "card",
            (20 + i * (kpi_w + gap), 70, kpi_w, 110),
            {"Values": [measure(m)]},
            m,
            1000 + i,
        )
        for i, m in enumerate(cards)
    ]
    exec_visuals += [
        visual(
            executive,
            "slicer-ano",
            "slicer",
            (20, 10, 300, 50),
            {"Values": [column("dim_date", "year")]},
            "Ano",
            900,
        ),
        visual(
            executive,
            "linha-gmv",
            "lineChart",
            (20, 195, 760, 300),
            {"Category": [column("dim_date", "month_start")], "Y": [measure("GMV")]},
            "GMV por mês",
            2000,
        ),
        visual(
            executive,
            "barras-uf",
            "clusteredBarChart",
            (795, 195, 465, 505),
            {"Category": [column("dim_customers", "state")], "Y": [measure("GMV")]},
            "GMV por UF do cliente",
            2001,
            sort_desc_by_measure("GMV"),
        ),
        visual(
            executive,
            "colunas-clientes",
            "clusteredColumnChart",
            (20, 505, 760, 195),
            {"Category": [column("dim_date", "month_start")], "Y": [measure("Clientes Ativos")]},
            "Clientes ativos por mês",
            2002,
        ),
    ]
    log_visuals = [
        visual(
            logistics,
            f"card-{m}",
            "card",
            (20 + i * 310, 20, 300, 110),
            {"Values": [measure(m)]},
            m,
            1000 + i,
        )
        for i, m in enumerate(["Prazo Médio (dias)", "% Atraso", "Frete % do Pedido", "% Detratores"])
    ]
    log_visuals += [
        visual(
            logistics,
            "colunas-atraso-uf",
            "clusteredColumnChart",
            (20, 145, 1240, 270),
            {"Category": [column("dim_customers", "state")], "Y": [measure("% Atraso")]},
            "% de atraso por UF",
            2000,
            sort_desc_by_measure("% Atraso"),
        ),
        visual(
            logistics,
            "linha-prazo",
            "lineChart",
            (20, 430, 610, 270),
            {"Category": [column("dim_date", "month_start")], "Y": [measure("Prazo Médio (dias)")]},
            "Prazo médio de entrega por mês",
            2001,
        ),
        visual(
            logistics,
            "tabela-regiao",
            "tableEx",
            (650, 430, 610, 270),
            {
                "Values": [
                    column("dim_customers", "region"),
                    measure("Pedidos"),
                    measure("Prazo Médio (dias)"),
                    measure("% Atraso"),
                    measure("Nota Média"),
                ]
            },
            "Resumo por região",
            2002,
        ),
    ]
    prod_visuals = [
        visual(
            products,
            "barras-categoria",
            "clusteredBarChart",
            (20, 20, 620, 680),
            {"Category": [column("dim_products", "category_name_pt")], "Y": [measure("GMV Itens")]},
            "GMV por categoria",
            2000,
            sort_desc_by_measure("GMV Itens"),
        ),
        visual(
            products,
            "tabela-vendedores",
            "tableEx",
            (660, 20, 600, 420),
            {
                "Values": [
                    column("dim_sellers", "state"),
                    column("dim_sellers", "city"),
                    measure("GMV Itens"),
                    measure("% do GMV"),
                ]
            },
            "Vendedores por cidade",
            2001,
            sort_desc_by_measure("GMV Itens"),
        ),
        visual(
            products,
            "rosca-peso",
            "donutChart",
            (660, 455, 600, 245),
            {"Category": [column("dim_products", "weight_band")], "Y": [measure("GMV Itens")]},
            "GMV por faixa de peso",
            2002,
        ),
    ]
    return [
        (executive, "Visão executiva", exec_visuals),
        (logistics, "Logística", log_visuals),
        (products, "Produtos e vendedores", prod_visuals),
    ]


THEME = {
    "name": "Portfolio Dados",
    "dataColors": PALETTE,
    "foreground": "#1B1B1B",
    "background": "#FFFFFF",
    "tableAccent": PALETTE[0],
    "good": "#2A9D8F",
    "neutral": "#FB8B24",
    "bad": "#9A031E",
    "textClasses": {
        "title": {"fontFace": "Segoe UI Semibold", "fontSize": 12, "color": "#0F4C5C"},
        "callout": {"fontFace": "Segoe UI Semibold", "fontSize": 28, "color": "#0F4C5C"},
        "label": {"fontFace": "Segoe UI", "fontSize": 10, "color": "#4A4A4A"},
    },
    "visualStyles": {
        "page": {"*": {"background": [{"color": {"solid": {"color": "#F6F7F9"}}, "transparency": 0}]}},
        "*": {"*": {"border": [{"show": False}], "background": [{"show": True, "transparency": 0}]}},
    },
}


def build_report() -> None:
    d = RP / "definition"
    write_json(
        RP / "definition.pbir",
        {
            "$schema": S_PBIR,
            "version": "4.0",
            "datasetReference": {"byPath": {"path": f"../{NAME}.SemanticModel"}},
        },
    )
    write_json(d / "version.json", {"$schema": S_VERSION, "version": "2.0.0"})
    theme_name = "PortfolioDados.json"
    write_json(RP / "StaticResources" / "RegisteredResources" / theme_name, THEME, schema=False)
    write_json(
        d / "report.json",
        {
            "$schema": S_REPORT,
            "themeCollection": {
                "customTheme": {
                    "name": theme_name,
                    "reportVersionAtImport": "5.61",
                    "type": "RegisteredResources",
                }
            },
            "resourcePackages": [
                {
                    "name": "RegisteredResources",
                    "type": "RegisteredResources",
                    "items": [{"name": theme_name, "path": theme_name, "type": "CustomTheme"}],
                }
            ],
            "settings": {"useStylableVisualContainerHeader": True, "defaultDrillFilterOtherVisuals": True},
        },
    )
    pages = pages_spec()
    page_ids = [stable_id(p) for p, _, _ in pages]
    write_json(
        d / "pages" / "pages.json", {"$schema": S_PAGES, "pageOrder": page_ids, "activePageName": page_ids[0]}
    )
    for (_key, display, visuals), pid in zip(pages, page_ids, strict=True):
        pdir = d / "pages" / pid
        write_json(
            pdir / "page.json",
            {
                "$schema": S_PAGE,
                "name": pid,
                "displayName": display,
                "displayOption": "FitToPage",
                "height": 720,
                "width": 1280,
            },
        )
        for v in visuals:
            write_json(pdir / "visuals" / v["name"] / "visual.json", v)


def write_json(path: Path, data: dict, schema: bool = True) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(json.dumps(data, ensure_ascii=False, indent=2) + "\n", encoding="utf-8")


def build() -> None:
    for folder in (SM / "definition", RP / "definition", RP / "StaticResources"):
        shutil.rmtree(folder, ignore_errors=True)
    write_json(
        HERE / f"{NAME}.pbip",
        {
            "$schema": S_PBIP,
            "version": "1.0",
            "artifacts": [{"report": {"path": f"{NAME}.Report"}}],
            "settings": {"enableAutoRecovery": True},
        },
    )
    build_semantic_model()
    build_report()
    (HERE / ".gitignore").write_text("**/.pbi/localSettings.json\n**/.pbi/cache.abf\n", encoding="utf-8")


def check(schemas_root: Path) -> int:
    """Valida todo JSON gerado contra a cópia local de github.com/microsoft/json-schemas."""
    from jsonschema import Draft7Validator
    from referencing import Registry, Resource

    def retrieve(uri: str) -> Resource:
        rel = uri.replace(f"{SCHEMA}/", "")
        return Resource.from_contents(json.loads((schemas_root / "fabric" / rel).read_text(encoding="utf-8")))

    registry = Registry(retrieve=retrieve)
    errors = 0
    files = (
        [p for p in HERE.rglob("*.json") if "RegisteredResources" not in p.parts]
        + list(HERE.glob("*.pbip"))
        + list(HERE.rglob("*.pbi[rs]m"))
    )
    files += list(HERE.rglob("definition.pbir"))
    for path in sorted(set(files)):
        doc = json.loads(path.read_text(encoding="utf-8"))
        schema = registry.get_or_retrieve(doc["$schema"]).value.contents
        validator = Draft7Validator(schema, registry=registry)
        problems = list(validator.iter_errors(doc))
        for p in problems:
            print(f"ERRO {path.relative_to(HERE)}: {'/'.join(map(str, p.absolute_path))}: {p.message[:200]}")
        errors += len(problems)
    print(f"{len(set(files))} arquivos JSON validados, {errors} erro(s)")
    return errors


if __name__ == "__main__":
    parser = argparse.ArgumentParser()
    parser.add_argument("--check", action="store_true")
    parser.add_argument("--schemas", type=Path, default=Path("/tmp/json-schemas"))
    args = parser.parse_args()
    build()
    if args.check:
        raise SystemExit(1 if check(args.schemas) else 0)
