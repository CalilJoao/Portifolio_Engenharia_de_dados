"""Publica as camadas gold dos três projetos como Parquet para o portal (serving layer).

    python portal/scripts/export_gold.py \
        --lakehouse .data/lakehouse \
        --dbt projects/02-ecommerce-dbt/olist.duckdb --dbt-target projects/02-ecommerce-dbt/target \
        --stream .data/stream_out \
        --out portal/data

Cada fonte é opcional: o que não for informado mantém os arquivos já publicados.
A saída é determinística (ORDER BY + zstd), então o git só registra mudanças reais.
"""

from __future__ import annotations

import argparse
import json
import shutil
from datetime import UTC, datetime
from pathlib import Path

import duckdb

PARQUET_OPTS = "(FORMAT PARQUET, COMPRESSION ZSTD)"


def _copy(con: duckdb.DuckDBPyConnection, query: str, target: Path) -> int:
    target.parent.mkdir(parents=True, exist_ok=True)
    con.execute(f"COPY ({query}) TO '{target.as_posix()}' {PARQUET_OPTS}")
    return con.execute(f"SELECT count(*) FROM read_parquet('{target.as_posix()}')").fetchall()[0][0]


def _spark_dir(path: Path) -> str:
    return f"read_parquet('{path.as_posix()}/*.parquet')"


# ------------------------------------------------------------------ Projeto 1
def export_combustiveis(lake: Path, out: Path) -> dict:
    con = duckdb.connect()
    dest = out / "combustiveis"
    shutil.rmtree(dest, ignore_errors=True)
    tables = {
        "precos_semanais": ("gold_precos_semanais", "semana, uf, produto"),
        "precos_mensais_real": ("gold_precos_mensais_real", "ano_mes, produto"),
        "ranking_municipios": ("gold_ranking_municipios", "produto, rank_brasil, municipio"),
        "bandeiras": ("gold_bandeiras", "ano_mes, produto, bandeira"),
        "paridade_etanol": ("gold_paridade_etanol", "semana, uf"),
    }
    counts = {}
    for name, (src, order) in tables.items():
        counts[name] = _copy(
            con, f"SELECT * FROM {_spark_dir(lake / src)} ORDER BY {order}", dest / f"{name}.parquet"
        )
    counts["qualidade"] = _copy(
        con,
        f"SELECT * FROM {_spark_dir(lake / 'gold_qualidade')} ORDER BY executado_em DESC LIMIT 104",
        dest / "qualidade.parquet",
    )
    layer = {
        "bronze": con.execute(f"SELECT count(*) FROM {_spark_dir(lake / 'bronze_anp_precos')}").fetchall()[0][
            0
        ],
        "silver": con.execute(f"SELECT count(*) FROM {_spark_dir(lake / 'silver_precos')}").fetchall()[0][0],
        "quarentena": con.execute(
            f"SELECT count(*) FROM {_spark_dir(lake / 'silver_precos_quarentena')}"
        ).fetchall()[0][0],
        "gold": sum(v for k, v in counts.items() if k != "qualidade"),
        "municipios_ibge": con.execute(
            f"SELECT count(*) FROM {_spark_dir(lake / 'silver_municipios')}"
        ).fetchall()[0][0],
    }
    period = con.execute(
        f"SELECT min(data_coleta), max(data_coleta) FROM {_spark_dir(lake / 'silver_precos')}"
    ).fetchall()[0]
    return {
        "atualizado_em": datetime.now(UTC).isoformat(timespec="seconds"),
        "camadas": layer,
        "tabelas": counts,
        "periodo": [str(period[0]), str(period[1])],
        "fontes": [
            "ANP - Levantamento de Preços de Combustíveis",
            "IBGE - API de Localidades",
            "BCB - SGS (IPCA 433, PTAX 1)",
        ],
    }


# ------------------------------------------------------------------ Projeto 2
POWERBI = {
    "fct_orders": (
        "order_id, customer_unique_id, customer_key, order_date, order_status, delivery_status, is_late, is_delivered, "
        "cast(delivery_days as bigint) as delivery_days, cast(estimated_days as bigint) as estimated_days, "
        "cast(delay_days as bigint) as delay_days, cast(items_count as bigint) as items_count, "
        "cast(items_value as double) as items_value, cast(freight_value as double) as freight_value, "
        "cast(order_value as double) as order_value, cast(payment_value as double) as payment_value, "
        "main_payment_type, cast(installments_max as bigint) as installments_max, cast(review_score as double) as review_score",
        "order_id",
    ),
    "fct_order_items": (
        "order_item_key, order_id, product_id, seller_id, cast(item_price as double) as item_price, cast(freight_value as double) as freight_value",
        "order_item_key",
    ),
    "dim_customers": (
        "customer_key, customer_unique_id, cast(version_number as bigint) as version_number, city, state, state_name, region, valid_from, valid_to, is_current",
        "customer_key",
    ),
    "dim_products": (
        "product_id, category_name_pt, category_name_en, weight_band, cast(weight_g as double) as weight_g",
        "product_id",
    ),
    "dim_sellers": ("seller_id, city, state, region", "seller_id"),
    "dim_date": (
        "date_day, cast(year as bigint) as year, cast(quarter as bigint) as quarter, cast(month as bigint) as month, month_name_pt, "
        "month_start, cast(day_of_week as bigint) as day_of_week, day_name_pt, is_weekend",
        "date_day",
    ),
}

MARTS = {
    "kpis_mensais": ("mart_monthly_kpis", "month_start"),
    "categorias": ("mart_category_performance", "gmv_rank, category_name_en"),
    "entregas_uf": ("mart_state_delivery", "state"),
    "coortes": ("mart_customer_cohorts", "cohort_month, months_since_first"),
    "vendedores": ("mart_seller_scorecard", "gmv desc, seller_id"),
}


def _dbt_test_summary(target: Path | None) -> dict:
    # o CI copia o run_results do `dbt build` antes do `dbt docs generate` (que o sobrescreve)
    candidates = [target / "run_results_build.json", target / "run_results.json"] if target else []
    found = next((c for c in candidates if c.exists()), None)
    if not found:
        return {}
    results = json.loads(found.read_text(encoding="utf-8"))["results"]
    by_type: dict[str, dict[str, int]] = {}
    for r in results:
        kind = r["unique_id"].split(".")[0]
        by_type.setdefault(kind, {}).setdefault(r["status"], 0)
        by_type[kind][r["status"]] += 1
    return by_type


def export_olist(db: Path, target: Path | None, out: Path, static: Path) -> dict:
    con = duckdb.connect(str(db), read_only=True)
    counts = {}
    for name, (table, order) in MARTS.items():
        counts[name] = _copy(
            con, f"SELECT * FROM olist_analytics.{table} ORDER BY {order}", out / "olist" / f"{name}.parquet"
        )
    for table, (cols, order) in POWERBI.items():
        counts[f"powerbi/{table}"] = _copy(
            con,
            f"SELECT {cols} FROM olist_core.{table} ORDER BY {order}",
            out / "powerbi" / f"{table}.parquet",
        )
    layer = {
        "raw": con.execute(
            "SELECT sum(c) FROM (SELECT count(*) c FROM olist_raw.orders UNION ALL SELECT count(*) FROM olist_raw.order_items UNION ALL SELECT count(*) FROM olist_raw.order_payments UNION ALL SELECT count(*) FROM olist_raw.order_reviews UNION ALL SELECT count(*) FROM olist_raw.customers UNION ALL SELECT count(*) FROM olist_raw.products UNION ALL SELECT count(*) FROM olist_raw.sellers)"
        ).fetchall()[0][0],
        "fct_orders": con.execute("SELECT count(*) FROM olist_core.fct_orders").fetchall()[0][0],
        "fct_order_items": con.execute("SELECT count(*) FROM olist_core.fct_order_items").fetchall()[0][0],
        "dim_customers_versoes": con.execute("SELECT count(*) FROM olist_core.dim_customers").fetchall()[0][
            0
        ],
        "clientes_com_mudanca_endereco": con.execute(
            "SELECT count(DISTINCT customer_unique_id) FROM olist_core.dim_customers WHERE version_number > 1"
        ).fetchall()[0][0],
    }
    headline = con.execute(
        "SELECT round(sum(items_value), 2), count(*), round(avg(review_score), 3) FROM olist_core.fct_orders"
    ).fetchall()[0]
    if target and (target / "index.html").exists():
        docs = static / "dbt-docs"
        shutil.rmtree(docs, ignore_errors=True)
        docs.mkdir(parents=True)
        for f in ("index.html", "manifest.json", "catalog.json"):
            if (target / f).exists():
                shutil.copy2(target / f, docs / f)
    return {
        "atualizado_em": datetime.now(UTC).isoformat(timespec="seconds"),
        "camadas": layer,
        "tabelas": counts,
        "testes_dbt": _dbt_test_summary(target),
        "destaques": {"gmv": headline[0], "pedidos": headline[1], "nota_media": headline[2]},
        "fontes": ["Brazilian E-Commerce Public Dataset by Olist (Kaggle, CC BY-NC-SA 4.0)"],
    }


# ------------------------------------------------------------------ Projeto 3
def export_streaming(stream: Path, out: Path) -> dict:
    con = duckdb.connect()
    dest = out / "streaming"
    shutil.rmtree(dest, ignore_errors=True)
    counts = {
        "janelas": _copy(
            con,
            f"SELECT * FROM {_spark_dir(stream / 'gold_vendas_janela')} ORDER BY janela_inicio, state",
            dest / "janelas.parquet",
        ),
        "clientes_scd2": _copy(
            con,
            f'SELECT * FROM {_spark_dir(stream / "gold_clientes_scd2")} ORDER BY customer_id, "__START_AT"',
            dest / "clientes_scd2.parquet",
        ),
        "status_pedidos": _copy(
            con,
            f"SELECT status_atual, count(*) AS pedidos, round(sum(amount), 2) AS valor FROM {_spark_dir(stream / 'gold_status_pedidos')} GROUP BY 1 ORDER BY 2 DESC",
            dest / "status_pedidos.parquet",
        ),
    }
    metrics = json.loads((stream / "metrics.json").read_text(encoding="utf-8"))
    (dest / "metricas.json").write_text(json.dumps(metrics, ensure_ascii=False, indent=2), encoding="utf-8")
    return {"atualizado_em": metrics["executado_em"], "tabelas": counts, "metricas": metrics}


def main() -> None:
    parser = argparse.ArgumentParser()
    parser.add_argument("--lakehouse", type=Path)
    parser.add_argument("--dbt", type=Path)
    parser.add_argument("--dbt-target", type=Path)
    parser.add_argument("--stream", type=Path)
    parser.add_argument("--out", type=Path, required=True)
    parser.add_argument("--static", type=Path, default=Path(__file__).resolve().parents[1] / "static")
    args = parser.parse_args()

    args.out.mkdir(parents=True, exist_ok=True)
    meta_path = args.out / "meta.json"
    meta = json.loads(meta_path.read_text(encoding="utf-8")) if meta_path.exists() else {"projetos": {}}
    if args.lakehouse:
        meta["projetos"]["combustiveis"] = export_combustiveis(args.lakehouse, args.out)
    if args.dbt:
        meta["projetos"]["olist"] = export_olist(args.dbt, args.dbt_target, args.out, args.static)
    if args.stream:
        meta["projetos"]["streaming"] = export_streaming(args.stream, args.out)
    meta["gerado_em"] = datetime.now(UTC).isoformat(timespec="seconds")
    meta_path.write_text(json.dumps(meta, ensure_ascii=False, indent=2, default=str), encoding="utf-8")
    print(
        json.dumps(
            {k: list(v.get("tabelas", {}).items())[:3] for k, v in meta["projetos"].items()},
            ensure_ascii=False,
        )
    )


if __name__ == "__main__":
    main()
