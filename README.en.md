# Data Engineering Portfolio · João Rossini

[![CI](https://github.com/CalilJoao/Portifolio_Engenharia_de_dados/actions/workflows/ci.yml/badge.svg)](https://github.com/CalilJoao/Portifolio_Engenharia_de_dados/actions/workflows/ci.yml)
[![data-refresh](https://github.com/CalilJoao/Portifolio_Engenharia_de_dados/actions/workflows/data-refresh.yml/badge.svg)](https://github.com/CalilJoao/Portifolio_Engenharia_de_dados/actions/workflows/data-refresh.yml)

[🇧🇷 Português](README.md) · 🇺🇸 English

**Live portal:** <https://dados.joaorossini.com> (website + data API served by the pipelines themselves)

Three end-to-end projects that actually run, with zero platform cost: **Databricks Free Edition**, **dbt**, **Power BI**, **GitHub Actions** and a **data API** on my own VPS. Every number on the portal comes from a gold layer published automatically, with data quality checks on every run.

| Project | Data | What it demonstrates |
|---|---|---|
| [**1. Fuel Price Lakehouse**](projects/01-lakehouse-combustiveis) | ANP, IBGE, Central Bank of Brazil (public) | Medallion on Databricks, Auto Loader, incremental Delta MERGE, data quality engine with quarantine, hybrid ingestion (Actions → UC Volume) |
| [**2. Dimensional E-commerce**](projects/02-ecommerce-dbt) | Olist, 100k orders | dbt star schema, SCD2 via gaps and islands, one SQL codebase for DuckDB and Databricks, 66 tests + unit test, **Power BI as code** (TMDL + PBIR) |
| [**3. Streaming + CDC**](projects/03-streaming-cdc) | Realistic synthetic events | Lakeflow Declarative Pipelines, watermarks, deduplication, AUTO CDC SCD1/SCD2, expectations |
| [**Portal**](portal) | Gold layers of all 3 | FastAPI + DuckDB serving Parquet, bilingual site, deployed with Dokploy |

The architecture diagram is in the [Portuguese README](README.md#arquitetura) (Mermaid renders on GitHub).

**Why does extraction run on GitHub Actions?** Databricks Free Edition restricts outbound internet to trusted domains. Instead of working around it, the project uses the same pattern as corporate environments with private networking: extract at the edge, process in the lakehouse. Files land in a Unity Catalog Volume through the Files API and Auto Loader only picks up what is new.

**One codebase, two environments.** PySpark transformations are pure functions (`DataFrame → DataFrame`) with I/O isolated, so the same package runs in the serverless Databricks job (Delta, MERGE) and in CI (local Spark, Parquet), and tests cover exactly what ships to production. In dbt, `adapter.dispatch` macros compile the same SQL to DuckDB and Databricks.

## Running locally

Requirements: Python 3.11+, Java 17 (for PySpark).

```bash
make setup               # dependencies
make test                # 31 tests (PySpark + API)
make olist-local         # dbt build on DuckDB (downloads Olist)
make streaming-local     # generate events and process them with Structured Streaming
make combustiveis-local  # extract ANP/IBGE/BCB and run the medallion on local Spark
make export portal-dev   # publish gold layers and start the portal on http://localhost:8000
```

To deploy to Databricks and the VPS, see [docs/SETUP.md](docs/SETUP.md) and [docs/DEPLOY_VPS.md](docs/DEPLOY_VPS.md) (Portuguese, with English summaries).

## Costs

Platform: $0. Databricks Free Edition, GitHub Actions (public repository), dbt Core, DuckDB and Power BI Desktop are free. The only paid infrastructure is the VPS, which already existed.

## Licenses and sources

Code under [MIT](LICENSE). Data: ANP, IBGE and Central Bank of Brazil (open government data); Olist (Kaggle, CC BY-NC-SA 4.0, non-commercial use with attribution). Streaming events are synthetic.
