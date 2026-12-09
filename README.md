# Portfólio de Engenharia de Dados · João Rossini

[![CI](https://github.com/CalilJoao/Portifolio_Engenharia_de_dados/actions/workflows/ci.yml/badge.svg)](https://github.com/CalilJoao/Portifolio_Engenharia_de_dados/actions/workflows/ci.yml)
[![data-refresh](https://github.com/CalilJoao/Portifolio_Engenharia_de_dados/actions/workflows/data-refresh.yml/badge.svg)](https://github.com/CalilJoao/Portifolio_Engenharia_de_dados/actions/workflows/data-refresh.yml)

🇧🇷 Português · [🇺🇸 English](README.en.md)

**Portal ao vivo:** <https://dados.joaorossini.com> (site + API de dados servidos pelos próprios pipelines)

Três projetos de ponta a ponta, rodando de verdade e com custo zero de plataforma: **Databricks Free Edition**, **dbt**, **Power BI**, **GitHub Actions** e uma **API de dados** na minha VPS. Cada número do portal sai de uma camada gold publicada automaticamente, com testes de qualidade a cada execução.

| Projeto | Dados | O que demonstra |
|---|---|---|
| [**1. Lakehouse de Combustíveis**](projects/01-lakehouse-combustiveis) | ANP, IBGE, Banco Central (públicos, BR) | Medalhão no Databricks, Auto Loader, Delta MERGE incremental, motor de qualidade com quarentena, ingestão híbrida (Actions → Volume UC) |
| [**2. E-commerce Dimensional**](projects/02-ecommerce-dbt) | Olist, 100 mil pedidos | dbt com esquema estrela, SCD2 por *gaps and islands*, um SQL para DuckDB e Databricks, 66 testes + unit test, **Power BI como código** (TMDL + PBIR) |
| [**3. Streaming + CDC**](projects/03-streaming-cdc) | Eventos sintéticos realistas | Lakeflow Declarative Pipelines, watermarks, deduplicação, AUTO CDC SCD1/SCD2, expectations |
| [**Portal**](portal) | Gold dos 3 projetos | FastAPI + DuckDB servindo Parquet, site bilíngue, deploy com Dokploy |

## Arquitetura

```mermaid
flowchart LR
  subgraph Fontes
    ANP[ANP<br/>preços semanais]
    IBGE[IBGE<br/>municípios]
    BCB[BCB SGS<br/>IPCA e PTAX]
    OL[Olist<br/>CSV]
    GEN[Gerador<br/>de eventos]
  end
  subgraph GH[GitHub Actions]
    EX[Extração<br/>retry, encoding, manifesto]
    CI[CI: ruff, pytest,<br/>dbt build, PBIP check]
  end
  subgraph DBX[Databricks Free Edition · Unity Catalog]
    VOL[(Volumes<br/>landing)]
    B[Bronze<br/>Auto Loader]
    S[Silver<br/>DQ + MERGE]
    G[Gold]
    DBT[dbt task<br/>marts]
    LDP[Lakeflow pipeline<br/>AUTO CDC]
  end
  subgraph VPS[VPS · Dokploy]
    API[FastAPI + DuckDB]
    WEB[Site bilíngue]
  end
  PBI[Power BI<br/>TMDL + DAX]

  ANP & IBGE & BCB --> EX --> VOL --> B --> S --> G
  OL --> VOL --> DBT
  GEN --> VOL --> LDP
  G & DBT & LDP -. Parquet gold .-> API --> WEB
  API -. /data .-> PBI
  DBT -. SQL Warehouse .-> PBI
```

**Por que a extração roda no GitHub Actions?** O Databricks Free Edition restringe a internet de saída a domínios confiáveis. Em vez de contornar isso, o projeto usa o mesmo padrão de ambientes corporativos com rede privada: extrair na borda e processar no lakehouse. Os arquivos vão para um Volume do Unity Catalog pela Files API, e o Auto Loader enxerga só o que for novo.

**Um código, dois ambientes.** As transformações PySpark são funções puras (`DataFrame → DataFrame`) e o I/O fica isolado. Por isso o mesmo pacote roda no job serverless do Databricks (Delta, MERGE) e no CI (Spark local, Parquet), e os testes cobrem exatamente o que vai para produção. No dbt, macros com `adapter.dispatch` fazem o mesmo SQL compilar para DuckDB e Databricks.

## Estrutura

```
├── projects/
│   ├── 01-lakehouse-combustiveis/   # PySpark + bundle Databricks + ingestão
│   ├── 02-ecommerce-dbt/            # dbt + bundle + Power BI (powerbi/)
│   └── 03-streaming-cdc/            # Lakeflow pipeline + Structured Streaming local
├── portal/                          # FastAPI + site + Dockerfile (deploy na VPS)
├── tools/validate_bundles.py        # valida bundles offline contra o schema do CLI
├── docs/                            # setup do Databricks, deploy na VPS, decisões
└── .github/workflows/               # ci.yml e data-refresh.yml
```

## Rodando localmente

Pré-requisitos: Python 3.11+, Java 17 (para o PySpark).

```bash
make setup               # dependências
make test                # 31 testes (PySpark + API)
make olist-local         # dbt build no DuckDB (baixa a Olist)
make streaming-local     # gera eventos e processa em Structured Streaming
make combustiveis-local  # extrai ANP/IBGE/BCB e roda o medalhão em Spark local
make export portal-dev   # publica as golds e sobe o portal em http://localhost:8000
```

Para colocar no Databricks e na VPS, siga [docs/SETUP.md](docs/SETUP.md) e [docs/DEPLOY_VPS.md](docs/DEPLOY_VPS.md).

## Decisões de engenharia

Registradas em [docs/DECISOES.md](docs/DECISOES.md): por que Free Edition, por que extração fora do Databricks, por que DuckDB no CI, por que Parquet versionado como camada de serving, e os trade-offs de cada escolha.

## Custos

Plataforma: R$ 0. Databricks Free Edition, GitHub Actions (repositório público), dbt Core, DuckDB e Power BI Desktop são gratuitos. A única infraestrutura paga é a VPS, que já existia.

## Licenças e fontes

Código sob [MIT](LICENSE). Dados: ANP, IBGE e Banco Central (dados abertos governamentais); Olist (Kaggle, CC BY-NC-SA 4.0, uso não comercial com atribuição). Os eventos de streaming são sintéticos.
