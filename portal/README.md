# Portal · site + API de dados

FastAPI + DuckDB servindo as camadas gold dos três projetos como JSON, mais o site bilíngue (PT/EN) que consome essa API. Deploy em container na VPS via Dokploy ([docs/DEPLOY_VPS.md](../docs/DEPLOY_VPS.md)).

```bash
cd portal
pip install -r requirements.txt
uvicorn app.main:app --reload        # http://localhost:8000 · Swagger em /api/docs
pytest tests                         # a partir da raiz do repositório
```

| Caminho | Conteúdo |
|---|---|
| `/` | site (HTML/CSS/JS sem framework, ECharts e fonte Archivo embutidos) |
| `/api/docs` | Swagger com todos os endpoints |
| `/api/meta` | contagens por camada, testes do dbt, datas da última publicação |
| `/api/combustiveis/*` | preços mensais (nominal, real, US$), semanais, ranking, paridade, bandeiras, qualidade |
| `/api/olist/*` | KPIs mensais, categorias, entregas por UF, coortes, vendedores |
| `/api/streaming/*` | métricas, janelas, status dos pedidos, histórico SCD2 por cliente |
| `/data/...` | Parquet gold (fonte do Power BI) |
| `/dbt-docs/` | documentação e linhagem do dbt |

Os dados em `data/` são gerados por `scripts/export_gold.py` no workflow `data-refresh`: não edite à mão.

**English:** FastAPI + DuckDB data API over the gold Parquet files of the three projects, plus the bilingual website that consumes it. Read-only, parameterized queries, validated filters and HTTP caching.
