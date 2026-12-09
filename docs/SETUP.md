# Setup: Databricks Free Edition + GitHub

*English summary at the end.*

Tudo aqui é gratuito. Sem estes passos o portfólio já funciona (CI, Spark local, dbt no DuckDB e portal); com eles, os três projetos também rodam no Databricks a cada execução do `data-refresh`.

## 1. Criar o workspace

1. Acesse <https://www.databricks.com/learn/free-edition> e crie a conta (Google, Microsoft ou e-mail).
2. Recomendado: em **Settings**, faça a verificação pelo LinkedIn, que libera limites maiores (inclusive internet de saída). O projeto **não depende** disso, porque a extração roda no GitHub Actions.
3. Anote a URL do workspace, por exemplo `https://dbc-a1b2c3d4-e5f6.cloud.databricks.com`.

## 2. Gerar um token

**Settings → Developer → Access tokens → Generate new token** (validade de 90 dias, por exemplo). Copie o valor `dapi...`. Ele não aparece de novo.

## 3. Cadastrar os secrets no GitHub

No repositório: **Settings → Secrets and variables → Actions → New repository secret**

| Nome | Valor |
|---|---|
| `DATABRICKS_HOST` | URL do workspace (passo 1) |
| `DATABRICKS_TOKEN` | token `dapi...` (passo 2) |
| `DOKPLOY_DEPLOY_WEBHOOK` | *(opcional)* URL de deploy do Dokploy, ver [DEPLOY_VPS.md](DEPLOY_VPS.md) |

## 4. Primeira execução

**Actions → data-refresh → Run workflow.** O job `databricks`:

1. faz `bundle deploy -t prod` dos três projetos (cria os schemas `combustiveis`, `olist_raw` e `streaming`, os volumes, os jobs e o pipeline);
2. envia o landing da ANP/IBGE/BCB e os CSVs da Olist para os Volumes;
3. roda `combustiveis_medalhao`, `olist_dbt` e `streaming_cdc_job`.

No workspace, confira em **Catalog → workspace** as tabelas bronze/silver/gold, em **Jobs & Pipelines** as execuções e, no pipeline de streaming, o grafo com as métricas das expectations.

## 5. Power BI conectado ao Databricks (opcional)

**SQL Warehouses → Serverless Starter Warehouse → Connection details**: copie *Server hostname* e *HTTP path* para os parâmetros `DatabricksHost` e `DatabricksHttpPath` do PBIP e troque `FonteDados` para `Databricks`. Ver [powerbi/README.md](../projects/02-ecommerce-dbt/powerbi/README.md).

## Limites do Free Edition que influenciaram o desenho

- Só computação serverless e um SQL Warehouse 2X-Small: os jobs usam `environments` serverless e a task dbt usa o warehouse via `lookup`.
- Internet de saída restrita: extração no GitHub Actions.
- Um pipeline Lakeflow ativo por tipo: o Projeto 3 usa um só, em modo triggered.
- Contas inativas por muito tempo podem ser removidas: o agendamento semanal mantém o workspace em uso.

---

### English summary

1. Create a Databricks Free Edition workspace (optionally verify with LinkedIn for higher limits).
2. Generate a personal access token (Settings → Developer).
3. Add `DATABRICKS_HOST` and `DATABRICKS_TOKEN` (and optionally `DOKPLOY_DEPLOY_WEBHOOK`) as GitHub Actions secrets.
4. Run the `data-refresh` workflow: it deploys the three bundles, uploads files to UC Volumes and runs the jobs and the Lakeflow pipeline.
5. Optionally point the Power BI project at the SQL Warehouse.
