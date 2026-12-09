# Projeto 1 · Lakehouse de Preços de Combustíveis

🇧🇷 Português · [🇺🇸 English summary](#english-summary)

> Quanto custa abastecer no Brasil, semana a semana, por município, corrigido pela inflação e em dólar.

Coletas semanais do **Levantamento de Preços de Combustíveis da ANP** (milhares de postos), enriquecidas com a **API de Localidades do IBGE** e com **IPCA e PTAX do Banco Central (SGS)**, numa arquitetura medalhão no **Databricks Free Edition**.

## Arquitetura

```mermaid
flowchart LR
  subgraph Actions[GitHub Actions · segundas 08:17]
    X1[ANP<br/>scraping de links + ZIP/CSV] --> N[normalize_csv<br/>UTF-8, ';', cabeçalho canônico]
    X2[IBGE API] --> J1[JSONL]
    X3[BCB SGS<br/>janelas anuais] --> J2[JSONL]
  end
  N & J1 & J2 -->|Files API| V[(Volume UC<br/>combustiveis.landing)]
  subgraph Job[Job serverless · bundle]
    V --> B[bronze_anp_precos<br/>Auto Loader availableNow]
    B --> S[silver_precos<br/>tipagem, dedup, IBGE, DQ<br/>MERGE incremental]
    S --> Q[silver_precos_quarentena]
    S --> G1[gold_precos_semanais]
    S --> G2[gold_precos_mensais_real<br/>IPCA + PTAX]
    S --> G3[gold_ranking_municipios]
    S --> G4[gold_bandeiras]
    S --> G5[gold_paridade_etanol]
    S --> G6[gold_qualidade]
  end
```

## Decisões que valem destacar

| Problema real | Solução |
|---|---|
| A ANP não segue padrão de nomes (há `01-dados-abertos-...`, `precos-...-12.csv`, link sem `.csv` e até typo `cados-abertos`) | Descoberta por pasta + produto com regex tolerante; o mês é inferido do nome. Testado com os casos reais. |
| Arquivos mudam de encoding (UTF-8 com BOM, CP1252), delimitador e cabeçalho entre períodos | `normalize_csv` converte tudo na borda para um layout canônico. Colunas desconhecidas são descartadas **e registradas no manifesto** (schema drift visível no resumo do workflow). |
| O arquivo mensal do mês corrente é republicado toda semana com mais linhas | Auto Loader com `cloudFiles.allowOverwrites` + deduplicação por `id` (hash de posto, produto e data) no MERGE da silver. |
| A mesma coleta aparece no mensal e depois no semestral | `row_number()` por `id` priorizando a ingestão mais recente. |
| Nome de município da ANP não casa com o IBGE (`SANT'ANA` x `SANTANA`, acentos) | Chave normalizada idêntica em Python e Spark (testada para dar o mesmo resultado). Taxa de *match* vira métrica de qualidade. |
| IPCA sai com ~10 dias de defasagem | Índice encadeado com *forward fill* no calendário dos indicadores: o mês corrente herda o último índice e o preço real não some. |
| Free Edition sem internet de saída garantida | Extração no GitHub Actions e envio para Volume pela Files API, de forma idempotente (pula CSV de mesmo tamanho). |

## Qualidade de dados

`combustiveis/quality.py` é um motor declarativo: cada regra é uma condição que **deve** ser verdadeira, e nulo conta como falha (evita o clássico `WHERE NOT cond` que descarta nulos sem avisar).

| Regra | Tipo | Efeito |
|---|---|---|
| `data_coleta_invalida`, `uf_invalida`, `produto_desconhecido`, `preco_venda_fora_da_faixa`, `cnpj_invalido` | crítica | vai para `silver_precos_quarentena` com o motivo |
| `municipio_sem_codigo_ibge`, `preco_compra_ausente` | alerta | fica na silver, conta na métrica |

Cada execução grava uma linha em `gold_qualidade` (taxa de aprovação, match com IBGE, contagem por regra), consumida pelo portal.

## Como rodar

```bash
# local / CI: extrai e roda o medalhão em Spark local (Parquet)
python ingestion/extract.py --dest ../../.data/landing --semesters 2
python src/jobs/run_local.py --landing ../../.data/landing --out ../../.data/lakehouse

# Databricks (Free Edition), com DATABRICKS_HOST e DATABRICKS_TOKEN no ambiente
databricks bundle deploy -t prod
python ingestion/extract.py --dest ../../.data/landing --upload-to /Volumes/workspace/combustiveis/landing
databricks bundle run -t prod combustiveis_medalhao
```

Testes: `pytest projects/01-lakehouse-combustiveis/tests` (20 testes: ingestão com HTML e CSVs reais em formato, transformações, ponta a ponta e idempotência da silver incremental).

## Estrutura

```
ingestion/        extratores (ANP, BCB, IBGE) e upload para Volume
src/combustiveis/ pacote PySpark: bronze, silver, gold, quality, io (UC x local), pipeline
src/jobs/         entrypoints: databricks_entry.py (job) e run_local.py (CI)
resources/        job, schema e volumes do bundle
tests/            fixtures com os formatos reais da ANP e testes
```

---

## English summary

Weekly fuel prices from Brazil's oil agency (ANP), enriched with IBGE municipalities and the Central Bank's inflation (IPCA) and USD rate (PTAX), in a medallion lakehouse on **Databricks Free Edition**.

- **Hybrid ingestion:** Free Edition restricts outbound internet, so extraction runs on GitHub Actions and files land in a Unity Catalog Volume via the Files API.
- **Messy source handling:** inconsistent file names, encodings and headers are normalized at the edge; dropped columns are logged in a manifest (visible schema drift).
- **Auto Loader (`availableNow`) → incremental silver with Delta MERGE** and watermark, deduplicating monthly and semester files.
- **Declarative data quality** with quarantine and an observability row per run.
- **Gold:** weekly prices by state, real (inflation-adjusted) and USD prices, municipality rankings, brand spreads and ethanol/gasoline parity.
- The **same PySpark package** runs in the Databricks job and in CI (20 tests, including end-to-end).
