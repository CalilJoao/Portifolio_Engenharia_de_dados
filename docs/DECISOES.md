# Decisões de engenharia (ADRs resumidos)

Cada decisão traz contexto, escolha e o que se perdeu com ela. Trade-off explícito vale mais do que a escolha em si.

### 1. Databricks Free Edition como plataforma de produção
**Contexto:** requisito de custo zero e relevância de mercado.
**Escolha:** Free Edition (serverless, Unity Catalog, Lakeflow, jobs).
**Trade-off:** sem SLA, cotas de uso, internet de saída restrita e uso não comercial. Aceitável para portfólio; todo o código roda igual num workspace pago.

### 2. Extração fora do Databricks (GitHub Actions → Volume)
**Contexto:** gov.br e a API do BCB não estão garantidos na lista de domínios liberados do Free Edition.
**Escolha:** extrair no Actions, normalizar na borda e enviar pela Files API.
**Trade-off:** mais uma peça móvel. Em troca, o padrão é o mesmo de ambientes com rede privada, e a normalização na borda (encoding, cabeçalho) simplifica a bronze.

### 3. Transformações como funções puras + I/O isolado
**Contexto:** testar PySpark costuma exigir cluster ou mocks frágeis.
**Escolha:** `DataFrame → DataFrame` em `bronze/silver/gold.py`; `io.py` com `UnityCatalog` (Delta, MERGE) e `LocalCatalog` (Parquet, MERGE emulado).
**Trade-off:** o MERGE local é uma emulação; a semântica de Delta (time travel, constraints) só é exercitada no Databricks.

### 4. DuckDB no CI, Databricks em produção (dbt)
**Contexto:** rodar dbt contra o warehouse em todo PR gasta cota e exige credencial no CI.
**Escolha:** um projeto dbt, dois targets, `adapter.dispatch` onde os dialetos divergem.
**Trade-off:** é preciso evitar funções específicas de um motor (QUALIFY, percentis) nos modelos. Esse limite é saudável para portabilidade.

### 5. Parquet versionado como camada de serving
**Contexto:** o portal precisa de dados sem depender de um warehouse ligado 24/7 (o Free Edition desliga o compute).
**Escolha:** o CI exporta as golds para Parquet determinístico (ORDER BY + zstd) no repositório; a API lê com DuckDB.
**Trade-off:** ~20 MB no git e dados com a frequência do agendamento (semanal). Como só mudanças reais geram commit, o histórico cresce devagar.

### 6. SCD2 da Olist derivada de eventos em vez de snapshot
**Contexto:** o dataset é estático; um snapshot do dbt não teria mudanças para capturar.
**Escolha:** *gaps and islands* sobre o histórico de pedidos (mudança de endereço entre compras), com join point-in-time na fato. O snapshot `snap_products` fica como demonstração do mecanismo.
**Trade-off:** a "data de mudança" é a data da compra, não a data real da mudança de endereço.

### 7. Power BI gerado por código
**Contexto:** `.pbix` é binário e impossível de revisar.
**Escolha:** PBIP (TMDL + PBIR) gerado por script e validado contra os schemas oficiais.
**Trade-off:** ajustes finos de layout são mais rápidos no Desktop; o fluxo previsto é ajustar lá, salvar e trazer as mudanças para o gerador.

### 8. Streaming em modo triggered
**Contexto:** pipeline contínuo consome cota o tempo todo.
**Escolha:** `continuous: false` (processa o que chegou e desliga) e `availableNow` no Auto Loader.
**Trade-off:** latência de minutos em vez de segundos, irrelevante para o caso.
