# Power BI · OlistEcommerce (PBIP)

Projeto Power BI no formato aberto **PBIP**: modelo semântico em **TMDL** e relatório em **PBIR**. Tudo é gerado por [`build_pbip.py`](build_pbip.py), então medidas, relacionamentos e layout mudam por pull request com diff legível.

```bash
python build_pbip.py --check --schemas /caminho/para/microsoft/json-schemas
```

O CI regenera os arquivos, valida cada JSON contra os schemas oficiais (`report 2.0.0`, `page 2.0.0`, `visualContainer 2.0.0`, `pbip 1.0.0`) e falha se o que está commitado divergir do gerador.

## Abrir no Power BI Desktop

1. Clone o repositório e abra `OlistEcommerce.pbip` (Power BI Desktop de meados de 2025 em diante, gratuito).
2. Na primeira abertura, clique em **Atualizar**. Com o parâmetro `FonteDados = "Portal"`, os dados vêm dos Parquet públicos em `https://dados.joaorossini.com/data/powerbi/` (acesso anônimo).
3. Para ler direto do Databricks: **Transformar dados → Parâmetros** → `FonteDados = "Databricks"`, preencha `DatabricksHost` e `DatabricksHttpPath` (SQL Warehouses → Connection details) e autentique com um token pessoal quando o Desktop pedir.

> Este PBIP foi gerado como código e validado contra os schemas oficiais, mas não foi aberto num Power BI Desktop durante a geração. Se a sua versão do Desktop reclamar de algo, abra, ajuste e **salve**: o Desktop regrava os arquivos no formato dele e o diff mostra exatamente o que mudou.

## Conteúdo

| Página | Visuais |
|---|---|
| Visão executiva | Segmentação por ano, cartões (GMV, Pedidos, Ticket Médio, Nota Média, % Atraso), GMV por mês, GMV por UF, clientes ativos por mês |
| Logística | Prazo médio, % atraso, frete % do pedido, % detratores, atraso por UF, prazo por mês, resumo por região |
| Produtos e vendedores | GMV por categoria, vendedores por cidade com participação, GMV por faixa de peso |

**Medidas (pasta → medida):** Volume → Pedidos, Clientes Ativos · Receita → GMV, Frete, Ticket Médio · Receita\Tempo → GMV Mês Anterior, GMV MoM %, GMV YoY %, GMV Acumulado Ano · Produtos → GMV Itens, % do GMV · Logística → Pedidos Entregues, Pedidos Atrasados, % Atraso, Prazo Médio (dias), Frete % do Pedido · Satisfação → Nota Média, % Detratores.

**Modelo:** esquema estrela com `fct_orders` e `fct_order_items`; `dim_date` marcada como tabela de datas (inteligência de tempo); `dim_customers` SCD2 relacionada pela chave substituta vigente na data da compra; medidas implícitas desabilitadas (`discourageImplicitMeasures`).
