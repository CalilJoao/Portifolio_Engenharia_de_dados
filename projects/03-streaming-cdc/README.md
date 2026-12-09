# Projeto 3 · Streaming de Pedidos + CDC de Clientes

🇧🇷 Português · [🇺🇸 English summary](#english-summary)

> Eventos chegando atrasados, duplicados e fora de ordem, e um feed CDC com UPDATEs invertidos e DELETEs. O pipeline tem que dar a resposta certa mesmo assim.

## O gerador (de propósito, hostil)

`src/streaming/generator.py` é determinístico (seed) e retomável: gerar 5 lotes de uma vez dá exatamente o mesmo resultado que gerar 3 e depois 2 (testado). Ele injeta:

| Problema | Como aparece |
|---|---|
| Entrega *at-least-once* | ~4% dos eventos duplicados com o mesmo `event_id` |
| Atraso moderado | eventos que só chegam no lote seguinte, com `event_ts` antigo |
| Atraso extremo | um evento por lote 3 horas no passado (além de qualquer watermark razoável) |
| CDC fora de ordem | registros trocados de posição dentro do lote; `sequence_num` é a verdade |
| Exclusões | DELETEs que precisam fechar a versão vigente |

## Pipeline Lakeflow (Databricks)

```mermaid
flowchart LR
  L1[(landing/order_events)] --> B1[bronze_order_events<br/>Auto Loader]
  B1 --> S1[silver_order_events<br/>expectations + watermark 30 min<br/>dropDuplicatesWithinWatermark]
  S1 --> G1[gold_vendas_janela_15min<br/>janela + watermark]
  S1 --> G2[gold_status_pedidos<br/>AUTO CDC SCD1]
  L2[(landing/customers_cdc)] --> B2[bronze_customers_cdc]
  B2 --> C[clientes_scd2<br/>AUTO CDC SCD2<br/>apply_as_deletes]
  C --> G3[gold_clientes_atuais<br/>materialized view]
```

- `src/pipelines/streaming_pipeline.py` usa a API atual `from pyspark import pipelines as dp` (`@dp.table`, `@dp.expect_or_drop`, `dp.create_auto_cdc_flow`, `@dp.materialized_view`).
- Pipeline **serverless em modo triggered**: processa o que chegou e desliga (custo zero parado). O Free Edition permite um pipeline ativo por tipo, e este projeto usa só um.
- Job do bundle: `gerar_eventos` (escreve 2 lotes no Volume) → `atualizar_pipeline`.

## A mesma semântica em Spark puro (CI)

Para provar o entendimento além da ferramenta, `src/streaming/local_stream.py` reimplementa tudo com Structured Streaming:

- fonte de arquivos com `maxFilesPerTrigger=1` (um lote por micro-batch);
- `withWatermark` + `dropDuplicatesWithinWatermark`;
- janela de 15 min em modo **append** (só emite janelas fechadas, que nunca mudam depois);
- `foreachBatch` que acumula o changelog CDC e **recalcula a SCD2 das chaves afetadas** (`logic.scd2_from_changelog`): idempotente e tolerante a fora de ordem, com a mesma semântica do AUTO CDC (`__START_AT/__END_AT` pelo `sequence_num`, DELETE fecha a versão, UPDATE sem mudança não cria versão).

Uma execução típica: 1.646 eventos recebidos, 66 duplicatas e tardios removidos, 6 linhas descartadas pelo watermark e 92 versões de clientes.

## Como rodar

```bash
python src/streaming/generator.py --out ../../.data/stream --batches 8
python src/streaming/local_stream.py --input ../../.data/stream --out ../../.data/stream_out
pytest tests                                          # 5 testes, incluindo ponta a ponta

databricks bundle deploy -t prod && databricks bundle run -t prod streaming_cdc_job
```

---

## English summary

A deterministic, resumable generator produces deliberately hostile data: duplicates, late and very late events, out-of-order CDC and deletes.

- **Lakeflow Declarative Pipeline** (serverless, triggered): Auto Loader bronze, silver with expectations, a 30-minute watermark and `dropDuplicatesWithinWatermark`, 15-minute windowed gold, **AUTO CDC SCD1** for current order status and **AUTO CDC SCD2** (with deletes) for customers.
- **Same semantics in plain Structured Streaming**, run in CI: append-mode windows, `foreachBatch` rebuilding SCD2 for affected keys from the full changelog (idempotent and order-independent), covered by 5 tests.
