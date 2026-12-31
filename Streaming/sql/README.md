# Athena para o streaming

1. Em [create_events_table.sql](create_events_table.sql), troque SEU_BUCKET e SEU_PREFIX pelos valores de AWS_S3_BUCKET e AWS_S3_PREFIX. Confira o banco alfabetizacao_streaming. Execute o DDL no Athena. A tabela externa lê as subpastas da Silver sem registrar partições, adequado a esta demonstração pequena. Se já existir tabela com outro schema ou particionamento, confira SHOW CREATE TABLE e ajuste antes de prosseguir. IF NOT EXISTS preserva a definição existente.
2. Execute [create_gold_view.sql](create_gold_view.sql) conferindo também o banco alfabetizacao_gold. A visão lê o último resultado simulado por município, ano, série e rede, com desempate pelo ID. Registros sem rede e série permanecem em recorte próprio.
3. Execute [create_pipeline_runs_table.sql](create_pipeline_runs_table.sql) para catalogar as métricas persistidas em `ops/pipeline_runs/` (`alfabetizacao_streaming.execucoes_pipeline`), permitindo auditar rejeições/DLQ, duplicidades, latência média e execuções Batch/Streaming via SQL.

Para acompanhar a chegada dos eventos use a consulta abaixo. Confira a estimativa de consumo antes de executar.

```sql
SELECT id_municipio, ano, serie, rede, taxa_alfabetizacao, origem, latencia_ms
FROM alfabetizacao_gold.indicadores_simulados
ORDER BY from_iso8601_timestamp(ingerido_em) DESC
LIMIT 10;
```
