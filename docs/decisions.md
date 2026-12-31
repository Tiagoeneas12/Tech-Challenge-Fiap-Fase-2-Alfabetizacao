# Decisões arquiteturais

| Decisão | Escolha atual | Motivo | Cuidado / Trade-off |
|---|---|---|---|
| Nuvem principal | AWS (`us-east-2` — Ohio) | Centralizar armazenamento, processamento, eventos e observabilidade | Conta no plano AWS Projects restrita a `us-east-2`; medir transferência GCP → AWS |
| Autenticação local AWS | `aws login` com perfil individual | Evitar chaves estáticas no `.env` | Na Lambda usar a execution role |
| Fonte de dados | BigQuery público (GCP) | O dataset oficial está publicado nessa plataforma | Somente leitura; medir bytes e eventual egress |
| Data lake | Amazon S3 (`tech-challenge-alfabetizacao-grupo41-2026`) | Guardar Bronze, Silver, Gold e `ops/` em arquivos | Bucket privado (SSE-S3) com versionamento desativado: histórico garantido por caminhos imutáveis (`run_id` no Batch e UUID por tentativa no Streaming) |
| Catálogo | AWS Glue Data Catalog | Registrar schemas e tabelas localizadas no S3 | Registrar as tabelas antes das consultas Athena |
| Consulta | Amazon Athena (`alfabetizacao-grupo41`) | Executar SQL sobre os arquivos no S3 | Limite de `1 GB`/consulta + alarme CloudWatch/SNS de `5 GB/dia`; resultados em `athena-resultados/` |
| Transformação | Python + SQL Athena | Ferramentas diretas e suficientes para a primeira versão (sem dbt/Airflow) | Confirmar tipos, joins e schema real |
| Streaming | SQS Standard + Lambda | Uma fila atende ao único Consumer, com processamento em micro-lotes e DLQ | Entrega pelo menos uma vez. A Bronze preserva o histórico para eventual reprocessamento. Não há reprodução automática por offset |
| Idempotência | DynamoDB (`alfabetizacao-processed-events`) | Evitar reprocessar o mesmo `event_id` com consistência forte | Modo On-demand + TTL de 30 dias (`expires_at`) após conclusão e retomada de pendências |
| Dead-letter | SQS Standard (`alfabetizacao-dlq`) | Isolar eventos inválidos, conflitos de payload e falhas após 5 tentativas | Retenção de 14 dias; inspecionar antes de qualquer redrive |
| Observabilidade | CloudWatch Logs/Alarmes + SNS + `ops/pipeline_runs/` no S3 | Persistir falhas, latência real (`latencia_ms`), volume e histórico | Print de terminal não basta; manter gatilho SQS desabilitado fora de testes para FinOps |

A primeira versão não inclui uma ferramenta de orquestração dedicada (Airflow/dbt). As etapas Batch são executadas por comandos documentados e o Streaming via gatilho SQS → Lambda, gerando evidências persistidas.

## Atualização da fonte

Registrar quando cada tabela da Base dos Dados foi extraída. A cada execução, criar novo `run_id` e preservar o histórico. Não presumir que a fonte seja incremental: verificar a atualização da origem e decidir se a ingestão será completa ou filtrada por período.
