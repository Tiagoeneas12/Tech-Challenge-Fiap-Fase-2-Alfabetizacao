# Decisões arquiteturais

| Decisão | Escolha atual | Motivo | Cuidado |
|---|---|---|---|
| Nuvem principal | AWS | Centralizar armazenamento, processamento, eventos e observabilidade | Medir transferência GCP → AWS |
| Fonte de dados | BigQuery público (GCP) | O dataset oficial está publicado nessa plataforma | Somente leitura; medir bytes e eventual egress |
| Data lake | Amazon S3 | Guardar Bronze, Silver e Gold em arquivos | Preservar histórico e bloquear acesso público |
| Catálogo | AWS Glue Data Catalog | Registrar schemas e tabelas localizadas no S3 | Registrar as tabelas antes das consultas Athena |
| Consulta | Amazon Athena | Executar SQL sobre os arquivos no S3 | Controlar bytes escaneados |
| Transformação | Python + SQL Athena | Ferramentas diretas e suficientes para iniciar | Confirmar tipos, joins e schema real |
| Streaming | Kinesis + Lambda | Processar eventos quase em tempo real na AWS | Tratar retentativas e duplicidade |
| Idempotência | DynamoDB | Evitar reprocessar o mesmo `event_id` | Definir TTL e estratégia para falhas parciais |
| Dead-letter | SQS | Isolar eventos inválidos | Testar fila e retenção |
| Observabilidade | CloudWatch + métricas persistidas em S3 | Ver falhas, latência, volume e histórico | Print de terminal não basta |

A primeira versão não inclui uma ferramenta de orquestração dedicada. As etapas são executadas por comandos documentados e cada execução deve gerar evidências. A equipe poderá avaliar automação depois que os módulos funcionarem individualmente.

## Atualização da fonte

Registrar quando cada tabela da Base dos Dados foi extraída. A cada execução, criar novo `run_id` e preservar o histórico. Não presumir que a fonte seja incremental: verificar a atualização da origem e decidir se a ingestão será completa ou filtrada por período.
