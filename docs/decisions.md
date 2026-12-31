# Decisões arquiteturais

| Decisão | Escolha atual | Motivo | Cuidado |
|---|---|---|---|
| Nuvem principal | AWS | Centralizar armazenamento, processamento, eventos e observabilidade | Medir transferência GCP → AWS |
| Fonte de dados | BigQuery público (GCP) | O dataset oficial está publicado nessa plataforma. A tabela `alunos` (entre 100 MB e 1 GB) só tem download gratuito pelo BigQuery; o download direto exige plano pago da Base dos Dados. Por isso o GCP é usado apenas para leitura e todo o armazenamento e processamento fica na AWS | Somente leitura; medir bytes e eventual egress |
| Data lake | Amazon S3 | Guardar Bronze, Silver e Gold em arquivos | Preservar histórico e bloquear acesso público |
| Catálogo | AWS Glue Data Catalog | Registrar schemas e tabelas localizadas no S3 | Registrar as tabelas antes das consultas Athena |
| Ingestão da Bronze | Carga completa a cada execução, com novo `run_id` | As tabelas são pequenas e a fonte muda pouco; cada carga fica na sua pasta (`ingestion_date`/`run_id`), então o histórico é preservado | Uma carga completa usa cerca de 476 MB do BigQuery (faixa gratuita de 1 TiB/mês) |
| Formato da Bronze | Parquet com Snappy, tipos originais do BigQuery | Arquivo colunar e comprimido (a tabela `alunos` cai de 423 MB para 167 MB) e cópia fiel da fonte | Colunas listadas pelo nome nas consultas para uma coluna nova não entrar sem revisão |
| Registro no catálogo | DDL de tabela externa no Athena | O schema já é conhecido e DDL no Athena não é cobrado; o Glue Crawler cobra por tempo de execução | Rodar `MSCK REPAIR` após cada carga (já automático no fim da ingestão) |
| Controle de custo da ingestão | Dry run antes de cada consulta e `maximum_bytes_billed` no job | Interrompe a carga antes de cobrar se a consulta passar do limite | Limite em `BATCH_MAX_BYTES_BILLED` (1 GB por padrão) |
| Consulta | Amazon Athena | Executar SQL sobre os arquivos no S3 | Controlar bytes escaneados |
| Transformação | Python + SQL Athena | Ferramentas diretas e suficientes para iniciar | Confirmar tipos, joins e schema real |
| Streaming | SQS Standard + Lambda | Processar eventos quase em tempo real na AWS com uma fila gerenciada, cobrada por requisição e sem capacidade provisionada | A fila Standard pode entregar a mesma mensagem mais de uma vez e não garante ordem; por isso a duplicidade é tratada por `event_id` no DynamoDB |
| Idempotência | DynamoDB | Evitar reprocessar o mesmo `event_id` | Definir TTL e estratégia para falhas parciais |
| Dead-letter | SQS | Isolar eventos inválidos | Testar fila e retenção |
| Observabilidade | CloudWatch + métricas persistidas em S3 | Ver falhas, latência, volume e histórico | Print de terminal não basta |

A primeira versão não inclui uma ferramenta de orquestração dedicada. As etapas são executadas por comandos documentados e cada execução deve gerar evidências. A equipe poderá avaliar automação depois que os módulos funcionarem individualmente.

## Atualização da fonte

Registrar quando cada tabela da Base dos Dados foi extraída. A cada execução, criar novo `run_id` e preservar o histórico. Não presumir que a fonte seja incremental: verificar a atualização da origem e decidir se a ingestão será completa ou filtrada por período.

Decisão: ingestão completa. As tabelas não têm uma coluna confiável de data de atualização por linha, o volume é pequeno e a fonte é atualizada com pouca frequência. Cada execução grava uma cópia inteira numa pasta própria, e a data e hora da extração ficam em `ingested_at` em cada linha e no registro da carga em `ops/pipeline_runs`.
