# Recursos AWS necessários (`us-east-2` — Ohio)

Manter todos os recursos regionais na mesma região (`us-east-2`), registrar os identificadores no `.env` e manter permissões IAM mínimas.

## Recursos do Batch

1. **Amazon S3:** bucket privado (`tech-challenge-alfabetizacao-grupo41-2026`), criptografia padrão (`SSE-S3`), acesso público bloqueado e versionamento desativado (histórico preservado por caminhos imutáveis por `run_id` no Batch e UUID por tentativa no Streaming). Prefixos sob `AWS_S3_PREFIX=tech-challenge-alfabetizacao` (exceto saída do Athena na raiz):
   - `tech-challenge-alfabetizacao/bronze/oficial/`
   - `tech-challenge-alfabetizacao/bronze/streaming/`
   - `tech-challenge-alfabetizacao/silver/` (e `silver/streaming/`)
   - `tech-challenge-alfabetizacao/gold/`
   - `tech-challenge-alfabetizacao/ops/pipeline_runs/`
   - `athena-resultados/` (saída do Athena; aplicar regra de ciclo de vida de 45 dias somente neste prefixo)
2. **AWS Glue Data Catalog:** databases `alfabetizacao_bronze` *(criado)*, `alfabetizacao_silver`, `alfabetizacao_gold` e `alfabetizacao_streaming`.
3. Registrar as tabelas S3 no Glue Catalog por DDL/Athena (evitar crawler desnecessário para controle de custos).
4. **Amazon Athena:** workgroup `alfabetizacao-grupo41` com output em `s3://tech-challenge-alfabetizacao-grupo41-2026/athena-resultados/`, limite de `1 GB` por consulta e alarme CloudWatch/SNS (`alertas-athena-grupo41`) de `5 GB/dia`.

## Recursos do Streaming

1. **Amazon SQS Standard** para o Consumer único do projeto.
   - Fila principal `alfabetizacao-eventos`: visibility timeout `180 s` (6× o timeout da Lambda), retenção `4 dias`, long polling `20 s`, `SSE-SQS`, redrive para `alfabetizacao-dlq` após `5` recebimentos.
   - Dead-letter queue `alfabetizacao-dlq` com visibilidade de `120 s`, retenção de `14 dias`, long polling de `20 s` e `SSE-SQS`.
2. **AWS Lambda (`alfabetizacao-streaming-consumer`):** Python 3.12 (`x86_64`), `256 MB`, timeout `30 s`, handler `Streaming.consumer.lambda_handler.lambda_handler`, gatilho somente na `alfabetizacao-eventos` (lote `5`, janela `0`, **ReportBatchItemFailures** ativado; manter `Disabled` fora de testes). Consulte o [roteiro do Consumer](../../Streaming/README.md).
3. **Amazon DynamoDB (`alfabetizacao-processed-events`):** modo *On-demand*, partition key `event_id` (`String`), sem sort key, TTL numérico ativado em `expires_at` (30 dias após conclusão).
4. **CloudWatch e SNS** com logs registrados em `/aws/lambda/alfabetizacao-streaming-consumer`. Falta demonstrar alarmes de DLQ visível e de `consumer_failed` com notificação recebida. A idade da mensagem mais antiga é opcional.

## Permissões IAM (`alfabetizacao-streaming-consumer-role`)

Conceder somente permissões mínimas (`AWSLambdaBasicExecutionRole` + política inline `alfabetizacao-streaming-consumer-policy`):
- **S3:** `s3:PutObject` restrito a `tech-challenge-alfabetizacao/{bronze/streaming,silver/streaming,ops/pipeline_runs}/*` no bucket do projeto.
- **DynamoDB:** `dynamodb:PutItem`, `GetItem` e `UpdateItem` em `alfabetizacao-processed-events`.
- **SQS:** `sqs:ReceiveMessage`, `DeleteMessage`, `GetQueueAttributes` e `ChangeMessageVisibility` na `alfabetizacao-eventos`; `sqs:SendMessage` na `alfabetizacao-dlq`.
- **Lambda / CloudWatch Logs:** via `AWSLambdaBasicExecutionRole`.
- **Producer local:** `sqs:SendMessage` na `alfabetizacao-eventos`.

A Lambda usa sua execution role própria (`alfabetizacao-streaming-consumer-role`). Nunca colocar access keys ou `AWS_PROFILE` no código, no Git ou nas variáveis de ambiente da Lambda.

## Integração GCP

No GCP não criar recursos de armazenamento, mensageria ou processamento para o projeto.
O GCP é usado somente para ler a fonte pública do BigQuery. Cada desenvolvedor precisa ter ADC e um projeto GCP de billing configurado conforme o README principal.

## Evidências

Guardar query/job IDs, `RequestId` da Lambda, contagem de linhas/objetos, bytes processados, duração, latência real (`latencia_ms`) e logs em `docs/evidencias/`. Manter o gatilho SQS desabilitado fora das janelas de teste.
