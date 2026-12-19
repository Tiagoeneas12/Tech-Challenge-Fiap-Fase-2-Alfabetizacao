# Recursos AWS necessários

Escolher a mesma região para os recursos regionais, registrar a região no `.env` e manter permissões IAM mínimas.

## Recursos do Batch

1. **Amazon S3:** bucket privado, criptografia padrão e versionamento habilitado. Prefixos:
   - `bronze/oficial/`
   - `bronze/streaming/`
   - `silver/`
   - `gold/`
   - `ops/pipeline_runs/`
   - `athena-results/`
2. **AWS Glue Data Catalog:** databases `alfabetizacao_bronze`, `alfabetizacao_silver`, `alfabetizacao_gold` e `alfabetizacao_streaming`.
3. Registrar as tabelas S3 no Glue Catalog por DDL/Athena ou crawler. Se optar por crawler, avaliar cobrança.
4. **Amazon Athena:** workgroup dedicado com output no S3 e limite de bytes escaneados.

## Recursos do Streaming

1. **Kinesis Data Streams:** nome igual a `KINESIS_STREAM_NAME`.
2. **AWS Lambda:** função baseada em `Streaming/consumer/lambda_handler.py`, acionada pelo Kinesis Event Source Mapping.
3. **DynamoDB:** tabela com partition key `event_id` (String) e TTL `expires_at`.
4. **SQS:** fila para eventos inválidos/rejeitados.
5. **CloudWatch:** logs, alarmes de falha, throttles e idade do iterator Kinesis.

## Permissões IAM

Conceder somente permissões necessárias:
- S3: `ListBucket`, `GetObject`, `PutObject` nos prefixos do projeto.
- Athena: iniciar/consultar queries no workgroup do projeto.
- Glue: consultar e registrar metadados apenas nos databases usados.
- Kinesis: `PutRecords` para o Producer; permissões de consumo necessárias para o mapeamento Lambda.
- DynamoDB: `PutItem` para idempotência (e permissões adicionais apenas se implementarem liberação/consulta).
- SQS: `SendMessage` na fila de rejeitados.
- Lambda: gravar logs no CloudWatch.

A Lambda usa uma execution role própria. Não colocar access keys no código, no Git ou no `.env`.

## Integração GCP

No GCP não criar recursos de armazenamento, mensageria ou processamento para o projeto.
O GCP é usado somente para ler a fonte pública do BigQuery. Cada desenvolvedor precisa ter ADC e
um projeto GCP de billing configurado conforme o README principal.

## Evidências

Guardar query/job IDs, contagem de linhas/objetos, bytes processados, duração e logs. Remover
recursos temporários após testes, quando aplicável.
