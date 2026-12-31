# Evidências de execução

Guardar evidências da implementação real:
- IDs de job/consulta e `RequestId` da Lambda;
- contagem de linhas e objetos no S3 e DynamoDB;
- bytes processados/escaneados (BigQuery e Athena);
- duração por etapa e latência real (`latencia_ms`);
- logs de falhas e notificações (CloudWatch + SNS);
- prova de que uma regra bloqueante impede a publicação;
- prova de evento válido, duplicado e inválido tratados corretamente.

Não colocar credenciais, tokens, dados sensíveis ou grandes arquivos de dados nesta pasta.

---

## Alcance dos três testes AWS

Os títulos usam a data de Brasília. As chaves S3 e os logs usam UTC. Em conjunto, os testes registram quatro tentativas na Bronze e em Ops, dois eventos únicos na Silver e uma rejeição na DLQ. A latência mede até o início do consumo. A [validação da Gold e das notificações](../validacao-streaming.md) continua pendente.

## Evidência 01 — Execução real do Producer até a Silver (29/12/2026)

Teste real controlado em **`us-east-2` (Ohio)**: Producer Python (Tiago) → SQS Standard (`alfabetizacao-eventos`) → Lambda Consumer (`alfabetizacao-streaming-consumer`, Thelson) → S3 (`Bronze`, `Silver`, `Ops`) + DynamoDB (`alfabetizacao-processed-events`) + CloudWatch Logs.

- **Identificadores:**
  - `event_id`: `a541be6a-3e04-47de-aa9c-9e6a58b12374`
  - `message_id` (SQS): `57e7505f-403f-4a77-8190-6ed0122d3e41`
  - `run_id` (Lambda Request ID): `e3a5d875-db74-5d02-b566-bbdb8f8dbec8`
- **Resultado no CloudWatch Logs (`/aws/lambda/alfabetizacao-streaming-consumer`):**
  - Log stream: `2026/12/30/[$LATEST]cb5002e9a1fe446699790c6e6cab9143`
  - Status: `processed` (`rows_in = 1`, `rows_out = 1`, `clock_skew = false`, `0` erros)
  - Latência real medida (`latencia_ms`): **`3868 ms`**
  - Lambda REPORT: `Duration: 2456.53 ms | Billed Duration: 2723 ms | Memory Size: 256 MB | Max Memory Used: 104 MB | Init Duration: 265.49 ms`
- **Objetos gravados no S3 (`tech-challenge-alfabetizacao-grupo41-2026`):**
  - Bronze (`291 B`): `tech-challenge-alfabetizacao/bronze/streaming/year=2026/month=12/day=30/6d370c12-442c-499e-bc25-fdbf0d908fdb.json`
  - Silver (`328 B`): `tech-challenge-alfabetizacao/silver/streaming/year=2026/month=12/day=30/a541be6a-3e04-47de-aa9c-9e6a58b12374.json`
  - Ops (`671 B`): `tech-challenge-alfabetizacao/ops/pipeline_runs/year=2026/month=12/day=30/e3a5d875-db74-5d02-b566-bbdb8f8dbec8-streaming_consumer-003938601247-6c0beba4d8214dc0adca9e8b689b5003.json`
- **DynamoDB (`alfabetizacao-processed-events`):**
  - `event_id = a541be6a-3e04-47de-aa9c-9e6a58b12374`, `state = done`, `expires_at = 1801183178` (TTL 30 dias), `digest = b7bfffef210a1661c684d875a5b4b1b8829a473d9fae9e6d0f406d3bd2800239`.
- **SQS:** `0` mensagens pendentes na `alfabetizacao-eventos` e `0` na `alfabetizacao-dlq`.

---

## Evidência 02 — Teste real de duplicidade sob execução concorrente (29/12/2026)

Duas mensagens SQS com o **mesmo `event_id`** (`05a60462-9828-421e-8184-39ea8288651b`) foram consumidas quase simultaneamente (~`25 ms` de diferença) por duas instâncias concorrentes da Lambda `alfabetizacao-streaming-consumer`. O controle de idempotência no DynamoDB impediu duplicação na Silver:

- **Instância 1 (processada):**
  - `message_id`: `0a692f2c-694c-45d3-bb98-b3d0198a7f57` | `run_id`: `93c65a57-128b-5e5a-8072-39f94a8d0ab4`
  - `status`: **`processed`** (`rows_in = 1`, `rows_out = 1`, `latencia_ms = 3007`, `duration_ms = 2397.05`)
  - Bronze: `tech-challenge-alfabetizacao/bronze/streaming/year=2026/month=12/day=30/aabe02cd-9a70-4781-bb4c-009a8b5fba06.json`
  - Silver: `tech-challenge-alfabetizacao/silver/streaming/year=2026/month=12/day=30/05a60462-9828-421e-8184-39ea8288651b.json`
- **Instância 2 (duplicada — 25 ms depois):**
  - `message_id`: `2a1d152f-78cd-4724-9946-f6b2157661ab` | `run_id`: `01dd85c9-5de2-52d7-a4e2-e66705e45741`
  - `status`: **`duplicate`** (`rows_in = 1`, `rows_out = 0`, `latencia_ms = 3032`, `duration_ms = 2392.56`)
  - Bronze (append-only preservado): `tech-challenge-alfabetizacao/bronze/streaming/year=2026/month=12/day=30/ecda8c0e-5b0b-454e-b26a-6de25458fa20.json`
  - Silver com um único objeto final para o `event_id`. Tentativas concorrentes podem escrever na mesma chave antes da conclusão.
- **DynamoDB (`alfabetizacao-processed-events`):** `1` item para `05a60462-9828-421e-8184-39ea8288651b` (`state = done`, `expires_at = 1801183955`).
- **Contagem acumulada no S3 após Evidências 01 e 02:** `3` arquivos na Bronze, `2` arquivos na Silver (1 por `event_id` único), `3` registros em `ops/pipeline_runs/`.

---

## Evidência 03 — Teste real de evento inválido e roteamento para DLQ (29/12/2026)

Um evento com contrato inválido (formato aninhado com `payload` sem o campo `indicador`, `event_id = f8d5c99b-a615-48aa-ab47-d95b567ed823`) foi enviado à fila `alfabetizacao-eventos`. A Lambda preservou o corpo bruto na Bronze, bloqueou a gravação na Silver e encaminhou o registro com motivo explícito para a `alfabetizacao-dlq`:

- **Identificadores:**
  - `message_id` (entrada SQS): `3445499d-94c2-4b7c-86c4-6d42486f8826`
  - `message_id` (DLQ): `12326612-529d-4cd5-828d-e14a3b923057`
  - `run_id` (Lambda Request ID): `b0149551-16c0-5e78-86a9-f6ff4c5a05a8`
- **Resultado no CloudWatch Logs (`2026/12/30/[$LATEST]c3c181475215488d9b6906f5c46eb4e3`):**
  - `status`: **`rejected`** | `reason`: **`Indicador desconhecido.`** | `rows_in = 1`, `rows_out = 0`, `duration_ms = 2281.41`
  - Lambda REPORT: `Duration: 2323.25 ms | Billed Duration: 2718 ms | Memory Size: 256 MB | Max Memory Used: 101 MB | Init Duration: 394.43 ms`
- **S3 após Evidência 03:**
  - Bronze (`4` arquivos): `tech-challenge-alfabetizacao/bronze/streaming/year=2026/month=12/day=30/3dcd74a0-759e-45ce-86ec-7958809f2dd6.json` (`258 B`)
  - Silver: permanece com exatamente **`2` arquivos** (evento inválido bloqueado antes da Silver)
  - Ops (`4` arquivos): `tech-challenge-alfabetizacao/ops/pipeline_runs/year=2026/month=12/day=30/b0149551-16c0-5e78-86a9-f6ff4c5a05a8-streaming_consumer-010328189220-e06688693be34aeca02b977d07c263a0.json` (`479 B`)
- **SQS `alfabetizacao-dlq`:** `1` mensagem contendo `rejection_reason`, `raw_s3_key` e o `event` original para auditoria.

---

## Evidência 04 — Bateria integrada sob concorrência + Observabilidade CloudWatch/SNS (30/12/2026)

Bateria de **9 eventos** enviada pelo Producer (Tiago) às `13:23 BRT` (`16:23 UTC`) e processada por **5 instâncias concorrentes** da Lambda `alfabetizacao-streaming-consumer` com **0 erros** (`0` `consumer_failed`):

- **Distribuição dos 9 eventos:**
  - `5` **`processed`** (gravados na Bronze, na Silver e marcados como `state = done` no DynamoDB).
  - `2` **`duplicate`** (`event_id`s `6001d480-08bd-4046-964a-d7304000d0b0` e `d83ff0e2-fc97-4fcf-a31a-e89de41e31ae` — preservados na Bronze e bloqueados antes da Silver).
  - `2` **`rejected`** (preservados na Bronze, bloqueados antes da Silver e confirmados na `alfabetizacao-dlq`):
    - `34c21c40-5719-4251-b163-6da6aa7c0135` → `"Indicador desconhecido."` (DLQ ID `db50551e-ebfc-4528-a7f6-43b3cf38f40a`)
    - `66dabf2e-8e8a-4a4e-8569-976df0ff6aa2` → `"Código de município deve conter sete dígitos."` (DLQ ID `ab67291d-c75c-4189-a878-5c11b9121035`)
- **Reconciliação total acumulada em `us-east-2` (29/12 + 30/12):**
  - S3 Bronze (`bronze/streaming/`): **`13`** objetos (`4 + 9`).
  - S3 Silver (`silver/streaming/`): **`7`** objetos (`2 + 5`, 100% válidos e únicos).
  - DynamoDB (`alfabetizacao-processed-events`): **`7`** itens, 100% com `state = done` (`0` em `pending`).
  - SQS `alfabetizacao-dlq`: **`3`** mensagens (`1 + 2`); `alfabetizacao-eventos`: **`0`** mensagens.
  - S3 Ops (`ops/pipeline_runs/`): **`14`** objetos (`13` `streaming_consumer` + `1` `streaming_producer`).
- **Observabilidade configurada em 30/12/2026:**
  - Retenção do Log Group `/aws/lambda/alfabetizacao-streaming-consumer` ajustada para `14 dias`.
  - Metric Filter `alfabetizacao-consumer-failed-filter` (`"consumer_failed"` → `Alfabetizacao/Streaming:ConsumerFailedCount`).
  - Alarmes CloudWatch conectados ao SNS `alertas-athena-grupo41` (assinatura `Confirmed`): `alfabetizacao-sqs-dlq-mensagens` (`ApproximateNumberOfMessagesVisible > 0` em 5 min) e `alfabetizacao-lambda-consumer-failed` (`ConsumerFailedCount > 0` em 5 min, estado `OK`).

---

## Evidência 05 — AWS Glue Data Catalog e Amazon Athena (Silver → Gold simulada, 31/12/2026)

Criação dos databases restantes no AWS Glue (`us-east-2`, sem Glue Crawler) e validação SQL completa no Amazon Athena (workgroup `alfabetizacao-grupo41`, colunas 100% em português e `snake_case`, preservando a Bronze intacta):

- **Databases Glue ativos em `us-east-2`:** `alfabetizacao_bronze`, `alfabetizacao_silver`, `alfabetizacao_gold`, `alfabetizacao_streaming`.
- **Queries executadas no Athena (`alfabetizacao-grupo41`, Athena v3):**
  1. `CREATE EXTERNAL TABLE alfabetizacao_streaming.eventos` (lendo `silver/streaming/` com `JsonSerDe` + `SERDEPROPERTIES`):
     - Query ID: `ab2ecb97-7390-4310-9d9b-03d973527125` (`292 ms`, `0 B` faturados)
  2. `CREATE OR REPLACE VIEW alfabetizacao_gold.indicadores_simulados`:
     - Query ID: `5f49acd3-a997-4f63-9b27-03d158b97dbd` (`347 ms`, `0 B` faturados)
  3. `SELECT id_municipio, ano, serie, rede, taxa_alfabetizacao, id_evento, origem, latencia_ms FROM alfabetizacao_gold.indicadores_simulados ORDER BY from_iso8601_timestamp(ingerido_em) DESC LIMIT 10;`:
     - Query ID: `8984f66b-995d-4d46-897d-07c8af88c2a6` | **Dados verificados:** `2,25 KB` (leitura dos 7 JSONs da Silver) | **Tempo de execução:** `554 ms`
     - **Resultado retornado (1 linha mais recente por recorte):** `id_municipio = 3550308`, `ano = 2025`, `serie = 2`, `rede = 3`, `taxa_alfabetizacao = 9.37`, `id_evento = d83ff0e2-fc97-4fcf-a31a-e89de41e31ae`, `origem = simulado`, `latencia_ms = 7257`.

---

## Evidência 06 — Disparo real de alarme CloudWatch e notificação SNS (30/12/2026)

Comprovação ponta a ponta do fluxo de observabilidade **SQS DLQ → Amazon CloudWatch Alarm → Amazon SNS → E-mail** em **`us-east-2` (Ohio)**, disparado a partir das `3` mensagens rejeitadas acumuladas nas Evidências 03 e 04:

- **Alarme:** `alfabetizacao-sqs-dlq-mensagens` (`arn:aws:cloudwatch:us-east-2:933479670577:alarm:alfabetizacao-sqs-dlq-mensagens`)
- **Métrica monitorada:** `AWS/SQS` → `ApproximateNumberOfMessagesVisible` (`QueueName = alfabetizacao-dlq`, `Statistic = Maximum`, `Period = 300 s`, `TreatMissingData = notBreaching`)
- **Condição (`Threshold`):** `> 0.0` em `1` de `1` período de `5 min`
- **Transição de estado:** `INSUFFICIENT_DATA -> ALARM`
- **Motivo registrado pela AWS:** `Threshold Crossed: 1 out of the last 1 datapoints [3.0 (30/12/26 17:50:00)] was greater than the threshold (0.0)`
- **Timestamp da detecção / disparo:** `2026-12-30 17:56:51 UTC` (`14:56 BRT`)
- **Ação executada:** publicação no tópico SNS `alertas-athena-grupo41` (`arn:aws:sns:us-east-2:933479670577:alertas-athena-grupo41`) com entrega confirmada na caixa de entrada do destinatário inscrito (remetente `Alerta Athena Alfabetizacao <no-reply@sns.amazonaws.com>`).

  4. `CREATE EXTERNAL TABLE alfabetizacao_streaming.execucoes_pipeline` (observabilidade persistida em `ops/pipeline_runs/`):
     - Query ID: `9a692f55-7d45-4aef-8d9e-bc9592bd32bf` (`304 ms`, `0 B` faturados)
  5. `SELECT etapa, status, COUNT(*), AVG(latencia_ms), AVG(duracao_ms) FROM alfabetizacao_streaming.execucoes_pipeline GROUP BY etapa, status`:
     - Query ID: `159a8358-fbdc-484f-af06-f4860bb6c3ca` | **Dados verificados:** `8,82 KB` | **Tempo de execução:** `465 ms`
     - **Total de 16 execuções consolidadas (Batch + Streaming):** `bronze_ingest_uf` (`2` `success`), `streaming_producer` (`1` `success`, duração média `4755,0 ms`), `streaming_consumer` (`7` `processed` com latência média `4749,6 ms`; `3` `duplicate` com latência média `5032,0 ms`; `3` `rejected` / DLQ com duração média `1234,6 ms`).


