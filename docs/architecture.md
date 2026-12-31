# Arquitetura — AWS principal (`us-east-2`) e GCP como origem

## Decisão de nuvem

- **GCP:** somente leitura da fonte pública Base dos Dados, disponível no BigQuery (`basedosdados.br_inep_avaliacao_alfabetizacao`).
- **AWS (`us-east-2` — Ohio):** plataforma principal de armazenamento, processamento, mensageria, consulta e monitoramento (conta gerenciada no modelo **AWS Projects**, sem Amazon Kinesis nem IAM Identity Center tradicional).

## Batch

`Base dos Dados (BigQuery/GCP)` → `Python Extractor` → `Amazon S3 Bronze` → `Glue Data Catalog` → `Athena SQL / Python` → `Amazon S3 Silver` → `Amazon S3 Gold`.

O extrator prevê páginas em Parquet por data e `run_id`. As sete consultas ainda contêm `TODO`, que bloqueia a execução. Revisar o SQL, medir bytes e validar a extração antes de registrar tabelas no Glue e executar as transformações no Athena.

## Streaming

`Python Producer` → `Amazon SQS Standard (alfabetizacao-eventos)` → `AWS Lambda Consumer (alfabetizacao-streaming-consumer)` → `DynamoDB (alfabetizacao-processed-events)` + `SQS DLQ (alfabetizacao-dlq)` + `S3 Bronze/Silver/Ops Streaming`.

- **Fila de entrada (`alfabetizacao-eventos`):** SQS Standard (`at-least-once`), visibility timeout `180 s` (6× o timeout da Lambda), retenção de `4 dias`, long polling `20 s`, `SSE-SQS` e redrive para `alfabetizacao-dlq` após `5` recebimentos.
- **Dead-letter queue (`alfabetizacao-dlq`):** SQS Standard, retenção de `14 dias`, long polling `20 s`, recebe tanto eventos rejeitados por validação/conflito quanto falhas técnicas após esgotar tentativas.
- **Consumer (`alfabetizacao-streaming-consumer`):** AWS Lambda Python 3.12 (`x86_64`, `256 MB`, timeout `30 s`), executando com a role de privilégio mínimo `alfabetizacao-streaming-consumer-role` e gatilho SQS com lote `5`, janela `0` e **`ReportBatchItemFailures`** habilitado (gatilho ativado apenas durante janelas de teste/demonstração para controle de custos).
- **Idempotência (`alfabetizacao-processed-events`):** DynamoDB em modo *On-demand*, chave `event_id` (String) e TTL automático de 30 dias em `expires_at`.
- **Persistência no S3 (sob `AWS_S3_PREFIX=tech-challenge-alfabetizacao`):**
  - `bronze/streaming/year=YYYY/month=MM/day=DD/{uuid}.json` — payload bruto append-only por tentativa (inclusive inválidos e duplicados).
  - `silver/streaming/year=YYYY/month=MM/day=DD/{event_id}.json` — evento validado, deduplicado e normalizado com `origem = 'simulado'`, `ingerido_em` e `latencia_ms`.
  - `ops/pipeline_runs/year=YYYY/month=MM/day=DD/*.json` — histórico append-only de métricas operacionais.

A [visão Gold simulada](../Streaming/sql/create_gold_view.sql) depende do registro da Silver como tabela externa `alfabetizacao_streaming.eventos`. A Lambda não executa SQL.

## Situação documentada em 30/12/2026 (us-east-2)

- A equipe informou S3, workgroup `alfabetizacao-grupo41`, alarme de consumo do Athena, database `alfabetizacao_bronze`, SQS, DynamoDB, role e Lambda provisionados. As [evidências de execução](evidencias/README.md) cobrem o streaming até a Silver, com métricas e rejeição na DLQ.
- **Pendente:** databases Glue `alfabetizacao_silver`, `alfabetizacao_gold` e `alfabetizacao_streaming`, regra de ciclo de vida S3 em `athena-resultados/` (45 dias), alarmes CloudWatch específicos de DLQ/`consumer_failed` e execução integrada do Batch.

## Operação inicial

A primeira versão é executada por comandos Python e SQL a partir da raiz do repositório. O Streaming é acionado pelo mapeamento SQS Standard → Lambda. Ferramentas de orquestração (Airflow/dbt) ficam fora desta primeira versão.

## Diagrama

O bloco Batch mostra o fluxo previsto. O bloco de streaming tem registros de execução até a Silver e Ops. A publicação analítica no Athena e os alertas do Consumer aguardam comprovação.

```text
GCP — Base dos Dados
   BigQuery público (somente leitura)
              |
              v
     Python Batch Extractor
              |
              v
AWS (us-east-2) — S3 / BRONZE (oficial)
              |
              v
      Glue Data Catalog
              |
              v
  Athena (workgroup alfabetizacao-grupo41, teto 1 GB/query)
              |
              v
       S3 / SILVER → S3 / GOLD
                              |
                              v
                       Athena / Fase 3

Python Producer → SQS Standard (alfabetizacao-eventos, 180s vis., 4d ret.)
                              |
                              v (Trigger Lambda, batch=5, ReportBatchItemFailures)
                Lambda Consumer (alfabetizacao-streaming-consumer)
                      |       |       |
                      |       |       +--> SQS DLQ (alfabetizacao-dlq, 14d ret.)
                      |       +----------> DynamoDB (alfabetizacao-processed-events, TTL expires_at)
                      |
                      +--> S3 / tech-challenge-alfabetizacao/bronze/streaming/ (append-only)
                      |
                      +--> S3 / tech-challenge-alfabetizacao/silver/streaming/ (origem = simulado)
                      |
                      +--> S3 / tech-challenge-alfabetizacao/ops/pipeline_runs/ (métricas)

Silver streaming → Athena eventos → indicadores_simulados (SQL a validar)
CloudWatch Logs da Lambda → alarmes de streaming e SNS (pendentes)
Alarme de consumo do Athena → alertas-athena-grupo41
```
