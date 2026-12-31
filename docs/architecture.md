# Arquitetura — AWS principal e GCP como origem

## Decisão de nuvem

- **GCP:** somente leitura da fonte pública Base dos Dados, disponível no BigQuery.
- **AWS:** plataforma principal de armazenamento, processamento, eventos, consulta e monitoramento.

## Batch

`Base dos Dados (BigQuery/GCP)` → `Python Extractor` → `Amazon S3 Bronze` → `Glue Data Catalog` → `Athena SQL / Python` → `Amazon S3 Silver` → `Amazon S3 Gold`.

A extração consulta as tabelas oficiais com SQL revisado, mede bytes estimados e exporta páginas em Parquet para o S3. O histórico é preservado por data de ingestão e `run_id`. A equipe registra as tabelas no Glue Data Catalog para serem consultadas no Athena.

## Streaming

`Python Producer` → `Amazon SQS (fila principal)` → `AWS Lambda Consumer` → `DynamoDB (idempotência)` + `SQS DLQ (eventos rejeitados)` + `S3 Bronze/Silver Streaming`.

O consumidor valida eventos, remove duplicidades por `event_id`, registra timestamps e grava `origem = 'simulado'`. Os eventos simulados devem permanecer identificáveis em toda consulta analítica.

## Operação inicial

A primeira versão é executada por comandos Python e SQL a partir da raiz do repositório. O Streaming é acionado pelo gatilho da fila SQS na Lambda depois de configurado. A automação/orquestração poderá ser adicionada futuramente, mas não faz parte da estrutura atual.

## Diagrama

```text
GCP — Base dos Dados
   BigQuery público (somente leitura)
              |
              v
     Python Batch Extractor
              |
              v
AWS — S3 / BRONZE (oficial)
              |
              v
      Glue Data Catalog
              |
              v
        Athena + Python SQL
              |
              v
       S3 / SILVER → S3 / GOLD
                              |
                              v
                       Athena / Fase 3

Python Producer → SQS → Lambda Consumer
                              |       |
                              |       +--> SQS DLQ (eventos inválidos)
                              +----------> DynamoDB (event_id)
                              |
                              v
                      S3 / BRONZE STREAMING
                              |
                              v
                      S3 / SILVER STREAMING
                      (origem = simulado)

CloudWatch → logs, métricas e alarmes
S3 ops/ → histórico persistente das execuções
```
