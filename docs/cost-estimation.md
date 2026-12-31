# Estimativa de custos — medições reais e projeção (`us-east-2`)

| Serviço | Unidade | Quantidade medida | Região/preço unitário | Custo mensal projetado |
|---|---|---:|---|---:|
| BigQuery (GCP) | bytes processados | Metadados: `0 B` faturados; volume total da fonte: `258,97 MiB` (`3.902.954` linhas; `alunos` = `256,10 MiB`). Extração real: TODO | US / projeto de billing GCP (consultar GCP Pricing Calculator) | TODO |
| Transferência GCP → AWS | GB transferidos | TODO (base de referência: ~`0,25 GiB` brutos antes da compressão Parquet) | GCP US → AWS `us-east-2` | TODO |
| Amazon S3 | GB-mês + requisições | 1º teste Streaming: `3` objetos (`1.290 B` totais: Bronze `291 B`, Silver `328 B`, Ops `671 B`), `3` `PutObject`. Batch: TODO | `us-east-2` (Ohio) — S3 Standard | TODO |
| AWS Glue Data Catalog | objetos/requisições | `1` database criado (`alfabetizacao_bronze`); tabelas e demais databases: TODO | `us-east-2` (Ohio) | TODO |
| Amazon Athena | bytes escaneados | Workgroup `alfabetizacao-grupo41` com teto de `1 GB/consulta` e alarme de `5 GB/dia`. Consultas reais: TODO | `us-east-2` (Ohio) | TODO |
| AWS Lambda | invocações + GB-segundos | 1º teste Streaming (`256 MB`): `1` invocação, `Billed Duration 2723 ms` (`2456,53 ms` exec + `265,49 ms` cold start, pico `104 MB` RAM) | `us-east-2` (Ohio) — `x86_64` | TODO |
| Amazon DynamoDB | requisições (On-demand) + armazenamento | 1º teste Streaming (`alfabetizacao-processed-events`, On-demand, TTL 30d): `1` item (`PutItem` + `UpdateItem`) | `us-east-2` (Ohio) — On-demand | TODO |
| Amazon SQS | envios, leituras (inclusive vazias), exclusões e retentativas | 1º teste Streaming (`alfabetizacao-eventos`, long polling `20 s`): `1` envio, `1` recebimento, `1` exclusão, `0` DLQ. Polling vazio: medir em janela real | `us-east-2` (Ohio) — Standard | TODO |
| Amazon CloudWatch + SNS | logs, métricas, alarmes e notificações | `1` Log Stream Lambda (`~1 KB`), `1` alarme Athena (`5 GB/dia`), `1` tópico SNS (`alertas-athena-grupo41`) | `us-east-2` (Ohio) | TODO |

## Controles FinOps adotados
- **SQS Standard + DLQ** atende ao volume simulado e ao Consumer único. Contabilizar inclusive leituras vazias e reentregas. A equipe informou plano pago com créditos. Confirmar o orçamento mensal de US$ 15 e os dois alertas antes de tratá-los como ativos.
- **DynamoDB em modo On-demand** com TTL automático (`expires_at`, 30 dias) para evitar custo fixo provisionado e crescimento indefinido.
- **Gatilho SQS da Lambda** mantido em `Disabled` fora das sessões de teste/demonstração para evitar requisições de *polling* ocioso.
- **Athena** limitado a `1 GB` por consulta no workgroup `alfabetizacao-grupo41` + alarme CloudWatch/SNS de `5 GB/dia`.

Não preencher valores fictícios. Completar as colunas de preço unitário e projeção mensal usando **AWS Pricing Calculator** (`us-east-2`) e **Google Cloud Pricing Calculator** após medir a extração Batch completa e o volume de teste do Streaming.
