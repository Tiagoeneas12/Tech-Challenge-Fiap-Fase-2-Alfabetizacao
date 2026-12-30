# Estimativa de custos — preencher com medições reais

| Serviço | Unidade | Quantidade medida | Região/preço unitário | Custo mensal projetado |
|---|---|---:|---|---:|
| BigQuery (GCP) | bytes processados | 476.053.504 bytes cobrados por carga completa da Bronze (0,043% de 1 TiB) | Sob demanda: 1 TiB/mês gratuito; acima, US$ 6,25/TiB | US$ 0,00 (dentro da faixa gratuita) |
| Transferência GCP → AWS | GB transferidos | ~0,17 GB gravados no S3 por carga (Parquet) | Sem custo: a página de preços do BigQuery (seção Data extraction pricing) informa que não há cobrança de extração ou transferência ao ler resultados de consultas pela API do BigQuery, que é o que a ingestão usa (não usa a Storage Read API). Entrada de dados no S3 também é gratuita | US$ 0,00 |
| Amazon S3 | GB-mês + requisições | Bronze: 167.910.534 bytes (0,17 GB) e 218 objetos por carga | us-east-2, S3 Standard: US$ 0,023/GB-mês (conferir na calculadora); PUT: US$ 0,005/1.000 | US$ 0,004/mês com 1 carga; ~US$ 0,05/mês após 12 cargas guardadas |
| AWS Glue Data Catalog | objetos/requisições, se aplicável | 1 banco, 7 tabelas e as partições de cada carga | Primeiro 1 milhão de objetos e de requisições por mês gratuitos | US$ 0,00 |
| Amazon Athena | bytes escaneados | DDL e MSCK REPAIR: 0 bytes (medido nas 15 execuções) | us-east-2: US$ 5,00/TB escaneado; limite de 1 GiB por consulta no workgroup | US$ 0,00 para o registro; consultas analíticas a medir na Silver/Gold |
| Kinesis Data Streams | shard-hours/PUT payload units ou modo escolhido | TODO | Região AWS | TODO |
| AWS Lambda | invocações + duração | TODO | Região AWS | TODO |
| DynamoDB | requisições + armazenamento | TODO | Região AWS | TODO |
| Amazon SQS | requisições | TODO | Região AWS | TODO |
| CloudWatch | logs/métricas/alarms | TODO | Região AWS | TODO |

Não preencher valores fictícios. Registrar região, volume real, preço consultado e premissas de periodicidade. Usar AWS Pricing Calculator e Google Cloud Pricing Calculator.

## Batch — ingestão da Bronze (medido em 29/12/2026)

Premissa de periodicidade: uma carga completa por mês. A fonte (Base dos Dados) é atualizada com pouca frequência, então a carga não precisa ser diária. Mesmo com 30 cargas por mês, o BigQuery usaria cerca de 1,3% da faixa gratuita.

### BigQuery: dry run e bytes cobrados por tabela

| Tabela | Dry run (bytes) | Cobrado na carga (bytes) | Linhas |
|---|---:|---:|---:|
| alunos | 423.435.976 | 423.624.704 | 6.090.791 |
| municipio | 3.210.237 | 10.485.760 | 36.411 |
| meta_alfabetizacao_municipio | 1.151.232 | 10.485.760 | 10.704 |
| uf | 8.480 | 0 (cache) | 80 |
| meta_alfabetizacao_uf | 7.374 | 10.485.760 | 81 |
| meta_alfabetizacao_brasil | 270 | 10.485.760 | 3 |
| dicionario | 1.174 | 10.485.760 | 27 |
| **Total** | **427.814.743** | **476.053.504** | **6.138.097** |

- O BigQuery cobra no mínimo 10 MB por tabela consultada, por isso as tabelas pequenas são cobradas acima do que leem.
- A tabela `uf` saiu sem cobrança porque a mesma consulta tinha rodado minutos antes e o BigQuery reaproveitou o resultado em cache.
- A tabela `alunos` responde por 89% dos bytes cobrados. É nela que uma otimização teria efeito.
- Evidência: `docs/evidencias/carga_bronze_2026-12-29.txt` (IDs dos jobs, linhas e bytes de cada tabela).

### S3: tamanho da Bronze por tabela

Medido com `python -m Batch.finops.measure_aws_usage`, após três cargas da `uf` e uma das demais tabelas.

| Tabela | Bytes no S3 | Objetos |
|---|---:|---:|
| alunos | 166.793.017 | 209 |
| municipio | 847.850 | 2 |
| meta_alfabetizacao_municipio | 218.120 | 1 |
| uf | 34.983 | 3 |
| meta_alfabetizacao_uf | 8.014 | 1 |
| meta_alfabetizacao_brasil | 5.305 | 1 |
| dicionario | 3.245 | 1 |
| **Total** | **167.910.534** | **218** |

A tabela `alunos` lê 423 MB no BigQuery e ocupa 167 MB em Parquet com compressão Snappy, cerca de 2,5 vezes menos.

### Tempo de execução

Carga completa das 7 tabelas: cerca de 19 minutos (22:48 a 23:08 UTC), quase todo na tabela `alunos`. As demais tabelas levam segundos cada.

### Práticas de controle de custo aplicadas

1. Dry run antes de cada consulta: a estimativa é registrada e, se passar de `BATCH_MAX_BYTES_BILLED` (padrão de 1 GB), a carga é interrompida sem executar.
2. `maximum_bytes_billed` no próprio job do BigQuery, como segunda trava.
3. Colunas listadas pelo nome em vez de `SELECT *`, para uma coluna nova na fonte não entrar sem revisão.
4. Parquet com compressão Snappy: menos espaço no S3 e menos bytes lidos pelo Athena.
5. Tabelas registradas por DDL no Athena em vez de Glue Crawler: DDL não é cobrado e o schema já é conhecido.
6. Partições por `ingestion_date` e `run_id`: as consultas podem filtrar uma carga sem ler as demais.
7. Workgroup do Athena com limite de 1 GiB escaneado por consulta.
8. Orçamento mensal de US$ 15 com alertas na conta AWS do grupo.
