# Bronze — Felipe

Os objetos oficiais serão gravados no S3 em:

`s3://<bucket>/<prefix>/bronze/oficial/<tabela>/ingestion_date=AAAA-MM-DD/run_id=<id>/`

- Manter os dados recebidos sem transformação analítica.
- Usar Parquet com compressão.
- Nunca sobrescrever todo o prefixo histórico.
- Registrar consulta/job do BigQuery, contagem de linhas e data/hora de ingestão.
- Configurar Glue Crawler ou DDL para registrar as tabelas no Glue Data Catalog.
