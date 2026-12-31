-- Tabela externa da Bronze: lê os Parquet gravados pela ingestão, sem copiar dados.
-- run_id não aparece entre as colunas porque já é a partição (pasta run_id=...).
CREATE EXTERNAL TABLE IF NOT EXISTS ${database}.dicionario (
  id_tabela string,
  nome_coluna string,
  chave string,
  cobertura_temporal string,
  valor string,
  ingested_at timestamp,
  source_system string,
  source_table string
)
PARTITIONED BY (ingestion_date string, run_id string)
STORED AS PARQUET
LOCATION 's3://${bucket}/${prefix}/bronze/oficial/dicionario/'
