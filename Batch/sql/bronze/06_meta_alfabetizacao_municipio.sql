-- Tabela externa da Bronze: lê os Parquet gravados pela ingestão, sem copiar dados.
-- run_id não aparece entre as colunas porque já é a partição (pasta run_id=...).
CREATE EXTERNAL TABLE IF NOT EXISTS ${database}.meta_alfabetizacao_municipio (
  ano bigint,
  id_municipio string,
  rede string,
  taxa_alfabetizacao double,
  meta_alfabetizacao_2024 double,
  meta_alfabetizacao_2025 double,
  meta_alfabetizacao_2026 double,
  meta_alfabetizacao_2027 double,
  meta_alfabetizacao_2028 double,
  meta_alfabetizacao_2029 double,
  meta_alfabetizacao_2030 double,
  nivel_alfabetizacao bigint,
  percentual_participacao double,
  ingested_at timestamp,
  source_system string,
  source_table string
)
PARTITIONED BY (ingestion_date string, run_id string)
STORED AS PARQUET
LOCATION 's3://${bucket}/${prefix}/bronze/oficial/meta_alfabetizacao_municipio/'
