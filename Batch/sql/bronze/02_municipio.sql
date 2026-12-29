-- Tabela externa da Bronze: lê os Parquet gravados pela ingestão, sem copiar dados.
-- run_id não aparece entre as colunas porque já é a partição (pasta run_id=...).
CREATE EXTERNAL TABLE IF NOT EXISTS ${database}.municipio (
  ano bigint,
  id_municipio string,
  serie string,
  rede string,
  taxa_alfabetizacao double,
  media_portugues double,
  proporcao_aluno_nivel_0 double,
  proporcao_aluno_nivel_1 double,
  proporcao_aluno_nivel_2 double,
  proporcao_aluno_nivel_3 double,
  proporcao_aluno_nivel_4 double,
  proporcao_aluno_nivel_5 double,
  proporcao_aluno_nivel_6 double,
  proporcao_aluno_nivel_7 double,
  proporcao_aluno_nivel_8 double,
  ingested_at timestamp,
  source_system string,
  source_table string
)
PARTITIONED BY (ingestion_date string, run_id string)
STORED AS PARQUET
LOCATION 's3://${bucket}/${prefix}/bronze/oficial/municipio/'
