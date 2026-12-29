-- Tabela externa da Bronze: lê os Parquet gravados pela ingestão, sem copiar dados.
-- run_id não aparece entre as colunas porque já é a partição (pasta run_id=...).
CREATE EXTERNAL TABLE IF NOT EXISTS ${database}.alunos (
  ano bigint,
  id_municipio string,
  id_escola string,
  id_aluno string,
  caderno string,
  serie string,
  rede string,
  presenca string,
  preenchimento_caderno string,
  alfabetizado string,
  proficiencia double,
  peso_aluno double,
  ingested_at timestamp,
  source_system string,
  source_table string
)
PARTITIONED BY (ingestion_date string, run_id string)
STORED AS PARQUET
LOCATION 's3://${bucket}/${prefix}/bronze/oficial/alunos/'
