-- Ajustar o LOCATION para o prefixo real do bucket e executar no Athena.
-- Os objetos são JSON Lines no S3. Configure Glue Catalog com o mesmo schema.
CREATE EXTERNAL TABLE IF NOT EXISTS alfabetizacao_streaming.eventos (
    event_id string,
    event_type string,
    municipio_id string,
    ano int,
    valor_indicador double,
    produzido_em string,
    ingerido_em string,
    origem string,
    latencia_ms bigint
)
PARTITIONED BY (
    year string,
    month string,
    day string
)
ROW FORMAT SERDE 'org.openx.data.jsonserde.JsonSerDe'
LOCATION 's3://SEU_BUCKET/SEU_PREFIX/silver/streaming/'
TBLPROPERTIES ('projection.enabled'='false');
