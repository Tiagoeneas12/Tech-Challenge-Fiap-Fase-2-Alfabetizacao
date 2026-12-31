-- Executar no Athena (workgroup alfabetizacao-grupo41) após substituir SEU_BUCKET e SEU_PREFIX.
-- Todos os campos expostos em português e snake_case (mapeados das chaves JSON da Silver).
CREATE EXTERNAL TABLE IF NOT EXISTS alfabetizacao_streaming.eventos (
    id_evento string,
    tipo_evento string,
    id_municipio string,
    ano int,
    valor_indicador double,
    produzido_em string,
    ingerido_em string,
    origem string,
    latencia_ms bigint,
    serie string,
    rede string
)
ROW FORMAT SERDE 'org.openx.data.jsonserde.JsonSerDe'
WITH SERDEPROPERTIES (
    'mapping.id_evento' = 'event_id',
    'mapping.tipo_evento' = 'event_type',
    'mapping.id_municipio' = 'municipio_id'
)
LOCATION 's3://SEU_BUCKET/SEU_PREFIX/silver/streaming/';
