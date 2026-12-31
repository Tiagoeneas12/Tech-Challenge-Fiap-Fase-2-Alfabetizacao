-- Executar no Athena (workgroup alfabetizacao-grupo41) após substituir SEU_BUCKET e SEU_PREFIX.
-- Tabela de observabilidade persistida em ops/pipeline_runs/ com colunas 100% em português e snake_case.
CREATE EXTERNAL TABLE IF NOT EXISTS alfabetizacao_streaming.execucoes_pipeline (
    id_execucao string,
    etapa string,
    id_mensagem string,
    id_evento string,
    status string,
    linhas_entrada bigint,
    linhas_saida bigint,
    duracao_ms double,
    latencia_ms bigint,
    desajuste_relogio boolean,
    motivo_rejeicao string,
    erro string,
    chave_bronze_s3 string,
    chave_silver_s3 string,
    ingerido_em string,
    registrado_em string
)
ROW FORMAT SERDE 'org.openx.data.jsonserde.JsonSerDe'
WITH SERDEPROPERTIES (
    'mapping.id_execucao' = 'run_id',
    'mapping.etapa' = 'step',
    'mapping.id_mensagem' = 'message_id',
    'mapping.id_evento' = 'event_id',
    'mapping.linhas_entrada' = 'rows_in',
    'mapping.linhas_saida' = 'rows_out',
    'mapping.duracao_ms' = 'duration_ms',
    'mapping.desajuste_relogio' = 'clock_skew',
    'mapping.motivo_rejeicao' = 'reason',
    'mapping.erro' = 'error',
    'mapping.chave_bronze_s3' = 'raw_s3_key',
    'mapping.chave_silver_s3' = 'silver_s3_key',
    'mapping.registrado_em' = 'recorded_at'
)
LOCATION 's3://SEU_BUCKET/SEU_PREFIX/ops/pipeline_runs/';
