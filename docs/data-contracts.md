# Contratos e convenções de dados

## Batch — origem oficial

Metadados técnicos recomendados em cada saída:
- `run_id` (na Bronze, fica no caminho `run_id=<id>/` e o Athena lê como partição; não é gravado dentro do Parquet)
- `ingested_at`
- `source_system` (por exemplo, `basedosdados_bigquery`)
- `source_table`

A Bronze preserva o conteúdo recebido sem transformação semântica relevante. Transformações e padronizações pertencem à Silver.

## Streaming — evento simulado

Contrato mínimo:
```json
{
  "event_id": "uuid",
  "event_type": "indicador_atualizado",
  "municipio_id": "string",
  "ano": 2026,
  "valor_indicador": 75.4,
  "produzido_em": "timestamp ISO-8601 UTC",
  "origem": "simulado"
}
```

Após o processamento, acrescentar `ingerido_em` e `latencia_ms`.

Regras:
- `event_id` é obrigatório e identifica unicamente o evento.
- `origem` deve ser `simulado` no fluxo de eventos sintéticos.
- `valor_indicador` deve seguir a faixa e unidade definidas pelo schema do projeto.
- Eventos rejeitados vão para SQS.
- Eventos repetidos não devem produzir gravações Silver duplicadas.
- Dado simulado precisa continuar distinguível de dado oficial.

## Convenções

- Horários em UTC e ISO-8601.
- Nomes de tabelas/colunas em snake_case.
- `run_id` identifica uma execução; `event_id` identifica um evento.
- Não transformar nulos em zero sem justificativa de negócio.
