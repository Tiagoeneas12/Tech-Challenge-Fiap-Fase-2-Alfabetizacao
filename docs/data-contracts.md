# Contratos e convenções de dados

## Batch — origem oficial

Metadados técnicos recomendados em cada saída:
- `run_id`
- `ingested_at`
- `source_system` (por exemplo, `basedosdados_bigquery`)
- `source_table`

A Bronze preserva o conteúdo recebido sem transformação semântica relevante em caminhos imutáveis por execução. Transformações e padronizações pertencem à Silver.

## Streaming — evento simulado

Formato aninhado 1.0 aceito pelo Consumer e exercitado no simulador local.
```json
{
  "event_id": "evt-001",
  "event_type": "INDICADOR_ATUALIZADO",
  "schema_version": "1.0",
  "produced_at": "2026-12-28T18:30:00Z",
  "origem": "simulado",
  "payload": {
    "id_municipio": "3550308",
    "ano": 2025,
    "serie": "2",
    "rede": "3",
    "indicador": "taxa_alfabetizacao",
    "valor": 72.5
  }
}
```

Contrato plano (compatibilidade com o gerador atual do Producer):
```json
{
  "event_id": "uuid",
  "event_type": "indicador_atualizado",
  "municipio_id": "3550308",
  "ano": 2026,
  "valor_indicador": 75.4,
  "produzido_em": "2026-12-30T00:39:32Z",
  "origem": "simulado"
}
```

A Silver registra `ingerido_em` e `latencia_ms` da primeira tentativa reservada. Ops registra o horário de cada tentativa e, quando o evento passa pela validação, a latência e `clock_skew` para indicar diferença negativa. O horário do Producer é `produzido_em` no formato plano e `produced_at` no aninhado.

### Regras implementadas e validadas
- `event_id` exige de 1 a 128 caracteres ASCII entre letras, dígitos, hífen e sublinhado. Reenvie o mesmo conteúdo e horário para repetir uma entrega. Uma nova medição precisa de um novo ID.
- `origem` deve ser `simulado` no fluxo de eventos sintéticos.
- Município é texto com sete dígitos. O validador aceita ano de 2020 a 2100 e taxa de 0 a 100, inclusive em texto numérico. Taxa nula fica na Bronze e gera rejeição.
- No formato aninhado, `schema_version` deve ser `"1.0"`. O `payload` exige `id_municipio`, `ano`, `serie` igual a `"2"`, `rede` em texto de `"0"` a `"6"`, `indicador` igual a `"taxa_alfabetizacao"` e `valor`. São regras do simulador. O gerador plano produz códigos aleatórios sem verificar a existência do município.
- **Deduplicação persistente (DynamoDB `alfabetizacao-processed-events`):** reserva `event_id` com `digest` SHA-256 e `state = pending`; marca `state = done` com TTL `expires_at` de 30 dias somente após gravar a Silver. Mesmo `event_id` com conteúdo divergente é tratado como conflito e enviado à DLQ.
- **Dead-letter (`alfabetizacao-dlq`):** eventos inválidos ou com conflito de payload são enviados à DLQ com motivo e referência à chave Bronze (`raw_s3_key`). Falhas técnicas retornam `batchItemFailures` ao SQS (redrive automático após 5 recebimentos).
- Dado simulado permanece distinguível de dado oficial (`origem = 'simulado'`).

O formato acima é o do Producer atual. A Lambda também aceita o formato aninhado com `payload` descrito em [Streaming](../Streaming/README.md). A Bronze (`tech-challenge-alfabetizacao/bronze/streaming/year=YYYY/month=MM/day=DD/{uuid}.json`) guarda o corpo bruto de cada tentativa. A Silver (`tech-challenge-alfabetizacao/silver/streaming/year=YYYY/month=MM/day=DD/{event_id}.json`) mantém `serie` e `rede` nulas quando ausentes no formato plano. A Gold expõe `id_municipio` e `taxa_alfabetizacao`.

## Convenções

- Horários em UTC e ISO-8601.
- Nomes de tabelas/colunas em `snake_case`.
- `run_id` identifica uma execução (ou `aws_request_id` na Lambda); `event_id` identifica um evento.
- Não transformar nulos em zero sem justificativa de negócio.
