# Streaming de alfabetização com SQS Standard

O Producer do Tiago envia uma atualização municipal por mensagem. A Lambda do Thelson processa os registros de cada lote individualmente. A Silver e a visão Gold simulada mantêm `origem = 'simulado'`. O batch captura periodicamente as tabelas oficiais por execução. No streaming a frequência depende das publicações e da fila, com entrega pelo menos uma vez. O simulador atual envia uma sequência finita em rajada.

## Testar localmente

Na raiz do clone, com Python 3.12 ou 3.13 e ambiente virtual ativo, use os comandos abaixo. Para testar somente o streaming, bastam as dependências listadas no primeiro comando.

```powershell
python -m pip install boto3 python-dotenv pytest "moto[s3,dynamodb,sqs]>=5.1,<6"
python -m scripts.simulate_consumer
python -m pytest -q tests/unit/test_sqs_consumer.py
python -m Streaming.producer.publish_events
python -m scripts.package_consumer
```

Os testes usam Moto, filas e armazenamento em memória e invocam o handler localmente. A prévia do Producer mostra um exemplo. O empacotador gera `dist/consumer.zip` com o código e python-dotenv. O runtime da Lambda fornece boto3. As credenciais e o arquivo .env ficam fora do ZIP.

### Como conferir a simulação

O comando `python -m scripts.simulate_consumer` usa Moto em `us-east-2`, credenciais fictícias e conexões de rede bloqueadas. Dispensa login e mantém o `.env` intacto. Para publicar de verdade, o Producer precisa da região, da URL da fila principal e de credenciais com permissão de envio. Apenas o comando de publicação com `--aws` envia à fila real.

O primeiro lote contém três eventos do gerador, uma duplicata e um percentual inválido (101). Uma falha proposital na Silver produz o log `consumer_failed`. O simulador reproduz o reconhecimento parcial da Lambda e antecipa a reentrega desse único item, junto com um evento com `payload`. A execução termina com sete tentativas na Bronze e nas métricas, quatro eventos únicos na Silver e uma rejeição na DLQ.

Abra `build/simulacao/<execução>/resumo.json` para comparar os dois lotes e ver a rejeição. A mesma pasta contém `consumer.log` e as cópias locais de Bronze, Silver e métricas. O teste cobre o handler e os formatos de mensagem. Permissões IAM, acionamento automático, prazos reais e alarmes dependem da validação na AWS.

## Contrato e tratamento

O gerador atual usa o [formato plano](../docs/data-contracts.md). O exemplo aninhado abaixo também é aceito. O Consumer escolhe o formato pela presença de `payload`. O exemplo plano com `municipio_id` numérico, `produced_at` e `valor` fora do `payload` seria rejeitado.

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

- Bronze em `bronze/streaming/` recebe o corpo SQS intacto por tentativa, inclusive mensagens malformadas. O prefixo base é AWS_S3_PREFIX. A chave bruta fica na métrica e na rejeição.
- A Lambda produz a Silver em `silver/streaming/`. Verifica origem, ID, tipo, horário UTC, município de sete dígitos, ano inteiro de 2020 a 2100 e taxa de 0 a 100. Aceita números em texto. Uma taxa nula neste evento de atualização é preservada na Bronze e rejeitada antes da Silver. No contrato plano faltam série e rede. A Silver mantém ambas nulas. O gerador cria códigos aleatórios, portanto a existência do município e a comparação com metas precisam ser validadas antes de qualquer integração oficial.
- DynamoDB reserva o ID com digest e horário inicial. Uma tentativa pendente reutiliza a chave Silver. A conclusão só ocorre após a escrita. Mesmo ID com outro conteúdo ou registro legado sem digest vai para a DLQ. A janela de deduplicação é de 30 dias após conclusão. Pendências duradouras exigem investigação. Reenviar o corpo original preservando ID e horário para retomar uma tentativa.
- JSON inválido ou erro permanente gera uma mensagem de rejeição com motivo na DLQ. Falha técnica na gravação ou no envio à DLQ devolve o identificador SQS para repetição. A DLQ pode receber também mensagens originais após esgotar tentativas. Inspecione antes de reprocessar. A entrega pelo menos uma vez pode gerar várias entradas na Bronze e na DLQ.
- Cada tentativa registra status, duração, entradas e saídas em `ops/pipeline_runs/` e logs. A latência mede recebimento menos produção em milissegundos. Valores negativos indicam possível desajuste de relógio. Uma falha de escrita da métrica aciona nova tentativa. Se a Silver já estiver concluída, a reentrega conta como duplicata. Para reconciliar totais consulte também a Silver.

## Ativação na AWS pela equipe

A execução real pode gerar cobrança. Para estudar sem consumo de AWS, use os testes locais. Confira os recursos existentes antes de criar outros. Use a região das filas e do bucket, neste projeto `us-east-2`.

1. Configure duas filas Standard distintas. Na entrada `alfabetizacao-eventos`, associe `alfabetizacao-dlq` como DLQ com cinco recebimentos e retenção maior na DLQ. Para uma Lambda de 30 segundos e janela zero, comece com visibilidade de 180 segundos.
2. DynamoDB `alfabetizacao-processed-events` com partition key String `event_id`, sem chave de ordenação, TTL numérico `expires_at` em segundos Unix. Confira modo de capacidade, franquia e preço antes de criar.
3. Use o bucket privado e o prefixo acordado. A role de execução precisa de `s3:PutObject` em `bronze/streaming/*`, `silver/streaming/*` e `ops/pipeline_runs/*` sob o prefixo. Conceda `dynamodb:PutItem`, `GetItem` e `UpdateItem` na tabela, `sqs:ReceiveMessage`, `DeleteMessage` e `GetQueueAttributes` na entrada, `sqs:SendMessage` na DLQ e permissões para logs da Lambda. O Producer precisa de `sqs:SendMessage` na entrada.
4. Crie ou atualize uma Lambda Python 3.12, 256 MB, timeout de 30 s, com o ZIP e handler `Streaming.consumer.lambda_handler.lambda_handler`. Configure AWS_S3_BUCKET, AWS_S3_PREFIX, DYNAMODB_IDEMPOTENCY_TABLE, SQS_QUEUE_URL e SQS_DEAD_LETTER_QUEUE_URL usando os valores do .env. A AWS define AWS_REGION e fornece as credenciais da role. Deixe AWS_PROFILE fora da Lambda.
5. Conecte **somente a fila de entrada** à função. Ative **ReportBatchItemFailures** no mapeamento para preservar falhas parciais. Comece com lote de cinco, janela zero, polling padrão e gatilho desabilitado até o teste. Habilite durante a sessão e desabilite após esvaziar a fila. A Lambda confirma os itens processados.
6. Com um perfil AWS local funcional, use EVENTS_TO_GENERATE=3 e execute `python -m Streaming.producer.publish_events --aws` para publicar de verdade. Confira Bronze, Silver, métricas e DLQ. Repita o mesmo corpo e confirme a unicidade na Silver. Envie também um evento inválido e provoque uma falha controlada em ambiente de teste. Registre IDs, contagens e latência.
7. Configure e teste um alerta CloudWatch para mensagens visíveis na DLQ e para o padrão de log `consumer_failed`, com destinatário SNS confirmado. Falhas parciais podem ocorrer mesmo com Lambda Errors igual a zero. Verifique custos de alarmes, logs, SNS e filtros antes de ativá-los.
8. No Athena, com os bancos streaming e gold disponíveis, execute os [dois SQLs](sql/README.md) em ordem. Confira se o workgroup aponta para a pasta de resultados e meça os bytes consultados.

## Custos

O plano pago admite cobranças mesmo em testes. Confira créditos, consumo acumulado, limites do workgroup, retenção dos logs e os alertas de orçamento. Um orçamento envia avisos e não garante teto. Meça envios, leituras inclusive vazias, exclusões, retentativas, duração da Lambda e chamadas DynamoDB. Cada entrega válida nova grava três objetos S3. Mesmo com o gatilho desabilitado, armazenamento e recursos provisionados podem continuar gerando custo.

[Configuração SQS/Lambda](https://docs.aws.amazon.com/lambda/latest/dg/services-sqs-configure.html) · [Falhas parciais](https://docs.aws.amazon.com/lambda/latest/dg/services-sqs-errorhandling.html) · [Preços SQS](https://aws.amazon.com/sqs/pricing/) · [S3](https://aws.amazon.com/s3/pricing/) · [DynamoDB](https://aws.amazon.com/dynamodb/pricing/) · [Lambda](https://aws.amazon.com/lambda/pricing/)
