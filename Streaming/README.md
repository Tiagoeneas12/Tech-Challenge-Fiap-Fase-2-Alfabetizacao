# Streaming — AWS

**Tiago — Producer**
- definir o contrato do evento;
- desenvolver o simulador Python;
- publicar eventos no Amazon Kinesis Data Streams;
- gerar amostras válidas, inválidas e duplicadas para os testes.

**Thelson — Consumer**
- desenvolver o consumidor AWS Lambda;
- validar o contrato;
- deduplicar por `event_id` com DynamoDB;
- direcionar eventos inválidos para SQS;
- gravar eventos válidos no S3;
- medir `produzido_em`, `ingerido_em` e latência;
- registrar métricas operacionais.

O dado simulado deve sempre carregar `origem = 'simulado'`. Não usar Pub/Sub neste projeto.
