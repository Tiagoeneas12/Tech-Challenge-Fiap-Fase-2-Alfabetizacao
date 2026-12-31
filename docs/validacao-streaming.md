# Validação do streaming em 30/12/2026

O enunciado da Fase 2 (pp. 5–6, 8 e 10–11) dá peso igual à simulação e à chegada do evento à camada analítica. As [evidências AWS da equipe](evidencias/README.md) chegam à Silver. Esta revisão confrontou documentos, implementação e testes locais. O estado atual da conta AWS não foi consultado.

## O que foi demonstrado

| Requisito | Resultado | Evidência e limite |
|---|---|---|
| Mensageria e processamento incremental | Registrado na AWS | Producer Python → SQS Standard → Lambda. Até 5 mensagens por invocação. Cada registro tem resultado próprio. O gerador envia uma sequência finita por comando. |
| Evento válido | Registrado na AWS | Primeiro evento com 3.868 ms da produção até o início do consumo. Uma observação não estabelece um prazo garantido. |
| Entrega repetida | Registrado na AWS | Duas tentativas com o mesmo ID, um objeto final na Silver. A reserva no DynamoDB expira por TTL após conclusão. Não há garantia permanente de unicidade depois da remoção do item. |
| Rejeição | Registrado na AWS | Evento sem indicador preservado na Bronze e rejeitado na DLQ. O corpo original pode ser omitido na rejeição grande. Use `raw_s3_key` para recuperá-lo. |
| Falha técnica | Testado localmente | Uma falha na Silver retornou apenas o ID SQS afetado em `batchItemFailures`. O simulador antecipou a reentrega. O redirecionamento após cinco recebimentos não foi demonstrado na conta. |
| Origem e camada analítica | Verificado localmente | A Silver contém `origem`. A visão filtra `simulado` e usa horário de produção, com desempate por ID. Falta executar no Athena. |
| Monitoramento | Parcial | Ops e CloudWatch Logs registrados. Faltam notificação recebida e tempo de detecção. |
| FinOps | Parcial | Há [quantidades medidas](cost-estimation.md). Faltam preços, projeção mensal e confirmação do orçamento e dos dois avisos. |

## Verificações locais

Na raiz do clone, siga a [preparação do ambiente](../Streaming/README.md). Execute `python -m pytest -q tests` e `python -m scripts.simulate_consumer`. Nesta revisão, 18 testes passaram em Python 3.12. As seis mensagens da simulação produziram sete tentativas, quatro eventos únicos, uma duplicata, uma rejeição e uma falha recuperada. Essas quantidades pertencem ao teste local e ficam separadas das evidências AWS.

Os três exemplos JSON dos documentos passaram no validador. Os campos dos quatro objetos Silver coincidiram com as 11 colunas do DDL. Em uma verificação adicional com SQLite, o SELECT da visão foi isolado, o nome da tabela foi adaptado e a conversão ISO 8601 foi fornecida em Python. Um evento atrasado perdeu para o mais recente, o desempate por ID funcionou, outra rede permaneceu separada e a origem oficial foi excluída. Essa verificação não cobre sintaxe DDL do Athena, permissões, catálogo ou leitura JSON pelo serviço.

## Como concluir a demonstração

1. **Tiago e Thelson** devem escolher um município e um único formato do [contrato](data-contracts.md). Para comparar duas atualizações, manter município, ano, série e rede iguais. Usar IDs e horários UTC diferentes. A semente fixa do gerador pode repetir valores entre execuções. Para tornar a mudança visível, usar valores distintos nos dois eventos de teste.
2. **Thelson e Marcela** devem confirmar os bancos `alfabetizacao_streaming` e `alfabetizacao_gold` e executar o [DDL e a visão](../Streaming/sql/README.md) nessa ordem. O banco `alfabetizacao_silver` do Batch não é dependência desses dois SQLs. Confirmar o prefixo da Silver e usar o workgroup do projeto.
3. Consultar a Silver e a Gold após cada publicação. Guardar os IDs das consultas, bytes lidos e resultados. Esperar duas linhas na Silver e apenas a atualização de horário mais recente na Gold para o recorte escolhido. Se o mesmo recorte já tiver dados, conferir todos os horários antes de concluir.

```sql
SELECT event_id, municipio_id, ano, serie, rede, valor_indicador, produzido_em, origem
FROM alfabetizacao_streaming.eventos
WHERE event_id IN ('SUBSTITUIR_ID_1', 'SUBSTITUIR_ID_2');
```

```sql
SELECT event_id, id_municipio, ano, serie, rede, taxa_alfabetizacao, produzido_em, origem
FROM alfabetizacao_gold.indicadores_simulados
WHERE event_id IN ('SUBSTITUIR_ID_1', 'SUBSTITUIR_ID_2');
```

4. **Thelson** deve registrar uma falha controlada e a hora de chegada da notificação. Verificar separadamente a DLQ e o filtro de log `consumer_failed`. Confirmar a assinatura SNS, a retenção de logs e o desligamento do gatilho após processar a fila de entrada.
5. **Equipe** deve completar custos e evidências de qualidade. Para o Batch, os sete SQLs ainda contêm `TODO`. O extrator grava o `run_id` no caminho e ainda não adiciona as quatro colunas técnicas recomendadas ao Parquet. A execução integrada, a Gold oficial para a Fase 3 e o vídeo continuam sem comprovação no clone.

## Documentos de referência

A [arquitetura](architecture.md), o [contrato](data-contracts.md), a [divisão de responsabilidades](team-ownership.md) e o [inventário AWS](../infra/aws/README.md) descrevem o desenho adotado. O guia GCP e as notas anteriores ao clone descrevem uma proposta com Pub/Sub e persistência no BigQuery. No desenho vigente, só o Batch consulta o BigQuery. Nomes antigos de épicos, caminhos `src/`, tarefas de ACK manual e referências ao plano gratuito não servem como instruções de implantação.

O Consumer guarda o corpo bruto na Bronze. A chave desse objeto, o ID SQS e o horário de recebimento ficam nas métricas de Ops. A tabela de eventos no Athena lê a Silver. Uma atualização plana não tem série ou rede e permanece em recorte distinto de uma atualização com esses campos. Não usar códigos municipais aleatórios em comparações com metas oficiais.
