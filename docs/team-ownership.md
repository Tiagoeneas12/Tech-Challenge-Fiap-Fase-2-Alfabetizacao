# Divisão de programação — sorteio mais recente

Todos os integrantes devem desenvolver código. As responsabilidades organizam o trabalho, mas não impedem revisão cruzada.

| Integrante | Frente | Responsabilidade principal | Diretórios/arquivos |
|---|---|---|---|
| **Felipe** | Batch | Extração BigQuery (GCP) → S3 e preservação Bronze; apoio FinOps | `Batch/ingestion/`, `Batch/bronze/`, `Batch/finops/` |
| **Fabio** | Batch | SQL/Python da Silver, padronização, joins e qualidade | `Batch/sql/silver/`, `main/quality/`, `tests/` |
| **Marcela** | Batch | SQL/Python da Gold, indicadores, validação cruzada e base da Fase 3 | `Batch/sql/gold/`, `Batch/transformation/` |
| **Tiago** | Streaming | Contrato de evento, simulador e Producer Kinesis | `Streaming/producer/`, `Streaming/messaging/` |
| **Thelson** | Streaming | Consumer Lambda, validação, deduplicação, SQS, S3 e monitoramento | `Streaming/consumer/`, `main/monitoring/` |

## Integração

- Felipe + Tiago: alinhar configurações e autenticação AWS/GCP, e revisar os contratos de ingestão.
- Fabio + Tiago: revisar os schemas e garantir que eventos e dados Batch tenham convenções consistentes.
- Marcela + Thelson: integrar eventos simulados à consulta analítica, mantendo `origem` separada.
- Todos: revisar Pull Requests em rodízio, executar testes e explicar o próprio módulo.

## Regras de colaboração

1. Criar branch por tarefa.
2. Abrir Pull Request com evidência/teste.
3. Pelo menos uma pessoa de outra frente revisa cada PR.
4. Cada integrante escreve documentação do próprio módulo, mas todos contribuem no README.
5. Nenhum integrante deve ficar somente com documentação ou coordenação.
