Tech Challenge — Pipeline Híbrida para Análise da Alfabetização no Brasil
Fase 2 — Pós-graduação | Arquitetura híbrida AWS + GCP
**Situação em 30/12/2026.** A equipe registrou [três testes AWS de streaming](docs/evidencias/README.md) até a Silver. A visão Gold simulada tem SQL no repositório e ainda precisa de evidência no Athena. As sete consultas de origem do Batch continuam como modelos. Veja a [arquitetura](docs/architecture.md) e o [roteiro de validação](docs/validacao-streaming.md).

1. Objetivo do projeto
   Construir uma pipeline híbrida de dados, com processamento Batch e Streaming, para trabalhar com dados públicos relacionados ao Indicador Criança Alfabetizada.

A solução deverá organizar os dados nas camadas da Arquitetura Medalhão:

- Bronze: dados recebidos da fonte, preservando o histórico.
- Silver: dados limpos, padronizados, integrados e validados.
- Gold: dados preparados para análises, indicadores e utilização na Fase 3.
  Além da ingestão e transformação, o projeto precisa demonstrar qualidade de dados, monitoramento, tratamento de falhas e controle de custos (FinOps).

2. Fonte de dados e contexto
   A fonte oficial utilizada no projeto é a Base dos Dados, por meio do dataset público:

basedosdados.br_inep_avaliacao_alfabetizacao

As entidades previstas no desafio são:

- alunos
- municipio
- uf
- meta_alfabetizacao_brasil
- meta_alfabetizacao_uf
- meta_alfabetizacao_municipio
- dicionario
  O dicionário deve ser utilizado para interpretar os códigos e categorias presentes nas tabelas.

O contexto do trabalho é o Indicador Criança Alfabetizada. O ponto de corte citado no desafio é de 743 pontos na escala de proficiência do Saeb. Ao comparar resultados e metas, é importante diferenciar a meta pactuada da aspiração de universalização da alfabetização até 2030. Elas não devem ser tratadas como se fossem a mesma referência. 3. Papel de cada provedor de nuvem
O projeto utiliza dois provedores, com responsabilidades diferentes:
Provedor Responsabilidade
GCP Consultar e extrair os dados públicos disponibilizados no BigQuery pela Base dos Dados.
AWS Armazenar, processar, consultar e monitorar os dados do projeto. Também hospeda a infraestrutura de Streaming.
O GCP será utilizado somente como origem de leitura. O destino dos dados extraídos será o Amazon S3.

O GCP fornece a fonte do Batch. O streaming usa a infraestrutura AWS.

## 4. Arquitetura
A arquitetura abaixo representa o desenho de trabalho definido pela equipe. Ela não deve ser interpretada como prova de que todos os recursos já foram implantados ou de que a pipeline está executando em produção.
4.1. Fluxo Batch

1. O módulo Python consulta as tabelas públicas no BigQuery (GCP).
2. Os resultados são extraídos em páginas e convertidos para Parquet.
3. Os arquivos são enviados ao Amazon S3, na camada Bronze.
4. Os dados são registrados no AWS Glue Data Catalog para consulta.
5. As transformações da Silver e da Gold serão desenvolvidas em Python e SQL executado no Amazon Athena.
6. A camada Gold deverá disponibilizar indicadores e uma base analítica para a Fase 3.
   Regra importante: a Bronze deve preservar o histórico. Uma nova execução não pode apagar os dados de execuções anteriores.

### 4.2. Fluxo Streaming

```mermaid
flowchart LR
    P[Producer Python] --> Q[SQS Standard]
    Q --> L[Lambda]
    L --> B[S3 Bronze por tentativa]
    L --> D[DynamoDB por event_id]
    L --> S[S3 Silver simulada]
    L --> O[S3 Ops e CloudWatch Logs]
    L -->|Rejeição| F[DLQ]
    Q -->|Tentativas esgotadas| F
    S -. Registro pendente no Athena .-> T[eventos]
    T -. Consulta pendente .-> G[Gold simulada]
```

Tiago gera uma atualização municipal por mensagem. A Lambda de Thelson salva o corpo bruto antes da validação. Eventos válidos seguem para a Silver com `origem = 'simulado'`. A [visão Gold](Streaming/sql/README.md) seleciona a atualização mais recente por município, ano, série e rede. Ela consulta a Silver quando executada, sem gravar outra cópia no S3.

| Aspecto | Batch oficial | Streaming simulado |
|---|---|---|
| Frequência | Uma extração por execução manual, sem agenda definida | O gerador envia uma sequência finita. Com o gatilho ativo, a Lambda recebe até cinco mensagens por lote, janela zero |
| Latência | Depende da próxima carga e de sua duração. Medição pendente | Produção até início do consumo. Primeiro evento registrado em 3.868 ms, sem incluir a consulta Gold |
| Garantias | Cada execução tem um novo `run_id`. Repetir a carga pode repetir dados | Entrega pelo menos uma vez, sem ordem garantida. A Lambda informa falhas individuais e o DynamoDB controla duplicatas por `event_id` com TTL de 30 dias após conclusão |

Thelson acompanha as falhas do Consumer e Tiago verifica a publicação. Hoje a detecção comprovada depende de inspeção dos logs, métricas e filas. Falta testar o alerta de DLQ e de `consumer_failed` e medir o intervalo até a notificação. O alarme de consumo do Athena tem outra finalidade.

### 4.3. Serviços AWS previstos
    Serviço Papel no projeto
    Amazon S3 Armazenamento das camadas Bronze, Silver e Gold, dos eventos e das métricas.
    AWS Glue Data Catalog Catálogo de metadados das tabelas armazenadas no S3.
    Amazon Athena Consulta SQL dos dados armazenados no S3.
    AWS Lambda Execução do consumidor de eventos.
    Amazon DynamoDB Controle de idempotência e duplicidade por event_id.
    Amazon SQS Fila de entrada e fila de rejeitados.
    Amazon CloudWatch Logs, métricas e alarmes operacionais.
    Amazon SNS Possível canal de notificação de falhas, caso seja configurado.
    Ferramentas fora do escopo atual: dbt e Apache Airflow não serão utilizados nesta primeira versão. As transformações serão desenvolvidas em Python/SQL e as etapas serão executadas por comandos documentados. Essas ferramentas poderão ser avaliadas futuramente, se a equipe entender que são necessárias.
13. Estrutura do repositório
    A organização principal separa componentes compartilhados, Batch e Streaming:
    tech-challenge-alfabetizacao/
    │
    ├── main/
    │ ├── aws/ # Clientes AWS e execução de consultas Athena
    │ ├── gcp/ # Cliente de leitura da fonte BigQuery
    │ ├── config/ # Configurações compartilhadas
    │ ├── monitoring/ # Métricas e integração com CloudWatch
    │ ├── quality/ # Funções compartilhadas de qualidade
    │ └── utils/ # Utilitários, como identificador de execução
    │
    ├── Batch/
    │ ├── ingestion/ # Extração das tabelas do BigQuery para o S3
    │ │ └── queries/ # Consultas SQL da fonte
    │ ├── bronze/ # Convenções e apoio à camada bruta
    │ ├── transformation/ # Executor de SQL no Athena
    │ ├── sql/
    │ │ ├── bronze/ # Instruções/registro da camada Bronze
    │ │ ├── silver/ # Consultas de tratamento e integração
    │ │ └── gold/ # Consultas analíticas
    │ └── finops/ # Medições de armazenamento e consultas
    │
    ├── Streaming/
    │ ├── producer/ # Contrato e geração de eventos
    │ ├── messaging/ # Publicação no SQS Standard
    │ ├── consumer/ # Validação, deduplicação e processamento
    │ └── sql/ # SQL relacionado aos eventos no Athena
    │
    ├── infra/
    │ └── aws/ # Orientações dos recursos AWS necessários
    │
    ├── docs/ # Arquitetura, contratos, custos e responsabilidades
    ├── scripts/ # Scripts de verificação de acesso
    ├── tests/
    │ ├── unit/ # Testes sem acesso à nuvem
    │ └── integration/ # Testes que dependem de recursos cloud
    │
    ├── .github/
    │ └── workflows/ # Verificações automáticas do repositório
    │
    ├── .env.example # Modelo de configuração local
    ├── .gitignore # Arquivos que não devem ir para o Git
    ├── pyproject.toml # Configuração de pytest e Ruff
    ├── requirements.txt # Dependências da aplicação
    ├── requirements-dev.txt # Dependências de desenvolvimento
    └── README.md
    Consulte [team-ownership.md](docs/team-ownership.md) para ver a divisão de responsabilidades e os principais diretórios de cada integrante.
14. Divisão da equipe
    A divisão abaixo corresponde ao último sorteio realizado:
    Integrante Frente Responsabilidade principal
    Felipe Batch Extração do BigQuery (GCP) para o S3, ingestão e preservação da Bronze; apoio às medições de custos.
    Fabio Batch Desenvolvimento da Silver, padronização, joins, regras de qualidade e taxa de correspondência dos joins.
    Marcela Batch Desenvolvimento da Gold, indicadores, comparação entre metas e resultados, validação cruzada e preparação da base para a Fase 3.
    Tiago Streaming Contrato dos eventos, simulador Python e publicação no SQS Standard.
    Thelson Streaming Consumidor Lambda, validação, deduplicação, dead-letter, gravação no S3 e métricas do Streaming.
    Todos os integrantes devem programar, testar e participar das revisões de código. A documentação de cada módulo deve ser atualizada por quem o desenvolve.
15. Preparação do ambiente local
    Cada integrante deverá configurar seu próprio ambiente. Os arquivos do repositório não dependem de um caminho específico do Windows ou de outro sistema operacional.
    7.1. Pré-requisitos

- Python 3.11 ou 3.12.
- Git.
- AWS CLI v2.
- Google Cloud CLI (gcloud).
- VS Code (recomendado).
  7.2. Clonar o repositório
  git clone https://github.com/Tiagoeneas12/PosTech-Challenge-Fiap-Fase-2-Alfabetizacao.git
  cd PosTech-Challenge-Fiap-Fase-2-Alfabetizacao
  7.3. Criar o ambiente virtual
  Windows PowerShell:
  py -3.12 -m venv .venv
  .\.venv\Scripts\Activate.ps1
  Linux ou macOS:
  python3.12 -m venv .venv
  source .venv/bin/activate
  7.4. Instalar as dependências
  Com o ambiente virtual ativado:
  python -m pip install --upgrade pip
  pip install -r requirements.txt
  pip install -r requirements-dev.txt
  7.5. Configurar as variáveis de ambiente
  Windows PowerShell:
  Copy-Item .env.example .env
  Linux ou macOS:
  cp .env.example .env
  Edite o arquivo .env e preencha as configurações necessárias para o ambiente compartilhado da equipe, como região AWS, bucket S3, nomes dos recursos e projeto GCP de faturamento do BigQuery.

Cada integrante deve manter seu próprio .env local. Nunca envie esse arquivo ao GitHub. O repositório contém apenas o modelo .env.example. 8. Autenticação nas nuvens
8.1. AWS — ambiente principal (`us-east-2`)
A equipe utiliza AWS Projects em plano pago com créditos. Para o acesso local à AWS, use o perfil individual da CLI sem chaves estáticas no `.env`.
aws login --profile tech-challenge --region us-east-2
aws sts get-caller-identity --profile tech-challenge
No .env, informe o nome do perfil em AWS_PROFILE=tech-challenge e a região do projeto em AWS_REGION=us-east-2.

A função Lambda deverá utilizar sua própria execution role. Não devem ser inseridas access keys no código.
8.2. GCP — leitura da fonte BigQuery
Para consultar a fonte pública, configure as credenciais padrão de aplicação:
gcloud auth application-default login
Preencha GCP_BQ_BILLING_PROJECT no .env com o projeto GCP autorizado a executar e faturar as consultas.

O projeto GCP de billing é uma configuração de acesso/faturamento. Os dados de destino continuam sendo gravados na AWS. 9. Comandos disponíveis no repositório
Os comandos abaixo partem da raiz do projeto, com o ambiente virtual ativado.
9.1. Verificar acesso AWS
python -m scripts.check_aws_access
Verifica a identidade AWS e o acesso ao bucket S3 informado no .env. Depende de perfil/credenciais válidos e de o bucket já existir.
9.2. Verificar acesso GCP/BigQuery
python -m scripts.check_gcp_bigquery_access
Executa uma consulta simples para verificar a autenticação e o acesso ao BigQuery. Depende de ADC e de um projeto GCP de billing configurado.
9.3. Executar testes unitários
python -m pytest -q tests/unit
Os testes unitários não devem depender de recursos reais da AWS ou do GCP.
9.4. Verificar qualidade do código
python -m ruff check main Batch Streaming tests
O GitHub Actions executa automaticamente as verificações de Ruff e os testes unitários em eventos de push e Pull Request. 10. Como iniciar os módulos do projeto
Esta seção identifica os pontos de entrada existentes e os pré-requisitos para sua execução. A presença de um arquivo ou comando não significa que a pipeline completa já esteja pronta.
10.1. Batch — extração para a Bronze
O ponto de entrada preparado é:
python -m Batch.ingestion.extract_from_bigquery
Antes de executar, é necessário:

1. Configurar o acesso ao BigQuery e à AWS.
2. Criar o bucket S3 e conceder as permissões necessárias.
3. Conferir o schema real das tabelas da Base dos Dados.
4. Revisar as consultas em Batch/ingestion/queries/.
5. Selecionar as colunas necessárias e avaliar o volume processado, especialmente na tabela alunos.
6. Substituir os templates que ainda contêm TODO e SELECT \*.
   Status: o módulo de extração e a gravação em Parquet no S3 estão estruturados, mas as consultas de origem ainda precisam ser revisadas antes da primeira execução real.
   10.2. Batch — transformações Silver e Gold
   As consultas SQL serão organizadas em:

- Batch/sql/silver/
- Batch/sql/gold/
  O executor preparado para uma instrução SQL no Athena é:
  python -m Batch.transformation.run_athena_sql --file CAMINHO_DO_ARQUIVO.sql
  Antes de executar, é necessário criar/configurar os recursos AWS correspondentes, registrar as tabelas no Glue Data Catalog e preencher no .env o workgroup, o database e o caminho S3 de resultados do Athena.

Os arquivos README.md dentro das pastas SQL orientam o trabalho de cada camada. As consultas de negócio serão desenvolvidas pela equipe.
10.3. Streaming via SQS e Lambda

Consulte [configuração, testes e implantação do Consumer](Streaming/README.md). A publicação real exige o argumento `--aws`.

11. Regras de qualidade e requisitos do desafio
A equipe deve implementar e comprovar, no mínimo:

- Verificação de duplicidade.
- Detecção de valores ausentes.
- Validação das chaves de relacionamento.
- Consistência entre tabelas.
- Taxa de correspondência (match rate) após cada join.
- Separação de regras bloqueantes e informativas.
- Interrupção do fluxo quando uma regra bloqueante falhar.
- Persistência dos resultados das validações e métricas.
- Medição de volume processado, duração, status e latência.
- Tratamento de eventos inválidos e duplicados no Streaming.
  Um join que não encontra correspondência pode propagar valores nulos sem gerar erro. Por isso, o match rate precisa ser calculado depois de cada junção, com um limite mínimo definido e justificado pela equipe.

Valores ausentes não devem ser convertidos automaticamente em zero. A ausência de uma meta também não deve ser interpretada como meta não atingida.

## 12. Monitoramento e FinOps

Consulte a [tabela de medições e projeções pendentes](docs/cost-estimation.md).
Monitoramento
A arquitetura prevê:

- Logs e alarmes no Amazon CloudWatch.
- Métricas persistidas das execuções, não apenas mensagens impressas no terminal.
- Registro do volume de entrada e saída, duração e status das etapas.
- Medição de latência real no Streaming, calculada pela diferença entre produzido_em e ingerido_em.
- Notificação de falhas, caso o canal escolhido seja configurado.
  FinOps
  A estimativa deve utilizar quantidades medidas e preços consultados. A equipe deverá avaliar:
  Serviço/etapa O que medir
  BigQuery (GCP) Bytes processados nas consultas.
  Transferência GCP → AWS Volume transferido e eventual cobrança de saída.
  Amazon S3 Volume armazenado, quantidade de objetos e requisições.
  Amazon Athena Bytes escaneados e duração das consultas.
  Lambda Invocações, duração e memória configurada.
  DynamoDB e SQS Requisições e armazenamento, conforme o modo de cobrança.
  CloudWatch Logs, métricas e alarmes utilizados.
  Utilizar as calculadoras oficiais dos provedores e documentar região, unidade, quantidade medida, preço unitário e premissas. Alertas de orçamento ajudam a acompanhar o gasto, mas não devem ser tratados como bloqueio automático de custos.

A tabela de estimativa deve ser mantida em [cost-estimation.md](docs/cost-estimation.md). 13. Organização e colaboração no Git

- Criar uma branch para cada tarefa.
- Abrir Pull Request para integrar alterações à main.
- Solicitar revisão de pelo menos uma pessoa de outra frente.
- Manter commits pequenos e com mensagens descritivas.
- Atualizar a documentação do módulo junto com sua implementação.
- Não versionar .env, chaves, tokens ou credenciais.
- Não marcar uma etapa como concluída antes de executar e guardar evidências.
  Exemplo de criação de branch:
  git switch -c feat/nome-da-tarefa
  Exemplo de envio:
  git add .
  git commit -m "feat: descreva a alteracao realizada"
  git push -u origin feat/nome-da-tarefa

14. Status e próximos passos
    Item Situação
    Estrutura do repositório e divisão de responsabilidades Criadas
    Configuração inicial Python e dependências Criadas
    Verificações automáticas com Ruff e pytest Configuradas no GitHub Actions
    Cliente de leitura BigQuery e módulo de exportação para S3 Estruturados; dependem de consultas revisadas e acesso cloud
    Consultas SQL de origem Templates; precisam ser validados e finalizados
    Transformações Silver e Gold do Batch pendentes. Streaming com Silver implementada e SQL Gold a validar.
    Producer e publicação SQS Standard Implementado e validado com publicação real na AWS (`alfabetizacao-eventos`)
    Consumer Lambda, DynamoDB e SQS com testes reais até a Silver, incluindo duplicata e rejeição na DLQ.
    Glue Catalog, Athena, S3, Lambda, DynamoDB e SQS Provisionados em `us-east-2` (pendentes: databases Glue `silver/gold/streaming`, lifecycle S3 45d e alarmes CloudWatch de DLQ/Consumer)
    Execução integrada Batch + Streaming Pendente
    Evidências parciais do streaming. Estimativa mensal, alertas, consultas Gold e execução Batch pendentes.
15. Evidências e entrega final
    As evidências devem ser guardadas em docs/evidencias/, sem credenciais ou dados sensíveis. Exemplos:

- IDs de consultas/jobs.
- Contagem de linhas e objetos.
- Bytes processados e escaneados.
- Duração de cada etapa.
- Logs e notificações de falha.
- Execução demonstrando uma regra bloqueante.
- Tratamento de evento inválido e duplicado.
- Latência real do Streaming.
- Evidência de preservação do histórico Bronze.
  A entrega final também deverá incluir:
- Diagrama atualizado para refletir a arquitetura realmente implementada.
- Decisões arquiteturais e limitações conhecidas.
- Estimativa de custo baseada em medições.
- Base Gold preservada para a Fase 3 e descrição de sua aplicação futura em IA.
- README atualizado com o status real.
- Link do vídeo executivo de até 5 minutos.
  Importante: este README descreve a estrutura e os pontos de entrada preparados no repositório. A execução real depende da implementação das consultas e regras de negócio, da configuração dos recursos AWS e das credenciais individuais de acesso ao BigQuery. Ele deve ser atualizado pelos responsáveis à medida que cada etapa for efetivamente concluída.
