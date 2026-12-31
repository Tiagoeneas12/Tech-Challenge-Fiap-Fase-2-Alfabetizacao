Tech Challenge — Pipeline Híbrida para Análise da Alfabetização no Brasil
Fase 2 — Pós-graduação | Arquitetura híbrida AWS + GCP
Status do repositório: estrutura inicial de desenvolvimento. Existem módulos-base, configurações, consultas-modelo e testes automatizados. A pipeline completa ainda precisa ser desenvolvida, configurada nos provedores cloud e executada de ponta a ponta. Este README diferencia o que já existe do que ainda depende da equipe.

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

Não fazem parte da arquitetura atual o uso de Cloud Storage, Pub/Sub, Cloud Functions ou Dataflow para processar o projeto. 4. Arquitetura planejada
A arquitetura abaixo representa o desenho de trabalho definido pela equipe. Ela não deve ser interpretada como prova de que todos os recursos já foram implantados ou de que a pipeline está executando em produção.
4.1. Fluxo Batch

1. O módulo Python consulta as tabelas públicas no BigQuery (GCP).
2. Os resultados são extraídos em páginas e convertidos para Parquet.
3. Os arquivos são enviados ao Amazon S3, na camada Bronze.
4. Os dados são registrados no AWS Glue Data Catalog para consulta.
5. As transformações da Silver e da Gold serão desenvolvidas em Python e SQL executado no Amazon Athena.
6. A camada Gold deverá disponibilizar indicadores e uma base analítica para a Fase 3.
   Regra importante: a Bronze deve preservar o histórico. Uma nova execução não pode apagar os dados de execuções anteriores.
   4.2. Fluxo Streaming
7. Um simulador Python gera eventos sintéticos de atualização de indicadores.
8. O Producer publica esses eventos numa fila do Amazon SQS (Standard).
9. Uma função AWS Lambda lê as mensagens da fila e executa o processamento.
10. O consumidor valida os eventos e controla duplicidades por event_id, utilizando DynamoDB.
11. Eventos rejeitados são encaminhados para uma fila SQS separada, de eventos inválidos (DLQ).
12. Eventos aceitos são armazenados no S3 e devem permanecer identificados com origem = 'simulado'.
    Os eventos sintéticos não podem ser confundidos com os dados oficiais da Base dos Dados.
    4.3. Serviços AWS previstos
    Serviço Papel no projeto
    Amazon S3 Armazenamento das camadas Bronze, Silver e Gold, dos eventos e das métricas.
    AWS Glue Data Catalog Catálogo de metadados das tabelas armazenadas no S3.
    Amazon Athena Consulta SQL dos dados armazenados no S3.
    AWS Lambda Execução do consumidor de eventos.
    Amazon DynamoDB Controle de idempotência e duplicidade por event_id.
    Amazon SQS Fila principal que recebe os eventos do Streaming e fila de eventos inválidos (DLQ).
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
    │ ├── messaging/ # Publicação no SQS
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
    Tiago Streaming Contrato dos eventos, simulador Python e publicação no SQS.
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
8.1. AWS — ambiente principal
A conta do projeto não tem IAM Identity Center (SSO), que não está disponível no plano gratuito. Cada integrante entra com o próprio usuário pelo AWS CLI v2:
aws login --profile tech-challenge --region us-east-2
aws sts get-caller-identity --profile tech-challenge
O comando abre o navegador para o login e guarda uma sessão temporária na máquina. Quando a sessão expirar, basta rodar o aws login de novo.
Para o Python usar essa sessão, é necessário o pacote botocore[crt], que já está no requirements.txt.
No .env, informe o nome do perfil em AWS_PROFILE e a região do projeto em AWS_REGION (us-east-2, a região da conta).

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
Carga das 7 tabelas da Base dos Dados (BigQuery) para a Bronze no S3:
python -m Batch.ingestion.extract_from_bigquery
Na primeira vez, criar o banco e as tabelas da Bronze no Glue/Athena:
python -m Batch.bronze.register_tables
Para medir o tamanho da Bronze no S3 (FinOps):
python -m Batch.finops.measure_aws_usage

Antes de executar, é necessário:

1. Fazer o login na AWS (seção 8.1) e configurar o acesso ao BigQuery (seção 8.2).
2. Preencher no .env o bucket, a região, o projeto GCP de billing e as configurações do Athena.

O que a carga faz, para cada tabela:

1. Roda um dry run no BigQuery e interrompe a carga se a estimativa passar de BATCH_MAX_BYTES_BILLED.
2. Executa a consulta de Batch/ingestion/queries/ e grava Parquet em tech-challenge-alfabetizacao/bronze/oficial/<tabela>/ingestion_date=<data>/run_id=<id>/.
3. Acrescenta em cada linha ingested_at, source_system e source_table. O run_id fica no caminho da pasta e aparece no Athena como partição.
4. Registra o resultado (linhas, bytes, duração e status) em ops/pipeline_runs/.
5. No fim, atualiza as partições das tabelas no Athena.

Status: concluído. Primeira carga completa em 29/12/2026 (6.138.097 linhas nas 7 tabelas), validada no Athena. Evidência em docs/evidencias/carga_bronze_2026-12-29.txt e custos em docs/cost-estimation.md.
   10.2. Batch — transformações Silver e Gold
   As consultas SQL serão organizadas em:

- Batch/sql/silver/
- Batch/sql/gold/
  O executor preparado para uma instrução SQL no Athena é:
  python -m Batch.transformation.run_athena_sql --file CAMINHO_DO_ARQUIVO.sql
  Antes de executar, é necessário criar/configurar os recursos AWS correspondentes, registrar as tabelas no Glue Data Catalog e preencher no .env o workgroup, o database e o caminho S3 de resultados do Athena.

Os arquivos README.md dentro das pastas SQL orientam o trabalho de cada camada. As consultas de negócio serão desenvolvidas pela equipe.
10.3. Streaming — publicação de eventos
O ponto de entrada preparado é:
python -m Streaming.producer.publish_events
Ele depende de:

- fila SQS principal criada;
- perfil AWS com permissão para enviar mensagens à fila;
- variáveis de ambiente configuradas.
  O simulador gera eventos sintéticos. Eles devem permanecer identificados por origem = 'simulado'.
  10.4. Streaming — consumidor
  O ponto de entrada preparado para implantação na AWS Lambda é:

Streaming/consumer/lambda_handler.py

A execução na AWS depende da criação da função Lambda, da execution role, do gatilho da fila SQS na Lambda (Event Source Mapping), da tabela DynamoDB e da fila de eventos inválidos. O consumidor deve ser testado na AWS antes de ser considerado implementado. 11. Regras de qualidade e requisitos do desafio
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

Valores ausentes não devem ser convertidos automaticamente em zero. A ausência de uma meta também não deve ser interpretada como meta não atingida. 12. Monitoramento e FinOps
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
  SQS Quantidade de requisições (envio, leitura e exclusão de mensagens).
  DynamoDB Requisições e armazenamento, conforme o modo de cobrança.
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
    Cliente de leitura BigQuery e módulo de exportação para S3 Concluídos; primeira carga completa da Bronze em 29/12/2026
    Consultas SQL de origem Concluídas; colunas conferidas no schema da fonte
    Transformações Silver e Gold Organização preparada; desenvolvimento pendente
    Producer e publicação SQS Estrutura preparada; depende dos recursos AWS
    Consumer Lambda, DynamoDB e SQS Estrutura preparada; integração e testes AWS pendentes
    Glue Catalog, Athena, S3, SQS, Lambda e DynamoDB Recursos precisam ser configurados na AWS
    Execução integrada Batch + Streaming Pendente
    Evidências de execução e estimativa de custos com medições Pendentes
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
