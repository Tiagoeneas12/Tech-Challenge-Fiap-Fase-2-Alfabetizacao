# Desenvolvimento em máquinas diferentes

## Simulação local do streaming

Use Python 3.12 como na Lambda. Com as dependências de desenvolvimento instaladas, execute `python -m scripts.simulate_consumer` na raiz do clone. O [roteiro local](../Streaming/README.md) também lista as dependências mínimas. A simulação dispensa login e arquivo `.env`. O acesso ao BigQuery é exclusivo do Batch.

## Requisitos para o projeto completo

- Python 3.11 ou 3.12.
- Git.
- AWS CLI v2 (atualizada, com suporte a `aws login`).
- Google Cloud CLI (`gcloud`).
- VS Code é recomendado, mas não obrigatório.

## Configuração por pessoa

1. Clonar o mesmo repositório.
2. Criar um ambiente virtual local.
3. Instalar `requirements.txt` e `requirements-dev.txt`.
4. Copiar `.env.example` para `.env` e preencher somente identificadores e configurações não secretas.
5. Configurar o perfil local na AWS via `aws login`.
6. Configurar Google ADC para consultar o BigQuery.
7. Executar testes unitários.

O `.env` nunca deve ser enviado ao Git. Cada membro tem seu próprio perfil AWS e projeto GCP de billing, mas deve usar o mesmo bucket (`tech-challenge-alfabetizacao-grupo41-2026`), região (`us-east-2`), workgroup Athena (`alfabetizacao-grupo41`), databases Glue, filas SQS (`alfabetizacao-eventos` / `alfabetizacao-dlq`) e tabela DynamoDB (`alfabetizacao-processed-events`) do projeto compartilhado.

## Windows PowerShell

```powershell
git clone <URL_DO_REPOSITORIO>
cd PosTech-Challenge-Fiap-Fase-2-Alfabetizacao
py -3.12 -m venv .venv
.\.venv\Scripts\Activate.ps1
python -m pip install --upgrade pip
pip install -r requirements.txt
pip install -r requirements-dev.txt
Copy-Item .env.example .env
```

## Linux / macOS

```bash
git clone <URL_DO_REPOSITORIO>
cd PosTech-Challenge-Fiap-Fase-2-Alfabetizacao
python3.12 -m venv .venv
source .venv/bin/activate
python -m pip install --upgrade pip
pip install -r requirements.txt
pip install -r requirements-dev.txt
cp .env.example .env
```

## Autenticação AWS (`aws login` — AWS Projects)

A equipe utiliza AWS Projects em plano pago com créditos. Para acessar a AWS pelo terminal, use o perfil individual da CLI sem chaves estáticas no `.env`.

```bash
aws login --profile tech-challenge --region us-east-2
aws sts get-caller-identity --profile tech-challenge
```

No `.env`, configure `AWS_PROFILE=tech-challenge` e `AWS_REGION=us-east-2`. O perfil precisa existir na máquina de cada integrante. **Na AWS Lambda, nunca configure `AWS_PROFILE`** — a função utiliza sua própria execution role (`alfabetizacao-streaming-consumer-role`).

## Autenticação GCP (somente para a fonte)

```bash
gcloud auth application-default login
gcloud config set project <projeto-gcp-de-billing>
```

No `.env`, preencha `GCP_BQ_BILLING_PROJECT`. A conta precisa ter acesso de leitura à fonte pública e o projeto de billing precisa estar configurado para uso do BigQuery.

## Comandos de validação

Execute a partir da raiz do repositório:

```bash
python -m scripts.check_aws_access
python -m scripts.check_gcp_bigquery_access
python -m pytest -q tests/unit
```

## Observação sobre reprodutibilidade

A pasta e os comandos são portáveis, mas a execução real na nuvem exige:
- credenciais individuais configuradas (`aws login` + `gcloud auth application-default login`);
- recursos compartilhados da AWS já criados em `us-east-2`;
- permissões IAM correspondentes;
- projeto GCP de billing para consultas ao BigQuery;
- consultas SQL com schema validado.

Não há como eliminar esses pré-requisitos apenas com o Git clone.
