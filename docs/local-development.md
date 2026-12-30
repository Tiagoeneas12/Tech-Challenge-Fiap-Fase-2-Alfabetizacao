# Desenvolvimento em máquinas diferentes

## Requisitos comuns

- Python 3.11 ou 3.12.
- Git.
- AWS CLI v2.
- Google Cloud CLI (gcloud).
- VS Code é recomendado, mas não obrigatório.

## Configuração por pessoa

1. Clonar o mesmo repositório.
2. Criar um ambiente virtual local.
3. Instalar `requirements.txt` e `requirements-dev.txt`.
4. Copiar `.env.example` para `.env` e preencher somente identificadores e configurações não secretas.
5. Fazer o login na AWS com o perfil local (aws login).
6. Configurar Google ADC para consultar BigQuery.
7. Executar testes unitários.

O `.env` nunca deve ser enviado ao Git. Cada membro tem seu próprio perfil AWS e projeto GCP de billing, mas deve usar o mesmo bucket, região, databases, stream e tabelas do projeto compartilhado.

## Windows PowerShell

```powershell
git clone <URL_DO_REPOSITORIO>
cd tech-challenge-alfabetizacao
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
cd tech-challenge-alfabetizacao
python3.12 -m venv .venv
source .venv/bin/activate
python -m pip install --upgrade pip
pip install -r requirements.txt
pip install -r requirements-dev.txt
cp .env.example .env
```

## Autenticação AWS

A conta do projeto não tem SSO (indisponível no plano gratuito). Cada integrante usa o próprio usuário com o `aws login` do AWS CLI v2:

```bash
aws login --profile tech-challenge --region us-east-2
aws sts get-caller-identity --profile tech-challenge
```

O comando abre o navegador para o login. A sessão é temporária: quando expirar, rode o `aws login` de novo. O Python só usa essa sessão com o pacote `botocore[crt]`, que já está no `requirements.txt`.

No `.env`, configure `AWS_PROFILE=tech-challenge` e `AWS_REGION=us-east-2` (a região da conta; outras regiões são bloqueadas). Em Lambda, remova `AWS_PROFILE` e use a execution role.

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
- credenciais individuais configuradas;
- recursos compartilhados da AWS já criados;
- permissões IAM correspondentes;
- projeto GCP de billing para consultas ao BigQuery;
- consultas SQL com schema validado.

Não há como eliminar esses pré-requisitos apenas com o Git clone.
