
"""
Módulo: settings.py

Descrição:
    Centraliza as configurações do projeto, permitindo que os serviços
    AWS e GCP sejam configurados por variáveis de ambiente.

    As configurações são carregadas do arquivo .env, quando disponível,
    e podem ser utilizadas pelos diferentes módulos do projeto.

Autor: Tiago Eneas Antunes e equipe
Data de atualização: 29/12/2026
Versão: 1.1
"""

import os
from dataclasses import dataclass
from pathlib import Path

from dotenv import load_dotenv

# ============================================================
# CONFIGURAÇÃO DO AMBIENTE
# ============================================================

# Identifica a raiz do projeto.
PROJECT_ROOT = Path(__file__).resolve().parents[2]

# Carrega as variáveis do arquivo .env sem sobrescrever
# variáveis que já estejam configuradas no ambiente.
load_dotenv(dotenv_path=PROJECT_ROOT / ".env", override=False)


# ============================================================
# CLASSE DE CONFIGURAÇÕES
# ============================================================


@dataclass(frozen=True)
class Settings:
    """
    Reúne as configurações utilizadas pelos módulos do projeto.

    Os valores são carregados por meio de variáveis de ambiente,
    evitando deixar configurações específicas do ambiente diretamente
    no código-fonte.
    """

    # --------------------------------------------------------
    # CONFIGURAÇÕES AWS
    # --------------------------------------------------------

    aws_region: str
    aws_profile: str | None

    # --------------------------------------------------------
    # CONFIGURAÇÕES AMAZON S3
    # --------------------------------------------------------

    s3_bucket: str
    s3_prefix: str

    # --------------------------------------------------------
    # CONFIGURAÇÕES GCP E BIGQUERY
    # --------------------------------------------------------

    gcp_bq_billing_project: str
    gcp_bq_source_project: str
    gcp_bq_dataset: str

    # --------------------------------------------------------
    # CONFIGURAÇÕES DE MENSAGERIA
    # --------------------------------------------------------

    # Mantido temporariamente durante a migração de Kinesis
    # para SQS, para evitar quebrar módulos que ainda o utilizem.
    kinesis_stream_name: str

    # Nome da tabela utilizada no controle de idempotência.
    dynamodb_idempotency_table: str

    # URL da fila de mensagens inválidas (Dead Letter Queue).
    sqs_dead_letter_queue_url: str

    # --------------------------------------------------------
    # CONFIGURAÇÕES AMAZON ATHENA
    # --------------------------------------------------------

    athena_workgroup: str
    athena_database: str
    athena_results_s3_uri: str

    # --------------------------------------------------------
    # CONFIGURAÇÃO DA FILA PRINCIPAL SQS
    # --------------------------------------------------------

    # Valor padrão vazio para manter compatibilidade com
    # testes e módulos que instanciam Settings diretamente.
    sqs_queue_url: str = ""

    @classmethod
    def from_env(cls) -> "Settings":
        """
        Carrega as configurações a partir das variáveis de ambiente.

        As credenciais AWS não são armazenadas diretamente no .env.
        A autenticação utiliza a cadeia padrão de credenciais do Boto3,
        podendo utilizar perfil local, SSO ou IAM Role.
        """

        # Recupera o perfil AWS, caso esteja configurado.
        profile = os.getenv("AWS_PROFILE", "").strip() or None

        return cls(
            # ------------------------------------------------
            # AWS
            # ------------------------------------------------

            aws_region=os.getenv(
                "AWS_REGION", "us-east-1"
            ).strip(),

            aws_profile=profile,

            # ------------------------------------------------
            # AMAZON S3
            # ------------------------------------------------

            s3_bucket=os.getenv(
                "AWS_S3_BUCKET", ""
            ).strip(),

            s3_prefix=os.getenv(
                "AWS_S3_PREFIX",
                "tech-challenge-alfabetizacao",
            ).strip("/"),

            # ------------------------------------------------
            # GCP E BIGQUERY
            # ------------------------------------------------

            gcp_bq_billing_project=os.getenv(
                "GCP_BQ_BILLING_PROJECT", ""
            ).strip(),

            gcp_bq_source_project=os.getenv(
                "GCP_BQ_SOURCE_PROJECT", "basedosdados"
            ).strip(),

            gcp_bq_dataset=os.getenv(
                "GCP_BQ_DATASET",
                "br_inep_avaliacao_alfabetizacao",
            ).strip(),

            # ------------------------------------------------
            # MENSAGERIA
            # ------------------------------------------------

            # Mantido temporariamente para compatibilidade.
            kinesis_stream_name=os.getenv(
                "KINESIS_STREAM_NAME",
                "alfabetizacao-events",
            ).strip(),

            dynamodb_idempotency_table=os.getenv(
                "DYNAMODB_IDEMPOTENCY_TABLE",
                "alfabetizacao-processed-events",
            ).strip(),

            sqs_dead_letter_queue_url=os.getenv(
                "SQS_DEAD_LETTER_QUEUE_URL", ""
            ).strip(),

            # ------------------------------------------------
            # AMAZON ATHENA
            # ------------------------------------------------

            athena_workgroup=os.getenv(
                "ATHENA_WORKGROUP", "primary"
            ).strip(),

            athena_database=os.getenv(
                "ATHENA_DATABASE", "alfabetizacao_bronze"
            ).strip(),

            athena_results_s3_uri=os.getenv(
                "ATHENA_RESULTS_S3_URI", ""
            ).strip(),

            # ------------------------------------------------
            # AMAZON SQS
            # ------------------------------------------------

            # URL da fila principal utilizada pelo Producer.
            sqs_queue_url=os.getenv(
                "SQS_QUEUE_URL", ""
            ).strip(),
        )

    # ========================================================
    # VALIDAÇÕES DAS CONFIGURAÇÕES
    # ========================================================

    def validate_sqs(self) -> None:
        """
        Verifica se a URL da fila principal do SQS foi configurada.

        Deve ser chamada antes de iniciar a publicação de eventos.
        """

        if not self.sqs_queue_url:
            raise ValueError(
                "Preencha no arquivo .env a variável obrigatória: "
                "SQS_QUEUE_URL"
            )

    def validate_batch(self) -> None:
        """
        Verifica as configurações obrigatórias da ingestão Batch.
        """

        missing = []

        if not self.s3_bucket:
            missing.append("AWS_S3_BUCKET")

        if not self.gcp_bq_billing_project:
            missing.append("GCP_BQ_BILLING_PROJECT")

        if missing:
            raise ValueError(
                "Preencha no arquivo .env as variáveis obrigatórias: "
                + ", ".join(missing)
            )

    def validate_athena(self) -> None:
        """
        Verifica se o destino dos resultados do Athena está configurado.
        """

        if not self.athena_results_s3_uri.startswith("s3://"):
            raise ValueError(
                "ATHENA_RESULTS_S3_URI precisa apontar para um prefixo S3, "
                "por exemplo s3://meu-bucket/athena-results/."
            )
