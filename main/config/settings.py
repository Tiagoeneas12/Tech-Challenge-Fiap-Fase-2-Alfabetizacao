"""
Módulo: settings.py

Descrição:
    Centraliza o carregamento e a validação das variáveis de ambiente da
    pipeline híbrida (AWS + GCP), incluindo validações específicas para
    Batch, Athena, Producer e Streaming Consumer via Amazon SQS Standard.

Autor: Thelson Davidy Laureano Fernandes
Data de criação/atualização: 31/12/2026
Versão: 1.0
"""

import os
from dataclasses import dataclass
from pathlib import Path

from dotenv import load_dotenv

PROJECT_ROOT = Path(__file__).resolve().parents[2]
load_dotenv(dotenv_path=PROJECT_ROOT / ".env", override=False)


@dataclass(frozen=True)
class Settings:
    aws_region: str
    aws_profile: str | None
    s3_bucket: str
    s3_prefix: str
    gcp_bq_billing_project: str
    gcp_bq_source_project: str
    gcp_bq_dataset: str
    sqs_queue_url: str
    dynamodb_idempotency_table: str
    sqs_dead_letter_queue_url: str
    athena_workgroup: str
    athena_database: str
    athena_results_s3_uri: str

    @classmethod
    def from_env(cls) -> "Settings":
        """Carrega configurações locais/env; credenciais não são lidas do .env."""
        profile = os.getenv("AWS_PROFILE", "").strip() or None
        return cls(
            aws_region=os.getenv("AWS_REGION", "us-east-1"),
            aws_profile=profile,
            s3_bucket=os.getenv("AWS_S3_BUCKET", "").strip(),
            s3_prefix=os.getenv(
                "AWS_S3_PREFIX", "tech-challenge-alfabetizacao"
            ).strip("/"),
            gcp_bq_billing_project=os.getenv(
                "GCP_BQ_BILLING_PROJECT", ""
            ).strip(),
            gcp_bq_source_project=os.getenv(
                "GCP_BQ_SOURCE_PROJECT", "basedosdados"
            ).strip(),
            gcp_bq_dataset=os.getenv(
                "GCP_BQ_DATASET", "br_inep_avaliacao_alfabetizacao"
            ).strip(),
            sqs_queue_url=os.getenv("SQS_QUEUE_URL", "").strip(),
            dynamodb_idempotency_table=os.getenv(
                "DYNAMODB_IDEMPOTENCY_TABLE",
                "alfabetizacao-processed-events",
            ).strip(),
            sqs_dead_letter_queue_url=os.getenv(
                "SQS_DEAD_LETTER_QUEUE_URL", ""
            ).strip(),
            athena_workgroup=os.getenv("ATHENA_WORKGROUP", "primary").strip(),
            athena_database=os.getenv(
                "ATHENA_DATABASE", "alfabetizacao_bronze"
            ).strip(),
            athena_results_s3_uri=os.getenv(
                "ATHENA_RESULTS_S3_URI", ""
            ).strip(),
        )

    def validate_producer(self) -> None:
        if not self.sqs_queue_url:
            raise ValueError("Configure SQS_QUEUE_URL")
        self._validate_queue(self.sqs_queue_url)

    def validate_streaming(self) -> None:
        required = {
            "AWS_S3_BUCKET": self.s3_bucket,
            "AWS_S3_PREFIX": self.s3_prefix,
            "DYNAMODB_IDEMPOTENCY_TABLE": self.dynamodb_idempotency_table,
            "SQS_QUEUE_URL": self.sqs_queue_url,
            "SQS_DEAD_LETTER_QUEUE_URL": self.sqs_dead_letter_queue_url,
        }
        missing = [key for key, value in required.items() if not value]
        if missing:
            raise ValueError("Configure " + ", ".join(missing))
        if self.sqs_queue_url.rstrip("/") == self.sqs_dead_letter_queue_url.rstrip("/"):
            raise ValueError("A fila de entrada e a DLQ precisam ser distintas.")
        self.validate_producer()
        self._validate_queue(self.sqs_dead_letter_queue_url)

    def _validate_queue(self, url: str) -> None:
        if not url.startswith(f"https://sqs.{self.aws_region}.amazonaws.com/"):
            raise ValueError("Confira a região das filas SQS e AWS_REGION.")
        if url.rstrip("/").endswith(".fifo"):
            raise ValueError("Use filas Standard para este projeto.")

    def validate_batch(self) -> None:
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
        if not self.athena_results_s3_uri.startswith("s3://"):
            raise ValueError(
                "ATHENA_RESULTS_S3_URI precisa apontar para um prefixo S3, "
                "por exemplo s3://meu-bucket/athena-results/."
            )
