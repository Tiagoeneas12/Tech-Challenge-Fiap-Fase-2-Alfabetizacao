"""Configurações centralizadas e portáveis por ambiente."""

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
    kinesis_stream_name: str
    dynamodb_idempotency_table: str
    sqs_dead_letter_queue_url: str
    athena_workgroup: str
    athena_database: str
    athena_results_s3_uri: str
    batch_page_size: int = 50_000
    batch_max_bytes_billed: int = 1_000_000_000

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
            kinesis_stream_name=os.getenv(
                "KINESIS_STREAM_NAME", "alfabetizacao-events"
            ).strip(),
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
            batch_page_size=int(os.getenv("BATCH_PAGE_SIZE", "50000")),
            batch_max_bytes_billed=int(
                os.getenv("BATCH_MAX_BYTES_BILLED", "1000000000")
            ),
        )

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
        if self.batch_page_size < 1:
            raise ValueError("BATCH_PAGE_SIZE deve ser maior que zero.")
        if self.batch_max_bytes_billed < 1:
            raise ValueError("BATCH_MAX_BYTES_BILLED deve ser maior que zero.")

    def validate_athena(self) -> None:
        if not self.athena_results_s3_uri.startswith("s3://"):
            raise ValueError(
                "ATHENA_RESULTS_S3_URI precisa apontar para um prefixo S3, "
                "por exemplo s3://meu-bucket/athena-results/."
            )
