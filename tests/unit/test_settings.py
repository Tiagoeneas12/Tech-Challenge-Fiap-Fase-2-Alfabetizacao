"""
Módulo: test_settings.py

Descrição:
    Testes unitários das configurações e validações de ambiente em Settings
    (Batch, Producer SQS e Streaming Consumer), sem acesso real à nuvem.

Autor: Thelson Davidy Laureano Fernandes
Data de criação/atualização: 31/12/2026
Versão: 1.0
"""

import pytest

from main.config.settings import Settings


def test_producer_only_needs_source_queue(monkeypatch):
    for key in ("AWS_S3_BUCKET", "DYNAMODB_IDEMPOTENCY_TABLE", "SQS_DEAD_LETTER_QUEUE_URL"):
        monkeypatch.delenv(key, raising=False)
    monkeypatch.setenv("AWS_REGION", "us-east-2")
    monkeypatch.setenv("SQS_QUEUE_URL", "https://sqs.us-east-2.amazonaws.com/123456789012/events")
    settings = Settings.from_env()
    settings.validate_producer()
    with pytest.raises(ValueError, match="AWS_S3_BUCKET"):
        settings.validate_streaming()


def test_settings_reads_defaults_without_credentials(monkeypatch):
    monkeypatch.delenv("GCP_BQ_SOURCE_PROJECT", raising=False)
    settings = Settings.from_env()
    assert settings.aws_region
    assert settings.s3_prefix
    assert settings.gcp_bq_source_project == "basedosdados"


def test_batch_validation_reports_missing_configuration():
    settings = Settings(
        aws_region="us-east-1",
        aws_profile=None,
        s3_bucket="",
        s3_prefix="project",
        gcp_bq_billing_project="",
        gcp_bq_source_project="basedosdados",
        gcp_bq_dataset="br_inep_avaliacao_alfabetizacao",
        sqs_queue_url="",
        dynamodb_idempotency_table="table",
        sqs_dead_letter_queue_url="",
        athena_workgroup="primary",
        athena_database="default",
        athena_results_s3_uri="",
    )
    try:
        settings.validate_batch()
    except ValueError as exc:
        assert "AWS_S3_BUCKET" in str(exc)
        assert "GCP_BQ_BILLING_PROJECT" in str(exc)
    else:
        raise AssertionError("Era esperado erro de configuração.")
