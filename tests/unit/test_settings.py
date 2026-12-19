from main.config.settings import Settings


def test_settings_reads_defaults_without_credentials():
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
        kinesis_stream_name="stream",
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
