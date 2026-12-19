"""Leitura da fonte pública BigQuery no GCP e envio dos dados ao S3 na AWS."""

from datetime import UTC, datetime
from io import BytesIO

import pandas as pd
from google.cloud import bigquery

from main.aws.clients import aws_client
from main.config.settings import Settings


def create_bigquery_client(settings: Settings) -> bigquery.Client:
    """Cria cliente BigQuery usando Application Default Credentials (ADC)."""
    if not settings.gcp_bq_billing_project:
        raise ValueError("Defina GCP_BQ_BILLING_PROJECT no arquivo .env.")
    return bigquery.Client(project=settings.gcp_bq_billing_project)


def estimate_query_bytes(sql: str, settings: Settings) -> int:
    """Executa dry run no BigQuery para estimar bytes processados, sem ler os dados."""
    client = create_bigquery_client(settings)
    job_config = bigquery.QueryJobConfig(
        dry_run=True,
        use_query_cache=False,
    )
    query_job = client.query(sql, job_config=job_config)
    return int(query_job.total_bytes_processed or 0)


def export_query_pages_to_s3(
    sql: str,
    table_name: str,
    settings: Settings,
    run_id: str,
    page_size: int = 50_000,
) -> dict:
    """
    Consulta o BigQuery em páginas e grava cada página em Parquet no S3.

    O schema/SQL precisa ser revisado antes da execução. Evite SELECT *,
    principalmente na tabela de microdados de alunos.
    """
    settings.validate_batch()
    if page_size < 1:
        raise ValueError("page_size deve ser maior que zero.")

    client = create_bigquery_client(settings)
    query_job = client.query(sql)
    row_iterator = query_job.result(page_size=page_size)
    s3 = aws_client("s3")

    count = 0
    part_number = 0
    ingestion_date = datetime.now(UTC).date().isoformat()

    for page in row_iterator.pages:
        records = [dict(row.items()) for row in page]
        if not records:
            continue

        frame = pd.DataFrame.from_records(records)
        buffer = BytesIO()
        frame.to_parquet(buffer, index=False, compression="snappy")
        buffer.seek(0)

        key = (
            f"{settings.s3_prefix}/bronze/oficial/{table_name}/"
            f"ingestion_date={ingestion_date}/run_id={run_id}/"
            f"part-{part_number:05d}.parquet"
        )
        s3.put_object(
            Bucket=settings.s3_bucket,
            Key=key,
            Body=buffer.getvalue(),
            ContentType="application/octet-stream",
        )
        count += len(frame)
        part_number += 1

    return {
        "table": table_name,
        "rows_uploaded": count,
        "parts_uploaded": part_number,
        "bigquery_job_id": query_job.job_id,
        "bigquery_bytes_processed": query_job.total_bytes_processed,
        "bigquery_bytes_billed": query_job.total_bytes_billed,
    }
