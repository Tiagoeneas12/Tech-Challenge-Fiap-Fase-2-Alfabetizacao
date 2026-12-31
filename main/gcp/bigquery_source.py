"""Leitura da fonte pública BigQuery no GCP e envio dos dados ao S3 na AWS."""

from datetime import UTC, datetime
from io import BytesIO

import pyarrow as pa
import pyarrow.parquet as pq
from google.cloud import bigquery

from Batch.bronze.paths import bronze_object_prefix
from main.aws.clients import aws_client
from main.config.settings import Settings

SOURCE_SYSTEM = "basedosdados_bigquery"

# Tipos do BigQuery -> tipos do Parquet (Arrow). Manter o tipo original é o que impede,
# por exemplo, que uma coluna inteira com valores vazios vire decimal (2024 -> 2024.0).
BIGQUERY_TO_ARROW = {
    "INTEGER": pa.int64(),
    "INT64": pa.int64(),
    "FLOAT": pa.float64(),
    "FLOAT64": pa.float64(),
    "STRING": pa.string(),
    "BOOLEAN": pa.bool_(),
    "BOOL": pa.bool_(),
    "DATE": pa.date32(),
    "TIMESTAMP": pa.timestamp("us", tz="UTC"),
}


def arrow_schema_from_bigquery(bq_schema) -> pa.Schema:
    """Converte o schema da consulta BigQuery em schema Arrow, coluna por coluna."""
    fields = []
    for field in bq_schema:
        if field.field_type not in BIGQUERY_TO_ARROW:
            raise ValueError(
                f"Tipo {field.field_type} da coluna {field.name} não está mapeado."
            )
        fields.append(pa.field(field.name, BIGQUERY_TO_ARROW[field.field_type]))
    return pa.schema(fields)


def add_control_columns(
    table: pa.Table, ingested_at: datetime, table_name: str
) -> pa.Table:
    """Acrescenta as colunas técnicas do contrato (docs/data-contracts.md).

    O run_id não entra no Parquet: ele fica só no caminho do S3
    (run_id=<id>/), que o Athena lê como partição.
    """
    rows = table.num_rows
    table = table.append_column(
        "ingested_at",
        pa.array([ingested_at] * rows, pa.timestamp("us", tz="UTC")),
    )
    table = table.append_column(
        "source_system", pa.array([SOURCE_SYSTEM] * rows, pa.string())
    )
    table = table.append_column(
        "source_table", pa.array([table_name] * rows, pa.string())
    )
    return table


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
    max_bytes_billed: int | None = None,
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
    # Trava de custo no próprio BigQuery: se a consulta passar do limite, ela é recusada
    # antes de cobrar qualquer byte.
    job_config = bigquery.QueryJobConfig(maximum_bytes_billed=max_bytes_billed)
    query_job = client.query(sql, job_config=job_config)
    row_iterator = query_job.result(page_size=page_size)
    source_schema = arrow_schema_from_bigquery(row_iterator.schema)
    s3 = aws_client("s3")

    count = 0
    part_number = 0
    ingested_at = datetime.now(UTC)
    ingestion_date = ingested_at.date().isoformat()

    for page in row_iterator.pages:
        records = [dict(row.items()) for row in page]
        if not records:
            continue

        table = pa.Table.from_pylist(records, schema=source_schema)
        table = add_control_columns(table, ingested_at, table_name)
        buffer = BytesIO()
        pq.write_table(table, buffer, compression="snappy")
        buffer.seek(0)

        key = (
            bronze_object_prefix(settings.s3_prefix, table_name, run_id, ingestion_date)
            + f"part-{part_number:05d}.parquet"
        )
        s3.put_object(
            Bucket=settings.s3_bucket,
            Key=key,
            Body=buffer.getvalue(),
            ContentType="application/octet-stream",
        )
        count += table.num_rows
        part_number += 1

    return {
        "table": table_name,
        "rows_uploaded": count,
        "parts_uploaded": part_number,
        "bigquery_job_id": query_job.job_id,
        "bigquery_bytes_processed": query_job.total_bytes_processed,
        "bigquery_bytes_billed": query_job.total_bytes_billed,
        "ingested_at": ingested_at.isoformat(),
        "run_id": run_id,
    }
