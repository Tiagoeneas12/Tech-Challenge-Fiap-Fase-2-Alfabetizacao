"""Padrões de caminhos S3 para preservar o histórico Bronze."""

from datetime import date


def bronze_object_prefix(base_prefix: str, table_name: str, run_id: str) -> str:
    return (
        f"{base_prefix.rstrip('/')}/bronze/oficial/{table_name}/"
        f"ingestion_date={date.today().isoformat()}/run_id={run_id}/"
    )
