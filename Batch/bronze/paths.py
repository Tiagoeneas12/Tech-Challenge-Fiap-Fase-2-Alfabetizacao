"""Padrões de caminhos S3 da Bronze. Único lugar onde esse caminho é montado."""

from datetime import UTC, datetime


def bronze_table_prefix(base_prefix: str, table_name: str) -> str:
    """Pasta da tabela na Bronze, sem execução (usada como LOCATION no Athena)."""
    return f"{base_prefix.strip('/')}/bronze/oficial/{table_name}/"


def bronze_object_prefix(
    base_prefix: str,
    table_name: str,
    run_id: str,
    ingestion_date: str | None = None,
) -> str:
    """Pasta de uma execução: cada carga ganha a sua, e nada é sobrescrito."""
    if ingestion_date is None:
        ingestion_date = datetime.now(UTC).date().isoformat()
    return (
        f"{bronze_table_prefix(base_prefix, table_name)}"
        f"ingestion_date={ingestion_date}/run_id={run_id}/"
    )
