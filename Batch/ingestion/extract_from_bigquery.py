"""Extrai as tabelas da Base dos Dados no GCP e grava os arquivos na Bronze S3."""

import os
from pathlib import Path

from Batch.ingestion.table_registry import REQUIRED_TABLES
from main.config.settings import Settings
from main.gcp.bigquery_source import export_query_pages_to_s3
from main.utils.run_id import new_run_id

QUERY_DIR = Path(__file__).resolve().parent / "queries"


def load_sql(table_name: str) -> str:
    """Lê uma consulta SQL do repositório e impede execução de templates incompletos."""
    sql_path = QUERY_DIR / f"{table_name}.sql"
    if not sql_path.is_file():
        raise FileNotFoundError(f"Consulta não encontrada: {sql_path.name}")

    sql = sql_path.read_text(encoding="utf-8").strip()
    if not sql or "TODO" in sql.upper() or "SELECT" not in sql.upper():
        raise ValueError(
            f"{sql_path.name} ainda é um template. "
            "Confira as colunas/tipos, estime o custo e remova TODO antes de executar."
        )
    return sql


def run_extraction(tables: tuple[str, ...] = REQUIRED_TABLES) -> list[dict]:
    """Executa as consultas em sequência e retorna os resultados por tabela."""
    settings = Settings.from_env()
    settings.validate_batch()
    page_size = int(os.getenv("BATCH_PAGE_SIZE", "50000"))
    if page_size < 1:
        raise ValueError("BATCH_PAGE_SIZE deve ser maior que zero.")

    run_id = new_run_id("batch")
    results = []

    for table_name in tables:
        sql = load_sql(table_name)
        result = export_query_pages_to_s3(
            sql=sql,
            table_name=table_name,
            settings=settings,
            run_id=run_id,
            page_size=page_size,
        )
        results.append(result)
        print(result)

    return results


if __name__ == "__main__":
    run_extraction()
