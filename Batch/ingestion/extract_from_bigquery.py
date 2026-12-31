"""Extrai as tabelas da Base dos Dados no GCP e grava os arquivos na Bronze S3."""

import time
from pathlib import Path

from Batch.bronze.register_tables import refresh_partitions
from Batch.ingestion.table_registry import REQUIRED_TABLES
from main.config.settings import Settings
from main.gcp.bigquery_source import estimate_query_bytes, export_query_pages_to_s3
from main.monitoring.run_metrics import persist_run_metric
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


def ingest_table(table_name: str, settings: Settings, run_id: str) -> dict:
    """Mede a consulta com dry run, recusa se passar do limite e só então exporta."""
    sql = load_sql(table_name)
    estimated_bytes = estimate_query_bytes(sql, settings)
    print(f"{table_name}: dry run estimou {estimated_bytes} bytes")
    if estimated_bytes > settings.batch_max_bytes_billed:
        raise ValueError(
            f"{table_name}: a consulta leria {estimated_bytes} bytes, acima do limite "
            f"BATCH_MAX_BYTES_BILLED={settings.batch_max_bytes_billed}. Nada foi executado."
        )
    result = export_query_pages_to_s3(
        sql=sql,
        table_name=table_name,
        settings=settings,
        run_id=run_id,
        page_size=settings.batch_page_size,
        max_bytes_billed=settings.batch_max_bytes_billed,
    )
    return {**result, "estimated_bytes": estimated_bytes}


def run_extraction(tables: tuple[str, ...] = REQUIRED_TABLES) -> list[dict]:
    """Executa as tabelas em sequência e registra cada etapa em ops/pipeline_runs no S3."""
    settings = Settings.from_env()
    settings.validate_batch()

    run_id = new_run_id("batch")
    results = []

    for table_name in tables:
        step = f"bronze_ingest_{table_name}"
        started = time.monotonic()
        try:
            result = ingest_table(table_name, settings, run_id)
        except Exception as exc:
            persist_run_metric(
                settings,
                {
                    "run_id": run_id,
                    "step": step,
                    "status": "failed",
                    "error": str(exc),
                    "duration_s": round(time.monotonic() - started, 2),
                },
            )
            raise
        metric = {
            **result,
            "step": step,
            "status": "success",
            "duration_s": round(time.monotonic() - started, 2),
        }
        persist_run_metric(settings, metric)
        results.append(metric)
        print(metric)

    # Sem isso, o Athena não enxerga a carga nova até alguém registrar as partições.
    if settings.athena_results_s3_uri:
        refresh_partitions(settings, tables)

    return results


if __name__ == "__main__":
    run_extraction()
