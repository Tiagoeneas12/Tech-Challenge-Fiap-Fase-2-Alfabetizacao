"""Registra as tabelas da Bronze no Glue Data Catalog pelo Athena.

Execute a partir da raiz do projeto:
    python -m Batch.bronze.register_tables

Usa DDL de tabela externa em vez de Glue Crawler: o schema já é conhecido (as consultas
de ingestão listam as colunas) e DDL no Athena não é cobrado, enquanto o Crawler cobra
por tempo de execução. Depois de cada carga, o MSCK REPAIR registra as novas pastas
de execução (ingestion_date/run_id) como partições.
"""

from dataclasses import replace
from pathlib import Path

from Batch.ingestion.table_registry import REQUIRED_TABLES
from main.aws.athena import execute_athena_query
from main.config.settings import Settings

SQL_DIR = Path(__file__).resolve().parents[1] / "sql" / "bronze"


def render_sql(sql: str, settings: Settings) -> str:
    """Troca os marcadores pelos valores do .env, para o SQL não depender de uma conta."""
    return (
        sql.replace("${database}", settings.athena_database)
        .replace("${bucket}", settings.s3_bucket)
        .replace("${prefix}", settings.s3_prefix.strip("/"))
    )


def ddl_files() -> list[Path]:
    """Arquivos de criação, em ordem: 00 é o banco, os demais são as tabelas."""
    return sorted(SQL_DIR.glob("[0-9][0-9]_*.sql"))


def register_tables() -> list[dict]:
    settings = Settings.from_env()
    settings.validate_athena()
    if not settings.s3_bucket:
        raise ValueError("Preencha AWS_S3_BUCKET no arquivo .env.")

    results = []
    for sql_file in ddl_files():
        sql = render_sql(sql_file.read_text(encoding="utf-8"), settings)
        # O banco ainda pode não existir na primeira execução: criar a partir do "default".
        run_settings = (
            replace(settings, athena_database="default")
            if sql_file.name.startswith("00_")
            else settings
        )
        result = execute_athena_query(sql, run_settings)
        results.append({"step": sql_file.name, **result})
        print(results[-1])

    results.extend(refresh_partitions(settings, REQUIRED_TABLES))
    return results


def refresh_partitions(settings: Settings, tables: tuple[str, ...]) -> list[dict]:
    """Registra no Athena as pastas de carga novas (ingestion_date/run_id) como partições."""
    results = []
    for table_name in tables:
        sql = f"MSCK REPAIR TABLE {settings.athena_database}.{table_name}"
        result = execute_athena_query(sql, settings)
        results.append({"step": f"partitions:{table_name}", **result})
        print(results[-1])
    return results


if __name__ == "__main__":
    register_tables()
