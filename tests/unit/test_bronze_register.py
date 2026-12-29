from dataclasses import replace

from Batch.bronze.paths import bronze_object_prefix, bronze_table_prefix
from Batch.bronze.register_tables import ddl_files, render_sql
from Batch.ingestion.table_registry import REQUIRED_TABLES
from main.config.settings import Settings


def _settings() -> Settings:
    return replace(
        Settings.from_env(),
        s3_bucket="meu-bucket",
        s3_prefix="projeto",
        athena_database="banco_bronze",
    )


def test_existe_um_ddl_para_o_banco_e_para_cada_tabela():
    nomes = [f.stem.split("_", 1)[1] for f in ddl_files()]
    assert nomes[0] == "create_database"
    assert sorted(nomes[1:]) == sorted(REQUIRED_TABLES)


def test_ddl_aponta_para_a_mesma_pasta_da_ingestao():
    settings = _settings()
    for sql_file in ddl_files()[1:]:
        tabela = sql_file.stem.split("_", 1)[1]
        sql = render_sql(sql_file.read_text(encoding="utf-8"), settings)
        assert "${" not in sql
        assert f"banco_bronze.{tabela} (" in sql
        assert f"s3://meu-bucket/{bronze_table_prefix('projeto', tabela)}" in sql
        assert "PARTITIONED BY (ingestion_date string, run_id string)" in sql


def test_pasta_da_execucao_fica_dentro_da_pasta_da_tabela():
    prefixo = bronze_object_prefix("projeto", "uf", "run-1", "2026-12-29")
    assert prefixo == (
        "projeto/bronze/oficial/uf/ingestion_date=2026-12-29/run_id=run-1/"
    )
