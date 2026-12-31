from datetime import UTC, datetime

import pyarrow as pa
from google.cloud import bigquery

from main.gcp.bigquery_source import add_control_columns, arrow_schema_from_bigquery


def test_inteiro_com_vazio_continua_inteiro():
    schema = arrow_schema_from_bigquery(
        [
            bigquery.SchemaField("ano", "INT64"),
            bigquery.SchemaField("nivel_alfabetizacao", "INT64"),
            bigquery.SchemaField("taxa_alfabetizacao", "FLOAT64"),
        ]
    )
    records = [
        {"ano": 2024, "nivel_alfabetizacao": None, "taxa_alfabetizacao": 55.1},
        {"ano": 2024, "nivel_alfabetizacao": 3, "taxa_alfabetizacao": None},
    ]
    table = pa.Table.from_pylist(records, schema=schema)
    assert table.schema.field("nivel_alfabetizacao").type == pa.int64()
    assert table.column("nivel_alfabetizacao").to_pylist() == [None, 3]


def test_colunas_de_controle_sao_acrescentadas_sem_run_id():
    table = pa.table({"ano": pa.array([2023, 2024], pa.int64())})
    momento = datetime(2026, 12, 29, 12, 0, tzinfo=UTC)
    result = add_control_columns(table, momento, "uf")
    assert result.column_names == [
        "ano",
        "ingested_at",
        "source_system",
        "source_table",
    ]
    # run_id é partição (fica no caminho do S3), não coluna do arquivo
    assert "run_id" not in result.column_names
    assert result.column("source_table").to_pylist() == ["uf", "uf"]
    assert result.column("source_system").to_pylist()[0] == "basedosdados_bigquery"
    assert result.column("ingested_at").to_pylist()[0] == momento
