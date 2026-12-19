from Batch.bronze.paths import bronze_object_prefix


def test_bronze_prefix_contains_table_run_and_partition():
    prefix = bronze_object_prefix("lake", "municipio", "run-001")
    assert "bronze/oficial/municipio/" in prefix
    assert "run_id=run-001" in prefix
    assert "ingestion_date=" in prefix
