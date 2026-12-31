from dataclasses import replace

import pytest

import Batch.ingestion.extract_from_bigquery as extract
from main.config.settings import Settings

BASE = Settings.from_env()


def _settings() -> Settings:
    return replace(
        BASE,
        s3_bucket="meu-bucket",
        gcp_bq_billing_project="meu-projeto",
        athena_results_s3_uri="",
        batch_max_bytes_billed=1_000,
    )


def test_consulta_acima_do_limite_nao_e_executada(monkeypatch):
    exportou, metricas = [], []
    monkeypatch.setattr(extract.Settings, "from_env", classmethod(lambda cls: _settings()))
    monkeypatch.setattr(extract, "estimate_query_bytes", lambda sql, s: 5_000)
    monkeypatch.setattr(extract, "export_query_pages_to_s3", lambda **k: exportou.append(k))
    monkeypatch.setattr(extract, "persist_run_metric", lambda s, m: metricas.append(m))

    with pytest.raises(ValueError, match="acima do limite"):
        extract.run_extraction(tables=("uf",))

    assert exportou == []
    assert metricas[0]["status"] == "failed"
    assert metricas[0]["step"] == "bronze_ingest_uf"


def test_carga_dentro_do_limite_registra_sucesso(monkeypatch):
    metricas = []
    monkeypatch.setattr(extract.Settings, "from_env", classmethod(lambda cls: _settings()))
    monkeypatch.setattr(extract, "estimate_query_bytes", lambda sql, s: 500)
    monkeypatch.setattr(
        extract,
        "export_query_pages_to_s3",
        lambda **k: {"table": k["table_name"], "rows_uploaded": 80, "run_id": k["run_id"]},
    )
    monkeypatch.setattr(extract, "persist_run_metric", lambda s, m: metricas.append(m))

    resultados = extract.run_extraction(tables=("uf",))

    assert resultados[0]["rows_uploaded"] == 80
    assert resultados[0]["estimated_bytes"] == 500
    assert metricas[0]["status"] == "success"
