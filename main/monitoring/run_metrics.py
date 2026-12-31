"""
Módulo: run_metrics.py

Descrição:
    Persiste métricas operacionais append-only em formato JSON no Amazon S3
    (prefixo ops/pipeline_runs/, particionado por ano/mês/dia), acumulando
    o histórico de execuções do Batch e do Streaming para consulta no Athena.

Autor: Thelson Davidy Laureano Fernandes
Data de criação/atualização: 31/12/2026
Versão: 1.0
"""

import json
from datetime import UTC, datetime
from uuid import uuid4

from main.aws.clients import aws_client
from main.config.settings import Settings


def persist_run_metric(settings: Settings, metric: dict) -> str:
    """
    Grava um objeto JSON independente por etapa/execução.
    A tabela Athena/Glue para consulta histórica deve ser configurada depois.
    """
    if not settings.s3_bucket:
        raise ValueError("AWS_S3_BUCKET não configurado.")
    timestamp = datetime.now(UTC)
    run_id = metric.get("run_id", "run-unassigned")
    step = metric.get("step", "unknown")
    key = (
        f"{settings.s3_prefix}/ops/pipeline_runs/"
        f"year={timestamp:%Y}/month={timestamp:%m}/day={timestamp:%d}/"
        f"{run_id}-{step}-{timestamp:%H%M%S%f}-{uuid4().hex}.json"
    )
    aws_client("s3").put_object(
        Bucket=settings.s3_bucket,
        Key=key,
        Body=json.dumps(
            {**metric, "recorded_at": timestamp.isoformat()},
            default=str,
        ).encode("utf-8"),
        ContentType="application/json",
    )
    return key
