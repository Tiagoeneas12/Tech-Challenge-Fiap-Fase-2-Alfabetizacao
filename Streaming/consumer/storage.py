"""
Módulo: storage.py

Descrição:
    Responsável pela persistência dos eventos do Streaming no Amazon S3,
    particionados por data UTC (year/month/day):
        1. Camada Bronze: grava o corpo bruto por tentativa com UUID (append-only).
        2. Camada Silver: grava o evento validado e normalizado identificado por event_id.

Autor: Thelson Davidy Laureano Fernandes
Data de criação/atualização: 31/12/2026
Versão: 1.0
"""

import json
from datetime import UTC, datetime
from uuid import uuid4

from main.aws.clients import aws_client
from main.config.settings import Settings


def write_event_to_s3(
    event: dict | str, settings: Settings, layer: str, run_date: datetime | None = None
) -> str:
    current = run_date or datetime.now(UTC)
    identifier = event["event_id"] if layer == "silver" else uuid4()
    key = (
        f"{settings.s3_prefix}/{layer}/streaming/"
        f"year={current:%Y}/month={current:%m}/day={current:%d}/"
        f"{identifier}.json"
    )
    body = event if isinstance(event, str) else json.dumps(event, ensure_ascii=False)
    aws_client("s3").put_object(
        Bucket=settings.s3_bucket,
        Key=key,
        Body=body.encode("utf-8"),
        ContentType="application/json",
    )
    return key
