"""
Módulo: process_event.py

Descrição:
    Orquestra o consumo incremental de eventos do Streaming na AWS Lambda:
        1. Preserva o payload bruto recebido na camada Bronze (append-only no S3).
        2. Valida e normaliza o contrato do evento (formato plano e aninhado).
        3. Controla deduplicação e conflitos de payload via Amazon DynamoDB.
        4. Roteia eventos inválidos ou conflitantes para a fila SQS DLQ.
        5. Persiste eventos válidos na camada Silver com origem = 'simulado'.
        6. Mede latência real (latencia_ms) e persiste métricas em ops/pipeline_runs/.

Autor: Thelson Davidy Laureano Fernandes
Data de criação/atualização: 31/12/2026
Versão: 1.0
"""

import json
import logging
import time
from datetime import UTC, datetime

from main.config.settings import Settings
from main.monitoring.run_metrics import persist_run_metric
from Streaming.consumer.dead_letter import send_to_dead_letter
from Streaming.consumer.idempotency import complete_event, reserve_event
from Streaming.consumer.storage import write_event_to_s3
from Streaming.consumer.validate_event import normalize_event

logger = logging.getLogger(__name__)


def _reject_constant(value: str):
    raise ValueError(f"Número JSON inválido: {value}")


def process_event(
    event: dict | str, settings: Settings, run_id: str, message_id: str | None = None
) -> str:
    started = time.monotonic()
    received = datetime.now(UTC)
    metric = {
        "run_id": run_id,
        "step": "streaming_consumer",
        "message_id": message_id,
        "ingerido_em": received.isoformat(),
        "rows_in": 1,
        "rows_out": 0,
        "status": "failed",
    }
    try:
        raw = write_event_to_s3(event, settings, "bronze", received)
        metric["raw_s3_key"] = raw
        try:
            data = (
                json.loads(event, parse_constant=_reject_constant)
                if isinstance(event, str)
                else event
            )
            normalized = normalize_event(data)
        except (ValueError, OverflowError, RecursionError) as exc:
            reason = str(exc)[:500]
            send_to_dead_letter(event, reason, settings, raw, message_id)
            metric.update(status="rejected", reason=reason)
        else:
            metric["event_id"] = normalized["event_id"]
            produced = datetime.fromisoformat(normalized["produzido_em"])
            latency = round((received - produced).total_seconds() * 1000)
            metric.update(latencia_ms=latency, clock_skew=latency < 0)
            item = reserve_event(data, received.isoformat(), settings)
            if item["state"] == "conflict":
                reason = "event_id já registrado com outro conteúdo ou registro legado."
                send_to_dead_letter(event, reason, settings, raw, message_id)
                metric.update(status="rejected", reason=reason)
            elif item["state"] == "done":
                metric["status"] = "duplicate"
            else:
                # Uma reentrega pendente usa o instante e a chave da primeira tentativa.
                first = datetime.fromisoformat(item["received"])
                normalized.update(
                    ingerido_em=item["received"],
                    latencia_ms=round((first - produced).total_seconds() * 1000),
                )
                key = write_event_to_s3(normalized, settings, "silver", first)
                if complete_event(item, settings):
                    metric.update(status="processed", rows_out=1, silver_s3_key=key)
                else:
                    metric["status"] = "duplicate"
    except Exception as exc:
        metric["error"] = type(exc).__name__
        raise
    finally:
        metric["duration_ms"] = round((time.monotonic() - started) * 1000, 2)
        logger.info(json.dumps(metric))
        persist_run_metric(settings, metric)
    return metric["status"]
