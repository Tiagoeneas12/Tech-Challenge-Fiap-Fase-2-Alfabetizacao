"""Valida, deduplica e direciona um único evento recebido do Kinesis."""

import time
from datetime import UTC, datetime, timedelta

from main.config.settings import Settings
from main.monitoring.run_metrics import persist_run_metric
from Streaming.consumer.dead_letter import send_to_dead_letter
from Streaming.consumer.idempotency import register_event_once
from Streaming.consumer.storage import write_event_to_s3
from Streaming.consumer.validate_event import validate_event


def _parse_iso_timestamp(value: str) -> datetime:
    """Converte ISO-8601, aceitando sufixo Z."""
    normalized = value.replace("Z", "+00:00")
    parsed = datetime.fromisoformat(normalized)
    if parsed.tzinfo is None:
        raise ValueError("produzido_em precisa conter timezone.")
    return parsed.astimezone(UTC)


def process_event(event: dict, settings: Settings, run_id: str) -> str:
    started = time.monotonic()
    valid, reason = validate_event(event)

    if not valid:
        # Eventos rejeitados são enviados para a fila de dead-letter.
        send_to_dead_letter(event, reason or "Evento inválido", settings)
        status = "rejected"
        raw_key = None
    else:
        # Preserva a mensagem recebida na camada bruta, inclusive para auditoria.
        raw_key = write_event_to_s3(event, settings, "bronze")
        now = datetime.now(UTC)
        ttl = int((now + timedelta(days=30)).timestamp())
        is_new = register_event_once(event["event_id"], settings, ttl)

        if not is_new:
            status = "duplicate"
        else:
            produced_at = _parse_iso_timestamp(event["produzido_em"])
            event_with_metadata = {
                **event,
                "ingerido_em": now.isoformat(),
                "latencia_ms": max(
                    0,
                    int((now - produced_at).total_seconds() * 1000),
                ),
            }
            write_event_to_s3(event_with_metadata, settings, "silver")
            status = "processed"

    persist_run_metric(
        settings,
        {
            "run_id": run_id,
            "step": "streaming_consumer",
            "status": status,
            "raw_s3_key": raw_key,
            "duration_ms": round((time.monotonic() - started) * 1000, 2),
            "rows_in": 1,
            "rows_out": 1 if status == "processed" else 0,
        },
    )
    return status
