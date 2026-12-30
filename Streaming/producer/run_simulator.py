"""
Simulador do Producer de eventos de alfabetização.

Responsabilidades:
- Gerar eventos válidos, inválidos e duplicados.
- Publicar eventos no Amazon SQS.
- Registrar métricas de execução no Amazon S3.
- Publicar métricas operacionais no CloudWatch.

Autor: Tiago Eneas Antunes
Versão: 1.2
"""

from __future__ import annotations

import argparse
import json
import logging
import time
from typing import Any

from main.config.settings import Settings
from main.monitoring.cloudwatch import publish_metrics_batch
from main.monitoring.run_metrics import generate_run_id, persist_run_metric
from Streaming.messaging.sqs_client import get_sqs_client
from Streaming.producer.event_generator import generate_event_batch
from Streaming.producer.publish_events import publish_events

LOGGER = logging.getLogger(__name__)


def publish_operational_metrics(
    duration_ms: float,
    generated: int,
    published: int,
    failed: int,
) -> None:
    """Publica métricas agregadas do Producer no CloudWatch."""

    metrics = [
        {
            "name": "ProducerEventsGenerated",
            "value": generated,
            "unit": "Count",
        },
        {
            "name": "ProducerEventsPublished",
            "value": published,
            "unit": "Count",
        },
        {
            "name": "ProducerEventsFailed",
            "value": failed,
            "unit": "Count",
        },
        {
            "name": "ProducerDurationMs",
            "value": duration_ms,
            "unit": "Milliseconds",
        },
    ]

    # O cloudwatch.py espera dimensões como Mapping[str, str],
    # e não como uma lista de objetos Name/Value.
    dimensions = {
        "Pipeline": "Streaming",
        "Component": "Producer",
    }

    publish_metrics_batch(
        metrics,
        default_dimensions=dimensions,
    )


def run_simulator(
    settings: Settings,
    valid_count: int = 10,
    invalid_count: int = 0,
    duplicate_count: int = 0,
    seed: int = 42,
    dry_run: bool = False,
) -> dict[str, Any]:
    """Executa a geração, publicação e observabilidade do Producer."""

    run_id = generate_run_id()
    started_at = time.perf_counter()

    # Gera o lote utilizando a função já implementada no event_generator.
    events = generate_event_batch(
        quantidade_validos=valid_count,
        quantidade_invalidos=invalid_count,
        quantidade_duplicados=duplicate_count,
        seed=seed,
    )

    total_generated = len(events)

    if total_generated == 0:
        raise ValueError("A simulação precisa gerar pelo menos um evento.")

    published = 0
    failed = 0
    publication_result = {}
    error_message = None

    if dry_run:
        status = "dry_run"
    else:
        try:
            settings.validate_sqs()

            sqs_client = get_sqs_client()

            # Publica os eventos em lotes no SQS.
            publication_result = publish_events(
                eventos=events,
                queue_url=settings.sqs_queue_url,
                sqs_client=sqs_client,
            )

            published = publication_result["published"]
            failed = publication_result["failed"]

            status = "success" if failed == 0 else "partial_failure"

        except Exception as exc:
            status = "failure"
            error_message = str(exc)
            LOGGER.exception("Erro durante a publicação no SQS.")

    duration_ms = round(
        (time.perf_counter() - started_at) * 1000,
        2,
    )

    # Consolida os resultados da execução.
    metric = {
        "run_id": run_id,
        "pipeline": "streaming",
        "step": "streaming_producer",
        "status": status,
        "duration_ms": duration_ms,
        "rows_in": total_generated,
        "rows_out": published,
        "events_generated": total_generated,
        "events_valid": valid_count,
        "events_invalid": invalid_count,
        "events_duplicated": duplicate_count,
        "events_published": published,
        "events_failed": failed,
        "seed": seed,
        "error_message": error_message,
    }

    observability_errors = []

    # O dry-run não acessa nenhum serviço AWS.
    if not dry_run:
        # Publicação de métricas no CloudWatch.
        try:
            publish_operational_metrics(
                duration_ms=duration_ms,
                generated=total_generated,
                published=published,
                failed=failed,
            )
        except Exception as exc:
            observability_errors.append(f"CloudWatch: {exc}")
            LOGGER.exception("Falha ao publicar métricas no CloudWatch.")

        # Persistência histórica das métricas no S3.
        try:
            persist_run_metric(settings, metric)
        except Exception as exc:
            observability_errors.append(f"S3: {exc}")
            LOGGER.exception("Falha ao persistir métricas no S3.")

    return {
        **metric,
        "publication_result": publication_result,
        "observability_errors": observability_errors,
    }


def parse_arguments() -> argparse.Namespace:
    """Define os argumentos disponíveis no terminal."""

    parser = argparse.ArgumentParser(
        description="Simulador de eventos do Producer."
    )

    parser.add_argument("--validos", type=int, default=10)
    parser.add_argument("--invalidos", type=int, default=0)
    parser.add_argument("--duplicados", type=int, default=0)
    parser.add_argument("--seed", type=int, default=42)

    parser.add_argument(
        "--dry-run",
        action="store_true",
        help="Executa sem acessar os serviços AWS.",
    )

    return parser.parse_args()


def main() -> None:
    """Ponto de entrada do simulador."""

    logging.basicConfig(
        level=logging.INFO,
        format="%(asctime)s | %(levelname)s | %(message)s",
    )

    args = parse_arguments()
    settings = Settings.from_env()

    result = run_simulator(
        settings=settings,
        valid_count=args.validos,
        invalid_count=args.invalidos,
        duplicate_count=args.duplicados,
        seed=args.seed,
        dry_run=args.dry_run,
    )

    print(
        json.dumps(
            result,
            indent=4,
            ensure_ascii=False,
            default=str,
        )
    )

    if result["status"] in {"failure", "partial_failure"}:
        raise SystemExit(1)


if __name__ == "__main__":
    main()
