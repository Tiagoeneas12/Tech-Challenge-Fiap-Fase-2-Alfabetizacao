"""Envio de eventos rejeitados para a fila SQS de dead-letter."""

import json

from main.aws.clients import aws_client
from main.config.settings import Settings


def send_to_dead_letter(event: dict, reason: str, settings: Settings) -> None:
    if not settings.sqs_dead_letter_queue_url:
        raise ValueError("SQS_DEAD_LETTER_QUEUE_URL não configurada.")
    aws_client("sqs").send_message(
        QueueUrl=settings.sqs_dead_letter_queue_url,
        MessageBody=json.dumps({"event": event, "rejection_reason": reason}),
    )
