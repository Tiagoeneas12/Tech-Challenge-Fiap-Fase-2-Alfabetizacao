"""
Módulo: dead_letter.py

Descrição:
    Isola eventos com erro permanente de validação ou conflito de payload
    enviando-os para a fila Amazon SQS Dead-Letter Queue (alfabetizacao-dlq)
    com motivo explícito de rejeição, message_id e referência à chave Bronze no S3.

Autor: Thelson Davidy Laureano Fernandes
Data de criação/atualização: 31/12/2026
Versão: 1.0
"""

import json

from main.aws.clients import aws_client
from main.config.settings import Settings


def send_to_dead_letter(
    event: dict | str, reason: str, settings: Settings, raw_key: str, message_id: str | None
) -> None:
    rejection = {"message_id": message_id, "raw_s3_key": raw_key, "rejection_reason": reason}
    body = json.dumps({**rejection, "event": event})
    if len(body) > 256 * 1024:
        body = json.dumps(rejection)
    aws_client("sqs").send_message(QueueUrl=settings.sqs_dead_letter_queue_url, MessageBody=body)
