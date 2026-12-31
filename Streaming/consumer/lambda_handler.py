"""
Módulo: lambda_handler.py

Descrição:
    Ponto de entrada da função AWS Lambda acionada pelo Amazon SQS Standard
    com suporte a falhas parciais de lote (ReportBatchItemFailures).

    Processa cada registro do lote individualmente, registra falhas técnicas
    com o padrão de log `consumer_failed` e devolve apenas os itemIdentifiers
    que precisam de nova tentativa pelo SQS.

Autor: Thelson Davidy Laureano Fernandes
Data de criação/atualização: 31/12/2026
Versão: 1.0
"""

import logging
from uuid import uuid4

from main.config.settings import Settings
from Streaming.consumer.process_event import process_event

logger = logging.getLogger("Streaming.consumer")
logger.setLevel(logging.INFO)


def lambda_handler(event: dict, context) -> dict:
    settings = Settings.from_env()
    settings.validate_streaming()
    run_id = getattr(context, "aws_request_id", None) or str(uuid4())
    failures = []
    for record in event["Records"]:
        message_id = record["messageId"]
        try:
            process_event(record["body"], settings, run_id, message_id)
        except Exception:
            logger.exception("consumer_failed message_id=%s", message_id)
            failures.append({"itemIdentifier": message_id})
    return {"batchItemFailures": failures}
