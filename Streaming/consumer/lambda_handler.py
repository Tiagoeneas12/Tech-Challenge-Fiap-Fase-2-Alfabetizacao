"""AWS Lambda handler para registros provenientes do Kinesis Data Streams."""

import base64
import json
import logging
from uuid import uuid4

from main.config.settings import Settings
from Streaming.consumer.process_event import process_event

logger = logging.getLogger()
logger.setLevel(logging.INFO)


def lambda_handler(event: dict, context) -> dict:
    settings = Settings.from_env()
    run_id = getattr(context, "aws_request_id", str(uuid4()))
    processed = rejected = duplicated = failed = 0

    for record in event.get("Records", []):
        try:
            encoded = record["kinesis"]["data"]
            payload = json.loads(base64.b64decode(encoded).decode("utf-8"))
            status = process_event(payload, settings, run_id)
            if status == "processed":
                processed += 1
            elif status == "rejected":
                rejected += 1
            elif status == "duplicate":
                duplicated += 1
        except Exception:
            failed += 1
            logger.exception("Falha ao processar registro Kinesis")
            # A falha é propagada no resultado para permitir retry pelo event source mapping.
            raise

    return {
        "processed": processed,
        "rejected": rejected,
        "duplicated": duplicated,
        "failed": failed,
    }
