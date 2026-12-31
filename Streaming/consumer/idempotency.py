"""
Módulo: idempotency.py

Descrição:
    Gerencia o controle persistente de deduplicação e idempotência por event_id
    no Amazon DynamoDB (tabela alfabetizacao-processed-events).

    Reserva o primeiro conteúdo recebido com digest SHA-256 e estado 'pending',
    permite retomar gravações incompletas, detecta conflitos de payload para o
    mesmo event_id e conclui o registro com TTL automático de 30 dias em expires_at.

Autor: Thelson Davidy Laureano Fernandes
Data de criação/atualização: 31/12/2026
Versão: 1.0
"""

import hashlib
import json
import time

from botocore.exceptions import ClientError

from main.aws.clients import aws_resource
from main.config.settings import Settings


def reserve_event(event: dict, received: str, settings: Settings) -> dict:
    table = aws_resource("dynamodb").Table(settings.dynamodb_idempotency_table)
    content = json.dumps(event, sort_keys=True, separators=(",", ":")).encode()
    digest = hashlib.sha256(content).hexdigest()
    item = {
        "event_id": event["event_id"],
        "digest": digest,
        "received": received,
        "state": "pending",
    }
    try:
        table.put_item(Item=item, ConditionExpression="attribute_not_exists(event_id)")
        return item
    except ClientError as exc:
        if exc.response["Error"]["Code"] != "ConditionalCheckFailedException":
            raise
    previous = table.get_item(Key={"event_id": event["event_id"]}, ConsistentRead=True)["Item"]
    if previous.get("digest") != digest:
        return {"state": "conflict"}
    return previous


def complete_event(item: dict, settings: Settings) -> bool:
    table = aws_resource("dynamodb").Table(settings.dynamodb_idempotency_table)
    try:
        table.update_item(
            Key={"event_id": item["event_id"]},
            UpdateExpression="SET #state = :done, expires_at = :ttl",
            ConditionExpression="digest = :digest AND #state = :pending",
            ExpressionAttributeNames={"#state": "state"},
            ExpressionAttributeValues={
                ":done": "done",
                ":pending": "pending",
                ":digest": item["digest"],
                ":ttl": int(time.time()) + 30 * 86400,
            },
        )
        return True
    except ClientError as exc:
        if exc.response["Error"]["Code"] != "ConditionalCheckFailedException":
            raise
        previous = table.get_item(Key={"event_id": item["event_id"]}, ConsistentRead=True)["Item"]
        if previous["state"] == "done" and previous["digest"] == item["digest"]:
            return False
        raise
