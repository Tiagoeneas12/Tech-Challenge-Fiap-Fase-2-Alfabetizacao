"""Controle de duplicidade com DynamoDB usando gravação condicional."""

from botocore.exceptions import ClientError

from main.aws.clients import aws_resource
from main.config.settings import Settings


def register_event_once(event_id: str, settings: Settings, ttl_epoch: int) -> bool:
    """
    Retorna True se o event_id for novo; False se já tiver sido registrado.
    A tabela DynamoDB deve ter partition key string chamada event_id e TTL expires_at.
    """
    table = aws_resource("dynamodb").Table(settings.dynamodb_idempotency_table)
    try:
        table.put_item(
            Item={"event_id": event_id, "expires_at": int(ttl_epoch)},
            ConditionExpression="attribute_not_exists(event_id)",
        )
        return True
    except ClientError as exc:
        if exc.response.get("Error", {}).get("Code") == "ConditionalCheckFailedException":
            return False
        raise
