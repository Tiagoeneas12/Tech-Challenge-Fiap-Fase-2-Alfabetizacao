"""
Módulo: sqs_client.py

Descrição:
    Cliente de mensageria responsável por publicar os eventos gerados pelo
    simulador do Streaming na fila principal do Amazon SQS Standard
    (substituindo a integração anterior com Amazon Kinesis).

Autor: Thelson Davidy Laureano Fernandes
Data de criação/atualização: 31/12/2026
Versão: 1.0
"""

import json

from main.aws.clients import aws_client


def publish_events(queue_url: str, events: list[dict]) -> dict:
    client = aws_client("sqs")
    for event in events:
        client.send_message(QueueUrl=queue_url, MessageBody=json.dumps(event, allow_nan=False))
    return {"sent": len(events)}
