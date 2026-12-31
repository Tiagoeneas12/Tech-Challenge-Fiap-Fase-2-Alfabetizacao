"""
Módulo: simulate_consumer.py

Descrição:
    Executa localmente e em memória (via Moto, com bloqueio de rede) o fluxo
    completo Producer → SQS Standard → Lambda Consumer → S3 + DynamoDB + DLQ,
    validando eventos válidos, duplicados, inválidos e recuperação de falhas
    sem gerar custos na AWS.

Autor: Thelson Davidy Laureano Fernandes
Data de criação/atualização: 31/12/2026
Versão: 1.0
"""

import json
import logging
import os
import socket
from collections import Counter
from contextlib import contextmanager
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import patch
from uuid import uuid4

import boto3
from moto import mock_aws

from main.aws.clients import _cached_client
from main.config.settings import Settings
from Streaming.consumer import process_event
from Streaming.consumer.lambda_handler import lambda_handler
from Streaming.messaging.sqs_client import publish_events
from Streaming.producer.event_generator import generate_events


@contextmanager
def local_aws():
    region = "us-east-2"
    bucket = "alfabetizacao-local"
    table_name = "alfabetizacao-processed-events"
    env = {
        "AWS_REGION": region,
        "AWS_S3_BUCKET": bucket,
        "AWS_S3_PREFIX": "tech-challenge-alfabetizacao",
        "DYNAMODB_IDEMPOTENCY_TABLE": table_name,
        "AWS_EC2_METADATA_DISABLED": "true",
        "AWS_CONFIG_FILE": os.devnull,
        "AWS_SHARED_CREDENTIALS_FILE": os.devnull,
        "AWS_ACCESS_KEY_ID": "testing",
        "AWS_SECRET_ACCESS_KEY": "testing",
    }
    _cached_client.cache_clear()
    with (
        patch.dict(os.environ, env),
        patch.object(
            socket.socket, "connect", side_effect=RuntimeError("Rede bloqueada na simulação")
        ),
    ):
        for key in list(os.environ):
            if key.startswith("AWS_") and key not in env:
                del os.environ[key]
        try:
            with mock_aws():
                session = boto3.Session(region_name=region)
                s3 = session.resource("s3").Bucket(bucket)
                s3.create(CreateBucketConfiguration={"LocationConstraint": region})
                sqs = session.client("sqs")
                common = {"ReceiveMessageWaitTimeSeconds": "20", "SqsManagedSseEnabled": "true"}
                dlq = sqs.create_queue(
                    QueueName="alfabetizacao-dlq",
                    Attributes={
                        **common,
                        "VisibilityTimeout": "120",
                        "MessageRetentionPeriod": "1209600",
                    },
                )["QueueUrl"]
                arn = sqs.get_queue_attributes(QueueUrl=dlq, AttributeNames=["QueueArn"])[
                    "Attributes"
                ]["QueueArn"]
                source = sqs.create_queue(
                    QueueName="alfabetizacao-eventos",
                    Attributes={
                        **common,
                        "VisibilityTimeout": "180",
                        "MessageRetentionPeriod": "345600",
                        "RedrivePolicy": json.dumps(
                            {"deadLetterTargetArn": arn, "maxReceiveCount": 5}
                        ),
                    },
                )["QueueUrl"]
                os.environ.update(SQS_QUEUE_URL=source, SQS_DEAD_LETTER_QUEUE_URL=dlq)
                table = session.resource("dynamodb").create_table(
                    TableName=table_name,
                    KeySchema=[{"AttributeName": "event_id", "KeyType": "HASH"}],
                    AttributeDefinitions=[{"AttributeName": "event_id", "AttributeType": "S"}],
                    BillingMode="PAY_PER_REQUEST",
                )
                table.meta.client.update_time_to_live(
                    TableName=table_name,
                    TimeToLiveSpecification={"AttributeName": "expires_at", "Enabled": True},
                )
                yield SimpleNamespace(
                    s3=s3,
                    sqs=sqs,
                    source=source,
                    dlq=dlq,
                    table=table,
                    prefix=Settings.from_env().s3_prefix,
                )
        finally:
            _cached_client.cache_clear()


def consume_batch(cloud):
    messages = cloud.sqs.receive_message(
        QueueUrl=cloud.source, MaxNumberOfMessages=5, WaitTimeSeconds=0
    ).get("Messages", [])
    if not messages:
        return [], []
    batch = [{"messageId": msg["MessageId"], "body": msg["Body"]} for msg in messages]
    response = lambda_handler({"Records": batch}, None)
    failed = [item["itemIdentifier"] for item in response["batchItemFailures"]]
    # Reproduz o reconhecimento parcial da Lambda e acelera a reentrega local.
    for msg in messages:
        receipt = {"QueueUrl": cloud.source, "ReceiptHandle": msg["ReceiptHandle"]}
        if msg["MessageId"] in failed:
            cloud.sqs.change_message_visibility(**receipt, VisibilityTimeout=0)
        else:
            cloud.sqs.delete_message(**receipt)
    return batch, failed


def simulate(cloud, output: Path):
    events = generate_events(quantity=3)
    first, second, third = events
    nested = {
        "event_id": str(uuid4()),
        "event_type": "INDICADOR_ATUALIZADO",
        "schema_version": "1.0",
        "produced_at": first["produzido_em"],
        "origem": "simulado",
        "payload": {
            "id_municipio": "3550308",
            "ano": 2025,
            "serie": "2",
            "rede": "3",
            "indicador": "taxa_alfabetizacao",
            "valor": 72.5,
        },
    }
    invalid = {**third, "event_id": str(uuid4()), "valor_indicador": 101}
    publish_events(cloud.source, [first, second, third, first, invalid])
    write = process_event.write_event_to_s3

    def fail_silver_once(data, settings, layer, when):
        if layer == "silver" and data["event_id"] == second["event_id"]:
            raise OSError("Falha intencional da simulação local")
        return write(data, settings, layer, when)

    with patch.object(process_event, "write_event_to_s3", fail_silver_once):
        batch, failed = consume_batch(cloud)
    if len(batch) != 5 or len(failed) != 1:
        raise RuntimeError("Esperada uma falha parcial no lote de cinco.")
    publish_events(cloud.source, [nested])
    retry, failures = consume_batch(cloud)
    if failures or len(retry) != 2 or failed[0] not in {m["messageId"] for m in retry}:
        raise RuntimeError("Falha na reentrega parcial do SQS.")
    if consume_batch(cloud)[0]:
        raise RuntimeError("A fila deveria estar vazia.")

    metrics = []
    ids = []
    counts = Counter()
    for obj in cloud.s3.objects.all():
        key = obj.key.removeprefix(cloud.prefix + "/")
        layer = key.split("/")[0]
        counts[layer] += 1
        body = obj.get()["Body"].read()
        target = output / key
        if layer == "ops":
            # Mantém o caminho curto no Windows, preservando a chave no S3 simulado.
            target = output / "ops" / f"{counts[layer]:02}.json"
        target.parent.mkdir(parents=True, exist_ok=True)
        target.write_bytes(body)
        if layer == "ops":
            metrics.append(json.loads(body)["status"])
        if layer == "silver":
            ids.append(json.loads(body)["event_id"])
    rejected = cloud.sqs.receive_message(
        QueueUrl=cloud.dlq, WaitTimeSeconds=0, MaxNumberOfMessages=10
    ).get("Messages", [])
    states = cloud.table.scan()["Items"]
    if (
        counts != {"bronze": 7, "silver": 4, "ops": 7}
        or set(ids) != {event["event_id"] for event in [*events, nested]}
        or Counter(metrics) != {"processed": 4, "failed": 1, "duplicate": 1, "rejected": 1}
        or len(rejected) != 1
        or len(states) != 4
        or any(item["state"] != "done" or "expires_at" not in item for item in states)
    ):
        raise RuntimeError(f"Resultado inesperado: {counts}, {metrics}, DLQ={len(rejected)}")
    evidence = {
        "ambiente": "local-moto",
        "mensagens": 6,
        "tentativas": counts,
        "status": Counter(metrics),
        "dlq": json.loads(rejected[0]["Body"]),
        "lotes": [batch, retry],
    }
    (output / "resumo.json").write_text(
        json.dumps(evidence, indent=2, ensure_ascii=False), encoding="utf-8"
    )
    print("Simulação local aprovada. 6 mensagens, 1 falha induzida e 1 reentrega concluída.")
    print("Bronze: 7 | Silver: 4 | Duplicadas: 1 | DLQ: 1 | Métricas: 7 | Pendentes: 0")
    print(output / "resumo.json")


def main():
    output = Path(__file__).resolve().parents[1] / "build" / "simulacao" / uuid4().hex[:12]
    output.mkdir(parents=True, exist_ok=False)
    logging.basicConfig(filename=output / "consumer.log", encoding="utf-8")
    with local_aws() as cloud:
        simulate(cloud, output)


if __name__ == "__main__":
    main()
