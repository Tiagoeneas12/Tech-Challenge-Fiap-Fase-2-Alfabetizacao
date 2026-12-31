"""
Módulo: test_sqs_consumer.py

Descrição:
    Suíte de testes unitários e de integração simulada (Moto) para o pipeline
    de Streaming (Producer → SQS → Lambda Consumer → S3, DynamoDB e DLQ),
    cobrindo contratos válido/inválido, deduplicação, conflito de payload,
    falhas parciais e medição de latência.

Autor: Thelson Davidy Laureano Fernandes
Data de criação/atualização: 31/12/2026
Versão: 1.0
"""

import json
from datetime import UTC, datetime
from types import SimpleNamespace

import boto3
import pytest
from moto import mock_aws

from main.aws.clients import _cached_client
from main.config.settings import Settings
from main.monitoring import run_metrics
from scripts.simulate_consumer import local_aws, simulate
from Streaming.consumer import process_event
from Streaming.consumer.lambda_handler import lambda_handler
from Streaming.messaging.sqs_client import publish_events
from Streaming.producer.event_schema import create_indicator_event


@pytest.fixture
def cloud(monkeypatch):
    region = "us-east-2"
    bucket = "teste-alfabetizacao-local"
    monkeypatch.delenv("AWS_PROFILE", raising=False)
    monkeypatch.setenv("AWS_REGION", region)
    monkeypatch.setenv("AWS_S3_BUCKET", bucket)
    monkeypatch.setenv("AWS_S3_PREFIX", "demo")
    monkeypatch.setenv("DYNAMODB_IDEMPOTENCY_TABLE", "events")
    _cached_client.cache_clear()
    with mock_aws():
        session = boto3.Session(region_name=region)
        s3 = session.resource("s3").Bucket(bucket)
        s3.create(CreateBucketConfiguration={"LocationConstraint": region})
        sqs = session.client("sqs")
        source = sqs.create_queue(QueueName="entrada")["QueueUrl"]
        dlq = sqs.create_queue(QueueName="rejeitados")["QueueUrl"]
        monkeypatch.setenv("SQS_QUEUE_URL", source)
        monkeypatch.setenv("SQS_DEAD_LETTER_QUEUE_URL", dlq)
        table = session.resource("dynamodb").create_table(
            TableName="events",
            KeySchema=[{"AttributeName": "event_id", "KeyType": "HASH"}],
            AttributeDefinitions=[{"AttributeName": "event_id", "AttributeType": "S"}],
            BillingMode="PAY_PER_REQUEST",
        )
        yield SimpleNamespace(s3=s3, sqs=sqs, source=source, dlq=dlq, table=table)
    _cached_client.cache_clear()


def test_local_simulation(tmp_path):
    with local_aws() as resources:
        simulate(resources, tmp_path)
    report = json.loads((tmp_path / "resumo.json").read_text(encoding="utf-8"))
    assert [len(batch) for batch in report["lotes"]] == [5, 2]


def test_metrics_same_timestamp(cloud, monkeypatch):
    now = datetime.now(UTC)
    monkeypatch.setattr(run_metrics, "datetime", SimpleNamespace(now=lambda tz: now))
    for status in ("processed", "duplicate"):
        run_metrics.persist_run_metric(Settings.from_env(), {"run_id": "same", "status": status})
    assert {row["status"] for row in records(cloud.s3, "ops")} == {"processed", "duplicate"}


def records(bucket, layer):
    return [
        json.loads(obj.get()["Body"].read())
        for obj in bucket.objects.filter(Prefix=f"demo/{layer}/")
    ]


def test_producer_to_silver(cloud):
    event = create_indicator_event("3550308", 2025, 72.5)
    conflict = {**event, "valor_indicador": 80}
    publish_events(cloud.source, [event, event, conflict, {**event, "origem": "oficial"}])
    messages = cloud.sqs.receive_message(QueueUrl=cloud.source, MaxNumberOfMessages=10)["Messages"]
    batch = [{"messageId": msg["MessageId"], "body": msg["Body"]} for msg in messages]
    batch.append({"messageId": "bad", "body": "{invalid"})
    assert lambda_handler({"Records": batch}, None) == {"batchItemFailures": []}
    assert len(list(cloud.s3.objects.filter(Prefix="demo/bronze/"))) == 5
    silver = records(cloud.s3, "silver")
    assert len(silver) == 1
    assert silver[0]["valor_indicador"] == 72.5
    assert silver[0]["latencia_ms"] >= 0
    metrics = records(cloud.s3, "ops")
    assert sorted(m["status"] for m in metrics) == [
        "duplicate",
        "processed",
        "rejected",
        "rejected",
        "rejected",
    ]
    rejected = cloud.sqs.receive_message(QueueUrl=cloud.dlq, MaxNumberOfMessages=10)["Messages"]
    assert len(rejected) == 3
    assert all(json.loads(m["Body"])["raw_s3_key"] for m in rejected)


def test_silver_retry_and_partial_batch(cloud, monkeypatch):
    first = create_indicator_event("3550308", 2025, 80)
    second = create_indicator_event("3550308", 2025, 90)
    batch = [
        {"messageId": "one", "body": json.dumps(first)},
        {"messageId": "two", "body": json.dumps(second)},
    ]
    write = process_event.write_event_to_s3

    def fail_first(data, settings, layer, when):
        if layer == "silver" and data["event_id"] == first["event_id"]:
            raise OSError("falha simulada")
        return write(data, settings, layer, when)

    monkeypatch.setattr(process_event, "write_event_to_s3", fail_first)
    assert lambda_handler({"Records": batch}, None) == {
        "batchItemFailures": [{"itemIdentifier": "one"}]
    }
    assert len(records(cloud.s3, "silver")) == 1
    monkeypatch.setattr(process_event, "write_event_to_s3", write)
    assert lambda_handler({"Records": batch}, None) == {"batchItemFailures": []}
    assert len(records(cloud.s3, "silver")) == 2
    assert all(item["state"] == "done" for item in cloud.table.scan()["Items"])


def test_nested_contract(cloud):
    event = {
        "event_id": "evt-001",
        "event_type": "INDICADOR_ATUALIZADO",
        "schema_version": "1.0",
        "produced_at": "2026-12-28T18:30:00Z",
        "origem": "simulado",
        "payload": {
            "id_municipio": "3550308",
            "ano": "2025",
            "serie": "2",
            "rede": "3",
            "indicador": "taxa_alfabetizacao",
            "valor": "72.5",
        },
    }
    batch = [{"messageId": "nested", "body": json.dumps(event)}]
    assert lambda_handler({"Records": batch}, None) == {"batchItemFailures": []}
    assert records(cloud.s3, "bronze") == [event]
    row = records(cloud.s3, "silver")[0]
    assert (row["ano"], row["valor_indicador"], row["rede"]) == (2025, 72.5, "3")


def test_failure_after_silver_and_before_confirmation(cloud, monkeypatch):
    event = create_indicator_event("3550308", 2025, 0)
    batch = {"Records": [{"messageId": "recover", "body": json.dumps(event)}]}

    def fail_completion(item, settings):
        raise OSError("falha após gravar Silver")

    with monkeypatch.context() as patch:
        patch.setattr(process_event, "complete_event", fail_completion)
        assert lambda_handler(batch, None)["batchItemFailures"] == [{"itemIdentifier": "recover"}]
    before = records(cloud.s3, "silver")
    assert len(before) == 1
    assert lambda_handler(batch, None)["batchItemFailures"] == []
    assert records(cloud.s3, "silver") == before


def test_dlq_failure_requires_retry(cloud, monkeypatch):
    def unavailable(*args):
        raise OSError("DLQ indisponível")

    monkeypatch.setattr(process_event, "send_to_dead_letter", unavailable)
    batch = {"Records": [{"messageId": "bad", "body": "null"}]}
    assert lambda_handler(batch, None)["batchItemFailures"] == [{"itemIdentifier": "bad"}]
    assert records(cloud.s3, "ops")[0]["status"] == "failed"
    assert not records(cloud.s3, "silver")
