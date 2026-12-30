"""Testes de validação do formato das dimensões do CloudWatch."""

import pytest

from main.monitoring.cloudwatch import publish_metrics_batch


def test_rejeitar_dimensoes_padrao_em_lista():
    """Impede regressão que converte lista Name/Value em dimensão incorreta."""

    metric = {
        "name": "ProducerEventsGenerated",
        "value": 9,
        "unit": "Count",
    }

    dimensions = [
        {"Name": "Pipeline", "Value": "Streaming"},
        {"Name": "Component", "Value": "Producer"},
    ]

    with pytest.raises(TypeError, match="dimensões padrão"):
        publish_metrics_batch(
            [metric],
            default_dimensions=dimensions,
        )


def test_aceitar_dimensoes_padrao_em_dicionario(monkeypatch):
    """Converte dimensões em dicionário para o formato da API AWS."""

    from main.monitoring import cloudwatch

    captured = {}

    class FakeCloudWatchClient:
        def put_metric_data(self, *, Namespace, MetricData):
            captured["namespace"] = Namespace
            captured["metric_data"] = MetricData
            return {"ResponseMetadata": {"HTTPStatusCode": 200}}

    monkeypatch.setattr(
        cloudwatch,
        "aws_client",
        lambda service_name: FakeCloudWatchClient(),
    )

    metric = {
        "name": "ProducerEventsGenerated",
        "value": 9,
        "unit": "Count",
    }

    cloudwatch.publish_metrics_batch(
        [metric],
        default_dimensions={
            "Pipeline": "Streaming",
            "Component": "Producer",
        },
    )

    assert captured["metric_data"][0]["Dimensions"] == [
        {"Name": "Pipeline", "Value": "Streaming"},
        {"Name": "Component", "Value": "Producer"},
    ]
