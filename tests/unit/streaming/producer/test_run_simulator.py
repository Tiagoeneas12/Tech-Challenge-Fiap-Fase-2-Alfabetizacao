
"""Testes unitários do simulador de eventos do Producer."""

from types import SimpleNamespace
from unittest.mock import Mock

import pytest

from Streaming.producer import run_simulator as simulator


@pytest.fixture
def settings():
    """Configuração simulada para os testes."""
    return SimpleNamespace(
        sqs_queue_url="https://sqs.example.com/test-queue",
        validate_sqs=Mock(),
    )


def test_run_simulator_dry_run(settings, monkeypatch):
    """Gera eventos sem acessar serviços AWS."""

    get_client = Mock()
    publish = Mock()
    cloudwatch = Mock()
    persist = Mock()

    monkeypatch.setattr(simulator, "get_sqs_client", get_client)
    monkeypatch.setattr(simulator, "publish_events", publish)
    monkeypatch.setattr(
        simulator, "publish_operational_metrics", cloudwatch
    )
    monkeypatch.setattr(simulator, "persist_run_metric", persist)

    result = simulator.run_simulator(
        settings=settings,
        valid_count=5,
        invalid_count=2,
        duplicate_count=2,
        seed=42,
        dry_run=True,
    )

    assert result["status"] == "dry_run"
    assert result["events_generated"] == 9
    assert result["events_valid"] == 5
    assert result["events_invalid"] == 2
    assert result["events_duplicated"] == 2
    assert result["rows_out"] == 0

    get_client.assert_not_called()
    publish.assert_not_called()
    cloudwatch.assert_not_called()
    persist.assert_not_called()


def test_run_simulator_publicacao_com_sucesso(settings, monkeypatch):
    """Verifica uma publicação completa no SQS."""

    sqs_client = Mock()

    publish = Mock(
        return_value={
            "total": 9,
            "published": 9,
            "failed": 0,
            "records": [],
        }
    )

    cloudwatch = Mock()
    persist = Mock(return_value="ops/teste.json")

    monkeypatch.setattr(
        simulator, "get_sqs_client", Mock(return_value=sqs_client)
    )
    monkeypatch.setattr(simulator, "publish_events", publish)
    monkeypatch.setattr(
        simulator, "publish_operational_metrics", cloudwatch
    )
    monkeypatch.setattr(simulator, "persist_run_metric", persist)

    result = simulator.run_simulator(
        settings=settings,
        valid_count=5,
        invalid_count=2,
        duplicate_count=2,
    )

    assert result["status"] == "success"
    assert result["events_generated"] == 9
    assert result["events_published"] == 9
    assert result["events_failed"] == 0

    settings.validate_sqs.assert_called_once()
    publish.assert_called_once()
    cloudwatch.assert_called_once()
    persist.assert_called_once()

    argumentos = publish.call_args.kwargs

    assert len(argumentos["eventos"]) == 9
    assert argumentos["queue_url"] == settings.sqs_queue_url
    assert argumentos["sqs_client"] is sqs_client


def test_run_simulator_falha_parcial(settings, monkeypatch):
    """Verifica quando parte das mensagens não é publicada."""

    publish = Mock(
        return_value={
            "total": 9,
            "published": 8,
            "failed": 1,
            "records": [],
        }
    )

    monkeypatch.setattr(simulator, "get_sqs_client", Mock())
    monkeypatch.setattr(simulator, "publish_events", publish)
    monkeypatch.setattr(
        simulator, "publish_operational_metrics", Mock()
    )
    monkeypatch.setattr(simulator, "persist_run_metric", Mock())

    result = simulator.run_simulator(
        settings=settings,
        valid_count=5,
        invalid_count=2,
        duplicate_count=2,
    )

    assert result["status"] == "partial_failure"
    assert result["events_published"] == 8
    assert result["events_failed"] == 1


def test_run_simulator_falha_no_sqs(settings, monkeypatch):
    """Verifica o tratamento de indisponibilidade do SQS."""

    settings.validate_sqs.side_effect = RuntimeError(
        "Fila temporariamente indisponível."
    )

    get_client = Mock()
    cloudwatch = Mock()
    persist = Mock()

    monkeypatch.setattr(simulator, "get_sqs_client", get_client)
    monkeypatch.setattr(
        simulator, "publish_operational_metrics", cloudwatch
    )
    monkeypatch.setattr(simulator, "persist_run_metric", persist)

    result = simulator.run_simulator(
        settings=settings,
        valid_count=5,
    )

    assert result["status"] == "failure"
    assert result["events_published"] == 0
    assert "indisponível" in result["error_message"]

    get_client.assert_not_called()

    # Mesmo com falha de publicação, tentamos registrar a execução.
    cloudwatch.assert_called_once()
    persist.assert_called_once()


def test_run_simulator_falha_na_observabilidade(settings, monkeypatch):
    """Verifica erros de observabilidade após publicação bem-sucedida."""

    publish = Mock(
        return_value={
            "total": 5,
            "published": 5,
            "failed": 0,
            "records": [],
        }
    )

    cloudwatch = Mock(
        side_effect=RuntimeError("CloudWatch indisponível.")
    )

    persist = Mock(
        side_effect=RuntimeError("S3 indisponível.")
    )

    monkeypatch.setattr(simulator, "get_sqs_client", Mock())
    monkeypatch.setattr(simulator, "publish_events", publish)
    monkeypatch.setattr(
        simulator, "publish_operational_metrics", cloudwatch
    )
    monkeypatch.setattr(simulator, "persist_run_metric", persist)

    result = simulator.run_simulator(
        settings=settings,
        valid_count=5,
    )

    # A publicação dos eventos foi bem-sucedida.
    assert result["status"] == "success"
    assert result["events_published"] == 5

    # As falhas de observabilidade ficam registradas separadamente.
    assert len(result["observability_errors"]) == 2
    assert any(
        "CloudWatch" in erro
        for erro in result["observability_errors"]
    )
    assert any(
        "S3" in erro
        for erro in result["observability_errors"]
    )
