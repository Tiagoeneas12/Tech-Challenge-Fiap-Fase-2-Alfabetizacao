
"""
Módulo: test_run_metrics.py

Descrição:
    Testes unitários do módulo run_metrics.py.

    Verifica a geração de identificadores, validação dos registros
    e persistência das métricas operacionais no Amazon S3.

Autor: Tiago Eneas Antunes
Data de criação: 29/12/2026
Versão: 1.0
"""

import json
from dataclasses import replace
from unittest.mock import MagicMock, patch
from uuid import UUID

import pytest

from main.config.settings import Settings
from main.monitoring.run_metrics import (
    generate_run_id,
    persist_run_metric,
    validate_run_metric,
)

# ============================================================
# DADOS AUXILIARES PARA OS TESTES
# ============================================================


def criar_metricas(
    run_id: str | None = None,
) -> dict:
    """
    Cria um registro de métricas de exemplo para os testes.

    Args:
        run_id: Identificador opcional da execução.

    Returns:
        Dicionário contendo métricas de uma execução do Producer.
    """

    metric = {
        "step": "streaming_producer",
        "component": "producer",
        "events_generated": 100,
        "events_published": 98,
        "events_failed": 2,
        "events_invalid": 10,
        "events_duplicated": 5,
        "duration_ms": 3500,
        "status": "partial_success",
    }

    if run_id is not None:
        metric["run_id"] = run_id

    return metric


def criar_settings(
    s3_bucket: str = "bucket-teste",
) -> Settings:
    """
    Cria configurações de teste sem depender de credenciais AWS reais.

    Args:
        s3_bucket: Nome do bucket utilizado nos testes.

    Returns:
        Instância de Settings configurada para os testes.
    """

    settings = Settings.from_env()

    return replace(
        settings,
        s3_bucket=s3_bucket,
        s3_prefix="tech-challenge-alfabetizacao",
    )


# ============================================================
# TESTES DE GERAÇÃO DO RUN_ID
# ============================================================


def test_generate_run_id():
    """Verifica se o identificador gerado possui formato UUID válido."""

    run_id = generate_run_id()

    # Verifica se o identificador pode ser interpretado como UUID.
    identificador = UUID(run_id)

    assert identificador.version == 4


def test_generate_run_id_unique():
    """Verifica se duas execuções recebem identificadores diferentes."""

    run_id_1 = generate_run_id()
    run_id_2 = generate_run_id()

    assert run_id_1 != run_id_2


# ============================================================
# TESTES DE VALIDAÇÃO DAS MÉTRICAS
# ============================================================


def test_validate_run_metric_valid():
    """Verifica se um registro válido é aceito."""

    metric = criar_metricas(
        run_id=generate_run_id(),
    )

    # Não deve lançar exceção.
    validate_run_metric(metric)


def test_validate_run_metric_without_step():
    """Verifica se registros sem identificação da etapa são rejeitados."""

    metric = criar_metricas()
    metric.pop("step")

    with pytest.raises(ValueError, match="step"):
        validate_run_metric(metric)


def test_validate_run_metric_empty_step():
    """Verifica se uma etapa vazia é rejeitada."""

    metric = criar_metricas()
    metric["step"] = " "

    with pytest.raises(ValueError, match="step"):
        validate_run_metric(metric)


def test_validate_run_metric_invalid_run_id():
    """Verifica se um run_id vazio é rejeitado."""

    metric = criar_metricas()
    metric["run_id"] = ""

    with pytest.raises(ValueError, match="run_id"):
        validate_run_metric(metric)


def test_validate_run_metric_invalid_type():
    """Verifica se registros que não são dicionários são rejeitados."""

    with pytest.raises(TypeError, match="dicionário"):
        validate_run_metric("registro_invalido")


# ============================================================
# TESTES DE PERSISTÊNCIA NO S3
# ============================================================


@patch("main.monitoring.run_metrics.aws_client")
def test_persist_run_metric_success(mock_aws_client):
    """
    Verifica se as métricas são persistidas corretamente no S3.

    A comunicação AWS é simulada utilizando MagicMock.
    """

    # Configura o cliente S3 simulado.
    s3_client = MagicMock()
    mock_aws_client.return_value = s3_client

    settings = criar_settings()

    run_id = generate_run_id()
    metric = criar_metricas(run_id)

    # Executa a persistência.
    s3_key = persist_run_metric(
        settings=settings,
        metric=metric,
    )

    # Verifica se foi solicitado um cliente S3.
    mock_aws_client.assert_called_once_with("s3")

    # Verifica se o objeto foi enviado ao S3.
    s3_client.put_object.assert_called_once()

    parametros = s3_client.put_object.call_args.kwargs

    assert parametros["Bucket"] == "bucket-teste"
    assert parametros["Key"] == s3_key
    assert parametros["ContentType"] == "application/json"

    # Recupera o documento JSON enviado ao S3.
    documento = json.loads(
        parametros["Body"].decode("utf-8")
    )

    # Verifica os campos de rastreabilidade.
    assert documento["run_id"] == run_id
    assert documento["step"] == "streaming_producer"
    assert documento["metric_schema_version"] == "1.0"
    assert "recorded_at" in documento

    # Verifica algumas métricas da execução.
    assert documento["events_generated"] == 100
    assert documento["events_published"] == 98
    assert documento["events_failed"] == 2


@patch("main.monitoring.run_metrics.aws_client")
def test_persist_run_metric_generates_run_id(mock_aws_client):
    """Verifica se um run_id é criado quando não foi informado."""

    s3_client = MagicMock()
    mock_aws_client.return_value = s3_client

    settings = criar_settings()

    metric = criar_metricas()

    persist_run_metric(
        settings=settings,
        metric=metric,
    )

    parametros = s3_client.put_object.call_args.kwargs

    documento = json.loads(
        parametros["Body"].decode("utf-8")
    )

    # O registro persistido deve possuir um UUID válido.
    run_id = documento["run_id"]

    assert UUID(run_id).version == 4

    # O registro original não deve ser alterado.
    assert "run_id" not in metric


@patch("main.monitoring.run_metrics.aws_client")
def test_persist_run_metric_requires_bucket(mock_aws_client):
    """Verifica se a ausência do bucket impede a persistência."""

    settings = criar_settings(s3_bucket="")
    metric = criar_metricas()

    with pytest.raises(ValueError, match="AWS_S3_BUCKET"):
        persist_run_metric(
            settings=settings,
            metric=metric,
        )

    # Não deve tentar acessar a AWS sem bucket configurado.
    mock_aws_client.assert_not_called()


@patch("main.monitoring.run_metrics.aws_client")
def test_persist_run_metric_creates_unique_keys(mock_aws_client):
    """
    Verifica se execuções diferentes geram caminhos diferentes no S3.

    Isso ajuda a garantir que uma execução não sobrescreva
    os registros operacionais de uma execução anterior.
    """

    s3_client = MagicMock()
    mock_aws_client.return_value = s3_client

    settings = criar_settings()

    run_id = generate_run_id()

    metric = criar_metricas(run_id)

    chave_1 = persist_run_metric(
        settings=settings,
        metric=metric,
    )

    chave_2 = persist_run_metric(
        settings=settings,
        metric=metric,
    )

    # As duas execuções devem gerar objetos independentes.
    assert chave_1 != chave_2

    # Ambas devem utilizar o prefixo operacional.
    assert "/ops/pipeline_runs/" in chave_1
    assert "/ops/pipeline_runs/" in chave_2

    # O S3 deve receber duas operações de escrita.
    assert s3_client.put_object.call_count == 2
