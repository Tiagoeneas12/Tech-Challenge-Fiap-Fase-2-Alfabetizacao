
"""
Módulo: test_cloudwatch.py

Descrição:
    Testes unitários do módulo cloudwatch.py.

    Verifica a validação, preparação e publicação de métricas
    individuais e em lotes no Amazon CloudWatch.

    Todos os testes utilizam mocks, sem acessar a AWS real.

Autor: Tiago Eneas Antunes
Data de criação: 29/12/2026
Versão: 1.0
"""

from unittest.mock import MagicMock, patch

import pytest
from botocore.exceptions import ClientError

from main.monitoring.cloudwatch import (
    CLOUDWATCH_NAMESPACE,
    publish_metric,
    publish_metrics_batch,
)

# ============================================================
# DADOS AUXILIARES PARA OS TESTES
# ============================================================


def criar_metrica(
    name: str = "events_generated",
    value: int | float = 100,
    unit: str = "Count",
) -> dict:
    """
    Cria uma métrica de exemplo para os testes.

    Args:
        name: Nome da métrica.
        value: Valor numérico registrado.
        unit: Unidade de medida.

    Returns:
        Dicionário contendo a métrica.
    """

    return {
        "name": name,
        "value": value,
        "unit": unit,
    }


# ============================================================
# TESTES DE PUBLICAÇÃO INDIVIDUAL
# ============================================================


@patch("main.monitoring.cloudwatch.aws_client")
def test_publicar_metrica_individual(mock_aws_client):
    """Verifica se uma métrica individual é publicada corretamente."""

    cloudwatch_client = MagicMock()
    mock_aws_client.return_value = cloudwatch_client

    dimensions = {
        "Component": "producer",
        "Environment": "dev",
    }

    resultado = publish_metric(
        name="events_generated",
        value=100,
        unit="Count",
        dimensions=dimensions,
    )

    # Verifica se o cliente correto foi solicitado.
    mock_aws_client.assert_called_once_with("cloudwatch")

    # Verifica se a API de publicação foi chamada.
    cloudwatch_client.put_metric_data.assert_called_once()

    parametros = cloudwatch_client.put_metric_data.call_args.kwargs

    assert parametros["Namespace"] == CLOUDWATCH_NAMESPACE

    metrica = parametros["MetricData"][0]

    assert metrica["MetricName"] == "events_generated"
    assert metrica["Value"] == 100
    assert metrica["Unit"] == "Count"

    assert metrica["Dimensions"] == [
        {"Name": "Component", "Value": "producer"},
        {"Name": "Environment", "Value": "dev"},
    ]

    assert resultado == cloudwatch_client.put_metric_data.return_value


# ============================================================
# TESTES DE VALIDAÇÃO DAS MÉTRICAS
# ============================================================


@patch("main.monitoring.cloudwatch.aws_client")
def test_rejeitar_nome_de_metrica_vazio(mock_aws_client):
    """Verifica se nomes de métricas vazios são rejeitados."""

    with pytest.raises(ValueError, match="nome da métrica"):
        publish_metric(
            name=" ",
            value=100,
        )

    mock_aws_client.assert_not_called()


@pytest.mark.parametrize(
    "valor",
    [
        float("nan"),
        float("inf"),
        float("-inf"),
    ],
)
@patch("main.monitoring.cloudwatch.aws_client")
def test_rejeitar_valores_nao_finitos(mock_aws_client, valor):
    """Verifica se valores NaN e infinitos são rejeitados."""

    with pytest.raises(ValueError, match="infinito ou NaN"):
        publish_metric(
            name="events_generated",
            value=valor,
        )

    mock_aws_client.assert_not_called()


@patch("main.monitoring.cloudwatch.aws_client")
def test_rejeitar_valor_booleano(mock_aws_client):
    """Verifica se valores booleanos são rejeitados."""

    with pytest.raises(TypeError, match="numérico"):
        publish_metric(
            name="events_generated",
            value=True,
        )

    mock_aws_client.assert_not_called()


@patch("main.monitoring.cloudwatch.aws_client")
def test_rejeitar_unidade_invalida(mock_aws_client):
    """Verifica se unidades não reconhecidas são rejeitadas."""

    with pytest.raises(ValueError, match="Unidade inválida"):
        publish_metric(
            name="events_generated",
            value=100,
            unit="UnidadeInexistente",
        )

    mock_aws_client.assert_not_called()


# ============================================================
# TESTES DE DIMENSÕES
# ============================================================


@patch("main.monitoring.cloudwatch.aws_client")
def test_rejeitar_quantidade_excessiva_de_dimensoes(mock_aws_client):
    """Verifica se o limite de 30 dimensões é respeitado."""

    dimensions = {
        f"Dimension{i}": f"value{i}"
        for i in range(31)
    }

    with pytest.raises(ValueError, match="30 dimensões"):
        publish_metric(
            name="events_generated",
            value=100,
            dimensions=dimensions,
        )

    mock_aws_client.assert_not_called()


@patch("main.monitoring.cloudwatch.aws_client")
def test_rejeitar_dimensao_sem_valor(mock_aws_client):
    """Verifica se dimensões com valores vazios são rejeitadas."""

    dimensions = {
        "Component": "producer",
        "Environment": "",
    }

    with pytest.raises(ValueError, match="não pode estar vazio"):
        publish_metric(
            name="events_generated",
            value=100,
            dimensions=dimensions,
        )

    mock_aws_client.assert_not_called()


# ============================================================
# TESTES DE PUBLICAÇÃO EM LOTE
# ============================================================


@patch("main.monitoring.cloudwatch.aws_client")
def test_publicar_metricas_em_lote(mock_aws_client):
    """
    Verifica se várias métricas são publicadas na mesma requisição.

    Também verifica a combinação das dimensões compartilhadas
    com as dimensões específicas de cada métrica.
    """

    cloudwatch_client = MagicMock()
    mock_aws_client.return_value = cloudwatch_client

    metricas = [
        criar_metrica(
            name="events_generated",
            value=100,
        ),
        {
            **criar_metrica(
                name="publish_duration",
                value=3500,
                unit="Milliseconds",
            ),
            "dimensions": {
                "Operation": "publish_events",
            },
        },
    ]

    respostas = publish_metrics_batch(
        metrics=metricas,
        default_dimensions={
            "Component": "producer",
            "Environment": "dev",
        },
    )

    # Deve realizar apenas uma chamada para as duas métricas.
    cloudwatch_client.put_metric_data.assert_called_once()

    parametros = cloudwatch_client.put_metric_data.call_args.kwargs

    assert parametros["Namespace"] == CLOUDWATCH_NAMESPACE
    assert len(parametros["MetricData"]) == 2

    primeira = parametros["MetricData"][0]
    segunda = parametros["MetricData"][1]

    assert primeira["MetricName"] == "events_generated"
    assert primeira["Dimensions"] == [
        {"Name": "Component", "Value": "producer"},
        {"Name": "Environment", "Value": "dev"},
    ]

    assert segunda["MetricName"] == "publish_duration"
    assert segunda["Unit"] == "Milliseconds"

    assert segunda["Dimensions"] == [
        {"Name": "Component", "Value": "producer"},
        {"Name": "Environment", "Value": "dev"},
        {"Name": "Operation", "Value": "publish_events"},
    ]

    assert len(respostas) == 1


@patch("main.monitoring.cloudwatch.aws_client")
def test_dividir_metricas_em_lotes_de_mil(mock_aws_client):
    """
    Verifica se a publicação respeita o limite de 1.000 métricas
    por requisição ao CloudWatch.
    """

    cloudwatch_client = MagicMock()
    mock_aws_client.return_value = cloudwatch_client

    metricas = [
        criar_metrica(
            name=f"metric_{indice}",
            value=indice,
        )
        for indice in range(1001)
    ]

    respostas = publish_metrics_batch(
        metrics=metricas,
    )

    # Deve realizar duas requisições.
    assert cloudwatch_client.put_metric_data.call_count == 2

    tamanhos_lotes = [
        len(chamada.kwargs["MetricData"])
        for chamada in cloudwatch_client.put_metric_data.call_args_list
    ]

    assert tamanhos_lotes == [1000, 1]
    assert len(respostas) == 2


@patch("main.monitoring.cloudwatch.aws_client")
def test_lote_vazio_nao_acessa_aws(mock_aws_client):
    """Verifica se lotes vazios não geram chamadas desnecessárias."""

    respostas = publish_metrics_batch(
        metrics=[],
    )

    assert respostas == []
    mock_aws_client.assert_not_called()


@patch("main.monitoring.cloudwatch.aws_client")
def test_lote_invalido_nao_publica_metricas(mock_aws_client):
    """
    Verifica se todas as métricas são validadas antes da publicação.

    Uma métrica inválida deve impedir o envio do lote inteiro.
    """

    metricas = [
        criar_metrica(
            name="events_generated",
            value=100,
        ),
        criar_metrica(
            name="events_failed",
            value=float("nan"),
        ),
    ]

    with pytest.raises(ValueError, match="NaN"):
        publish_metrics_batch(
            metrics=metricas,
        )

    # Não deve existir chamada parcial à AWS.
    mock_aws_client.assert_not_called()


# ============================================================
# TESTES DE ERROS DA API AWS
# ============================================================


@patch("main.monitoring.cloudwatch.aws_client")
def test_tratar_falha_na_publicacao_aws(mock_aws_client):
    """
    Verifica se erros retornados pela API AWS são propagados
    para que a aplicação responsável possa tratá-los.
    """

    cloudwatch_client = MagicMock()
    mock_aws_client.return_value = cloudwatch_client

    erro = ClientError(
        {
            "Error": {
                "Code": "InternalServiceError",
                "Message": "Falha simulada no CloudWatch.",
            }
        },
        "PutMetricData",
    )

    cloudwatch_client.put_metric_data.side_effect = erro

    with pytest.raises(ClientError):
        publish_metric(
            name="events_generated",
            value=100,
        )
