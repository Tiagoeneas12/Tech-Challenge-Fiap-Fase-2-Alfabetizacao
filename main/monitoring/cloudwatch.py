"""
Módulo: cloudwatch.py

Descrição:
    Centraliza a publicação de métricas operacionais no Amazon CloudWatch.

    Permite publicar métricas individuais ou em lotes, utilizando
    dimensões para identificar os componentes da pipeline.

    O módulo pode ser utilizado pelas frentes Batch e Streaming.

Autor: Tiago Eneas Antunes
Versão: 1.2
"""

from collections.abc import Iterable, Mapping
from math import isfinite
from typing import Any

from main.aws.clients import aws_client

# Namespace que agrupa as métricas do Tech Challenge.
CLOUDWATCH_NAMESPACE = "TechChallenge/Alfabetizacao"

# Quantidade máxima de métricas permitidas por requisição.
MAX_METRICS_PER_REQUEST = 1000

# Unidades de medida reconhecidas pelo CloudWatch.
VALID_UNITS = {
    "Seconds",
    "Microseconds",
    "Milliseconds",
    "Bytes",
    "Kilobytes",
    "Megabytes",
    "Gigabytes",
    "Terabytes",
    "Bits",
    "Kilobits",
    "Megabits",
    "Gigabits",
    "Terabits",
    "Percent",
    "Count",
    "Bytes/Second",
    "Kilobytes/Second",
    "Megabytes/Second",
    "Gigabytes/Second",
    "Terabytes/Second",
    "Bits/Second",
    "Kilobits/Second",
    "Megabits/Second",
    "Gigabits/Second",
    "Terabits/Second",
    "Count/Second",
}


def _validate_metric(
    name: str,
    value: int | float,
    unit: str,
) -> None:
    """Valida os dados básicos de uma métrica antes da publicação."""

    if not isinstance(name, str) or not name.strip():
        raise ValueError("O nome da métrica não pode estar vazio.")

    if isinstance(value, bool) or not isinstance(value, int | float):
        raise TypeError("O valor da métrica precisa ser numérico.")

    if not isfinite(value):
        raise ValueError("O valor da métrica não pode ser infinito ou NaN.")

    if unit not in VALID_UNITS:
        raise ValueError(
            f"Unidade inválida: {unit}. "
            "Informe uma unidade aceita pelo CloudWatch."
        )


def _prepare_dimensions(
    dimensions: Mapping[str, str] | None = None,
) -> list[dict[str, str]]:
    """Converte dimensões para o formato aceito pelo CloudWatch."""

    if dimensions is None:
        return []

    if not isinstance(dimensions, Mapping):
        raise TypeError("As dimensões precisam ser informadas em um dicionário.")

    if len(dimensions) > 30:
        raise ValueError("O CloudWatch permite no máximo 30 dimensões por métrica.")

    result = []

    for name, value in dimensions.items():
        if not isinstance(name, str) or not name.strip():
            raise ValueError("O nome da dimensão não pode estar vazio.")

        if not isinstance(value, str) or not value.strip():
            raise ValueError(
                f"O valor da dimensão '{name}' não pode estar vazio."
            )

        result.append({"Name": name, "Value": value})

    return result


def _prepare_metric_data(
    metric: dict[str, Any],
    default_dimensions: Mapping[str, str] | None = None,
) -> dict[str, Any]:
    """Prepara uma métrica individual para publicação no CloudWatch."""

    if not isinstance(metric, dict):
        raise TypeError("Cada métrica precisa ser representada por um dicionário.")

    name = metric.get("name")
    value = metric.get("value")
    unit = metric.get("unit", "Count")

    _validate_metric(name=name, value=value, unit=unit)

    # Evita converter uma lista de pares Name/Value em um dicionário incorreto.
    if (
        default_dimensions is not None
        and not isinstance(default_dimensions, Mapping)
    ):
        raise TypeError(
            "As dimensões padrão precisam ser informadas em um dicionário."
        )

    dimensions = dict(default_dimensions or {})
    metric_dimensions = metric.get("dimensions") or {}

    if not isinstance(metric_dimensions, Mapping):
        raise TypeError(
            "As dimensões específicas da métrica precisam ser um dicionário."
        )

    dimensions.update(metric_dimensions)

    return {
        "MetricName": name.strip(),
        "Value": value,
        "Unit": unit,
        "Dimensions": _prepare_dimensions(dimensions),
    }


def publish_metric(
    name: str,
    value: int | float,
    unit: str = "Count",
    dimensions: Mapping[str, str] | None = None,
    namespace: str = CLOUDWATCH_NAMESPACE,
) -> dict[str, Any]:
    """Publica uma única métrica customizada no Amazon CloudWatch."""

    if not isinstance(namespace, str) or not namespace.strip():
        raise ValueError("O namespace do CloudWatch não pode estar vazio.")

    metric_data = _prepare_metric_data(
        metric={"name": name, "value": value, "unit": unit},
        default_dimensions=dimensions,
    )

    client = aws_client("cloudwatch")
    return client.put_metric_data(
        Namespace=namespace,
        MetricData=[metric_data],
    )


def publish_metrics_batch(
    metrics: Iterable[dict[str, Any]],
    default_dimensions: Mapping[str, str] | None = None,
    namespace: str = CLOUDWATCH_NAMESPACE,
) -> list[dict[str, Any]]:
    """Publica várias métricas no CloudWatch em lotes de até 1.000 registros."""

    if not isinstance(namespace, str) or not namespace.strip():
        raise ValueError("O namespace do CloudWatch não pode estar vazio.")

    if (
        default_dimensions is not None
        and not isinstance(default_dimensions, Mapping)
    ):
        raise TypeError(
            "As dimensões padrão precisam ser informadas em um dicionário."
        )

    metric_data = [
        _prepare_metric_data(
            metric=metric,
            default_dimensions=default_dimensions,
        )
        for metric in metrics
    ]

    if not metric_data:
        return []

    client = aws_client("cloudwatch")
    responses = []

    for start in range(0, len(metric_data), MAX_METRICS_PER_REQUEST):
        batch = metric_data[start : start + MAX_METRICS_PER_REQUEST]
        response = client.put_metric_data(
            Namespace=namespace,
            MetricData=batch,
        )
        responses.append(response)

    return responses
