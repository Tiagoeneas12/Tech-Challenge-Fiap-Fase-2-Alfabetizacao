
"""
Módulo: run_metrics.py

Descrição:
    Centraliza a persistência de métricas operacionais das etapas
    da pipeline de dados.

    Cada execução gera um registro JSON independente no Amazon S3,
    permitindo manter o histórico de processamento sem sobrescrever
    execuções anteriores.

    O módulo pode ser utilizado pelo Batch e pelo Streaming.

Autor: Tiago Eneas Antunes
Data de atualização: 29/12/2026
Versão: 1.1
"""

import json
from datetime import UTC, datetime
from typing import Any
from uuid import uuid4

from main.aws.clients import aws_client
from main.config.settings import Settings

# ============================================================
# CONSTANTES DO MÓDULO
# ============================================================

# Prefixo utilizado para armazenar as métricas operacionais.
METRICS_PREFIX = "ops/pipeline_runs"

# Versão do formato dos registros de métricas.
METRICS_SCHEMA_VERSION = "1.0"


# ============================================================
# GERAÇÃO DE IDENTIFICADORES
# ============================================================


def generate_run_id() -> str:
    """
    Gera um identificador único para cada execução da pipeline.

    O run_id permite relacionar as diferentes etapas de uma execução,
    facilitando o rastreamento dos eventos e das métricas.

    Returns:
        Identificador único em formato UUID.
    """

    return str(uuid4())


# ============================================================
# VALIDAÇÃO DAS MÉTRICAS
# ============================================================


def validate_run_metric(metric: dict[str, Any]) -> None:
    """
    Valida a estrutura básica do registro de métricas.

    O objetivo é impedir que registros inválidos sejam persistidos
    no histórico operacional.

    Args:
        metric: Dicionário contendo as métricas da execução.

    Raises:
        TypeError: Quando o registro não é um dicionário.
        ValueError: Quando os identificadores obrigatórios estão vazios.
    """

    if not isinstance(metric, dict):
        raise TypeError(
            "O registro de métricas precisa ser um dicionário."
        )

    # Verifica se a etapa do processamento foi identificada.
    step = metric.get("step")

    if not isinstance(step, str) or not step.strip():
        raise ValueError(
            "O campo 'step' precisa identificar a etapa do processamento."
        )

    # Verifica se o identificador da execução é válido.
    run_id = metric.get("run_id")

    if run_id is not None:
        if not isinstance(run_id, str) or not run_id.strip():
            raise ValueError(
                "O campo 'run_id' precisa ser uma string não vazia."
            )


# ============================================================
# PERSISTÊNCIA DAS MÉTRICAS NO AMAZON S3
# ============================================================


def persist_run_metric(
    settings: Settings,
    metric: dict[str, Any],
) -> str:
    """
    Persiste as métricas de uma execução no Amazon S3.

    Cada registro é armazenado como um objeto JSON independente,
    preservando o histórico de execuções anteriores.

    A estrutura de armazenamento utiliza partições por ano, mês e dia,
    facilitando consultas históricas posteriores pelo Athena.

    Args:
        settings: Configurações centralizadas do projeto.
        metric: Dicionário contendo as métricas da execução.

    Returns:
        Caminho completo do objeto JSON armazenado no S3.

    Raises:
        TypeError: Quando as métricas possuem estrutura inválida.
        ValueError: Quando o bucket S3 não está configurado ou
                    existem identificadores inválidos.

    Example:
        >>> settings = Settings.from_env()
        >>> metric = {
        ...     "run_id": generate_run_id(),
        ...     "step": "streaming_producer",
        ...     "component": "producer",
        ...     "events_generated": 100,
        ...     "events_published": 98,
        ...     "events_failed": 2,
        ...     "status": "partial_success",
        ... }
        >>> persist_run_metric(settings, metric)
    """

    # --------------------------------------------------------
    # 1. VALIDAR CONFIGURAÇÕES E MÉTRICAS
    # --------------------------------------------------------

    if not settings.s3_bucket:
        raise ValueError(
            "AWS_S3_BUCKET não configurado no arquivo .env."
        )

    validate_run_metric(metric)

    # Cria uma cópia para evitar alterações no dicionário original.
    metric_data = metric.copy()

    # Gera um identificador quando a execução ainda não possui um.
    run_id = metric_data.get("run_id") or generate_run_id()

    # Recupera a etapa responsável pelo registro.
    step = metric_data["step"].strip()

    # Normaliza o nome da etapa para utilização no caminho do S3.
    step_path = step.lower().replace(" ", "_")

    # --------------------------------------------------------
    # 2. DEFINIR DATA E HORA DA PERSISTÊNCIA
    # --------------------------------------------------------

    # Utiliza UTC para padronizar os horários das execuções.
    timestamp = datetime.now(UTC)

    # Registra o instante real em que a métrica foi persistida.
    recorded_at = timestamp.isoformat()

    # --------------------------------------------------------
    # 3. ORGANIZAR O CAMINHO DO OBJETO NO S3
    # --------------------------------------------------------

    # Recupera o prefixo configurado para o projeto.
    prefix = settings.s3_prefix.strip("/")

    # Organiza os registros por data de persistência.
    path_parts = [
        part
        for part in [
            prefix,
            METRICS_PREFIX,
            f"year={timestamp:%Y}",
            f"month={timestamp:%m}",
            f"day={timestamp:%d}",
            (
                f"{run_id}-{step_path}-"
                f"{timestamp:%H%M%S%f}-{uuid4().hex[:8]}.json"
            ),
        ]
        if part
    ]

    object_key = "/".join(path_parts)

    # --------------------------------------------------------
    # 4. PREPARAR O DOCUMENTO DE MÉTRICAS
    # --------------------------------------------------------

    # Acrescenta informações de rastreabilidade.
    metric_document = {
        **metric_data,
        "run_id": run_id,
        "step": step,
        "metric_schema_version": METRICS_SCHEMA_VERSION,
        "recorded_at": recorded_at,
    }

    # Converte o documento para JSON.
    # Objetos como datetime são convertidos para string.
    metric_json = json.dumps(
        metric_document,
        ensure_ascii=False,
        default=str,
        allow_nan=False,
    )

    # --------------------------------------------------------
    # 5. PERSISTIR O REGISTRO NO AMAZON S3
    # --------------------------------------------------------

    s3_client = aws_client("s3")

    s3_client.put_object(
        Bucket=settings.s3_bucket,
        Key=object_key,
        Body=metric_json.encode("utf-8"),
        ContentType="application/json",
    )

    # Retorna o caminho para utilização em logs e evidências.
    return object_key
