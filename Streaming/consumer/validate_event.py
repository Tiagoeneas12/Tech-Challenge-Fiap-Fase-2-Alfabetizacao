"""
Módulo: validate_event.py

Descrição:
    Valida os dois formatos de contrato de eventos do Streaming (formato plano
    e formato canônico aninhado com payload) e produz a representação normalizada
    para gravação na camada Silver.

    Verifica obrigatoriedade e domínio de event_id, event_type, origem ('simulado'),
    timestamp ISO-8601 UTC, município (7 dígitos), ano (2020 a 2100) e valor (0 a 100).

Autor: Thelson Davidy Laureano Fernandes
Data de criação/atualização: 31/12/2026
Versão: 1.0
"""

import re
from datetime import UTC, datetime


def normalize_event(event: dict) -> dict:
    if not isinstance(event, dict):
        raise ValueError("O evento precisa ser um objeto JSON.")
    nested = "payload" in event
    required = {"event_id", "event_type", "origem"}
    if nested:
        required.update({"produced_at", "schema_version"})
    else:
        required.update({"produzido_em", "municipio_id", "ano", "valor_indicador"})
    missing = required.difference(event)
    if missing:
        raise ValueError(f"Campos obrigatórios ausentes: {sorted(missing)}")

    event_id = event["event_id"]
    if not isinstance(event_id, str) or not re.fullmatch(r"[a-zA-Z0-9_-]{1,128}", event_id):
        raise ValueError("event_id inválido.")
    if event["origem"] != "simulado":
        raise ValueError("origem deve ser simulado.")
    if event["event_type"] not in ("indicador_atualizado", "INDICADOR_ATUALIZADO"):
        raise ValueError("event_type desconhecido.")
    timestamp = event["produced_at" if nested else "produzido_em"]
    if not isinstance(timestamp, str) or not re.fullmatch(
        r"\d{4}-\d{2}-\d{2}T\d{2}:\d{2}:\d{2}(?:\.\d+)?(?:Z|\+00:00)", timestamp
    ):
        raise ValueError("Horário de produção deve estar em ISO 8601 UTC.")
    produced = datetime.fromisoformat(timestamp).astimezone(UTC)

    data = event.get("payload", event)
    if nested:
        if event["schema_version"] != "1.0" or not isinstance(data, dict):
            raise ValueError("Esperado payload do contrato 1.0.")
        if data.get("indicador") != "taxa_alfabetizacao":
            raise ValueError("Indicador desconhecido.")
        networks = ("0", "1", "2", "3", "4", "5", "6")
        if data.get("serie") != "2" or data.get("rede") not in networks:
            raise ValueError("Série ou rede inválida para municipio.")

    municipality = data.get("id_municipio" if nested else "municipio_id")
    if not isinstance(municipality, str) or not re.fullmatch("[0-9]{7}", municipality):
        raise ValueError("Código de município deve conter sete dígitos.")
    year = data.get("ano")
    if not re.fullmatch("[0-9]{4}", str(year)) or not 2020 <= int(year) <= 2100:
        raise ValueError("ano deve ser inteiro entre 2020 e 2100.")
    value = data.get("valor" if nested else "valor_indicador")
    if isinstance(value, bool) or not isinstance(value, (int, float, str)):
        raise ValueError("Valor do indicador ausente ou inválido.")
    value = float(value)
    if not 0 <= value <= 100:
        raise ValueError("valor_indicador deve estar entre 0 e 100.")

    return {
        "event_id": event_id,
        "event_type": "indicador_atualizado",
        "municipio_id": municipality,
        "ano": int(year),
        "valor_indicador": value,
        "serie": data["serie"] if nested else None,
        "rede": data["rede"] if nested else None,
        "produzido_em": produced.isoformat(),
        "origem": "simulado",
    }


def validate_event(event: dict) -> tuple[bool, str | None]:
    try:
        normalize_event(event)
    except (ValueError, OverflowError) as exc:
        return False, str(exc)
    return True, None
