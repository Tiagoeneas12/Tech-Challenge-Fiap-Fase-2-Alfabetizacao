"""Contrato mínimo do evento simulado."""

from datetime import UTC, datetime
from uuid import uuid4


def create_indicator_event(
    municipio_id: str,
    ano: int,
    valor_indicador: float,
) -> dict:
    return {
        "event_id": str(uuid4()),
        "event_type": "indicador_atualizado",
        "municipio_id": str(municipio_id),
        "ano": int(ano),
        "valor_indicador": float(valor_indicador),
        "produzido_em": datetime.now(UTC).isoformat(),
        "origem": "simulado",
    }
