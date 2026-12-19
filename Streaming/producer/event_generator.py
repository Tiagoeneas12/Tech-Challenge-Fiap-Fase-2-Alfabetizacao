"""Gera eventos de demonstração; não representa medição oficial."""

import random

from Streaming.producer.event_schema import create_indicator_event


def generate_events(quantity: int = 10, seed: int = 42) -> list[dict]:
    if quantity < 1:
        raise ValueError("quantity precisa ser maior que zero.")
    random.seed(seed)
    return [
        create_indicator_event(
            municipio_id=f"{random.randint(1000000, 9999999)}",
            ano=2026,
            valor_indicador=round(random.uniform(20, 100), 2),
        )
        for _ in range(quantity)
    ]
